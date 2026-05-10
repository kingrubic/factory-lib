//! Drone logistics coordination for the Universe orchestrator.
//!
//! This module handles the coordination of drone networks across segments,
//! including message collection, network processing, and queue synchronization.

use crate::drone::DroneNetwork;
use crate::drone::config::TransportCostConfigRegistry;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn, FlightInfo,
};
use crate::drone::network::DemandExpiredBatch;
use factory_types::{DroneNetworkId, SegmentId, Ticks};
use std::sync::{Arc, Mutex};
use tracing::info_span;

use super::Universe;

/// Pending messages collected from segments before parallel execution.
///
/// Pre-extracting these allows the segment phase and drone network phase
/// to run concurrently without contending on segment access.
pub(super) struct CollectedPending {
    pub capacity: Vec<CapacityUpdate>,
    pub demand_requests: Vec<DemandRequest>,
    pub dispatch_failures: Vec<DispatchFailure>,
}

/// Collected outputs from drone network processing.
///
/// Used to defer pushing messages to segments until the sync barrier,
/// enabling lock-free double-buffered queue design.
///
/// Returned by [`Universe::run`] so server-mode embedders can capture
/// the per-tick drone outputs for per-client wire fan-out (see
/// `docs/claude/drone-subsystem.md` §5). The `pending_*` input fields
/// echo back the drained segment messages for diagnostics; the
/// remaining fields hold the scheduler's per-target-segment outputs.
/// In client-mode universes (`Universe::is_client_mirror`) the
/// scheduler does not run and every segment-targeted output Vec
/// returns empty; the segment-side pre-phase still drains incoming
/// queues and the post-phase still produces outgoing capacity /
/// demand requests.
///
/// Mutation-driven cleanup (e.g. station removal) populates
/// `demand_expirations` via `Universe::pending_drone_demand_expirations`
/// — drained at the end of `run_phase2` so the wire-emit phase ships
/// them alongside the scheduler-produced expirations.
#[derive(Default, Clone)]
pub struct NetworkOutputs {
    /// Pending capacity updates collected from segments (for network processing).
    pub pending_capacity: Vec<CapacityUpdate>,
    /// Pending demand requests collected from segments.
    pub pending_demand_requests: Vec<DemandRequest>,
    /// Pending dispatch failures from segments.
    pub pending_dispatch_failures: Vec<DispatchFailure>,
    /// Pickups from networks to route to supplier segments.
    pub pickups: Vec<(SegmentId, CargoPickup)>,
    /// Cargo deliveries from networks to route to destination segments.
    pub cargo: Vec<(SegmentId, CargoDelivery)>,
    /// Drone returns from networks to route to owner segments.
    pub returns: Vec<(SegmentId, DroneReturn)>,
    /// Dispatch notifications from networks to route to dispatcher segments.
    pub dispatches: Vec<(SegmentId, DispatchNotification)>,
    /// Demand expirations from networks to route to originating segments.
    /// Sourced from both the scheduler's age-based `expire_old_demands`
    /// and from mutation-driven cleanup (e.g. station removal — see
    /// [`crate::drone::DroneNetwork::cleanup_for_removed_station`]).
    pub demand_expirations: DemandExpiredBatch,
    /// Phase 1.6 broadcast-per-flight payloads. One entry per
    /// scheduled flight; delivered to every client whose
    /// `assigned_worlds` covers either `flight.src.world` or
    /// `flight.dst.world`. Server-local segments source per-segment
    /// effects from this list (via `enqueue_flight_events`); the
    /// legacy `pickups` / `dispatches` / `cargo` / `returns` fields
    /// continue to ride the wire to clients still on the legacy
    /// drain path until [`FlightInfo`]-side ingest lands client-side
    /// and the four legacy kinds are removed in Phase 1.6E.
    pub flights: Vec<FlightInfo>,
}

impl Universe {
    /// Collects pending messages from all segments' drone queues.
    ///
    /// This pre-drains the pending buffers before the parallel phase,
    /// eliminating contention between segment and network threads.
    pub(super) fn collect_pending_from_segments(&self) -> CollectedPending {
        let mut collected = CollectedPending {
            capacity: Vec::new(),
            demand_requests: Vec::new(),
            dispatch_failures: Vec::new(),
        };
        for segment_arc in self.all_segment_arcs() {
            let mut segment = segment_arc.lock().expect("lock poisoned");
            collected.capacity.extend(
                segment
                    .drone_state_mut()
                    .drone_queues_mut()
                    .drain_pending_capacity(),
            );
            collected.demand_requests.extend(
                segment
                    .drone_state_mut()
                    .drone_queues_mut()
                    .drain_pending_demand_requests(),
            );
            collected.dispatch_failures.extend(
                segment
                    .drone_state_mut()
                    .drone_queues_mut()
                    .drain_pending_dispatch_failures(),
            );
        }
        collected
    }

    /// Processes drone networks using pre-collected pending data.
    ///
    /// This variant does not access segments, enabling parallel execution
    /// with the segment phase.
    pub(super) fn run_drone_networks_with_pending(
        drone_networks: &[&Arc<Mutex<DroneNetwork>>],
        collected: CollectedPending,
        current_tick: Ticks,
        drone_apply_delay: Ticks,
        transport_cost_registry: &TransportCostConfigRegistry,
    ) -> NetworkOutputs {
        let mut outputs = NetworkOutputs {
            pending_capacity: collected.capacity,
            pending_demand_requests: collected.demand_requests,
            pending_dispatch_failures: collected.dispatch_failures,
            ..Default::default()
        };

        for (network_idx, network_arc) in drone_networks.iter().enumerate() {
            let network_id = DroneNetworkId(network_idx as u32);

            // Filter messages for this network
            let network_capacity: Vec<_> = outputs
                .pending_capacity
                .iter()
                .filter(|u| u.network_id == network_id)
                .cloned()
                .collect();
            let network_demand_requests: Vec<_> = outputs
                .pending_demand_requests
                .iter()
                .filter(|r| r.network_id == network_id)
                .cloned()
                .collect();
            // Filter dispatch failures by network_id (was previously unfiltered)
            let network_failures: Vec<_> = outputs
                .pending_dispatch_failures
                .iter()
                .filter(|f| f.network_id == network_id)
                .cloned()
                .collect();

            let mut network = network_arc.lock().expect("lock poisoned");

            // Sync the network's tick with the Universe so age-based logic
            // (`expire_old_demands`, `ingest_capacity_updates`,
            // `invalidate_stale_cache`) compares against a real time
            // reference instead of the construction-time 0.
            network.set_tick(current_tick);

            // Handle dispatch failures from previous tick - re-schedule failed demands
            network.handle_dispatch_failures(&network_failures);

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Look up this network's transport cost config
            let cost_config = transport_cost_registry.get(network.transport_cost_config_id());

            // Ingest demand requests and run scheduling
            network.ingest_demand_requests(&network_demand_requests);
            let (dispatches, new_pickups, new_flights) =
                network.schedule_trips(cost_config, drone_apply_delay);
            outputs.dispatches.extend(dispatches);
            outputs.pickups.extend(new_pickups);
            outputs.flights.extend(new_flights);

            // Drop pending demands that aged past the network expiry and route a
            // DemandExpired back to each originating segment so it can release
            // the slot reservation. Threshold must be < segment-side
            // DEMAND_REQUEST_TIMEOUT so this path fires before the segment's
            // safety-net sweep.
            outputs.demand_expirations.extend(
                network.expire_old_demands(
                    crate::drone::NETWORK_DEMAND_EXPIRY_TICKS,
                    drone_apply_delay,
                ),
            );

            // Advance flights and collect deliveries/returns
            let (cargo_deliveries, drone_returns) = network.advance_flights(current_tick);

            outputs.cargo.extend(cargo_deliveries);
            outputs.returns.extend(drone_returns);
        }

        outputs
    }

    /// Syncs drone state at the barrier between phases.
    ///
    /// Phase 1.6B: server's local segments are sourced exclusively
    /// from [`FlightInfo`] (via the per-segment apply queue) and
    /// [`DemandExpired`] (via the universe-level apply queue). The
    /// legacy `pickups` / `cargo` / `returns` / `dispatches` /
    /// `demand_expirations` tuples in `outputs` continue to ride
    /// the wire to clients still on the legacy drain path; they are
    /// not pushed into the server's own segment queues to avoid
    /// double-applying through both the new and legacy code paths.
    ///
    /// Phase 1.6E will delete the legacy fields entirely once
    /// client-side ingest has migrated to the new path (1.6C) and
    /// the gate-test coverage (1.6D) has landed.
    ///
    /// Borrows `outputs` so the caller can keep ownership for
    /// downstream per-client wire fan-out — every payload field is
    /// `Copy`, so we iterate without consuming.
    pub(super) fn sync_drone_queues(&mut self, outputs: &NetworkOutputs) {
        let _span = info_span!("sync_phase").entered();

        // Per-flight broadcast routing on the server's own
        // segments: enqueue Dispatch/Pickup/Delivery/Return events
        // at their flight-info-stamped ticks and upsert the render
        // registry. Single source of truth for server-local apply.
        for flight in &outputs.flights {
            self.enqueue_flight_events(flight);
        }

        // Cancellation routing on the server's own segments: queue
        // each [`DemandExpired`] for application at its stamped
        // `apply_at_tick`. The legacy push-into-incoming-queue path
        // for cancellations is replaced by this universe-level
        // apply queue; clients still drain the legacy queue until
        // Phase 1.6C migrates them.
        for &(demander_segment, expired) in &outputs.demand_expirations {
            self.queue_demand_expired_apply(demander_segment, expired);
        }

        // Capacity-broadcast bookkeeping (unchanged): pull
        // outgoing_capacity from each segment, distribute back into
        // each segment's supplier cache for the next scheduling
        // cycle, and swap drone-queue buffers.
        let mut all_capacity_updates: Vec<CapacityUpdate> = Vec::new();
        for segment_arc in self.all_segment_arcs() {
            all_capacity_updates.extend(
                segment_arc
                    .lock()
                    .expect("segment lock poisoned")
                    .drone_state_mut()
                    .drone_queues_mut()
                    .get_outgoing_capacity(),
            );
        }

        let current_tick = self.current_tick;
        for segment_arc in self.all_segment_arcs() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            let queues = segment.drone_state_mut().drone_queues_mut();
            queues
                .supplier_cache_mut()
                .apply_updates(&all_capacity_updates, current_tick);
            queues.swap_buffers();
        }
    }
}
