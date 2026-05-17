//! Drone logistics coordination for the Universe orchestrator.
//!
//! This module handles the coordination of drone networks across segments,
//! including message collection, network processing, and queue synchronization.

use crate::drone::DroneNetwork;
use crate::drone::config::TransportCostConfigRegistry;
use crate::drone::messages::{CapacityUpdate, DemandRequest, DispatchFailure, FlightInfo};
use crate::drone::network::CancelBatch;
use factory_types::{DroneNetworkId, Ticks};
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
    /// Self-contained cancel ops from networks to route to originating
    /// segments (factory-spatial Step 5b — was
    /// `DemandExpiredBatch`). Sourced from both the scheduler's
    /// age-based `expire_old_demands` and from mutation-driven cleanup
    /// (e.g. station removal — see
    /// [`crate::drone::DroneNetwork::cleanup_for_removed_station`]).
    pub demand_expirations: CancelBatch,
    /// Broadcast-per-flight payloads — the single source of truth for
    /// per-flight side-effects post-Phase-1.6E. The server enqueues
    /// per-segment events from each entry locally via
    /// `Universe::enqueue_flight_events`; clients receive the same
    /// payload on the wire and apply through the same entry-point.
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
        // `all_segments_with_ids()` — the identical world-major /
        // ascending-`SegmentId`-within-world order as the legacy
        // `all_segment_arcs()` (§2 verified). The drone IPC queues
        // moved to `Universe.segment_spatial` (factory-spatial Step
        // 5a-i, Blocker B); only the spatial `Mutex` is touched here
        // (no segment lock needed — `collect` never read `port_state`),
        // preserving the `&self` signature and the per-segment drain
        // order (capacity → demand_requests → dispatch_failures).
        for (seg_id, _segment_arc) in self.all_segments_with_ids() {
            let mut spatial = self
                .segment_spatial
                .get(&seg_id)
                .expect("segment_spatial entry missing")
                .lock()
                .expect("spatial lock poisoned");
            collected
                .capacity
                .extend(spatial.drone_queues_mut().drain_pending_capacity());
            collected
                .demand_requests
                .extend(spatial.drone_queues_mut().drain_pending_demand_requests());
            collected
                .dispatch_failures
                .extend(spatial.drone_queues_mut().drain_pending_dispatch_failures());
        }
        collected
    }

    /// Processes drone networks using pre-collected pending data.
    ///
    /// This variant does not access segments, enabling parallel execution
    /// with the segment phase.
    pub(super) fn run_drone_networks_with_pending(
        drone_networks: &[(DroneNetworkId, &Arc<Mutex<DroneNetwork>>)],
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

        // Iterate the **real** `DroneNetworkId` carried per entry (from
        // `Universe::drone_networks_iter`), NOT a re-derived
        // `enumerate()` index. With a future `remove_drone_network` the
        // `DenseMap` could have holes and the index would mis-map
        // networks; today there is no remove path so this is a no-op
        // fix on current behavior (the parity goldens are unaffected).
        for &(network_id, network_arc) in drone_networks.iter() {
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
            let new_flights = network.schedule_trips(cost_config, drone_apply_delay);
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

            // Advance flight state machine (Outbound → Returning → completed).
            // No longer emits CargoDelivery / DroneReturn — those side-effects
            // are driven entirely by the per-segment apply queue populated
            // from each FlightInfo broadcast.
            network.advance_flights(current_tick);
        }

        outputs
    }

    /// Syncs drone state at the barrier between phases.
    ///
    /// Server's local segments are sourced exclusively from
    /// [`FlightInfo`] (via the per-segment apply queue) and the
    /// self-contained `CancelOp` (via the universe-level apply queue).
    /// Both kinds also ride the wire to clients via the per-flight
    /// broadcast filter; the client's `apply_drone_outputs` reaches
    /// the same `Universe::enqueue_flight_events` /
    /// `Universe::queue_cancel` entry-points so server and client
    /// apply on the same tick from the same self-contained op
    /// (factory-spatial Step 5b — lockstep at every drone_apply_delay).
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
        // each self-contained [`CancelOp`] for application at its
        // stamped `apply_at_tick`. The demander's segment + the
        // emission-composed flight ref are carried in the op
        // (factory-spatial Step 5b).
        for &cancel in &outputs.demand_expirations {
            self.queue_cancel(cancel);
        }

        // Capacity-broadcast bookkeeping (unchanged): pull
        // outgoing_capacity from each segment, distribute back into
        // each segment's supplier cache for the next scheduling
        // cycle, and swap drone-queue buffers.
        // Same `all_segments_with_ids()` order as `collect` (§2);
        // `drone_queues` moved to `Universe.segment_spatial`
        // (factory-spatial Step 5a-i, Blocker B). Only the spatial
        // `Mutex` is touched (no segment lock); the two per-segment
        // halves (drain `outgoing_capacity`, then
        // `supplier_cache.apply_updates` + `swap_buffers`) keep their
        // exact order.
        let mut all_capacity_updates: Vec<CapacityUpdate> = Vec::new();
        for (seg_id, _segment_arc) in self.all_segments_with_ids() {
            all_capacity_updates.extend(
                self.segment_spatial
                    .get(&seg_id)
                    .expect("segment_spatial entry missing")
                    .lock()
                    .expect("spatial lock poisoned")
                    .drone_queues_mut()
                    .get_outgoing_capacity(),
            );
        }

        let current_tick = self.current_tick;
        for (seg_id, _segment_arc) in self.all_segments_with_ids() {
            let mut spatial = self
                .segment_spatial
                .get(&seg_id)
                .expect("segment_spatial entry missing")
                .lock()
                .expect("spatial lock poisoned");
            let queues = spatial.drone_queues_mut();
            queues
                .supplier_cache_mut()
                .apply_updates(&all_capacity_updates, current_tick);
            queues.swap_buffers();
        }
    }
}
