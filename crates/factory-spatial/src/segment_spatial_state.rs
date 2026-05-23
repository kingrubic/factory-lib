//! Segment-local **scheduler-facing** per-segment state and the
//! cross-struct drone free fns.
//!
//! Carved verbatim out of `factory_core::drone::segment_state` in the
//! factory-spatial extraction (Step 5c-i-a): [`SegmentSpatialState`]
//! (drone IPC queues + the pending-request reservation ledger) plus the
//! disjoint-`&mut` `port`/`spatial` free fns (`apply_core_effect`,
//! `generate_demand_requests`, `process_station_demand_requests`,
//! `maybe_broadcast_capacity_updates`, `broadcast_station_capacity`).
//! The belt-coupled [`SegmentPortState`] core port endpoint stays in
//! `factory_core::drone::segment_state`; the free fns reach it through
//! that module. This is a pure module relocation — no statement,
//! ordering, or arithmetic change (rkyv layout is
//! module-path-independent).

use std::collections::BTreeMap;

use factory_core::power::StationPowerBuffers;
use factory_types::{
    DroneNetworkId, RequestId, SegmentId, StationId, StationRef, StationSlotId, Ticks,
    TransportCostConfigId, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
use crate::segment_station_spatial_index::SegmentStationSpatialIndex;
use crate::transport_cost;
use factory_core::drone::effect::{
    AppliedPortWithdraw, CoreEffect, CorePort, EnqueuedEffect, StationDroneDir,
};
use factory_core::drone::segment_state::SegmentPortState;
use factory_core::drone::station::StationSlotOps;
use factory_core::drone::{DEMAND_REQUEST_TIMEOUT, SUB_THRESHOLD_DEMAND_RETRY_TICKS};
use factory_core::utils::TombstonedArrays;
use factory_spatial_types::{CapacityUpdate, DemandRequest};

// =============================================================================
// SegmentSpatialState — the scheduler-facing per-segment state
// =============================================================================

/// Segment-local **scheduler-facing** state: drone IPC queues + the
/// pending-request reservation ledger. Relocates to `factory-spatial`
/// in Step 4c-ii.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentSpatialState {
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    ///
    /// **BTreeMap** for deterministic iteration. `retain()` over this map
    /// has observable side effects (clears reservations, wakes stations);
    /// HashMap iteration order would couple lockstep peers to per-process
    /// hash seeds.
    ///
    /// Serialized so save/load preserves the demander-side bookkeeping for
    /// in-flight drone trips. This keeps `reserved_incoming` on station slots
    /// in sync with the network's `pending_demands` / `pending_dispatches` /
    /// `flight_arrays`, which are also serialized and reference the same
    /// [`RequestId`]s.
    pending_requests: BTreeMap<RequestId, PendingRequest>,
    /// Per-station spatial column-mirror — `coordinates` / `network_ids`
    /// relocated out of `factory-core`'s `SegmentStationArrays` by the
    /// closed-core boundary (Phase 7a-i). Column-mirror only:
    /// `factory-core` owns the `StationId` lifecycle; this index is
    /// written in lockstep by
    /// [`crate::SpatialSim::commit_segment_batch_paired`]. Lockstep
    /// invariant: `station_index.len() == port_state.station_arrays().len()`.
    station_index: SegmentStationSpatialIndex,
}

impl Default for SegmentSpatialState {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentSpatialState {
    /// Creates a new empty spatial state.
    pub fn new() -> Self {
        Self {
            drone_queues: DroneQueues::new(),
            pending_requests: BTreeMap::new(),
            station_index: SegmentStationSpatialIndex::new(),
        }
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    pub fn drone_queues(&self) -> &DroneQueues {
        &self.drone_queues
    }

    pub fn drone_queues_mut(&mut self) -> &mut DroneQueues {
        &mut self.drone_queues
    }

    pub fn pending_requests(&self) -> &BTreeMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    pub fn pending_requests_mut(&mut self) -> &mut BTreeMap<RequestId, PendingRequest> {
        &mut self.pending_requests
    }

    /// Read access to the per-station spatial column-mirror
    /// (`coordinates` / `network_id`). **Public** so `factory-client`'s
    /// station cache-sync (`SyncFromSegmentAndSpatial`) can join these
    /// onto core's `StationInfo` fields cross-crate (Phase 7a-i).
    pub fn station_index(&self) -> &SegmentStationSpatialIndex {
        &self.station_index
    }

    /// Mutable access to the per-station spatial column-mirror — used by
    /// [`crate::SpatialSim::commit_segment_batch_paired`] to mirror
    /// station adds in lockstep with core's `SegmentStationArrays`.
    pub(crate) fn station_index_mut(&mut self) -> &mut SegmentStationSpatialIndex {
        &mut self.station_index
    }

    /// Generates a new unique request ID via monotonic counter.
    pub fn next_request_id(&mut self) -> RequestId {
        self.drone_queues.next_request_id()
    }

    /// Reconstructs the per-pickup capacity rebroadcast from the
    /// per-tick applied log and pushes it to the outgoing capacity
    /// queue — byte-identical to the legacy in-`process_drone_event`
    /// synchronous `broadcast_slot_capacity`: one `CapacityUpdate` per
    /// applied `PortWithdraw`, **in application (drain) order**, with
    /// the exact same field values (observables captured post-withdraw)
    /// and the exact same push order, still in the segment pre-phase
    /// (before the post-parallel periodic broadcast). Runs for the
    /// server **and** client mirrors (it is part of the apply path,
    /// not scheduler-gated).
    pub fn rebuild_pickup_broadcasts(&mut self, log: &[AppliedPortWithdraw], tick: Ticks) {
        for entry in log {
            let obs = &entry.observable;
            if !obs.station_present {
                // == legacy `broadcast_slot_capacity` `config None` early return.
                continue;
            }
            let update = CapacityUpdate {
                supplier: StationRef {
                    segment: entry.port.segment,
                    local: entry.port.port.station,
                },
                slot_id: entry.port.port.slot,
                item_type: entry.item,
                available: obs.available,
                coordinates: obs.coordinates,
                network_id: obs.network_id,
                tick,
                push_enabled: obs.push_enabled,
                available_local_drones: obs.available_local_drones,
                available_global_drones: obs.available_global_drones,
                available_energy: obs.available_energy,
            };
            self.drone_queues.push_capacity_update(update);
        }
    }
}

// =============================================================================
// Cross-struct operations (disjoint `&mut` borrows; statement order is
// verbatim from the legacy `SegmentDroneState` methods — only the field
// owner prefix changes: `self.station_arrays`/`self.effect_apply_queue`
// → `port.*`; `self.drone_queues`/`self.pending_requests` → `spatial.*`;
// `self.apply_port_reserve` → `port.apply_port_reserve`;
// `self.snapshot_supply_observable` → `port.snapshot_supply_observable`;
// `self.collect_demand_slots_with_min_batch` →
// `port.collect_demand_slots_with_min_batch`;
// `self.process_station_demand_requests(..)` →
// `process_station_demand_requests(port, spatial, ..)`;
// `self.broadcast_station_capacity(..)` →
// `broadcast_station_capacity(port, spatial, ..)`).
// =============================================================================

/// Applies a single generic [`CoreEffect`] against this segment's
/// port + spatial state. The caller routes effects to the owning
/// segment; effects whose port/owner segment doesn't match `segment`
/// are silently no-ops (defensive guard against misrouted enqueues —
/// byte-identical to the legacy per-kind `!= segment` returns).
///
/// Returns `true` if the effect applied (the bool is only
/// meaningful for [`CoreEffect::PortReserve`], whose in-place
/// demand-gen caller uses it to `break` on a vanished slot —
/// mirroring the legacy `slot_reserve_incoming` bool).
///
/// Per-variant effect (each byte-identical to the matching arm of
/// the legacy `process_drone_event` / demand-gen reserve):
/// * `PortReserve` — `+= reserved_incoming`; **no wake**.
/// * `PortWithdraw` — `-= item_count`; append an
///   [`AppliedPortWithdraw`] to `log` for the capacity
///   reconstruction; **no wake**.
/// * `PortDeposit` — `+= item_count`; clear the correlated
///   incoming reservation iff a pending request exists; wake the
///   port **unconditionally**.
/// * `StationDrone{Out}` — consume `energy`, dispatch a drone;
///   **no wake**. `StationDrone{In}` — return a drone, wake the
///   owner **unconditionally**.
pub fn apply_core_effect(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    power_buffers: &mut StationPowerBuffers,
    ee: &EnqueuedEffect,
    log: &mut Vec<AppliedPortWithdraw>,
) -> bool {
    match ee.effect {
        CoreEffect::PortReserve { port: cp, qty } => {
            if cp.segment != segment {
                return false;
            }
            port.apply_port_reserve(cp, qty)
        }
        CoreEffect::PortWithdraw {
            port: cp,
            item,
            qty,
        } => {
            if cp.segment != segment {
                return false;
            }
            port.station_arrays
                .remove_items(cp.port.station, cp.port.slot, qty);
            // Phase 7a-i: `coordinates`/`network_id` relocated to the
            // spatial-owned `station_index`; pass them into core's pure
            // observable builder.
            // Phase 7a-iii: `available_local_drones`/`available_global_drones`
            // also relocated; pass them in from the spatial index. The
            // mixed `PortSupplyObservable` shape is preserved pending #106.
            let coords = spatial.station_index.coordinates(cp.port.station);
            let network_id = spatial.station_index.network_id(cp.port.station);
            let available_local_drones = spatial.station_index.available_drones(cp.port.station);
            let available_global_drones = spatial
                .station_index
                .available_drones_for_mode(cp.port.station, TransportMode::Global);
            let observable = port.snapshot_supply_observable(
                cp.port.station,
                cp.port.slot,
                power_buffers,
                coords,
                network_id,
                available_local_drones,
                available_global_drones,
            );
            log.push(AppliedPortWithdraw {
                port: cp,
                item,
                observable,
            });
            true
        }
        CoreEffect::PortDeposit { port: cp, qty, .. } => {
            if cp.segment != segment {
                return false;
            }
            port.station_arrays
                .add_items(cp.port.station, cp.port.slot, qty);
            if let Some(pending) = spatial.pending_requests.remove(&ee.correlation) {
                port.station_arrays.slot_clear_incoming_reservation(
                    cp.port.station,
                    cp.port.slot,
                    pending.reserved_quantity,
                );
            }
            // Phase 7a-ii: `is_awake` relocated to the spatial-owned
            // `station_index`.
            spatial.station_index.wake(cp.port.station);
            true
        }
        CoreEffect::StationDrone {
            owner,
            dir,
            mode,
            energy,
        } => {
            if owner.segment != segment {
                return false;
            }
            match dir {
                StationDroneDir::Out => {
                    let consumer_id = port.station_arrays.power_consumer_id(owner.port.station);
                    power_buffers.consume_amount(consumer_id, energy);
                    // Phase 7a-iii: reservoir relocated to spatial index.
                    spatial
                        .station_index
                        .dispatch_drone_for_mode(owner.port.station, mode);
                }
                StationDroneDir::In => {
                    // Phase 7a-iii: reservoir relocated to spatial index.
                    spatial
                        .station_index
                        .return_drone_for_mode(owner.port.station, mode);
                    // Phase 7a-ii: `is_awake` relocated to spatial index.
                    spatial.station_index.wake(owner.port.station);
                }
            }
            true
        }
    }
}

/// Generates demand requests for all demanding stations.
///
/// This does NOT dispatch drones — the network decides who
/// dispatches and emits a `FlightInfo` for matched demands;
/// per-segment effects derive from `FlightInfo` via the apply
/// queue.
///
/// For each awake station with demand slots needing items:
/// 1. Collects demand information (item type, quantity, min_batch).
/// 2. Reports drone counts + energy (for PULL/PUSH decision and
///    per-pass scheduler reservation).
/// 3. Submits DemandRequest to network.
pub fn generate_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffers: &StationPowerBuffers,
    cost_registry: &transport_cost::TransportCostConfigRegistry,
    network_config_ids: &factory_core::utils::dense_map::DenseMap<
        DroneNetworkId,
        TransportCostConfigId,
    >,
) {
    // Sweep stale pending requests to prevent reservation leaks. The
    // primary cancellation path is the network → segment `DemandExpired`
    // route, applied via `Universe::apply_demand_expired` at
    // `expired.apply_at_tick` — that path fires at
    // `NETWORK_DEMAND_EXPIRY_TICKS`, well before this safety-net
    // threshold. If we land here it means the network either never
    // received the original `DemandRequest` or the `DemandExpired`
    // notification was dropped on the way back — both genuine
    // pipeline-message-loss bugs worth surfacing in debug builds.
    // Production cleanup still runs so the station can recover.
    //
    // Phase 7a-ii: pre-hoist disjoint `&mut` borrows of
    // `port.station_arrays` and `spatial.station_index` so the
    // `spatial.pending_requests.retain(...)` closure can mutate both
    // without conflicting with the outer `&mut spatial.pending_requests`
    // receiver borrow — Rust 2024 disjoint capture allows this because
    // `pending_requests` and `station_index` are disjoint fields of
    // `spatial`.
    let station_arrays = &mut port.station_arrays;
    let station_index = &mut spatial.station_index;
    spatial.pending_requests.retain(|request_id, pr| {
        if current_tick.wrapping_sub(pr.submitted_at) > DEMAND_REQUEST_TIMEOUT {
            debug_assert!(
                false,
                "demand request {request_id:?} hit safety-net timeout after {} ticks — \
                 network-side DemandExpired path failed to deliver (DemandRequest lost or \
                 DemandExpired dropped en route to segment)",
                current_tick.wrapping_sub(pr.submitted_at)
            );
            station_arrays.slot_clear_incoming_reservation(
                pr.station_id,
                pr.slot_id,
                pr.reserved_quantity,
            );
            // Phase 7a-ii: wake the demander on the spatial-owned index.
            station_index.wake(pr.station_id);
            false
        } else {
            true
        }
    });

    for station_idx in 0..port.station_arrays.len() {
        let station_id = StationId::new(station_idx as u16);

        // Phase 7a-ii: explicit liveness skip BEFORE reading
        // `is_awake` / `wake_at_tick` — stale spatial wake state on a
        // tombstoned slot is never read (lets
        // `SegmentStationSpatialIndex` removal stay a no-op). Behavior-
        // identical to the prior implicit skip (dead slot had
        // `wake_at_tick == TICK_NEVER` so no timed wake; `is_awake ==
        // false` so the loop body continued anyway).
        if !port.station_arrays.is_valid(station_id) {
            continue;
        }

        // Process timed wakes
        if spatial.station_index.wake_at_tick(station_id) <= current_tick {
            spatial.station_index.wake(station_id);
        }

        if !spatial.station_index.is_awake(station_id) {
            continue;
        }

        // No actionable demand → sleep (with timed retry for sub-threshold demand)
        if !port.station_arrays.has_actionable_demand(station_id) {
            if port.station_arrays.has_sub_threshold_demand(station_id) {
                spatial
                    .station_index
                    .schedule_wake(station_id, current_tick + SUB_THRESHOLD_DEMAND_RETRY_TICKS);
            }
            spatial.station_index.sleep(station_id);
            continue;
        }

        // Phase 7a-i: `network_id` relocated out of `SegmentStationArrays`
        // to the spatial-owned `station_index` column-mirror.
        let network_id = spatial.station_index.network_id(station_id);
        let max_drone_capacity = network_config_ids
            .get(network_id)
            .and_then(|&config_id| cost_registry.try_get(config_id))
            .map_or(0, |c| c.max_drone_capacity);

        let generated = process_station_demand_requests(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffers,
            max_drone_capacity,
        );

        // Always sleep after processing — wake on events or timed retry
        spatial.station_index.sleep(station_id);

        if !generated {
            // Had demand space but no supplier in cache → timed retry
            spatial
                .station_index
                .schedule_wake(station_id, current_tick + CAPACITY_BROADCAST_INTERVAL + 1);
        }
    }
}

/// Processes demand slots for a single station, generating DemandRequests.
///
/// Returns `true` if at least one `DemandRequest` was pushed.
fn process_station_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: StationId,
    segment: SegmentId,
    tick: Ticks,
    power_buffers: &StationPowerBuffers,
    max_drone_capacity: u16,
) -> bool {
    // Phase 7a-i: `network_id` / `coordinates` relocated out of
    // `SegmentStationArrays` to the spatial-owned `station_index`
    // column-mirror; `power_consumer_id` stays core (substrate).
    // Phase 7a-iii: drone reservoir reads also relocated to the
    // spatial-owned `station_index`.
    let network_id = spatial.station_index.network_id(station_id);
    let demander_coords = spatial.station_index.coordinates(station_id);
    let consumer_id = port.station_arrays.power_consumer_id(station_id);

    // Drone availability for both modes. Counts (not flags) so the
    // network's `schedule_pull_trips` can reserve drones across
    // multiple matched demands from this demander in a single
    // scheduling pass.
    let available_local_drones = spatial.station_index.available_drones(station_id);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);
    let available_energy = power_buffers.buffer_level(consumer_id);

    // Get demand slots needing items (with min_batch from slot config)
    let demand_info = port.collect_demand_slots_with_min_batch(station_id);

    let mut generated = false;

    for mut info in demand_info {
        if info.available < info.min_batch_size {
            continue;
        }

        // Use local cache as optimization to skip obviously-doomed requests.
        // Use find_supplier_any_global_position to include cross-position suppliers
        // for global transport when no same-position supplier is available.
        let has_potential_supplier = spatial
            .drone_queues
            .supplier_cache()
            .find_supplier_any_global_position(info.item_type, 1, demander_coords)
            .is_some();

        if !has_potential_supplier {
            continue; // No potential supplier in local cache
        }

        let mut effective_max = if info.max_batch_size == 0 {
            u16::MAX
        } else {
            info.max_batch_size
        };
        if max_drone_capacity > 0 {
            effective_max = effective_max.min(max_drone_capacity);
        }

        // Emit one sub-request per batch chunk (each gets its own RequestId)
        while info.available >= info.min_batch_size {
            let batch = info.available.min(effective_max);

            let request_id = spatial.next_request_id();

            let request = DemandRequest {
                request_id,
                network_id,
                demander: StationRef {
                    segment,
                    local: station_id,
                },
                demander_slot: info.slot_id,
                demander_coords,
                item_type: info.item_type,
                quantity: batch,
                min_batch: info.min_batch_size,
                tick,
                available_local_drones,
                available_global_drones,
                available_energy,
            };

            // Reserve incoming space first so the pending-request +
            // drone-queue pair is only committed if the reservation
            // actually lands. If the station has vanished mid-iteration,
            // abort without leaking a capacity-less pending request.
            //
            // Step 1: routed through the generic `PortReserve`
            // primitive ([`SegmentPortState::apply_port_reserve`]),
            // applied **in place at this exact point** (post-parallel
            // demand-gen) — byte-identical to the legacy
            // `slot_reserve_incoming` (NOT deferred; that is
            // Step 2's explicit-phase work).
            if !port.apply_port_reserve(
                CorePort {
                    segment,
                    port: factory_types::PortId {
                        station: station_id,
                        slot: info.slot_id,
                    },
                },
                batch,
            ) {
                break;
            }

            // Track pending request for timeout/failure handling
            spatial.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    consumer_id,
                    submitted_at: tick,
                    slot_id: info.slot_id,
                    reserved_quantity: batch,
                },
            );

            // Submit request to drone network
            spatial.drone_queues.push_demand_request(request);
            generated = true;

            info.available -= batch;
        }
    }

    generated
}

/// Broadcasts capacity updates for supply slots (periodic, every N ticks).
///
/// Suppliers advertise their available capacity so demanders can cache it locally.
pub fn maybe_broadcast_capacity_updates(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffers: &StationPowerBuffers,
) {
    // Tick down the countdown each call
    spatial.drone_queues.tick_broadcast_countdown();

    if !spatial.drone_queues.should_broadcast_capacity() {
        return;
    }
    spatial.drone_queues.reset_broadcast_countdown();

    for station_idx in 0..port.station_arrays.len() {
        let station_id = StationId::new(station_idx as u16);
        broadcast_station_capacity(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffers,
        );
    }
}

/// Broadcasts capacity for a single station's supply slots.
///
/// The per-station `StationSlots` borrow is hoisted once before the
/// per-slot loop so the #92 per-station indirection is paid once per
/// call instead of once per slot.
fn broadcast_station_capacity(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: StationId,
    segment: SegmentId,
    tick: Ticks,
    power_buffers: &StationPowerBuffers,
) {
    let Some(config) = port.station_arrays.config(station_id) else {
        return;
    };
    let Some(slots) = port.station_arrays.station_slots(station_id) else {
        return;
    };
    if slots.slot_count() < config.slots.len() {
        return;
    }

    // Phase 7a-i: `coordinates` / `network_id` relocated out of
    // `SegmentStationArrays` to the spatial-owned `station_index`.
    // Phase 7a-iii: drone reservoir reads also relocated.
    let coordinates = spatial.station_index.coordinates(station_id);
    let network_id = spatial.station_index.network_id(station_id);

    // Station-level info (shared across all slots)
    let available_local_drones = spatial.station_index.available_drones(station_id);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);
    let consumer_id = port.station_arrays.power_consumer_id(station_id);
    let available_energy = power_buffers.buffer_level(consumer_id);

    for (slot_idx, slot_config) in config.slots.iter().enumerate() {
        // Skip unconfigured or non-supply slots
        let Some(item_type) = slot_config.item_type else {
            continue;
        };
        if !slot_config.is_supply() {
            continue;
        }

        let slot_id = StationSlotId(slot_idx as u32);
        let available = slots.available_to_supply_unchecked(slot_idx);

        let update = CapacityUpdate {
            supplier: StationRef {
                segment,
                local: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
            network_id,
            tick,
            push_enabled: slot_config.is_push_enabled(),
            available_local_drones,
            available_global_drones,
            available_energy,
        };

        spatial.drone_queues.push_capacity_update(update);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::drone::config::{StationConfig, StationSlotConfig};
    use factory_core::power::StationPowerBuffers;
    use factory_spatial_types::{DroneModeConfig, GlobalPosition};
    use factory_types::{DroneNetworkId, PowerNetworkId, SegmentId, SlotLimitConfigId, StationId};

    fn segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    /// Sets up port + spatial state with one demand station and a seeded supplier cache.
    fn setup_demand_generation_test(
        demand_capacity: u16,
        max_batch_size: u16,
    ) -> (SegmentPortState, SegmentSpatialState, StationPowerBuffers) {
        let mut port = SegmentPortState::new();
        let mut spatial = SegmentSpatialState::new();
        let mut power_buffers = StationPowerBuffers::new();

        let mut slot_config = StationSlotConfig::demand(42, demand_capacity);
        if max_batch_size > 0 {
            slot_config = slot_config.with_max_batch_size(max_batch_size);
        }

        let config = StationConfig::new(vec![slot_config], SlotLimitConfigId(0))
            .with_energy_buffer_capacity(10000)
            .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        // Phase 7a-i: core's `add_station` no longer takes coordinates /
        // network_id; the spatial `station_index` mirrors them so the
        // demand-gen reads (`network_id` / `coordinates`) resolve.
        // Phase 7a-iii: drone-count config also rides on the spatial
        // index (`local_drones` / `global_drones` columns) instead of
        // `StationConfig`.
        let station_id = port.add_station(segment_id(), config, consumer_id);
        spatial.station_index.add(
            station_id,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            DroneModeConfig::new(3),
            DroneModeConfig::default(),
        );

        power_buffers.add_energy(consumer_id, 10000);

        let supplier = StationRef {
            segment: SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let update = factory_spatial_types::CapacityUpdate {
            supplier,
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 200,
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 5,
            available_global_drones: 0,
            available_energy: 10000,
        };
        spatial
            .drone_queues
            .supplier_cache_mut()
            .apply_updates(&[update], 0);

        (port, spatial, power_buffers)
    }

    #[test]
    fn generate_demand_requests_splits_by_max_batch_size() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = empty_registry();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 4);

        for demand in &demands {
            assert_eq!(demand.quantity, 25);
            assert_eq!(demand.item_type, 42);
        }

        // All should have unique request IDs
        let mut ids: Vec<_> = demands.iter().map(|d| d.request_id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 4);

        assert_eq!(spatial.pending_requests().len(), 4);
    }

    #[test]
    fn generate_demand_requests_no_max_batch_emits_single_request() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = empty_registry();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }

    fn empty_registry() -> (
        transport_cost::TransportCostConfigRegistry,
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        (
            transport_cost::TransportCostConfigRegistry::new(),
            factory_core::utils::dense_map::DenseMap::new(),
        )
    }

    fn registry_with_cap(
        cap: u16,
    ) -> (
        transport_cost::TransportCostConfigRegistry,
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        let mut registry = transport_cost::TransportCostConfigRegistry::new();
        let config_id = registry.add(transport_cost::TransportCostConfig {
            max_drone_capacity: cap,
            ..transport_cost::TransportCostConfig::default()
        });
        let mut ids = factory_core::utils::dense_map::DenseMap::new();
        ids.insert(DroneNetworkId(0), config_id);
        (registry, ids)
    }

    #[test]
    fn generate_demand_requests_global_cap_splits_requests() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(20);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 5);
        for demand in &demands {
            assert_eq!(demand.quantity, 20);
        }
    }

    #[test]
    fn generate_demand_requests_global_cap_tighter_than_slot_max() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(10);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 10);
        for demand in &demands {
            assert_eq!(demand.quantity, 10);
        }
    }

    #[test]
    fn generate_demand_requests_slot_max_tighter_than_global_cap() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(30);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 4);
        for demand in &demands {
            assert_eq!(demand.quantity, 25);
        }
    }

    #[test]
    fn generate_demand_requests_zero_global_cap_means_no_limit() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(0);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }
}
