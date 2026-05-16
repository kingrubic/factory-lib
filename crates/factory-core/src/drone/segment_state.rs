//! Segment-local spatial/port state (factory-spatial extraction, Step 4a).
//!
//! The legacy `SegmentDroneState` is split into:
//!
//! * [`SegmentPortState`] — the belt-coupled **core port endpoint**:
//!   `station_arrays` (`StationSlots` inventory/transfer, drone-count
//!   reservoirs, `StationConfig`, power-consumer ids, the port's own
//!   sleep/wake + tombstone bookkeeping) and the generic per-segment
//!   `effect_apply_queue`. Stays in `factory-core`.
//! * [`SegmentSpatialState`] — the scheduler-facing state: `drone_queues`
//!   (IPC double-buffer + supplier cache) and `pending_requests` (the
//!   `RequestId → reserved_qty` ledger). Relocates to `factory-spatial`
//!   in Step 4c-ii.
//!
//! Both are sibling fields of `Segment` (`port_state` before
//! `spatial_state`). Methods that touch *both* structs are free
//! `pub(crate)` functions taking disjoint `&mut` borrows so the legacy
//! `SegmentDroneState` method bodies are reproduced **statement-for-
//! statement** (only `self.station_arrays`/`self.effect_apply_queue` →
//! `port.*` and `self.drone_queues`/`self.pending_requests` →
//! `spatial.*`). This is a pure field-relocation + rename: no statement,
//! branch, ordering key, wake call, or arithmetic changes — byte-
//! identical `wake_traj`; the `Segment` rkyv field order changes
//! (`station_arrays, effect_apply_queue, drone_queues, pending_requests`)
//! so `SAVE_VERSION` bumps and `state_traj` re-records (Step 4a, see
//! `step4-design-woolly-zebra.md` §4).

use std::collections::BTreeMap;

use crate::power::StationPowerBuffers;
use factory_types::{
    DroneNetworkId, PowerConsumerId, RequestId, SegmentId, StationId, StationRef, StationSlotId,
    Ticks, TransportCostConfigId, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::config::{self, StationConfig};
use super::effect::{
    AppliedPortWithdraw, CoreCorrelationId, CoreEffect, CorePort, EffectKind, EnqueuedEffect,
    PortSupplyObservable, StationDroneDir,
};
use super::messages::{CapacityUpdate, DemandRequest};
use super::queues::{DroneQueues, PendingRequest};
use super::station::{SegmentStationArrays, StationSlotOps};
use super::{
    CAPACITY_BROADCAST_INTERVAL, DEMAND_REQUEST_TIMEOUT, SUB_THRESHOLD_DEMAND_RETRY_TICKS,
};

/// Information about a demand slot that needs items.
struct DemandSlotInfo {
    slot_id: StationSlotId,
    item_type: factory_types::ItemType,
    available: u16,
    min_batch_size: u16,
    max_batch_size: u16,
}

// =============================================================================
// SegmentPortState — the belt-coupled core port endpoint
// =============================================================================

/// Segment-local **core port endpoint**: station storage + the generic
/// effect-apply queue. Stays in `factory-core` (the belt drain target).
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentPortState {
    /// Segment-local station storage (SoA for performance).
    station_arrays: SegmentStationArrays,
    /// Per-segment generic effect-apply queue (Step 1 of the
    /// factory-spatial extraction; replaces the legacy
    /// `BTreeMap<Ticks, Vec<(DroneEventKind, FlightInfo)>>`).
    ///
    /// Keyed by the absolute tick at which the queued effect should
    /// fire. Each entry is an [`EnqueuedEffect`] — a drone-agnostic
    /// [`CoreEffect`] plus the [`CoreCorrelationId`] (so the cancel
    /// lane can sweep a flight's effects) and an [`EffectKind`] tag
    /// (so the per-disposition kind-mask sweeps selectively).
    ///
    /// Drained at the segment pre-phase by
    /// [`crate::world::Segment::drain_and_process_drone_events_at`]
    /// and consumed by [`apply_core_effect`]. Cancellations sweep
    /// through [`SegmentPortState::sweep_effects`] before the next
    /// pre-phase, with optional re-queue at `new_return_tick` for the
    /// [`crate::drone::messages::FlightDisposition::Converted`]
    /// disposition.
    ///
    /// **BTreeMap** for deterministic iteration order across server
    /// and client mirrors. Inner `Vec` order is retained — within a
    /// tick the queue effectively orders effects by ingest order; per
    /// the design, no two effects on the same segment+tick depend on
    /// each other (they target disjoint slots / counters or the same
    /// counter monotonically).
    ///
    /// Serialized so snapshots preserve scheduled effects past a
    /// resync barrier.
    effect_apply_queue: BTreeMap<Ticks, Vec<EnqueuedEffect>>,
}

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
}

impl Default for SegmentPortState {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for SegmentSpatialState {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentPortState {
    /// Creates a new empty port state.
    pub fn new() -> Self {
        Self {
            station_arrays: SegmentStationArrays::new(),
            effect_apply_queue: BTreeMap::new(),
        }
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    pub fn station_arrays(&self) -> &SegmentStationArrays {
        &self.station_arrays
    }

    pub fn station_arrays_mut(&mut self) -> &mut SegmentStationArrays {
        &mut self.station_arrays
    }

    // =========================================================================
    // Generic effect-apply queue (Step 1 of the factory-spatial extraction)
    // =========================================================================
    //
    // The effect-apply queue is the segment-side counterpart to the
    // server's `FlightInfo` broadcasts: each broadcast resolves
    // locally (via `Universe::enqueue_flight_events`) into 2-4 generic
    // `CoreEffect`s (Dispatch/Pickup/Delivery/Return), enqueued at the
    // wire-supplied tick. The segment pre-phase drains and applies
    // them in order, then reconstructs the Pickup capacity rebroadcast
    // from the per-tick applied log.

    /// Enqueues an effect to apply at `tick`. The caller
    /// (`Universe::enqueue_flight_events` / the `Converted` cancel
    /// re-queue) is responsible for routing the effect onto the
    /// segment that owns its port (the apply re-checks defensively).
    pub fn enqueue_effect(&mut self, tick: Ticks, effect: EnqueuedEffect) {
        self.effect_apply_queue
            .entry(tick)
            .or_default()
            .push(effect);
    }

    /// Removes and returns all effects scheduled at exactly `tick`.
    /// Returns an empty `Vec` if there are no effects for the tick.
    pub fn drain_effects_at(&mut self, tick: Ticks) -> Vec<EnqueuedEffect> {
        self.effect_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Drops queued effects whose [`CoreCorrelationId`] matches
    /// `correlation` and whose [`EffectKind`] is in `kinds`. Used by
    /// every cancellation disposition in
    /// [`crate::world::Universe::apply_demand_expired`] — the kind
    /// mask narrows to the effects the disposition sweeps
    /// (`OwnerKilledOutbound` → all four; `OwnerKilledReturning` →
    /// `Return`; `Converted` → Pickup/Delivery/Return then re-queues a
    /// new `Return` at `new_return_tick`; `AgedOut` → empty mask =
    /// no-op).
    ///
    /// Byte-identical to the legacy `(network_id, flight_id)` + kind
    /// filter: a flight is created from exactly one `DemandRequest`,
    /// so its `correlation` (== `FlightInfo.request_id`) uniquely keys
    /// all of its queued effects (see [`CoreCorrelationId`]).
    pub fn sweep_effects(&mut self, correlation: CoreCorrelationId, kinds: &[EffectKind]) {
        for effects in self.effect_apply_queue.values_mut() {
            effects.retain(|ee| !(ee.correlation == correlation && kinds.contains(&ee.kind)));
        }
        self.effect_apply_queue.retain(|_, v| !v.is_empty());
    }

    /// `PortReserve` primitive: `+= reserved_incoming`. **No wake.**
    /// Returns `false` iff the slot/station vanished (the in-place
    /// demand-gen caller uses this to `break`, mirroring the legacy
    /// `slot_reserve_incoming` bool). Shared by the queued effect lane
    /// ([`apply_core_effect`]) and the in-place demand-gen
    /// reservation — applied **in place at the same point** as the
    /// legacy `slot_reserve_incoming` (Step 1 does NOT defer it to the
    /// next tick; the deferred phase-7 form is Step 2's
    /// explicit-driver-phase work).
    fn apply_port_reserve(&mut self, port: CorePort, qty: u16) -> bool {
        self.station_arrays
            .slot_reserve_incoming(port.port.station, port.port.slot, qty)
    }

    /// Snapshots the exact port-supply observables a `CapacityUpdate`
    /// is built from, in the **same read order** as the legacy
    /// `broadcast_slot_capacity`. Captured immediately after a
    /// `PortWithdraw`'s item-count decrement so any same-tick earlier
    /// `StationDrone` on this station is already reflected — identical
    /// to today's synchronous read.
    ///
    /// `config(station).is_none()` ⇒ `station_present = false`, which
    /// makes [`SegmentSpatialState::rebuild_pickup_broadcasts`] skip
    /// the push, reproducing the legacy early-return (no rebroadcast).
    fn snapshot_supply_observable(
        &self,
        station_id: StationId,
        slot_id: StationSlotId,
        power_buffers: &StationPowerBuffers,
    ) -> PortSupplyObservable {
        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        let available = self
            .station_arrays
            .slot_available_to_supply(station_id, slot_id)
            .unwrap_or(0);

        let Some(config) = self.station_arrays.config(station_id) else {
            return PortSupplyObservable {
                station_present: false,
                available: 0,
                push_enabled: false,
                available_local_drones: 0,
                available_global_drones: 0,
                coordinates,
                network_id,
                available_energy: 0,
            };
        };

        let push_enabled = config
            .slots
            .get(slot_id.0 as usize)
            .is_some_and(|s| s.is_push_enabled());

        let available_local_drones = self.station_arrays.available_drones(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = power_buffers.buffer_level(consumer_id);

        let available_global_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, TransportMode::Global);

        PortSupplyObservable {
            station_present: true,
            available,
            push_enabled,
            available_local_drones,
            available_global_drones,
            coordinates,
            network_id,
            available_energy,
        }
    }

    // =========================================================================
    // Station Management
    // =========================================================================

    /// Adds a station to this port state and returns its local ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the StationId
    ///
    /// The caller (Segment) is responsible for constructing the StationRef.
    pub fn add_station(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        coordinates: factory_spatial_types::GlobalPosition,
        network_id: DroneNetworkId,
        consumer_id: PowerConsumerId,
    ) -> StationId {
        self.station_arrays
            .add(segment, config, coordinates, network_id, consumer_id)
    }

    /// Collects demand slot information including min_batch and max_batch for each slot.
    fn collect_demand_slots_with_min_batch(&self, station_id: StationId) -> Vec<DemandSlotInfo> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx as u32);
            if let Some(available) = self
                .station_arrays
                .slot_available_to_receive(station_id, slot_id, slot_config.capacity)
                .filter(|&n| n > 0)
            {
                slots.push(DemandSlotInfo {
                    slot_id,
                    item_type,
                    available,
                    min_batch_size: slot_config.min_batch_size,
                    max_batch_size: slot_config.max_batch_size,
                });
            }
        }
        slots
    }
}

impl SegmentSpatialState {
    /// Creates a new empty spatial state.
    pub fn new() -> Self {
        Self {
            drone_queues: DroneQueues::new(),
            pending_requests: BTreeMap::new(),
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
pub(crate) fn apply_core_effect(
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
            let observable =
                port.snapshot_supply_observable(cp.port.station, cp.port.slot, power_buffers);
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
            port.station_arrays.wake(cp.port.station, None);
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
                    port.station_arrays
                        .dispatch_drone_for_mode(owner.port.station, mode);
                }
                StationDroneDir::In => {
                    port.station_arrays
                        .return_drone_for_mode(owner.port.station, mode);
                    port.station_arrays.wake(owner.port.station, None);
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
pub(crate) fn generate_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffers: &StationPowerBuffers,
    cost_registry: &config::TransportCostConfigRegistry,
    network_config_ids: &crate::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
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
    let station_arrays = &mut port.station_arrays;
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
            station_arrays.wake(pr.station_id, None);
            false
        } else {
            true
        }
    });

    for station_idx in 0..port.station_arrays.len() {
        let station_id = StationId::new(station_idx as u16);

        // Process timed wakes
        if port.station_arrays.wake_at_tick(station_id) <= current_tick {
            port.station_arrays.wake(station_id, None);
        }

        if !port.station_arrays.is_awake(station_id) {
            continue;
        }

        // No actionable demand → sleep (with timed retry for sub-threshold demand)
        if !port.station_arrays.has_actionable_demand(station_id) {
            if port.station_arrays.has_sub_threshold_demand(station_id) {
                port.station_arrays
                    .schedule_wake(station_id, current_tick + SUB_THRESHOLD_DEMAND_RETRY_TICKS);
            }
            port.station_arrays.sleep(station_id);
            continue;
        }

        let network_id = port.station_arrays.network_id(station_id);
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
        port.station_arrays.sleep(station_id);

        if !generated {
            // Had demand space but no supplier in cache → timed retry
            port.station_arrays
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
    let network_id = port.station_arrays.network_id(station_id);
    let demander_coords = port.station_arrays.coordinates(station_id);
    let consumer_id = port.station_arrays.power_consumer_id(station_id);

    // Drone availability for both modes. Counts (not flags) so the
    // network's `schedule_pull_trips` can reserve drones across
    // multiple matched demands from this demander in a single
    // scheduling pass.
    let available_local_drones = port.station_arrays.available_drones(station_id);
    let available_global_drones = port
        .station_arrays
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
pub(crate) fn maybe_broadcast_capacity_updates(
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

    let coordinates = port.station_arrays.coordinates(station_id);
    let network_id = port.station_arrays.network_id(station_id);

    // Station-level info (shared across all slots)
    let available_local_drones = port.station_arrays.available_drones(station_id);
    let available_global_drones = port
        .station_arrays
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
    use crate::drone::config::{StationConfig, StationSlotConfig};
    use crate::power::StationPowerBuffers;
    use factory_spatial_types::GlobalPosition;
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
            .with_drones(3)
            .with_energy_buffer_capacity(10000)
            .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        port.add_station(
            segment_id(),
            config,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            consumer_id,
        );

        power_buffers.add_energy(consumer_id, 10000);

        let supplier = StationRef {
            segment: SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let update = crate::drone::messages::CapacityUpdate {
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
        config::TransportCostConfigRegistry,
        crate::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        (
            config::TransportCostConfigRegistry::new(),
            crate::utils::dense_map::DenseMap::new(),
        )
    }

    fn registry_with_cap(
        cap: u16,
    ) -> (
        config::TransportCostConfigRegistry,
        crate::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        let mut registry = config::TransportCostConfigRegistry::new();
        let config_id = registry.add(config::TransportCostConfig {
            max_drone_capacity: cap,
            ..config::TransportCostConfig::default()
        });
        let mut ids = crate::utils::dense_map::DenseMap::new();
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
