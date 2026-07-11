//! Drone network for coordinating logistics between stations.
//!
//! A drone network groups stations that can exchange items via drones.
//! Matching is distance-based: closest supplier/demander is preferred.
//!
//! The network owns an authoritative SupplierCache that is updated from segment
//! capacity broadcasts at the sync barrier. This enables parallel execution:
//! segments can run independently while the network processes requests using
//! its (slightly stale) cached view of capacities.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::cache::{SupplierCache, SupplierCandidate};
use crate::flight::{FlightArrays, FlightCleanupDisposition, FlightRequest};
use crate::messages::{
    CancelOp, CapacityUpdate, DemandRequest, DispatchFailure, FlightDirection, FlightDisposition,
    FlightInfo,
};
use crate::transport::TransportDistance;
use crate::transport_cost::TransportCostConfig;
use factory_core::power::node_graph::bump_generation_on_allocate;
use factory_core::utils::DenseMap;
use factory_spatial::GlobalPosition;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId,
    RequestId, SegmentId, SlotBankId, SlotBankRef, SlotId, Ticks, TransportCostConfigId,
    TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// A **carry-home** candidate: a `Converted` PUSH flight's
/// cargo-bearing identity, captured at the network-level station-removal
/// cleanup where the (deliberately un-exposed) `FlightArrays` row is live.
///
/// `DroneNetwork::cleanup_for_removed_station` returns one per `Converted`
/// PUSH flight; the `SpatialSim` carry-home composer
/// (`cleanup_drone_network_for_removed_station`) then gates each on the
/// **cargo-aboard** test (a pending `PortDeposit` for the correlation with
/// the paired `PortWithdraw` no longer pending) and, only when aboard,
/// enqueues + broadcasts a `BouncedRedeposit` returning the cargo to
/// `(station, slot)`. A pre-pickup flight (B′) fails the gate and carries
/// nothing — the candidate is *necessary but not sufficient*.
///
/// Server-internal handoff only — never serialized or sent on the wire
/// (the carry-home rides the existing `BouncedRedeposit` carrier). `pub`
/// only because the `pub` [`DroneNetwork::cleanup_for_removed_station`]
/// returns it (and integration tests drive that method); not a
/// replicated / saved type.
#[derive(Debug, Clone, Copy)]
pub struct CarryHomeRedeposit {
    /// The flight's correlation (`= RequestId`).
    pub correlation: RequestId,
    /// Owner/supplier segment — where the redirect deposit lands.
    pub origin_seg: SegmentId,
    /// Owner/supplier station.
    pub station: SlotBankId,
    /// Supplier slot the cargo returns to (`FlightInfo.src_slot`).
    pub slot: SlotId,
    /// Item type carried home.
    pub item: ItemType,
    /// Quantity carried home.
    pub qty: u16,
    /// The far demander segment — where the pending `PortDeposit` lives
    /// (the cargo-aboard "deposit present" probe site).
    pub demander_segment: SegmentId,
    /// `Converted.new_return_tick` — the redirect's `at_tick` base
    /// (future-stamped `max(_, now + 1)` by the composer).
    pub new_return_tick: Ticks,
}

/// Slot-reusing allocator backing `DroneNetworkId` with `DenseMap::allocate`.
///
/// Mirrors `PowerNetAlloc` / `FluidNetAlloc`. `SpatialSim::remove_drone_network`
/// frees slots, so the free list is LIVE: `allocate` reuses the lowest freed
/// index first (the deterministic read-after-apply mint every peer
/// reproduces) and bumps the reused slot's entry in the
/// `drone_network_generations` sidecar (`SpatialSim.drone_network_generations`)
/// — the wire-ABA generation the network-addressed ops validate against.
///
/// Callers pass the constructed `DroneNetwork` (with a placeholder id);
/// the allocator takes ownership, asks `DenseMap::allocate` for a slot,
/// and re-stamps the network's id to the slot id via `set_id`.
pub struct DroneNetAlloc<'a> {
    pub networks: &'a mut DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    pub generations: &'a mut Vec<u16>,
}

impl<'a> DroneNetAlloc<'a> {
    pub fn new(
        networks: &'a mut DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
        generations: &'a mut Vec<u16>,
    ) -> Self {
        Self {
            networks,
            generations,
        }
    }

    /// Allocates a new `DroneNetworkId` slot and installs the given
    /// network at that id (restamping its internal id). Bumps the
    /// generation sidecar on slot reuse. Returns the allocated id.
    pub fn allocate(&mut self, mut network: DroneNetwork) -> DroneNetworkId {
        let placeholder = Arc::new(Mutex::new(DroneNetwork::new(
            DroneNetworkId(0),
            network.transport_cost_config_id,
        )));
        let id = self.networks.allocate(placeholder);
        network.set_id(id);
        *self
            .networks
            .get_mut(id)
            .expect("slot just allocated")
            .lock()
            .expect("drone network lock poisoned") = network;
        bump_generation_on_allocate(self.generations, id.idx());
        debug_assert_eq!(
            self.generations.len(),
            self.networks.capacity(),
            "drone_network_generations sidecar desynced from drone_networks after DroneNetAlloc::allocate",
        );
        id
    }
}

/// Batch of cancel-lane ops. Each [`CancelOp`] is
/// self-contained (carries its own `demander_segment` + the
/// emission-composed flight ref); the wire-emit phase fans these out
/// to both endpoint worlds via the per-flight broadcast filter (see
/// `factory-server::bucket_drone_outputs_by_world`).
pub type CancelBatch = Vec<CancelOp>;

/// Batch of [`FlightInfo`] payloads emitted by the scheduler. One
/// entry per scheduled flight — broadcast to every client whose
/// `assigned_worlds` covers either `flight.src.world` or
/// `flight.dst.world` (no per-target-segment routing).
pub type FlightInfoBatch = Vec<FlightInfo>;

/// A network of logistics stations that can exchange items via drones.
///
/// Networks are independent - stations can only send drones to other stations
/// in the same network. Each network tracks its own current tick for scheduling.
///
/// The network maintains an authoritative supplier cache for matching demand
/// requests to the closest suitable suppliers, and owns its own FlightArrays
/// for tracking in-flight drones (enabling parallel network processing).
///
/// Transport costs are determined by a [`TransportCostConfig`] referenced by
/// `transport_cost_config_id` from the Universe's `TransportCostConfigRegistry`.
///
/// **Ownership contract (the scheduler pipeline).** During a
/// driver tick the persistent scheduler worker owns this state from the
/// `pre_core` hand-off to the `post_core` barrier; an
/// `Arc<Mutex<DroneNetwork>>` escaped via
/// `SpatialSim::drone_networks_iter` must not be accessed (reads
/// included) for the full `tick()` duration — see that method's doc.
/// All mutators below are driver-/worker-side only.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DroneNetwork {
    /// Network identifier.
    id: DroneNetworkId,
    /// Current simulation tick.
    current_tick: Ticks,
    /// Authoritative supplier cache for this network.
    /// Updated at sync barrier from segment capacity broadcasts.
    supplier_cache: SupplierCache,
    /// Construction-static coordinates of every station in this network.
    /// Written at station-add (and backfilled at network
    /// creation for stations committed before this network existed),
    /// dropped on station/segment removal. The scheduler's `find_*`
    /// match resolves both the supplier candidate's and the demander's
    /// coordinates from here, so `StationMeta` / `CapacityUpdate` /
    /// `DemandRequest` no longer re-ship or re-store the static datum.
    /// `BTreeMap` for deterministic iteration/serialization.
    station_coords: BTreeMap<SlotBankRef, GlobalPosition>,
    /// Network-local flight tracking (SoA storage for in-flight drones).
    flight_arrays: FlightArrays,
    /// Pending demand requests awaiting scheduling.
    /// Key: RequestId allows multiple concurrent requests per (demander, slot).
    ///
    /// **BTreeMap** for deterministic iteration. The schedule_*_trips paths
    /// already explicitly sort candidate keys, but using a sorted map makes
    /// future iteration sites safe by default — important for lockstep
    /// multiplayer.
    pending_demands: BTreeMap<RequestId, DemandRequest>,
    /// Dispatched demands awaiting confirmation or failure.
    /// Tracks demands that were dispatched but not yet confirmed delivered.
    /// On dispatch failure, moved back to pending_demands for re-scheduling.
    pending_dispatches: BTreeMap<RequestId, DemandRequest>,
    /// Transport cost config ID for this network (references registry in Universe).
    transport_cost_config_id: TransportCostConfigId,
}

impl DroneNetwork {
    /// Creates a new drone network with the given ID and transport cost config.
    pub fn new(id: DroneNetworkId, transport_cost_config_id: TransportCostConfigId) -> Self {
        Self {
            id,
            current_tick: 0,
            supplier_cache: SupplierCache::new(),
            station_coords: BTreeMap::new(),
            flight_arrays: FlightArrays::new(),
            pending_demands: BTreeMap::new(),
            pending_dispatches: BTreeMap::new(),
            transport_cost_config_id,
        }
    }

    /// Registers (or overwrites — `SlotBankId` reuse) a station's
    /// construction-static coordinates in this network's registry.
    /// Called at station-add (when this network exists) and at
    /// this network's creation backfill.
    pub fn register_station_coords(&mut self, station: SlotBankRef, coords: GlobalPosition) {
        self.station_coords.insert(station, coords);
    }

    /// Drops a station's registry entry (station removal). No-op if absent.
    pub fn drop_station_coords(&mut self, station: SlotBankRef) {
        self.station_coords.remove(&station);
    }

    /// Drops every registry entry on a removed segment (segment removal).
    pub fn drop_station_coords_for_segments(
        &mut self,
        removed: &std::collections::BTreeSet<SegmentId>,
    ) {
        self.station_coords
            .retain(|station, _| !removed.contains(&station.segment));
    }

    /// Resolves a station's construction-static coordinates. `None` if the
    /// station has no registry entry (mid-removal, or never registered).
    pub fn station_coords(&self, station: SlotBankRef) -> Option<GlobalPosition> {
        self.station_coords.get(&station).copied()
    }

    // There are deliberately NO `flight_arrays` / `flight_arrays_mut`
    // accessors. The scheduler-internal `FlightArrays` is reachable
    // only through `&mut self.flight_arrays` inside `DroneNetwork`'s
    // own impls — no external read paths. Maintains the client-side
    // opacity contract (`docs/claude/drone-subsystem.md` §7):
    // client mirrors carry the SoA in their
    // snapshot for resync continuity, but reading it would surface
    // post-snapshot scheduler drift.

    /// Returns the network ID.
    pub fn id(&self) -> DroneNetworkId {
        self.id
    }

    /// Overwrites the network's id. Only valid inside the `DroneNetAlloc`
    /// allocator: a drone network is constructed with a placeholder id,
    /// then `DenseMap::allocate` decides the actual slot, and this
    /// setter re-stamps the id to match. Do not call from elsewhere.
    pub(crate) fn set_id(&mut self, id: DroneNetworkId) {
        self.id = id;
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Advances the network tick.
    pub fn advance_tick(&mut self) {
        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Sets the current tick (for synchronization with Universe).
    pub fn set_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
    }

    /// Returns the transport cost config ID for this network.
    pub fn transport_cost_config_id(&self) -> TransportCostConfigId {
        self.transport_cost_config_id
    }

    /// Sets the transport cost config ID for this network.
    pub fn set_transport_cost_config_id(&mut self, id: TransportCostConfigId) {
        self.transport_cost_config_id = id;
    }

    // No `supplier_cache` accessor either, for the same reason as
    // `flight_arrays` (see comment above). The cache stays internal
    // to scheduler paths inside this impl block; downstream code has
    // no read access.

    /// Ingests capacity updates from segment broadcasts.
    ///
    /// Called at the sync barrier to update the network's authoritative cache
    /// with the latest supplier capacities from all segments.
    pub fn ingest_capacity_updates(&mut self, updates: &[CapacityUpdate]) {
        self.supplier_cache.apply_updates(updates);
    }

    // =========================================================================
    // Demand-based scheduling
    // =========================================================================

    /// Cleans up every reference this network holds to `removed` — the
    /// station has been tombstoned at the segment layer and the network
    /// must purge its scheduler state to match.
    ///
    /// Contract:
    ///
    /// * Drones owned by `removed` are removed (cargo lost) — the
    ///   flight slot is freed and no `DroneReturn` fires (the owner
    ///   is gone).
    /// * Drones whose far endpoint (`far_station`) is `removed`
    ///   (mid-Outbound) are converted to `Returning`; the drone goes
    ///   home empty.
    /// * Drones already returning are unaffected — the far endpoint is
    ///   post-delivery vestigial; the drone goes to `owner`.
    ///
    /// Drops:
    /// * `pending_demands` entries where the demander matches.
    /// * `pending_dispatches` entries where the demander matches *or*
    ///   where the corresponding flight was killed/converted by
    ///   `FlightArrays::cleanup_for_removed_station`.
    /// * `supplier_cache` entries where the supplier matches.
    ///
    /// Returns a self-contained [`CancelOp`] entry per affected flight.
    /// Each entry carries its own
    /// `demander_segment` + the emission-composed flight ref and is
    /// broadcast per-flight at the wire-emit phase: clients whose
    /// `assigned_worlds` covers either endpoint world receive a copy
    /// and apply through `SpatialSim::queue_cancel`.
    ///
    /// Disposition matrix (per `docs/claude/drone-subsystem.md`
    /// §"Cancellation"):
    ///
    /// | Case | Emitted disposition |
    /// |---|---|
    /// | Pre-dispatch demand, demander==removed | (none — the segment-mutation pipeline already cleared `pending_requests` synchronously via `apply_removal`) |
    /// | Owner-removed Outbound flight | `OwnerKilledOutbound` |
    /// | Owner-removed Returning flight | `OwnerKilledReturning` |
    /// | Outbound flight converted (far endpoint removed) | `Converted { new_return_tick }` |
    ///
    /// `current_tick` is used to compute the new `arrival_tick` for
    /// converted flights (one full one-way travel back to the owner —
    /// same calculation `advance_flights` uses for normal return-leg
    /// transitions).
    ///
    /// Returns `(cancels, carry_home)`: the `CancelOp`s above plus one
    /// [`CarryHomeRedeposit`] per `Converted` **PUSH** flight (the only
    /// disposition whose owner survives *and* carries cargo).
    /// The flight-private `(owner_slot, item, qty)` are captured here
    /// (where `flight_arrays` is live) for the `SpatialSim` composer,
    /// which gates each on the cargo-aboard test before enqueuing.
    pub fn cleanup_for_removed_station(
        &mut self,
        removed: SlotBankRef,
        current_tick: Ticks,
        drone_pipeline_delay: Ticks,
    ) -> (Vec<CancelOp>, Vec<CarryHomeRedeposit>) {
        let mut demand_expirations: Vec<CancelOp> = Vec::new();
        // carry-home candidates for `Converted` PUSH flights
        // (the only disposition+direction whose owner survives and whose
        // cargo can ride home). The `SpatialSim` composer gates each on
        // the cargo-aboard test before enqueuing the redirect.
        let mut carry_home: Vec<CarryHomeRedeposit> = Vec::new();

        // 1. Drop pending demands the removed station originated. No
        //    CancelOp emission — the segment-mutation pipeline
        //    has already cleared the demander's `pending_requests`
        //    synchronously (`apply_removal` retains by station_id),
        //    and no wire events for these requests can be in flight
        //    (the scheduler hasn't run to emit any FlightInfo yet).
        self.pending_demands
            .retain(|_, demand| demand.demander != removed);

        // 2. Walk in-flight drones, kill or convert per the contract,
        //    and emit a self-contained CancelOp for every disposition so
        //    destination-only / source-only clients can update their
        //    local `active_flights` registry and segment apply queues.
        //    The flight layer has already chosen kill-vs-convert; we
        //    only consume the disposition here.
        let flight_cleanup = self
            .flight_arrays
            .cleanup_for_removed_station(removed, current_tick);
        // Stamp apply_at_tick offset by drone_pipeline_delay so the
        // universe-level apply queue drains the cancellation on a
        // future segment pre-phase rather than the same tick the
        // cleanup ran on.
        let apply_tick = current_tick.wrapping_add(drone_pipeline_delay);

        for entry in &flight_cleanup {
            self.pending_dispatches.remove(&entry.request_id);
            let disposition = match entry.disposition {
                FlightCleanupDisposition::OwnerKilledOutbound => {
                    FlightDisposition::OwnerKilledOutbound
                }
                FlightCleanupDisposition::OwnerKilledReturning => {
                    FlightDisposition::OwnerKilledReturning
                }
                FlightCleanupDisposition::Converted => FlightDisposition::Converted {
                    new_return_tick: entry.new_return_tick,
                },
            };
            // a `Converted` PUSH flight's owner (the supplier)
            // survives — capture its cargo identity so the composer can
            // carry it home. PULL `Converted` (far supplier removed,
            // pre-pickup) carries nothing; the other dispositions remove
            // the owner (drop + notify).
            if matches!(entry.disposition, FlightCleanupDisposition::Converted)
                && entry.flight.direction == FlightDirection::Push
            {
                carry_home.push(CarryHomeRedeposit {
                    correlation: entry.request_id,
                    origin_seg: entry.flight.src_segment,
                    station: entry.flight.src_station,
                    slot: entry.owner_slot,
                    item: entry.item_type,
                    qty: entry.quantity,
                    demander_segment: entry.demander_segment,
                    new_return_tick: entry.new_return_tick,
                });
            }
            demand_expirations.push(CancelOp {
                correlation: entry.request_id,
                network_id: entry.network_id,
                flight_id: entry.flight_id,
                demander_segment: entry.demander_segment,
                disposition,
                apply_at_tick: apply_tick,
                // Self-contained: composed where the FlightArrays row
                // is live. Every cleanup
                // entry IS a flight ⇒ always `Some`.
                flight: Some(entry.flight),
                // This composer cannot see the driver's
                // `pending_outputs`; the flag is stamped at the single
                // SpatialSim buffering funnel
                // (`cleanup_drone_network_for_removed_station`).
                target_never_enqueued: false,
            });
        }

        // 3. Defensive sweep: any pending_dispatches with the removed
        //    station as demander that the flight walk somehow missed.
        //    Every dispatched request has a flight, and the flight
        //    walk handles all matching flights — so this should never
        //    remove anything. A debug assertion catches the assumption
        //    breaking; in release we still scrub to keep the network
        //    consistent.
        let dispatches_before = self.pending_dispatches.len();
        self.pending_dispatches
            .retain(|_, demand| demand.demander != removed);
        debug_assert_eq!(
            dispatches_before,
            self.pending_dispatches.len(),
            "cleanup_for_removed_station: post-flight pending_dispatches sweep \
             removed entries the flight walk missed for {removed:?} — flight \
             tracking and pending_dispatches have diverged"
        );

        // 4. Drop supplier-cache entries pointing at the removed
        //    station so future scheduling cycles can't match new
        //    demands to it.
        self.supplier_cache.drop_supplier_entries(removed);

        // 5. Drop the station's coord-registry entry, so a
        //    reused slot can't be matched on the dead occupant's coords.
        self.drop_station_coords(removed);

        (demand_expirations, carry_home)
    }

    /// Drops the `(station, slot)` supplier-cache row (all item types)
    /// from this network's scheduler cache, returning the dropped
    /// count. The slot-keyed sibling of the per-station drop inside
    /// [`Self::cleanup_for_removed_station`] (step 4); driver-invoked
    /// from the config-change scrub at commit time, when a supply
    /// slot's item type or mode changes and its old item-keyed row would
    /// otherwise strand.
    pub fn drop_supplier_slot(&mut self, station: SlotBankRef, slot: SlotId) -> usize {
        self.supplier_cache
            .drop_supplier_slot_entries(station, slot)
    }

    /// Drops the scheduler-facing bookkeeping referencing any segment
    /// in `removed` — `pending_demands` / `pending_dispatches` entries
    /// whose demander lives there, and `supplier_cache` entries whose
    /// supplier does. Returns the total dropped-entry count.
    ///
    /// The client-mirror half of the wholesale-removal cleanup
    /// (`RemoveWorld` apply / segment removal): unlike
    /// [`Self::cleanup_for_removed_station`], this touches **no**
    /// flight state and emits **no** [`CancelOp`]s — a mirror's flight
    /// registry converges through the server's per-flight cancel wire
    /// path, and locally emitted cancels would diverge from that
    /// fan-out. Retained `pending_dispatches` entries cannot dangle:
    /// a [`DemandRequest`] names only the demander (no supplier
    /// field), so an entry whose demander survives holds no reference
    /// to the removed segments even when its flight's supplier was
    /// there (the server drops those via the flight walk; the wire
    /// cancel cleans the mirror's registry).
    ///
    /// On the server this runs as a defensive no-op after the station
    /// cascade (which already cleared every matching entry); the
    /// caller asserts the zero count.
    pub fn scrub_for_removed_segments(&mut self, removed: &BTreeSet<SegmentId>) -> usize {
        let maps_before = self.pending_demands.len() + self.pending_dispatches.len();
        self.pending_demands
            .retain(|_, demand| !removed.contains(&demand.demander.segment));
        self.pending_dispatches
            .retain(|_, demand| !removed.contains(&demand.demander.segment));
        let maps_dropped =
            maps_before - (self.pending_demands.len() + self.pending_dispatches.len());
        // Drop coord-registry entries on the removed segments.
        self.drop_station_coords_for_segments(removed);
        maps_dropped + self.supplier_cache.scrub_for_removed_segments(removed)
    }

    /// Ingests demand requests from segments.
    ///
    /// Each request is keyed by its unique `RequestId`, allowing multiple
    /// concurrent requests per (demander, slot) pair.
    pub fn ingest_demand_requests(&mut self, requests: &[DemandRequest]) {
        for request in requests {
            if request.network_id != self.id {
                continue; // Ignore requests for other networks
            }
            self.pending_demands.insert(request.request_id, *request);
        }
    }

    /// Returns the number of pending demand requests.
    pub fn pending_demand_count(&self) -> usize {
        self.pending_demands.len()
    }

    /// Drops demands that have aged past `expiry_ticks` without being scheduled
    /// and returns one `AgedOut` [`CancelOp`] (`flight: None`) per dropped
    /// entry, bucketed by the originating segment for routing back to the
    /// demander.
    ///
    /// Only `pending_demands` entries are considered — once a demand has been
    /// dispatched (moved to `pending_dispatches`) a flight is in progress and
    /// will deliver cargo, so the demander must keep its reservation alive.
    ///
    /// Run after `schedule_trips` so the latest scheduling pass has had a
    /// chance to consume the demand. The threshold should be strictly less
    /// than the segment-side `DEMAND_REQUEST_TIMEOUT` so this network-driven
    /// path is the primary cancellation mechanism.
    pub fn expire_old_demands(
        &mut self,
        expiry_ticks: Ticks,
        drone_pipeline_delay: Ticks,
    ) -> CancelBatch {
        let mut expired = CancelBatch::new();
        let current = self.current_tick;
        let net = self.id;
        // `apply_at_tick` is the universe tick at which the
        // server-local apply queue (and the equivalent client-side
        // ingest) should fire the cancellation. Offset by
        // drone_pipeline_delay so the queue drain lands on a future
        // pre-phase rather than the same tick that scheduled this
        // expiry.
        let apply_tick = current.wrapping_add(drone_pipeline_delay);
        self.pending_demands.retain(|&request_id, request| {
            if current.wrapping_sub(request.tick) > expiry_ticks {
                expired.push(CancelOp {
                    correlation: request_id,
                    network_id: net,
                    flight_id: FlightId::NONE,
                    demander_segment: request.demander.segment,
                    disposition: FlightDisposition::AgedOut,
                    apply_at_tick: apply_tick,
                    // AgedOut never had a flight; cancel() step 2
                    // returns before the sweep needs it.
                    flight: None,
                    // An age-based expiry sweeps
                    // `pending_demands` only — its request was never
                    // scheduled, so it can never target a
                    // decided-but-unenqueued flight in
                    // `pending_outputs` (those requests sit in
                    // `pending_dispatches`).
                    target_never_enqueued: false,
                });
                false
            } else {
                true
            }
        });
        expired
    }

    /// Emits an `AgedOut` [`CancelOp`] (`flight: None`) for **every** pending
    /// (un-scheduled) demand — the network-removal analog of
    /// [`Self::expire_old_demands`] with no age threshold (the whole network is
    /// going away). Each cancel releases the demander's
    /// `pending_request` + `reserved_incoming` and wakes the station on apply
    /// (both peers), so the reservation ledger this family exists to clear does
    /// not leak when the network vanishes.
    ///
    /// Reads only `pending_demands` — **never** `pending_dispatches` — so it
    /// touches neither in-flight flights (whose pre-enqueued segment-side legs
    /// complete deterministically) nor the decided-but-unenqueued flights
    /// still sitting in the driver's `pending_outputs` (the driver sweeps those
    /// separately, flagging `target_never_enqueued` for the enqueue-suppression
    /// pre-pass). `&self`: the whole network is dropped by the caller
    /// immediately after, so there is nothing to retain.
    ///
    /// `target_never_enqueued: false` — a pending demand was never scheduled, so
    /// its `request_id` cannot match a flight in `pending_outputs`; the driver's
    /// shared membership funnel re-stamps this uniformly anyway.
    pub fn expire_all_pending_demands_for_removal(&self, apply_at_tick: Ticks) -> CancelBatch {
        self.pending_demands
            .iter()
            .map(|(&request_id, request)| CancelOp {
                correlation: request_id,
                network_id: self.id,
                flight_id: FlightId::NONE,
                demander_segment: request.demander.segment,
                disposition: FlightDisposition::AgedOut,
                apply_at_tick,
                flight: None,
                target_never_enqueued: false,
            })
            .collect()
    }

    /// **Combined retain + emit** for re-homing a **surviving** station
    /// off this network (the departure half of the `SetStationNetwork`
    /// wire op): drops every pending (un-scheduled) demand whose demander
    /// is `station` AND returns one `AgedOut` [`CancelOp`] (`flight: None`)
    /// per removed demand so the demander-side `pending_requests`
    /// reservation releases at `apply_at_tick` on both peers.
    ///
    /// Neither existing helper does **both**:
    /// [`Self::cleanup_for_removed_station`]'s demand half retains without
    /// emitting (removal clears `pending_requests` synchronously
    /// elsewhere), and [`Self::expire_all_pending_demands_for_removal`]
    /// emits without removing (the whole network dies anyway). A re-home
    /// leaves this network **alive**, so a retain-less emit would let the
    /// surviving network re-collect and schedule the parked demands
    /// against a reservation the cancel already released —
    /// double-fulfillment.
    ///
    /// **Flight state is deliberately untouched.** A re-home is not a
    /// removal: the station survives, so its in-flight flights (baked to
    /// this network at schedule time) complete against the network's live
    /// rows. Only the un-scheduled `pending_demands` are dropped here.
    pub fn expire_pending_demands_for_station(
        &mut self,
        station: SlotBankRef,
        apply_at_tick: Ticks,
    ) -> Vec<CancelOp> {
        let mut expired = Vec::new();
        self.pending_demands.retain(|&request_id, request| {
            if request.demander == station {
                expired.push(CancelOp {
                    correlation: request_id,
                    network_id: self.id,
                    flight_id: FlightId::NONE,
                    demander_segment: request.demander.segment,
                    disposition: FlightDisposition::AgedOut,
                    apply_at_tick,
                    flight: None,
                    // Never scheduled ⇒ absent from `pending_outputs`; the
                    // driver's shared membership funnel re-stamps uniformly.
                    target_never_enqueued: false,
                });
                false
            } else {
                true
            }
        });
        expired
    }

    /// Drops every supplier-cache row pointing at `station` from this
    /// network's scheduler cache — the network-cache half of
    /// [`Self::cleanup_for_removed_station`] step 4, exposed for the
    /// `SetStationNetwork` departure sweep. Server-only scheduler state
    /// (the mirror never runs the scheduler and holds this cache only for
    /// resync continuity); the station survives, so no flight / coord
    /// teardown runs here — the caller transfers the coord-registry entry
    /// to the new network separately.
    pub fn drop_supplier_cache_entries(&mut self, station: SlotBankRef) {
        self.supplier_cache.drop_supplier_entries(station);
    }

    /// Schedules trips for pending demands using PULL-first, PUSH-fallback strategy.
    ///
    /// The `cost_config` is looked up from the Universe's `TransportCostConfigRegistry`
    /// using this network's `transport_cost_config_id`.
    ///
    /// Returns dispatch notifications and pickups:
    /// - dispatches: routed to the dispatcher's segment (demander for PULL, supplier for PUSH)
    /// - pickups: routed to the supplier's segment to decrement inventory
    ///
    /// Two-phase scheduling:
    /// 1. PULL phase: Demands where demander has available drones dispatch from demander
    /// 2. PUSH phase: Remaining demands try to find push-enabled suppliers with drones
    pub fn schedule_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_pipeline_delay: Ticks,
    ) -> FlightInfoBatch {
        let mut flights = Vec::new();

        // Phase 1: PULL - demanders with available drones
        flights.extend(self.schedule_pull_trips(cost_config, drone_pipeline_delay));

        // Phase 2: PUSH - suppliers with drones for remaining demands
        flights.extend(self.schedule_push_trips(cost_config, drone_pipeline_delay));

        flights
    }

    /// Phase 1: Schedule PULL trips for demanders that have available drones.
    ///
    /// Considers both Local and Global transport modes. Local is preferred for
    /// same-global-position trips (lower energy cost). Global is required for cross-global-position
    /// trips or when no local drone is available.
    ///
    /// Per-pass demander reservation: `DemandRequest.available_*_drones`
    /// and `available_energy` carry counts (not flags). We track a
    /// per-demander running balance across the pass so the same
    /// demander can't be matched against more drones / more energy
    /// than it physically has — over-scheduling is prevented up front
    /// rather than recovered from via `DispatchFailure` after the fact.
    fn schedule_pull_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_pipeline_delay: Ticks,
    ) -> FlightInfoBatch {
        let mut flights = Vec::new();
        let mut fulfilled_keys = Vec::new();
        // Per-demander remaining (local_drones, global_drones, energy)
        // for this scheduling pass. Initialized on first encounter from
        // the demand request's reported counts; decremented at each
        // match.
        let mut demander_budget: BTreeMap<SlotBankRef, (u16, u16, CompactEnergy)> = BTreeMap::new();

        // Collect candidate keys and sort by RequestId for deterministic processing order.
        // This is important because supplier_cache.decrement_capacity mutates state between
        // iterations, so processing order affects which demand matches which supplier.
        let mut candidates: Vec<_> = self
            .pending_demands
            .iter()
            .filter(|(_, r)| r.available_local_drones > 0 || r.available_global_drones > 0)
            .map(|(key, _)| *key)
            .collect();
        candidates.sort_unstable();

        for key in candidates {
            let request = self.pending_demands[&key];

            // Resolve the demander's construction-static coords from the
            // per-network registry (no longer carried on the
            // request). Skip a demand whose demander has no entry (it was
            // removed; its parked request is scrubbed at removal, so this is
            // defensive).
            let Some(demander_coords) = self.station_coords.get(&request.demander).copied() else {
                continue;
            };

            // The single best supplier decides this demand: the drone
            // scheduler holds no reconfiguration lock, so there is no skip
            // reason and the cheap single-best finder is used directly rather
            // than enumerating all candidates sorted for a fall-back. A
            // mid-flight supplier retype is caught by the withdraw-bounce
            // backstop, not by skipping the route here.
            let best_candidate = self.supplier_cache.find_supplier_any_global_position(
                request.item_type,
                request.quantity.min(request.min_batch),
                demander_coords,
                &self.station_coords,
            );

            if let Some(candidate) = best_candidate {
                let distance = TransportDistance::between(&demander_coords, &candidate.coordinates);

                // Read the demander's current per-pass budget.
                let budget = demander_budget.entry(request.demander).or_insert((
                    request.available_local_drones,
                    request.available_global_drones,
                    request.available_energy,
                ));
                let has_local = budget.0 > 0;
                let has_global = budget.1 > 0;
                let avail_energy = budget.2;

                // PULL: demander dispatches and owns the drone. A
                // transport-mode-infeasible budget (or a quantity reject inside
                // `fulfill_demand`) leaves the demand pending for a later pass.
                if let Some(transport_mode) = cost_config.determine_transport_mode(
                    distance,
                    has_local,
                    has_global,
                    avail_energy,
                ) && let Some(request_id) = Self::fulfill_demand(
                    &mut self.flight_arrays,
                    &mut self.supplier_cache,
                    self.id,
                    self.current_tick,
                    drone_pipeline_delay,
                    &request,
                    &candidate,
                    demander_coords,
                    distance,
                    transport_mode,
                    cost_config,
                    FlightDirection::Pull,
                    &mut flights,
                ) {
                    fulfilled_keys.push(request_id);
                    // Decrement the demander's running budget by exactly
                    // what fulfill_demand booked.
                    let energy_cost = cost_config
                        .cost_for_distance(distance)
                        .round_trip()
                        .energy_cost;
                    match transport_mode {
                        TransportMode::Local => budget.0 = budget.0.saturating_sub(1),
                        TransportMode::Global => budget.1 = budget.1.saturating_sub(1),
                    }
                    budget.2 = budget.2.saturating_sub(energy_cost);
                }
            }
        }

        Self::move_fulfilled(
            &mut self.pending_demands,
            &mut self.pending_dispatches,
            fulfilled_keys,
        );
        flights
    }

    /// Phase 2: Schedule PUSH trips for demands without demander drones.
    ///
    /// Find push-enabled suppliers that have available drones and sufficient energy.
    /// Same-global-position suppliers are preferred.
    fn schedule_push_trips(
        &mut self,
        cost_config: &TransportCostConfig,
        drone_pipeline_delay: Ticks,
    ) -> FlightInfoBatch {
        let mut flights = Vec::new();
        let mut fulfilled_keys = Vec::new();

        let min_energy_needed = |distance: TransportDistance| -> CompactEnergy {
            cost_config
                .cost_for_distance(distance)
                .round_trip()
                .energy_cost
        };

        // Collect candidate keys and sort by RequestId for deterministic processing order.
        let mut candidates: Vec<_> = self
            .pending_demands
            .iter()
            .filter(|(_, r)| r.available_local_drones == 0 && r.available_global_drones == 0)
            .map(|(key, _)| *key)
            .collect();
        candidates.sort_unstable();

        for key in candidates {
            let request = self.pending_demands[&key];

            // Resolve the demander's static coords from the registry;
            // skip if absent (mid-removal — request scrubbed).
            let Some(demander_coords) = self.station_coords.get(&request.demander).copied() else {
                continue;
            };

            let push_suppliers = self.supplier_cache.find_push_suppliers_any_global_position(
                request.item_type,
                request.quantity.min(request.min_batch),
                demander_coords,
                min_energy_needed,
                &self.station_coords,
            );

            for candidate in push_suppliers {
                let distance = TransportDistance::between(&candidate.coordinates, &demander_coords);

                let Some(transport_mode) = cost_config.determine_transport_mode(
                    distance,
                    candidate.available_local_drones > 0,
                    candidate.available_global_drones > 0,
                    candidate.available_energy,
                ) else {
                    continue;
                };

                // PUSH: supplier dispatches and owns the drone
                if let Some(request_id) = Self::fulfill_demand(
                    &mut self.flight_arrays,
                    &mut self.supplier_cache,
                    self.id,
                    self.current_tick,
                    drone_pipeline_delay,
                    &request,
                    &candidate,
                    demander_coords,
                    distance,
                    transport_mode,
                    cost_config,
                    FlightDirection::Push,
                    &mut flights,
                ) {
                    fulfilled_keys.push(request_id);
                    break;
                }
            }
        }

        Self::move_fulfilled(
            &mut self.pending_demands,
            &mut self.pending_dispatches,
            fulfilled_keys,
        );
        flights
    }

    /// Creates a flight and `FlightInfo` for a matched
    /// demand-supplier pair.
    ///
    /// Returns `Some(request_id)` if the demand was fulfilled, `None` if quantity was
    /// insufficient to meet the min_batch threshold.
    ///
    /// Takes individual fields instead of `&mut self` to allow callers to hold
    /// an immutable borrow on `self.pending_demands` while mutating other fields.
    #[allow(clippy::too_many_arguments)]
    fn fulfill_demand(
        flight_arrays: &mut FlightArrays,
        supplier_cache: &mut SupplierCache,
        network_id: DroneNetworkId,
        current_tick: Ticks,
        drone_pipeline_delay: Ticks,
        request: &DemandRequest,
        candidate: &SupplierCandidate,
        demander_coords: GlobalPosition,
        distance: TransportDistance,
        transport_mode: factory_types::TransportMode,
        cost_config: &TransportCostConfig,
        direction: FlightDirection,
        flights: &mut FlightInfoBatch,
    ) -> Option<RequestId> {
        let trip_cost = cost_config.cost_for_distance(distance).round_trip();
        let energy_cost = trip_cost.energy_cost;
        // Minimum 1-tick flight leg. A `travel_ticks == 0` flight
        // (co-located stations — the cost config allows it) would collapse
        // `dst_arrival_tick == return_tick == dispatch_tick`, putting the
        // (distance-based) PULL withdraw and its paired deposit in the SAME
        // wave — un-sweepable by the `post_core` withdraw-bounce react. The
        // floor keeps `deposit_tick >= withdraw_tick + 1` for both directions
        // so the paired deposit is always still pending when a bounce fires.
        // A flight leg taking >=1 tick is physically sensible; energy_cost
        // (distance-based) is unchanged.
        let travel_ticks = (trip_cost.travel_ticks / 2).max(1);
        // `Ticks` is `u32` (~4.25 years at 32 TPS); wrap never fires in
        // practice. `wrapping_*` matches the surrounding drone-module
        // convention (cf. `set_tick`, `expire_old_demands` aging math)
        // — wrap on add/sub for time-delta arithmetic. Keep these
        // consistent so a future audit doesn't have to reason about
        // mixed wrap/saturate semantics across the scheduler.
        let dispatch_tick = current_tick.wrapping_add(drone_pipeline_delay);
        let dst_arrival_tick = dispatch_tick.wrapping_add(travel_ticks);
        let return_tick = dispatch_tick.wrapping_add(travel_ticks.wrapping_mul(2));

        let mut quantity = request.quantity.min(candidate.available);
        if cost_config.max_drone_capacity > 0 {
            quantity = quantity.min(cost_config.max_drone_capacity);
        }
        if quantity < request.min_batch {
            return None;
        }

        // The drone flies owner → far → owner. Derive the owner-relative
        // endpoints once (Push: the owner supplies; Pull: the owner demands)
        // and feed both the stored flight row and the wire `FlightInfo` —
        // storage and wire must agree on which endpoint is the owner.
        let (owner_station, far_station, owner_pos, far_pos, owner_slot, far_slot) = match direction
        {
            FlightDirection::Push => (
                candidate.station,
                request.demander,
                candidate.coordinates,
                demander_coords,
                candidate.slot,
                request.demander_slot,
            ),
            FlightDirection::Pull => (
                request.demander,
                candidate.station,
                demander_coords,
                candidate.coordinates,
                request.demander_slot,
                candidate.slot,
            ),
        };
        let flight_id = flight_arrays.start_flight(FlightRequest {
            request_id: request.request_id,
            direction,
            owner_station,
            far_station,
            item_type: request.item_type,
            quantity,
            owner_slot,
            // `arrival_tick` mirrors the apply-queue Pickup / Delivery
            // schedule (`dispatch_tick + half_trip`) so the state-machine
            // transitions stay aligned with the broadcast payload's
            // lifecycle.
            arrival_tick: dst_arrival_tick,
            travel_ticks,
            network_id,
            transport_mode,
        });
        flights.push(FlightInfo {
            flight_id,
            request_id: request.request_id,
            network_id,
            src: owner_station,
            dst: far_station,
            direction,
            transport_mode,
            item_type: request.item_type,
            quantity,
            src_slot: owner_slot,
            dst_slot: far_slot,
            src_pos: owner_pos,
            dst_pos: far_pos,
            energy_cost,
            dispatch_tick,
            dst_arrival_tick,
            return_tick,
            // The scheduler/cache path carries energy as a VALUE only —
            // buffer identity never enters the cache (§4). The
            // drain target is stamped at the server's flight commit
            // (`enqueue_outputs` Pass 1) from ONE authoritative read of
            // the live `power_source` link, replacing these
            // placeholders before the batch reaches the wire or any
            // enqueue path.
            power_source: PowerBufferId::NONE,
            power_source_generation: PowerBufferGeneration::ZERO,
        });

        // Stamp the cargo decrement with the enqueue clock (`current_tick`
        // == `enqueue_tick` during the worker pass, via `set_tick`) so the
        // next pass's stale pre-reservation snapshot can't resurrect it.
        supplier_cache.decrement_capacity(
            request.item_type,
            candidate.station,
            candidate.slot,
            quantity,
            current_tick,
        );

        // Reservation: for PUSH the supplier provides the
        // drone and energy. Decrement the cache so subsequent matches
        // in this pass — and the next pre-broadcast pass — can't
        // over-commit the same supplier. For PULL the demander
        // provides both; the caller (`schedule_pull_trips`) tracks
        // per-pass demander budgets locally and does not touch the
        // cache.
        if direction == FlightDirection::Push {
            // The supplier reservoir decrement lands at the Dispatch
            // apply (`dispatch_tick`), and — since — so does the
            // energy debit: the physical `PowerBufferDrain` fires at
            // the dispatch-apply tick, and broadcasts between commit
            // and apply carry still-undrained physical charge, so the
            // debit's anticipation clock must be raised to the APPLY
            // tick or those broadcasts would resurrect the debited
            // energy. (Pre-the enqueue-tick stamp was correct
            // only because the in-place core reserve made
            // post-enqueue broadcasts already-net.)
            supplier_cache.decrement_drone_availability(
                candidate.station,
                transport_mode,
                dispatch_tick,
            );
            supplier_cache.decrement_energy_reserve(candidate.station, energy_cost, dispatch_tick);
        }

        Some(request.request_id)
    }

    /// Moves fulfilled demands from pending to dispatched for failure tracking.
    fn move_fulfilled(
        pending_demands: &mut BTreeMap<RequestId, DemandRequest>,
        pending_dispatches: &mut BTreeMap<RequestId, DemandRequest>,
        fulfilled_keys: Vec<RequestId>,
    ) {
        for request_id in fulfilled_keys {
            if let Some(demand) = pending_demands.remove(&request_id) {
                pending_dispatches.insert(request_id, demand);
            }
        }
    }

    /// Handles dispatch failures by re-scheduling failed demands.
    ///
    /// When a segment cannot execute a dispatch (no drone or insufficient energy),
    /// it sends a DispatchFailure back to the network. This method moves the
    /// original demand back to pending_demands for the next scheduling cycle.
    ///
    /// The re-queued demand's `tick` is reset to the current network tick so
    /// `expire_old_demands` gives this fresh scheduling attempt a full
    /// `NETWORK_DEMAND_EXPIRY_TICKS` window. The segment-side
    /// `DEMAND_REQUEST_TIMEOUT` safety net still bounds total request
    /// lifetime (`pending_requests` retain in `mod.rs`).
    pub fn handle_dispatch_failures(&mut self, failures: &[DispatchFailure]) {
        for failure in failures {
            if let Some(mut demand) = self.pending_dispatches.remove(&failure.request_id) {
                demand.tick = self.current_tick;
                self.pending_demands.insert(demand.request_id, demand);
            }
        }
    }

    /// Retires the network-side state of
    /// a flight the enqueue bundle pre-pass REJECTED (suppression /
    /// validity / availability / reservation failure): removes its
    /// `pending_dispatches` entry and frees its flight row. Called by
    /// the driver in `pre_core`, after `enqueue_outputs` computes the
    /// final rejected set and **before** the networks are handed off to
    /// the scheduler worker — so a later station removal can never walk
    /// the phantom row and emit a second cancel for the same
    /// correlation (the "one cancel per correlation" invariant). The
    /// demander side is NOT returned to `pending_demands`: the
    /// rejection cancel wakes the demander, which re-issues demand
    /// through normal demand-gen.
    ///
    /// Validates `(flight_id, request_id)` before freeing —
    /// `FlightId` slots are reusable:
    /// * row inactive/missing ⇒ idempotent no-op on the row (a
    ///   suppressed flight's row was already cleaned by the removal
    ///   cleanup that flagged its cancel); the `pending_dispatches`
    ///   entry is still removed (idempotent — `remove` of an absent
    ///   key is a no-op).
    /// * row active but `request_id` mismatched ⇒ the slot was freed
    ///   and reused since decide — `debug_assert!` (no production
    ///   sequence frees + reuses a slot inside the decide→enqueue
    ///   window: `start_flight` only runs on the scheduler worker) and
    ///   leave the row AND the `pending_dispatches` entry untouched.
    pub fn retire_rejected_flight(&mut self, flight_id: FlightId, request_id: RequestId) {
        match self.flight_arrays.request_id(flight_id) {
            Some(rid) if rid == request_id => {
                self.flight_arrays.complete_flight(flight_id);
                self.pending_dispatches.remove(&request_id);
            }
            Some(other) => {
                debug_assert!(
                    false,
                    "retire_rejected_flight: flight slot {flight_id:?} is active with \
                     request {other:?}, not the rejected {request_id:?} — a slot was \
                     freed and reused inside the decide→enqueue window",
                );
            }
            None => {
                // Row already cleaned (e.g. a suppressed flight whose
                // removal cleanup freed it) — idempotent.
                self.pending_dispatches.remove(&request_id);
            }
        }
    }

    /// Stamps the committed trip-energy drain target onto a flight row
    /// — the `FlightArrays::stamp_power_source`
    /// forward. Sole caller: the server's flight commit
    /// (`SpatialSim::enqueue_outputs` Pass 1); guarded by a
    /// `request_id` match like [`Self::retire_rejected_flight`] so a
    /// slot freed-and-reused inside the decide→enqueue window is never
    /// stamped with the old flight's target.
    pub fn stamp_flight_power_source(
        &mut self,
        flight_id: FlightId,
        request_id: RequestId,
        buffer: PowerBufferId,
        generation: PowerBufferGeneration,
        reserved_energy: CompactEnergy,
    ) {
        match self.flight_arrays.request_id(flight_id) {
            Some(rid) if rid == request_id => {
                self.flight_arrays.stamp_power_source(
                    flight_id,
                    buffer,
                    generation,
                    reserved_energy,
                );
            }
            Some(other) => {
                debug_assert!(
                    false,
                    "stamp_flight_power_source: flight slot {flight_id:?} holds request \
                     {other:?}, not the committed {request_id:?}",
                );
            }
            // Row absent — idempotent no-op, mirroring
            // `retire_rejected_flight`'s posture (and letting
            // synthetic/direct `enqueue_outputs` callers commit flights
            // with no scheduler-owned row; the restore rebuild reads
            // active rows only).
            None => {}
        }
    }

    /// Ledger-rebuild projection forward — see
    /// `FlightArrays::power_ledger_entries`.
    pub fn power_ledger_entries(
        &self,
    ) -> impl Iterator<Item = (RequestId, SegmentId, PowerBufferId, CompactEnergy, Ticks)> + '_
    {
        self.flight_arrays.power_ledger_entries()
    }

    /// Advances the in-flight drone state machine, processing
    /// outbound arrivals (Outbound → Returning transition) and
    /// return arrivals (slot reclamation). Drives no message
    /// emission: per-segment side-effects are
    /// applied at every tick from the apply queue populated when
    /// the flight's `FlightInfo` was scheduled.
    ///
    /// Still required because `cleanup_for_removed_station` walks
    /// `flight_arrays` to decide kill-vs-convert disposition for
    /// each touched flight.
    pub fn advance_flights(&mut self, current_tick: Ticks) {
        use crate::flight::DroneFlightState;

        // Process outbound arrivals (drones reaching destination)
        let arrived = self.flight_arrays.process_outbound_arrivals(current_tick);
        for flight_id in arrived {
            // All fields must exist — set atomically by start_flight().
            let data = self
                .flight_arrays
                .outbound_arrival_data(flight_id)
                .expect("active flight missing fields after outbound arrival");

            self.pending_dispatches.remove(&data.request_id);

            let return_arrival = current_tick.wrapping_add(data.travel_ticks);

            // Transition flight to returning state
            self.flight_arrays
                .set_state(flight_id, DroneFlightState::Returning);
            self.flight_arrays
                .set_arrival_tick(flight_id, return_arrival);
        }

        // Process return arrivals (drones returning to owner)
        let completed = self.flight_arrays.process_return_arrivals(current_tick);
        for flight_id in completed {
            self.flight_arrays.complete_flight(flight_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_spatial::GlobalPosition;
    use factory_types::{SegmentId, SlotBankId};

    fn station(segment: SegmentId, local: u16) -> SlotBankRef {
        SlotBankRef {
            segment,
            local: SlotBankId::new(local),
        }
    }

    fn demand(network_id: DroneNetworkId, demander: SlotBankRef, sequence: u32) -> DemandRequest {
        DemandRequest {
            request_id: RequestId::from_segment(demander.segment, sequence),
            network_id,
            demander,
            demander_slot: SlotId(0),
            item_type: 42,
            quantity: 10,
            min_batch: 1,
            tick: 0,
            available_local_drones: 2,
            available_global_drones: 0,
            available_energy: 1000,
        }
    }

    fn capacity(network_id: DroneNetworkId, supplier: SlotBankRef) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id: SlotId(0),
            item_type: 42,
            available: 100,
            network_id,
            tick: 0,
            push_enabled: false,
            available_local_drones: 2,
            available_global_drones: 0,
            available_energy: 1000,
        }
    }

    /// Builds a `(StationRef, GlobalPosition)` coord registry for the
    /// `find_*` calls. Construction-static coords live in a per-network
    /// registry (not the `CapacityUpdate`/cache) the scheduler joins in at
    /// match time; tests mirror each supplier's coords here rather than in
    /// its `CapacityUpdate`.
    fn coord_registry(
        pairs: &[(SlotBankRef, GlobalPosition)],
    ) -> BTreeMap<SlotBankRef, GlobalPosition> {
        pairs.iter().copied().collect()
    }

    /// The wholesale-removal scrub drops demander-keyed demand/dispatch
    /// entries and supplier-keyed cache entries for the removed
    /// segments, keeps every other entry, and reports the dropped
    /// count.
    #[test]
    fn scrub_for_removed_segments_drops_only_removed_segment_entries() {
        let net_id = DroneNetworkId(0);
        let mut network = DroneNetwork::new(net_id, TransportCostConfigId(0));
        let removed_seg = SegmentId::new(0, 0);
        let surviving_seg = SegmentId::new(1, 0);

        network.ingest_demand_requests(&[
            demand(net_id, station(removed_seg, 0), 1),
            demand(net_id, station(surviving_seg, 0), 2),
        ]);
        // `pending_dispatches` has no public insert path outside the
        // scheduler; seed it directly (same-module test).
        let dispatched_removed = demand(net_id, station(removed_seg, 1), 3);
        let dispatched_surviving = demand(net_id, station(surviving_seg, 1), 4);
        network
            .pending_dispatches
            .insert(dispatched_removed.request_id, dispatched_removed);
        network
            .pending_dispatches
            .insert(dispatched_surviving.request_id, dispatched_surviving);
        network.ingest_capacity_updates(&[
            capacity(net_id, station(removed_seg, 2)),
            capacity(net_id, station(surviving_seg, 2)),
        ]);

        let removed: BTreeSet<SegmentId> = std::iter::once(removed_seg).collect();
        let dropped = network.scrub_for_removed_segments(&removed);

        assert_eq!(dropped, 3, "one demand + one dispatch + one cache entry");
        assert_eq!(network.pending_demand_count(), 1);
        assert!(
            network
                .pending_demands
                .values()
                .all(|d| d.demander.segment == surviving_seg),
            "surviving demand belongs to the surviving segment"
        );
        assert_eq!(network.pending_dispatches.len(), 1);
        assert!(
            network
                .pending_dispatches
                .values()
                .all(|d| d.demander.segment == surviving_seg),
            "surviving dispatch belongs to the surviving segment"
        );
        assert_eq!(network.supplier_cache.len(), 1);
    }

    /// Scrubbing with no matching entries is a no-op reporting zero —
    /// the server-side post-cascade invariant
    /// (`SpatialSim::remove_world_cache` debug-asserts this).
    #[test]
    fn scrub_for_removed_segments_no_match_is_zero() {
        let net_id = DroneNetworkId(0);
        let mut network = DroneNetwork::new(net_id, TransportCostConfigId(0));
        let surviving_seg = SegmentId::new(1, 0);
        network.ingest_demand_requests(&[demand(net_id, station(surviving_seg, 0), 1)]);
        network.ingest_capacity_updates(&[capacity(net_id, station(surviving_seg, 1))]);

        let removed: BTreeSet<SegmentId> = std::iter::once(SegmentId::new(0, 0)).collect();
        assert_eq!(network.scrub_for_removed_segments(&removed), 0);
        assert_eq!(network.pending_demand_count(), 1);
        assert_eq!(network.supplier_cache.len(), 1);
    }

    /// Resurrection repro (the issue's scenario). Under the
    /// one-tick-deep pipeline the scheduler decrements a matched supplier
    /// stamped at the enqueue tick, and the NEXT pass ingests a snapshot
    /// generated one batch earlier (pre-reservation). The stamp must
    /// block that stale snapshot from resurrecting the pre-reservation
    /// availability — the arrival-order LWW bug this redesign fixes. This
    /// also verifies the stamp WIRING: `fulfill_demand` passes the enqueue
    /// `current_tick` into `decrement_capacity`.
    #[test]
    fn stamped_decrement_blocks_pre_reservation_resurrection() {
        let net_id = DroneNetworkId(0);
        let mut network = DroneNetwork::new(net_id, TransportCostConfigId(0));
        let cost_config = TransportCostConfig::default_config();
        let supplier = station(SegmentId::new(0, 0), 0);
        let demander = station(SegmentId::new(1, 0), 0);
        let demander_coords = GlobalPosition::at_origin(0, 0);
        // `capacity(net_id, supplier)` advertises at_origin(0, 0); register
        // the supplier at the same coords so `candidate()` resolves it.
        let registry = coord_registry(&[(supplier, GlobalPosition::at_origin(0, 0))]);

        // The scheduler resolves both supplier and demander coords
        // from the per-network registry, so register them (same coords the
        // capacity/demand previously carried).
        network.register_station_coords(supplier, GlobalPosition::at_origin(0, 0));
        network.register_station_coords(demander, demander_coords);

        // Tick N (=0): supplier advertises available=100 (snapshot stamped
        // tick 0); a demander with its own drones requests the item (PULL).
        network.set_tick(0);
        network.ingest_capacity_updates(&[capacity(net_id, supplier)]);
        network.ingest_demand_requests(&[demand(net_id, demander, 1)]);

        // Tick N+1 (=1, the enqueue tick): schedule → match → the scheduler
        // decrements the supplier, stamping the row at the enqueue tick.
        network.set_tick(1);
        let flights = network.schedule_trips(&cost_config, 1);
        assert_eq!(
            flights.len(),
            1,
            "the demand matched and a flight was scheduled"
        );
        let after_decrement = network
            .supplier_cache
            .find_supplier(42, 1, demander_coords, &registry)
            .expect("supplier row still present")
            .available;
        assert!(
            after_decrement < 100,
            "the scheduler decremented the matched supplier (was 100, now {after_decrement})"
        );

        // Next pass: ingest a STALE pre-reservation snapshot — generated at
        // tick 0 (one batch behind), re-advertising the pre-reservation 100.
        network.set_tick(2);
        network.ingest_capacity_updates(&[capacity(net_id, supplier)]);

        let after_stale = network
            .supplier_cache
            .find_supplier(42, 1, demander_coords, &registry)
            .expect("supplier row still present")
            .available;
        assert_eq!(
            after_stale, after_decrement,
            "the stale (older-tick) pre-reservation snapshot must NOT resurrect availability"
        );
    }

    /// PUSH-path stamp wiring: `fulfill_demand` must stamp the supplier's
    /// drone-count decrement with `dispatch_tick` (the reservoir lands at the
    /// Dispatch apply) and the energy decrement with `enqueue_tick`. Verified
    /// via the meta scope-split: after a PUSH match at enqueue tick 1 with
    /// `drone_pipeline_delay = 5` (so dispatch_tick = 6), a snapshot stamped 2
    /// refreshes the energy (stamp 1 ≤ 2) but HOLDS the anticipated drone
    /// decrement (stamp 6 > 2).
    #[test]
    fn push_decrement_stamps_drones_and_energy_at_dispatch() {
        let net_id = DroneNetworkId(0);
        let mut network = DroneNetwork::new(net_id, TransportCostConfigId(0));
        let cost_config = TransportCostConfig::default_config();
        let supplier = station(SegmentId::new(0, 0), 0);
        let supplier_coords = GlobalPosition::at_origin(0, 0);
        // Coords live in the per-network registry, not the update.
        let registry = coord_registry(&[(supplier, supplier_coords)]);
        let push_supplier = |tick: Ticks, drones: u16, energy: CompactEnergy| CapacityUpdate {
            supplier,
            slot_id: SlotId(0),
            item_type: 42,
            available: 100,
            network_id: net_id,
            tick,
            push_enabled: true,
            available_local_drones: drones,
            available_global_drones: 0,
            available_energy: energy,
        };

        // Supplier PUSH-capable (drones + energy); demander has NO drones (so
        // it routes to the PUSH phase) and sits a non-zero distance away so
        // the flight actually costs energy.
        let demander = station(SegmentId::new(1, 0), 0);
        // Register both stations' coords (the demander a non-zero
        // distance away, as its request previously carried).
        network.register_station_coords(supplier, supplier_coords);
        network.register_station_coords(demander, GlobalPosition::at_origin(10, 0));
        network.set_tick(0);
        network.ingest_capacity_updates(&[push_supplier(0, 2, 100_000)]);
        let mut dem = demand(net_id, demander, 1);
        dem.available_local_drones = 0;
        dem.available_global_drones = 0;
        network.ingest_demand_requests(&[dem]);

        // enqueue_tick = 1, drone_pipeline_delay = 5 → dispatch_tick = 6.
        network.set_tick(1);
        let flights = network.schedule_trips(&cost_config, 5);
        assert_eq!(flights.len(), 1, "a PUSH flight was scheduled");
        assert_eq!(flights[0].direction, FlightDirection::Push);
        let after = network
            .supplier_cache
            .find_supplier(42, 1, supplier_coords, &registry)
            .expect("supplier present");
        assert_eq!(
            after.available_local_drones, 1,
            "supplier drone decremented"
        );
        assert!(
            after.available_energy < 100_000,
            "supplier energy decremented"
        );

        // Snapshot stamped 2: stale for BOTH clocks since — the
        // energy debit is stamped at the drain's APPLY tick
        // (dispatch 6), because a between-commit-and-apply broadcast
        // carries still-undrained physical charge and must not
        // resurrect the committed debit.
        network.set_tick(7);
        network.ingest_capacity_updates(&[push_supplier(2, 2, 100_000)]);
        let held = network
            .supplier_cache
            .find_supplier(42, 1, supplier_coords, &registry)
            .expect("supplier present");
        assert_eq!(
            held.available_local_drones, 1,
            "drones HELD — stamped dispatch_tick 6, snapshot tick 2 is stale for the drone clock"
        );
        assert!(
            held.available_energy < 100_000,
            "energy HELD — the #191 commit debit stamps the drain's apply tick (6), \
             so the tick-2 snapshot must not resurrect it"
        );

        // A snapshot stamped AT the dispatch tick carries post-drain
        // physical charge — the clock accepts it.
        network.ingest_capacity_updates(&[push_supplier(6, 2, 99_600)]);
        let refreshed = network
            .supplier_cache
            .find_supplier(42, 1, supplier_coords, &registry)
            .expect("supplier present");
        assert_eq!(
            refreshed.available_energy, 99_600,
            "a dispatch-tick-or-later snapshot refreshes the energy clock"
        );
    }
}
