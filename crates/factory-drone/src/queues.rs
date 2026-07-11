//! Drone logistics IPC queues for segment-network communication.
//!
//! Uses fully double-buffered queues for lock-free parallel execution:
//! - Segments write to `outgoing_*` during segment phase
//! - Networks read from `pending_*` during network phase
//! - At sync barrier: swap all buffers with `std::mem::swap`
//!
//! Only the segment → network direction lives here; there are no
//! per-kind incoming queues — flight events are applied
//! through [`factory_core::port::SegmentPortState`]'s tick-keyed apply
//! queue populated from [`crate::messages::FlightInfo`]
//! broadcasts. Cancellations apply through the
//! [`crate::SpatialSim::queue_cancel`] queue at the stamped
//! `apply_at_tick`.

use std::collections::BTreeMap;

use crate::cache::SupplierCache;
use crate::messages::{CapacityUpdate, DemandRequest, DispatchFailure};
use factory_types::{DroneNetworkId, RequestId, SegmentId, SlotBankId, SlotBankRef, SlotId, Ticks};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Interval between capacity broadcasts (in ticks).
pub const CAPACITY_BROADCAST_INTERVAL: Ticks = 10;

/// Tracks a pending logistics request for rejection handling.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PendingRequest {
    /// The station that made this request.
    pub station_id: SlotBankId,
    /// When the request was submitted.
    pub submitted_at: Ticks,
    /// Message-loss sweep deadline (wrapping; compare with
    /// [`factory_types::tick_is_after`]). Initialized to
    /// `submitted_at + DEMAND_REQUEST_TIMEOUT`; EXTENDED at flight
    /// commit to the flight's demander-delivery tick +
    /// `crate::policy::DEMAND_REQUEST_SLACK` (never shortened —
    /// `tick_later`), so a committed long flight outlives the base
    /// timeout without tripping the sweep. Both lockstep peers extend
    /// at the same enqueue tick from the same wire-carried delivery
    /// tick.
    pub deadline: Ticks,
    /// The slot this request is for.
    pub slot_id: SlotId,
    /// How many items were reserved for this request.
    pub reserved_quantity: u16,
}

/// Segment-local outgoing-direction queues for drone logistics IPC.
///
/// Segments write to `outgoing_*` during the segment phase; networks
/// read from `pending_*` during the network phase; at the sync
/// barrier `swap_buffers` exchanges them. Lock-free under
/// `std::thread::scope`.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DroneQueues {
    // === OUTGOING (Segments write current tick) ===
    /// Capacity updates to network (current tick).
    outgoing_capacity: Vec<CapacityUpdate>,
    /// Demand requests to network (current tick).
    outgoing_demand_requests: Vec<DemandRequest>,
    /// Dispatch failures to network (current tick).
    outgoing_dispatch_failures: Vec<DispatchFailure>,

    // === PENDING (Networks read from previous tick) ===
    /// Capacity updates for network to process.
    pending_capacity: Vec<CapacityUpdate>,
    /// Demand requests for network to process.
    pending_demand_requests: Vec<DemandRequest>,
    /// Dispatch failures for network to process.
    pending_dispatch_failures: Vec<DispatchFailure>,

    /// Local supplier caches, **partitioned by drone network**.
    ///
    /// One [`SupplierCache`] per network with a live member station on this
    /// segment. The capacity scatter routes each `CapacityUpdate` into its
    /// `network_id`'s sub-cache (dropping updates for networks with no live
    /// member here), and demand-gen looks up only its own station's network's
    /// sub-cache — so an A-network demander on a segment that also hosts a
    /// B-network station never matches B's suppliers (the cross-network
    /// false-positive the single-cache shape allowed). Partitioning is also
    /// what makes the wire capacity carrier cheap: the per-client filter
    /// ships only the networks that reach a held segment. A sub-cache is
    /// pruned when its last live member station leaves (the scatter drops
    /// non-member sub-caches each tick — byte-exact with the end-of-tick hash).
    supplier_caches: BTreeMap<DroneNetworkId, SupplierCache>,
    /// Ticks until next capacity broadcast.
    capacity_broadcast_countdown: Ticks,

    /// Segment index for request ID generation.
    segment_index: u16,
    /// Segment generation for request ID generation. Stamped into every
    /// emitted `RequestId` so in-flight messages targeting a tombstoned
    /// segment can't collide with a later allocation reusing the same
    /// `segment_index`.
    segment_generation: u16,
    /// Next sequence number for request ID generation.
    next_sequence: u32,
}

impl PartialEq for DroneQueues {
    fn eq(&self, other: &Self) -> bool {
        // Skip segment_index / segment_generation / next_sequence: seeded
        // per-segment, not logical state.
        self.outgoing_capacity == other.outgoing_capacity
            && self.outgoing_demand_requests == other.outgoing_demand_requests
            && self.outgoing_dispatch_failures == other.outgoing_dispatch_failures
            && self.pending_capacity == other.pending_capacity
            && self.pending_demand_requests == other.pending_demand_requests
            && self.pending_dispatch_failures == other.pending_dispatch_failures
            && self.supplier_caches == other.supplier_caches
            && self.capacity_broadcast_countdown == other.capacity_broadcast_countdown
    }
}

impl Default for DroneQueues {
    fn default() -> Self {
        Self {
            outgoing_capacity: Vec::new(),
            outgoing_demand_requests: Vec::new(),
            outgoing_dispatch_failures: Vec::new(),
            pending_capacity: Vec::new(),
            pending_demand_requests: Vec::new(),
            pending_dispatch_failures: Vec::new(),
            supplier_caches: BTreeMap::new(),
            capacity_broadcast_countdown: CAPACITY_BROADCAST_INTERVAL,
            segment_index: 0,
            segment_generation: 0,
            next_sequence: 0,
        }
    }
}

impl DroneQueues {
    /// Creates a new empty drone queues structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds the segment identity used for globally unique request IDs.
    ///
    /// Each segment encodes its (index, generation) into every `RequestId`
    /// it generates. The generation defends against wire-ABA: if a
    /// segment slot is tombstoned and later reused, in-flight messages
    /// stamped with the old generation no longer match the live segment.
    /// Must be called before any requests are generated.
    pub fn seed_request_id_counter(&mut self, segment: SegmentId) {
        self.segment_index = segment.index;
        self.segment_generation = segment.generation;
    }

    /// Returns the seeded `(segment_index, segment_generation)` pair as
    /// a `SegmentId`. Used by `SpatialSim`'s sanity-check assertions to
    /// verify the seed matches the segment's registered id —
    /// a mismatched seed lets multiple segments emit colliding
    /// `RequestId`s that silently drop at the network BTreeMap.
    pub fn seed_segment_id(&self) -> SegmentId {
        SegmentId::new(self.segment_index, self.segment_generation)
    }

    // === Outgoing queue methods (segments write) ===

    /// Pushes a capacity update to the outgoing queue.
    pub fn push_capacity_update(&mut self, update: CapacityUpdate) {
        self.outgoing_capacity.push(update);
    }

    /// Pushes a demand request to the outgoing queue.
    pub fn push_demand_request(&mut self, request: DemandRequest) {
        self.outgoing_demand_requests.push(request);
    }

    /// Pushes a dispatch failure to the outgoing queue.
    pub fn push_dispatch_failure(&mut self, failure: DispatchFailure) {
        self.outgoing_dispatch_failures.push(failure);
    }

    // === Pending queue methods (networks read at barrier) ===

    /// Drains pending capacity updates (for network processing).
    pub fn drain_pending_capacity(&mut self) -> impl Iterator<Item = CapacityUpdate> + '_ {
        self.pending_capacity.drain(..)
    }

    /// Drains pending demand requests (for network processing).
    pub fn drain_pending_demand_requests(&mut self) -> impl Iterator<Item = DemandRequest> + '_ {
        self.pending_demand_requests.drain(..)
    }

    /// Drains pending dispatch failures (for network processing).
    pub fn drain_pending_dispatch_failures(
        &mut self,
    ) -> impl Iterator<Item = DispatchFailure> + '_ {
        self.pending_dispatch_failures.drain(..)
    }

    // === Sync barrier: swap all buffers ===

    /// Returns a copy of outgoing capacity updates (for broadcasting to all segment caches).
    pub fn get_outgoing_capacity(&self) -> Vec<CapacityUpdate> {
        self.outgoing_capacity.clone()
    }

    /// Swaps `outgoing_*` ↔ `pending_*` for the next tick. Called at
    /// the sync barrier between segment and network phases.
    pub fn swap_buffers(&mut self) {
        std::mem::swap(&mut self.outgoing_capacity, &mut self.pending_capacity);
        std::mem::swap(
            &mut self.outgoing_demand_requests,
            &mut self.pending_demand_requests,
        );
        std::mem::swap(
            &mut self.outgoing_dispatch_failures,
            &mut self.pending_dispatch_failures,
        );
    }

    // === Supplier caches (per-network) ===

    /// Returns this segment's sub-cache for `network_id`, or `None` if the
    /// network has no sub-cache here (no live member station, or none
    /// advertised yet). Demand-gen reads its own station's network sub-cache.
    pub fn supplier_cache(&self, network_id: DroneNetworkId) -> Option<&SupplierCache> {
        self.supplier_caches.get(&network_id)
    }

    /// Returns a mutable reference to `network_id`'s sub-cache, creating an
    /// empty one if absent. The scatter calls this only for networks with a
    /// live member station on this segment (so a created sub-cache is always
    /// a real member's).
    pub fn supplier_cache_mut(&mut self, network_id: DroneNetworkId) -> &mut SupplierCache {
        self.supplier_caches.entry(network_id).or_default()
    }

    /// Returns the whole per-network sub-cache map (scrub iteration + the
    /// carrier merge + tests).
    pub fn supplier_caches(&self) -> &BTreeMap<DroneNetworkId, SupplierCache> {
        &self.supplier_caches
    }

    /// Mutable per-network sub-cache map — used by the scatter to prune
    /// non-member sub-caches and by the per-sub-cache scrubs.
    pub fn supplier_caches_mut(&mut self) -> &mut BTreeMap<DroneNetworkId, SupplierCache> {
        &mut self.supplier_caches
    }

    // === Capacity carrier scrubs (config-change + removal invalidation) ===

    /// Drops every parked capacity update for the `(supplier, slot)`
    /// pair from both carrier buffers, returning the dropped count.
    ///
    /// Used by the config-change scrub: a between-tick slot-config
    /// commit lands after `post_core`'s `swap_buffers`, so the previous
    /// tick's old-config update is sitting in `pending_capacity` and
    /// would be collected and re-ingested next `pre_core`, re-inserting
    /// the stale key permanently. `outgoing_capacity` is empty between
    /// ticks but the retain is uniform and free.
    pub fn scrub_capacity_carriers_for_slot(
        &mut self,
        supplier: SlotBankRef,
        slot: SlotId,
    ) -> usize {
        let before = self.pending_capacity.len() + self.outgoing_capacity.len();
        self.pending_capacity
            .retain(|u| !(u.supplier == supplier && u.slot_id == slot));
        self.outgoing_capacity
            .retain(|u| !(u.supplier == supplier && u.slot_id == slot));
        before - (self.pending_capacity.len() + self.outgoing_capacity.len())
    }

    /// Drops every parked capacity update naming `supplier` (all slots)
    /// from both carrier buffers, returning the dropped count.
    ///
    /// Used by the station-removal scrub: the supplier's segment
    /// survives the station removal, so a parked update would otherwise
    /// re-insert the removed station into the network cache one tick
    /// after the network-cache scrub.
    pub fn scrub_capacity_carriers_for_station(&mut self, supplier: SlotBankRef) -> usize {
        let before = self.pending_capacity.len() + self.outgoing_capacity.len();
        self.pending_capacity.retain(|u| u.supplier != supplier);
        self.outgoing_capacity.retain(|u| u.supplier != supplier);
        before - (self.pending_capacity.len() + self.outgoing_capacity.len())
    }

    /// Scrubs every parked demand request (outgoing + pending) whose
    /// `demander` is the removed station, returning the
    /// dropped count. Sibling of [`Self::scrub_capacity_carriers_for_station`].
    ///
    /// Used by the station-removal funnel: a demand produced before the
    /// demander's removal would otherwise survive in these buffers
    /// (removal clears the `pending_requests` ledger + supplier
    /// advertisements, but not the demand buffers), get collected +
    /// ingested once the demander's (possibly deferred) network exists,
    /// and match — reading a stale or `SlotBankId`-reused coord-registry
    /// entry. Dropping it here closes that window; runs per-segment, NOT
    /// network-gated, so it fires even when the network is absent at
    /// removal.
    pub fn scrub_demand_requests_for_station(&mut self, demander: SlotBankRef) -> usize {
        let before = self.outgoing_demand_requests.len() + self.pending_demand_requests.len();
        self.outgoing_demand_requests
            .retain(|r| r.demander != demander);
        self.pending_demand_requests
            .retain(|r| r.demander != demander);
        before - (self.outgoing_demand_requests.len() + self.pending_demand_requests.len())
    }

    /// Enumerates every parked demand request (outgoing + pending)
    /// addressed to `network_id` as `(request_id, demander)` pairs —
    /// read-only. The network-removal sweep composes a wire cancel per
    /// pair so the demander-side `pending_requests` reservation releases
    /// at the same tick on every peer; the messages themselves are left
    /// in place to bin-drop at the scheduler's per-network binning
    /// (local queue occupancy is pipeline-position-skewed across peers,
    /// so a local drain + release would break lockstep).
    pub fn queued_demand_requests_for_network(
        &self,
        network_id: DroneNetworkId,
    ) -> Vec<(RequestId, SlotBankRef)> {
        self.outgoing_demand_requests
            .iter()
            .chain(self.pending_demand_requests.iter())
            .filter(|r| r.network_id == network_id)
            .map(|r| (r.request_id, r.demander))
            .collect()
    }

    /// Enumerates the `RequestId` of every parked demand request
    /// (outgoing + pending) whose `demander` is `station` — read-only.
    /// The station-scoped sibling of
    /// [`Self::queued_demand_requests_for_network`]: the
    /// `SetStationNetwork` re-home snapshots these **before**
    /// [`Self::scrub_demand_requests_for_station`] drops the messages, so
    /// the server can emit one `AgedOut` wire cancel per parked demand
    /// (releasing the demander-side `pending_requests` reservation at the
    /// same tick on every peer). The `demander` is `station` for every
    /// entry by construction, so only the id is returned.
    pub fn queued_demand_request_ids_for_station(&self, station: SlotBankRef) -> Vec<RequestId> {
        self.outgoing_demand_requests
            .iter()
            .chain(self.pending_demand_requests.iter())
            .filter(|r| r.demander == station)
            .map(|r| r.request_id)
            .collect()
    }

    // === Request ID generation ===

    /// Generates the next request ID.
    pub fn next_request_id(&mut self) -> RequestId {
        let id = RequestId::new(
            self.segment_index,
            self.segment_generation,
            self.next_sequence,
        );
        self.next_sequence += 1;
        id
    }

    // === Capacity broadcast countdown ===

    /// Returns true if it's time to broadcast capacity updates.
    pub fn should_broadcast_capacity(&self) -> bool {
        self.capacity_broadcast_countdown == 0
    }

    /// Decrements the capacity broadcast countdown.
    pub fn tick_broadcast_countdown(&mut self) {
        if self.capacity_broadcast_countdown > 0 {
            self.capacity_broadcast_countdown -= 1;
        }
    }

    /// Pre-decrement peek: whether the periodic capacity broadcast will
    /// fire this tick once `maybe_broadcast_capacity_updates` runs its
    /// `tick_broadcast_countdown` + `should_broadcast_capacity` pair.
    /// True iff the countdown is `<= 1` (the decrement drives `1 -> 0`,
    /// firing; a `0` is held by the `> 0` guard and also fires). The
    /// pickup-rebuild producer reads this before the periodic runs to
    /// skip its per-station rebroadcasts when the periodic will cover
    /// every station this tick anyway.
    pub fn will_broadcast_this_tick(&self) -> bool {
        self.capacity_broadcast_countdown <= 1
    }

    /// Resets the capacity broadcast countdown.
    pub fn reset_broadcast_countdown(&mut self) {
        self.capacity_broadcast_countdown = CAPACITY_BROADCAST_INTERVAL;
    }

    /// Arms the capacity broadcast to fire on the next `post_core` by setting
    /// the countdown to 1: the next `tick_broadcast_countdown` drives it to 0,
    /// `should_broadcast_capacity` then returns true, and the broadcast path
    /// re-arms to the full interval through `reset_broadcast_countdown`. The
    /// cancel lane uses this to re-advertise a supplier whose outgoing
    /// reservation a flight cancellation released, so the freed capacity
    /// re-enters scheduler matching ~1 tick after the cancel instead of
    /// waiting up to a full `CAPACITY_BROADCAST_INTERVAL` for the next
    /// scheduled periodic.
    pub fn arm_broadcast_countdown(&mut self) {
        self.capacity_broadcast_countdown = 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::*;

    fn station(index: u16) -> SlotBankRef {
        SlotBankRef::new(SegmentId::new(index, 0), SlotBankId::new(0))
    }

    fn capacity_update(tick: Ticks) -> CapacityUpdate {
        CapacityUpdate {
            supplier: station(0),
            slot_id: SlotId(0),
            item_type: 1,
            available: 10,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        }
    }

    fn demand_request(id: u32) -> DemandRequest {
        DemandRequest {
            request_id: RequestId::new(0, 0, id),
            network_id: DroneNetworkId(0),
            demander: station(0),
            demander_slot: SlotId(0),
            item_type: 1,
            quantity: 5,
            min_batch: 1,
            tick: 0,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        }
    }

    fn dispatch_failure(id: u32) -> DispatchFailure {
        DispatchFailure {
            request_id: RequestId::new(0, 0, id),
            network_id: DroneNetworkId(0),
            reason: DispatchFailureReason::NoDroneAvailable,
        }
    }

    #[test]
    fn swap_moves_outgoing_capacity_to_pending() {
        let mut q = DroneQueues::new();
        q.push_capacity_update(capacity_update(42));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_capacity().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].tick, 42);
    }

    #[test]
    fn swap_moves_outgoing_demand_requests_to_pending() {
        let mut q = DroneQueues::new();
        q.push_demand_request(demand_request(7));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_demand_requests().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].request_id, RequestId::new(0, 0, 7));
    }

    #[test]
    fn swap_moves_outgoing_dispatch_failures_to_pending() {
        let mut q = DroneQueues::new();
        q.push_dispatch_failure(dispatch_failure(3));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_dispatch_failures().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].request_id, RequestId::new(0, 0, 3));
    }

    #[test]
    fn multiple_capacity_updates_round_trip() {
        let mut q = DroneQueues::new();
        q.push_capacity_update(capacity_update(1));
        q.push_capacity_update(capacity_update(2));
        q.push_capacity_update(capacity_update(3));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_capacity().collect();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].tick, 1);
        assert_eq!(items[2].tick, 3);
    }

    #[test]
    fn multiple_demand_requests_round_trip() {
        let mut q = DroneQueues::new();
        q.push_demand_request(demand_request(10));
        q.push_demand_request(demand_request(20));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_demand_requests().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].request_id, RequestId::new(0, 0, 10));
        assert_eq!(items[1].request_id, RequestId::new(0, 0, 20));
    }

    #[test]
    fn outgoing_capacity_not_visible_in_pending_before_swap() {
        let mut q = DroneQueues::new();
        q.push_capacity_update(capacity_update(1));
        assert_eq!(q.drain_pending_capacity().count(), 0);
    }

    #[test]
    fn next_request_id_starts_at_zero() {
        let mut q = DroneQueues::new();
        assert_eq!(q.next_request_id(), RequestId::new(0, 0, 0));
    }

    #[test]
    fn next_request_id_monotonically_increments() {
        let mut q = DroneQueues::new();
        let a = q.next_request_id();
        let b = q.next_request_id();
        let c = q.next_request_id();
        assert_eq!(a, RequestId::new(0, 0, 0));
        assert_eq!(b, RequestId::new(0, 0, 1));
        assert_eq!(c, RequestId::new(0, 0, 2));
    }

    #[test]
    fn broadcast_countdown_starts_at_interval() {
        let q = DroneQueues::new();
        assert!(!q.should_broadcast_capacity());
    }

    #[test]
    fn countdown_reaches_zero_after_interval_ticks() {
        let mut q = DroneQueues::new();
        for _ in 0..CAPACITY_BROADCAST_INTERVAL {
            assert!(!q.should_broadcast_capacity());
            q.tick_broadcast_countdown();
        }
        assert!(q.should_broadcast_capacity());
    }

    #[test]
    fn reset_broadcast_countdown_restores_interval() {
        let mut q = DroneQueues::new();
        for _ in 0..CAPACITY_BROADCAST_INTERVAL {
            q.tick_broadcast_countdown();
        }
        assert!(q.should_broadcast_capacity());
        q.reset_broadcast_countdown();
        assert!(!q.should_broadcast_capacity());
    }

    #[test]
    fn arm_broadcast_countdown_fires_on_next_tick_then_rearms() {
        let mut q = DroneQueues::new();
        // Move the countdown to mid-interval so the arm — not the natural
        // periodic — is what triggers the next fire.
        q.tick_broadcast_countdown();
        q.tick_broadcast_countdown();
        assert!(!q.should_broadcast_capacity(), "mid-interval, not yet due");

        // Arm: countdown = 1, still not due until the next tick.
        q.arm_broadcast_countdown();
        assert!(!q.should_broadcast_capacity(), "armed but not yet ticked");
        q.tick_broadcast_countdown();
        assert!(
            q.should_broadcast_capacity(),
            "the arm fires the broadcast on the very next post_core tick"
        );

        // The broadcast path re-arms to the full interval.
        q.reset_broadcast_countdown();
        assert!(
            !q.should_broadcast_capacity(),
            "re-armed to the full interval"
        );
    }

    fn cap_for(supplier: SlotBankRef, slot: SlotId) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id: slot,
            item_type: 1,
            available: 10,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        }
    }

    /// The carrier scrubs drop matching parked updates from
    /// **both** the `pending` and `outgoing` buffers (the between-tick
    /// re-insertion vector), keying by `(supplier, slot)` or by supplier
    /// alone, and leave every other update intact.
    #[test]
    fn scrub_capacity_carriers_drops_from_both_buffers() {
        let mut q = DroneQueues::new();
        let a = station(0);
        let b = station(1);
        let batch = [
            cap_for(a, SlotId(0)),
            cap_for(a, SlotId(1)),
            cap_for(b, SlotId(0)),
        ];
        // Stage an identical batch into `pending` (push + swap) and
        // `outgoing` (push) so both buffers hold all three updates.
        for u in batch {
            q.push_capacity_update(u);
        }
        q.swap_buffers();
        for u in batch {
            q.push_capacity_update(u);
        }

        // By-slot: drops (a, slot 0) from pending AND outgoing.
        assert_eq!(
            q.scrub_capacity_carriers_for_slot(a, SlotId(0)),
            2,
            "(a, slot 0) dropped from both buffers"
        );
        let outgoing = q.get_outgoing_capacity();
        assert_eq!(outgoing.len(), 2);
        assert!(
            outgoing
                .iter()
                .all(|u| !(u.supplier == a && u.slot_id == SlotId(0))),
            "the scrubbed slot is gone from outgoing"
        );

        // By-station: drops the remaining (a, slot 1) from both buffers.
        assert_eq!(
            q.scrub_capacity_carriers_for_station(a),
            2,
            "(a, *) dropped from both buffers"
        );
        assert!(
            q.get_outgoing_capacity().iter().all(|u| u.supplier == b),
            "only b's updates remain in outgoing"
        );
        let pending: Vec<_> = q.drain_pending_capacity().collect();
        assert_eq!(pending.len(), 1);
        assert!(
            pending.iter().all(|u| u.supplier == b),
            "only b's update remains in pending"
        );
    }

    /// The parked-demand scrub drops only the removed
    /// demander's requests, from BOTH the outgoing and pending buffers,
    /// leaving an unrelated demander's requests intact.
    #[test]
    fn scrub_demand_requests_drops_only_removed_demander_from_both_buffers() {
        let mut q = DroneQueues::new();
        let a = station(0);
        let b = station(1);
        let dr = |id: u32, demander: SlotBankRef| DemandRequest {
            request_id: RequestId::new(0, 0, id),
            network_id: DroneNetworkId(0),
            demander,
            demander_slot: SlotId(0),
            item_type: 1,
            quantity: 5,
            min_batch: 1,
            tick: 0,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        };
        // a + b in pending (push then swap), a + b again in outgoing (push).
        q.push_demand_request(dr(1, a));
        q.push_demand_request(dr(2, b));
        q.swap_buffers();
        q.push_demand_request(dr(3, a));
        q.push_demand_request(dr(4, b));

        assert_eq!(
            q.scrub_demand_requests_for_station(a),
            2,
            "a's demands dropped from both outgoing and pending"
        );
        let pending: Vec<_> = q.drain_pending_demand_requests().collect();
        assert_eq!(pending.len(), 1);
        assert!(
            pending.iter().all(|r| r.demander == b),
            "only b's demand remains in pending"
        );
        q.swap_buffers();
        let outgoing: Vec<_> = q.drain_pending_demand_requests().collect();
        assert_eq!(outgoing.len(), 1);
        assert!(
            outgoing.iter().all(|r| r.demander == b),
            "only b's demand remains in outgoing"
        );
    }
}
