//! Drone logistics IPC queues for segment-network communication.
//!
//! Uses fully double-buffered queues for lock-free parallel execution:
//! - Segments write to `outgoing_*` during segment phase
//! - Networks read from `pending_*` during network phase
//! - At sync barrier: swap all buffers with `std::mem::swap`

use crate::drone::cache::SupplierCache;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandExpired, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn,
};
use factory_types::{PowerConsumerId, RequestId, SegmentId, StationId, StationSlotId, Ticks};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Interval between capacity broadcasts (in ticks).
pub const CAPACITY_BROADCAST_INTERVAL: Ticks = 10;

/// Tracks a pending logistics request for rejection handling.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PendingRequest {
    /// The station that made this request.
    pub station_id: StationId,
    /// The power consumer ID for energy refunds.
    pub consumer_id: PowerConsumerId,
    /// When the request was submitted.
    pub submitted_at: Ticks,
    /// The slot this request is for.
    pub slot_id: StationSlotId,
    /// How many items were reserved for this request.
    pub reserved_quantity: u16,
}

/// Segment-local queues for drone logistics IPC.
///
/// Uses fully double-buffered queues for lock-free parallel execution:
/// - Segments write to `outgoing_*` during segment phase
/// - Networks read from `pending_*` during network phase
/// - Networks write to `incoming_*_write`, segments read from `incoming_*_read`
/// - At sync barrier: swap all buffers with `std::mem::swap`
///
/// This design enables true parallel execution with `std::thread::scope` without any locks.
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

    // === INCOMING: Double-buffered for lock-free parallel access ===
    /// Cargo pickups (write buffer - networks write here).
    incoming_pickups_write: Vec<CargoPickup>,
    /// Cargo pickups (read buffer - segments read here).
    incoming_pickups_read: Vec<CargoPickup>,

    /// Cargo deliveries (write buffer - networks write here).
    incoming_cargo_write: Vec<CargoDelivery>,
    /// Cargo deliveries (read buffer - segments read here).
    incoming_cargo_read: Vec<CargoDelivery>,

    /// Drone returns (write buffer - networks write here).
    incoming_drone_returns_write: Vec<DroneReturn>,
    /// Drone returns (read buffer - segments read here).
    incoming_drone_returns_read: Vec<DroneReturn>,

    /// Dispatch notifications (write buffer - networks write here).
    incoming_dispatches_write: Vec<DispatchNotification>,
    /// Dispatch notifications (read buffer - segments read here).
    incoming_dispatches_read: Vec<DispatchNotification>,

    /// Demand expirations from network (write buffer - networks write here).
    incoming_demand_expirations_write: Vec<DemandExpired>,
    /// Demand expirations from network (read buffer - segments read here).
    incoming_demand_expirations_read: Vec<DemandExpired>,

    /// Local supplier cache (updated from network broadcasts).
    supplier_cache: SupplierCache,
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
            && self.incoming_pickups_write == other.incoming_pickups_write
            && self.incoming_pickups_read == other.incoming_pickups_read
            && self.incoming_cargo_write == other.incoming_cargo_write
            && self.incoming_cargo_read == other.incoming_cargo_read
            && self.incoming_drone_returns_write == other.incoming_drone_returns_write
            && self.incoming_drone_returns_read == other.incoming_drone_returns_read
            && self.incoming_dispatches_write == other.incoming_dispatches_write
            && self.incoming_dispatches_read == other.incoming_dispatches_read
            && self.incoming_demand_expirations_write == other.incoming_demand_expirations_write
            && self.incoming_demand_expirations_read == other.incoming_demand_expirations_read
            && self.supplier_cache == other.supplier_cache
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
            incoming_pickups_write: Vec::new(),
            incoming_pickups_read: Vec::new(),
            incoming_cargo_write: Vec::new(),
            incoming_cargo_read: Vec::new(),
            incoming_drone_returns_write: Vec::new(),
            incoming_drone_returns_read: Vec::new(),
            incoming_dispatches_write: Vec::new(),
            incoming_dispatches_read: Vec::new(),
            incoming_demand_expirations_write: Vec::new(),
            incoming_demand_expirations_read: Vec::new(),
            supplier_cache: SupplierCache::default(),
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

    // === Incoming queue methods (networks write to _write, segments read from _read) ===

    /// Pushes an incoming cargo pickup to the write buffer (called at barrier).
    pub fn push_pickup(&mut self, pickup: CargoPickup) {
        self.incoming_pickups_write.push(pickup);
    }

    /// Pushes an incoming cargo delivery to the write buffer (called at barrier).
    pub fn push_cargo(&mut self, cargo: CargoDelivery) {
        self.incoming_cargo_write.push(cargo);
    }

    /// Pushes an incoming drone return to the write buffer (called at barrier).
    pub fn push_drone_return(&mut self, drone_return: DroneReturn) {
        self.incoming_drone_returns_write.push(drone_return);
    }

    /// Drains all incoming cargo pickups from the read buffer (called by segment).
    pub fn drain_incoming_pickups(&mut self) -> impl Iterator<Item = CargoPickup> + '_ {
        self.incoming_pickups_read.drain(..)
    }

    /// Drains all incoming cargo deliveries from the read buffer (called by segment).
    pub fn drain_incoming_cargo(&mut self) -> impl Iterator<Item = CargoDelivery> + '_ {
        self.incoming_cargo_read.drain(..)
    }

    /// Drains all incoming drone returns from the read buffer (called by segment).
    pub fn drain_incoming_drone_returns(&mut self) -> impl Iterator<Item = DroneReturn> + '_ {
        self.incoming_drone_returns_read.drain(..)
    }

    /// Pushes an incoming dispatch notification to the write buffer (called at barrier).
    pub fn push_dispatch(&mut self, dispatch: DispatchNotification) {
        self.incoming_dispatches_write.push(dispatch);
    }

    /// Drains all incoming dispatch notifications from the read buffer (called by segment).
    pub fn drain_incoming_dispatches(&mut self) -> impl Iterator<Item = DispatchNotification> + '_ {
        self.incoming_dispatches_read.drain(..)
    }

    /// Pushes an incoming demand expiration to the write buffer (called at barrier).
    pub fn push_demand_expiration(&mut self, expired: DemandExpired) {
        self.incoming_demand_expirations_write.push(expired);
    }

    /// Drains all incoming demand expirations from the read buffer (called by segment).
    pub fn drain_incoming_demand_expirations(
        &mut self,
    ) -> impl Iterator<Item = DemandExpired> + '_ {
        self.incoming_demand_expirations_read.drain(..)
    }

    // === Sync barrier: swap all buffers ===

    /// Returns a copy of outgoing capacity updates (for broadcasting to all segment caches).
    pub fn get_outgoing_capacity(&self) -> Vec<CapacityUpdate> {
        self.outgoing_capacity.clone()
    }

    /// Swaps all double-buffered queues for the next tick.
    /// Called at the sync barrier between segment and network phases.
    ///
    /// After this call:
    /// - Previous `outgoing_*` contents are in `pending_*` for network processing
    /// - Previous `incoming_*_write` contents are in `incoming_*_read` for segment processing
    pub fn swap_buffers(&mut self) {
        // Swap outgoing → pending
        std::mem::swap(&mut self.outgoing_capacity, &mut self.pending_capacity);
        std::mem::swap(
            &mut self.outgoing_demand_requests,
            &mut self.pending_demand_requests,
        );
        std::mem::swap(
            &mut self.outgoing_dispatch_failures,
            &mut self.pending_dispatch_failures,
        );

        // Swap incoming write → read
        std::mem::swap(
            &mut self.incoming_pickups_write,
            &mut self.incoming_pickups_read,
        );
        std::mem::swap(
            &mut self.incoming_cargo_write,
            &mut self.incoming_cargo_read,
        );
        std::mem::swap(
            &mut self.incoming_drone_returns_write,
            &mut self.incoming_drone_returns_read,
        );
        std::mem::swap(
            &mut self.incoming_dispatches_write,
            &mut self.incoming_dispatches_read,
        );
        std::mem::swap(
            &mut self.incoming_demand_expirations_write,
            &mut self.incoming_demand_expirations_read,
        );
    }

    // === Supplier cache ===

    /// Returns a reference to the supplier cache.
    pub fn supplier_cache(&self) -> &SupplierCache {
        &self.supplier_cache
    }

    /// Returns a mutable reference to the supplier cache.
    pub fn supplier_cache_mut(&mut self) -> &mut SupplierCache {
        &mut self.supplier_cache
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

    /// Resets the capacity broadcast countdown.
    pub fn reset_broadcast_countdown(&mut self) {
        self.capacity_broadcast_countdown = CAPACITY_BROADCAST_INTERVAL;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::messages::DispatchFailureReason;
    use factory_types::*;

    // Helper constructors for minimal distinguishable messages.

    fn station(index: u16) -> StationRef {
        StationRef::new(SegmentId::new(index, 0), StationId::new(0))
    }

    fn capacity_update(tick: Ticks) -> CapacityUpdate {
        CapacityUpdate {
            supplier: station(0),
            slot_id: StationSlotId(0),
            item_type: 1,
            available: 10,
            coordinates: GlobalPosition::at_origin(0, 0),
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
            demander_slot: StationSlotId(0),
            demander_coords: GlobalPosition::at_origin(0, 0),
            item_type: 1,
            quantity: 5,
            min_batch: 1,
            tick: 0,
            has_available_local_drone: false,
            has_available_global_drone: false,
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

    fn cargo_pickup(quantity: u16) -> CargoPickup {
        CargoPickup {
            request_id: RequestId::new(0, 0, 0),
            supplier: station(0),
            slot_id: StationSlotId(0),
            item_type: 1,
            quantity,
        }
    }

    fn cargo_delivery(quantity: u16) -> CargoDelivery {
        CargoDelivery {
            request_id: RequestId::new(0, 0, 0),
            dest_station: station(0),
            dest_slot: StationSlotId(0),
            item_type: 1,
            quantity,
        }
    }

    fn drone_return(mode: TransportMode) -> DroneReturn {
        DroneReturn {
            request_id: RequestId::new(0, 0, 0),
            owner_station: station(0),
            transport_mode: mode,
        }
    }

    fn dispatch_notification(id: u32) -> DispatchNotification {
        DispatchNotification {
            request_id: RequestId::new(0, 0, id),
            dispatcher: station(0),
            energy_cost: 100,
            supplier: station(1),
            supplier_slot: StationSlotId(0),
            demander: station(2),
            demander_slot: StationSlotId(0),
            item_type: 1,
            quantity: 5,
            arrival_tick: 100,
            flight_id: FlightId(0),
            drone_owner: station(0),
            transport_mode: TransportMode::Local,
        }
    }

    // =========================================================================
    // Swap Buffer Tests
    // =========================================================================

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
    fn swap_moves_incoming_pickups_write_to_read() {
        let mut q = DroneQueues::new();
        q.push_pickup(cargo_pickup(20));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_pickups().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].quantity, 20);
    }

    #[test]
    fn swap_moves_incoming_cargo_write_to_read() {
        let mut q = DroneQueues::new();
        q.push_cargo(cargo_delivery(15));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_cargo().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].quantity, 15);
    }

    #[test]
    fn swap_moves_incoming_drone_returns_write_to_read() {
        let mut q = DroneQueues::new();
        q.push_drone_return(drone_return(TransportMode::Global));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_drone_returns().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].transport_mode, TransportMode::Global);
    }

    #[test]
    fn swap_moves_incoming_dispatches_write_to_read() {
        let mut q = DroneQueues::new();
        q.push_dispatch(dispatch_notification(99));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_dispatches().collect();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].request_id, RequestId::new(0, 0, 99));
    }

    // =========================================================================
    // Push/Drain Symmetry: Outgoing → Pending
    // =========================================================================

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
    fn multiple_dispatch_failures_round_trip() {
        let mut q = DroneQueues::new();
        q.push_dispatch_failure(dispatch_failure(5));
        q.push_dispatch_failure(dispatch_failure(6));
        q.swap_buffers();
        let items: Vec<_> = q.drain_pending_dispatch_failures().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[1].request_id, RequestId::new(0, 0, 6));
    }

    // =========================================================================
    // Push/Drain Symmetry: Incoming
    // =========================================================================

    #[test]
    fn multiple_pickups_round_trip() {
        let mut q = DroneQueues::new();
        q.push_pickup(cargo_pickup(1));
        q.push_pickup(cargo_pickup(2));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_pickups().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].quantity, 1);
        assert_eq!(items[1].quantity, 2);
    }

    #[test]
    fn multiple_cargo_deliveries_round_trip() {
        let mut q = DroneQueues::new();
        q.push_cargo(cargo_delivery(10));
        q.push_cargo(cargo_delivery(20));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_cargo().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].quantity, 10);
        assert_eq!(items[1].quantity, 20);
    }

    #[test]
    fn multiple_drone_returns_round_trip() {
        let mut q = DroneQueues::new();
        q.push_drone_return(drone_return(TransportMode::Local));
        q.push_drone_return(drone_return(TransportMode::Global));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_drone_returns().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].transport_mode, TransportMode::Local);
        assert_eq!(items[1].transport_mode, TransportMode::Global);
    }

    #[test]
    fn multiple_dispatches_round_trip() {
        let mut q = DroneQueues::new();
        q.push_dispatch(dispatch_notification(1));
        q.push_dispatch(dispatch_notification(2));
        q.swap_buffers();
        let items: Vec<_> = q.drain_incoming_dispatches().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].request_id, RequestId::new(0, 0, 1));
        assert_eq!(items[1].request_id, RequestId::new(0, 0, 2));
    }

    // =========================================================================
    // Outgoing Not Visible Until Swap
    // =========================================================================

    #[test]
    fn outgoing_capacity_not_visible_in_pending_before_swap() {
        let mut q = DroneQueues::new();
        q.push_capacity_update(capacity_update(1));
        assert_eq!(q.drain_pending_capacity().count(), 0);
    }

    #[test]
    fn outgoing_demand_not_visible_in_pending_before_swap() {
        let mut q = DroneQueues::new();
        q.push_demand_request(demand_request(1));
        assert_eq!(q.drain_pending_demand_requests().count(), 0);
    }

    #[test]
    fn outgoing_failures_not_visible_in_pending_before_swap() {
        let mut q = DroneQueues::new();
        q.push_dispatch_failure(dispatch_failure(1));
        assert_eq!(q.drain_pending_dispatch_failures().count(), 0);
    }

    #[test]
    fn incoming_pickups_not_visible_in_read_before_swap() {
        let mut q = DroneQueues::new();
        q.push_pickup(cargo_pickup(1));
        assert_eq!(q.drain_incoming_pickups().count(), 0);
    }

    // =========================================================================
    // Request ID Generation
    // =========================================================================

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

    // =========================================================================
    // Capacity Broadcast Countdown
    // =========================================================================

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
    fn countdown_stays_at_zero_after_reaching_it() {
        let mut q = DroneQueues::new();
        for _ in 0..CAPACITY_BROADCAST_INTERVAL {
            q.tick_broadcast_countdown();
        }
        assert!(q.should_broadcast_capacity());
        // Extra ticks should not underflow; should remain at 0.
        q.tick_broadcast_countdown();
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
    fn reset_then_countdown_cycle_works() {
        let mut q = DroneQueues::new();
        // First cycle
        for _ in 0..CAPACITY_BROADCAST_INTERVAL {
            q.tick_broadcast_countdown();
        }
        assert!(q.should_broadcast_capacity());
        q.reset_broadcast_countdown();
        // Second cycle
        for _ in 0..CAPACITY_BROADCAST_INTERVAL {
            q.tick_broadcast_countdown();
        }
        assert!(q.should_broadcast_capacity());
    }
}
