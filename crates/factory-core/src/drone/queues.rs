//! Drone logistics IPC queues for segment-network communication.
//!
//! Uses fully double-buffered queues for lock-free parallel execution:
//! - Segments write to `outgoing_*` during segment phase
//! - Networks read from `pending_*` during network phase
//! - At sync barrier: swap all buffers with `std::mem::swap`

use crate::drone::cache::SupplierCache;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn, LogisticsRequest, LogisticsResponse,
};
use crate::power::PowerConsumerId;
use factory_types::{RequestId, SegmentLocalStationId, Ticks};

/// Interval between capacity broadcasts (in ticks).
pub const CAPACITY_BROADCAST_INTERVAL: Ticks = 10;

/// Tracks a pending logistics request for rejection handling.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PendingRequest {
    /// The station that made this request.
    pub station_id: SegmentLocalStationId,
    /// The power consumer ID for energy refunds.
    pub consumer_id: PowerConsumerId,
    /// When the request was submitted.
    pub submitted_at: Ticks,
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
#[derive(Debug, PartialEq)]
pub struct DroneQueues {
    // === OUTGOING (Segments write current tick) ===
    /// Logistics requests to network (current tick) - LEGACY, replaced by demand_requests.
    outgoing_requests: Vec<LogisticsRequest>,
    /// Capacity updates to network (current tick).
    outgoing_capacity: Vec<CapacityUpdate>,
    /// Demand requests to network (current tick) - NEW.
    outgoing_demand_requests: Vec<DemandRequest>,
    /// Dispatch failures to network (current tick) - NEW.
    outgoing_dispatch_failures: Vec<DispatchFailure>,

    // === PENDING (Networks read from previous tick) ===
    /// Logistics requests for network to process - LEGACY, replaced by demand_requests.
    pending_requests: Vec<LogisticsRequest>,
    /// Capacity updates for network to process.
    pending_capacity: Vec<CapacityUpdate>,
    /// Demand requests for network to process - NEW.
    pending_demand_requests: Vec<DemandRequest>,
    /// Dispatch failures for network to process - NEW.
    pending_dispatch_failures: Vec<DispatchFailure>,

    // === INCOMING: Double-buffered for lock-free parallel access ===
    /// Responses from network (write buffer - networks write here).
    incoming_responses_write: Vec<LogisticsResponse>,
    /// Responses from network (read buffer - segments read here).
    incoming_responses_read: Vec<LogisticsResponse>,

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

    /// Dispatch notifications (write buffer - networks write here) - NEW.
    incoming_dispatches_write: Vec<DispatchNotification>,
    /// Dispatch notifications (read buffer - segments read here) - NEW.
    incoming_dispatches_read: Vec<DispatchNotification>,

    /// Local supplier cache (updated from network broadcasts).
    supplier_cache: SupplierCache,
    /// Ticks until next capacity broadcast.
    capacity_broadcast_countdown: Ticks,

    /// Next request ID to assign.
    next_request_id: u64,
}

impl Default for DroneQueues {
    fn default() -> Self {
        Self {
            outgoing_requests: Vec::new(),
            outgoing_capacity: Vec::new(),
            outgoing_demand_requests: Vec::new(),
            outgoing_dispatch_failures: Vec::new(),
            pending_requests: Vec::new(),
            pending_capacity: Vec::new(),
            pending_demand_requests: Vec::new(),
            pending_dispatch_failures: Vec::new(),
            incoming_responses_write: Vec::new(),
            incoming_responses_read: Vec::new(),
            incoming_pickups_write: Vec::new(),
            incoming_pickups_read: Vec::new(),
            incoming_cargo_write: Vec::new(),
            incoming_cargo_read: Vec::new(),
            incoming_drone_returns_write: Vec::new(),
            incoming_drone_returns_read: Vec::new(),
            incoming_dispatches_write: Vec::new(),
            incoming_dispatches_read: Vec::new(),
            supplier_cache: SupplierCache::default(),
            capacity_broadcast_countdown: CAPACITY_BROADCAST_INTERVAL,
            next_request_id: 0,
        }
    }
}

impl DroneQueues {
    /// Creates a new empty drone queues structure.
    pub fn new() -> Self {
        Self::default()
    }

    // === Outgoing queue methods (segments write) ===

    /// Pushes a logistics request to the outgoing queue (LEGACY).
    pub fn push_request(&mut self, request: LogisticsRequest) {
        self.outgoing_requests.push(request);
    }

    /// Pushes a capacity update to the outgoing queue.
    pub fn push_capacity_update(&mut self, update: CapacityUpdate) {
        self.outgoing_capacity.push(update);
    }

    /// Pushes a demand request to the outgoing queue (NEW).
    pub fn push_demand_request(&mut self, request: DemandRequest) {
        self.outgoing_demand_requests.push(request);
    }

    /// Pushes a dispatch failure to the outgoing queue (NEW).
    pub fn push_dispatch_failure(&mut self, failure: DispatchFailure) {
        self.outgoing_dispatch_failures.push(failure);
    }

    // === Pending queue methods (networks read at barrier) ===

    /// Drains pending requests (for network processing) - LEGACY.
    pub fn drain_pending_requests(&mut self) -> impl Iterator<Item = LogisticsRequest> + '_ {
        self.pending_requests.drain(..)
    }

    /// Drains pending capacity updates (for network processing).
    pub fn drain_pending_capacity(&mut self) -> impl Iterator<Item = CapacityUpdate> + '_ {
        self.pending_capacity.drain(..)
    }

    /// Drains pending demand requests (for network processing) - NEW.
    pub fn drain_pending_demand_requests(&mut self) -> impl Iterator<Item = DemandRequest> + '_ {
        self.pending_demand_requests.drain(..)
    }

    /// Drains pending dispatch failures (for network processing) - NEW.
    pub fn drain_pending_dispatch_failures(
        &mut self,
    ) -> impl Iterator<Item = DispatchFailure> + '_ {
        self.pending_dispatch_failures.drain(..)
    }

    // === Incoming queue methods (networks write to _write, segments read from _read) ===

    /// Pushes an incoming response to the write buffer (called at barrier).
    pub fn push_response(&mut self, response: LogisticsResponse) {
        self.incoming_responses_write.push(response);
    }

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

    /// Drains all incoming responses from the read buffer (called by segment).
    pub fn drain_incoming_responses(&mut self) -> impl Iterator<Item = LogisticsResponse> + '_ {
        self.incoming_responses_read.drain(..)
    }

    /// Pushes an incoming dispatch notification to the write buffer (called at barrier) - NEW.
    pub fn push_dispatch(&mut self, dispatch: DispatchNotification) {
        self.incoming_dispatches_write.push(dispatch);
    }

    /// Drains all incoming dispatch notifications from the read buffer (called by segment) - NEW.
    pub fn drain_incoming_dispatches(&mut self) -> impl Iterator<Item = DispatchNotification> + '_ {
        self.incoming_dispatches_read.drain(..)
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
        std::mem::swap(&mut self.outgoing_requests, &mut self.pending_requests);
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
            &mut self.incoming_responses_write,
            &mut self.incoming_responses_read,
        );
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
        let id = RequestId(self.next_request_id);
        self.next_request_id += 1;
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
