//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](station::SegmentStationArrays) - Segment-local station storage
//! - [`FlightArrays`](flight::FlightArrays) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](network::DroneNetwork) - Network-scoped supply/demand matching
//! - [`Messages`](messages) - IPC message types for queue-based communication
//! - [`SupplierCache`](cache::SupplierCache) - Network-level supplier capacity cache
//! - [`DroneQueues`](queues::DroneQueues) - Double-buffered IPC between segments and networks
//! - [`Matching`](matching) - Distance-based supplier/demander matching algorithms
//!
//! # Design
//!
//! - Stations are segment-local for parallel execution
//! - Network-controlled dispatch: network decides who dispatches drones
//! - PULL-first, PUSH-fallback: demanders use their drones first, then push-enabled suppliers
//! - Queue-based IPC decouples segments from drone networks
//! - Distance-based matching: closest supplier is preferred
//!
//! # Sync Barrier Protocol
//!
//! Drone logistics uses a **three-phase execution model** with sync barriers to enable
//! parallel segment processing while maintaining consistency:
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────────────┐
//! │                        World::run() Per Tick                            │
//! ├─────────────────────────────────────────────────────────────────────────┤
//! │                                                                         │
//! │  Phase 1: Network Processing (sequential)                               │
//! │  ├── For each DroneNetwork:                                             │
//! │  │   ├── Swap queue buffers (outgoing → pending)                        │
//! │  │   ├── Ingest capacity updates from pending_capacity                  │
//! │  │   ├── Ingest demand requests from pending_demand_requests            │
//! │  │   ├── Handle dispatch failures from pending_dispatch_failures        │
//! │  │   ├── Schedule trips (PULL then PUSH phases)                         │
//! │  │   ├── Advance in-flight drones, process arrivals                     │
//! │  │   └── Route notifications to segment incoming queues                 │
//! │  └── Invalidate stale cache entries                                     │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 2: Segment Processing (parallel)                                 │
//! │  ├── For each Segment (can run in parallel):                            │
//! │  │   ├── Swap incoming queue buffers (write → read)                     │
//! │  │   ├── Process dispatch notifications (dispatch drones)               │
//! │  │   ├── Process cargo pickups (decrement supplier inventory)           │
//! │  │   ├── Process cargo deliveries (add items to demander)               │
//! │  │   ├── Process drone returns (increment available drones)             │
//! │  │   ├── Generate capacity broadcasts (every N ticks)                   │
//! │  │   ├── Generate new demand requests                                   │
//! │  │   └── Write to outgoing queues (no locks needed)                     │
//! │  └── Segments write independently to their outgoing queues              │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 3: Prepare for next tick                                         │
//! │  └── Advance tick counters                                              │
//! │                                                                         │
//! └─────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Queue Buffer Swapping
//!
//! [`DroneQueues`] uses double-buffered queues for lock-free parallel execution:
//!
//! - **Outgoing buffers**: Segments write to `outgoing_*` during Phase 2
//! - **Pending buffers**: Networks read from `pending_*` during Phase 1
//! - **Incoming buffers**: Networks write to `incoming_*_write`, segments read from `incoming_*_read`
//!
//! At each sync barrier, `swap_buffers()` atomically exchanges:
//! - `outgoing_capacity` ↔ `pending_capacity`
//! - `outgoing_demand_requests` ↔ `pending_demand_requests`
//! - `outgoing_dispatch_failures` ↔ `pending_dispatch_failures`
//! - `incoming_*_write` ↔ `incoming_*_read`
//!
//! ## Stale Data Tolerance
//!
//! The network's [`SupplierCache`] is intentionally stale (updated at sync barriers).
//! This enables parallel execution but means:
//!
//! - Scheduling decisions use cached capacities (up to one tick behind)
//! - Multiple demands may target the same supplier in one tick
//! - Dispatch failures are expected and handled via re-scheduling
//!
//! The [`DroneNetwork::handle_dispatch_failures`](network::DroneNetwork::handle_dispatch_failures)
//! method moves failed demands back to pending for the next scheduling cycle.

pub mod cache;
pub mod flight;
pub mod matching;
pub mod messages;
pub mod network;
pub mod queues;
pub mod station;
pub mod transport;

pub use cache::{CachedCapacity, SupplierCache};
pub use flight::{DroneFlightState, FlightArrays};
pub use matching::{DemanderMatch, SupplierMatch, find_closest_demander, find_closest_supplier};
pub use messages::{
    CapacityUpdate, CargoDelivery, DemandRequest, DispatchFailure, DispatchFailureReason,
    DispatchNotification, DroneReturn,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use station::{
    DroneModeConfig, SegmentStationArrays, SlotMode, StationSlotConfig, StationSlotState,
};
pub use transport::{TripCost, TripParams};
