//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](crate::drone::station::SegmentStationArrays) - Segment-local station storage
//! - [`FlightArrays`](crate::drone::flight::FlightArrays) - In-flight drone tracking and cargo management
//! - [`DroneNetwork`](crate::drone::network::DroneNetwork) - Network-scoped supply/demand matching
//! - [`Messages`](crate::drone::messages) - IPC message types for queue-based communication
//! - [`SupplierCache`](crate::drone::cache::SupplierCache) - Network-level supplier capacity cache
//! - [`DroneQueues`](crate::drone::queues::DroneQueues) - Double-buffered IPC between segments and networks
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
//! │                        Universe::run() Per Tick                         │
//! ├─────────────────────────────────────────────────────────────────────────┤
//! │                                                                         │
//! │  Phase 1: Network Processing (sequential, server-mode only)             │
//! │  ├── For each DroneNetwork:                                             │
//! │  │   ├── Ingest capacity updates from pending_capacity                  │
//! │  │   ├── Handle dispatch failures from pending_dispatch_failures        │
//! │  │   ├── Ingest demand requests + schedule trips → emit FlightInfo      │
//! │  │   ├── Advance in-flight drones (state machine; no message emit)      │
//! │  │   └── expire_old_demands → emit DemandExpired                        │
//! │  └── Sync into segment apply queue: enqueue_flight_events +             │
//! │      queue_demand_expired_apply on each touched segment / Universe.     │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 2: Segment Processing (parallel)                                 │
//! │  ├── Pre-phase (sequential): apply_due_demand_expirations(tick) +       │
//! │  │   cleanup_completed_flights, then per-segment                        │
//! │  │   drain_and_process_drone_events_at(tick).                           │
//! │  ├── For each Segment (parallel):                                       │
//! │  │   ├── Run factory / belt / router / fluid execution                  │
//! │  │   ├── Generate capacity broadcasts (every N ticks)                   │
//! │  │   ├── Generate new demand requests                                   │
//! │  │   └── Write to outgoing queues (no locks needed)                     │
//! │  └── Segments write independently to their outgoing queues              │
//! │                                                                         │
//! │  ════════════════════ SYNC BARRIER ════════════════════                 │
//! │                                                                         │
//! │  Phase 3: Prepare for next tick                                         │
//! │  ├── swap_buffers on each segment (outgoing↔pending)                    │
//! │  └── Advance current_tick                                               │
//! │                                                                         │
//! └─────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Queue Buffer Swapping
//!
//! [`DroneQueues`](crate::drone::queues::DroneQueues) double-buffers the
//! segment-to-network outgoing direction:
//!
//! - **Outgoing buffers**: Segments write to `outgoing_*` during Phase 2
//! - **Pending buffers**: Networks read from `pending_*` during Phase 1
//!
//! At each sync barrier, `swap_buffers()` atomically exchanges:
//! - `outgoing_capacity` ↔ `pending_capacity`
//! - `outgoing_demand_requests` ↔ `pending_demand_requests`
//! - `outgoing_dispatch_failures` ↔ `pending_dispatch_failures`
//!
//! The reverse direction (network-to-segment per-flight side-effects)
//! flows through the [`SegmentPortState`](crate::drone::SegmentPortState)-owned
//! tick-keyed generic effect-apply queue populated from
//! [`messages::FlightInfo`](crate::drone::messages::FlightInfo)
//! broadcasts — see
//! [`SegmentPortState::enqueue_effect`](crate::drone::SegmentPortState::enqueue_effect)
//! +
//! [`SegmentPortState::drain_effects_at`](crate::drone::SegmentPortState::drain_effects_at)
//! — and the universe-level
//! [`Universe::queue_demand_expired_apply`](crate::world::Universe::queue_demand_expired_apply)
//! cancellation queue.
//!
//! ## Stale Data Tolerance
//!
//! The network's [`SupplierCache`](crate::drone::cache::SupplierCache) is intentionally stale (updated at sync barriers).
//! This enables parallel execution but means:
//!
//! - Scheduling decisions use cached capacities (up to one tick behind)
//! - Multiple demands may target the same supplier in one tick
//! - Dispatch failures are expected and handled via re-scheduling
//!
//! The [`DroneNetwork::handle_dispatch_failures`](crate::drone::network::DroneNetwork::handle_dispatch_failures)
//! method moves failed demands back to pending for the next scheduling cycle.

pub mod cache;
pub mod config;
pub mod effect;
pub mod flight;
pub mod messages;
pub mod network;
pub mod queues;
pub mod segment_state;
pub mod station;
pub mod transport;

pub use station::{StationInfo, StationSlotInfo};

/// Error types for drone station operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DroneError {
    /// The station was not found.
    StationNotFound,
    /// Cannot set drone count below in-flight drones.
    InFlightDronesExceedCount { in_flight: u16, requested: u16 },
    /// Cannot remove more drones than are available (not in-flight).
    InsufficientAvailableDrones { available: u16, requested: u16 },
    /// Station's segment belongs to a different world than the facade.
    CrossWorld {
        segment: SegmentId,
        facade_world: factory_types::WorldId,
    },
}

impl std::fmt::Display for DroneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StationNotFound => write!(f, "station not found"),
            Self::InFlightDronesExceedCount {
                in_flight,
                requested,
            } => write!(
                f,
                "cannot set drone count to {requested}: {in_flight} drones are in flight"
            ),
            Self::InsufficientAvailableDrones {
                available,
                requested,
            } => write!(
                f,
                "cannot remove {requested} drones: only {available} available"
            ),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "station's segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
        }
    }
}

impl std::error::Error for DroneError {}

use factory_types::{SegmentId, Ticks};

pub use cache::{CachedCapacity, SupplierCache};
pub use config::{
    DisplacedItems, DroneModeConfig, SlotConfiguration, SlotMode, StationConfig, StationSlotConfig,
    TransportCostConfig, TransportCostConfigRegistry, TripCost,
};
pub use effect::{
    AppliedPortWithdraw, CancelOp, CoreCorrelationId, CoreEffect, CorePort, EffectKind,
    EnqueuedEffect, PortSupplyObservable, StationDroneDir, StructuralEvent,
};
pub use flight::{
    DroneFlightState, FlightArrays, FlightCleanupDisposition, FlightCleanupEntry, FlightRequest,
    ObservedFlightState,
};
pub use messages::{
    CapacityUpdate, DemandExpired, DemandRequest, DispatchFailure, DispatchFailureReason,
    FlightDirection, FlightDisposition, FlightInfo,
};
pub use network::DroneNetwork;
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use segment_state::{SegmentPortState, SegmentSpatialState};
pub use station::SegmentStationArrays;
pub use transport::TransportDistance;

/// Network-side expiry for un-schedulable `pending_demands`. After this many
/// ticks without being matched to a supplier, the network drops the demand
/// and emits a `DemandExpired` notification back to the originating segment.
///
/// Sized to ~10 × [`queues::CAPACITY_BROADCAST_INTERVAL`] (10 ticks), so the
/// network sees ~10 capacity-broadcast cycles from every supplier before
/// declaring a demand un-matchable.
///
/// Strictly less than [`DEMAND_REQUEST_TIMEOUT`]: the segment-side sweep is
/// the safety net for true pipeline message loss, while this network-driven
/// path handles the common "no supplier with capacity" case.
pub const NETWORK_DEMAND_EXPIRY_TICKS: Ticks = 100;

/// Timeout for pending demand requests. If a request hasn't been fulfilled
/// after this many ticks, the reservation is cleared to prevent leaks.
///
/// Under normal operation [`NETWORK_DEMAND_EXPIRY_TICKS`] fires earlier and
/// the network → segment `DemandExpired` path clears the reservation. This
/// segment-side sweep is reserved for true pipeline message loss.
pub const DEMAND_REQUEST_TIMEOUT: Ticks = 200;

/// Ticks between timed retries for sub-threshold demand (space > 0 but < min_batch).
pub const SUB_THRESHOLD_DEMAND_RETRY_TICKS: Ticks = 16;
