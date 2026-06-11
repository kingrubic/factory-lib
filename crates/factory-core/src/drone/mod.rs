//! Drone logistics system for point-to-point item transport between stations.
//!
//! This module implements a logistics station and drone delivery system inspired
//! by Dyson Sphere Program. Stations are segment-local entities that exchange items
//! via drones within networks using a queue-based IPC model.
//!
//! # Key Components
//!
//! - [`SegmentStationArrays`](crate::drone::station::SegmentStationArrays) - Segment-local station storage
//! - `FlightArrays` - In-flight drone tracking and cargo management
//!   (factory-spatial Step 5c-ii: moved to the `factory-spatial` crate)
//! - `DroneNetwork` - Network-scoped supply/demand matching
//!   (factory-spatial Step 5c-ii: in `factory-spatial`)
//! - [`Messages`](factory_spatial_types::messages) - IPC message types for queue-based communication
//! - `SupplierCache` - Network-level supplier capacity cache
//!   (factory-spatial Step 5c-ii: in `factory-spatial`)
//! - `DroneQueues` - Double-buffered IPC between segments and networks
//!   (factory-spatial Step 5c-ii: in `factory-spatial`)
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
//! │  │   └── expire_old_demands → emit CancelOp (AgedOut)                   │
//! │  └── Sync into segment apply queue: enqueue_flight_events +             │
//! │      queue_cancel on each touched segment / Universe.                   │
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
//! `DroneQueues` (factory-spatial Step 5c-ii: in `factory-spatial`) double-buffers the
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
//! [`messages::FlightInfo`](factory_spatial_types::messages::FlightInfo)
//! broadcasts — see
//! [`SegmentPortState::enqueue_effect`](crate::drone::SegmentPortState::enqueue_effect)
//! +
//! [`SegmentPortState::drain_effects_at`](crate::drone::SegmentPortState::drain_effects_at)
//! — and the universe-level
//! `SpatialSim::queue_cancel` (factory-spatial Step 5c-ii)
//! cancellation queue.
//!
//! ## Stale Data Tolerance
//!
//! The network's `SupplierCache` (factory-spatial Step 5c-ii: in
//! `factory-spatial`) is intentionally stale (updated at sync barriers).
//! This enables parallel execution but means:
//!
//! - Scheduling decisions use cached capacities (up to one tick behind)
//! - Multiple demands may target the same supplier in one tick
//! - Dispatch failures are expected and handled via re-scheduling
//!
//! The `DroneNetwork::handle_dispatch_failures` method (factory-spatial
//! Step 5c-ii: in `factory-spatial`)
//! moves failed demands back to pending for the next scheduling cycle.

// factory-spatial Step 5c-ii (P-CRATE): `cache`, `flight`, `network`,
// `queues`, `segment_spatial_state`, `transport`, `transport_cost`
// moved to the `factory-spatial` crate (`git mv`). The generic
// two-lane seam vocab (`effect`) + the belt-coupled core port
// endpoint (`config`, `segment_state`, `station`) STAY here;
// `factory_spatial::*` names them via `factory_core::drone::*`
// (spatial→core, allowed). No `core → spatial` Cargo edge.
pub mod config;
pub mod effect;
pub mod segment_state;
pub mod station;

pub use station::{StationInfo, StationInfoCoreFields, StationSlotInfo};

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
    /// Cannot set drone count below in-flight + pending-dispatched drones.
    /// Pending-dispatched drones have been committed by the scheduler but
    /// have not yet fired their `Dispatch` event on the per-segment
    /// scheduler-apply queue (the window between `T_decide` and
    /// `dispatch_tick = T_decide + drone_apply_delay`). A player drone-count
    /// reduction inside that window must not invalidate the pending dispatch,
    /// otherwise the Q0 contract gate trips in debug and a release-build
    /// phantom flight ships items without a drone (cause C2 of the
    /// post-Phase-7 review).
    PendingDispatchesExceedCount {
        in_flight: u16,
        pending_dispatches: u16,
        requested: u16,
    },
    /// `Add` would overflow `u16`. The wire op is `DroneCountChange::Add(u16)`,
    /// so a malicious or buggy client can request a count above `u16::MAX -
    /// current_total`. Caught before any mutation runs (cause C3 of the
    /// post-Phase-7 review).
    DroneCountOverflow { current_total: u16, requested: u16 },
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
            Self::PendingDispatchesExceedCount {
                in_flight,
                pending_dispatches,
                requested,
            } => write!(
                f,
                "cannot set drone count to {requested}: {in_flight} in flight + \
                 {pending_dispatches} pending dispatch (scheduler-committed, not yet departed)"
            ),
            Self::DroneCountOverflow {
                current_total,
                requested,
            } => write!(
                f,
                "drone count add overflows u16: current total {current_total} + requested {requested} > {}",
                u16::MAX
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

use factory_types::SegmentId;

// Phase 7a-iii: `DroneModeConfig` moved to `factory-spatial-types` (it
// is the conservation-invariant RHS — consumer-domain). Callers `use
// factory_spatial_types::DroneModeConfig` explicitly; the
// re-export from `factory_core::drone` was dropped to make the
// substrate↔consumer boundary explicit at the import line.
pub use config::{DisplacedItems, SlotConfiguration, SlotMode, StationConfig, StationSlotConfig};
pub use effect::{
    AppliedPortWithdraw, CoreCorrelationId, CoreEffect, CorePort, EffectKind, EnqueuedEffect,
    PortObservable, StructuralEvent,
};
pub use segment_state::SegmentPortState;
pub use station::SegmentStationArrays;
// factory-spatial Step 5c-ii: `CachedCapacity`/`SupplierCache`/
// `DroneFlightState`/`FlightArrays`/`FlightCleanup*`/`FlightRequest`/
// `ObservedFlightState`/`DroneNetwork`/`CAPACITY_BROADCAST_INTERVAL`/
// `DroneQueues`/`PendingRequest`/`SegmentSpatialState`/
// `TransportDistance`/`TransportCostConfig`/`TransportCostConfigRegistry`/
// `TripCost` re-exported from `factory_spatial::*` now (the modules
// moved there). Scheduler timing policy (demand-expiry horizon, the
// pending-request deadline + slack, the `drone_apply_delay` clamp,
// flight-leg bounds) lives in `factory_spatial::policy` — consumer
// vocabulary with no core reader (GH #150 review).
