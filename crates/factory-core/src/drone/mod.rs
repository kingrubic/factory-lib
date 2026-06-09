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

use factory_types::{SegmentId, Ticks};

// Phase 7a-iii: `DroneModeConfig` moved to `factory-spatial-types` (it
// is the conservation-invariant RHS — consumer-domain). Callers `use
// factory_spatial_types::DroneModeConfig` explicitly; the
// re-export from `factory_core::drone` was dropped to make the
// substrate↔consumer boundary explicit at the import line.
pub use config::{DisplacedItems, SlotConfiguration, SlotMode, StationConfig, StationSlotConfig};
pub use effect::{
    AppliedPortWithdraw, CancelFlightRef, CancelOp, CoreCorrelationId, CoreEffect, CorePort,
    EffectKind, EnqueuedEffect, PortObservable, StructuralEvent,
};
pub use segment_state::SegmentPortState;
pub use station::SegmentStationArrays;
// factory-spatial Step 5c-ii: `CachedCapacity`/`SupplierCache`/
// `DroneFlightState`/`FlightArrays`/`FlightCleanup*`/`FlightRequest`/
// `ObservedFlightState`/`DroneNetwork`/`CAPACITY_BROADCAST_INTERVAL`/
// `DroneQueues`/`PendingRequest`/`SegmentSpatialState`/
// `TransportDistance`/`TransportCostConfig`/`TransportCostConfigRegistry`/
// `TripCost` re-exported from `factory_spatial::*` now (the modules
// moved there). The three network/segment timing constants below STAY
// (`DEMAND_REQUEST_TIMEOUT` is referenced by STAY-core drone tests;
// `factory-spatial` `use`s all three from `factory_core::drone`).

/// Network-side expiry for un-schedulable `pending_demands`. After this many
/// ticks without being matched to a supplier, the network drops the demand
/// and emits a `DemandExpired` notification back to the originating segment.
///
/// Sized to ~10 × `factory_spatial::CAPACITY_BROADCAST_INTERVAL` (10
/// ticks), so the network sees ~10 capacity-broadcast cycles from every
/// supplier before declaring a demand un-matchable.
///
/// Strictly less than [`DEMAND_REQUEST_TIMEOUT`]: the segment-side sweep is
/// the safety net for true pipeline message loss, while this network-driven
/// path handles the common "no supplier with capacity" case.
pub const NETWORK_DEMAND_EXPIRY_TICKS: Ticks = 100;

/// Base timeout for pending demand requests with no committed flight:
/// the per-entry deadline starts at `submitted_at +
/// DEMAND_REQUEST_TIMEOUT`, and the segment-side sweep clears the
/// reservation (surfacing message loss in debug builds) once the
/// deadline passes.
///
/// Under normal operation [`NETWORK_DEMAND_EXPIRY_TICKS`] fires earlier and
/// the network → segment cancel path clears the reservation. A request
/// with a committed flight has its deadline EXTENDED at flight commit
/// to the flight's demander-delivery tick plus
/// [`DEMAND_REQUEST_SLACK`], so legitimately long flights never trip
/// the sweep — the sweep stays a pure message-loss detector (GH #156).
///
/// Invariant: `DEMAND_REQUEST_TIMEOUT > NETWORK_DEMAND_EXPIRY_TICKS +
/// MAX_DRONE_APPLY_DELAY + 2` — a cancel stamped `tick +
/// drone_apply_delay` always applies before the base deadline of the
/// request it releases (const-asserted below).
pub const DEMAND_REQUEST_TIMEOUT: Ticks = 256;

/// Upper bound for `drone_apply_delay`, tied to
/// [`NETWORK_DEMAND_EXPIRY_TICKS`] (a wire-propagation budget beyond
/// the demand-expiry horizon would let cancels outlive the requests
/// they release). Every `drone_apply_delay` ingress clamps to
/// `1..=MAX_DRONE_APPLY_DELAY`.
pub const MAX_DRONE_APPLY_DELAY: Ticks = NETWORK_DEMAND_EXPIRY_TICKS;

/// Slack added to a flight's demander-delivery tick when extending the
/// pending request's deadline at flight commit. Covers the worst-case
/// cleanup-cancel latency: a removal at any pre-delivery tick applies
/// its cancel at `removal + delay ≤ delivery + MAX_DRONE_APPLY_DELAY`,
/// strictly inside the slack.
pub const DEMAND_REQUEST_SLACK: Ticks = MAX_DRONE_APPLY_DELAY + 4;

const _: () = assert!(
    DEMAND_REQUEST_TIMEOUT > NETWORK_DEMAND_EXPIRY_TICKS + MAX_DRONE_APPLY_DELAY + 2,
    "cancels stamped tick+delay must apply before the base pending-request deadline"
);

/// Normalizes a wire/save/API-supplied `drone_apply_delay` to the
/// valid `1..=`[`MAX_DRONE_APPLY_DELAY`] range. The single shared
/// clamp for EVERY ingress (setter, snapshot restore, universe-context
/// restore) — a 0-tick budget would strand events at the tick the
/// scheduler ran; an over-max budget would let cancels outlive the
/// requests they release.
#[inline]
pub fn clamp_drone_apply_delay(ticks: Ticks) -> Ticks {
    ticks.clamp(1, MAX_DRONE_APPLY_DELAY)
}

/// Upper bound on a single flight leg's travel ticks, enforced at the
/// trip-cost computation site (`TransportCostConfig::{local,global}_cost`
/// clamp their computed `travel_ticks` to this). Keeps every
/// deadline horizon derived from flight ticks inside the `2^31`
/// half-range that [`factory_types::tick_is_after`]'s serial
/// comparison requires: worst case `delay + 2·leg + slack` stays
/// below `2^31` (const-asserted below). ~1 year of travel @ 32 TPS —
/// unreachable by any sane config; clamping at the computation site
/// (rather than mutating configs at ingress) leaves all real trips
/// byte-identical and covers save/context-restored configs
/// automatically.
pub const MAX_FLIGHT_LEG_TICKS: Ticks = (1 << 30) - 256;

const _: () = assert!(
    2 * (MAX_FLIGHT_LEG_TICKS as u64)
        + (MAX_DRONE_APPLY_DELAY as u64)
        + (DEMAND_REQUEST_SLACK as u64)
        + 2
        < (1 << 31),
    "flight-derived deadline horizons must stay inside the serial-comparison half-range"
);

/// Ticks between timed retries for sub-threshold demand (space > 0 but < min_batch).
pub const SUB_THRESHOLD_DEMAND_RETRY_TICKS: Ticks = 16;
