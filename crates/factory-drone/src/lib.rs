//! `factory-drone` — the external spatial/drone subsystem driver for
//! factory-lib.
//!
//! `factory-core` is a **closed deterministic sim**; the drone/spatial
//! subsystem layers **on top** of it via [`SpatialSim`], observing core
//! outputs through `factory-core`'s public API, running its own
//! deterministic sim, and pushing effects back through the public
//! mutation/ingest API. There is **no** `factory-core → factory-drone`
//! Cargo edge (the compile-time proof of the closed core; the only
//! NORMAL edge is `factory-drone → factory-core`).
//!
//! The generic two-lane effect seam (`factory_core::port::effect::*`)
//! and the core port endpoint (`SegmentPortState`,
//! `SlotBankArrays`, `SlotBankConfig`, …) live in `factory-core`;
//! `SpatialSim` names them via `factory_core::port::*` (spatial→core,
//! allowed). The crate-cut rationale and ownership diagram live in
//! `docs/claude/spatial-boundary.md`.

#![forbid(unsafe_code)]

pub mod cache;
/// Construction-request (ghost) subsystem types + storage. A
/// server-authoritative layer on top of the closed core owning ghost
/// entities (`Intent | Construction`), the per-world build queue, and the
/// construction-drone pool. Kept a self-contained module with a narrow
/// `SpatialSim` seam (promote-to-`Addon`-later).
pub mod construction;
pub mod drone_coord;
pub mod flight;
/// The drone/spatial IPC wire enums (`FlightInfo`, `CancelOp`,
/// `DemandExpired`, `CapacityUpdate`, …). Consumer-domain wire types —
/// the closed core never names them; they live here on the driver side
/// and ride the `factory-drone-protocol` carriers (which re-export
/// them from this crate). Split out of the spatial substrate leaf (now
/// `factory-spatial`).
pub mod messages;
pub mod mutation;
pub mod network;
pub mod policy;
pub mod queues;
pub mod segment_spatial_state;
pub mod segment_station_spatial_index;
pub mod sim;
pub mod spatial_snapshot;
pub mod transport;
pub mod transport_cost;

/// Re-export of the [`factory_composition`] orchestrator crate:
/// `factory_drone::composition::{Addon, CompositionDriver}` works
/// without a direct dep on the orchestrator crate. The
/// orchestrator is addon-agnostic and lives in its own crate
/// (`crates/factory-composition`) so a future non-drone addon author
/// doesn't have to depend on the drone crate to obtain the trait.
pub mod composition {
    pub use factory_composition::*;
}

pub use cache::{SlotCapacity, StationMeta, SupplierCache, SupplierCandidate};
pub use composition::{Addon, CompositionDriver};
pub use construction::{
    ConstructionArrival, ConstructionCommitRequest, ConstructionDepot, ConstructionDronePool,
    ConstructionEvent, ConstructionFlightArrays, ConstructionFlightState, ConstructionOutputs,
    ConstructionPowerDrain, ConstructionSubsystem, DispatchMaterialOutcome, GhostArrays,
    GhostBuildFailureReason, GhostId, GhostSpec, GhostState, MAX_GHOST_MATERIAL_LINES,
    MIN_CONSTRUCTION_TRAVEL_TICKS, MaterialDepositBack, MaterialLine, OrphanTurnAround,
    OrphanedConstructionFlight, PendingGhostPlacement,
};
pub use drone_coord::{CollectedPending, NetworkOutputs};
pub use flight::{
    DroneFlightState, FlightArrays, FlightCleanupDisposition, FlightCleanupEntry, FlightRequest,
};
pub use messages::{
    BouncedRedeposit, CancelFlightRef, CancelOp, CapacityUpdate, CargoDropped, DemandExpired,
    DemandRequest, DispatchFailure, DispatchFailureReason, FlightDirection, FlightDisposition,
    FlightInfo, WithdrawBounceSweep,
};
pub use mutation::{DroneCountChange, DroneError};
pub use network::DroneNetwork;
pub use policy::{
    DEMAND_REQUEST_SLACK, DEMAND_REQUEST_TIMEOUT, MAX_DRONE_PIPELINE_DELAY, MAX_FLIGHT_LEG_TICKS,
    NETWORK_DEMAND_EXPIRY_TICKS, SUB_THRESHOLD_DEMAND_RETRY_TICKS, clamp_drone_pipeline_delay,
};
pub use queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
pub use segment_spatial_state::SegmentSpatialState;
pub use segment_station_spatial_index::SegmentStationSpatialIndex;
pub use sim::{
    ActiveFlight, ConstructionFlightRenderEntry, ConstructionFlightRenderStatus, FlightStatus,
    SPATIAL_ADDON_TAG, SpatialSim, StationInfo,
};
pub use spatial_snapshot::{SpatialSnapshot, SpatialUniverseContext, SpatialWorldBundle};
pub use transport::TransportDistance;
pub use transport_cost::{TransportCostConfig, TransportCostConfigRegistry, TripCost};
