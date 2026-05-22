//! Universe and Segment simulation types for factory-core.
//!
//! Contains the Universe orchestrator and Segment struct, which both
//! client and server execute identically for deterministic simulation.

pub mod compiled_state;
mod fluid_api;
pub mod graph;

pub mod mutation;
mod orchestrator;
mod power_api;
pub mod power_wire_apply;
pub mod power_wire_ops;
pub mod power_wire_validate;
mod ref_validation;
pub mod segment;
pub mod snapshot;
pub mod validation;
mod view;
pub mod wire_ops;

// factory-spatial Step 5c-ii (P-CRATE): `drone_coord` (the scheduler
// IPC + `NetworkOutputs`/`CollectedPending`) and `spatial_snapshot`
// (`SpatialSnapshot`/`SpatialUniverseContext`/`SpatialWorldBundle`/
// `SaveBlob`) moved to the `factory-spatial` crate. Downstream names
// them via `factory_spatial::*` (and `factory-spatial-protocol`
// re-exports the `Spatial*` carriers from there). No `core → spatial`
// Cargo edge.
pub use compiled_state::{CompiledSegmentState, DecompileReason, ExternalInput, ExternalOutput};
pub use graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode};
pub use mutation::{
    BeltEnd, BeltEndpointRef, BeltIdRef, BufferedNodeRef, BuilderStationRef, CommitFailures,
    CommitResult, CompactionResult, ConnectionTarget, DroneCountChange, EndpointChange,
    FactoryIdRef, FactorySpec, FailureKind, FluidNodeIdRef, FluidTankIdRef, ItemLossReport,
    MutationError, NetworkIdResolver, OpResult, OperationFailure, PassiveFluidSourceIdRef,
    PendingBeltId, PendingEdgeSpec, PendingFactoryId, PendingFluidNodeId, PendingFluidTankId,
    PendingPassiveFluidSourceId, PendingRouterId, PendingStationId, PendingStorageId,
    RecipeChangeInfo, RouterIdRef, RouterSpec, SegmentMutation, SegmentMutationBatch, StationIdRef,
    StationSpec, StorageIdRef, StorageSpec,
};
// factory-spatial Step 5c-ii: `ActiveFlight`/`FlightStatus` (the
// render-only flight registry, tied to the moved cancel-lane) moved to
// `factory_spatial::{ActiveFlight, FlightStatus}` with the `SpatialSim`
// driver.
pub use orchestrator::{
    AddSegmentError, InsertError, RemovedWorldCache, SegmentEntityError, Universe, World,
};
pub use power_wire_apply::{PowerTopologyApplyResult, apply_power_topology_ops, apply_world_ops};
pub use power_wire_ops::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerNodeIdRef, PowerTopologyOp, WorldIdMappings, WorldMutationErrorKind, WorldOp,
};
pub use power_wire_validate::{validate_power_topology_ops, validate_world_ops};
// `check_dense_map_generation` re-exported as a `pub` STAY-core seam
// (factory-spatial Step 5c-ii) so the relocated
// `factory_spatial::SpatialSim::validate_drone_network_ref` can call
// it cross-crate.
pub use ref_validation::{StaleRefError, check_dense_map_generation};
pub use segment::Segment;
pub use snapshot::{
    SAVE_MAGIC, SAVE_VERSION, SaveError, UniverseContext, UniverseSnapshot, WorldSnapshot,
};
pub use validation::{
    CompilationEligibility, FlowGraph, ValidationError, ValidationResult, ValidationWarning,
    validate_compilation_eligibility,
};
pub use view::{WorldMut, WorldRef};
pub use wire_ops::{
    SegmentOp, WireCascadeReason, WireRefKind, WireStaleRefDetail, WireValidationError,
    apply_ops_to_batch, apply_ops_to_mutation, build_pending_remap_tables,
    collect_wire_validation_failures, invert_pending_remap, remap_pending_refs_in_op,
    validate_wire_ops,
};
