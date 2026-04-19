//! Universe and Segment simulation types for factory-core.
//!
//! Contains the Universe orchestrator and Segment struct, which both
//! client and server execute identically for deterministic simulation.

pub mod compiled_state;
mod drone_coord;
mod fluid_api;
pub mod graph;

pub mod mutation;
mod orchestrator;
mod power_api;
mod power_forwarding;
mod ref_validation;
pub mod segment;
pub mod snapshot;
pub mod validation;
mod view;
pub mod wire_ops;

pub use compiled_state::{
    CompiledSegmentState, DecompileReason, ExternalInput, ExternalOutput, RouterStateSnapshot,
};
pub use graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode};
pub use mutation::{
    BeltEnd, BeltEndpointRef, BeltIdRef, BestEffortCommitResult, BufferedNodeRef, CommitResult,
    CompactionResult, ConnectionTarget, EndpointChange, FactoryIdRef, FactorySpec, FailureKind,
    FluidNodeIdRef, FluidTankIdRef, ItemLossReport, MutationError, OperationFailure,
    PassiveFluidSourceIdRef, PendingBeltId, PendingEdgeSpec, PendingFactoryId, PendingFluidNodeId,
    PendingFluidTankId, PendingPassiveFluidSourceId, PendingRouterId, PendingStationId,
    PendingStorageId, RecipeChangeInfo, RouterIdRef, RouterSpec, SegmentMutation, StationIdRef,
    StationSpec, StorageIdRef, StorageSpec,
};
pub use orchestrator::{
    AddSegmentError, InsertError, SegmentEntityError, Universe, World, WorldCountError,
};
pub use ref_validation::StaleRefError;
pub use segment::Segment;
pub use snapshot::{SAVE_MAGIC, SAVE_VERSION, SaveError, UniverseSnapshot};
pub use validation::{
    CompilationEligibility, FlowGraph, ValidationError, ValidationResult, ValidationWarning,
    snapshot_factory_phases, snapshot_router_state, validate_compilation_eligibility,
};
pub use view::{WorldMut, WorldRef};
pub use wire_ops::{
    MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError, apply_ops_to_mutation,
    collect_wire_validation_failures, validate_wire_ops,
};
