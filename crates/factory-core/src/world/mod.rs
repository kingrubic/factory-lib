//! World and Segment simulation types for factory-core.
//!
//! Contains the World orchestrator and Segment struct, which both
//! client and server execute identically for deterministic simulation.

pub mod compiled_state;
mod cross_segment;
mod drone_coord;
pub mod graph;

pub use cross_segment::CrossSegmentError;
pub mod mutation;
mod orchestrator;
pub mod segment;
pub mod validation;

pub use compiled_state::{
    CompiledSegmentState, DecompileReason, ExternalInput, ExternalOutput, RouterStateSnapshot,
};
pub use graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode};
pub use mutation::{
    BeltEnd, BeltEndpointRef, BufferedNodeRef, CommitResult, CompactionResult, ConnectionTarget,
    DanglingBeltSpec, EndpointChange, FactorySpec, ItemLossReport, MutationError, PendingBeltId,
    PendingEdgeSpec, PendingFactoryId, PendingRouterId, PendingStorageId, RecipeChangeInfo,
    RouterRef, RouterSpec, SegmentMutation, StorageSpec,
};
pub use orchestrator::{AddSegmentError, World};
pub use segment::{EntitiesToSync, Segment};
pub use validation::{
    CompilationEligibility, FlowGraph, ValidationError, ValidationResult, ValidationWarning,
    snapshot_factory_phases, snapshot_router_state, validate_compilation_eligibility,
};
