//! Universe and Segment simulation types for factory-core.
//!
//! Contains the Universe orchestrator and Segment struct, which both
//! client and server execute identically for deterministic simulation.

pub mod compiled_state;
pub mod construction_spec;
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

// The spatial/consumer scheduler surface (`NetworkOutputs`/`CollectedPending`,
// `SpatialSnapshot`/`SpatialUniverseContext`/`SpatialWorldBundle`/
// `SaveBlob`) lives in the consumer (driver) crate. Downstream names
// it via `factory_drone::*` (and the consumer's protocol crate
// re-exports the `Spatial*` carriers from there). No `core → spatial`
// Cargo edge.
pub use compiled_state::{
    CompileIntent, CompileTrigger, CompiledSegmentState, DecompileReason, ExternalInput,
    ExternalOutput,
};
pub use construction_spec::ConstructionSpec;
pub use graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode};
pub use mutation::{
    BeltEnd, BeltEndpointRef, BeltIdRef, BufferedNodeRef, BuilderPowerBufferRef,
    BuilderSlotBankRef, CommitFailures, CommitResult, CompactionResult, ConnectionTarget,
    EndpointChange, FactoryIdRef, FactorySpec, FailureKind, FluidNodeIdRef, FluidTankIdRef,
    ItemLossReport, MutationError, OpResult, OperationFailure, PassiveFluidSourceIdRef,
    PendingBeltId, PendingEdgeSpec, PendingFactoryId, PendingFluidNodeId, PendingFluidTankId,
    PendingPassiveFluidSourceId, PendingPowerBufferId, PendingRouterId, PendingSlotBankId,
    PendingStorageId, PowerBufferIdRef, RecipeChangeInfo, RouterIdRef, RouterSpec, SegmentMutation,
    SegmentMutationBatch, SlotBankIdRef, SlotBankSpec, StorageIdRef, StorageSpec,
};
// The render-only flight registry lives in
// `factory_drone::{ActiveFlight, FlightStatus}` with the `SpatialSim`
// driver.
pub use orchestrator::{
    AddSegmentError, AddWorldError, InsertError, RemovedWorldCache,
    STICKY_RECOMPILE_INTERVAL_TICKS, SegmentEntityError, Universe, World,
};
pub use power_wire_apply::{PowerTopologyApplyResult, apply_power_topology_ops, apply_world_ops};
pub use power_wire_ops::{
    EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef, PowerIdKind, PowerNodeIdRef,
    PowerTopologyOp, SegmentPowerBufferWireRef, WorldIdMappings, WorldMutationErrorKind, WorldOp,
};
pub use power_wire_validate::{validate_power_topology_ops, validate_world_ops};
// `check_dense_map_generation` is re-exported `pub` so the consumer's
// network-ref validate on `factory_drone::SpatialSim` can call
// it cross-crate.
pub use ref_validation::{StaleRefError, check_dense_map_generation};
pub use segment::{Segment, SegmentEntityCounts};
pub use snapshot::{
    SAVE_MAGIC, SAVE_VERSION, SaveError, UniverseContext, UniverseSnapshot, WorldSnapshot,
};
pub use validation::{
    CompilationEligibility, CompileRejectionKind, FlowGraph, ValidationError, ValidationResult,
    ValidationWarning, validate_compilation_eligibility,
};
pub use view::{WorldMut, WorldRef};
pub use wire_ops::{
    LatencyClass, SegmentOp, WireCascadeReason, WireRefKind, WireStaleRefDetail,
    WireValidationError, apply_ops_to_batch, apply_ops_to_mutation, build_pending_remap_tables,
    collect_wire_validation_failures, invert_pending_remap, remap_pending_refs_in_op,
    validate_wire_ops,
};
