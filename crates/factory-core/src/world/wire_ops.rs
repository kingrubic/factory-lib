//! Wire format for segment-scoped mutation ops, and the shared executor
//! that server and client both use to replay them against `SegmentMutation`.
//!
//! This module owns [`MutationOp`] (the canonical IR), the
//! [`apply_ops_to_mutation`] executor, and [`validate_wire_ops`] — the
//! pre-apply pass that checks each `*IdRef::Existing` generation claim
//! against the server's per-array sidecars via `Universe::validate_*_ref`.
//!
//! `factory-protocol` re-exports these so existing wire-layer callers keep
//! working without a crate-boundary hop; the executor lives here so it can
//! reach `validate_*_ref` (whose wrappers stay `pub(super)` — see
//! `ref_validation.rs`).

use crate::logistics::RouterPortSlot;
use crate::production::Recipe;
use crate::world::mutation::{
    BeltEnd, BeltEndpointRef, BeltIdRef, BufferedNodeRef, ConnectionTarget, FactoryIdRef,
    FactorySpec, FluidNodeIdRef, FluidTankIdRef, PassiveFluidSourceIdRef, PendingEdgeSpec,
    RouterIdRef, RouterSpec, SegmentMutation, StationIdRef, StationSpec, StorageIdRef, StorageSpec,
};
use crate::world::orchestrator::Universe;
use crate::world::ref_validation::StaleRefError;
use factory_types::{
    BeltRef, CompactFluidVolume, FactoryRef, FluidRate, FluidTankRef, FluidVolume,
    PassiveFluidSourceRef, RouterRef, SegmentId, StationRef, StorageRef,
};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// Wire IR
// =============================================================================

/// A single mutation operation mirroring the `SegmentMutation` API.
///
/// Each variant maps to a method on `SegmentMutation`. The server validates
/// and replays these operations to apply the mutation.
///
/// Entity references on wire ops are carried as `*IdRef` enums
/// ([`FactoryIdRef`], [`StorageIdRef`], [`BeltIdRef`], [`StationIdRef`],
/// [`RouterIdRef`]) so a single request can both add an entity and reference
/// it in a later op (recipe set, connect, etc.) without waiting for the
/// server to reply with a real id. Pending ids name the 0-based index into
/// the `Add*` ops of that kind within the same request's `operations` vec.
///
/// Note: not every `SegmentMutation` method is exposed on the wire yet —
/// `ExtendBelt`, `ShrinkBelt`, `ReconnectEdge`, `ReassignRouterPortKind`,
/// and `ResizeFluidBuffers` exist on the runtime builder but have no
/// corresponding `MutationOp` variant. Add variants here as features need
/// to cross the network boundary.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum MutationOp {
    /// Add a new factory. Maps to `SegmentMutation::add_factory`.
    AddFactory { spec: FactorySpec },
    /// Add a new storage container. Maps to `SegmentMutation::add_storage`.
    AddStorage { spec: StorageSpec },
    /// Add a new router. Maps to `SegmentMutation::add_router`.
    AddRouter { spec: RouterSpec },
    /// Add a new belt edge. Maps to `SegmentMutation::add_edge`.
    AddEdge { spec: PendingEdgeSpec },
    /// Add a new station. Maps to `SegmentMutation::add_station`.
    AddStation { spec: StationSpec },
    /// Remove a factory (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_factory` / `remove_factory_only`.
    RemoveFactory {
        factory: FactoryIdRef,
        cascade: bool,
    },
    /// Remove a storage container (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_storage` / `remove_storage_only`.
    RemoveStorage {
        storage: StorageIdRef,
        cascade: bool,
    },
    /// Remove a router (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_router` / `remove_router_only`.
    RemoveRouter { router: RouterIdRef, cascade: bool },
    /// Remove a station (and optionally cascade-remove connected belts across
    /// every slot). Maps to `SegmentMutation::remove_station` /
    /// `remove_station_only`.
    RemoveStation {
        station: StationIdRef,
        cascade: bool,
    },
    /// Remove a belt. Maps to `SegmentMutation::remove_belt`.
    RemoveBelt { belt: BeltIdRef },
    /// Set a factory's recipe. Maps to `SegmentMutation::set_factory_recipe`.
    SetFactoryRecipe {
        factory: FactoryIdRef,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Clear a factory's recipe. Maps to `SegmentMutation::clear_factory_recipe`.
    ClearFactoryRecipe { factory: FactoryIdRef },
    /// Resize factory buffers. Maps to `SegmentMutation::resize_factory_buffers`.
    ResizeFactoryBuffers {
        factory: FactoryIdRef,
        target_inputs: usize,
        target_outputs: usize,
    },
    /// Set recipe with buffer resize. Maps to `SegmentMutation::set_factory_recipe_with_buffers`.
    /// Buffer counts are derived from the recipe. Fluid buffer capacities use defaults.
    SetFactoryRecipeWithBuffers {
        factory: FactoryIdRef,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Connect a belt end to a router. Maps to `SegmentMutation::connect_belt_to_router`.
    ConnectBeltToRouter {
        belt: BeltIdRef,
        belt_end: BeltEnd,
        router: RouterIdRef,
        port_slot: RouterPortSlot,
    },
    /// Disconnect a belt end. Maps to `SegmentMutation::disconnect_belt_end`.
    DisconnectBeltEnd { belt: BeltIdRef, belt_end: BeltEnd },
    /// Add a fluid node (pipe junction) in its own singleton network.
    /// Maps to `SegmentMutation::add_fluid_node`.
    AddFluidNode,
    /// Remove a fluid node. Maps to `SegmentMutation::remove_fluid_node`.
    /// Fails if the node still has attached entities; if it was a bridge the
    /// enclosing network splits and factory buffer network-ids are
    /// transferred during apply.
    RemoveFluidNode { node: FluidNodeIdRef },
    /// Connect two fluid nodes. Maps to
    /// `SegmentMutation::connect_fluid_nodes`. If the nodes were in different
    /// networks the networks merge at apply time; fails if their fluid types
    /// are incompatible.
    ConnectFluidNodes {
        a: FluidNodeIdRef,
        b: FluidNodeIdRef,
    },
    /// Disconnect two fluid nodes. Maps to
    /// `SegmentMutation::disconnect_fluid_nodes`. If the disconnection
    /// splits the network, pool level and capacity are distributed
    /// proportionally at apply time.
    DisconnectFluidNodes {
        a: FluidNodeIdRef,
        b: FluidNodeIdRef,
    },
    /// Add a fluid tank to a node. Maps to `SegmentMutation::add_tank`.
    /// The tank's `capacity` contributes to the enclosing network's pool.
    AddTank {
        node: FluidNodeIdRef,
        capacity: FluidVolume,
    },
    /// Remove a fluid tank. Maps to `SegmentMutation::remove_tank`. The
    /// tank's capacity is subtracted from the enclosing network's pool.
    /// First fluid-kind op with a real per-slot sidecar on the wire:
    /// `validate_wire_ops` checks the generation claim against
    /// `FluidTankArrays.generations` via `Universe::validate_fluid_tank_ref`.
    RemoveTank { tank: FluidTankIdRef },
    /// Add a passive fluid source with the given production `rate`. Maps to
    /// `SegmentMutation::add_passive_fluid_source`. Sources start unattached;
    /// a later `AttachPassiveFluidSource` binds them to a node.
    AddPassiveFluidSource { rate: FluidRate },
    /// Remove a passive fluid source. Maps to
    /// `SegmentMutation::remove_passive_fluid_source`. If attached, detaches
    /// first. `validate_wire_ops` checks the generation claim via
    /// `Universe::validate_passive_fluid_source_ref` — second fluid-kind
    /// sidecar consumer on the wire.
    RemovePassiveFluidSource { source: PassiveFluidSourceIdRef },
    /// Attach an existing passive fluid source to a node. Maps to
    /// `SegmentMutation::attach_passive_fluid_source`. `validate_wire_ops`
    /// validates the source generation; the node ref passes unchecked
    /// (fluid-node sidecar still deferred).
    AttachPassiveFluidSource {
        source: PassiveFluidSourceIdRef,
        node: FluidNodeIdRef,
    },
    /// Detach a passive fluid source from its current node. Maps to
    /// `SegmentMutation::detach_passive_fluid_source`. `validate_wire_ops`
    /// validates the source generation.
    DetachPassiveFluidSource { source: PassiveFluidSourceIdRef },
    /// Connect a factory's fluid input port to a fluid node. Maps to
    /// `SegmentMutation::connect_fluid_input`. `validate_wire_ops`
    /// validates the factory generation; the node ref passes unchecked
    /// (fluid-node sidecar still deferred).
    ConnectFluidInput {
        factory: FactoryIdRef,
        port: u8,
        node: FluidNodeIdRef,
    },
    /// Disconnect a factory's fluid input port. Maps to
    /// `SegmentMutation::disconnect_fluid_input`. `validate_wire_ops`
    /// validates the factory generation.
    DisconnectFluidInput { factory: FactoryIdRef, port: u8 },
    /// Connect a factory's fluid output port to a fluid node. Mirror of
    /// `ConnectFluidInput` for producer buffers.
    ConnectFluidOutput {
        factory: FactoryIdRef,
        port: u8,
        node: FluidNodeIdRef,
    },
    /// Disconnect a factory's fluid output port. Mirror of
    /// `DisconnectFluidInput` for producer buffers.
    DisconnectFluidOutput { factory: FactoryIdRef, port: u8 },
}

// =============================================================================
// Wire → runtime executor
// =============================================================================

/// Default fluid consumer capacity applied by `SetFactoryRecipeWithBuffers`
/// when the wire variant carries no fluid capacity fields. The game layer is
/// expected to configure non-zero capacities separately via fluid network
/// APIs if the recipe has fluid inputs.
const WIRE_DEFAULT_FLUID_CONSUMER_CAPACITY: CompactFluidVolume = 0;

/// Default fluid producer capacity. See [`WIRE_DEFAULT_FLUID_CONSUMER_CAPACITY`].
const WIRE_DEFAULT_FLUID_PRODUCER_CAPACITY: CompactFluidVolume = 0;

/// Replays a list of wire [`MutationOp`]s against a [`SegmentMutation`] by
/// forwarding each variant to its corresponding builder method. Pending refs
/// are threaded through unchanged; the builder's `commit()` resolves them
/// against the per-kind pending→real map it populates as `Add*` ops apply.
///
/// This is the single source of truth for wire-to-runtime translation —
/// server and client both call it when applying a broadcast or locally
/// replayed mutation, so the two never drift. Wire-level validation of
/// `*IdRef::Existing` generation claims is a separate pre-pass; see
/// [`validate_wire_ops`].
pub fn apply_ops_to_mutation(m: &mut SegmentMutation<'_>, ops: &[MutationOp]) {
    for op in ops {
        match op {
            MutationOp::AddFactory { spec } => {
                m.add_factory(spec.clone());
            }
            MutationOp::AddStorage { spec } => {
                m.add_storage(spec.clone());
            }
            MutationOp::AddRouter { spec } => {
                m.add_router(spec.clone());
            }
            MutationOp::AddEdge { spec } => {
                m.add_edge(spec.clone());
            }
            MutationOp::AddStation { spec } => {
                m.add_station(spec.clone());
            }
            MutationOp::RemoveFactory { factory, cascade } => {
                if *cascade {
                    m.remove_factory(*factory);
                } else {
                    m.remove_factory_only(*factory);
                }
            }
            MutationOp::RemoveStorage { storage, cascade } => {
                if *cascade {
                    m.remove_storage(*storage);
                } else {
                    m.remove_storage_only(*storage);
                }
            }
            MutationOp::RemoveRouter { router, cascade } => {
                if *cascade {
                    m.remove_router(*router);
                } else {
                    m.remove_router_only(*router);
                }
            }
            MutationOp::RemoveStation { station, cascade } => {
                if *cascade {
                    m.remove_station(*station);
                } else {
                    m.remove_station_only(*station);
                }
            }
            MutationOp::RemoveBelt { belt } => {
                m.remove_belt(*belt);
            }
            MutationOp::SetFactoryRecipe {
                factory,
                recipe,
                ticks_per_cycle,
            } => {
                m.set_factory_recipe(*factory, recipe.clone(), *ticks_per_cycle);
            }
            MutationOp::ClearFactoryRecipe { factory } => {
                m.clear_factory_recipe(*factory);
            }
            MutationOp::ResizeFactoryBuffers {
                factory,
                target_inputs,
                target_outputs,
            } => {
                m.resize_factory_buffers(*factory, *target_inputs, *target_outputs);
            }
            MutationOp::SetFactoryRecipeWithBuffers {
                factory,
                recipe,
                ticks_per_cycle,
            } => {
                m.set_factory_recipe_with_buffers(
                    *factory,
                    recipe.clone(),
                    *ticks_per_cycle,
                    WIRE_DEFAULT_FLUID_CONSUMER_CAPACITY,
                    WIRE_DEFAULT_FLUID_PRODUCER_CAPACITY,
                );
            }
            MutationOp::ConnectBeltToRouter {
                belt,
                belt_end,
                router,
                port_slot,
            } => {
                m.connect_belt_to_router(*belt, *belt_end, *router, *port_slot);
            }
            MutationOp::DisconnectBeltEnd { belt, belt_end } => {
                m.disconnect_belt_end(*belt, *belt_end);
            }
            MutationOp::AddFluidNode => {
                // Builder allocates the `PendingFluidNodeId`; downstream ops
                // address it by its ordinal inside the batch.
                let _ = m.add_fluid_node();
            }
            MutationOp::RemoveFluidNode { node } => {
                m.remove_fluid_node(*node);
            }
            MutationOp::ConnectFluidNodes { a, b } => {
                m.connect_fluid_nodes(*a, *b);
            }
            MutationOp::DisconnectFluidNodes { a, b } => {
                m.disconnect_fluid_nodes(*a, *b);
            }
            MutationOp::AddTank { node, capacity } => {
                let _ = m.add_tank(*node, *capacity);
            }
            MutationOp::RemoveTank { tank } => {
                m.remove_tank(*tank);
            }
            MutationOp::AddPassiveFluidSource { rate } => {
                let _ = m.add_passive_fluid_source(*rate);
            }
            MutationOp::RemovePassiveFluidSource { source } => {
                m.remove_passive_fluid_source(*source);
            }
            MutationOp::AttachPassiveFluidSource { source, node } => {
                m.attach_passive_fluid_source(*source, *node);
            }
            MutationOp::DetachPassiveFluidSource { source } => {
                m.detach_passive_fluid_source(*source);
            }
            MutationOp::ConnectFluidInput {
                factory,
                port,
                node,
            } => {
                m.connect_fluid_input(*factory, *port, *node);
            }
            MutationOp::DisconnectFluidInput { factory, port } => {
                m.disconnect_fluid_input(*factory, *port);
            }
            MutationOp::ConnectFluidOutput {
                factory,
                port,
                node,
            } => {
                m.connect_fluid_output(*factory, *port, *node);
            }
            MutationOp::DisconnectFluidOutput { factory, port } => {
                m.disconnect_fluid_output(*factory, *port);
            }
        }
    }
}

// =============================================================================
// Wire ingress validation
// =============================================================================

/// What went wrong during [`validate_wire_ops`]: which op, which ref kind,
/// and the underlying stale-ref classification.
///
/// Wire handlers surface this as [`MutationErrorKind::StaleReference`] (or
/// `NodeNotFound` for `StaleRefError::NotFound`) after attaching request
/// context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireValidationError {
    /// The op's target segment isn't in the universe. Caller context
    /// (segment id) is supplied by the wire handler.
    SegmentMissing,
    /// An `*IdRef::Existing` in op at `op_index` failed ABA validation.
    StaleRef {
        op_index: usize,
        kind: WireRefKind,
        /// The raw id (for caller diagnostics) and generations. `NotFound`
        /// reports only the claimed generation.
        error: WireStaleRefDetail,
    },
}

impl std::fmt::Display for WireValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SegmentMissing => write!(f, "wire op's target segment is missing"),
            Self::StaleRef {
                op_index,
                kind,
                error,
            } => write!(f, "op {op_index}: stale {kind:?} ref ({error:?})"),
        }
    }
}

impl std::error::Error for WireValidationError {}

// Method wrappers on `Universe` for ergonomic parity with the existing
// `validate_*_ref` family. The free functions remain for callers that
// don't have an `impl` block handy (`apply_single_mutation_best_effort`
// inside factory-server uses them).
impl Universe {
    /// Shorthand for [`validate_wire_ops`] with this universe as the
    /// target. Returns on the first stale ref.
    pub fn validate_wire_ops(
        &self,
        segment_id: SegmentId,
        ops: &[MutationOp],
    ) -> Result<(), WireValidationError> {
        validate_wire_ops(self, segment_id, ops)
    }

    /// Shorthand for [`collect_wire_validation_failures`] with this
    /// universe as the target. Collects every stale ref in one pass.
    pub fn collect_wire_validation_failures(
        &self,
        segment_id: SegmentId,
        ops: &[MutationOp],
    ) -> Vec<WireValidationError> {
        collect_wire_validation_failures(self, segment_id, ops)
    }
}

/// Which `*IdRef` kind the failing ref referred to. Kept narrow so error
/// consumers can route by entity kind without pattern-matching on the full
/// `StaleRefError<R>` payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Deserialize, Serialize)]
pub enum WireRefKind {
    Factory,
    Storage,
    Router,
    Belt,
    Station,
    FluidTank,
    PassiveFluidSource,
}

/// Stale-ref detail for a single failing ref, without the specific ref type
/// wrapping (so `WireValidationError` is a flat, public enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireStaleRefDetail {
    /// Slot was occupied but the generation claim didn't match.
    Mismatch {
        claimed_generation: u16,
        current_generation: u16,
    },
    /// Slot is empty, freed, or the enclosing segment is missing.
    NotFound { claimed_generation: u16 },
}

impl<R> From<StaleRefError<R>> for WireStaleRefDetail {
    fn from(e: StaleRefError<R>) -> Self {
        match e {
            StaleRefError::Mismatch {
                claimed_generation,
                current_generation,
                ..
            } => WireStaleRefDetail::Mismatch {
                claimed_generation,
                current_generation,
            },
            StaleRefError::NotFound {
                claimed_generation, ..
            } => WireStaleRefDetail::NotFound { claimed_generation },
        }
    }
}

/// Validates all `*IdRef::Existing` refs in `ops` against the server's
/// current per-array sidecars. Pending refs are skipped (their entity is
/// being created right now; no generation is meaningful yet).
///
/// Runs in one pass without allocating, returning on the first failure —
/// the server then converts the failure into a wire-level rejection. Best
/// effort commits still get a full apply; this pre-pass is purely for
/// atomic / fail-fast validation.
pub fn validate_wire_ops(
    universe: &Universe,
    segment_id: SegmentId,
    ops: &[MutationOp],
) -> Result<(), WireValidationError> {
    if universe.segment(segment_id).is_none() {
        return Err(WireValidationError::SegmentMissing);
    }
    for (op_index, op) in ops.iter().enumerate() {
        validate_op_at_index(universe, segment_id, op_index, op)?;
    }
    Ok(())
}

/// Per-op variant of [`validate_wire_ops`] — walks every op and collects
/// every stale-ref failure instead of short-circuiting on the first.
///
/// Used by `BestEffort` apply to surface per-op `StaleReference` failures
/// without aborting the whole batch. Atomic apply uses the short-circuiting
/// [`validate_wire_ops`] because a single stale ref must abort everything
/// in that mode.
///
/// Returns an empty vec if every ref validates cleanly. If the segment is
/// missing, returns a single `SegmentMissing` entry (the batch can't
/// proceed regardless of per-op mode).
pub fn collect_wire_validation_failures(
    universe: &Universe,
    segment_id: SegmentId,
    ops: &[MutationOp],
) -> Vec<WireValidationError> {
    if universe.segment(segment_id).is_none() {
        return vec![WireValidationError::SegmentMissing];
    }
    let mut failures = Vec::new();
    for (op_index, op) in ops.iter().enumerate() {
        if let Err(e) = validate_op_at_index(universe, segment_id, op_index, op) {
            failures.push(e);
        }
    }
    failures
}

/// Validates the `Existing*` refs inside a single op. Returns `Err` on the
/// first stale ref in the op (ops with multiple refs — `AddEdge`,
/// `ConnectBeltToRouter` — report whichever fails first). Returns `Ok(())`
/// for ops whose refs all validate or that don't reference existing
/// entities.
fn validate_op_at_index(
    universe: &Universe,
    segment_id: SegmentId,
    op_index: usize,
    op: &MutationOp,
) -> Result<(), WireValidationError> {
    match op {
        MutationOp::AddFactory { .. }
        | MutationOp::AddStorage { .. }
        | MutationOp::AddRouter { .. }
        | MutationOp::AddStation { .. } => {
            // These adds don't reference existing entities.
        }
        MutationOp::AddEdge { spec } => {
            // `AddEdge` endpoints can reference existing factories,
            // storages, station slots, or routers; any `Existing*`
            // variant carries a generation claim that must be
            // validated against the segment's per-array sidecars.
            validate_endpoint(universe, segment_id, op_index, &spec.from)?;
            validate_endpoint(universe, segment_id, op_index, &spec.to)?;
        }
        MutationOp::RemoveFactory { factory, .. }
        | MutationOp::SetFactoryRecipe { factory, .. }
        | MutationOp::ClearFactoryRecipe { factory }
        | MutationOp::ResizeFactoryBuffers { factory, .. }
        | MutationOp::SetFactoryRecipeWithBuffers { factory, .. }
        | MutationOp::ConnectFluidInput { factory, .. }
        | MutationOp::DisconnectFluidInput { factory, .. }
        | MutationOp::ConnectFluidOutput { factory, .. }
        | MutationOp::DisconnectFluidOutput { factory, .. } => {
            if let FactoryIdRef::Existing { id, generation } = factory {
                let r = FactoryRef::new(segment_id, *id);
                universe.validate_factory_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Factory,
                        error: e.into(),
                    }
                })?;
            }
            // The `node` arg on `ConnectFluidInput` / `ConnectFluidOutput`
            // is a `FluidNodeIdRef`; fluid-node sidecar validation is
            // deferred (same as `AddTank` / `AttachPassiveFluidSource`'s
            // node arg). Apply-time `connect_fluid_input_to_segment` /
            // `connect_fluid_output_to_segment` still reject nonexistent
            // node ids with `FluidNodeError::NodeNotFound`.
        }
        MutationOp::RemoveStorage { storage, .. } => {
            if let StorageIdRef::Existing { id, generation } = storage {
                let r = StorageRef::new(segment_id, *id);
                universe.validate_storage_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Storage,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::RemoveRouter { router, .. } => {
            if let RouterIdRef::Existing { id, generation } = router {
                let r = RouterRef::new(segment_id, *id);
                universe.validate_router_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Router,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::RemoveStation { station, .. } => {
            if let StationIdRef::Existing { id, generation } = station {
                let r = StationRef::new(segment_id, *id);
                universe.validate_station_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Station,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::RemoveBelt { belt } | MutationOp::DisconnectBeltEnd { belt, .. } => {
            if let BeltIdRef::Existing { id, generation } = belt {
                let r = BeltRef::new(segment_id, *id);
                universe.validate_belt_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Belt,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::ConnectBeltToRouter { belt, router, .. } => {
            if let BeltIdRef::Existing { id, generation } = belt {
                let r = BeltRef::new(segment_id, *id);
                universe.validate_belt_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Belt,
                        error: e.into(),
                    }
                })?;
            }
            if let RouterIdRef::Existing { id, generation } = router {
                let r = RouterRef::new(segment_id, *id);
                universe.validate_router_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Router,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::AddFluidNode => {
            // `AddFluidNode` creates a new entity — no existing ref to
            // validate.
        }
        MutationOp::RemoveFluidNode { node: _ } => {
            // FluidNode has no per-slot generation sidecar today, so the
            // `Existing { id, generation }` arm carries a placeholder
            // generation that no validator can check. Accept any claim
            // until a per-node sidecar lands and a corresponding
            // `Universe::validate_fluid_node_ref` exists. Apply-time
            // `remove_fluid_node_from_segment` still rejects nonexistent
            // node ids with `FluidNodeError::NodeNotFound`, which is
            // surfaced as `MutationError::FluidNodeOperationFailed`.
        }
        MutationOp::ConnectFluidNodes { a: _, b: _ }
        | MutationOp::DisconnectFluidNodes { a: _, b: _ } => {
            // Same deferral as `RemoveFluidNode`: fluid nodes have no
            // per-slot generation sidecar, so the `Existing { id, generation
            // }` arms carry a placeholder generation that no validator can
            // check. Apply-time `connect_fluid_nodes_in_segment` /
            // `disconnect_fluid_nodes_in_segment` still reject nonexistent
            // node ids with `FluidNodeError::NodeNotFound`, surfaced as
            // `MutationError::FluidNodeOperationFailed`.
        }
        MutationOp::AddTank { node: _, .. } => {
            // `AddTank` creates a new tank entity — no existing tank ref to
            // validate. Its `node` arg is a `FluidNodeIdRef`; fluid-node
            // sidecar validation is deferred (see `RemoveFluidNode` arm),
            // so the node claim passes through unchecked until a per-node
            // sidecar lands. Apply-time `add_tank_to_segment` still rejects
            // nonexistent node ids with `FluidNodeError::NodeNotFound`.
        }
        MutationOp::RemoveTank { tank } => {
            // First fluid-kind op with real ABA validation on ingress.
            // `FluidTankArrays.generations` is the sidecar;
            // `Universe::validate_fluid_tank_ref` checks the claim.
            if let FluidTankIdRef::Existing { id, generation } = tank {
                let r = FluidTankRef::new(segment_id, *id);
                universe
                    .validate_fluid_tank_ref(r, *generation)
                    .map_err(|e| WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::FluidTank,
                        error: e.into(),
                    })?;
            }
        }
        MutationOp::AddPassiveFluidSource { .. } => {
            // `AddPassiveFluidSource` creates a new entity — no existing ref
            // to validate.
        }
        MutationOp::RemovePassiveFluidSource { source }
        | MutationOp::DetachPassiveFluidSource { source } => {
            // Second fluid-kind op family with real ABA validation (after
            // `RemoveTank`). `PassiveFluidSourceArrays.generations` is the
            // sidecar; `Universe::validate_passive_fluid_source_ref` checks
            // the claim.
            if let PassiveFluidSourceIdRef::Existing { id, generation } = source {
                let r = PassiveFluidSourceRef::new(segment_id, *id);
                universe
                    .validate_passive_fluid_source_ref(r, *generation)
                    .map_err(|e| WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::PassiveFluidSource,
                        error: e.into(),
                    })?;
            }
        }
        MutationOp::AttachPassiveFluidSource { source, node: _ } => {
            // Validate the source ref; the node ref is a `FluidNodeIdRef`,
            // which still passes unchecked (fluid-node sidecar deferred —
            // same deferral as `AddTank`'s node arg).
            if let PassiveFluidSourceIdRef::Existing { id, generation } = source {
                let r = PassiveFluidSourceRef::new(segment_id, *id);
                universe
                    .validate_passive_fluid_source_ref(r, *generation)
                    .map_err(|e| WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::PassiveFluidSource,
                        error: e.into(),
                    })?;
            }
        }
    }
    Ok(())
}

/// Validates every `Existing*` ref inside a wire `BeltEndpointRef` (used by
/// `AddEdge`). Pending refs are skipped — their target entities are being
/// created by this same batch and have no generation yet.
fn validate_endpoint(
    universe: &Universe,
    segment_id: SegmentId,
    op_index: usize,
    endpoint: &BeltEndpointRef,
) -> Result<(), WireValidationError> {
    let target = match endpoint {
        BeltEndpointRef::Dangling => return Ok(()),
        BeltEndpointRef::Connected(t) => t,
    };
    match target {
        ConnectionTarget::Buffered { node, .. } => match *node {
            BufferedNodeRef::ExistingFactory { id, generation } => {
                let r = FactoryRef::new(segment_id, id);
                universe.validate_factory_ref(r, generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Factory,
                        error: e.into(),
                    }
                })?;
            }
            BufferedNodeRef::ExistingStorage { id, generation } => {
                let r = StorageRef::new(segment_id, id);
                universe.validate_storage_ref(r, generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Storage,
                        error: e.into(),
                    }
                })?;
            }
            BufferedNodeRef::ExistingStationSlot { id, generation, .. } => {
                let r = StationRef::new(segment_id, id);
                universe.validate_station_ref(r, generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Station,
                        error: e.into(),
                    }
                })?;
            }
            // Pending* variants reference entities created by this same
            // batch — the builder's pending→real map resolves them at
            // apply time, no ingress check needed.
            BufferedNodeRef::PendingFactory(_)
            | BufferedNodeRef::PendingStorage(_)
            | BufferedNodeRef::PendingStationSlot(_, _) => {}
        },
        ConnectionTarget::Router { router, .. } => match *router {
            RouterIdRef::Existing { id, generation } => {
                let r = RouterRef::new(segment_id, id);
                universe.validate_router_ref(r, generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Router,
                        error: e.into(),
                    }
                })?;
            }
            RouterIdRef::Pending(_) => {}
        },
    }
    Ok(())
}
