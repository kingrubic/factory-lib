//! Wire format for segment-scoped mutation ops, and the shared executor
//! that server and client both use to replay them against `SegmentMutation`.
//!
//! This module owns [`MutationOp`] (the canonical IR), the
//! [`apply_ops_to_mutation`] executor, and [`validate_wire_ops`] — the
//! pre-apply pass that checks each `*IdRef::External` generation claim
//! against the server's per-array sidecars via `Universe::validate_*_ref`.
//!
//! `factory-protocol` re-exports these so existing wire-layer callers keep
//! working without a crate-boundary hop; the executor lives here so it can
//! reach `validate_*_ref` (whose wrappers stay `pub(super)` — see
//! `ref_validation.rs`).

use crate::drone::SlotMode;
use crate::logistics::{RouterPortSlot, Stack, StorageMode};
use crate::production::{FactoryBufferPort, Recipe};
use crate::world::mutation::{
    BeltEnd, BeltEndpointRef, BeltIdRef, BufferedNodeRef, ConnectionTarget, DroneCountChange,
    FactoryIdRef, FactorySpec, FluidNodeIdRef, FluidTankIdRef, PassiveFluidSourceIdRef,
    PendingBeltId, PendingEdgeSpec, PendingFluidTankId, RouterIdRef, RouterSpec, SegmentMutation,
    StationIdRef, StationSpec, StorageIdRef, StorageSpec,
};
use crate::world::orchestrator::Universe;
use crate::world::ref_validation::StaleRefError;
use factory_types::{
    BeltRef, CompactFluidVolume, FactoryRef, FluidNodeRef, FluidRate, FluidTankRef, FluidVolume,
    ItemType, PassiveFluidSourceRef, RouterRef, SegmentId, SlotLimitConfigId, StationRef,
    StationSlotId, StorageRef, TransportMode,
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
    /// Set or clear a station slot's filtered item type. Maps to
    /// `SegmentMutation::set_station_slot_item_type`. Rebuilds the
    /// implied `BufferFilter` on every belt buffer attached to the
    /// slot at apply time; items incompatible with the new filter
    /// land in `CommitResult::item_loss.station_slots`.
    SetStationSlotItemType {
        station: StationIdRef,
        slot: StationSlotId,
        item_type: Option<ItemType>,
    },
    /// Set a station slot's [`SlotMode`]. Maps to
    /// `SegmentMutation::set_station_slot_mode`. Filter rebuilds only
    /// happen when the implied filter actually changes (Disabled ↔
    /// Supply/Demand); same-shape transitions skip the walk.
    SetStationSlotMode {
        station: StationIdRef,
        slot: StationSlotId,
        mode: SlotMode,
    },
    /// Set a station's slot-limit config id. Maps to
    /// `SegmentMutation::set_station_slot_limit_config_id`. Writes the
    /// new id onto `StationConfig` and every connected belt buffer's
    /// stored `slot_limit_config_id`. Fails apply with
    /// `MutationError::InvalidSlotLimitConfigId` if the id isn't
    /// registered.
    SetStationSlotLimitConfigId {
        station: StationIdRef,
        config_id: SlotLimitConfigId,
    },
    /// Set a storage's slot-limit config id. Maps to
    /// `SegmentMutation::set_storage_slot_limit_config_id`. Pure local
    /// field write; storage belt-side connections wire as
    /// `BufferRef::Storage` (no per-buffer copy of the id), so only
    /// the storage struct is mutated. Fails apply with
    /// `MutationError::InvalidSlotLimitConfigId` if the id isn't
    /// registered.
    SetStorageSlotLimitConfigId {
        storage: StorageIdRef,
        config_id: SlotLimitConfigId,
    },
    /// Set a storage's extraction mode (FIFO/LIFO). Maps to
    /// `SegmentMutationBatch::set_storage_mode`. Pure local field
    /// write; silently skipped if the storage is missing or
    /// tombstoned at apply time (mirrors the dropped immediate
    /// path's `Option<()>` return).
    SetStorageMode {
        storage: StorageIdRef,
        mode: StorageMode,
    },
    /// Change a station's drone count for one [`TransportMode`]. Maps
    /// to `SegmentMutation::{set_station_drone_count, add_station_drones,
    /// remove_station_drones}` — the [`DroneCountChange`] discriminant
    /// picks set/add/remove. Fails apply with
    /// `MutationError::StationDroneOperationFailed` wrapping a
    /// `DroneError` if the resulting total is below the in-flight
    /// floor (Set/Remove) at apply time.
    SetStationDroneCount {
        station: StationIdRef,
        mode: TransportMode,
        change: DroneCountChange,
    },
    /// Pull items from a storage as multi-stacks. Maps to
    /// `SegmentMutationBatch::storage_pull`. The pulled stacks land in
    /// `CommitResult::op_results` at this op's index and are propagated
    /// out to remote clients via `AppliedMutation.op_results` as
    /// `Some(OpResult::StoragePull(...))`. The `factory-client`
    /// render-overlay layer reads that result to confirm or rebase its
    /// local prediction (see `docs/claude/overlay.md`).
    StoragePull {
        storage: StorageIdRef,
        max_stacks: u32,
        stack_size: u16,
    },
    /// Set a stack at a specific slot in a storage. Maps to
    /// `SegmentMutationBatch::storage_set_slot`. Same-type merges,
    /// different-type swaps, empty-slot fills. Returns the displaced
    /// or merge-overflow stack via `OpResult::StorageSetSlot`.
    StorageSetSlot {
        storage: StorageIdRef,
        index: u32,
        stack: Stack,
    },
    /// Take the stack at a specific slot in a storage. Maps to
    /// `SegmentMutationBatch::storage_take_slot`. Returns the taken
    /// stack (or `None`) via `OpResult::StorageTakeSlot`.
    StorageTakeSlot { storage: StorageIdRef, index: u32 },
    /// Move the stack at one slot to another within a storage. Maps
    /// to `SegmentMutationBatch::storage_move_stack`. Same-type
    /// merges (overflow stays at source); different-type swaps;
    /// empty target moves the stack. Returns whatever remains at the
    /// source slot via `OpResult::StorageMoveStack`.
    StorageMoveStack {
        storage: StorageIdRef,
        from: u32,
        to: u32,
    },
    /// Split `count` items from one slot into another within a
    /// storage. Maps to `SegmentMutationBatch::storage_split_stack`.
    /// Empty target receives the split; same-type target merges
    /// (with overflow); different-type target rejects (no-op).
    /// Returns the merge-overflow stack via
    /// `OpResult::StorageSplitStack`.
    StorageSplitStack {
        storage: StorageIdRef,
        from: u32,
        count: u16,
        to: u32,
    },
    /// Push multiple stacks into a storage. Maps to
    /// `SegmentMutationBatch::storage_push_stacks`. Returns the
    /// leftover stacks that didn't fit via
    /// `OpResult::StoragePushStacks`.
    StoragePushStacks {
        storage: StorageIdRef,
        stacks: Vec<Stack>,
    },
    /// Push a stack into a factory's connection buffer. Maps to
    /// `SegmentMutationBatch::factory_buffer_push`. Wakes the
    /// factory; respects the buffer's item filter. Returns the
    /// leftover (un-accepted) item count via
    /// `OpResult::FactoryBufferPush`.
    FactoryBufferPush {
        factory: FactoryIdRef,
        port: FactoryBufferPort,
        stack: Stack,
    },
    /// Pull up to `count` items from a factory's connection buffer.
    /// Maps to `SegmentMutationBatch::factory_buffer_pull`. Wakes the
    /// factory. Returns the pulled `Stack` (or `None` if the buffer
    /// was empty) via `OpResult::FactoryBufferPull`.
    FactoryBufferPull {
        factory: FactoryIdRef,
        port: FactoryBufferPort,
        count: u16,
    },
    /// Add `quantity` items to a station slot. Maps to
    /// `SegmentMutationBatch::station_slot_add_items`. Wakes the
    /// station. Returns the new item count via
    /// `OpResult::StationSlotAddItems`.
    StationSlotAddItems {
        station: StationIdRef,
        slot: StationSlotId,
        quantity: u16,
    },
    /// Remove up to `quantity` items from a station slot (clamped to
    /// the slot's current count). Maps to
    /// `SegmentMutationBatch::station_slot_remove_items`. Wakes the
    /// station. Returns the count actually removed via
    /// `OpResult::StationSlotRemoveItems`.
    StationSlotRemoveItems {
        station: StationIdRef,
        slot: StationSlotId,
        quantity: u16,
    },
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
/// `*IdRef::External` generation claims is a separate pre-pass; see
/// [`validate_wire_ops`].
///
/// Compat wrapper: forwards to [`apply_ops_to_batch`] via `SegmentMutation`'s
/// `DerefMut<Target = SegmentMutationBatch>`. Internal callers that
/// already hold a `&mut SegmentMutation<'_>` (e.g. via
/// `Segment::begin_mutation()` in tests or builders) keep their existing
/// call shape; callers building an owned batch outside the lock should
/// use [`apply_ops_to_batch`] directly.
pub fn apply_ops_to_mutation(m: &mut SegmentMutation<'_>, ops: &[MutationOp]) {
    apply_ops_to_batch(m, ops)
}

/// Replays a list of wire [`MutationOp`]s into a [`SegmentMutationBatch`](crate::world::mutation::SegmentMutationBatch)
/// — same body as [`apply_ops_to_mutation`] but operating directly on the
/// owned batch. Used by callers building a wire-IR-driven batch outside
/// any segment lock.
///
/// **Precondition**: the target batch must be fresh on entry (no queued
/// ops, all per-kind counters at 0). Wire `Pending(N)` refs resolve by
/// per-kind counter offset, so any prior `add_*` calls on the batch
/// shift every subsequent wire ref's resolution. Debug builds enforce
/// this with a `debug_assert!`; release builds would silently
/// misresolve. Every production caller satisfies the precondition by
/// passing a freshly-constructed `SegmentMutationBatch`.
pub fn apply_ops_to_batch(
    m: &mut crate::world::mutation::SegmentMutationBatch,
    ops: &[MutationOp],
) {
    debug_assert!(
        m.is_fresh(),
        "apply_ops_to_batch requires a fresh batch: wire Pending(N) refs \
         resolve by per-kind counter offset, so any prior add_* on this \
         batch shifts every subsequent wire ref's resolution. Build a \
         fresh SegmentMutationBatch before applying wire ops."
    );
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
            MutationOp::SetStationSlotItemType {
                station,
                slot,
                item_type,
            } => {
                m.set_station_slot_item_type(*station, *slot, *item_type);
            }
            MutationOp::SetStationSlotMode {
                station,
                slot,
                mode,
            } => {
                m.set_station_slot_mode(*station, *slot, *mode);
            }
            MutationOp::SetStationSlotLimitConfigId { station, config_id } => {
                m.set_station_slot_limit_config_id(*station, *config_id);
            }
            MutationOp::SetStorageSlotLimitConfigId { storage, config_id } => {
                m.set_storage_slot_limit_config_id(*storage, *config_id);
            }
            MutationOp::SetStorageMode { storage, mode } => {
                m.set_storage_mode(*storage, *mode);
            }
            MutationOp::SetStationDroneCount {
                station,
                mode,
                change,
            } => {
                m.set_station_drone_count_change(*station, *mode, *change);
            }
            MutationOp::StoragePull {
                storage,
                max_stacks,
                stack_size,
            } => {
                m.storage_pull(*storage, *max_stacks, *stack_size);
            }
            MutationOp::StorageSetSlot {
                storage,
                index,
                stack,
            } => {
                m.storage_set_slot(*storage, *index, *stack);
            }
            MutationOp::StorageTakeSlot { storage, index } => {
                m.storage_take_slot(*storage, *index);
            }
            MutationOp::StorageMoveStack { storage, from, to } => {
                m.storage_move_stack(*storage, *from, *to);
            }
            MutationOp::StorageSplitStack {
                storage,
                from,
                count,
                to,
            } => {
                m.storage_split_stack(*storage, *from, *count, *to);
            }
            MutationOp::StoragePushStacks { storage, stacks } => {
                m.storage_push_stacks(*storage, stacks.clone());
            }
            MutationOp::FactoryBufferPush {
                factory,
                port,
                stack,
            } => {
                m.factory_buffer_push(*factory, *port, *stack);
            }
            MutationOp::FactoryBufferPull {
                factory,
                port,
                count,
            } => {
                m.factory_buffer_pull(*factory, *port, *count);
            }
            MutationOp::StationSlotAddItems {
                station,
                slot,
                quantity,
            } => {
                m.station_slot_add_items(*station, *slot, *quantity);
            }
            MutationOp::StationSlotRemoveItems {
                station,
                slot,
                quantity,
            } => {
                m.station_slot_remove_items(*station, *slot, *quantity);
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
/// Wire handlers surface this as `MutationErrorKind::StaleReference` (or
/// `NodeNotFound` for `StaleRefError::NotFound`) after attaching request
/// context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireValidationError {
    /// The op's target segment isn't in the universe. Caller context
    /// (segment id) is supplied by the wire handler.
    SegmentMissing,
    /// An `*IdRef::External` in op at `op_index` failed ABA validation.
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
// don't have an `impl` block handy (`apply_single_mutation` inside
// factory-server uses them to collect per-op stale-ref failures).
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
    FluidNode,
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

/// Validates all `*IdRef::External` refs in `ops` against the server's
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
/// Used by the wire apply path to surface per-op `StaleReference`
/// failures without aborting the whole batch.
///
/// Returns an empty vec if every ref validates cleanly. If the segment is
/// missing, returns a single `SegmentMissing` entry (the batch can't
/// proceed regardless).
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
        | MutationOp::DisconnectFluidInput { factory, .. }
        | MutationOp::DisconnectFluidOutput { factory, .. }
        | MutationOp::FactoryBufferPush { factory, .. }
        | MutationOp::FactoryBufferPull { factory, .. } => {
            if let FactoryIdRef::External { id, generation } = factory {
                let r = FactoryRef::new(segment_id, *id);
                universe.validate_factory_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Factory,
                        error: e.into(),
                    }
                })?;
            }
        }
        MutationOp::ConnectFluidInput { factory, node, .. }
        | MutationOp::ConnectFluidOutput { factory, node, .. } => {
            if let FactoryIdRef::External { id, generation } = factory {
                let r = FactoryRef::new(segment_id, *id);
                universe.validate_factory_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Factory,
                        error: e.into(),
                    }
                })?;
            }
            validate_fluid_node_id_ref(universe, segment_id, op_index, node)?;
        }
        MutationOp::RemoveStorage { storage, .. }
        | MutationOp::SetStorageSlotLimitConfigId { storage, .. }
        | MutationOp::SetStorageMode { storage, .. }
        | MutationOp::StoragePull { storage, .. }
        | MutationOp::StorageSetSlot { storage, .. }
        | MutationOp::StorageTakeSlot { storage, .. }
        | MutationOp::StorageMoveStack { storage, .. }
        | MutationOp::StorageSplitStack { storage, .. }
        | MutationOp::StoragePushStacks { storage, .. } => {
            if let StorageIdRef::External { id, generation } = storage {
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
            if let RouterIdRef::External { id, generation } = router {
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
        MutationOp::RemoveStation { station, .. }
        | MutationOp::SetStationSlotItemType { station, .. }
        | MutationOp::SetStationSlotMode { station, .. }
        | MutationOp::SetStationSlotLimitConfigId { station, .. }
        | MutationOp::SetStationDroneCount { station, .. }
        | MutationOp::StationSlotAddItems { station, .. }
        | MutationOp::StationSlotRemoveItems { station, .. } => {
            if let StationIdRef::External { id, generation } = station {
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
            if let BeltIdRef::External { id, generation } = belt {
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
            if let BeltIdRef::External { id, generation } = belt {
                let r = BeltRef::new(segment_id, *id);
                universe.validate_belt_ref(r, *generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Belt,
                        error: e.into(),
                    }
                })?;
            }
            if let RouterIdRef::External { id, generation } = router {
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
        MutationOp::RemoveFluidNode { node } => {
            validate_fluid_node_id_ref(universe, segment_id, op_index, node)?;
        }
        MutationOp::ConnectFluidNodes { a, b } | MutationOp::DisconnectFluidNodes { a, b } => {
            validate_fluid_node_id_ref(universe, segment_id, op_index, a)?;
            validate_fluid_node_id_ref(universe, segment_id, op_index, b)?;
        }
        MutationOp::AddTank { node, .. } => {
            validate_fluid_node_id_ref(universe, segment_id, op_index, node)?;
        }
        MutationOp::RemoveTank { tank } => {
            // First fluid-kind op with real ABA validation on ingress.
            // `FluidTankArrays.generations` is the sidecar;
            // `Universe::validate_fluid_tank_ref` checks the claim.
            if let FluidTankIdRef::External { id, generation } = tank {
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
            if let PassiveFluidSourceIdRef::External { id, generation } = source {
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
        MutationOp::AttachPassiveFluidSource { source, node } => {
            if let PassiveFluidSourceIdRef::External { id, generation } = source {
                let r = PassiveFluidSourceRef::new(segment_id, *id);
                universe
                    .validate_passive_fluid_source_ref(r, *generation)
                    .map_err(|e| WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::PassiveFluidSource,
                        error: e.into(),
                    })?;
            }
            validate_fluid_node_id_ref(universe, segment_id, op_index, node)?;
        }
    }
    Ok(())
}

/// Validates the `node` arg on any op that takes a `FluidNodeIdRef::External`.
/// Fluid nodes use a monotonic ID counter so only `NotFound` fires here; the
/// claimed generation is accepted as-is (see `validate_fluid_node_ref`).
fn validate_fluid_node_id_ref(
    universe: &Universe,
    segment_id: SegmentId,
    op_index: usize,
    node: &FluidNodeIdRef,
) -> Result<(), WireValidationError> {
    if let FluidNodeIdRef::External { id, generation } = node {
        let r = FluidNodeRef::new(segment_id, *id);
        universe
            .validate_fluid_node_ref(r, *generation)
            .map_err(|e| WireValidationError::StaleRef {
                op_index,
                kind: WireRefKind::FluidNode,
                error: e.into(),
            })?;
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
            // apply time, no ingress check needed. Scheduled* cross-
            // batch refs are likewise opaque here — the server's
            // apply-time resolver pre-pass rewrites them into
            // `Existing*` (or fails the op with `UnresolvedHandle`)
            // before this validator runs for the effective op set.
            BufferedNodeRef::PendingFactory(_)
            | BufferedNodeRef::PendingStorage(_)
            | BufferedNodeRef::PendingStationSlot(_, _)
            | BufferedNodeRef::ScheduledFactory { .. }
            | BufferedNodeRef::ScheduledStorage { .. }
            | BufferedNodeRef::ScheduledStationSlot { .. } => {}
        },
        ConnectionTarget::Router { router, .. } => match *router {
            RouterIdRef::External { id, generation } => {
                let r = RouterRef::new(segment_id, id);
                universe.validate_router_ref(r, generation).map_err(|e| {
                    WireValidationError::StaleRef {
                        op_index,
                        kind: WireRefKind::Router,
                        error: e.into(),
                    }
                })?;
            }
            RouterIdRef::Pending(_) | RouterIdRef::PendingInScheduled { .. } => {}
        },
    }
    Ok(())
}

// =============================================================================
// Pending-ref remap (Pending(N) cascade after the wire-layer filter)
// =============================================================================

/// Why a `Pending(N)` ref couldn't be remapped after the wire-layer filter
/// dropped one or more `Add*` ops earlier in the same batch.
///
/// Wire-pending IDs are per-kind and positional: `PendingBeltId::from_position(N)` means
/// "the N-th `AddEdge` in the original wire batch", and `PendingFluidTankId::from_position(N)`
/// means "the N-th `AddTank`". When the server filters those `Add*` ops
/// (stale `Existing*` endpoint, unresolvable `PendingInScheduled`),
/// downstream `Pending(N)` refs either:
///
/// - reference a still-surviving `Add*` whose post-filter kind-position has
///   shifted — these are remapped in place by [`remap_pending_refs_in_op`],
///   or
/// - reference a dropped `Add*` — surfaced here so the caller can drop the
///   referencing op as a per-op `is_dependency_failure: true`
///   [`crate::world::OperationFailure`]-equivalent on the wire.
///
/// `OutOfRange*` is the malformed-wire signal: the claimed kind-position
/// exceeds the number of `Add*` ops of that kind in the batch. Treated
/// identically to a dropped target by the wire handler — surfaced as a
/// per-op cascade failure rather than aborting the whole batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireCascadeReason {
    /// `BeltIdRef::Pending(N)` referenced an `AddEdge` that the wire-layer
    /// filter dropped. `claimed` is N in the original wire batch.
    DroppedAddEdge { claimed: u16 },
    /// `FluidTankIdRef::Pending(N)` referenced an `AddTank` that the
    /// wire-layer filter dropped. `claimed` is N in the original wire batch.
    DroppedAddTank { claimed: u16 },
    /// `BeltIdRef::Pending(N)` named a kind-position past the number of
    /// `AddEdge` ops in the batch.
    OutOfRangeBelt { claimed: u16 },
    /// `FluidTankIdRef::Pending(N)` named a kind-position past the number of
    /// `AddTank` ops in the batch.
    OutOfRangeTank { claimed: u16 },
}

impl std::fmt::Display for WireCascadeReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DroppedAddEdge { claimed } => write!(
                f,
                "cascade: PendingBeltId({claimed}) references a dropped AddEdge",
            ),
            Self::DroppedAddTank { claimed } => write!(
                f,
                "cascade: PendingFluidTankId({claimed}) references a dropped AddTank",
            ),
            Self::OutOfRangeBelt { claimed } => write!(
                f,
                "cascade: PendingBeltId({claimed}) is out of range \
                 (fewer AddEdge ops in the batch)",
            ),
            Self::OutOfRangeTank { claimed } => write!(
                f,
                "cascade: PendingFluidTankId({claimed}) is out of range \
                 (fewer AddTank ops in the batch)",
            ),
        }
    }
}

impl std::error::Error for WireCascadeReason {}

/// Rewrites `Pending(N)` refs inside `op` in place against per-kind remap
/// tables.
///
/// Each remap slot `belt_remap[i]` / `tank_remap[i]` is keyed by the
/// **original** kind-position in the wire batch:
///
/// - `Some(M)` — the i-th `AddEdge` / `AddTank` survived; M is its post-filter
///   kind-position (what the builder counter will assign during `commit`).
///   The ref is rewritten from `Pending(i)` to `Pending(M)`.
/// - `None` — the i-th `Add*` was dropped by the wire-layer filter. Returns
///   one of the `WireCascadeReason::DroppedAdd*` variants
///   ([`DroppedAddEdge`](WireCascadeReason::DroppedAddEdge),
///   [`DroppedAddTank`](WireCascadeReason::DroppedAddTank)) so the caller
///   drops the referencing op with `is_dependency_failure: true`.
///
/// Refs whose claimed position is outside the table return
/// `WireCascadeReason::OutOfRange*`
/// ([`OutOfRangeBelt`](WireCascadeReason::OutOfRangeBelt),
/// [`OutOfRangeTank`](WireCascadeReason::OutOfRangeTank)) — malformed wire
/// payload.
///
/// Only `BeltIdRef::Pending` and `FluidTankIdRef::Pending` need remap:
/// `AddEdge` and `AddTank` are the only `Add*` variants the wire-layer
/// filter can drop (they carry refs that can be stale or unresolvable).
/// Refs for the other pending kinds (factory, storage, router, station,
/// fluid node, fluid source) pass through untouched — their `Add*` ops
/// carry no refs and can't be filtered, so their kind-position never shifts.
///
/// On `Err`, `op` is left in an indeterminate but safe state — callers must
/// drop the op rather than attempt to apply it.
pub fn remap_pending_refs_in_op(
    op: &mut MutationOp,
    belt_remap: &[Option<u16>],
    tank_remap: &[Option<u16>],
) -> Result<(), WireCascadeReason> {
    match op {
        // Variants carrying `BeltIdRef::Pending`.
        MutationOp::RemoveBelt { belt }
        | MutationOp::DisconnectBeltEnd { belt, .. }
        | MutationOp::ConnectBeltToRouter { belt, .. } => remap_belt_ref(belt, belt_remap),
        // Variants carrying `FluidTankIdRef::Pending`.
        MutationOp::RemoveTank { tank } => remap_tank_ref(tank, tank_remap),
        // No `Pending` belt/tank ref — nothing to remap. Other kinds'
        // `Add*` ops can't be wire-filtered, so their `Pending(N)` refs
        // keep their original kind-positions through the filter.
        MutationOp::AddFactory { .. }
        | MutationOp::AddStorage { .. }
        | MutationOp::AddRouter { .. }
        | MutationOp::AddEdge { .. }
        | MutationOp::AddStation { .. }
        | MutationOp::RemoveFactory { .. }
        | MutationOp::RemoveStorage { .. }
        | MutationOp::RemoveRouter { .. }
        | MutationOp::RemoveStation { .. }
        | MutationOp::SetFactoryRecipe { .. }
        | MutationOp::ClearFactoryRecipe { .. }
        | MutationOp::ResizeFactoryBuffers { .. }
        | MutationOp::SetFactoryRecipeWithBuffers { .. }
        | MutationOp::AddFluidNode
        | MutationOp::RemoveFluidNode { .. }
        | MutationOp::ConnectFluidNodes { .. }
        | MutationOp::DisconnectFluidNodes { .. }
        | MutationOp::AddTank { .. }
        | MutationOp::AddPassiveFluidSource { .. }
        | MutationOp::RemovePassiveFluidSource { .. }
        | MutationOp::AttachPassiveFluidSource { .. }
        | MutationOp::DetachPassiveFluidSource { .. }
        | MutationOp::ConnectFluidInput { .. }
        | MutationOp::DisconnectFluidInput { .. }
        | MutationOp::ConnectFluidOutput { .. }
        | MutationOp::DisconnectFluidOutput { .. }
        | MutationOp::SetStationSlotItemType { .. }
        | MutationOp::SetStationSlotMode { .. }
        | MutationOp::SetStationSlotLimitConfigId { .. }
        | MutationOp::SetStorageSlotLimitConfigId { .. }
        | MutationOp::SetStorageMode { .. }
        | MutationOp::SetStationDroneCount { .. }
        | MutationOp::StoragePull { .. }
        | MutationOp::StorageSetSlot { .. }
        | MutationOp::StorageTakeSlot { .. }
        | MutationOp::StorageMoveStack { .. }
        | MutationOp::StorageSplitStack { .. }
        | MutationOp::StoragePushStacks { .. }
        | MutationOp::FactoryBufferPush { .. }
        | MutationOp::FactoryBufferPull { .. }
        | MutationOp::StationSlotAddItems { .. }
        | MutationOp::StationSlotRemoveItems { .. } => Ok(()),
    }
}

fn remap_belt_ref(r: &mut BeltIdRef, remap: &[Option<u16>]) -> Result<(), WireCascadeReason> {
    let BeltIdRef::Pending(p) = r else {
        return Ok(());
    };
    let claimed = p.position();
    let slot = remap
        .get(claimed as usize)
        .copied()
        .ok_or(WireCascadeReason::OutOfRangeBelt { claimed })?;
    let new_pos = slot.ok_or(WireCascadeReason::DroppedAddEdge { claimed })?;
    *p = PendingBeltId::from_position(new_pos);
    Ok(())
}

fn remap_tank_ref(r: &mut FluidTankIdRef, remap: &[Option<u16>]) -> Result<(), WireCascadeReason> {
    let FluidTankIdRef::Pending(p) = r else {
        return Ok(());
    };
    let claimed = p.position();
    let slot = remap
        .get(claimed as usize)
        .copied()
        .ok_or(WireCascadeReason::OutOfRangeTank { claimed })?;
    let new_pos = slot.ok_or(WireCascadeReason::DroppedAddTank { claimed })?;
    *p = PendingFluidTankId::from_position(new_pos);
    Ok(())
}

/// Builds the per-kind remap tables for `remap_pending_refs_in_op`.
///
/// `is_dropped` is called once per op index; returns `true` for ops the
/// wire-layer filter removed (stale `Existing*` refs and unresolvable
/// `PendingInScheduled`). Inlined over the filter set so callers can
/// avoid materializing a `HashSet` just for this pass.
///
/// Returns `(belt_remap, tank_remap)` where each entry is keyed by the
/// original kind-position of an `AddEdge` / `AddTank` op:
///
/// - `Some(new_pos)` — the op survived; `new_pos` is its kind-position
///   among the surviving `Add*` ops (what the builder counter will assign
///   when `apply_ops_to_mutation` walks the filtered batch).
/// - `None` — the op was dropped.
///
/// The tables grow only for the two filterable `Add*` variants. Other
/// `Add*` kinds keep their original kind-positions across the filter, so
/// their pending-ref tables would be the identity — omitted to save the
/// allocation.
pub fn build_pending_remap_tables(
    operations: &[MutationOp],
    is_dropped: &dyn Fn(usize) -> bool,
) -> (Vec<Option<u16>>, Vec<Option<u16>>) {
    // Cap each remap at `operations.len()` — the worst case is "every op
    // is an AddEdge / AddTank." Almost always overshoots; the alternative
    // (count-then-allocate) costs a second pass over the batch.
    let mut belt_remap: Vec<Option<u16>> = Vec::with_capacity(operations.len());
    let mut tank_remap: Vec<Option<u16>> = Vec::with_capacity(operations.len());
    let mut next_belt: u16 = 0;
    let mut next_tank: u16 = 0;
    for (i, op) in operations.iter().enumerate() {
        match op {
            MutationOp::AddEdge { .. } => {
                if is_dropped(i) {
                    belt_remap.push(None);
                } else {
                    belt_remap.push(Some(next_belt));
                    next_belt = next_belt.checked_add(1).expect(
                        "wire batch surpassed u16::MAX surviving AddEdge ops; \
                         alloc_pending in SegmentMutation panics on the same overflow",
                    );
                }
            }
            MutationOp::AddTank { .. } => {
                if is_dropped(i) {
                    tank_remap.push(None);
                } else {
                    tank_remap.push(Some(next_tank));
                    next_tank = next_tank
                        .checked_add(1)
                        .expect("wire batch surpassed u16::MAX surviving AddTank ops");
                }
            }
            _ => {}
        }
    }
    (belt_remap, tank_remap)
}

/// Inverts a remap table from
/// [`build_pending_remap_tables`]: given `remap[orig] = Some(post)` for
/// surviving ops, returns a `Vec<u16>` where index `post` carries the
/// original wire kind-position `orig`.
///
/// Used to re-key `IdMappings` so the first tuple element matches the
/// original wire kind-position rather than the builder's post-filter
/// position. Without this, cross-batch `PendingInScheduled.op_index`
/// refs would land on the wrong entity when an `AddEdge` / `AddTank`
/// earlier in the same batch was filtered.
pub fn invert_pending_remap(remap: &[Option<u16>]) -> Vec<u16> {
    let mut out: Vec<u16> = Vec::with_capacity(remap.len());
    for (orig, slot) in remap.iter().enumerate() {
        if slot.is_some() {
            out.push(orig as u16);
        }
    }
    out
}

#[cfg(test)]
mod cascade_remap_tests {
    use super::*;
    use crate::world::mutation::{
        BeltEnd, BeltEndpointRef, BeltIdRef, FluidTankIdRef, PendingBeltId, PendingFluidTankId,
        SegmentMutationBatch,
    };
    use factory_types::FluidVolume;

    fn add_edge_op() -> MutationOp {
        MutationOp::AddEdge {
            spec: PendingEdgeSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Dangling,
                belt_length: 1,
                belt_speed: 1,
            },
        }
    }

    fn add_tank_op() -> MutationOp {
        MutationOp::AddTank {
            node: FluidNodeIdRef::Pending(
                crate::world::mutation::PendingFluidNodeId::from_position(0),
            ),
            capacity: 1_000 as FluidVolume,
        }
    }

    fn remove_belt(p: u16) -> MutationOp {
        MutationOp::RemoveBelt {
            belt: BeltIdRef::Pending(PendingBeltId::from_position(p)),
        }
    }

    fn disconnect_belt(p: u16) -> MutationOp {
        MutationOp::DisconnectBeltEnd {
            belt: BeltIdRef::Pending(PendingBeltId::from_position(p)),
            belt_end: BeltEnd::Front,
        }
    }

    fn remove_tank(p: u16) -> MutationOp {
        MutationOp::RemoveTank {
            tank: FluidTankIdRef::Pending(PendingFluidTankId::from_position(p)),
        }
    }

    /// Build_pending_remap_tables: nothing dropped — every `AddEdge` /
    /// `AddTank` slot is `Some(i)` matching its kind-position.
    #[test]
    fn build_remap_no_drops_is_identity() {
        let ops = vec![add_edge_op(), add_tank_op(), add_edge_op(), add_tank_op()];
        let dropped: &[usize] = &[];
        let (belt, tank) = build_pending_remap_tables(&ops, &|i| dropped.contains(&i));
        assert_eq!(belt, vec![Some(0), Some(1)]);
        assert_eq!(tank, vec![Some(0), Some(1)]);
    }

    /// Build_pending_remap_tables: dropping one `AddEdge` punches a `None`
    /// in its slot and shifts later survivors' new positions back by one.
    #[test]
    fn build_remap_drops_shift_later_survivors() {
        // op[0]=AddEdge dropped, op[1]=AddTank ok, op[2]=AddEdge ok,
        // op[3]=AddEdge ok, op[4]=AddTank dropped.
        let ops = vec![
            add_edge_op(),
            add_tank_op(),
            add_edge_op(),
            add_edge_op(),
            add_tank_op(),
        ];
        let dropped: &[usize] = &[0, 4];
        let (belt, tank) = build_pending_remap_tables(&ops, &|i| dropped.contains(&i));
        // belt_remap is keyed by AddEdge kind-position. Original positions
        // 0/1/2 (op[0]/op[2]/op[3]) → drop / Some(0) / Some(1).
        assert_eq!(belt, vec![None, Some(0), Some(1)]);
        // tank_remap keyed by AddTank kind-position. Originals 0/1
        // (op[1]/op[4]) → Some(0) / drop.
        assert_eq!(tank, vec![Some(0), None]);
    }

    /// `invert_pending_remap` produces a `Vec<u16>` whose index is the
    /// post-filter kind-position and whose value is the original wire
    /// kind-position. Drives the IdMappings re-keying so cross-batch
    /// `PendingInScheduled.op_index` resolves against original-wire
    /// positions instead of builder positions.
    #[test]
    fn invert_remap_recovers_original_positions() {
        // Original AddEdge kind-positions [0, 1, 2]; op[0] dropped, op[1]
        // and op[2] survive → builder allocates positions 0 and 1 for
        // them.
        let belt_remap = vec![None, Some(0), Some(1)];
        let inverse = invert_pending_remap(&belt_remap);
        // Builder PendingBeltId::from_position(0) came from original kind-position 1.
        // Builder PendingBeltId::from_position(1) came from original kind-position 2.
        assert_eq!(inverse, vec![1, 2]);
    }

    /// Sentinel: every `MutationOp` variant is named explicitly in this
    /// match. Adding a new variant breaks the build until the author
    /// has classified it as carrying a `BeltIdRef::Pending` /
    /// `FluidTankIdRef::Pending` (then update `remap_pending_refs_in_op`)
    /// or not. Mirrors the no-catch-all stance the dispatch in
    /// `remap_pending_refs_in_op` is supposed to enforce.
    #[test]
    fn every_mutation_op_variant_is_classified_for_remap() {
        // The match arms here mirror `remap_pending_refs_in_op`; if a
        // new MutationOp variant is added, both will fail to compile
        // until the author has decided whether it carries a Pending
        // belt or fluid-tank ref.
        fn classify(op: &MutationOp) -> &'static str {
            match op {
                MutationOp::RemoveBelt { .. }
                | MutationOp::DisconnectBeltEnd { .. }
                | MutationOp::ConnectBeltToRouter { .. } => "belt-pending",
                MutationOp::RemoveTank { .. } => "tank-pending",
                MutationOp::AddFactory { .. }
                | MutationOp::AddStorage { .. }
                | MutationOp::AddRouter { .. }
                | MutationOp::AddEdge { .. }
                | MutationOp::AddStation { .. }
                | MutationOp::RemoveFactory { .. }
                | MutationOp::RemoveStorage { .. }
                | MutationOp::RemoveRouter { .. }
                | MutationOp::RemoveStation { .. }
                | MutationOp::SetFactoryRecipe { .. }
                | MutationOp::ClearFactoryRecipe { .. }
                | MutationOp::ResizeFactoryBuffers { .. }
                | MutationOp::SetFactoryRecipeWithBuffers { .. }
                | MutationOp::AddFluidNode
                | MutationOp::RemoveFluidNode { .. }
                | MutationOp::ConnectFluidNodes { .. }
                | MutationOp::DisconnectFluidNodes { .. }
                | MutationOp::AddTank { .. }
                | MutationOp::AddPassiveFluidSource { .. }
                | MutationOp::RemovePassiveFluidSource { .. }
                | MutationOp::AttachPassiveFluidSource { .. }
                | MutationOp::DetachPassiveFluidSource { .. }
                | MutationOp::ConnectFluidInput { .. }
                | MutationOp::DisconnectFluidInput { .. }
                | MutationOp::ConnectFluidOutput { .. }
                | MutationOp::DisconnectFluidOutput { .. }
                | MutationOp::SetStationSlotItemType { .. }
                | MutationOp::SetStationSlotMode { .. }
                | MutationOp::SetStationSlotLimitConfigId { .. }
                | MutationOp::SetStorageSlotLimitConfigId { .. }
                | MutationOp::SetStorageMode { .. }
                | MutationOp::SetStationDroneCount { .. }
                | MutationOp::StoragePull { .. }
                | MutationOp::StorageSetSlot { .. }
                | MutationOp::StorageTakeSlot { .. }
                | MutationOp::StorageMoveStack { .. }
                | MutationOp::StorageSplitStack { .. }
                | MutationOp::StoragePushStacks { .. }
                | MutationOp::FactoryBufferPush { .. }
                | MutationOp::FactoryBufferPull { .. }
                | MutationOp::StationSlotAddItems { .. }
                | MutationOp::StationSlotRemoveItems { .. } => "no-pending-belt-or-tank",
            }
        }
        // Spot-check one variant from each class to keep the test
        // self-evidently exercising the match. The compile-time check
        // is the load-bearing part.
        assert_eq!(classify(&remove_belt(0)), "belt-pending");
        assert_eq!(classify(&remove_tank(0)), "tank-pending");
        assert_eq!(classify(&add_edge_op()), "no-pending-belt-or-tank");
    }

    /// Remap rewrites surviving `Pending(N)` refs in place.
    #[test]
    fn remap_in_place_rewrites_pending_belt_ref() {
        // Survivor PendingBeltId::from_position(2) was originally the third AddEdge,
        // shifted to new kind-position 1 after dropping op[0].
        let belt_remap = vec![None, Some(0), Some(1)];
        let mut op = remove_belt(2);
        let r = remap_pending_refs_in_op(&mut op, &belt_remap, &[]);
        assert!(r.is_ok());
        match op {
            MutationOp::RemoveBelt {
                belt: BeltIdRef::Pending(p),
            } => assert_eq!(p.position(), 1, "PendingBeltId(2) must remap to Pending(1)"),
            _ => panic!("expected RemoveBelt with rewritten Pending"),
        }
    }

    /// Remap of a `Pending(N)` whose target was dropped surfaces
    /// `DroppedAddEdge` so the caller can cascade-drop the op.
    #[test]
    fn remap_dropped_target_surfaces_cascade() {
        // PendingBeltId::from_position(0) referenced the dropped op[0]'s AddEdge.
        let belt_remap = vec![None, Some(0)];
        let mut op = remove_belt(0);
        let err = remap_pending_refs_in_op(&mut op, &belt_remap, &[]).unwrap_err();
        assert_eq!(err, WireCascadeReason::DroppedAddEdge { claimed: 0 });
    }

    /// Remap of an out-of-range `Pending(N)` surfaces `OutOfRangeBelt`
    /// — still a per-op cascade, not a whole-batch reject.
    #[test]
    fn remap_out_of_range_surfaces_out_of_range() {
        let belt_remap = vec![Some(0)];
        let mut op = remove_belt(5);
        let err = remap_pending_refs_in_op(&mut op, &belt_remap, &[]).unwrap_err();
        assert_eq!(err, WireCascadeReason::OutOfRangeBelt { claimed: 5 });
    }

    /// Tank remap mirror — symmetric coverage so `RemoveTank` cascades
    /// the same way as `RemoveBelt`.
    #[test]
    fn remap_pending_tank_ref_round_trip() {
        let tank_remap = vec![None, Some(0)];
        let mut survive = remove_tank(1);
        assert!(remap_pending_refs_in_op(&mut survive, &[], &tank_remap).is_ok());
        match survive {
            MutationOp::RemoveTank {
                tank: FluidTankIdRef::Pending(p),
            } => assert_eq!(p.position(), 0),
            _ => panic!("unexpected"),
        }
        let mut dropped = remove_tank(0);
        let err = remap_pending_refs_in_op(&mut dropped, &[], &tank_remap).unwrap_err();
        assert_eq!(err, WireCascadeReason::DroppedAddTank { claimed: 0 });
    }

    /// `Existing` refs pass through untouched: the remap pass is only
    /// concerned with positional `Pending(N)` refs.
    #[test]
    fn remap_existing_refs_passthrough() {
        let mut op = MutationOp::RemoveBelt {
            belt: BeltIdRef::External {
                id: factory_types::BeltId::new(7),
                generation: 3,
            },
        };
        assert!(remap_pending_refs_in_op(&mut op, &[None], &[]).is_ok());
        match op {
            MutationOp::RemoveBelt {
                belt: BeltIdRef::External { id, generation },
            } => {
                assert_eq!(id.idx(), 7);
                assert_eq!(generation, 3);
            }
            _ => panic!("Existing ref must not be rewritten"),
        }
    }

    /// `ConnectBeltToRouter` carries a `BeltIdRef::Pending` that also gets
    /// remapped. Pins this variant explicitly so a future `MutationOp`
    /// addition reading or copying a `BeltIdRef::Pending` doesn't slip
    /// past the remap dispatch.
    #[test]
    fn remap_connect_belt_to_router_remaps_belt() {
        use crate::logistics::router::RouterPortKind;
        let belt_remap = vec![None, Some(0)];
        let mut op = MutationOp::ConnectBeltToRouter {
            belt: BeltIdRef::Pending(PendingBeltId::from_position(1)),
            belt_end: BeltEnd::Front,
            router: RouterIdRef::External {
                id: factory_types::RouterId::new(1),
                generation: 0,
            },
            port_slot: RouterPortSlot::append(RouterPortKind::RoundRobin),
        };
        assert!(remap_pending_refs_in_op(&mut op, &belt_remap, &[]).is_ok());
        match op {
            MutationOp::ConnectBeltToRouter {
                belt: BeltIdRef::Pending(p),
                ..
            } => assert_eq!(p.position(), 0),
            _ => panic!("unexpected"),
        }
    }

    /// `DisconnectBeltEnd`: same coverage, this time over the
    /// dropped-target path.
    #[test]
    fn remap_disconnect_belt_end_cascades_on_drop() {
        let belt_remap = vec![None];
        let mut op = disconnect_belt(0);
        let err = remap_pending_refs_in_op(&mut op, &belt_remap, &[]).unwrap_err();
        assert_eq!(err, WireCascadeReason::DroppedAddEdge { claimed: 0 });
    }

    // =========================================================================
    // Wire IR end-to-end: pending refs across apply_ops_to_mutation
    //
    // Relocated from `factory-protocol/src/mutation.rs` — the test needs
    // `pub(crate) PendingFactoryId::from_position` to construct a wire
    // `FactoryIdRef::Pending` value, which factory-protocol can't reach
    // across the crate boundary. Since `apply_ops_to_mutation` lives in
    // this module, the test is more naturally placed here.
    // =========================================================================

    /// Constructs `Vec<MutationOp>` with a downstream op that references an
    /// entity via `Pending(...)`, runs it through `apply_ops_to_mutation`,
    /// commits, and verifies the pending ref resolved correctly. Exercises
    /// the in-batch pending-ref contract (wire ops can reference entities
    /// added earlier in the same batch) end-to-end through the shared
    /// executor — not just the builder path.
    #[test]
    fn apply_ops_to_mutation_resolves_pending_factory_ref() {
        use crate::production::Recipe;
        use crate::world::Segment;
        use crate::world::mutation::{FactoryIdRef, FactorySpec, PendingFactoryId};
        use factory_types::SlotLimitConfigId;

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let ops = vec![
            MutationOp::AddFactory {
                // Config id 0 is the unlimited config that `commit_default`
                // installs via `SlotLimitConfigRegistry::with_unlimited`.
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, SlotLimitConfigId(0)),
            },
            MutationOp::SetFactoryRecipe {
                factory: FactoryIdRef::Pending(PendingFactoryId::from_position(0)),
                recipe: Recipe {
                    input_requirements: vec![],
                    output_products: vec![],
                    fluid_inputs: vec![],
                    fluid_outputs: vec![],
                    research_contributions: vec![],
                },
                ticks_per_cycle: 30,
            },
            MutationOp::RemoveFactory {
                factory: FactoryIdRef::Pending(PendingFactoryId::from_position(0)),
                cascade: true,
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let result = mutation.commit_default().expect("atomic commit");

        // The pending factory was added, its recipe was set via a pending
        // ref, then it was removed via the same pending ref — all within
        // one wire-IR batch with no round-trip to learn the real id.
        let real_id = result
            .factory(PendingFactoryId::from_position(0))
            .expect("pending→real mapping recorded");
        assert!(result.removed_factories.contains(&real_id));
    }

    // =========================================================================
    // Migrated from tests/mutation_coverage.rs — wire-IR end-to-end tests that
    // construct positional pending refs in MutationOp values.
    // =========================================================================

    #[test]
    fn test_wire_add_remove_fluid_node_with_pending_ref() {
        use crate::world::mutation::PendingFluidNodeId;
        use crate::world::wire_ops::{MutationOp, apply_ops_to_mutation};
        use crate::world::{FluidNodeIdRef, Segment};

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let ops = vec![
            MutationOp::AddFluidNode,
            MutationOp::RemoveFluidNode {
                node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0)),
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let commit = mutation.commit_default().expect("atomic commit");

        let real_node = commit.added_fluid_nodes[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddFluidNode populates added_fluid_nodes");
        let (removed_id, _removal) = commit
            .removed_fluid_nodes
            .first()
            .expect("RemoveFluidNode populates removed_fluid_nodes");
        assert_eq!(*removed_id, real_node);
    }

    #[test]
    fn test_wire_connect_disconnect_fluid_nodes_with_pending_refs() {
        use crate::world::mutation::PendingFluidNodeId;
        use crate::world::wire_ops::{MutationOp, apply_ops_to_mutation};
        use crate::world::{FluidNodeIdRef, Segment};

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let pending_a = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0));
        let pending_b = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(1));
        let ops = vec![
            MutationOp::AddFluidNode,
            MutationOp::AddFluidNode,
            MutationOp::ConnectFluidNodes {
                a: pending_a,
                b: pending_b,
            },
            MutationOp::DisconnectFluidNodes {
                a: pending_a,
                b: pending_b,
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let commit = mutation.commit_default().expect("atomic commit");

        let real_a = commit.added_fluid_nodes[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddFluidNode populates added_fluid_nodes for index 0");
        let real_b = commit.added_fluid_nodes[1]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddFluidNode populates added_fluid_nodes for index 1");
        assert_ne!(real_a, real_b);
        assert_eq!(
            commit.fluid_connections.len(),
            1,
            "ConnectFluidNodes wire op populates fluid_connections",
        );
        assert_eq!(
            commit.fluid_disconnections.len(),
            1,
            "DisconnectFluidNodes wire op populates fluid_disconnections",
        );
    }

    #[test]
    fn test_wire_add_remove_tank_with_pending_refs() {
        use crate::world::mutation::{PendingFluidNodeId, PendingFluidTankId};
        use crate::world::wire_ops::{MutationOp, apply_ops_to_mutation};
        use crate::world::{FluidNodeIdRef, FluidTankIdRef, Segment};

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let ops = vec![
            MutationOp::AddFluidNode,
            MutationOp::AddTank {
                node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0)),
                capacity: 1_000,
            },
            MutationOp::RemoveTank {
                tank: FluidTankIdRef::Pending(PendingFluidTankId::from_position(0)),
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let commit = mutation.commit_default().expect("atomic commit");

        let real_tank = commit.added_fluid_tanks[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddTank populates added_fluid_tanks");
        let (removed_id, removed_cap) = commit
            .removed_tanks
            .first()
            .copied()
            .expect("RemoveTank populates removed_tanks");
        assert_eq!(removed_id, real_tank);
        assert_eq!(removed_cap, 1_000);
    }

    #[test]
    fn test_wire_passive_fluid_source_lifecycle_with_pending_refs() {
        use crate::world::mutation::{PendingFluidNodeId, PendingPassiveFluidSourceId};
        use crate::world::wire_ops::{MutationOp, apply_ops_to_mutation};
        use crate::world::{FluidNodeIdRef, PassiveFluidSourceIdRef, Segment};

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let pending_node = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0));
        let pending_source =
            PassiveFluidSourceIdRef::Pending(PendingPassiveFluidSourceId::from_position(0));
        let ops = vec![
            MutationOp::AddFluidNode,
            MutationOp::AddPassiveFluidSource { rate: 750 },
            MutationOp::AttachPassiveFluidSource {
                source: pending_source,
                node: pending_node,
            },
            MutationOp::DetachPassiveFluidSource {
                source: pending_source,
            },
            MutationOp::RemovePassiveFluidSource {
                source: pending_source,
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let commit = mutation.commit_default().expect("atomic commit");

        let real_source = commit.added_fluid_sources[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddPassiveFluidSource populates added_fluid_sources");
        let (removed_id, removed_rate) = commit
            .removed_fluid_sources
            .first()
            .copied()
            .expect("RemovePassiveFluidSource populates removed_fluid_sources");
        assert_eq!(removed_id, real_source);
        assert_eq!(removed_rate, 750);
    }

    #[test]
    fn test_wire_factory_fluid_port_lifecycle_with_pending_refs() {
        use crate::logistics::SlotLimitConfigRegistry;
        use crate::world::mutation::{PendingFactoryId, PendingFluidNodeId};
        use crate::world::wire_ops::{MutationOp, apply_ops_to_mutation};
        use crate::world::{FactoryIdRef, FluidNodeIdRef, Segment};
        use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let water: FluidType = 1;

        let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
        spec.fluid_inputs = vec![FluidRequirement {
            fluid_type: water,
            volume_per_cycle: 100 as CompactFluidVolume,
            buffer_capacity: 1000 as CompactFluidVolume,
        }];
        spec.fluid_outputs = vec![FluidRequirement {
            fluid_type: water,
            volume_per_cycle: 100 as CompactFluidVolume,
            buffer_capacity: 1000 as CompactFluidVolume,
        }];

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let pending_factory = FactoryIdRef::Pending(PendingFactoryId::from_position(0));
        let pending_node = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0));

        // Batch 1: add + forward connect.
        let forward_ops = vec![
            MutationOp::AddFactory { spec: spec.clone() },
            MutationOp::AddFluidNode,
            MutationOp::ConnectFluidInput {
                factory: pending_factory,
                port: 0,
                node: pending_node,
            },
            MutationOp::ConnectFluidOutput {
                factory: pending_factory,
                port: 0,
                node: pending_node,
            },
        ];
        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &forward_ops);
        let commit = mutation.commit_default().expect("atomic commit");

        let real_factory = commit.added_factories[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("AddFactory populates added_factories");
        assert_eq!(
            commit.fluid_port_connections.len(),
            2,
            "wire-path connects produce two results"
        );

        // Batch 2: disconnect via concrete refs. Separate batch so
        // disconnects-before-connects ordering doesn't fail on unconnected
        // ports queued in the same batch as their connect.
        let factory_ref = FactoryIdRef::existing(real_factory, 0);
        let disconnect_ops = vec![
            MutationOp::DisconnectFluidInput {
                factory: factory_ref,
                port: 0,
            },
            MutationOp::DisconnectFluidOutput {
                factory: factory_ref,
                port: 0,
            },
        ];
        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &disconnect_ops);
        let commit = mutation.commit_default().expect("atomic commit");
        assert_eq!(
            commit.fluid_port_disconnections.len(),
            2,
            "wire-path disconnects produce two results"
        );
    }

    #[test]
    fn test_wire_connect_fluid_input_rejects_reused_factory_slot_with_mismatch() {
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::mutation::PendingFluidNodeId;
        use crate::world::wire_ops::{
            MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
        };
        use crate::world::{FactoryIdRef, FluidNodeIdRef, Universe};
        use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

        let water: FluidType = 1;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let mut fluid_spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
        fluid_spec.fluid_inputs = vec![FluidRequirement {
            fluid_type: water,
            volume_per_cycle: 100 as CompactFluidVolume,
            buffer_capacity: 1000 as CompactFluidVolume,
        }];

        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();

        // Add, remove, re-add the factory so the slot generation bumps 0 → 1.
        let factory_id = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_factory(fluid_spec.clone());
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap()
        .added_factories[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("first add populated added_factories");
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_factory(factory_id);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let reused_id = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_factory(fluid_spec.clone());
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap()
        .added_factories[0]
            .as_ref()
            .map(|(id, _)| *id)
            .expect("reused slot populated added_factories");
        assert_eq!(reused_id, factory_id, "slot should be reused");

        let ops = vec![MutationOp::ConnectFluidInput {
            factory: FactoryIdRef::existing(factory_id, 0),
            port: 0,
            node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position(0)),
        }];

        let failures = universe.collect_wire_validation_failures(seg_id, &ops);
        assert_eq!(failures.len(), 1, "stale factory gen must be caught");
        match &failures[0] {
            WireValidationError::StaleRef {
                op_index,
                kind,
                error,
            } => {
                assert_eq!(*op_index, 0);
                assert_eq!(*kind, WireRefKind::Factory);
                assert_eq!(
                    *error,
                    WireStaleRefDetail::Mismatch {
                        claimed_generation: 0,
                        current_generation: 1,
                    },
                    "reused factory slot must surface Mismatch with post-bump generation",
                );
            }
            other => panic!("expected StaleRef, got {:?}", other),
        }
    }

    // =========================================================================
    // PR1: queued-config-op wire variants — round-trip + validation
    //
    // Compile-time exhaustiveness for `apply_ops_to_batch`,
    // `validate_op_at_index`, `remap_pending_refs_in_op`, the resolver
    // matches, and `every_mutation_op_variant_is_classified_for_remap`
    // is the load-bearing regression net for the 5 new variants. The
    // tests below additionally prove the wire variant actually routes
    // to the right queued builder method (round-trip), and that the
    // ABA validation arms fire (stale-ref).
    //
    // Picked SetStorageSlotLimitConfigId as the canonical case because
    // its builder counterpart has the simplest segment-state assertion
    // (`storage_slot_limit_config_id` query). The other 4 variants
    // share executor / validator / resolver shape; their builder
    // counterparts are covered end-to-end in
    // `tests/drone/station_mutation.rs` and `tests/mutation_coverage.rs`.
    // =========================================================================

    /// `MutationOp::SetStorageSlotLimitConfigId` round-trips through
    /// `apply_ops_to_batch` to the `set_storage_slot_limit_config_id`
    /// builder method, which writes the new id onto the storage at
    /// commit time.
    #[test]
    fn wire_set_storage_slot_limit_config_id_round_trip() {
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let initial = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let upgraded = universe.add_slot_limit_config(SlotLimitConfig::new(50));
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();

        let added = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, initial));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let (storage_id, gen_) = added.added_storages[0].unwrap();

        let ops = vec![MutationOp::SetStorageSlotLimitConfigId {
            storage: StorageIdRef::existing(storage_id, gen_),
            config_id: upgraded,
        }];
        {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        assert_eq!(
            universe
                .storage_slot_limit_config_id(factory_types::StorageRef::new(seg_id, storage_id)),
            Some(upgraded),
            "wire SetStorageSlotLimitConfigId must write the new config id",
        );
    }

    /// Stale `StorageIdRef::External` generation surfaces as a wire
    /// validation failure (proves the new variant is plumbed through
    /// `validate_op_at_index`).
    #[test]
    fn wire_set_storage_slot_limit_config_id_stale_ref_validates() {
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();

        let storage_id = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap()
        .added_storages[0]
            .unwrap()
            .0;
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_storage(storage_id);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let _reused = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();

        let ops = vec![MutationOp::SetStorageSlotLimitConfigId {
            storage: StorageIdRef::existing(storage_id, 0), // stale gen
            config_id: cfg,
        }];
        let failures = universe.collect_wire_validation_failures(seg_id, &ops);
        assert_eq!(failures.len(), 1, "stale storage gen must be caught");
        match &failures[0] {
            WireValidationError::StaleRef {
                op_index,
                kind,
                error,
            } => {
                assert_eq!(*op_index, 0);
                assert_eq!(*kind, WireRefKind::Storage);
                assert_eq!(
                    *error,
                    WireStaleRefDetail::Mismatch {
                        claimed_generation: 0,
                        current_generation: 1,
                    },
                );
            }
            other => panic!("expected StaleRef, got {:?}", other),
        }
    }

    /// `MutationOp::StoragePull` round-trips through `apply_ops_to_batch`
    /// to the queued `storage_pull` builder; the apply helper writes
    /// `Some(OpResult::StoragePull(...))` into `CommitResult.op_results`
    /// at the op's index, and the storage's contents reflect the pull.
    #[test]
    fn wire_storage_pull_round_trip_emits_op_result() {
        use crate::logistics::{SlotLimitConfig, Stack};
        use crate::utils::builders::SegmentBuilder;
        use crate::world::mutation::OpResult;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        const ITEM_X: factory_types::ItemType = 7;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        let added = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let (storage_id, gen_) = added.added_storages[0].unwrap();
        // Seed with 50 of ITEM_X via a separate queued push; PR4
        // dropped the immediate Universe::storage_push_stacks shim.
        {
            use crate::world::mutation::SegmentMutationBatch;
            let mut seed = SegmentMutationBatch::new();
            seed.storage_push_stacks(storage_id, vec![Stack::new(ITEM_X, 50)]);
            universe
                .commit_segment_batch(seg_id, seed)
                .unwrap()
                .unwrap();
        }

        let ops = vec![MutationOp::StoragePull {
            storage: StorageIdRef::existing(storage_id, gen_),
            max_stacks: 2,
            stack_size: 10,
        }];
        let commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();

        // op_results slot 0 carries the pulled stacks.
        match &commit.op_results[0] {
            Some(OpResult::StoragePull(stacks)) => {
                assert_eq!(stacks.len(), 2, "max_stacks=2 should yield 2 multi-stacks");
                assert_eq!(stacks[0].item_type, ITEM_X);
                assert_eq!(stacks[0].item_count, 10);
                assert_eq!(stacks[1].item_type, ITEM_X);
                assert_eq!(stacks[1].item_count, 10);
            }
            other => panic!("expected OpResult::StoragePull, got {other:?}"),
        }

        // Storage contents reflect the pull.
        assert_eq!(
            universe
                .storage_item_count(factory_types::StorageRef::new(seg_id, storage_id))
                .unwrap(),
            30,
            "50 - 2*10 = 30 should remain",
        );
    }

    /// Stale `StorageIdRef::External` generation on `StoragePull`
    /// surfaces through `validate_op_at_index` (proves the new variant
    /// is in the storage-ref validation arm).
    #[test]
    fn wire_storage_pull_stale_ref_validates() {
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();

        let storage_id = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap()
        .added_storages[0]
            .unwrap()
            .0;
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_storage(storage_id);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let _reused = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(100, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();

        let ops = vec![MutationOp::StoragePull {
            storage: StorageIdRef::existing(storage_id, 0), // stale gen
            max_stacks: 1,
            stack_size: 10,
        }];
        let failures = universe.collect_wire_validation_failures(seg_id, &ops);
        assert_eq!(
            failures.len(),
            1,
            "stale storage gen on StoragePull must be caught"
        );
        match &failures[0] {
            WireValidationError::StaleRef {
                op_index,
                kind,
                error,
            } => {
                assert_eq!(*op_index, 0);
                assert_eq!(*kind, WireRefKind::Storage);
                assert_eq!(
                    *error,
                    WireStaleRefDetail::Mismatch {
                        claimed_generation: 0,
                        current_generation: 1,
                    },
                );
            }
            other => panic!("expected StaleRef, got {:?}", other),
        }
    }

    /// All 5 PR4 storage write op variants round-trip through
    /// `apply_ops_to_batch` to their queued builder methods, land
    /// in `CommitResult.op_results` with the right `OpResult`
    /// variant, and produce the right segment-state mutations.
    /// Validates the executor + apply pipeline for SetSlot, TakeSlot,
    /// MoveStack, SplitStack, PushStacks in one go (per-op surface
    /// is otherwise covered by integration tests in
    /// `client_server_integration.rs::overlay_pr4`).
    #[test]
    fn wire_storage_write_ops_round_trip_emit_op_results() {
        use crate::logistics::{SlotLimitConfig, Stack};
        use crate::utils::builders::SegmentBuilder;
        use crate::world::mutation::OpResult;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        const ITEM_X: factory_types::ItemType = 7;
        const ITEM_Y: factory_types::ItemType = 8;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        let added = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(20, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let (storage_id, gen_) = added.added_storages[0].unwrap();
        let storage_ref = StorageIdRef::existing(storage_id, gen_);

        // PushStacks: seed with two same-type stacks. Predicted
        // OpResult: empty leftover (capacity is 20 slots).
        let push_ops = vec![MutationOp::StoragePushStacks {
            storage: storage_ref,
            stacks: vec![Stack::new(ITEM_X, 30), Stack::new(ITEM_Y, 20)],
        }];
        let push_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &push_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match &push_commit.op_results[0] {
            Some(OpResult::StoragePushStacks(leftover)) => {
                assert!(leftover.is_empty(), "20 slots × ≥30 cap can fit 30+20");
            }
            other => panic!("expected StoragePushStacks, got {other:?}"),
        }

        // SetSlot: place a same-type stack at slot 0 — should overflow
        // back since limit is unlimited (no overflow). Set a different
        // type at slot 5 — should return None (empty slot).
        let set_ops = vec![MutationOp::StorageSetSlot {
            storage: storage_ref,
            index: 5,
            stack: Stack::new(ITEM_Y, 10),
        }];
        let set_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &set_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        assert!(matches!(
            set_commit.op_results[0],
            Some(OpResult::StorageSetSlot(None)),
        ));

        // TakeSlot: take what we just put at slot 5.
        let take_ops = vec![MutationOp::StorageTakeSlot {
            storage: storage_ref,
            index: 5,
        }];
        let take_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &take_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match &take_commit.op_results[0] {
            Some(OpResult::StorageTakeSlot(Some(stack))) => {
                assert_eq!(stack.item_type, ITEM_Y);
                assert_eq!(stack.item_count, 10);
            }
            other => panic!("expected TakeSlot Some, got {other:?}"),
        }

        // MoveStack: slot 0 holds ITEM_X(30), slot 1 is empty (we
        // just took slot 5; slot 1 was filled by the seed push). Move
        // slot 0 → slot 1 — actually slot 1 is occupied by the
        // seed push of ITEM_Y(20), so this is a different-type swap.
        let move_ops = vec![MutationOp::StorageMoveStack {
            storage: storage_ref,
            from: 0,
            to: 1,
        }];
        let move_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &move_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match &move_commit.op_results[0] {
            Some(OpResult::StorageMoveStack(Some(stack))) => {
                // Swap: source ends up holding what was at to.
                assert_eq!(stack.item_type, ITEM_Y);
            }
            other => panic!("expected MoveStack Some(swap), got {other:?}"),
        }

        // SplitStack: slot 1 now holds ITEM_X(30) (post-swap). Split
        // 5 items into empty slot 7. Should succeed with no overflow.
        let split_ops = vec![MutationOp::StorageSplitStack {
            storage: storage_ref,
            from: 1,
            count: 5,
            to: 7,
        }];
        let split_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &split_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        assert!(matches!(
            split_commit.op_results[0],
            Some(OpResult::StorageSplitStack(None)),
        ));
    }

    /// Stale `StorageIdRef::External` generation on each of the 5
    /// PR4 storage write ops surfaces through `validate_op_at_index`
    /// (proves the new variants are in the storage-ref validation
    /// arm). One representative per variant; full apply-time error
    /// matrix is covered by integration tests.
    #[test]
    fn wire_storage_write_ops_stale_ref_validates() {
        use crate::logistics::{SlotLimitConfig, Stack};
        use crate::utils::builders::SegmentBuilder;
        use crate::world::{StorageIdRef, StorageSpec, Universe};
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let seg_id = universe
            .add_segment(
                world,
                SegmentBuilder::new().build_for_world(&universe, world),
            )
            .unwrap();
        // Add → remove → re-add to bump the generation.
        let storage_id = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(10, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap()
        .added_storages[0]
            .unwrap()
            .0;
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_storage(storage_id);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let _reused = {
            let mut batch = SegmentMutationBatch::new();
            let _ = batch.add_storage(StorageSpec::new(10, cfg));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let stale = StorageIdRef::existing(storage_id, 0);
        let cases: Vec<MutationOp> = vec![
            MutationOp::StorageSetSlot {
                storage: stale,
                index: 0,
                stack: Stack::new(1, 1),
            },
            MutationOp::StorageTakeSlot {
                storage: stale,
                index: 0,
            },
            MutationOp::StorageMoveStack {
                storage: stale,
                from: 0,
                to: 1,
            },
            MutationOp::StorageSplitStack {
                storage: stale,
                from: 0,
                count: 1,
                to: 1,
            },
            MutationOp::StoragePushStacks {
                storage: stale,
                stacks: vec![Stack::new(1, 1)],
            },
        ];
        for op in &cases {
            let failures =
                universe.collect_wire_validation_failures(seg_id, std::slice::from_ref(op));
            assert_eq!(
                failures.len(),
                1,
                "stale storage gen on {op:?} must be caught",
            );
            match &failures[0] {
                WireValidationError::StaleRef { kind, .. } => {
                    assert_eq!(*kind, WireRefKind::Storage);
                }
                other => panic!("expected StaleRef, got {other:?}"),
            }
        }
    }

    /// PR5 — wire round-trip for `FactoryBufferPush` + `FactoryBufferPull`
    /// emit `OpResult::FactoryBuffer{Push,Pull}` slots. Combined into one
    /// test (mirroring `wire_storage_write_ops_round_trip_emit_op_results`)
    /// because the two ops naturally compose: push items, then pull them
    /// back; both observe the post-push state in wire order within a
    /// single batch.
    #[test]
    fn wire_factory_buffer_ops_round_trip_emit_op_results() {
        use crate::logistics::{SlotLimitConfig, Stack};
        use crate::utils::builders::{FactoryBuilder, SegmentBuilder};
        use crate::world::mutation::OpResult;
        use crate::world::{FactoryIdRef, Universe};
        use factory_types::{FactoryId, ItemType};
        const ITEM_X: ItemType = 7;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(100));
        // Processor: ITEM_X → ITEM_X (filter ensures only X is accepted).
        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::processor(
                    vec![(ITEM_X, 1)],
                    vec![(ITEM_X, 1)],
                    /*cycle_ticks*/ 5,
                )
                .with_slot_limit_config(cfg),
            )
            .build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, segment).unwrap();
        let factory_id = FactoryId::new(0);
        // External factory ref with current generation 0 (only one
        // factory ever added, so generation is 0).
        let factory_ref = FactoryIdRef::existing(factory_id, 0);

        // Push 4 items into input port 0 — predicted leftover 0.
        let push_ops = vec![MutationOp::FactoryBufferPush {
            factory: factory_ref,
            port: FactoryBufferPort::Input(0),
            stack: Stack::new(ITEM_X, 4),
        }];
        let push_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &push_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match push_commit.op_results[0] {
            Some(OpResult::FactoryBufferPush(leftover)) => {
                assert_eq!(leftover, 0, "all 4 items should fit");
            }
            ref other => panic!("expected FactoryBufferPush, got {other:?}"),
        }

        // Pull 2 items from input port 0 — should return Some(stack of 2).
        let pull_ops = vec![MutationOp::FactoryBufferPull {
            factory: factory_ref,
            port: FactoryBufferPort::Input(0),
            count: 2,
        }];
        let pull_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &pull_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match &pull_commit.op_results[0] {
            Some(OpResult::FactoryBufferPull(Some(stack))) => {
                assert_eq!(stack.item_type, ITEM_X);
                assert_eq!(stack.item_count, 2);
            }
            other => panic!("expected FactoryBufferPull Some, got {other:?}"),
        }

        // Pull-from-empty: drain remaining 2, then pull again to confirm
        // empty buffer surfaces as `Some(OpResult::FactoryBufferPull(None))`
        // (well-formed op, nothing to give).
        let drain_ops = vec![
            MutationOp::FactoryBufferPull {
                factory: factory_ref,
                port: FactoryBufferPort::Input(0),
                count: 2,
            },
            MutationOp::FactoryBufferPull {
                factory: factory_ref,
                port: FactoryBufferPort::Input(0),
                count: 1,
            },
        ];
        let drain_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &drain_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        // First pull drains the last 2; second pull sees empty.
        assert!(matches!(
            drain_commit.op_results[0],
            Some(OpResult::FactoryBufferPull(Some(_))),
        ));
        assert!(matches!(
            drain_commit.op_results[1],
            Some(OpResult::FactoryBufferPull(None)),
        ));
    }

    /// PR5 — stale `FactoryIdRef::External` generation on each of
    /// `FactoryBufferPush` / `FactoryBufferPull` surfaces through
    /// `validate_op_at_index` (proves the new variants are folded
    /// into the factory-ref validation arm).
    #[test]
    fn wire_factory_buffer_ops_stale_ref_validates() {
        use crate::logistics::{SlotLimitConfig, Stack};
        use crate::utils::builders::{FactoryBuilder, SegmentBuilder};
        use crate::world::{FactoryIdRef, Universe};
        use factory_types::{FactoryId, ItemType};
        const ITEM_X: ItemType = 7;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(100));
        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::processor(vec![(ITEM_X, 1)], vec![(ITEM_X, 1)], 5)
                    .with_slot_limit_config(cfg),
            )
            .build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, segment).unwrap();
        // Add → remove → re-add to bump the generation.
        let factory_id = FactoryId::new(0);
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_factory(factory_id);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        // Re-add via the segment mutation surface; we don't care about the new
        // factory's generation, just that the original generation 0 is stale.
        let _reused = {
            let mut batch = SegmentMutationBatch::new();
            batch.add_factory(crate::world::mutation::FactorySpec::simple(
                vec![factory_types::ItemBatch {
                    item_type: ITEM_X,
                    quantity: 1,
                }],
                vec![factory_types::ItemBatch {
                    item_type: ITEM_X,
                    quantity: 1,
                }],
                5,
                1,
                1,
                cfg,
            ));
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let stale = FactoryIdRef::existing(factory_id, 0);
        let cases: Vec<MutationOp> = vec![
            MutationOp::FactoryBufferPush {
                factory: stale,
                port: FactoryBufferPort::Input(0),
                stack: Stack::new(ITEM_X, 1),
            },
            MutationOp::FactoryBufferPull {
                factory: stale,
                port: FactoryBufferPort::Input(0),
                count: 1,
            },
        ];
        for op in &cases {
            let failures =
                universe.collect_wire_validation_failures(seg_id, std::slice::from_ref(op));
            assert_eq!(
                failures.len(),
                1,
                "stale factory gen on {op:?} must be caught",
            );
            match &failures[0] {
                WireValidationError::StaleRef { kind, .. } => {
                    assert_eq!(*kind, WireRefKind::Factory);
                }
                other => panic!("expected StaleRef, got {other:?}"),
            }
        }
    }

    /// PR6 — wire round-trip for `StationSlotAddItems` +
    /// `StationSlotRemoveItems` emit `OpResult::StationSlot{Add,Remove}Items`
    /// slots. Combined into one test (mirroring PR5's
    /// `wire_factory_buffer_ops_round_trip_emit_op_results`) because the
    /// two ops naturally compose: add items, then remove them; both
    /// observe the post-add state in wire order within a single batch.
    #[test]
    fn wire_station_slot_item_ops_round_trip_emit_op_results() {
        use crate::drone::{StationConfig, StationSlotConfig};
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::mutation::{OpResult, StationSpec};
        use crate::world::{StationIdRef, Universe};
        use factory_types::{GlobalPosition, ItemType, PowerNodeRef, StationId, StationSlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let power_node =
            PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
        let _ = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let drone_net = universe.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, segment).unwrap();
        let power_net = universe.network_for_node(power_node).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_drones(2)
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
            });
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = StationId::new(0);
        let station_ref = StationIdRef::existing(station_id, 0);

        // Add 25 items to slot 0 — predicted new count = 25.
        let add_ops = vec![MutationOp::StationSlotAddItems {
            station: station_ref,
            slot: StationSlotId(0),
            quantity: 25,
        }];
        let add_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &add_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match add_commit.op_results[0] {
            Some(OpResult::StationSlotAddItems(new_count)) => assert_eq!(new_count, 25),
            ref other => panic!("expected StationSlotAddItems(25), got {other:?}"),
        }

        // Remove 10 items — should return 10.
        let remove_ops = vec![MutationOp::StationSlotRemoveItems {
            station: station_ref,
            slot: StationSlotId(0),
            quantity: 10,
        }];
        let remove_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &remove_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match remove_commit.op_results[0] {
            Some(OpResult::StationSlotRemoveItems(removed)) => assert_eq!(removed, 10),
            ref other => panic!("expected StationSlotRemoveItems(10), got {other:?}"),
        }

        // Remove-too-many: clamp to current count.
        let drain_ops = vec![MutationOp::StationSlotRemoveItems {
            station: station_ref,
            slot: StationSlotId(0),
            quantity: 999,
        }];
        let drain_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &drain_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match drain_commit.op_results[0] {
            Some(OpResult::StationSlotRemoveItems(removed)) => assert_eq!(removed, 15),
            ref other => panic!("expected StationSlotRemoveItems(15), got {other:?}"),
        }
    }

    /// PR6 — stale `StationIdRef::External` generation on
    /// `StationSlotAddItems` / `StationSlotRemoveItems` surfaces through
    /// `validate_op_at_index` (proves the new variants are folded into
    /// the station-ref validation arm).
    #[test]
    fn wire_station_slot_item_ops_stale_ref_validates() {
        use crate::drone::{StationConfig, StationSlotConfig};
        use crate::logistics::SlotLimitConfig;
        use crate::utils::builders::SegmentBuilder;
        use crate::world::mutation::StationSpec;
        use crate::world::{StationIdRef, Universe};
        use factory_types::{GlobalPosition, ItemType, PowerNodeRef, StationId, StationSlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_types::WorldCoords::default());
        let power_node =
            PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
        let _ = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let drone_net = universe.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = universe.add_segment(world, segment).unwrap();
        let power_net = universe.network_for_node(power_node).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_drones(2)
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
            });
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = StationId::new(0);
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_station(station_id);
            // Remove and re-add the station to bump the generation.
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_drones(2)
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
            });
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let stale = StationIdRef::existing(station_id, 0);
        let cases: Vec<MutationOp> = vec![
            MutationOp::StationSlotAddItems {
                station: stale,
                slot: StationSlotId(0),
                quantity: 1,
            },
            MutationOp::StationSlotRemoveItems {
                station: stale,
                slot: StationSlotId(0),
                quantity: 1,
            },
        ];
        for op in &cases {
            let failures =
                universe.collect_wire_validation_failures(seg_id, std::slice::from_ref(op));
            assert_eq!(
                failures.len(),
                1,
                "stale station gen on {op:?} must be caught",
            );
            match &failures[0] {
                WireValidationError::StaleRef { kind, .. } => {
                    assert_eq!(*kind, WireRefKind::Station);
                }
                other => panic!("expected StaleRef, got {other:?}"),
            }
        }
    }
}
