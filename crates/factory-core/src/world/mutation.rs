//! Runtime modification API for segments.
//!
//! This module provides a batched mutation API for adding and removing nodes and edges
//! from segments at runtime. Changes are queued and applied as a batch on `commit()` —
//! best-effort per-op (every op applies independently; failures are reported
//! per-op, not all-or-nothing).
//!
//! # Usage
//!
//! ```ignore
//! let mut mutation = segment.begin_mutation();
//!
//! // Add new nodes (get pending IDs)
//! let factory = mutation.add_factory(spec);
//! let storage = mutation.add_storage(capacity);
//!
//! // Connect with pending IDs
//! mutation.add_edge(PendingEdgeSpec {
//!     from: BeltEndpointRef::pending_factory(factory, 0),
//!     to: BeltEndpointRef::pending_storage(storage),
//!     belt_length: 1000,
//!     belt_speed: 100,
//! });
//!
//! // Remove existing nodes
//! mutation.remove_factory(old_factory_id);
//!
//! // Apply all queued changes (best-effort per-op)
//! let result = mutation.commit(&registry)?;
//! ```
//!
//! # No-Recipe Factories
//!
//! Factories can be created without a recipe using [`FactorySpec::without_recipe`].
//! These factories remain completely idle until a recipe is set via the mutation API.
//!
//! ```ignore
//! // Create factory without recipe (idle until recipe is set)
//! let mut mutation = segment.begin_mutation();
//! let pending = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 1, 1, config_id));
//! let result = mutation.commit(&registry)?;
//! let factory_id = result.factory(pending).unwrap();
//!
//! // Later, set a recipe to activate the factory
//! let mut mutation = segment.begin_mutation();
//! mutation.set_factory_recipe(factory_id, recipe, ticks_per_cycle);
//! let result = mutation.commit(&registry)?;
//! // result.recipe_changes contains info about allocated buffers
//! ```
//!
//! # Recipe Modification
//!
//! The mutation API supports three recipe operations:
//!
//! - [`SegmentMutationBatch::resize_factory_buffers`] - Resize factory buffers independently
//! - [`SegmentMutationBatch::set_factory_recipe`] - Set or change recipe (requires sufficient buffers)
//! - [`SegmentMutationBatch::clear_factory_recipe`] - Clear recipe, returning factory to idle
//! - [`SegmentMutationBatch::set_factory_recipe_with_buffers`] - Convenience: resize + set recipe
//!
//! Recipe and buffer changes are reported in [`CommitResult::recipe_changes`].

use crate::fluid::{
    FluidConnectionMutationResult, FluidDisconnectionMutationResult, FluidNodeError,
    FluidNodeRemovalResult, PassiveFluidSourceError,
};
use crate::logistics::buffer::{BufferFilter, ConnectionBuffer};
use crate::logistics::{
    Belt, BufferRef, ConnectionBufferId, MultiStack, PortDirection, ReassignResult, RouterPort,
    RouterPortKind, RouterPortSlot, SlotLimitConfigRegistry, Stack, Storage, StorageMode,
};
use crate::port::{CorePort, PortObservable, SlotBankConfig, SlotMode, StructuralEvent};
use crate::production::factory::{
    DisplacedFluid, DisplacedStack, FactoryBufferConfig, FactoryBufferPort,
};
use crate::production::{BufferParams, FactoryConfig, Recipe, RecipeChangeError};
use crate::utils::TombstonedArrays;
use crate::utils::soa_lifecycle::WakeableArrays;
use crate::world::Segment;
use crate::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use crate::world::segment::NO_EDGE;
use factory_types::{
    BeltDistance, BeltGeneration, BeltId, BeltSpeed, CompactEnergy, CompactFluidVolume,
    CompactPower, EntityKind, FactoryGeneration, FactoryId, FluidConsumerId, FluidNetworkId,
    FluidNodeGeneration, FluidNodeId, FluidProducerId, FluidRate, FluidRequirement,
    FluidTankGeneration, FluidTankId, FluidVolume, ItemBatch, NodeId, PassiveFluidSourceGeneration,
    PassiveFluidSourceId, PortId, Power, PowerBufferGeneration, PowerBufferId, PowerNetworkId,
    PowerNodeId, PowerRole, ResearchContribution, RouterGeneration, RouterId, SEGMENT_LOCAL_ID_CAP,
    ScheduledMutationHandle, SlotBankGeneration, SlotBankId, SlotId, SlotLimitConfigId,
    StorageGeneration, StorageId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{HashMap, HashSet};

/// Default output stack size for factory outputs when created via mutation API.
const DEFAULT_OUTPUT_STACK_SIZE: u16 = 10;

// =============================================================================
// Pending ID Types
// =============================================================================

/// Generates an opaque pending-ID newtype: `pub struct $name(u16)` where
/// the inner `u16` is private. External callers cannot fabricate or
/// inspect the position; the only constructions are via the builder
/// (`SegmentMutation::add_factory` etc., which return the typed value)
/// and the in-crate `pub(crate) fn from_position` constructor used by
/// wire-IR remap and inline tests.
///
/// Wire format is identical to a bare `pub u16` field: rkyv
/// archives the field by position regardless of visibility.
macro_rules! pending_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize,
        )]
        pub struct $name(u16);

        impl $name {
            /// Construct from a per-kind position counter. `pub(crate)`:
            /// only the builder, wire-IR remap, and inline `#[cfg(test)]`
            /// modules in factory-core should fabricate pending IDs by
            /// position. External callers capture the value from
            /// `SegmentMutation::add_*` typed returns.
            #[allow(dead_code)] // some kinds construct only via add_* returns
            pub(crate) fn from_position(n: u16) -> Self {
                Self(n)
            }

            /// Per-kind position within the batch. `pub(crate)`: used
            /// by wire-IR remap and inline tests; not part of the
            /// public API.
            #[allow(dead_code)] // wire-IR remap only consumes a few kinds today
            pub(crate) fn position(self) -> u16 {
                self.0
            }
        }
    };
}

pending_id!(
    /// Pending factory ID for a factory that will be created on commit.
    ///
    /// The inner value is the 0-based index into the `AddFactory` ops
    /// within the same mutation batch. Narrow (`u16`) for wire efficiency
    /// — a batch is capped at 65,536 adds of any one kind.
    PendingFactoryId
);

pending_id!(
    /// Pending storage ID for a storage container that will be created on
    /// commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingStorageId
);

pending_id!(
    /// Pending router ID for a router that will be created on commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingRouterId
);

pending_id!(
    /// Pending belt ID for a belt that will be created on commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingBeltId
);

pending_id!(
    /// Pending slot-bank ID for a slot bank that will be created on commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingSlotBankId
);

pending_id!(
    /// Pending power buffer ID for a consumer-agnostic power buffer
    /// that will be created on commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingPowerBufferId
);

pending_id!(
    /// Pending fluid node ID for a fluid node (pipe junction) that will be
    /// created on commit.
    ///
    /// Fluid networks are not directly addressable as pending — they're
    /// implicitly materialized when a node is added or an existing
    /// network is split by disconnect. Clients reference fluid topology
    /// by node, tank, or passive-source handles; the wire carries no
    /// `PendingFluidNetworkId`.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingFluidNodeId
);

pending_id!(
    /// Pending fluid tank ID for a tank that will be created on commit.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingFluidTankId
);

pending_id!(
    /// Pending passive fluid source ID for a source that will be created
    /// on commit.
    ///
    /// Sources allocate unattached — `CommitResult::fluid_source` resolves
    /// the returned handle to a real id in subsequent attach/detach/remove
    /// ops inside the same batch.
    ///
    /// See [`PendingFactoryId`] for sizing rationale.
    PendingPassiveFluidSourceId
);

// =============================================================================
// Entity ID references (existing | pending-in-batch)
// =============================================================================
//
// These enums let wire mutation ops and the runtime builder reference entities
// by either a real (already-assigned) ID or by a pending ID that names an entity
// being created earlier in the same batch. Generated via `id_ref!` so that the
// five kinds stay structurally identical.

/// Declares an `{Kind}IdRef` enum pairing an ABA-validated `Existing { id,
/// generation }` with `Pending(PendingFooId)`, plus `From` impls and a
/// `resolve(&[Option<(FooId, u16)>]) -> Option<FooId>` helper that walks
/// the position-indexed `CommitResult::added_*` slot vec.
///
/// The `generation` field carries the caller's claimed value; wire ingress
/// checks it against the server's per-array sidecar in
/// [`super::wire_ops::validate_wire_ops`]. Runtime callers that don't care
/// about ABA (tests, local builder composition) default to `generation = 0`
/// via `From<$id>` — the pre-pass is skipped on local paths, so that default
/// is only load-bearing when the same mutation crosses the wire.
///
/// Per-op acceptance of the three variants is **not** uniform across the
/// wire surface. The current contract:
///
/// - `External` — accepted by every op that takes a `*IdRef`.
/// - `Pending` — accepted by ops that may follow an in-batch `Add*`
///   (recipe set, connect, ...). The builder's pending→real map resolves
///   them at commit.
/// - `PendingInScheduled` — accepted by non-removal ops only.
///
///   **Removal ops accept `External` only.** The eight Remove* variants
///   in [`super::wire_ops::SegmentOp`] — `RemoveFactory`,
///   `RemoveStorage`, `RemoveRouter`, `RemoveSlotBank`, `RemoveBelt`,
///   `RemoveFluidNode`, `RemoveTank`, `RemovePassiveFluidSource` —
///   target real entities. Cross-batch refs to pending actions belong
///   to cancellation (the `CancelScheduledMutation` wire op), not
///   removal. The cross-batch resolver in `factory-protocol`
///   (`factory_protocol::resolver::resolve_cross_batch_refs`) surfaces
///   any `Remove* { … : PendingInScheduled }` as a per-op
///   `RemovalTargetsPending` failure before the rewrite would have
///   made it indistinguishable from an `External` ref.
macro_rules! id_ref {
    ($(#[$meta:meta])* $ref_name:ident, $id:ty, $pending:ty, $gen:ty) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
        pub enum $ref_name {
            External {
                id: $id,
                /// Generation claimed at ref-creation time, as the
                /// entity-specific newtype (e.g. `FactoryGeneration`). On the
                /// wire path this is checked against the server's per-slot
                /// sidecar (lowered to `u16` at the `validate_*_ref` join via
                /// `raw()`); local runtime paths ignore the field. Archives
                /// byte-identically to a bare `u16`.
                generation: $gen,
            },
            Pending($pending),
            /// References an entity created by an earlier scheduled
            /// batch (cross-batch ref). Resolved at the server's
            /// apply-time pre-pass by projecting the referenced handle's
            /// `SegmentIdMappings` at `op_index` of this entity kind; the pre-pass
            /// rewrites the ref into `External { id, generation }` before
            /// the builder ever sees it. If resolution fails (unknown
            /// handle, handle Failed/cancelled, `op_index` out of range,
            /// kind mismatch) the op surfaces as `UnresolvedHandle` in
            /// `AppliedSegmentMutation::operation_failures`.
            PendingInScheduled {
                /// The handle of the scheduled batch that created the
                /// referenced entity.
                handle: ScheduledMutationHandle,
                /// 0-based index of the referenced entity within the
                /// `Add{Kind}` ops of the referenced batch.
                op_index: u16,
            },
        }

        // No `From<$id>` on the wire ref — forcing callers to supply a
        // generation explicitly via `existing(id, gen)` or the `(id, $gen)`
        // `From` below. If you have a bare `$id` with no tracked
        // generation, your local state is desynced; resync rather than
        // fabricating a ref that `validate_wire_ops` will reject the
        // moment the slot has been reused.

        impl From<($id, $gen)> for $ref_name {
            fn from((id, generation): ($id, $gen)) -> Self {
                Self::External { id, generation }
            }
        }

        impl From<$pending> for $ref_name {
            fn from(id: $pending) -> Self {
                Self::Pending(id)
            }
        }

        impl $ref_name {
            /// Construct an `External` ref with an explicit claimed generation.
            pub fn existing(id: $id, generation: $gen) -> Self {
                Self::External { id, generation }
            }

            /// Construct a `PendingInScheduled` cross-batch reference.
            pub fn pending_in_scheduled(
                handle: ScheduledMutationHandle,
                op_index: u16,
            ) -> Self {
                Self::PendingInScheduled { handle, op_index }
            }

            /// Resolve against the position-indexed `added_*` slots
            /// populated by `commit()`. `slots[N]` is `Some((id, gen))`
            /// for a successful `Add*` at kind-position `N`, `None` for a
            /// failed add.
            ///
            /// Returns `None` when the ref names a pending entity whose
            /// add op failed as a Direct failure or has not been
            /// processed yet. Panics on `PendingInScheduled` — by
            /// invariant, the apply-time pre-pass rewrites cross-batch
            /// refs into `Existing` before `commit()` runs. If this
            /// fires, the pre-pass bypassed a code path.
            pub fn resolve<G>(&self, slots: &[Option<($id, G)>]) -> Option<$id> {
                match self {
                    Self::External { id, .. } => Some(*id),
                    Self::Pending(p) => slots.get(p.0 as usize)?.as_ref().map(|(id, _)| *id),
                    Self::PendingInScheduled { .. } => {
                        panic!(
                            "resolve() on PendingInScheduled — apply-time pre-pass \
                             must rewrite cross-batch refs before commit"
                        );
                    }
                }
            }
        }
    };
}

id_ref!(
    /// Reference to a factory: either an existing one, or a factory being added
    /// earlier in the same mutation batch.
    FactoryIdRef, FactoryId, PendingFactoryId, FactoryGeneration
);

id_ref!(
    /// Reference to a storage: either an existing one, or a storage being added
    /// earlier in the same mutation batch.
    StorageIdRef, StorageId, PendingStorageId, StorageGeneration
);

id_ref!(
    /// Reference to a belt: either an existing one, or a belt being added earlier
    /// in the same mutation batch.
    BeltIdRef, BeltId, PendingBeltId, BeltGeneration
);

id_ref!(
    /// Reference to a slot bank: either an existing one, or a slot bank being added
    /// earlier in the same mutation batch.
    SlotBankIdRef, SlotBankId, PendingSlotBankId, SlotBankGeneration
);

id_ref!(
    /// Reference to a router: either an existing one, or a router being added
    /// earlier in the same mutation batch.
    RouterIdRef, RouterId, PendingRouterId, RouterGeneration
);

id_ref!(
    /// Reference to a fluid node: either an existing one, or a node being
    /// added earlier in the same mutation batch.
    FluidNodeIdRef, FluidNodeId, PendingFluidNodeId, FluidNodeGeneration
);

id_ref!(
    /// Reference to a fluid tank: either an existing one, or a tank being
    /// added earlier in the same mutation batch.
    FluidTankIdRef, FluidTankId, PendingFluidTankId, FluidTankGeneration
);

id_ref!(
    /// Reference to a passive fluid source: either an existing one, or a
    /// source being added earlier in the same mutation batch.
    PassiveFluidSourceIdRef, PassiveFluidSourceId, PendingPassiveFluidSourceId,
    PassiveFluidSourceGeneration
);

id_ref!(
    /// Reference to a consumer-agnostic power buffer: either an
    /// existing one, or a buffer being added earlier in the same mutation
    /// batch.
    PowerBufferIdRef, PowerBufferId, PendingPowerBufferId, PowerBufferGeneration
);

// =============================================================================
// Builder-side ref types (no generation — in-process use only)
// =============================================================================
//
// These mirror the wire `*IdRef` enums but omit the `generation` field.
// `SegmentMutation` methods and internal IR (`PendingOperation`, `RemovalOp`,
// `RecipeOp`, `CategorizedOps`) use these so in-process callers never have
// to fabricate a generation they don't own. Wire ingress converts
// `FactoryIdRef -> BuilderFactoryRef` (and siblings) inside
// `apply_ops_to_mutation`, which runs after `validate_wire_ops` has
// consumed the caller's generation claim — the drop is explicit and safe.
//
// Type invariants:
//   - `From<FooId>` and `From<PendingFooId>` are provided on the builder type
//     (safe: no generation field to default).
//   - `From<FooIdRef> for BuilderFooRef` exists (wire -> builder, lossy).
//   - The reverse direction does NOT exist: a builder ref cannot be
//     promoted into a wire ref silently, because it has no generation.

/// Declares a `Builder{Kind}Ref` enum pairing `Existing($id)` with
/// `Pending($pending)`. Also emits the From impls (bare id, pending id,
/// and wire `$wire` -> builder).
macro_rules! builder_ref {
    ($(#[$meta:meta])* $builder:ident, $wire:ident, $id:ty, $pending:ty) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $builder {
            Existing($id),
            Pending($pending),
        }

        impl From<$id> for $builder {
            fn from(id: $id) -> Self {
                Self::Existing(id)
            }
        }

        impl From<$pending> for $builder {
            fn from(id: $pending) -> Self {
                Self::Pending(id)
            }
        }

        impl From<$wire> for $builder {
            /// Wire -> builder conversion. Drops the generation claim (which
            /// `validate_wire_ops` has already consumed by this point).
            /// Panics on `PendingInScheduled` — the apply-time resolver
            /// pre-pass rewrites cross-batch refs to `External` before
            /// this conversion ever runs.
            fn from(r: $wire) -> Self {
                match r {
                    $wire::External { id, .. } => Self::Existing(id),
                    $wire::Pending(p) => Self::Pending(p),
                    $wire::PendingInScheduled { .. } => {
                        panic!(
                            "From<{wire}> for {builder} saw PendingInScheduled — \
                             the apply-time resolver must rewrite cross-batch \
                             refs before wire->builder conversion.",
                            wire = stringify!($wire),
                            builder = stringify!($builder),
                        );
                    }
                }
            }
        }

        impl $builder {
            /// Resolve against the position-indexed `added_*` slots
            /// populated by `commit()`. See the `id_ref!`-generated
            /// `resolve` for slot semantics. Generic over the slot's
            /// generation type — factory/storage/slot-bank columns carry a
            /// typed `*Generation`; the rest stay `u16`.
            pub fn resolve<G>(&self, slots: &[Option<($id, G)>]) -> Option<$id> {
                match self {
                    Self::Existing(id) => Some(*id),
                    Self::Pending(p) => slots.get(p.0 as usize)?.as_ref().map(|(id, _)| *id),
                }
            }
        }
    };
}

builder_ref!(
    /// Builder-side reference to a factory. Paired with [`FactoryIdRef`] on the wire.
    BuilderFactoryRef, FactoryIdRef, FactoryId, PendingFactoryId
);

builder_ref!(
    /// Builder-side reference to a storage. Paired with [`StorageIdRef`] on the wire.
    BuilderStorageRef, StorageIdRef, StorageId, PendingStorageId
);

builder_ref!(
    /// Builder-side reference to a belt. Paired with [`BeltIdRef`] on the wire.
    BuilderBeltRef, BeltIdRef, BeltId, PendingBeltId
);

builder_ref!(
    /// Builder-side reference to a slot bank. Paired with [`SlotBankIdRef`] on the wire.
    BuilderSlotBankRef, SlotBankIdRef, SlotBankId, PendingSlotBankId
);

builder_ref!(
    /// Builder-side reference to a router. Paired with [`RouterIdRef`] on the wire.
    BuilderRouterRef, RouterIdRef, RouterId, PendingRouterId
);

builder_ref!(
    /// Builder-side reference to a fluid node. Paired with [`FluidNodeIdRef`] on the wire.
    BuilderFluidNodeRef, FluidNodeIdRef, FluidNodeId, PendingFluidNodeId
);

builder_ref!(
    /// Builder-side reference to a fluid tank. Paired with [`FluidTankIdRef`] on the wire.
    BuilderFluidTankRef, FluidTankIdRef, FluidTankId, PendingFluidTankId
);

builder_ref!(
    /// Builder-side reference to a passive fluid source. Paired with
    /// [`PassiveFluidSourceIdRef`] on the wire.
    BuilderPassiveFluidSourceRef, PassiveFluidSourceIdRef, PassiveFluidSourceId,
    PendingPassiveFluidSourceId
);

builder_ref!(
    /// Builder-side reference to a consumer-agnostic power buffer.
    /// Paired with [`PowerBufferIdRef`] on the wire.
    BuilderPowerBufferRef, PowerBufferIdRef, PowerBufferId, PendingPowerBufferId
);

// =============================================================================
// Connection Target Types
// =============================================================================

/// Wire-facing reference to a buffered node (factory, storage, slot).
///
/// The three `Existing*` variants carry a claimed `generation` that
/// [`super::wire_ops::validate_wire_ops`] checks against the server's
/// per-array sidecar at ingress. Builder-side code uses
/// [`BuilderBufferedNodeRef`] (no generation).
///
/// Buffered nodes have pre-allocated connection buffers selected by index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum BufferedNodeRef {
    /// An existing factory in the segment.
    ExistingFactory {
        id: FactoryId,
        generation: FactoryGeneration,
    },
    /// An existing storage container in the segment.
    ExistingStorage {
        id: StorageId,
        generation: StorageGeneration,
    },
    /// An existing slot in the segment.
    ExistingPort {
        id: SlotBankId,
        slot: SlotId,
        generation: SlotBankGeneration,
    },
    /// A factory that will be created by this mutation.
    PendingFactory(PendingFactoryId),
    /// A storage container that will be created by this mutation.
    PendingStorage(PendingStorageId),
    /// A slot on a slot bank that will be created by this mutation.
    PendingPort(PendingSlotBankId, SlotId),
    /// A factory created by an earlier scheduled batch (cross-batch
    /// ref). Apply-time resolver rewrites this into `ExistingFactory
    /// { id, generation }`.
    ScheduledFactory {
        handle: ScheduledMutationHandle,
        op_index: u16,
    },
    /// A storage created by an earlier scheduled batch.
    ScheduledStorage {
        handle: ScheduledMutationHandle,
        op_index: u16,
    },
    /// A slot on a slot bank created by an earlier scheduled batch.
    ScheduledPort {
        handle: ScheduledMutationHandle,
        op_index: u16,
        slot: SlotId,
    },
}

impl BufferedNodeRef {
    /// Construct a wire `ExistingFactory` ref with an explicit generation claim.
    pub fn existing_factory(id: FactoryId, generation: FactoryGeneration) -> Self {
        Self::ExistingFactory { id, generation }
    }

    /// Construct a wire `ExistingStorage` ref with an explicit generation claim.
    pub fn existing_storage(id: StorageId, generation: StorageGeneration) -> Self {
        Self::ExistingStorage { id, generation }
    }

    /// Construct a wire `ExistingPort` ref with an explicit generation claim.
    pub fn existing_port(id: SlotBankId, slot: SlotId, generation: SlotBankGeneration) -> Self {
        Self::ExistingPort {
            id,
            slot,
            generation,
        }
    }
}

impl From<PendingFactoryId> for BufferedNodeRef {
    fn from(id: PendingFactoryId) -> Self {
        BufferedNodeRef::PendingFactory(id)
    }
}

impl From<PendingStorageId> for BufferedNodeRef {
    fn from(id: PendingStorageId) -> Self {
        BufferedNodeRef::PendingStorage(id)
    }
}

/// Connection target specifying both the node and connection-type-specific information.
///
/// Both variants select a pre-allocated buffer:
/// - **Buffered**: Factory, storage, and slot connections select a buffer by index.
/// - **Router**: Router connections specify the port kind (priority vs round-robin);
///   the direction (input/output) is determined by context. Ports are assigned
///   sequentially during commit for pending routers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum ConnectionTarget {
    /// Connect to a buffered node at a specific port index.
    Buffered {
        /// The buffered node to connect to.
        node: BufferedNodeRef,
        /// The port index on the node (selects which buffer to use).
        index: usize,
    },
    /// Connect to a router at the specified port slot (kind + insert position).
    ///
    /// Direction (input/output) is determined by context:
    /// - `from` endpoint = output from the router
    /// - `to` endpoint = input to the router
    Router {
        /// The router to connect to.
        router: RouterIdRef,
        /// Port kind and insert position within that kind's list.
        slot: RouterPortSlot,
    },
}

impl ConnectionTarget {
    /// Create a wire connection target for a factory at the given port index.
    ///
    /// Defaults `generation = 0`. Wire callers with a tracked generation
    /// should construct the struct variant explicitly. Builder callers
    /// should use [`BuilderConnectionTarget::factory`] instead.
    pub fn factory(id: FactoryId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::ExistingFactory {
                id,
                generation: FactoryGeneration::ZERO,
            },
            index,
        }
    }

    /// Create a wire connection target for a storage at the given port
    /// index. Defaults `generation = 0`; see [`ConnectionTarget::factory`].
    pub fn storage(id: StorageId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::ExistingStorage {
                id,
                generation: StorageGeneration::ZERO,
            },
            index,
        }
    }

    /// Create a wire connection target for a router at the given port slot.
    /// Defaults `generation = 0`; see [`ConnectionTarget::factory`].
    pub fn router(id: RouterId, slot: RouterPortSlot) -> Self {
        ConnectionTarget::Router {
            router: RouterIdRef::External {
                id,
                generation: RouterGeneration::ZERO,
            },
            slot,
        }
    }

    /// Create a connection target for a router, appending a round-robin port.
    pub fn router_rr(id: RouterId) -> Self {
        Self::router(id, RouterPortSlot::append(RouterPortKind::RoundRobin))
    }

    /// Create a connection target for a router, appending a priority port.
    pub fn router_priority(id: RouterId) -> Self {
        Self::router(id, RouterPortSlot::append(RouterPortKind::Priority))
    }

    /// Create a connection target for a pending factory at the given port index.
    pub fn pending_factory(id: PendingFactoryId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::PendingFactory(id),
            index,
        }
    }

    /// Create a connection target for a pending storage at the given port index.
    pub fn pending_storage(id: PendingStorageId, index: usize) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::PendingStorage(id),
            index,
        }
    }

    /// Create a wire connection target for an existing slot.
    /// Defaults `generation = 0`; see [`ConnectionTarget::factory`].
    pub fn port(id: SlotBankId, slot: SlotId) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::ExistingPort {
                id,
                slot,
                generation: SlotBankGeneration::ZERO,
            },
            index: 0,
        }
    }

    /// Create a connection target for a pending slot.
    pub fn pending_port(id: PendingSlotBankId, slot: SlotId) -> Self {
        ConnectionTarget::Buffered {
            node: BufferedNodeRef::PendingPort(id, slot),
            index: 0,
        }
    }

    /// Create a connection target for a pending router at the given port slot.
    pub fn pending_router(id: PendingRouterId, slot: RouterPortSlot) -> Self {
        ConnectionTarget::Router {
            router: RouterIdRef::Pending(id),
            slot,
        }
    }
}

// =============================================================================
// Edge Specification
// =============================================================================

/// Specification for a pending edge (belt connection) between any two endpoints.
///
/// Each endpoint can be connected to a buffered node (factory, storage, slot),
/// a router port, or left dangling (unconnected). Router ports are assigned
/// sequentially within each `(router_id, port_kind, direction)` group during commit.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PendingEdgeSpec {
    /// Source endpoint (where items enter the belt).
    pub from: BeltEndpointRef,
    /// Destination endpoint (where items leave the belt).
    pub to: BeltEndpointRef,
    /// Belt length in distance units.
    pub belt_length: BeltDistance,
    /// Belt speed (distance units per tick).
    pub belt_speed: BeltSpeed,
}

// =============================================================================
// Belt Endpoint Types
// =============================================================================

/// Reference to a belt endpoint, which may be connected or dangling.
#[derive(Debug, Clone, Copy, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum BeltEndpointRef {
    /// Connected to a target (buffered node or router).
    Connected(ConnectionTarget),
    /// Unconnected endpoint.
    Dangling,
}

impl BeltEndpointRef {
    /// Creates a connected endpoint targeting a pending factory at the given port index.
    pub fn pending_factory(id: PendingFactoryId, index: usize) -> Self {
        Self::Connected(ConnectionTarget::pending_factory(id, index))
    }

    /// Creates a connected endpoint targeting a pending storage.
    pub fn pending_storage(id: PendingStorageId) -> Self {
        Self::Connected(ConnectionTarget::pending_storage(id, 0))
    }

    /// Creates a connected endpoint targeting an existing factory at the given port index.
    pub fn factory(id: FactoryId, index: usize) -> Self {
        Self::Connected(ConnectionTarget::factory(id, index))
    }

    /// Creates a connected endpoint targeting an existing storage.
    pub fn storage(id: StorageId) -> Self {
        Self::Connected(ConnectionTarget::storage(id, 0))
    }

    /// Creates a connected endpoint targeting a router at the given port slot.
    pub fn router(router: impl Into<RouterIdRef>, slot: RouterPortSlot) -> Self {
        Self::Connected(ConnectionTarget::Router {
            router: router.into(),
            slot,
        })
    }

    /// Creates a connected endpoint targeting a pending router, appending a round-robin port.
    pub fn pending_router_rr(id: PendingRouterId) -> Self {
        Self::Connected(ConnectionTarget::pending_router(
            id,
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        ))
    }

    /// Creates a connected endpoint targeting a pending router, appending a priority port.
    pub fn pending_router_priority(id: PendingRouterId) -> Self {
        Self::Connected(ConnectionTarget::pending_router(
            id,
            RouterPortSlot::append(RouterPortKind::Priority),
        ))
    }

    /// Creates a connected endpoint targeting an existing slot.
    pub fn port(id: SlotBankId, slot: SlotId) -> Self {
        Self::Connected(ConnectionTarget::port(id, slot))
    }

    /// Creates a connected endpoint targeting a pending slot.
    pub fn pending_port(id: PendingSlotBankId, slot: SlotId) -> Self {
        Self::Connected(ConnectionTarget::pending_port(id, slot))
    }
}

// =============================================================================
// Builder-side wrapper types
// =============================================================================
//
// These mirror `BufferedNodeRef`, `ConnectionTarget`, `BeltEndpointRef`, and
// `PendingEdgeSpec` but use the builder-side ref types internally — no
// generation fields anywhere. `SegmentMutation::add_edge` takes the builder
// variant; `apply_ops_to_mutation` converts from the wire spec via the
// `From<Wire>` impls below.
//
// Only the builder variants appear in the internal IR. The wire types
// continue to own the rkyv derives and serve as the wire format.

/// Builder-side reference to a buffered node (factory, storage, slot).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuilderBufferedNodeRef {
    ExistingFactory(FactoryId),
    ExistingStorage(StorageId),
    ExistingPort(SlotBankId, SlotId),
    PendingFactory(PendingFactoryId),
    PendingStorage(PendingStorageId),
    PendingPort(PendingSlotBankId, SlotId),
}

impl From<FactoryId> for BuilderBufferedNodeRef {
    fn from(id: FactoryId) -> Self {
        Self::ExistingFactory(id)
    }
}

impl From<StorageId> for BuilderBufferedNodeRef {
    fn from(id: StorageId) -> Self {
        Self::ExistingStorage(id)
    }
}

impl From<PendingFactoryId> for BuilderBufferedNodeRef {
    fn from(id: PendingFactoryId) -> Self {
        Self::PendingFactory(id)
    }
}

impl From<PendingStorageId> for BuilderBufferedNodeRef {
    fn from(id: PendingStorageId) -> Self {
        Self::PendingStorage(id)
    }
}

impl From<BufferedNodeRef> for BuilderBufferedNodeRef {
    /// Wire -> builder. Drops `generation` claims on the three `Existing*`
    /// variants; `validate_wire_ops` has already consumed them. Panics on
    /// `Scheduled*` variants — the apply-time resolver must rewrite
    /// cross-batch refs to `Existing*` before this conversion runs.
    fn from(r: BufferedNodeRef) -> Self {
        match r {
            BufferedNodeRef::ExistingFactory { id, .. } => Self::ExistingFactory(id),
            BufferedNodeRef::ExistingStorage { id, .. } => Self::ExistingStorage(id),
            BufferedNodeRef::ExistingPort { id, slot, .. } => Self::ExistingPort(id, slot),
            BufferedNodeRef::PendingFactory(p) => Self::PendingFactory(p),
            BufferedNodeRef::PendingStorage(p) => Self::PendingStorage(p),
            BufferedNodeRef::PendingPort(p, slot) => Self::PendingPort(p, slot),
            BufferedNodeRef::ScheduledFactory { .. }
            | BufferedNodeRef::ScheduledStorage { .. }
            | BufferedNodeRef::ScheduledPort { .. } => {
                panic!(
                    "From<BufferedNodeRef> for BuilderBufferedNodeRef saw a \
                     Scheduled* variant — the apply-time resolver must rewrite \
                     cross-batch refs before wire->builder conversion."
                );
            }
        }
    }
}

/// Builder-side connection target (no generation fields).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuilderConnectionTarget {
    Buffered {
        node: BuilderBufferedNodeRef,
        index: usize,
    },
    Router {
        router: BuilderRouterRef,
        slot: RouterPortSlot,
    },
}

impl BuilderConnectionTarget {
    pub fn factory(id: FactoryId, index: usize) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::ExistingFactory(id),
            index,
        }
    }

    pub fn storage(id: StorageId, index: usize) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::ExistingStorage(id),
            index,
        }
    }

    pub fn router(id: RouterId, slot: RouterPortSlot) -> Self {
        Self::Router {
            router: BuilderRouterRef::Existing(id),
            slot,
        }
    }

    pub fn router_rr(id: RouterId) -> Self {
        Self::router(id, RouterPortSlot::append(RouterPortKind::RoundRobin))
    }

    pub fn router_priority(id: RouterId) -> Self {
        Self::router(id, RouterPortSlot::append(RouterPortKind::Priority))
    }

    pub fn pending_factory(id: PendingFactoryId, index: usize) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::PendingFactory(id),
            index,
        }
    }

    pub fn pending_storage(id: PendingStorageId, index: usize) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::PendingStorage(id),
            index,
        }
    }

    pub fn port(id: SlotBankId, slot: SlotId) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::ExistingPort(id, slot),
            index: 0,
        }
    }

    pub fn pending_port(id: PendingSlotBankId, slot: SlotId) -> Self {
        Self::Buffered {
            node: BuilderBufferedNodeRef::PendingPort(id, slot),
            index: 0,
        }
    }

    pub fn pending_router(id: PendingRouterId, slot: RouterPortSlot) -> Self {
        Self::Router {
            router: BuilderRouterRef::Pending(id),
            slot,
        }
    }
}

impl From<ConnectionTarget> for BuilderConnectionTarget {
    fn from(t: ConnectionTarget) -> Self {
        match t {
            ConnectionTarget::Buffered { node, index } => Self::Buffered {
                node: node.into(),
                index,
            },
            ConnectionTarget::Router { router, slot } => Self::Router {
                router: router.into(),
                slot,
            },
        }
    }
}

/// Builder-side belt endpoint ref.
#[derive(Debug, Clone, Copy)]
pub enum BuilderBeltEndpointRef {
    Connected(BuilderConnectionTarget),
    Dangling,
}

impl BuilderBeltEndpointRef {
    pub fn pending_factory(id: PendingFactoryId, index: usize) -> Self {
        Self::Connected(BuilderConnectionTarget::pending_factory(id, index))
    }

    pub fn pending_storage(id: PendingStorageId) -> Self {
        Self::Connected(BuilderConnectionTarget::pending_storage(id, 0))
    }

    pub fn factory(id: FactoryId, index: usize) -> Self {
        Self::Connected(BuilderConnectionTarget::factory(id, index))
    }

    pub fn storage(id: StorageId) -> Self {
        Self::Connected(BuilderConnectionTarget::storage(id, 0))
    }

    pub fn router(router: impl Into<BuilderRouterRef>, slot: RouterPortSlot) -> Self {
        Self::Connected(BuilderConnectionTarget::Router {
            router: router.into(),
            slot,
        })
    }

    pub fn pending_router_rr(id: PendingRouterId) -> Self {
        Self::Connected(BuilderConnectionTarget::pending_router(
            id,
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        ))
    }

    pub fn pending_router_priority(id: PendingRouterId) -> Self {
        Self::Connected(BuilderConnectionTarget::pending_router(
            id,
            RouterPortSlot::append(RouterPortKind::Priority),
        ))
    }

    pub fn port(id: SlotBankId, slot: SlotId) -> Self {
        Self::Connected(BuilderConnectionTarget::port(id, slot))
    }

    pub fn pending_port(id: PendingSlotBankId, slot: SlotId) -> Self {
        Self::Connected(BuilderConnectionTarget::pending_port(id, slot))
    }
}

impl From<BeltEndpointRef> for BuilderBeltEndpointRef {
    fn from(r: BeltEndpointRef) -> Self {
        match r {
            BeltEndpointRef::Connected(t) => Self::Connected(t.into()),
            BeltEndpointRef::Dangling => Self::Dangling,
        }
    }
}

/// Builder-side pending edge spec. Mirrors the wire [`PendingEdgeSpec`] but
/// uses the builder-side endpoint type (no generation fields).
#[derive(Debug, Clone)]
pub struct BuilderPendingEdgeSpec {
    pub from: BuilderBeltEndpointRef,
    pub to: BuilderBeltEndpointRef,
    pub belt_length: BeltDistance,
    pub belt_speed: BeltSpeed,
}

impl From<PendingEdgeSpec> for BuilderPendingEdgeSpec {
    fn from(spec: PendingEdgeSpec) -> Self {
        Self {
            from: spec.from.into(),
            to: spec.to.into(),
            belt_length: spec.belt_length,
            belt_speed: spec.belt_speed,
        }
    }
}

/// Which end of a belt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum BeltEnd {
    /// The front (sink/output) end of the belt.
    Front,
    /// The back (source/input) end of the belt.
    Back,
}

// =============================================================================
// Endpoint Change (for reconnection)
// =============================================================================

/// Describes how a belt endpoint should change during a reconnection.
///
/// Internal to `SegmentMutation`; uses the builder-side target type. Wire
/// callers build `BuilderConnectionTarget` via the `From<ConnectionTarget>`
/// conversion (generation is dropped after `validate_wire_ops` has
/// consumed the claim).
#[derive(Debug, Clone)]
pub enum EndpointChange {
    /// Keep the current endpoint as-is (no change).
    Keep,
    /// Disconnect this endpoint (make it dangling).
    Disconnect,
    /// Connect this endpoint to the specified target.
    Connect(BuilderConnectionTarget),
}

// =============================================================================
// Mutation Errors
// =============================================================================

/// Errors that can occur during segment mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationError {
    /// Referenced factory was not found or has been removed.
    FactoryNotFound(FactoryId),
    /// Referenced storage was not found or has been removed.
    StorageNotFound(StorageId),
    /// Referenced router was not found or has been removed.
    RouterNotFound(RouterId),
    /// Referenced belt was not found or has been removed.
    BeltNotFound(BeltId),
    /// Invalid edge endpoint (pending ID doesn't exist or node type mismatch).
    InvalidEdgeEndpoint { endpoint: BuilderConnectionTarget },
    /// Duplicate connection on the same slot.
    DuplicateConnection { target: BuilderConnectionTarget },
    /// Belt has both endpoints pointing to dead/removed nodes.
    DanglingEdge { belt: BeltId },
    /// Cannot remove node with active connections (use cascade removal).
    NodeHasConnections { node: BuilderBufferedNodeRef },
    /// Cannot extend a belt end that is connected to a node.
    CannotExtendConnectedEnd { belt: BeltId, end: BeltEnd },
    /// Belt end is not dangling (cannot connect an already-connected end).
    BeltEndNotDangling { belt: BeltId, end: BeltEnd },
    /// Belt end is already dangling (cannot disconnect an already-dangling end).
    BeltEndAlreadyDangling { belt: BeltId, end: BeltEnd },
    /// Referenced slot was not found.
    SlotNotFound { bank: SlotBankId, slot: SlotId },
    /// Referenced slot bank was not found (defensive — the commit pipeline
    /// already silent-skips ops on tombstoned slot banks, so this only
    /// surfaces if internal SoA state diverges).
    SlotBankNotFound(SlotBankId),
    /// Reconnection would create a forbidden router-to-router edge.
    RouterToRouterEdge { belt: BeltId },
    /// Shrink amount exceeds belt length.
    ShrinkExceedsBeltLength {
        belt: BeltId,
        amount: BeltDistance,
        length: BeltDistance,
    },
    /// A recipe operation (resize, set, or clear) failed on a factory.
    RecipeOperationFailed {
        factory: FactoryId,
        source: RecipeChangeError,
    },
    /// A storage references a `SlotLimitConfigId` that is not registered.
    InvalidSlotLimitConfigId { config_id: SlotLimitConfigId },
    /// A fluid-node mutation failed (node not found, entities still attached,
    /// etc.). The underlying `FluidNodeError` carries the specific cause.
    FluidNodeOperationFailed { source: FluidNodeError },
    /// Passive fluid source operation (remove / detach) failed. Mirrors
    /// `FluidNodeOperationFailed` but wraps `PassiveFluidSourceError`, which
    /// has its own error taxonomy (`SourceNotFound`, `NotAttached`).
    PassiveFluidSourceOperationFailed { source: PassiveFluidSourceError },
    /// A `RemoveTank { tank: Pending(N) }` referenced a [`PendingFluidTankId`]
    /// whose `AddTank` op failed (or silently skipped) earlier in the same
    /// batch. Surfaced as a [`FailureKind::DependencyFailed`] cascade so the
    /// caller sees the dependency rather than a silent skip.
    ///
    /// Carries a dedicated variant rather than reusing one of the older
    /// dep-failed shapes (`factory_ref_dep_failed` synthesizes
    /// [`Self::InvalidEdgeEndpoint`]; `belt_ref_dep_failed` returns
    /// [`Self::BeltNotFound`] with a sentinel id) — those reuse a
    /// generic error and rely on context to convey the cascade. New code
    /// is preferring this clearer shape.
    FluidTankDependencyFailed { pending: PendingFluidTankId },
    /// A tank / fluid-port connect / passive-source attach referenced a
    /// [`PendingFluidNodeId`] whose `AddFluidNode` op failed earlier in the same
    /// batch. `AddFluidNode` became fallible in the entity-cap workstream
    /// (the fluid-node or singleton-network cap), so a same-batch dependent must
    /// cascade as [`FailureKind::DependencyFailed`] rather than silently skip.
    /// Mirrors [`Self::FluidTankDependencyFailed`].
    FluidNodeDependencyFailed { pending: PendingFluidNodeId },
    /// A slot retype (item-type or mode change) was
    /// submitted on the `Direct` (0-lead) commit path. Slot retypes MUST be
    /// scheduled so they get a reconfiguration lock plus
    /// lead time before the slot's config changes — a 0-lead retype races
    /// in-flight withdraws and orphans the paired deposit.
    /// Resubmit the op through the scheduled-mutation path.
    ReconfigRequiresScheduling { bank: SlotBankId, slot: SlotId },
    /// An add op would mint a segment-local id past
    /// [`SEGMENT_LOCAL_ID_CAP`] for the
    /// named [`EntityKind`] family. Segment-local ids are `u16` with
    /// `u16::MAX` reserved as the `NONE` sentinel, so a family caps at 65,535
    /// live entities per segment; the next mint would collide with the sentinel
    /// and then wrap. Raised **before any mutation** by the `commit_inner` arm
    /// (validate-before-mutate — no partially-applied op), so the segment stays
    /// valid and the rest of the batch continues (per-op, best-effort). For a
    /// multi-mint arm (`AddFactory`, `AddRouter`, `AddEdge`, resize) `kind`
    /// names the **binding** family — the one that ran out of headroom first.
    EntityCapExceeded { kind: EntityKind },
    /// A user-initiated `CompileSegment` op failed apply-time
    /// eligibility validation. Surfaced per-op (best-effort commit) via
    /// `operation_failures` / `OperationFailureInfo.detail`; the rest of the
    /// batch applies. Carries a **compact mirror** of the failure:
    /// the [`CompileRejectionKind`](super::validation::CompileRejectionKind) of
    /// the *first* validation error plus the total error count — the heavy
    /// `Vec<ValidationError>` payload stays off the wire. The client's
    /// read-only pre-submit validator (`WorldRef::can_compile`) returns the full
    /// detail for UI. `DecompileSegment` never fails (decompiling an
    /// already-interpreted segment is a no-op), so there is no decompile twin.
    CompileRejected {
        /// The kind of the first eligibility error.
        first: super::validation::CompileRejectionKind,
        /// Total number of eligibility errors the compile produced.
        error_count: u32,
    },
}

impl std::fmt::Display for MutationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FactoryNotFound(id) => write!(f, "Factory not found: {:?}", id),
            Self::StorageNotFound(id) => write!(f, "Storage not found: {:?}", id),
            Self::RouterNotFound(id) => write!(f, "Router not found: {:?}", id),
            Self::BeltNotFound(id) => write!(f, "Belt not found: {:?}", id),
            Self::InvalidEdgeEndpoint { endpoint } => {
                write!(f, "Invalid edge endpoint {:?}", endpoint)
            }
            Self::DuplicateConnection { target } => {
                write!(f, "Duplicate connection on {:?}", target)
            }
            Self::DanglingEdge { belt } => {
                write!(f, "Edge {:?} has both endpoints dead", belt)
            }
            Self::NodeHasConnections { node } => {
                write!(f, "Cannot remove {:?}: has active connections", node)
            }
            Self::CannotExtendConnectedEnd { belt, end } => {
                write!(
                    f,
                    "Cannot extend {:?} end of belt {:?}: end is connected",
                    end, belt
                )
            }
            Self::SlotNotFound { bank, slot } => {
                write!(f, "Slot not found: bank {:?}, slot {:?}", bank, slot)
            }
            Self::SlotBankNotFound(bank) => {
                write!(f, "SlotBank not found: {:?}", bank)
            }
            Self::BeltEndNotDangling { belt, end } => {
                write!(
                    f,
                    "Cannot connect {:?} end of belt {:?}: end is already connected",
                    end, belt
                )
            }
            Self::BeltEndAlreadyDangling { belt, end } => {
                write!(
                    f,
                    "Cannot disconnect {:?} end of belt {:?}: end is already dangling",
                    end, belt
                )
            }
            Self::RouterToRouterEdge { belt } => {
                write!(
                    f,
                    "Reconnection of belt {:?} would create a router-to-router edge",
                    belt
                )
            }
            Self::ShrinkExceedsBeltLength {
                belt,
                amount,
                length,
            } => {
                write!(
                    f,
                    "Cannot shrink belt {:?} by {} when length is {}",
                    belt, amount, length
                )
            }
            Self::RecipeOperationFailed { factory, source } => {
                write!(
                    f,
                    "Recipe operation failed on factory {:?}: {:?}",
                    factory, source
                )
            }
            Self::InvalidSlotLimitConfigId { config_id } => {
                write!(
                    f,
                    "SlotLimitConfigId {:?} is not registered in the registry",
                    config_id
                )
            }
            Self::FluidNodeOperationFailed { source } => {
                write!(f, "Fluid node operation failed: {}", source)
            }
            Self::PassiveFluidSourceOperationFailed { source } => {
                write!(f, "Passive fluid source operation failed: {}", source)
            }
            Self::FluidTankDependencyFailed { pending } => {
                write!(
                    f,
                    "Fluid tank {:?} unavailable: its AddTank failed earlier in the batch",
                    pending,
                )
            }
            Self::FluidNodeDependencyFailed { pending } => {
                write!(
                    f,
                    "Fluid node {:?} unavailable: its AddFluidNode failed earlier in the batch",
                    pending,
                )
            }
            Self::ReconfigRequiresScheduling { bank, slot } => {
                write!(
                    f,
                    "SlotBank {:?} slot {:?} retype rejected: slot reconfiguration must be \
                     scheduled (reconfiguration lock + lead time), not applied directly",
                    bank, slot
                )
            }
            Self::EntityCapExceeded { kind } => {
                write!(
                    f,
                    "segment entity cap ({}) reached for {:?}: no headroom to mint another id",
                    SEGMENT_LOCAL_ID_CAP, kind
                )
            }
            Self::CompileRejected { first, error_count } => {
                write!(
                    f,
                    "compile rejected: {error_count} eligibility error(s), first: {first:?}"
                )
            }
        }
    }
}

impl std::error::Error for MutationError {}

// =============================================================================
// Entity-cap gate
// =============================================================================

/// Rejects a **single** mint when the container is at
/// [`SEGMENT_LOCAL_ID_CAP`]. `has_capacity` is the container's inherent
/// single-mint check (`live_count < cap` — reuse of a tombstoned slot always
/// keeps room, so this is `true` whenever the free-list is non-empty). Used by
/// the one-id `commit_inner` arms (`AddStorage`, `AddSlotBank`,
/// `AddPowerBuffer`, the belt of `AddEdge`, …).
fn require_capacity(has_capacity: bool, kind: EntityKind) -> Result<(), MutationError> {
    if has_capacity {
        Ok(())
    } else {
        Err(MutationError::EntityCapExceeded { kind })
    }
}

/// Rejects a **multi**-mint arm when the container lacks headroom for `mints`
/// more ids of `kind`. `live_count` is the container's current live
/// (non-tombstoned) row count. Free-list reuse means the available mint
/// capacity is exactly `SEGMENT_LOCAL_ID_CAP - live_count` (each mint either
/// reuses a tombstoned slot or extends the high-water mark), so
/// `live_count + mints <= cap` is the exact gate — and checking it up front
/// keeps the arm atomic (an op that needs 3 buffers with 2 free fails whole,
/// minting nothing). Used by `AddFactory`, `AddRouter`, `AddEdge`, and the
/// recipe resizes.
fn require_capacity_for(
    live_count: usize,
    mints: usize,
    kind: EntityKind,
) -> Result<(), MutationError> {
    if live_count + mints <= SEGMENT_LOCAL_ID_CAP {
        Ok(())
    } else {
        Err(MutationError::EntityCapExceeded { kind })
    }
}

/// Maps a `FluidNodeError` surfaced by a fluid segment helper onto a
/// `MutationError`, **promoting** the entity-cap variant to the top-level
/// [`MutationError::EntityCapExceeded`] so it rides the wire as a
/// structured cap failure (populating `OperationFailureInfo::detail`) rather
/// than being buried inside `FluidNodeOperationFailed`. Every other fluid error
/// stays wrapped. Used by the fluid arms whose mint lives inside a helper that
/// returns `FluidNodeError` (the implicit-node connects).
fn fluid_node_error_to_mutation(source: crate::fluid::FluidNodeError) -> MutationError {
    match source {
        crate::fluid::FluidNodeError::EntityCapExceeded { kind } => {
            MutationError::EntityCapExceeded { kind }
        }
        other => MutationError::FluidNodeOperationFailed { source: other },
    }
}

// =============================================================================
// Apply Context (the 0-lead op-gate)
// =============================================================================

/// In-process commit-path classifier the universal commit choke point
/// ([`SegmentMutationBatch::commit_inner`]) consults to gate slot-retype ops.
///
/// Slot retypes (item-type / mode) MUST be applied through the
/// scheduled-mutation pipeline so they get a
/// reconfiguration lock and lead time before the slot's config changes;
/// a 0-lead `Direct` retype races in-flight withdraws and orphans the paired
/// deposit. The gate rejects retype ops under [`Self::Direct`] and
/// accepts them under [`Self::Scheduled`].
///
/// This is **not** wire/save state — it is an in-process parameter threaded
/// through the commit machinery, never serialized. [`Self::Scheduled`] is set
/// only by the shared scheduled-apply executor
/// (`factory_protocol::apply_wire_segment_batch`, the sole wire executor for
/// both server and client) via the `*_scheduled` commit entry points; every
/// public/test/builder commit entry defaults to [`Self::Direct`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ApplyContext {
    /// The default for every public, test, wrapper, and builder commit entry.
    /// Slot-retype ops are rejected with
    /// [`MutationError::ReconfigRequiresScheduling`].
    #[default]
    Direct,
    /// The scheduled-apply path (set only by the wire executor via the
    /// `*_scheduled` entry points). Slot-retype ops apply normally — the
    /// reconfiguration lock has already drained in-flight withdraws.
    Scheduled,
}

// =============================================================================
// Item Loss Report
// =============================================================================

/// Report of items lost during removal operations.
#[derive(Debug, Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ItemLossReport {
    /// Items lost from removed belts.
    pub belt_items: Vec<(BeltId, Vec<MultiStack>)>,
    /// Items lost from removed storage containers.
    pub storage_items: Vec<(StorageId, Vec<Stack>)>,
    /// Items lost from factory input/output buffers.
    pub factory_buffers: Vec<(FactoryId, Vec<Stack>)>,
    /// Items lost from router connection buffers (e.g. when disconnecting a belt from a router).
    pub router_buffers: Vec<(RouterId, Stack)>,
    /// Items lost from removed slots. Each slot's item count is
    /// paired with its configured item type to form a `Stack`; slots with
    /// `item_type: None` or `item_count: 0` are skipped.
    pub slots: Vec<(SlotBankId, Vec<Stack>)>,
}

impl ItemLossReport {
    /// Returns true if any items were lost.
    pub fn has_losses(&self) -> bool {
        !self.belt_items.is_empty()
            || !self.storage_items.is_empty()
            || !self.factory_buffers.is_empty()
            || !self.router_buffers.is_empty()
            || !self.slots.is_empty()
    }

    /// Returns the total count of items lost.
    pub fn total_item_count(&self) -> u64 {
        let belt_count: u64 = self
            .belt_items
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64 * s.multiplicity as u64)
            .sum();
        let storage_count: u64 = self
            .storage_items
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64)
            .sum();
        let factory_count: u64 = self
            .factory_buffers
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64)
            .sum();
        let router_count: u64 = self
            .router_buffers
            .iter()
            .map(|(_, s)| s.item_count as u64)
            .sum();
        let slot_bank_count: u64 = self
            .slots
            .iter()
            .flat_map(|(_, stacks)| stacks.iter())
            .map(|s| s.item_count as u64)
            .sum();
        belt_count + storage_count + factory_count + router_count + slot_bank_count
    }
}

// =============================================================================
// Recipe Change Info
// =============================================================================

/// Information about a recipe change applied during mutation commit.
#[derive(Debug, Clone)]
pub enum RecipeChangeInfo {
    /// Factory buffers were resized.
    BufferResize {
        factory: FactoryId,
        new_input_buffers: Vec<ConnectionBufferId>,
        new_output_buffers: Vec<ConnectionBufferId>,
        removed_input_buffers: Vec<ConnectionBufferId>,
        removed_output_buffers: Vec<ConnectionBufferId>,
        displaced_inputs: Vec<DisplacedStack>,
        displaced_outputs: Vec<DisplacedStack>,
    },
    /// Fluid buffers were resized.
    FluidBufferResize {
        factory: FactoryId,
        new_consumers: Vec<FluidConsumerId>,
        new_producers: Vec<FluidProducerId>,
        removed_consumers: Vec<FluidConsumerId>,
        removed_producers: Vec<FluidProducerId>,
        displaced_consumers: Vec<DisplacedFluid>,
        displaced_producers: Vec<DisplacedFluid>,
    },
    /// Recipe was set or changed on a factory.
    Set {
        factory: FactoryId,
        displaced_inputs: Vec<DisplacedStack>,
        displaced_outputs: Vec<DisplacedStack>,
        displaced_fluid_inputs: Vec<DisplacedFluid>,
        displaced_fluid_outputs: Vec<DisplacedFluid>,
    },
    /// Recipe was cleared from a factory (buffers preserved, set to reject-all).
    Clear {
        factory: FactoryId,
        displaced: Vec<DisplacedStack>,
    },
}

// =============================================================================
// Belt Modification Result
// =============================================================================

/// The operation performed on a belt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeltModificationOp {
    /// Belt was extended.
    Extended { end: BeltEnd, amount: BeltDistance },
    /// Belt was shrunk.
    Shrunk { end: BeltEnd, amount: BeltDistance },
}

/// Information about a belt modification that was applied.
#[derive(Debug, Clone)]
pub struct BeltModificationInfo {
    /// The belt that was modified.
    pub belt: BeltId,
    /// The operation that was applied.
    pub operation: BeltModificationOp,
    /// Items displaced by the operation (empty for extend operations).
    pub displaced_items: Vec<MultiStack>,
}

// =============================================================================
// Per-op result (synchronous return values for predictable mutations)
// =============================================================================

/// Synchronous return value emitted by a queued op whose immediate-form
/// counterpart returned a value to its caller (e.g. `storage_pull`'s
/// `Vec<MultiStack>`, `factory_buffer_push`'s leftover count). Carried in
/// [`CommitResult::op_results`] at the apply-time op_index, then re-keyed
/// to original wire op_index when populating
/// `AppliedSegmentMutation.op_results` so remote clients see indexes that
/// match the wire batch they broadcast.
///
/// Variants are seeded for every op the render-overlay design plan
/// (see `docs/claude/overlay.md`) calls out as
/// "needs overlay first." Emission paths fill in per-op as the
/// individual queueing PRs land — variants here without a writer arm
/// today are a forward-looking commitment, not dead code.
///
/// This enum lives in `factory-core` so `CommitResult` can carry it;
/// `factory-protocol::mutation` re-exports it for wire consumers.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum OpResult {
    /// `storage_pull` — items pulled from the storage as multi-stacks.
    StoragePull(Vec<MultiStack>),
    /// `storage_set_slot` — displaced or overflow stack from the
    /// existing slot contents.
    StorageSetSlot(Option<Stack>),
    /// `storage_take_slot` — stack removed from the slot, if any.
    StorageTakeSlot(Option<Stack>),
    /// `storage_move_stack` — overflow stack from a same-type merge,
    /// or displaced stack on a swap.
    StorageMoveStack(Option<Stack>),
    /// `storage_split_stack` — overflow stack from a same-type merge
    /// at the destination.
    StorageSplitStack(Option<Stack>),
    /// `storage_push_stacks` — stacks that could not fit.
    StoragePushStacks(Vec<Stack>),
    /// `factory_buffer_push` — count of items that could not fit.
    FactoryBufferPush(u16),
    /// `factory_buffer_pull` — pulled stack, if any.
    FactoryBufferPull(Option<Stack>),
    /// `slot_add_items` — new item count after the add.
    SlotAddItems(u16),
    /// `slot_remove_items` — count of items actually removed.
    SlotRemoveItems(u16),
    /// `drain_power_buffer` — energy actually drained (clamped to the
    /// available charge; `0` for a dead/stale buffer).
    PowerBufferDrain(CompactEnergy),
}

// =============================================================================
// Commit Result
// =============================================================================

/// Result of committing a segment mutation.
///
/// Each `added_*` field is a position-indexed Vec where the index matches
/// `Pending*Id`'s per-kind counter — `added_factories[N]` is the result
/// of the `(N+1)`th `add_factory` call within the batch. `Some((id, gen))`
/// holds the allocated id and the per-slot generation captured at
/// allocation time; `None` represents a failed add (the position survives
/// in the vec so downstream pending refs in the same batch keep their
/// kind-positions stable).
///
/// The `(id, generation)` tuple replaces the prior parallel
/// `factory_id_map` + `factory_generations` HashMap pair: id and
/// generation are populated atomically by every add helper, so fusing
/// them eliminates the cross-map invariant the old shape carried. Wire
/// `SegmentIdMappings` are built by walking these vecs with
/// `iter().enumerate().filter_map(...)`.
#[derive(Debug, Clone, Default)]
pub struct CommitResult {
    /// Per-position results for queued `AddFactory` ops in this batch.
    /// `Some((id, gen))` for each successful add; `None` for failed adds.
    /// Pre-allocated to `pending_factory_count` at commit start. The
    /// generation is the typed `FactoryGeneration` captured at allocation;
    /// `build_id_mappings` lowers it to `u16` at the wire boundary.
    pub added_factories: Vec<Option<(FactoryId, FactoryGeneration)>>,
    /// Per-position results for queued `AddStorage` ops. See
    /// [`Self::added_factories`] for the shape rationale.
    pub added_storages: Vec<Option<(StorageId, StorageGeneration)>>,
    /// Per-position results for queued `AddRouter` ops.
    pub added_routers: Vec<Option<(RouterId, u16)>>,
    /// Per-position results for queued `AddEdge` ops.
    pub added_belts: Vec<Option<(BeltId, u16)>>,
    /// Per-position results for queued `AddSlotBank` ops. The generation is
    /// the typed `SlotBankGeneration` captured at allocation; lowered to
    /// `u16` at the wire boundary.
    pub added_slot_banks: Vec<Option<(SlotBankId, SlotBankGeneration)>>,
    /// Per-position results for queued `AddPowerBuffer` ops. See
    /// [`Self::added_factories`] for the shape rationale.
    pub added_power_buffers: Vec<Option<(PowerBufferId, PowerBufferGeneration)>>,
    /// Per-position results for queued `AddFluidNode` ops. The second tuple
    /// element is the slot's generation (`FluidNodeGeneration` lowered to `u16`)
    /// — `0` for a fresh slot, bumped for a reused (freed-then-readded) slot.
    pub added_fluid_nodes: Vec<Option<(FluidNodeId, u16)>>,
    /// Report of items lost during removal operations.
    pub item_loss: ItemLossReport,
    /// Power generators that went offline during removal.
    /// Each tuple is (network_id, power_output).
    /// The caller (Universe) should call `report_capacity_offline` for each.
    pub power_generators_offline: Vec<(PowerNetworkId, Power)>,
    /// Power consumers that went offline during removal.
    /// Each tuple is (network_id, power_consumption).
    /// The caller (Universe) should call `report_consumer_offline` for each.
    pub power_consumers_offline: Vec<(PowerNetworkId, Power)>,
    /// Consumer-agnostic power buffers removed by this batch,
    /// with the node each was attached to at removal (`NONE` = unattached).
    /// The caller (Universe) drops each buffer's world-side
    /// `node_segment_power_buffers` index entry (displaced charging demand
    /// already rides [`Self::power_consumers_offline`]).
    pub removed_power_buffers: Vec<(PowerBufferId, PowerNodeId)>,
    /// Power generators removed (theoretical capacity to unregister).
    /// Each tuple is (network_id, power_output).
    /// The caller (Universe) should call `unregister_fuel_generator` for each.
    pub power_generators_removed: Vec<(PowerNetworkId, Power)>,
    /// Power consumers removed (theoretical capacity to unregister).
    /// Each tuple is (network_id, power_consumption).
    /// The caller (Universe) should call `unregister_consumer` for each.
    pub power_consumers_removed: Vec<(PowerNetworkId, Power)>,
    /// Fluid consumers that went offline during removal.
    /// Each tuple is (network_id, per_tick_rate_scaled).
    /// The caller (Universe) should call `report_consumption_offline` for each.
    pub fluid_consumers_offline: Vec<(FluidNetworkId, u64)>,
    /// Fluid producers that went offline during removal.
    /// Each tuple is (network_id, per_tick_rate_scaled).
    /// The caller (Universe) should call `report_production_offline` for each.
    pub fluid_producers_offline: Vec<(FluidNetworkId, u64)>,
    /// Implicit pool capacity to remove for detached producer buffers.
    /// Each tuple is (network_id, vpc_as_capacity).
    /// The caller (Universe) should call `remove_tank_capacity` for each.
    pub fluid_producer_capacity_removed: Vec<(FluidNetworkId, FluidVolume)>,
    /// Factories removed that had fluid ports.
    /// Each entry is (factory_id, num_fluid_inputs, num_fluid_outputs).
    /// The caller (Universe) should detach these entities from the fluid node
    /// graph and remove their implicit nodes.
    pub fluid_port_factories_removed: Vec<(FactoryId, u8, u8)>,
    /// Recipe changes applied during this mutation.
    pub recipe_changes: Vec<RecipeChangeInfo>,
    /// Belt modifications applied during this mutation.
    pub belt_modifications: Vec<BeltModificationInfo>,
    /// Factories removed during this mutation (including cascade removals).
    pub removed_factories: Vec<FactoryId>,
    /// Storages removed during this mutation (including cascade removals).
    pub removed_storages: Vec<StorageId>,
    /// Routers removed during this mutation (including cascade removals).
    pub removed_routers: Vec<RouterId>,
    /// Belts removed during this mutation (including cascade removals from
    /// factory/storage/router removal).
    pub removed_belts: Vec<BeltId>,
    /// Slot banks removed during this mutation (including cascade removals).
    pub removed_slot_banks: Vec<SlotBankId>,
    /// Commit-time wake channel. PortObservables
    /// pushed by the per-op apply helpers (`apply_slot_add_items`,
    /// `apply_slot_remove_items`) during the inner commit pass.
    /// One push per apply call, unconditional.
    ///
    /// **Drain**: `factory_drone::SpatialSim::commit_segment_batch_paired`
    /// drains this Vec after its add-mirror loop and wakes the consumer's
    /// spatial index at each observable's port bank.
    ///
    /// **Bare-caller behavior**: bare `Universe::commit_segment_batch` /
    /// `SegmentMutation::commit_default` (test-only, spatial-less)
    /// callers receive the field and ignore it harmlessly — no
    /// `is_awake` to lose. This is the load-bearing reason the
    /// commit-time channel rides `CommitResult` rather than
    /// `Segment.port_observables` — the latter would leak across
    /// bare-commit boundaries and trip the
    /// `SpatialSim::pre_core` sanity-check.
    ///
    /// **Separate from `Segment.port_observables`**: this is the
    /// commit-time half; the tick-time half lives on
    /// `Segment.port_observables` (filled during
    /// `run_closed_tick_core_wave`, drained in `SpatialSim::post_core`).
    /// Same observable type, two different ownership/drain regimes.
    pub port_observables: Vec<PortObservable>,
    /// Generic [`StructuralEvent::PortRemoved`] events for slot banks
    /// tombstoned by this mutation. The caller —
    /// `SpatialSim::commit_segment_batch_paired`'s tail drain via
    /// `Universe::drain_structural_log` — performs, per entry and in
    /// this order, the demander-side `pending_requests` clear then the
    /// universe-level cleanup of the consumer's network
    /// (purging pending demands / dispatches / supplier-cache rows /
    /// in-flight transport agents referencing the tombstoned bank). The
    /// `network_id` is joined spatial-side at consume time from the
    /// consumer's spatial-index `network_id` column (`on_removed` is a no-op
    /// so the column-mirror leaves the stale-but-correct value at the
    /// just-tombstoned slot). See the consumer crate's network-cleanup
    /// routine for the cleanup contract.
    ///
    /// Carrier-clean: the events carry no `network_id` — the consume
    /// runs per-commit (at the tail of `commit_segment_batch_paired`),
    /// so the spatial-side lookup happens before any subsequent commit
    /// can reuse the slot.
    pub structural_removals: Vec<StructuralEvent>,
    /// Slots whose supply-relevant config changed in this batch
    /// — one `(bank, slot)` per `SetItemType` that actually changed
    /// the item type and per `SetMode` that actually changed the mode.
    ///
    /// **Drain**: `factory_drone::SpatialSim::commit_segment_batch_paired`
    /// reads this (from the normalized `Ok` / `Err.partial_result`) and
    /// scrubs the slot's now-stale supplier advertisement from every
    /// consumer-network cache, every per-segment demand-gen cache, and the
    /// committed segment's capacity carriers (the config-change
    /// invalidation rule). Carries no item type: the old item key is
    /// gone post-rewrite, and a `(bank, slot)` retain drops the stale
    /// row whatever its old item was.
    ///
    /// **Channel choice**: rides `CommitResult` rather than the
    /// structural log because the structural log's "bare commits never
    /// push" hygiene is a release-mode invariant while bare slot-config
    /// commits are legal — a bare caller receives this field, has no
    /// spatial state, and ignores it harmlessly.
    /// See `StructuralEvent::PortConfigChanged` (reserved, no producer).
    pub slot_config_changes: Vec<(SlotBankId, SlotId)>,
    /// Fluid nodes removed during this mutation. Each entry pairs the removed
    /// node id with the full `FluidNodeRemovalResult` describing network
    /// splits, resulting-network ids, and affected factories.
    pub removed_fluid_nodes: Vec<(FluidNodeId, FluidNodeRemovalResult)>,
    /// Fluid node connections applied during this mutation. Each entry is
    /// the full connection result (network topology change + affected
    /// factories). Emitted in op order: callers extracting a single-shim
    /// connect can read `fluid_connections[0]`.
    pub fluid_connections: Vec<FluidConnectionMutationResult>,
    /// Fluid node disconnections applied during this mutation. Each entry
    /// is the full disconnection result. Emitted in op order.
    pub fluid_disconnections: Vec<FluidDisconnectionMutationResult>,
    /// Per-position results for queued `AddTank` ops. The second tuple
    /// element is the per-slot generation, which flows into
    /// `SegmentIdMappings.fluid_tanks` for client-side
    /// `FluidTankIdRef::External { id, generation }` construction.
    pub added_fluid_tanks: Vec<Option<(FluidTankId, u16)>>,
    /// Fluid tanks removed during this mutation. Each entry is
    /// `(tank_id, capacity)` — the capacity is the value the direct-path
    /// shim `Universe::remove_tank` returns.
    pub removed_tanks: Vec<(FluidTankId, FluidVolume)>,
    /// Per-position results for queued `AddPassiveFluidSource` ops. The
    /// second tuple element is the per-slot generation, surfaced in
    /// `SegmentIdMappings.fluid_sources` so clients can cite it on subsequent
    /// wire ops that must pass `validate_wire_ops`.
    pub added_fluid_sources: Vec<Option<(PassiveFluidSourceId, u16)>>,
    /// Passive fluid sources removed during this mutation. Each entry is
    /// `(source_id, rate)` — the rate is what `Universe::remove_passive_fluid_source`
    /// returns to direct-path callers.
    pub removed_fluid_sources: Vec<(PassiveFluidSourceId, FluidRate)>,
    /// Factory fluid port connections applied during this mutation. Each
    /// entry is the full `FluidConnectionMutationResult` for the inner node
    /// merge (implicit node connected to junction). Emitted in op order;
    /// the direct-path shims queue a single op and pop the first entry.
    pub fluid_port_connections: Vec<FluidConnectionMutationResult>,
    /// Factory fluid port disconnections applied during this mutation. Each
    /// entry is the implicit-node removal result (network-splits described
    /// by `FluidNodeRemovalResult`). Emitted in op order.
    pub fluid_port_disconnections: Vec<FluidNodeRemovalResult>,
    /// Per-op synchronous return values, indexed by **apply-time
    /// op_index** (i.e. the position in the post-categorize apply
    /// order this commit drove). Pre-allocated to the queued op count
    /// at the top of `commit_inner`. `Some(OpResult::*)` for ops that
    /// emit a sync result; `None` otherwise (or for ops that failed
    /// at apply time — consult [`CommitFailures::failures`] /
    /// `AppliedSegmentMutation.operation_failures` to disambiguate).
    ///
    /// **Wire re-keying contract**:
    /// `apply_wire_segment_batch` re-keys this from apply-time op_index
    /// back to the broadcast `AppliedSegmentMutation.operations` op_index by
    /// walking `original_op_index_for[apply_idx] -> applied[orig]`.
    /// Wire consumers see the original wire op_index space; in-process
    /// callers driving `commit_inner` directly see the apply-time
    /// space (matches `failures` keying).
    pub op_results: Vec<Option<OpResult>>,
}

impl CommitResult {
    /// Looks up the allocated factory ID for a pending ID. Returns `None`
    /// if the corresponding `AddFactory` failed.
    pub fn factory(&self, pending: PendingFactoryId) -> Option<FactoryId> {
        lookup_id(&self.added_factories, pending.0)
    }

    /// Looks up the allocated storage ID for a pending ID.
    pub fn storage(&self, pending: PendingStorageId) -> Option<StorageId> {
        lookup_id(&self.added_storages, pending.0)
    }

    /// Looks up the allocated router ID for a pending ID.
    pub fn router(&self, pending: PendingRouterId) -> Option<RouterId> {
        lookup_id(&self.added_routers, pending.0)
    }

    /// Looks up the allocated belt ID for a pending ID.
    pub fn belt(&self, pending: PendingBeltId) -> Option<BeltId> {
        lookup_id(&self.added_belts, pending.0)
    }

    /// Looks up the allocated slot-bank ID for a pending ID.
    pub fn slot_bank(&self, pending: PendingSlotBankId) -> Option<SlotBankId> {
        lookup_id(&self.added_slot_banks, pending.0)
    }

    /// Looks up the allocated fluid node ID for a pending ID.
    pub fn fluid_node(&self, pending: PendingFluidNodeId) -> Option<FluidNodeId> {
        lookup_id(&self.added_fluid_nodes, pending.0)
    }

    /// Looks up the allocated fluid tank ID for a pending ID.
    pub fn fluid_tank(&self, pending: PendingFluidTankId) -> Option<FluidTankId> {
        lookup_id(&self.added_fluid_tanks, pending.0)
    }

    /// Looks up the allocated passive fluid source ID for a pending ID.
    pub fn fluid_source(
        &self,
        pending: PendingPassiveFluidSourceId,
    ) -> Option<PassiveFluidSourceId> {
        lookup_id(&self.added_fluid_sources, pending.0)
    }
}

fn lookup_id<I: Copy, G>(slots: &[Option<(I, G)>], position: u16) -> Option<I> {
    slots.get(position as usize)?.as_ref().map(|(id, _)| *id)
}

/// Writes `(id, generation)` into `slots[position]`, growing the vec
/// with `None` placeholders if necessary. Used by every `Add*` apply
/// helper to record results at a fixed kind-position so later pending
/// refs in the same batch see consistent positions even when earlier
/// adds fail.
fn set_slot<T>(slots: &mut Vec<Option<T>>, position: u16, value: T) {
    let idx = position as usize;
    if slots.len() <= idx {
        slots.resize_with(idx + 1, || None);
    }
    slots[idx] = Some(value);
}

// =============================================================================
// Compaction Result
// =============================================================================

/// Result of compacting a segment to remove tombstones.
///
/// Contains ID remappings for updating external references.
#[derive(Debug, Clone, Default)]
pub struct CompactionResult {
    /// Mapping from old factory IDs to new factory IDs.
    pub factory_remap: HashMap<FactoryId, FactoryId>,
    /// Mapping from old router IDs to new router IDs.
    pub router_remap: HashMap<RouterId, RouterId>,
    /// Mapping from old belt IDs to new belt IDs.
    pub belt_remap: HashMap<BeltId, BeltId>,
    /// Mapping from old storage IDs to new storage IDs.
    pub storage_remap: HashMap<StorageId, StorageId>,
}

impl CompactionResult {
    /// Returns true if any remapping occurred.
    pub fn has_remaps(&self) -> bool {
        !self.factory_remap.is_empty()
            || !self.router_remap.is_empty()
            || !self.belt_remap.is_empty()
            || !self.storage_remap.is_empty()
    }
}

// =============================================================================
// Specification Types for Adding Entities
// =============================================================================

/// Specification for creating a new factory.
///
/// All fields must be set explicitly — there is no `Default` impl because
/// `slot_limit_config_id` must reference a valid config in the registry.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FactorySpec {
    /// Items consumed per production cycle. None means no recipe (idle factory).
    pub input_requirements: Option<Vec<ItemBatch>>,
    /// Items produced per production cycle. None means no recipe (idle factory).
    pub output_products: Option<Vec<ItemBatch>>,
    /// How this factory interacts with the power network.
    pub power_role: PowerRole,
    /// Power node this factory attaches to.
    /// When the segment is added to the Universe, the factory is automatically
    /// attached to this power node.
    pub power_node_id: Option<PowerNodeId>,
    /// Ticks per production cycle (must be >= 1, u16: max 65535). Ignored if no recipe.
    pub ticks_per_cycle: u16,
    /// Number of input connection slots.
    pub num_inputs: usize,
    /// Number of output connection slots.
    pub num_outputs: usize,
    /// Slot limit config ID for buffer limits (references a config in the registry).
    pub slot_limit_config_id: SlotLimitConfigId,
    /// Output stack size override.
    /// `Some(n)` = local override per buffer; `None` = use global `StackSizeConfig`.
    pub output_stack_size: Option<u32>,
    /// Per-input filters. If None, derive from recipe. If Some, length must match num_inputs.
    pub input_filters: Option<Vec<BufferFilter>>,
    /// Fluid inputs consumed per production cycle.
    pub fluid_inputs: Vec<FluidRequirement>,
    /// Fluid outputs produced per production cycle.
    pub fluid_outputs: Vec<FluidRequirement>,
    /// Research points contributed per cycle completion.
    pub research_contributions: Vec<ResearchContribution>,
}

impl FactorySpec {
    /// Creates a simple factory spec with no power requirements.
    pub fn simple(
        input_requirements: Vec<ItemBatch>,
        output_products: Vec<ItemBatch>,
        ticks_per_cycle: u16,
        num_inputs: usize,
        num_outputs: usize,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> Self {
        Self {
            input_requirements: Some(input_requirements),
            output_products: Some(output_products),
            power_role: PowerRole::None,
            power_node_id: None,
            ticks_per_cycle,
            num_inputs,
            num_outputs,
            slot_limit_config_id,
            output_stack_size: None,
            input_filters: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contributions: Vec::new(),
        }
    }

    /// Creates a factory spec without a recipe (idle factory).
    ///
    /// The factory will not execute until a recipe is set via mutation API.
    /// Power role and connections are preserved for when recipe is set.
    pub fn without_recipe(
        power_role: PowerRole,
        num_inputs: usize,
        num_outputs: usize,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> Self {
        Self {
            input_requirements: None,
            output_products: None,
            power_role,
            power_node_id: None,
            ticks_per_cycle: 1,
            num_inputs,
            num_outputs,
            slot_limit_config_id,
            output_stack_size: None,
            input_filters: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contributions: Vec::new(),
        }
    }

    /// Returns true if this spec creates a factory without a recipe.
    pub fn is_no_recipe(&self) -> bool {
        self.input_requirements.is_none() || self.output_products.is_none()
    }

    /// Sets output stack size override for all output connections.
    /// Use `None` to inherit from global `StackSizeConfig`.
    pub fn with_output_stack_size(mut self, size: u32) -> Self {
        self.output_stack_size = Some(size);
        self
    }

    /// Sets per-input filters.
    pub fn with_input_filters(mut self, filters: Vec<BufferFilter>) -> Self {
        self.input_filters = Some(filters);
        self
    }

    /// Sets power role as producer for power-generating factories.
    pub fn with_power_producer(mut self, power: Power) -> Self {
        self.power_role = PowerRole::producer(power);
        self
    }

    /// Sets power role as consumer for power-consuming factories.
    pub fn with_power_consumer(mut self, power: Power) -> Self {
        self.power_role = PowerRole::consumer(power);
        self
    }

    /// Converts to FactoryConfig for internal use.
    /// `network_id` is always `None` — it is set by Universe during power node attachment.
    pub(crate) fn to_config(&self) -> FactoryConfig {
        use crate::production::factory::Recipe;
        let recipe = match (&self.input_requirements, &self.output_products) {
            (Some(inputs), Some(outputs)) => {
                let mut r = Recipe::new(inputs.clone(), outputs.clone());
                r.research_contributions = self.research_contributions.clone();
                Some(r)
            }
            _ => None,
        };
        FactoryConfig {
            recipe,
            power_role: self.power_role,
            power_node_id: self.power_node_id,
            network_id: None,
            fluid_inputs: self.fluid_inputs.clone(),
            fluid_outputs: self.fluid_outputs.clone(),
        }
    }

    /// Returns the number of recipe input slots (0 if no recipe).
    pub(crate) fn recipe_input_count(&self) -> usize {
        self.input_requirements.as_ref().map_or(0, |v| v.len())
    }

    /// Returns the number of recipe output slots (0 if no recipe).
    pub(crate) fn recipe_output_count(&self) -> usize {
        self.output_products.as_ref().map_or(0, |v| v.len())
    }
}

/// Specification for creating a new storage container.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct StorageSpec {
    /// Maximum total item capacity.
    pub capacity: u32,
    /// Slot limit config ID referencing a config in the registry.
    pub slot_limit_config_id: SlotLimitConfigId,
    /// Output stack size override for belt pulls.
    /// `Some(n)` = local override; `None` = use global `StackSizeConfig`.
    pub output_stack_size: Option<u32>,
    /// Initial contents (default: empty).
    pub initial_contents: Vec<Stack>,
    /// Extraction mode (default: FIFO).
    pub mode: StorageMode,
}

impl StorageSpec {
    /// Creates a new storage specification with no initial contents.
    pub fn new(capacity: u32, slot_limit_config_id: SlotLimitConfigId) -> Self {
        Self {
            capacity,
            slot_limit_config_id,
            output_stack_size: None,
            initial_contents: vec![],
            mode: StorageMode::Fifo,
        }
    }

    /// Creates a storage specification with initial contents.
    pub fn with_contents(
        capacity: u32,
        slot_limit_config_id: SlotLimitConfigId,
        contents: Vec<Stack>,
    ) -> Self {
        Self {
            capacity,
            slot_limit_config_id,
            output_stack_size: None,
            initial_contents: contents,
            mode: StorageMode::Fifo,
        }
    }
}

/// Specification for creating a new router.
///
/// Declares the number of ports per kind. Stack buffers are pre-allocated for each port
/// during commit. Belts connect to router ports via `ConnectionTarget::Router` in
/// `PendingEdgeSpec`, with ports assigned sequentially in edge order.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct RouterSpec {
    /// Number of priority input ports (processed first, in order).
    pub priority_input_count: usize,
    /// Number of round-robin input ports.
    pub rr_input_count: usize,
    /// Number of priority output ports (filled first, in order).
    pub priority_output_count: usize,
    /// Number of round-robin output ports.
    pub rr_output_count: usize,
}

/// Specification for creating a new slot bank via the mutation API.
///
/// Wraps `SlotBankConfig` (the substrate config the closed core reads)
/// with an opaque consumer `seed` (`factory_spatial::TransportSeed`) the
/// core never reads — the seed only rides the `AddSlotBank` wire/save op
/// so a consumer subsystem can mirror per-bank placement + transport
/// state on both lockstep peers. Belt connections to a bank's slots can
/// reference the pending bank via `BeltEndpointRef::pending_port`.
///
/// The paired commit API (`SpatialSim::commit_segment_batch_paired`)
/// pre-extracts the seed into its `add_seeds` before driving core's
/// commit. Core's apply path touches only `spec.config`; `spec.seed` is
/// a pure pass-through (see `docs/claude/closed-core-boundary.md`).
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SlotBankSpec {
    /// Slot-bank configuration (slots, slot-limit-config-id). No energy
    /// fields: trip energy is a segment `PowerBufferArrays`
    /// row the embedder composes (`AddPowerBuffer` + world-tier attach)
    /// and links via the spatial power-source op.
    pub config: SlotBankConfig,
    /// Opaque consumer seed (placement + transport fleet). The closed
    /// core never reads this; it rides the wire/save so a consumer
    /// subsystem can mirror the per-bank state deterministically. The
    /// paired commit pre-extracts it into `add_seeds`.
    pub seed: factory_spatial::TransportSeed,
}

// =============================================================================
// Pending Operations
// =============================================================================

/// A pending operation to be applied on commit.
#[derive(Debug, Clone)]
pub(crate) enum PendingOperation {
    /// Add a new factory.
    AddFactory {
        pending_id: PendingFactoryId,
        spec: FactorySpec,
    },
    /// Add a new storage container.
    AddStorage {
        pending_id: PendingStorageId,
        spec: StorageSpec,
    },
    /// Add a new edge (belt connection).
    AddEdge {
        pending_id: PendingBeltId,
        spec: BuilderPendingEdgeSpec,
    },
    /// Add a new router.
    AddRouter {
        pending_id: PendingRouterId,
        spec: RouterSpec,
    },
    /// Add a new consumer-agnostic power buffer, unattached
    /// (`network_ids = NONE`; node attach is the world-tier
    /// `PowerTopologyOp::AttachPowerBuffer`).
    AddPowerBuffer {
        pending_id: PendingPowerBufferId,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    },
    /// Remove a factory (cascade = remove connected edges).
    RemoveFactory {
        factory: BuilderFactoryRef,
        cascade: bool,
    },
    /// Remove a storage container (cascade = remove connected edges).
    RemoveStorage {
        storage: BuilderStorageRef,
        cascade: bool,
    },
    /// Remove a router (cascade = remove referenced belts).
    RemoveRouter {
        router: BuilderRouterRef,
        cascade: bool,
    },
    /// Remove a slot bank (cascade = remove connected edges across every slot).
    RemoveSlotBank {
        bank: BuilderSlotBankRef,
        cascade: bool,
    },
    /// Remove a belt.
    RemoveBelt { belt: BuilderBeltRef },
    /// Remove a consumer-agnostic power buffer. Displaced charging
    /// demand rides `CommitResult::power_consumers_offline`; the removed id
    /// rides `CommitResult::removed_power_buffers` so the Universe wrapper
    /// can drop the world-side node-index entry.
    RemovePowerBuffer { buffer: BuilderPowerBufferRef },
    /// Best-effort drain of a consumer-agnostic power buffer —
    /// the out-of-band consumer's energy debit (segment `Immediate` lane).
    /// Clamps to available charge; writes the drained amount via
    /// `OpResult::PowerBufferDrain`.
    DrainPowerBuffer {
        buffer: BuilderPowerBufferRef,
        /// Apply-time ABA gate for `Existing` refs stamped by the wire —
        /// `None` for builder-side callers holding a fresh id (and for
        /// `Pending` refs, whose entity is created in this very batch).
        claimed_generation: Option<PowerBufferGeneration>,
        amount: CompactEnergy,
    },
    /// Reconnect a dangling edge to new endpoints.
    ReconnectEdge {
        belt: BuilderBeltRef,
        new_from: EndpointChange,
        new_to: EndpointChange,
    },
    /// Resize factory buffers to target counts.
    ResizeFactoryBuffers {
        factory: BuilderFactoryRef,
        target_inputs: usize,
        target_outputs: usize,
    },
    /// Resize fluid consumer/producer buffers to target counts.
    ResizeFluidBuffers {
        factory: BuilderFactoryRef,
        target_consumers: usize,
        target_producers: usize,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    },
    /// Set or change a recipe on a factory (requires sufficient buffers).
    SetFactoryRecipe {
        factory: BuilderFactoryRef,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Atomic "resize item + fluid buffers, then set recipe" — single
    /// op_index in the queued pending vec, single `op_results` slot. The
    /// wire-form `SegmentOp::SetFactoryRecipeWithBuffers` maps to this.
    /// Apply expansion (3 sub-steps, fail-fast) lives in
    /// `RecipeOp::SetWithBuffers`.
    SetFactoryRecipeWithBuffers {
        factory: BuilderFactoryRef,
        recipe: Recipe,
        ticks_per_cycle: u16,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    },
    /// Clear a factory's recipe (returns it to idle state, preserves buffers).
    ClearFactoryRecipe { factory: BuilderFactoryRef },
    /// Extend a belt from the specified end.
    ExtendBelt {
        belt: BuilderBeltRef,
        end: BeltEnd,
        amount: BeltDistance,
    },
    /// Shrink a belt from the specified end.
    ShrinkBelt {
        belt: BuilderBeltRef,
        end: BeltEnd,
        amount: BeltDistance,
    },
    /// Reassign a router port's kind (Priority ↔ RoundRobin) without disconnecting.
    ReassignRouterPortKind {
        router: BuilderRouterRef,
        belt: BuilderBeltRef,
        target: RouterPortSlot,
    },
    /// Add a new slot bank.
    AddSlotBank {
        pending_id: PendingSlotBankId,
        spec: SlotBankSpec,
    },
    /// Add a fluid node (pipe junction) to the segment. The node is created in
    /// its own singleton network; subsequent `ConnectFluidNodes` ops can merge
    /// it into a larger network.
    AddFluidNode { pending_id: PendingFluidNodeId },
    /// Remove a fluid node. If the node was a bridge the graph splits into
    /// multiple networks; factory buffer network ids and online rates are
    /// transferred during apply. Fails at apply time if any entity is still
    /// attached to the node.
    RemoveFluidNode { node: BuilderFluidNodeRef },
    /// Connect two fluid nodes. If the nodes were in different networks the
    /// networks merge: entities on the absorbed side have their buffer
    /// network ids and online rates transferred, and pool level / capacity
    /// combine on the surviving network. Fails at apply time if the two
    /// networks carry incompatible fluid types.
    ConnectFluidNodes {
        a: BuilderFluidNodeRef,
        b: BuilderFluidNodeRef,
    },
    /// Disconnect two fluid nodes. If the disconnection splits the network,
    /// pool level and capacity are distributed proportionally and entities
    /// on the split-off side have their buffer network ids and online rates
    /// transferred.
    DisconnectFluidNodes {
        a: BuilderFluidNodeRef,
        b: BuilderFluidNodeRef,
    },
    /// Add a fluid tank to a node. The tank contributes its capacity to the
    /// node's enclosing network's pool.
    AddTank {
        pending_id: PendingFluidTankId,
        node: BuilderFluidNodeRef,
        capacity: FluidVolume,
    },
    /// Remove a fluid tank. Its capacity is subtracted from the enclosing
    /// network's pool. Fails at apply time if the tank id doesn't resolve.
    RemoveTank { tank: BuilderFluidTankRef },
    /// Add a passive fluid source with the given production rate. The
    /// source is allocated unattached — a later `AttachPassiveFluidSource`
    /// binds it to a node and starts contributing to the network.
    AddPassiveFluidSource {
        pending_id: PendingPassiveFluidSourceId,
        rate: FluidRate,
    },
    /// Remove a passive fluid source. If attached, the apply helper
    /// detaches it first and subtracts its rate from the enclosing
    /// network.
    RemovePassiveFluidSource {
        source: BuilderPassiveFluidSourceRef,
    },
    /// Attach an existing (unattached) passive fluid source to a node.
    /// The source's rate is added to the node's network's passive
    /// production.
    AttachPassiveFluidSource {
        source: BuilderPassiveFluidSourceRef,
        node: BuilderFluidNodeRef,
    },
    /// Detach a passive fluid source from its current node. The source
    /// stays alive but contributes zero to any network until the next
    /// attach.
    DetachPassiveFluidSource {
        source: BuilderPassiveFluidSourceRef,
    },
    /// Connect a factory's fluid input port to a fluid node. Creates an
    /// implicit fluid node for the buffer, attaches the buffer to the
    /// implicit node's network, then connects the implicit node to the
    /// supplied junction (merging networks). Fails at apply time if the
    /// factory or junction node don't exist, the port index is out of
    /// range, the buffer is already attached, or the fluid types are
    /// incompatible.
    ConnectFluidInput {
        factory: BuilderFactoryRef,
        port: u8,
        node: BuilderFluidNodeRef,
    },
    /// Disconnect a factory's fluid input port. Detaches the buffer and
    /// removes the implicit node that owned it (which may split the
    /// enclosing network if the implicit node was a bridge).
    DisconnectFluidInput {
        factory: BuilderFactoryRef,
        port: u8,
    },
    /// Connect a factory's fluid output port to a fluid node. Mirror of
    /// `ConnectFluidInput` for producer buffers.
    ConnectFluidOutput {
        factory: BuilderFactoryRef,
        port: u8,
        node: BuilderFluidNodeRef,
    },
    /// Disconnect a factory's fluid output port. Mirror of
    /// `DisconnectFluidInput` for producer buffers.
    DisconnectFluidOutput {
        factory: BuilderFactoryRef,
        port: u8,
    },
    /// Set or clear the `item_type` on one slot of a slot bank. Rebuilds the
    /// `BufferFilter` on every connected belt buffer, displacing any
    /// incompatible items into `CommitResult::item_loss.slots`.
    SetSlotItemType {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        item_type: Option<factory_types::ItemType>,
    },
    /// Change one slot's `SlotMode`. When the implied filter changes
    /// (Disabled ↔ Supply/Demand) the connected belt buffers' filters are
    /// rebuilt and any incompatible items are displaced.
    SetSlotMode {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        mode: SlotMode,
    },
    /// Replace the slot bank's `slot_limit_config_id`. Walks every connected
    /// belt buffer and updates each one's stored config id so endpoint
    /// resolution sees the new config. Buffer contents are preserved
    /// (limits resolve at runtime; existing items drain naturally rather
    /// than being silently displaced on swap).
    SetSlotBankLimitConfigId {
        bank: BuilderSlotBankRef,
        config_id: SlotLimitConfigId,
    },
    /// Replace a storage container's `slot_limit_config_id`. Storage
    /// belt-side buffers wire as `BufferRef::Storage` (not as separate
    /// `ConnectionBuffer`s holding a copy of the id), so this op only
    /// updates the field on the `Storage` itself. Buffer contents are
    /// preserved. Unregistered ids fail with
    /// `MutationError::InvalidSlotLimitConfigId`.
    SetStorageSlotLimitConfigId {
        storage: BuilderStorageRef,
        config_id: SlotLimitConfigId,
    },
    /// Set a storage container's extraction mode (FIFO/LIFO). Pure
    /// local field write; silently skipped if the storage is missing
    /// or tombstoned at apply time.
    SetStorageMode {
        storage: BuilderStorageRef,
        mode: StorageMode,
    },
    /// Pull items from a storage as multi-stacks. The pulled stacks land
    /// in [`CommitResult::op_results`] at the op's `op_index` as
    /// `Some(OpResult::StoragePull(...))`. Routes through the queued
    /// pipeline so wire callers and in-process callers share one apply
    /// path and the render-overlay can predict the result before
    /// authoritative apply (see `docs/claude/overlay.md`).
    StoragePull {
        storage: BuilderStorageRef,
        max_stacks: u32,
        stack_size: u16,
    },
    /// Set or merge a stack at a specific slot index in storage.
    /// Returns the displaced stack (different-type swap) or
    /// overflow stack (same-type merge past stack limit) via
    /// `OpResult::StorageSetSlot`. See `StoragePull`
    /// for the queued + overlayed pattern.
    StorageSetSlot {
        storage: BuilderStorageRef,
        index: u32,
        stack: Stack,
    },
    /// Remove and return the stack at a specific slot index.
    /// Returns the taken stack (or `None` if the slot was empty)
    /// via `OpResult::StorageTakeSlot`.
    StorageTakeSlot {
        storage: BuilderStorageRef,
        index: u32,
    },
    /// Move the stack from one slot to another within a storage.
    /// Same-type merges with overflow staying at source;
    /// different-type swaps; empty target is a plain move.
    /// Returns `OpResult::StorageMoveStack` with the stack
    /// remaining at the source slot post-operation.
    StorageMoveStack {
        storage: BuilderStorageRef,
        from: u32,
        to: u32,
    },
    /// Split `count` items from one slot into another. Empty
    /// target receives the split; same-type target merges (with
    /// overflow); different-type target rejects (no-op).
    /// Returns `OpResult::StorageSplitStack` with the merge-overflow
    /// stack (or `None` on success / no-op).
    StorageSplitStack {
        storage: BuilderStorageRef,
        from: u32,
        count: u16,
        to: u32,
    },
    /// Push multiple stacks into storage. Returns the leftover
    /// stacks that didn't fit via `OpResult::StoragePushStacks`.
    StoragePushStacks {
        storage: BuilderStorageRef,
        stacks: Vec<Stack>,
    },
    /// Push a stack into a factory's connection buffer. Wakes the
    /// factory; respects the buffer's item filter. Returns the count
    /// of items that did not fit via `OpResult::FactoryBufferPush`.
    /// See `StoragePull` for the queued + overlayed
    /// pattern.
    FactoryBufferPush {
        factory: BuilderFactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    },
    /// Pull up to `count` items from a factory's connection buffer.
    /// Wakes the factory. Returns the pulled stack (or `None` for an
    /// empty buffer) via `OpResult::FactoryBufferPull`.
    FactoryBufferPull {
        factory: BuilderFactoryRef,
        port: FactoryBufferPort,
        count: u16,
    },
    /// Add items to a slot. Wakes the slot bank so it can
    /// evaluate dispatch opportunities. Returns the new item count via
    /// `OpResult::SlotAddItems`.
    SlotAddItems {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        quantity: u16,
    },
    /// Remove items from a slot. Wakes the slot bank so it can
    /// re-evaluate demand. Returns the count actually removed via
    /// `OpResult::SlotRemoveItems`.
    SlotRemoveItems {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        quantity: u16,
    },
    /// Compile this segment for optimized steady-state execution.
    /// The user-initiated, replicated compile trigger. Applies **strictly last
    /// in its batch** (a trailing category in `categorize_operations`) so it
    /// validates against post-mutation topology; on failure it fails per-op with
    /// [`MutationError::CompileRejected`] (best-effort commit). References no
    /// entity — the enclosing batch's segment is the target — so it carries no
    /// pending-ref and does not participate in the coarse decompile hook's
    /// invalidation decision.
    ///
    /// `sticky`: arm a standing "keep compiled" intent on success (incl. the
    /// already-compiled no-op path). See
    /// [`SegmentMutationBatch::compile_segment`].
    CompileSegment { sticky: bool },
    /// Decompile this segment back to interpreted execution, the
    /// user-initiated one-shot decompile → [`DecompileReason::UserRequested`].
    /// Applies last in its batch (same trailing category); a no-op on an
    /// already-interpreted segment. Like `CompileSegment` it is exempt from the
    /// coarse hook's invalidation decision so its `UserRequested` reason is not
    /// clobbered by the hook's `TopologyChanged`.
    DecompileSegment,
}

// =============================================================================
// Segment Mutation Handle
// =============================================================================

/// Owned, segment-detached queue of mutations to be applied as one batch.
///
/// All "queued" operations from [`SegmentMutation`] (`add_factory`,
/// `add_edge`, `remove_router`, `set_factory_recipe`, etc.) live here.
/// Building a batch holds no segment lock — callers can construct one
/// imperatively with `?` propagation, pass it across function boundaries,
/// inspect it, log it, and finally hand it to
/// `Universe::commit_segment_batch` (or its `ClientView` counterpart) to
/// apply.
///
/// `SegmentMutation` is the internal facade that combines a batch with a
/// `&mut Segment`; it [`Deref`](std::ops::Deref)s to `SegmentMutationBatch` so internal
/// callers (e.g. `factory-core` tests reaching it via
/// `Segment::begin_mutation()`) can invoke queued-op methods through the
/// `&mut SegmentMutation<'_>` handle. Immediate operations
/// (`storage_set_slot`, `factory_buffer_push`, `wake_belt`, etc.) live
/// only on `SegmentMutation` because they need the segment borrow.
pub struct SegmentMutationBatch {
    pending: Vec<PendingOperation>,
    pending_factory_count: u16,
    pending_storage_count: u16,
    pending_router_count: u16,
    pending_belt_count: u16,
    pending_slot_bank_count: u16,
    pending_fluid_node_count: u16,
    pending_fluid_tank_count: u16,
    pending_fluid_source_count: u16,
    pending_power_buffer_count: u16,
}

impl Default for SegmentMutationBatch {
    fn default() -> Self {
        Self::new()
    }
}

/// Handle for batched modifications to a segment.
///
/// Supports two kinds of operations:
///
/// - **Queued operations** (add, remove, reconnect, recipe changes, belt
///   extend/shrink) are buffered and applied as a batch (best-effort per-op) on
///   [`commit`](Self::commit). If dropped without committing, queued changes
///   are discarded. These live on [`SegmentMutationBatch`]; `SegmentMutation`
///   reaches them via [`Deref`](std::ops::Deref), so callers continue to write
///   `m.add_factory(...)` etc.
/// - **Immediate operations** (storage slot manipulation, factory buffer
///   push/pull, slot item changes, coordinate updates) execute
///   directly on the segment and are **not** reversible on drop.
pub struct SegmentMutation<'a> {
    segment: &'a mut Segment,
    batch: SegmentMutationBatch,
}

impl<'a> std::ops::Deref for SegmentMutation<'a> {
    type Target = SegmentMutationBatch;
    fn deref(&self) -> &SegmentMutationBatch {
        &self.batch
    }
}

impl<'a> std::ops::DerefMut for SegmentMutation<'a> {
    fn deref_mut(&mut self) -> &mut SegmentMutationBatch {
        &mut self.batch
    }
}

impl SegmentMutationBatch {
    /// Construct an empty batch.
    pub fn new() -> Self {
        Self {
            pending: Vec::new(),
            pending_factory_count: 0,
            pending_storage_count: 0,
            pending_router_count: 0,
            pending_belt_count: 0,
            pending_slot_bank_count: 0,
            pending_fluid_node_count: 0,
            pending_fluid_tank_count: 0,
            pending_fluid_source_count: 0,
            pending_power_buffer_count: 0,
        }
    }

    /// Number of queued operations in this batch.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// `true` if no operations are queued. Mirrors `Vec::is_empty` on the
    /// underlying queue.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// `true` if every per-kind pending counter is at 0 and no operations
    /// are queued — i.e. this batch hasn't allocated any pending IDs yet.
    /// Equivalent to [`is_empty`] in practice (every counter increment is
    /// paired with a `pending` push), but checks both explicitly for the
    /// wire-IR pending-position contract enforced by
    /// [`super::wire_ops::apply_ops_to_batch`].
    ///
    /// [`is_empty`]: Self::is_empty
    pub(crate) fn is_fresh(&self) -> bool {
        self.pending.is_empty()
            && self.pending_factory_count == 0
            && self.pending_storage_count == 0
            && self.pending_router_count == 0
            && self.pending_belt_count == 0
            && self.pending_slot_bank_count == 0
            && self.pending_fluid_node_count == 0
            && self.pending_fluid_tank_count == 0
            && self.pending_fluid_source_count == 0
            && self.pending_power_buffer_count == 0
    }
}

impl<'a> SegmentMutation<'a> {
    /// Creates a new mutation handle for a segment.
    pub(crate) fn new(segment: &'a mut Segment) -> Self {
        Self {
            segment,
            batch: SegmentMutationBatch::new(),
        }
    }

    /// Construct a `SegmentMutation` from a pre-built `SegmentMutationBatch`
    /// and a segment borrow. Used by `Universe::commit_segment_batch` /
    /// `ClientView::commit_segment_batch` to apply an owned batch built
    /// outside the lock inside the shared commit pipeline.
    /// `pub(in crate::world)` so only the world module's submodules can
    /// call it; external callers go through `commit_segment_batch`.
    pub(in crate::world) fn from_batch(
        segment: &'a mut Segment,
        batch: SegmentMutationBatch,
    ) -> Self {
        Self { segment, batch }
    }

    // =========================================================================
    // Test Support Methods (direct buffer/array access for test setup)
    //
    // These bypass the queued mutation pipeline to seed connection-buffer
    // contents and force wake-tick scheduling. Production callers go
    // through queued ops; these are gated on `#[cfg(test)]` so they're
    // physically absent from non-test builds (no dead-code warning) but
    // still reach inline `#[cfg(test)]` modules and `src/tests/<domain>/`
    // integration tests. External `tests/` crates can't reach these (use
    // the queued-op API or relocate to `src/tests/` per
    // `docs/claude/test-organization.md`).
    // =========================================================================

    /// Pushes items into a connection buffer by raw buffer ID.
    ///
    /// Returns the number of items that could not fit (0 = fully accepted).
    /// Intended for test setup where buffer IDs are known.
    #[cfg(test)]
    pub(crate) fn buffer_inc_item_count(
        &mut self,
        buffer_id: ConnectionBufferId,
        item_type: factory_types::ItemType,
        count: u16,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<u16> {
        let buf = self.segment.connection_buffers.get_mut(buffer_id)?;
        let leftover = match buf {
            ConnectionBuffer::InputItem(b) => {
                let config = registry.get(b.slot_limit_config_id());
                b.inc_item_count(item_type, count, config)
            }
            ConnectionBuffer::OutputItem(b) => {
                let config = registry.get(b.slot_limit_config_id());
                b.inc_item_count(item_type, count, config)
            }
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return None,
        };
        Some(leftover)
    }

    /// Places a stack into a stack buffer by raw buffer ID.
    ///
    /// Returns true if successful. Intended for test setup.
    #[cfg(test)]
    pub(crate) fn buffer_stack_put(&mut self, buffer_id: ConnectionBufferId, stack: Stack) -> bool {
        self.segment
            .connection_buffers
            .stack_buffer_put(buffer_id, stack)
    }

    /// Wakes a belt so it executes on the given tick. The arena `wake`
    /// folds in the cache dirty mark, matching `wake_router`'s contract.
    #[cfg(test)]
    pub(crate) fn wake_belt(&mut self, belt_id: BeltId, tick: factory_types::Ticks) {
        self.segment
            .belt_sleep_arrays
            .wake(belt_id, tick, Some(&mut self.segment.cache_tracking));
    }

    /// Wakes a router so it executes on the given tick. The arena `wake`
    /// folds in the cache dirty mark.
    #[cfg(test)]
    pub(crate) fn wake_router(&mut self, router_id: RouterId, tick: factory_types::Ticks) {
        self.segment
            .router_arrays
            .wake(router_id, tick, Some(&mut self.segment.cache_tracking));
    }

    // =========================================================================
    // Commit / Discard
    // =========================================================================

    /// Discards all pending changes without applying them.
    pub fn discard(self) {
        // Just drop self - pending operations are discarded
    }

    /// Convenience commit using an unlimited slot-limit registry.
    ///
    /// Suitable for tests and examples that only use `SlotLimitConfigId(0)`.
    /// Panics under `--features sanity-check` if the segment contains entities
    /// with other config IDs. Prefer [`Self::commit`] with the real registry in
    /// production code and tests that register custom configs.
    // Result is wide: `CommitResult` on the Ok side already carries ~30
    // Vec fields, so shrinking Err doesn't help the Result's stack
    // footprint — it's dominated by Ok. We rely on NRVO to elide the
    // return copy. Allow the lint at the declaration site so new Err
    // fields would re-open the discussion if they ever landed.
    #[allow(clippy::result_large_err)]
    pub fn commit_default(self) -> Result<CommitResult, CommitFailures> {
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        self.commit(&registry)
    }

    /// Scheduled-apply counterpart of [`Self::commit_default`] —
    /// applies under [`ApplyContext::Scheduled`] so slot retypes
    /// (item-type / mode) are accepted rather than rejected by the op-gate.
    ///
    /// Internal (test-only): the scheduled-mutation seam, not a casually
    /// selectable flag. Production reconfig ops ride the wire (which always
    /// schedules and applies via the real registry); this `with_unlimited`
    /// convenience exists only for `factory-core` inline tests that exercise
    /// retype-apply mechanics directly. `#[cfg(test)]` so it is compiled out of
    /// every production build — no caller (in- or cross-crate) can select
    /// `Scheduled` (a 0-lead retype, bypassing the server lock) through it.
    #[cfg(test)]
    #[allow(clippy::result_large_err)]
    pub(crate) fn commit_default_scheduled(self) -> Result<CommitResult, CommitFailures> {
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        self.commit_with_context(&registry, ApplyContext::Scheduled)
    }

    /// Applies all pending changes.
    ///
    /// The commit walks every op independently. Ops that fail directly
    /// produce a [`FailureKind::Direct`] entry in
    /// [`CommitFailures::failures`]; ops whose pending ref depends on
    /// an earlier failed add produce a [`FailureKind::DependencyFailed`]
    /// cascade. Ops that would succeed are applied regardless of earlier
    /// failures, so the segment reflects everything that committed cleanly.
    ///
    /// Returns:
    /// - `Ok(CommitResult)` if every op applied without error.
    /// - `Err(CommitFailures)` if any op failed. `CommitFailures`
    ///   carries the failure list and the partial [`CommitResult`] for
    ///   the ops that did succeed — use it for diagnostics or to
    ///   construct a client-side inverse-op batch.
    ///
    /// The segment is always left in a valid state after this call, whether
    /// the result is `Ok` or `Err`.
    ///
    /// The `registry` is used to resolve slot-limit configs for initial
    /// storage contents and sanity checking. Use
    /// `universe.slot_limit_registry()` in production, or the registry
    /// used to build the segment in tests.
    ///
    /// **Note on repeated `DependencyFailed` entries**: every op in the
    /// batch that references a failed pending ref emits its own
    /// `DependencyFailed` failure — the batch preserves op-order in
    /// `failures` rather than deduping. A batch like
    /// `AddFactory(bad) + DisconnectFluidInput(pending) + RemoveFactory(pending)`
    /// produces three entries: one `Direct` (AddFactory) and two
    /// `DependencyFailed`. Callers that need a per-ref cascade summary
    /// should dedupe by the root `op_index` themselves.
    // See `commit_default` for the rationale behind the lint allow.
    #[allow(clippy::result_large_err)]
    pub fn commit(
        self,
        registry: &SlotLimitConfigRegistry,
    ) -> Result<CommitResult, CommitFailures> {
        self.commit_with_context(registry, ApplyContext::Direct)
    }

    /// `commit` worker carrying the [`ApplyContext`] the op-gate
    /// consults. [`Self::commit`] passes [`ApplyContext::Direct`]; the
    /// scheduled-apply entry points (`commit_default_scheduled` for tests,
    /// `Universe::commit_segment_batch_paired_internal_scheduled` for the
    /// spatial-paired wire path) pass [`ApplyContext::Scheduled`] so
    /// slot-retype ops are accepted.
    #[allow(clippy::result_large_err)]
    pub(crate) fn commit_with_context(
        self,
        registry: &SlotLimitConfigRegistry,
        context: ApplyContext,
    ) -> Result<CommitResult, CommitFailures> {
        let SegmentMutation { segment, batch } = self;
        // A bare (spatial-less)
        // commit must not carry bank adds or removals: (1) the
        // consumer's spatial index cannot mirror the
        // adds; (2) `SpatialSim::consume_structural` (driven from
        // `commit_segment_batch_paired`'s tail drain) needs the
        // spatial-side per-bank `network_id` lookup for the
        // removals, which
        // requires those index entries to have been seeded.
        // Bank-bearing commits go through
        // `SpatialSim::commit_segment_batch_paired`.
        #[cfg(feature = "sanity-check")]
        debug_assert!(
            batch.slot_bank_adds_iter().next().is_none()
                && batch.slot_bank_removals_iter().next().is_none(),
            "bare SegmentMutation::commit / commit_default / Universe::commit_segment_batch \
             called with bank adds or removals — use \
             SpatialSim::commit_segment_batch_paired so the consumer's spatial index can \
             mirror coordinates/network_id/reservoir. The remove-side reason (spatial-side \
             network_id lookup in SpatialSim::consume_structural) is permanent; the add-side \
             reason (column-mirror seeding) is permanent."
        );
        let (result, failures) = batch.commit_inner(segment, registry, context);
        if failures.is_empty() {
            Ok(result)
        } else {
            Err(CommitFailures {
                failures,
                partial_result: result,
            })
        }
    }

    /// Bypasses the bare-commit bank-op assertion that
    /// [`Self::commit`] enforces. Used by
    /// [`crate::world::Universe::commit_segment_batch_paired_internal`]
    /// (hence `factory_drone::SpatialSim::commit_segment_batch_paired` —
    /// the canonical caller) and by `factory-core` inline tests that
    /// cannot construct a `SpatialSim`.
    ///
    /// **The bare-commit assertion's reasons still apply to this
    /// bypass** — (1) column-mirror seeding for bank adds
    /// (the consumer's spatial-index add needs the spec data);
    /// (2) the consumer's spatial-index `network_id(sid)` lookup at
    /// `SpatialSim::consume_structural` time for bank removes.
    /// This bypass does
    /// NOT seed or update spatial-side state — it relies on callers
    /// to either be `SpatialSim::commit_segment_batch_paired` (the
    /// canonical seeder) or be a spatial-less test (no spatial
    /// consumer to satisfy). **Not for production embedder use.**
    #[allow(clippy::result_large_err)]
    pub fn commit_no_assert(
        self,
        registry: &SlotLimitConfigRegistry,
    ) -> Result<CommitResult, CommitFailures> {
        self.commit_no_assert_with_context(registry, ApplyContext::Direct)
    }

    /// `commit_no_assert` worker carrying the [`ApplyContext`] the
    /// op-gate consults. [`Self::commit_no_assert`] passes
    /// [`ApplyContext::Direct`]; the paired scheduled-apply path
    /// (`Universe::commit_segment_batch_paired_internal_scheduled`, reached
    /// from `factory_drone::SpatialSim::commit_segment_batch_paired_scheduled`)
    /// passes [`ApplyContext::Scheduled`].
    #[allow(clippy::result_large_err)]
    pub(crate) fn commit_no_assert_with_context(
        self,
        registry: &SlotLimitConfigRegistry,
        context: ApplyContext,
    ) -> Result<CommitResult, CommitFailures> {
        let SegmentMutation { segment, batch } = self;
        let (result, failures) = batch.commit_inner(segment, registry, context);
        if failures.is_empty() {
            Ok(result)
        } else {
            Err(CommitFailures {
                failures,
                partial_result: result,
            })
        }
    }

    /// `commit_default` counterpart of [`Self::commit_no_assert`] — an
    /// unlimited slot-limit registry + the bare-commit assertion
    /// bypass. Used by `factory-core` inline tests that queue bank
    /// ops but cannot construct a `factory_drone::SpatialSim`.
    #[allow(clippy::result_large_err)]
    pub fn commit_default_no_assert(self) -> Result<CommitResult, CommitFailures> {
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        self.commit_no_assert(&registry)
    }
}

impl SegmentMutationBatch {
    // === Slot-bank-batch accessors (closed-core boundary) ===
    //
    // These walk `self.pending` immutably (without consuming the batch)
    // so `SpatialSim::commit_segment_batch_paired` can pre-extract the
    // spatial seed data + the bare-`commit` `debug_assert` can detect
    // bank ops. `pending` is the only batch storage — the per-kind
    // decomposition happens later inside `commit_inner` via
    // `categorize_operations`, which walks `pending` in this same order.

    /// Iterates `(PendingSlotBankId, seed)` for each queued bank add, in
    /// input (builder-call) order — `seed` is the opaque
    /// `factory_spatial::TransportSeed` the closed core never reads.
    ///
    /// `SpatialSim::commit_segment_batch_paired`'s add-mirror loop
    /// consumes the seed to mirror per-bank placement + transport state
    /// on the consumer's spatial index; core only passes it through.
    pub fn slot_bank_specs_by_pending_id(
        &self,
    ) -> impl Iterator<Item = (PendingSlotBankId, factory_spatial::TransportSeed)> + '_ {
        self.pending.iter().filter_map(|op| match op {
            PendingOperation::AddSlotBank { pending_id, spec } => Some((*pending_id, spec.seed)),
            _ => None,
        })
    }

    /// Iterates queued bank-add [`PendingSlotBankId`]s in the order
    /// they index `CommitResult.added_slot_banks` — `added_slot_banks[i]`
    /// holds the add whose `PendingSlotBankId.0 == i`, and builder-call
    /// order assigns ids `0, 1, 2, …`, so this is simply that order.
    pub fn slot_bank_pending_ids_in_order(&self) -> impl Iterator<Item = PendingSlotBankId> + '_ {
        self.pending.iter().filter_map(|op| match op {
            PendingOperation::AddSlotBank { pending_id, .. } => Some(*pending_id),
            _ => None,
        })
    }

    /// Iterates the [`BuilderSlotBankRef`] of each queued `RemoveSlotBank`
    /// op, in input order — the paired API pre-snapshots `Existing`-ref
    /// `network_id`s before core's commit tombstones the slots.
    pub fn slot_bank_removals_iter(&self) -> impl Iterator<Item = BuilderSlotBankRef> + '_ {
        self.pending.iter().filter_map(|op| match op {
            PendingOperation::RemoveSlotBank { bank, .. } => Some(*bank),
            _ => None,
        })
    }

    /// Iterates one `()` per queued bank add — for the bare-`commit`
    /// symmetric `debug_assert` (bank-add detection without caring
    /// about the spec contents).
    pub fn slot_bank_adds_iter(&self) -> impl Iterator<Item = ()> + '_ {
        self.pending.iter().filter_map(|op| match op {
            PendingOperation::AddSlotBank { .. } => Some(()),
            _ => None,
        })
    }
}

impl SegmentMutationBatch {
    /// Internal: shared commit pipeline used by [`SegmentMutation::commit`]
    /// (the bare path) and [`SegmentMutation::commit_no_assert`] (the
    /// paired / spatial-less-test path). Consumes `self` (taking
    /// ownership of the queue), applies ops to `segment`, and returns the
    /// `CommitResult` plus per-op failures (empty on full success).
    ///
    /// `context` is the op-gate: under [`ApplyContext::Direct`] a
    /// slot retype op (item-type / mode) is rejected with
    /// [`MutationError::ReconfigRequiresScheduling`] rather than applied —
    /// retypes must go through the scheduled pipeline so they
    /// get a reconfiguration lock + lead time first. Every
    /// other op kind ignores `context`. This is the universal choke point
    /// every commit path funnels through, so the gate closes them all.
    ///
    /// The `apply_removal` slot-bank arm emits a bare
    /// `StructuralEvent::PortRemoved(CorePort)`; the spatial-side
    /// consumer joins `port → network_id` at consume time.
    pub(crate) fn commit_inner(
        self,
        segment: &mut Segment,
        registry: &SlotLimitConfigRegistry,
        context: ApplyContext,
    ) -> (CommitResult, Vec<(usize, OperationFailure)>) {
        let mut result = CommitResult::default();
        // Size every `added_*` slot vec to its pending counter up front so
        // each `set_slot` lands in-place. The counters cap each kind at
        // u16::MAX, so even a saturated batch is at most ~65k slots × 8
        // kinds — well within a single allocation per kind.
        result
            .added_factories
            .resize_with(self.pending_factory_count as usize, || None);
        result
            .added_storages
            .resize_with(self.pending_storage_count as usize, || None);
        result
            .added_routers
            .resize_with(self.pending_router_count as usize, || None);
        result
            .added_belts
            .resize_with(self.pending_belt_count as usize, || None);
        result
            .added_slot_banks
            .resize_with(self.pending_slot_bank_count as usize, || None);
        result
            .added_fluid_nodes
            .resize_with(self.pending_fluid_node_count as usize, || None);
        result
            .added_fluid_tanks
            .resize_with(self.pending_fluid_tank_count as usize, || None);
        result
            .added_fluid_sources
            .resize_with(self.pending_fluid_source_count as usize, || None);
        result
            .added_power_buffers
            .resize_with(self.pending_power_buffer_count as usize, || None);
        // `op_results` parallels `self.pending`: every queued op gets a
        // slot at its apply-time op_index. Apply helpers for ops that
        // emit a sync return value (storage_pull, factory_buffer_*,
        // slot_*_items, etc.) write
        // `Some(OpResult::*)` into their slot. Config-only ops leave
        // `None`; failed ops also leave `None` (consult `failures` to
        // disambiguate).
        result.op_results.resize_with(self.pending.len(), || None);
        let mut failures = Vec::new();

        // Coarse decompile hook: a queued mutation on a compiled
        // segment decompiles before applying — the compiled snapshot captures
        // topology + external-I/O attribution, and add/remove/recipe/edge/
        // power-graph ops can invalidate any of it; recompiling on the next
        // compile() is cheap relative to running with a stale snapshot.
        //
        // EXEMPTION: skip the decompile when the batch consists
        // *exclusively* of the out-of-band-consumer ops
        // `{StoragePull, StoragePushStacks, DrainPowerBuffer}`. These are the
        // best-effort Immediate-lane ops dimensional storage, combat, and
        // construction pickups queue. They are sound to apply against a live
        // compiled segment: `run_compiled` re-reads storage contents +
        // slot-limit configs fresh every tick with runtime pre-checks (a
        // storage edit that breaks a recipe assumption decompiles via
        // `SourceInputDepleted` / `ExitOutputBlocked` with the right reason;
        // the storage ops also poke the depletion horizon through
        // `mark_storage_dirty`), and `DrainPowerBuffer` targets power-buffer
        // state compiled execution never reads. This is what stops an
        // active out-of-band endpoint from thrashing compiled mode.
        //
        // Membership check, no per-op cleverness: ANY non-exempt op — a
        // structural add/remove, a recipe change, or a queued in-place storage
        // edit (`StorageSetSlot` etc.) — decompiles the whole batch. An empty
        // batch never decompiles (`all` is vacuously true). Genuinely in-place
        // methods that never enter `self.pending` bypass this hook entirely
        // and are covered by the same fresh-read argument.
        //
        // The compile-control ops (`CompileSegment` / `DecompileSegment`,
        //) are ALSO exempt here — not because they're harmless like
        // the exempt set, but because they are handled by the trailing compile
        // category below, which owns the compiled↔interpreted transition and
        // its reason. Letting this hook fire for them would clobber a
        // `DecompileSegment`'s `UserRequested` reason with `TopologyChanged`,
        // and would spuriously decompile→recompile an already-compiled segment
        // on a bare `CompileSegment`. A batch that *also* carries a real
        // mutation still decompiles via that mutation — the intended one-shot
        // semantics (mutate-then-recompile: a decompile→recompile pair within
        // the tick, the accepted cosmetic quirk).
        let all_exempt = self.pending.iter().all(|op| {
            matches!(
                op,
                PendingOperation::StoragePull { .. }
                    | PendingOperation::StoragePushStacks { .. }
                    | PendingOperation::DrainPowerBuffer { .. }
                    | PendingOperation::CompileSegment { .. }
                    | PendingOperation::DecompileSegment
            )
        });
        if !all_exempt && segment.is_compiled() {
            segment.decompile(super::compiled_state::DecompileReason::TopologyChanged);
        }

        let ops = categorize_operations(self.pending);
        let mut routers_to_wake: Vec<RouterId> = Vec::new();
        let mut factories_to_wake: Vec<FactoryId> = Vec::new();
        // Track failed pending IDs for dependency propagation. Routers and
        // slot banks became fallible with the entity-cap gate — a
        // cap-failed `AddRouter`/`AddSlotBank` inserts here so a same-batch
        // edge referencing it cascades as `DependencyFailed`.
        let mut failed_factories: HashSet<PendingFactoryId> = HashSet::new();
        let mut failed_storages: HashSet<PendingStorageId> = HashSet::new();
        let mut failed_routers: HashSet<PendingRouterId> = HashSet::new();
        let mut failed_slot_banks: HashSet<PendingSlotBankId> = HashSet::new();
        // `apply_tank_add` populates `result.added_fluid_tanks` on success
        // and is silent on the rare unresolvable-node-ref path. Track both
        // the `Err` and the silent-skip cases so a downstream
        // `RemoveTank { Pending(p) }` surfaces as `DependencyFailed` via
        // `tank_ref_dep_failed` instead of silently returning `Ok(())`.
        let mut failed_fluid_tanks: HashSet<PendingFluidTankId> = HashSet::new();
        // `AddFluidNode` is fallible (node / singleton-network cap). A
        // cap-failed node leaves its pending id unresolved, so a same-batch
        // tank / fluid-port connect / passive-source attach that references it
        // must cascade as `DependencyFailed` (via `fluid_node_ref_dep_failed`)
        // rather than silently skip — the tank arm even has a tripwire
        // `debug_assert!` guarding exactly this. Track the failed nodes here.
        let mut failed_fluid_nodes: HashSet<PendingFluidNodeId> = HashSet::new();

        for (op_index, pending_id, spec) in ops.factory_adds {
            if let Err(e) = add_factory_to_segment(segment, pending_id, spec, registry, &mut result)
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
                failed_factories.insert(pending_id);
            }
        }
        for (op_index, pending_id, spec) in ops.storage_adds {
            if let Err(e) = add_storage_to_segment(segment, pending_id, spec, registry, &mut result)
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
                failed_storages.insert(pending_id);
            }
        }
        for (op_index, pending_id, spec) in ops.slot_bank_adds {
            if let Err(e) = add_slot_bank_to_segment(segment, pending_id, spec, &mut result) {
                push_direct_failure(&mut failures, op_index, e);
                failed_slot_banks.insert(pending_id);
            }
        }
        // Power-buffer adds carry no spec validation (an unattached buffer
        // starts at charge 0 / network NONE); the only failure is the
        // entity-cap gate.
        for (op_index, pending_id, capacity, charge_rate) in ops.power_buffer_adds {
            if !segment.power_buffer_arrays.has_capacity() {
                push_direct_failure(
                    &mut failures,
                    op_index,
                    MutationError::EntityCapExceeded {
                        kind: EntityKind::PowerBuffer,
                    },
                );
                continue;
            }
            let id = segment.power_buffer_arrays.add(capacity, charge_rate);
            let generation = segment
                .power_buffer_arrays
                .generation_of(id)
                .expect("freshly added power buffer has a live generation");
            result.added_power_buffers[pending_id.0 as usize] = Some((id, generation));
        }
        for (op_index, pending_id) in ops.fluid_node_adds {
            // a cap-failed node-add leaves its pending id unresolved.
            // Record it so same-batch dependents (tank / fluid-port connect /
            // passive-source attach) cascade as `DependencyFailed` instead of
            // silently skipping (review C4).
            if let Err(e) = add_fluid_node_to_segment(segment, pending_id, &mut result) {
                push_direct_failure(&mut failures, op_index, e);
                failed_fluid_nodes.insert(pending_id);
            }
        }
        for (op_index, pending_id, node, capacity) in ops.tank_adds {
            // (review C4): `AddFluidNode` is now fallible (node / network
            // cap). If this tank's node ref is a same-batch pending node whose
            // add failed, cascade as `DependencyFailed` — otherwise
            // `apply_tank_add` silently skips (unresolved ref → `Ok(())`) and
            // trips the tripwire below.
            if let Some(dep_error) = fluid_node_ref_dep_failed(&node, &failed_fluid_nodes) {
                push_dep_failure(&mut failures, op_index, dep_error);
                // A downstream `RemoveTank { Pending(p) }` must also cascade.
                failed_fluid_tanks.insert(pending_id);
                continue;
            }
            // `apply_tank_add` returns `Err` only on a Direct failure (e.g.
            // target node doesn't exist) and `Ok(())` otherwise. With the
            // dep-failed cascade above filtering failed pending nodes, a ref
            // that reaches here always resolves, so `apply_tank_add`'s
            // silent-skip arm is unreachable and every successful return
            // populates `result.added_fluid_tanks`. The `debug_assert!` below
            // pins that invariant: a NEW silent-skip path (another fallible
            // dependency) would fire it and force `failed_*` tracking before it
            // can silently drop a tank.
            if let Err(e) = apply_tank_add(segment, pending_id, node, capacity, &mut result) {
                push_direct_failure(&mut failures, op_index, e);
                failed_fluid_tanks.insert(pending_id);
            } else {
                debug_assert!(
                    result.fluid_tank(pending_id).is_some(),
                    "apply_tank_add returned Ok(()) without populating added_fluid_tanks; \
                     a new silent-skip path needs failed_fluid_tanks tracking",
                );
            }
        }
        for (op_index, pending_id, rate) in ops.fluid_source_adds {
            if let Err(e) = apply_passive_fluid_source_add(segment, pending_id, rate, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, source_ref, node_ref) in ops.fluid_source_attaches {
            // (review C4): cascade if the target node's add failed.
            if let Some(dep_error) = fluid_node_ref_dep_failed(&node_ref, &failed_fluid_nodes) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) =
                apply_passive_fluid_source_attach(segment, source_ref, node_ref, &mut result)
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        // See the matching comment in `commit` for the ordering rationale:
        // disconnects run before connects so a same-batch "port move"
        // succeeds, AND both block before `removals` so the cascade
        // doesn't tombstone the factory first. Unlike `recipe_ops` below
        // (which does `dep_failed → resolve+is_valid silent-skip →
        // apply`), the four port-op loops go `dep_failed → apply` with
        // no is_valid skip. Safe today because `removals` runs AFTER
        // these loops, so there's no way for the factory to be
        // tombstoned mid-batch between the dep_failed check and the
        // apply. If a future reorder moves `removals` earlier, add the
        // is_valid skip for symmetry.
        for (op_index, factory, port) in ops.fluid_port_input_disconnects {
            if let Some(dep_error) = factory_ref_dep_failed(&factory, &failed_factories) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) = apply_fluid_port_input_disconnect(segment, factory, port, &mut result) {
                push_direct_failure(&mut failures, op_index, e);
            }
        }
        for (op_index, factory, port) in ops.fluid_port_output_disconnects {
            if let Some(dep_error) = factory_ref_dep_failed(&factory, &failed_factories) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) = apply_fluid_port_output_disconnect(segment, factory, port, &mut result)
            {
                push_direct_failure(&mut failures, op_index, e);
            }
        }
        for (op_index, factory, port, node) in ops.fluid_port_input_connects {
            // (review C4): cascade if EITHER the factory or the junction
            // node's add failed earlier in the batch.
            if let Some(dep_error) = factory_ref_dep_failed(&factory, &failed_factories)
                .or_else(|| fluid_node_ref_dep_failed(&node, &failed_fluid_nodes))
            {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) =
                apply_fluid_port_input_connect(segment, factory, port, node, &mut result)
            {
                push_direct_failure(&mut failures, op_index, e);
            }
        }
        for (op_index, factory, port, node) in ops.fluid_port_output_connects {
            // (review C4): cascade if EITHER the factory or the junction
            // node's add failed earlier in the batch.
            if let Some(dep_error) = factory_ref_dep_failed(&factory, &failed_factories)
                .or_else(|| fluid_node_ref_dep_failed(&node, &failed_fluid_nodes))
            {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) =
                apply_fluid_port_output_connect(segment, factory, port, node, &mut result)
            {
                push_direct_failure(&mut failures, op_index, e);
            }
        }
        for (op_index, pending_id, spec) in ops.router_adds {
            if let Err(e) =
                add_router_to_segment(segment, pending_id, spec, &mut result, &mut routers_to_wake)
            {
                push_direct_failure(&mut failures, op_index, e);
                failed_routers.insert(pending_id);
            }
        }
        // Edge adds with dependency checking
        for (op_index, pending_id, spec) in ops.edge_adds {
            if let Some(dep_error) = endpoint_depends_on_failed(
                &spec.from,
                &failed_factories,
                &failed_storages,
                &failed_routers,
                &failed_slot_banks,
            )
            .or_else(|| {
                endpoint_depends_on_failed(
                    &spec.to,
                    &failed_factories,
                    &failed_storages,
                    &failed_routers,
                    &failed_slot_banks,
                )
            }) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            // Entity-cap gate: one belt row plus any connection buffers
            // the endpoint resolution mints (a slot-bank or a
            // preallocation-exhausted router endpoint mints one; a router with
            // a free preallocated buffer, and factory/storage/dangling
            // endpoints, mint none). Counted read-only from the current state
            // before minting the belt so a cap-short edge mints nothing. A
            // cap-failed edge leaves the belt pending id unresolved, so a
            // same-batch reconnect referencing it skips — identical to the
            // existing add-edge-failure semantics.
            if !segment.belt_sleep_arrays.has_capacity() {
                push_direct_failure(
                    &mut failures,
                    op_index,
                    MutationError::EntityCapExceeded {
                        kind: EntityKind::Belt,
                    },
                );
                continue;
            }
            if let Err(e) = require_capacity_for(
                segment.connection_buffers.alive_count(),
                edge_endpoint_buffer_mints(segment, &spec, &result),
                EntityKind::ConnectionBuffer,
            ) {
                push_direct_failure(&mut failures, op_index, e);
                continue;
            }
            match add_edge_to_segment(
                segment,
                pending_id,
                spec,
                &mut result,
                &mut routers_to_wake,
                &mut factories_to_wake,
            ) {
                Ok(()) => {}
                Err(e) => {
                    // Rollback after add_edge_to_segment failure: the belt
                    // was tombstoned before any cache observed it, so we
                    // pass None — no removed bit needed.
                    segment.belt_sleep_arrays.remove(e.belt_id, None);
                    failures.push((
                        op_index,
                        OperationFailure {
                            error: e.error,
                            kind: FailureKind::Direct,
                        },
                    ));
                }
            }
        }
        for (op_index, recipe_op) in ops.recipe_ops {
            // If the target factory's pending add failed, report a
            // dependency failure so callers see the cascade explicitly
            // (symmetric with edge_adds / reconnects).
            let factory_ref = recipe_op.factory_ref();
            if let Some(dep_error) = factory_ref_dep_failed(&factory_ref, &failed_factories) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            // Silently skip ops on factories that were removed earlier in
            // this same batch — the removal is the user's stated intent.
            let Some(fid) = factory_ref.resolve(&result.added_factories) else {
                continue;
            };
            if !segment.factory_arrays().is_valid(fid) {
                continue;
            }
            if let Err(e) = apply_recipe_op(segment, recipe_op, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        // Slot reconfiguration (item_type / mode / slot_limit_config_id).
        // Runs after edge_adds so newly-wired buffers are visible, after
        // recipe_ops to keep all "config-style" mutations adjacent, and
        // before removals so a cascade can't tombstone the slot bank mid-op.
        // Same dep_failed → resolve+is_valid silent-skip → apply shape
        // recipe_ops uses.
        for (op_index, op) in ops.slot_config_ops {
            let slot_bank_ref = op.slot_bank_ref();
            if let Some(dep_error) = slot_bank_ref_dep_failed(&slot_bank_ref, &failed_slot_banks) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            // Silently skip ops on slot banks removed earlier in the same batch.
            let Some(sid) = slot_bank_ref.resolve(&result.added_slot_banks) else {
                continue;
            };
            if !segment.port_state().slot_banks().is_valid(sid) {
                continue;
            }
            // 0-lead op-gate. A slot retype (item-type / mode) on the
            // `Direct` commit path is rejected: retypes must go through the
            // scheduled pipeline so they get a
            // reconfiguration lock + lead time before the slot's config
            // changes — a 0-lead retype races in-flight withdraws and orphans
            // the paired deposit. `SetSlotLimitConfigId` is not a
            // retype (`retype_slot()` is `None`) and applies under either
            // context. The wire / scheduled-apply path passes
            // `ApplyContext::Scheduled` (via the `*_scheduled` commit entries),
            // bypassing this gate.
            if context == ApplyContext::Direct
                && let Some(slot) = op.retype_slot()
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: MutationError::ReconfigRequiresScheduling { bank: sid, slot },
                        kind: FailureKind::Direct,
                    },
                ));
                continue;
            }
            if let Err(e) = apply_slot_config_op(segment, sid, op, registry, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        // Storage slot reconfiguration (slot_limit_config_id, mode).
        // Same dep_failed → resolve+is_valid silent-skip → apply shape
        // as the slot-bank counterpart above.
        for (op_index, storage_op) in ops.storage_slot_ops {
            let storage_ref = storage_op.storage_ref();
            if let Some(dep_error) = storage_ref_dep_failed(&storage_ref, &failed_storages) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            let Some(sid) = storage_ref.resolve(&result.added_storages) else {
                continue;
            };
            if !segment.storage_arrays().is_valid(sid) {
                continue;
            }
            let apply_result = match storage_op {
                StorageSlotOp::SetLimitConfig(_, config_id) => {
                    apply_storage_slot_limit_config_id(segment, sid, config_id, registry)
                }
                StorageSlotOp::SetMode(_, mode) => apply_storage_mode(segment, sid, mode),
            };
            if let Err(e) = apply_result {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        // There is no transport-count op bin here — the consumer's
        // transport-count op is a consumer-crate spatial segment op, not a
        // core `PendingOperation`. The consumer's wire pipeline drives its
        // apply directly; no `PendingOperation` for it lands here.
        // Storage item ops (pull + 5 write ops). Apply in
        // **wire order** within the bin — categorize_operations
        // pushed them in op_index order, so the natural iteration
        // preserves wire ordering. Unlike kind-grouped loops above
        // this one bin handles all 6 op kinds, dispatching by
        // `StorageItemOp` enum variant. The dep_failed → resolve →
        // is_valid silent-skip shape mirrors the slot-config loops.
        // See `StorageItemOp` doc for why these ops are wire-ordered
        // rather than kind-ordered.
        for (op_index, storage_op) in ops.storage_item_ops {
            if let Some(dep_error) =
                storage_ref_dep_failed(storage_op.storage_ref(), &failed_storages)
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            let Some(sid) = storage_op.storage_ref().resolve(&result.added_storages) else {
                continue;
            };
            if !segment.storage_arrays().is_valid(sid) {
                continue;
            }
            match storage_op {
                StorageItemOp::Pull {
                    max_stacks,
                    stack_size,
                    ..
                } => {
                    apply_storage_pull(segment, sid, max_stacks, stack_size, op_index, &mut result);
                }
                StorageItemOp::SetSlot { index, stack, .. } => {
                    apply_storage_set_slot(
                        segment,
                        sid,
                        index,
                        stack,
                        registry,
                        op_index,
                        &mut result,
                    );
                }
                StorageItemOp::TakeSlot { index, .. } => {
                    apply_storage_take_slot(segment, sid, index, op_index, &mut result);
                }
                StorageItemOp::MoveStack { from, to, .. } => {
                    apply_storage_move_stack(
                        segment,
                        sid,
                        from,
                        to,
                        registry,
                        op_index,
                        &mut result,
                    );
                }
                StorageItemOp::SplitStack {
                    from, count, to, ..
                } => {
                    apply_storage_split_stack(
                        segment,
                        sid,
                        from,
                        count,
                        to,
                        registry,
                        op_index,
                        &mut result,
                    );
                }
                StorageItemOp::PushStacks { stacks, .. } => {
                    apply_storage_push_stacks(
                        segment,
                        sid,
                        &stacks,
                        registry,
                        op_index,
                        &mut result,
                    );
                }
            }
        }
        // Factory connection-buffer item ops (push + pull) are applied
        // here in **wire order** within the bin — same shape as the
        // storage_item_ops loop above. Routed through this consolidated
        // bin so a `push then pull` batch observes the post-push state
        // (matches caller intuition for player-driven inventory flows).
        for (op_index, op) in ops.factory_buffer_item_ops {
            let factory_ref = *op.factory_ref();
            if let Some(dep_error) = factory_ref_dep_failed(&factory_ref, &failed_factories) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            // Silently skip ops on factories removed earlier in the same batch.
            let Some(fid) = factory_ref.resolve(&result.added_factories) else {
                continue;
            };
            if !segment.factory_arrays().is_valid(fid) {
                continue;
            }
            match op {
                FactoryBufferItemOp::Push { port, stack, .. } => {
                    apply_factory_buffer_push(
                        segment,
                        fid,
                        port,
                        stack,
                        registry,
                        op_index,
                        &mut result,
                    );
                }
                FactoryBufferItemOp::Pull { port, count, .. } => {
                    apply_factory_buffer_pull(segment, fid, port, count, op_index, &mut result);
                }
            }
        }
        // Power-buffer drains — apply in **wire order** within the
        // bin. `External` wire refs carry an apply-time generation claim
        // (the slot-reuse ABA gate: a slot removed and reused between the
        // consumer's stamp and this apply must not fund the debit);
        // builder-side / pending refs drain best-effort on the fresh id.
        // Always writes the result slot (0 for a dead/stale buffer) so
        // consumers read the drained amount without consulting failures.
        for (op_index, buffer_ref, claimed, amount) in ops.power_buffer_drains {
            let Some(id) = buffer_ref.resolve(&result.added_power_buffers) else {
                continue;
            };
            let drained = match claimed {
                Some(generation) => segment
                    .power_buffer_arrays
                    .drain_checked(id, generation, amount),
                None => segment.power_buffer_arrays.drain_best_effort(id, amount),
            };
            result.op_results[op_index] = Some(OpResult::PowerBufferDrain(drained));
        }
        // Slot item ops (add + remove) — apply in **wire order**
        // within the bin, same shape as the storage_item_ops and
        // factory_buffer_item_ops loops above.
        for (op_index, op) in ops.slot_item_ops {
            let slot_bank_ref = *op.slot_bank_ref();
            if let Some(dep_error) = slot_bank_ref_dep_failed(&slot_bank_ref, &failed_slot_banks) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            // Silently skip ops on slot banks removed earlier in the same batch.
            let Some(sid) = slot_bank_ref.resolve(&result.added_slot_banks) else {
                continue;
            };
            if !segment.port_state().slot_banks().is_valid(sid) {
                continue;
            }
            match op {
                SlotItemOp::Add { slot, quantity, .. } => {
                    apply_slot_add_items(segment, sid, slot, quantity, op_index, &mut result);
                }
                SlotItemOp::Remove { slot, quantity, .. } => {
                    apply_slot_remove_items(segment, sid, slot, quantity, op_index, &mut result);
                }
            }
        }
        for (op_index, belt_ref, end, amount, is_extend) in ops.belt_modifications {
            if let Some(dep_error) = belt_ref_dep_failed(&belt_ref, &result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            if let Err(e) =
                apply_belt_modification(segment, belt_ref, end, amount, is_extend, &mut result)
            {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, removal_op) in ops.removals {
            let dep_error = match &removal_op {
                RemovalOp::Factory(r, _) => factory_ref_dep_failed(r, &failed_factories),
                RemovalOp::Storage(r, _) => storage_ref_dep_failed(r, &failed_storages),
                RemovalOp::Router(r, _) => router_ref_dep_failed(r, &failed_routers),
                RemovalOp::SlotBank(r, _) => slot_bank_ref_dep_failed(r, &failed_slot_banks),
                RemovalOp::Belt(r) => belt_ref_dep_failed(r, &result),
            };
            if let Some(dep_error) = dep_error {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            apply_removal(segment, removal_op, &mut result);
        }
        // Power-buffer removals — after the add phase like every
        // removal. Adds are infallible, so there is no dep-failure set;
        // an unresolvable pending ref (or an already-dead id) silently
        // skips, mirroring the resolve → is_valid shape. Displaced charging
        // demand rides `power_consumers_offline`; the removed id rides
        // `removed_power_buffers` for the Universe wrapper's node-index
        // sweep.
        for (_, buffer_ref) in ops.power_buffer_removals {
            let Some(id) = buffer_ref.resolve(&result.added_power_buffers) else {
                continue;
            };
            if let Some(displaced) = segment.power_buffer_arrays.remove(id) {
                if displaced.was_charging_online && !displaced.old_network.is_none() {
                    result
                        .power_consumers_offline
                        .push((displaced.old_network, displaced.charge_rate as Power));
                }
                result.removed_power_buffers.push((id, displaced.old_node));
            }
        }
        for (op_index, source_ref) in ops.fluid_source_detaches {
            if let Err(e) = apply_passive_fluid_source_detach(segment, source_ref, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, source_ref) in ops.fluid_source_removals {
            if let Err(e) = apply_passive_fluid_source_removal(segment, source_ref, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, tank_ref) in ops.tank_removals {
            // Mirror the factory / storage / belt cascade: report a
            // `DependencyFailed` when the referenced pending tank's
            // `AddTank` failed earlier in the batch, instead of silently
            // returning `Ok(())` from `apply_tank_removal`. Existing refs
            // (and live pending refs) fall through to `apply_tank_removal`
            // unchanged.
            if let Some(dep_error) = tank_ref_dep_failed(&tank_ref, &failed_fluid_tanks) {
                push_dep_failure(&mut failures, op_index, dep_error);
                continue;
            }
            if let Err(e) = apply_tank_removal(segment, tank_ref, &mut result) {
                push_direct_failure(&mut failures, op_index, e);
            }
        }
        for (op_index, node_ref) in ops.fluid_node_removals {
            if let Err(e) = apply_fluid_node_removal(segment, node_ref, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, a, b) in ops.fluid_node_connects {
            if let Err(e) = apply_fluid_node_connect(segment, a, b, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        for (op_index, a, b) in ops.fluid_node_disconnects {
            if let Err(e) = apply_fluid_node_disconnect(segment, a, b, &mut result) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }
        // Single-pass reconnections with dependency checking
        for (op_index, belt_ref, new_from, new_to) in ops.reconnects {
            if let Some(dep_error) = reconnect_depends_on_failed(
                &new_from,
                &new_to,
                &failed_factories,
                &failed_storages,
                &failed_routers,
                &failed_slot_banks,
            ) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            match resolve_reconnect(segment, belt_ref, &new_from, &new_to, &result) {
                Ok(Some(resolved)) => {
                    // Entity-cap gate: a reconnect mints connection
                    // buffers only for the new-connection endpoints (a
                    // `ConnectBuffered` to a slot bank, or a `ConnectRouter`
                    // whose preallocated pool is empty); `Keep`/`Disconnect`
                    // mint none. Counted read-only from the validated
                    // endpoints before applying so a cap-short reconnect
                    // leaves the belt untouched.
                    if let Err(e) = require_capacity_for(
                        segment.connection_buffers.alive_count(),
                        reconnect_buffer_mints(segment, &resolved),
                        EntityKind::ConnectionBuffer,
                    ) {
                        push_direct_failure(&mut failures, op_index, e);
                    } else {
                        apply_resolved_reconnect(
                            segment,
                            resolved,
                            &mut result,
                            &mut routers_to_wake,
                            &mut factories_to_wake,
                        );
                    }
                }
                Ok(None) => {
                    // Pending belt that didn't get added — the AddEdge failure
                    // already produced a failure entry; nothing to do here.
                }
                Err(e) => {
                    failures.push((
                        op_index,
                        OperationFailure {
                            error: e,
                            kind: FailureKind::Direct,
                        },
                    ));
                }
            }
        }
        for (op_index, router_ref, belt_ref, target) in ops.port_reassignments {
            let dep_error = router_ref_dep_failed(&router_ref, &failed_routers)
                .or_else(|| belt_ref_dep_failed(&belt_ref, &result));
            if let Some(dep_error) = dep_error {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: dep_error,
                        kind: FailureKind::DependencyFailed,
                    },
                ));
                continue;
            }
            if let Err(e) = apply_port_reassignment(
                segment,
                router_ref,
                belt_ref,
                target,
                &result,
                &mut routers_to_wake,
            ) {
                failures.push((
                    op_index,
                    OperationFailure {
                        error: e,
                        kind: FailureKind::Direct,
                    },
                ));
            }
        }

        // Trailing compiled-mode control category. Compile/decompile
        // apply STRICTLY LAST — after every mutation above — so a
        // mutate-then-compile batch validates + freezes against post-mutation
        // topology (the intuitive one-shot semantics). Applied BEFORE
        // `finalize_commit` so the transition composes with it exactly like the
        // established decompile paths: a `Decompile`'s `order_dirty` + wakes are
        // picked up by `finalize_commit`'s immediate `recompute_execution_order`
        // (matching the coarse hook), and a `Compile` freezes a fully-mutated
        // segment that `finalize_commit`'s `sanity_check` then validates (as the
        // per-tick `run()` path already sanity-checks compiled segments). A
        // batch carries at most one control op in practice, but the loop is
        // order-preserving regardless.
        for (op_index, ctl) in ops.compile_control {
            match ctl {
                CompileControlOp::Compile { sticky } => {
                    // `compile()` is a no-op `Ok` on an already-compiled
                    // segment; on an ineligible one it returns the full error
                    // list, which we compact to `CompileRejected` (first kind +
                    // count) as a per-op failure. The rest of the
                    // batch has already applied (best-effort commit).
                    match segment.compile(
                        registry,
                        super::compiled_state::CompileTrigger::UserRequested,
                    ) {
                        Ok(()) => {
                            // Success-gated arm: intent arms ONLY on a compile
                            // that succeeded (a real compile OR the
                            // already-compiled no-op — an upgrade-in-place). A
                            // `sticky: false` compile deliberately does NOT
                            // disarm a standing intent (only `Decompile` does),
                            // so a plain re-compile can't strip a player's
                            // intent. The `Universe` sticky-candidate index is
                            // reconciled from `compile_intent` at the commit
                            // choke point — no delta plumbing here.
                            if sticky {
                                segment.set_compile_intent(
                                    super::compiled_state::CompileIntent::Sticky,
                                );
                            }
                        }
                        Err(errors) => {
                            let error_count = errors.len() as u32;
                            let first = errors
                                .first()
                                .expect("an ineligible compile yields at least one ValidationError")
                                .rejection_kind();
                            push_direct_failure(
                                &mut failures,
                                op_index,
                                MutationError::CompileRejected { first, error_count },
                            );
                        }
                    }
                }
                CompileControlOp::Decompile => {
                    // Clear intent FIRST, unconditionally — BEFORE the
                    // possibly-no-op decompile. The `take()` guard inside
                    // `decompile` early-returns on an already-interpreted
                    // segment, which is exactly the remedy state for a retrying
                    // sticky candidate; clearing here (not inside `decompile`)
                    // makes the opt-out work in both windows (compiled AND
                    // mid-retry).
                    segment.set_compile_intent(super::compiled_state::CompileIntent::OneShot);
                    // No-op on an already-interpreted segment (the `take()`
                    // guard inside `decompile` returns early and logs nothing).
                    segment.decompile(super::compiled_state::DecompileReason::UserRequested);
                }
            }
        }

        finalize_commit(segment, &routers_to_wake, &factories_to_wake, registry);
        // The **sequence-order** contract
        // (`docs/claude/closed-core-boundary.md` §7): failures
        // are returned in send order (ascending `op_index` = the order
        // operations were pushed to the batch). Without this sort the
        // bare path would return in `categorize_operations`'s
        // bin-major order — which can diverge from
        // send order across
        // cross-bin dependency chains. The sort here makes
        // EVERY commit path (paired AND bare) return sequence-ordered
        // failures uniformly: `CommitFailures::first_direct()` returns
        // the smallest-`op_index` Direct failure, and `Display` iteration
        // walks failures in send order.
        failures.sort_by_key(|(idx, _)| *idx);
        (result, failures)
    }
}

// =============================================================================
// SegmentMutationBatch — queued ops
//
// All queued mutation operations live here so they're reachable both via
// the closure form (m: &mut SegmentMutation) — through Deref — and via the
// owned-batch form (b: SegmentMutationBatch) used by
// Universe::commit_segment_batch. Bodies use self.pending and the per-kind
// counters directly; SegmentMutation Derefs to SegmentMutationBatch so
// closure-form callers see no behavior change.
// =============================================================================

impl SegmentMutationBatch {
    // =========================================================================
    // Add Operations
    // =========================================================================

    /// Advances a `u16` pending counter, panicking with a clear message if
    /// it would overflow. Batches are not expected to exceed 65 535 adds of
    /// a single kind — the explicit panic here replaces a silent release-mode
    /// wraparound that would otherwise collide pending IDs and corrupt the
    /// pending→real `SegmentIdMappings`.
    #[track_caller]
    fn alloc_pending(counter: &mut u16, kind: &'static str) -> u16 {
        let id = *counter;
        *counter = counter.checked_add(1).unwrap_or_else(|| {
            panic!("SegmentMutation: pending {kind} count exceeds u16::MAX; batch too large")
        });
        id
    }

    /// Queues a factory to be added.
    /// Returns a pending ID that can be used in edge specifications.
    pub fn add_factory(&mut self, spec: FactorySpec) -> PendingFactoryId {
        let id = PendingFactoryId::from_position(Self::alloc_pending(
            &mut self.pending_factory_count,
            "factory",
        ));
        self.pending.push(PendingOperation::AddFactory {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a storage container to be added.
    /// Returns a pending ID that can be used in edge specifications.
    pub fn add_storage(&mut self, spec: StorageSpec) -> PendingStorageId {
        let id = PendingStorageId::from_position(Self::alloc_pending(
            &mut self.pending_storage_count,
            "storage",
        ));
        self.pending.push(PendingOperation::AddStorage {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues an edge (belt connection) to be added.
    ///
    /// Each endpoint can be connected to a buffered node (factory, storage, slot),
    /// a router port, or left dangling. Returns a pending belt ID.
    pub fn add_edge(&mut self, spec: impl Into<BuilderPendingEdgeSpec>) -> PendingBeltId {
        let id =
            PendingBeltId::from_position(Self::alloc_pending(&mut self.pending_belt_count, "belt"));
        self.pending.push(PendingOperation::AddEdge {
            pending_id: id,
            spec: spec.into(),
        });
        id
    }

    /// Queues a router to be added.
    ///
    /// Port counts declare how many connections the router supports. Stack buffers
    /// are pre-allocated for each port during commit. Belts connect to router ports
    /// via `ConnectionTarget::Router` in `PendingEdgeSpec`.
    pub fn add_router(&mut self, spec: RouterSpec) -> PendingRouterId {
        let id = PendingRouterId::from_position(Self::alloc_pending(
            &mut self.pending_router_count,
            "router",
        ));
        self.pending.push(PendingOperation::AddRouter {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a slot bank to be added.
    ///
    /// Returns a pending ID that can be used in edge specifications to connect
    /// belts to the bank's slots via `BeltEndpointRef::pending_port`.
    pub fn add_slot_bank(&mut self, spec: SlotBankSpec) -> PendingSlotBankId {
        let id = PendingSlotBankId::from_position(Self::alloc_pending(
            &mut self.pending_slot_bank_count,
            "bank",
        ));
        self.pending.push(PendingOperation::AddSlotBank {
            pending_id: id,
            spec,
        });
        id
    }

    /// Queues a consumer-agnostic power buffer to be added,
    /// **unattached** (`network_ids = NONE` — it never charges until it is
    /// attached to a power node). Attachment rides either lane: the
    /// scheduled world-tier `PowerTopologyOp::AttachPowerBuffer` (wire), or
    /// the direct synchronous `World::attach_power_buffer` /
    /// `ListenHost::attach_power_buffer` forwarder. Returns a
    /// [`PendingPowerBufferId`] that later ops in the same batch can
    /// reference via [`BuilderPowerBufferRef::Pending`].
    pub fn add_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> PendingPowerBufferId {
        let id = PendingPowerBufferId::from_position(Self::alloc_pending(
            &mut self.pending_power_buffer_count,
            "power buffer",
        ));
        self.pending.push(PendingOperation::AddPowerBuffer {
            pending_id: id,
            capacity,
            charge_rate,
        });
        id
    }

    /// Queues a consumer-agnostic power buffer removal. Displaced
    /// charging demand is reported offline by the commit wrapper; consumers'
    /// stale generation-stamped claims decay to no-op drains.
    pub fn remove_power_buffer(&mut self, buffer: impl Into<BuilderPowerBufferRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemovePowerBuffer {
            buffer: buffer.into(),
        });
        self
    }

    /// Queues a best-effort power-buffer drain — the out-of-band
    /// consumer's energy debit. Clamps to the available charge and writes
    /// the drained amount via `OpResult::PowerBufferDrain`. No apply-time
    /// generation gate — in-process callers hold a fresh id; the wire path
    /// (which stamps a claim at accept time and applies a tick later) routes
    /// through the claimed variant instead.
    pub fn drain_power_buffer(
        &mut self,
        buffer: impl Into<BuilderPowerBufferRef>,
        amount: CompactEnergy,
    ) -> &mut Self {
        self.pending.push(PendingOperation::DrainPowerBuffer {
            buffer: buffer.into(),
            claimed_generation: None,
            amount,
        });
        self
    }

    /// [`Self::drain_power_buffer`] with an apply-time generation gate — the
    /// wire-ingress variant (`SegmentOp::DrainPowerBuffer` with an
    /// `External` ref). If the claim mismatches the live slot at apply, the
    /// drain no-ops (the slot-reuse ABA defense: a removed-and-reused slot must
    /// not fund a stale consumer's debit).
    pub(crate) fn drain_power_buffer_claimed(
        &mut self,
        buffer: BuilderPowerBufferRef,
        claimed_generation: Option<PowerBufferGeneration>,
        amount: CompactEnergy,
    ) -> &mut Self {
        self.pending.push(PendingOperation::DrainPowerBuffer {
            buffer,
            claimed_generation,
            amount,
        });
        self
    }

    /// Queues a fluid node to be added. The node is created in its own
    /// singleton network; subsequent [`SegmentMutationBatch::connect_fluid_nodes`]
    /// calls merge networks together.
    ///
    /// Returns a [`PendingFluidNodeId`] that later ops in the same batch can
    /// reference via [`BuilderFluidNodeRef::Pending`].
    pub fn add_fluid_node(&mut self) -> PendingFluidNodeId {
        let id = PendingFluidNodeId::from_position(Self::alloc_pending(
            &mut self.pending_fluid_node_count,
            "fluid node",
        ));
        self.pending
            .push(PendingOperation::AddFluidNode { pending_id: id });
        id
    }

    /// Queues a fluid node for removal. Fails at apply time if any entity is
    /// still attached. If the node was a bridge, the enclosing network splits
    /// into multiple networks; factory buffer network ids and online rates are
    /// transferred to the side that retains each factory.
    pub fn remove_fluid_node(&mut self, node: impl Into<BuilderFluidNodeRef>) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveFluidNode { node: node.into() });
        self
    }

    /// Queues two fluid nodes to be connected. If the nodes lived in
    /// different networks the networks merge during apply: entities on the
    /// absorbed side have their buffer network ids and online rates
    /// transferred, and pool level / capacity combine on the surviving
    /// network. Fails at apply time if the two networks carry incompatible
    /// fluid types.
    pub fn connect_fluid_nodes(
        &mut self,
        a: impl Into<BuilderFluidNodeRef>,
        b: impl Into<BuilderFluidNodeRef>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ConnectFluidNodes {
            a: a.into(),
            b: b.into(),
        });
        self
    }

    /// Queues two fluid nodes to be disconnected. If the disconnection
    /// splits the network, pool level and capacity are distributed
    /// proportionally and entities on the split-off side have their buffer
    /// network ids and online rates transferred. A no-op (other than the
    /// graph edge removal) if the nodes remain in the same network.
    pub fn disconnect_fluid_nodes(
        &mut self,
        a: impl Into<BuilderFluidNodeRef>,
        b: impl Into<BuilderFluidNodeRef>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::DisconnectFluidNodes {
            a: a.into(),
            b: b.into(),
        });
        self
    }

    /// Queues a fluid tank to be added to the given node. The tank's
    /// `capacity` contributes to the enclosing network's pool capacity.
    /// Fails at apply time if the node doesn't resolve.
    ///
    /// Returns a [`PendingFluidTankId`] that later ops in the same batch
    /// can reference via [`BuilderFluidTankRef::Pending`].
    pub fn add_tank(
        &mut self,
        node: impl Into<BuilderFluidNodeRef>,
        capacity: FluidVolume,
    ) -> PendingFluidTankId {
        let id = PendingFluidTankId::from_position(Self::alloc_pending(
            &mut self.pending_fluid_tank_count,
            "fluid tank",
        ));
        self.pending.push(PendingOperation::AddTank {
            pending_id: id,
            node: node.into(),
            capacity,
        });
        id
    }

    /// Queues a fluid tank for removal. The tank's capacity is subtracted
    /// from the enclosing network's pool. Fails at apply time if the tank
    /// ref doesn't resolve (e.g., the slot was freed earlier in the batch).
    pub fn remove_tank(&mut self, tank: impl Into<BuilderFluidTankRef>) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveTank { tank: tank.into() });
        self
    }

    /// Queues a passive fluid source to be added with the given production
    /// `rate`. Sources start unattached — use
    /// [`SegmentMutationBatch::attach_passive_fluid_source`] to bind the returned
    /// pending id to a node.
    pub fn add_passive_fluid_source(&mut self, rate: FluidRate) -> PendingPassiveFluidSourceId {
        let id = PendingPassiveFluidSourceId::from_position(Self::alloc_pending(
            &mut self.pending_fluid_source_count,
            "passive fluid source",
        ));
        self.pending.push(PendingOperation::AddPassiveFluidSource {
            pending_id: id,
            rate,
        });
        id
    }

    /// Queues a passive fluid source for removal. If the source is attached
    /// at apply time, it is detached first and its rate is subtracted from
    /// the enclosing network.
    pub fn remove_passive_fluid_source(
        &mut self,
        source: impl Into<BuilderPassiveFluidSourceRef>,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::RemovePassiveFluidSource {
                source: source.into(),
            });
        self
    }

    /// Queues a passive fluid source to be attached to a node. Fails at
    /// apply time if the source is already attached or the node doesn't
    /// exist.
    pub fn attach_passive_fluid_source(
        &mut self,
        source: impl Into<BuilderPassiveFluidSourceRef>,
        node: impl Into<BuilderFluidNodeRef>,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::AttachPassiveFluidSource {
                source: source.into(),
                node: node.into(),
            });
        self
    }

    /// Queues a passive fluid source to be detached from its current node.
    /// The source stays alive — reattach later to reactivate it.
    pub fn detach_passive_fluid_source(
        &mut self,
        source: impl Into<BuilderPassiveFluidSourceRef>,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::DetachPassiveFluidSource {
                source: source.into(),
            });
        self
    }

    /// Queues a connect of a factory's fluid input port to a fluid node.
    /// An implicit fluid node is created to host the factory buffer and is
    /// merged with `node`'s network at apply time.
    pub fn connect_fluid_input(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: u8,
        node: impl Into<BuilderFluidNodeRef>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ConnectFluidInput {
            factory: factory.into(),
            port,
            node: node.into(),
        });
        self
    }

    /// Queues a disconnect of a factory's fluid input port. The implicit
    /// node hosting the buffer is removed at apply time, which may split
    /// the enclosing network if that node was a bridge.
    pub fn disconnect_fluid_input(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: u8,
    ) -> &mut Self {
        self.pending.push(PendingOperation::DisconnectFluidInput {
            factory: factory.into(),
            port,
        });
        self
    }

    /// Queues a connect of a factory's fluid output port to a fluid node.
    /// Mirror of [`SegmentMutationBatch::connect_fluid_input`] for producer
    /// buffers.
    pub fn connect_fluid_output(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: u8,
        node: impl Into<BuilderFluidNodeRef>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ConnectFluidOutput {
            factory: factory.into(),
            port,
            node: node.into(),
        });
        self
    }

    /// Queues a disconnect of a factory's fluid output port. Mirror of
    /// [`SegmentMutationBatch::disconnect_fluid_input`] for producer buffers.
    pub fn disconnect_fluid_output(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: u8,
    ) -> &mut Self {
        self.pending.push(PendingOperation::DisconnectFluidOutput {
            factory: factory.into(),
            port,
        });
        self
    }

    // =========================================================================
    // Remove Operations
    // =========================================================================

    /// Queues a factory for removal with cascade (removes connected edges).
    ///
    /// Accepts either a real [`FactoryId`] or a [`PendingFactoryId`] returned
    /// by an earlier [`SegmentMutationBatch::add_factory`] call in the same batch.
    pub fn remove_factory(&mut self, factory: impl Into<BuilderFactoryRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveFactory {
            factory: factory.into(),
            cascade: true,
        });
        self
    }

    /// Queues a factory for removal without cascade (leaves dangling edges).
    pub fn remove_factory_only(&mut self, factory: impl Into<BuilderFactoryRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveFactory {
            factory: factory.into(),
            cascade: false,
        });
        self
    }

    /// Queues a storage container for removal with cascade (removes connected edges).
    pub fn remove_storage(&mut self, storage: impl Into<BuilderStorageRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveStorage {
            storage: storage.into(),
            cascade: true,
        });
        self
    }

    /// Queues a storage container for removal without cascade (leaves dangling edges).
    pub fn remove_storage_only(&mut self, storage: impl Into<BuilderStorageRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveStorage {
            storage: storage.into(),
            cascade: false,
        });
        self
    }

    /// Queues a router for removal with cascade (removes referenced belts).
    pub fn remove_router(&mut self, router: impl Into<BuilderRouterRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveRouter {
            router: router.into(),
            cascade: true,
        });
        self
    }

    /// Queues a router for removal without cascade (leaves belts dangling).
    pub fn remove_router_only(&mut self, router: impl Into<BuilderRouterRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveRouter {
            router: router.into(),
            cascade: false,
        });
        self
    }

    /// Queues a slot bank for removal with cascade — every belt connected to
    /// any of the bank's slots is removed and its items reported under
    /// `CommitResult::item_loss.belt_items`. Items held in the bank's
    /// own slot buffers are reported under `item_loss.slots`.
    pub fn remove_slot_bank(&mut self, bank: impl Into<BuilderSlotBankRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveSlotBank {
            bank: bank.into(),
            cascade: true,
        });
        self
    }

    /// Queues a slot bank for removal without cascade — belts connected to
    /// the bank's slots are disconnected and left alive with dangling
    /// endpoints. Items held in the bank's own slot buffers are still
    /// reported under `item_loss.slots`.
    pub fn remove_slot_bank_only(&mut self, bank: impl Into<BuilderSlotBankRef>) -> &mut Self {
        self.pending.push(PendingOperation::RemoveSlotBank {
            bank: bank.into(),
            cascade: false,
        });
        self
    }

    /// Queues a belt for removal.
    pub fn remove_belt(&mut self, belt: impl Into<BuilderBeltRef>) -> &mut Self {
        self.pending
            .push(PendingOperation::RemoveBelt { belt: belt.into() });
        self
    }

    // =========================================================================
    // Slot Reconfiguration
    // =========================================================================

    /// Queues a change to one slot's `item_type`.
    ///
    /// The implied `BufferFilter` (`Typed(t)` for `Some`, `RejectAll` for
    /// `None`) is rebuilt on every belt buffer connected to this slot.
    /// Items incompatible with the new filter are displaced into
    /// `CommitResult::item_loss.slots` so the embedder can return
    /// them to the player. Buffer contents already matching the new
    /// `item_type` are preserved.
    pub fn set_slot_item_type(
        &mut self,
        bank: impl Into<BuilderSlotBankRef>,
        slot: SlotId,
        item_type: Option<factory_types::ItemType>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SetSlotItemType {
            bank: bank.into(),
            slot,
            item_type,
        });
        self
    }

    /// Queues a change to one slot's `SlotMode`.
    ///
    /// Mode-only transitions that don't change the implied filter (e.g.
    /// `Supply { push_enabled: false }` → `Supply { push_enabled: true }`)
    /// are infallible config writes. Transitions that do change the filter
    /// (Disabled ↔ Supply/Demand) rebuild filters on every belt buffer
    /// connected to the slot and displace incompatible items into
    /// `CommitResult::item_loss.slots`.
    pub fn set_slot_mode(
        &mut self,
        bank: impl Into<BuilderSlotBankRef>,
        slot: SlotId,
        mode: SlotMode,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SetSlotMode {
            bank: bank.into(),
            slot,
            mode,
        });
        self
    }

    /// Queues a change to the slot bank's `slot_limit_config_id`.
    ///
    /// The new config_id is written onto the bank's `SlotBankConfig` and
    /// onto every belt buffer connected to any of the bank's slots, so
    /// hot-path slot-limit lookups see the new config without per-buffer
    /// refresh. Buffer contents are preserved (limits resolve at runtime;
    /// existing items drain naturally rather than being silently displaced
    /// on swap).
    ///
    /// `config_id` must be registered in the universe's
    /// [`SlotLimitConfigRegistry`] — unregistered ids fail with
    /// `MutationError::InvalidSlotLimitConfigId`.
    pub fn set_slot_bank_limit_config_id(
        &mut self,
        bank: impl Into<BuilderSlotBankRef>,
        config_id: SlotLimitConfigId,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::SetSlotBankLimitConfigId {
                bank: bank.into(),
                config_id,
            });
        self
    }

    // =========================================================================
    // Storage Reconfiguration
    // =========================================================================

    /// Queues a change to a storage container's `slot_limit_config_id`
    /// (e.g., for tier upgrades).
    ///
    /// Storage belt-side connections wire as `BufferRef::Storage` rather
    /// than via separate `ConnectionBuffer`s, so unlike the slot-bank
    /// counterpart no per-buffer field needs syncing — only the
    /// `Storage`'s own field updates. Buffer contents are preserved
    /// (limits resolve at runtime).
    ///
    /// `config_id` must be registered in the universe's
    /// [`SlotLimitConfigRegistry`] — unregistered ids fail with
    /// `MutationError::InvalidSlotLimitConfigId`.
    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        config_id: SlotLimitConfigId,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::SetStorageSlotLimitConfigId {
                storage: storage.into(),
                config_id,
            });
        self
    }

    /// Queues a change to a storage container's extraction `mode`
    /// (FIFO/LIFO). Pure local field write at apply time; silently
    /// skipped if the storage is missing or tombstoned.
    pub fn set_storage_mode(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        mode: StorageMode,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SetStorageMode {
            storage: storage.into(),
            mode,
        });
        self
    }

    // =========================================================================
    // Edge Reconnection
    // =========================================================================

    /// Queues an edge reconnection.
    ///
    /// Each endpoint can be kept as-is, disconnected, or connected to a new node.
    /// Use [`EndpointChange::Keep`] for endpoints you want to leave unchanged,
    /// [`EndpointChange::Disconnect`] to make an end dangling, or
    /// [`EndpointChange::Connect`] to connect a dangling end to a node.
    pub fn reconnect_edge(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        new_from: EndpointChange,
        new_to: EndpointChange,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ReconnectEdge {
            belt: belt.into(),
            new_from,
            new_to,
        });
        self
    }

    /// Convenience: connects a single dangling end of a belt to a target.
    ///
    /// The other end is left unchanged.
    pub fn connect_dangling_end(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        end: BeltEnd,
        target: impl Into<BuilderConnectionTarget>,
    ) -> &mut Self {
        let target = target.into();
        let (new_from, new_to) = match end {
            BeltEnd::Back => (EndpointChange::Connect(target), EndpointChange::Keep),
            BeltEnd::Front => (EndpointChange::Keep, EndpointChange::Connect(target)),
        };
        self.reconnect_edge(belt, new_from, new_to)
    }

    /// Convenience: disconnects a single end of a belt, making it dangling.
    ///
    /// The other end is left unchanged.
    pub fn disconnect_belt_end(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        end: BeltEnd,
    ) -> &mut Self {
        let (new_from, new_to) = match end {
            BeltEnd::Back => (EndpointChange::Disconnect, EndpointChange::Keep),
            BeltEnd::Front => (EndpointChange::Keep, EndpointChange::Disconnect),
        };
        self.reconnect_edge(belt, new_from, new_to)
    }

    /// Connects a dangling belt end to an existing router at the specified port slot.
    ///
    /// The belt end must currently be dangling (disconnected). The `slot` parameter
    /// specifies priority vs round-robin and the insert position; direction is
    /// inferred from `end`:
    ///
    /// - `BeltEnd::Back` (source end): connects to a router output port
    /// - `BeltEnd::Front` (sink end): connects to a router input port
    pub fn connect_belt_to_router(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        end: BeltEnd,
        router: impl Into<BuilderRouterRef>,
        slot: RouterPortSlot,
    ) -> &mut Self {
        let router_target = match router.into() {
            BuilderRouterRef::Existing(id) => BuilderConnectionTarget::router(id, slot),
            BuilderRouterRef::Pending(pid) => BuilderConnectionTarget::pending_router(pid, slot),
        };
        self.connect_dangling_end(belt, end, router_target)
    }

    /// Queues reassigning a router port's kind (Priority ↔ RoundRobin).
    ///
    /// `target` specifies the destination kind and insert position. Use
    /// [`RouterPortSlot::append`] to append to the end of the target list;
    /// out-of-bounds indices are clamped to the list length. Buffer contents
    /// are preserved. Direction is inferred from the belt's endpoint.
    pub fn reassign_router_port_kind(
        &mut self,
        router: impl Into<BuilderRouterRef>,
        belt: impl Into<BuilderBeltRef>,
        target: RouterPortSlot,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ReassignRouterPortKind {
            router: router.into(),
            belt: belt.into(),
            target,
        });
        self
    }

    // =========================================================================
    // Buffer and Recipe Modification
    // =========================================================================

    /// Queues resizing factory buffers to target counts.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking
    /// (displacing items), appends new buffers when growing.
    pub fn resize_factory_buffers(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        target_inputs: usize,
        target_outputs: usize,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ResizeFactoryBuffers {
            factory: factory.into(),
            target_inputs,
            target_outputs,
        });
        self
    }

    /// Queues setting or changing a recipe on a factory.
    ///
    /// Requires that the factory has sufficient buffers (resize first if needed).
    pub fn set_factory_recipe(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        recipe: Recipe,
        ticks_per_cycle: u16,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SetFactoryRecipe {
            factory: factory.into(),
            recipe,
            ticks_per_cycle,
        });
        self
    }

    /// Queues resizing fluid consumer/producer buffers on a factory.
    ///
    /// Independent of recipe. Removes buffers from the tail when shrinking,
    /// appends inert buffers when growing.
    pub fn resize_fluid_buffers(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        target_consumers: usize,
        target_producers: usize,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ResizeFluidBuffers {
            factory: factory.into(),
            target_consumers,
            target_producers,
            consumer_capacity,
            producer_capacity,
        });
        self
    }

    /// Queues clearing a factory's recipe, returning it to idle state.
    ///
    /// Buffers are preserved. Use `resize_factory_buffers` separately to remove them.
    pub fn clear_factory_recipe(&mut self, factory: impl Into<BuilderFactoryRef>) -> &mut Self {
        self.pending.push(PendingOperation::ClearFactoryRecipe {
            factory: factory.into(),
        });
        self
    }

    /// Atomic "resize item + fluid buffers to match recipe, then set
    /// recipe" — pushes a single `SetFactoryRecipeWithBuffers` queued op.
    /// Apply expansion (3 sub-steps, fail-fast) lives in `commit_inner` via
    /// `RecipeOp::SetWithBuffers`.
    ///
    /// Atomic single-op-index semantics matter for the wire layer: the
    /// wire variant `SegmentOp::SetFactoryRecipeWithBuffers` maps 1:1
    /// to this builder method, so `commit_result.op_results.len()`
    /// stays equal to `effective_ops.len()` and the `op_results` /
    /// `builder_failures` re-keying in `apply_wire_segment_batch`
    /// holds. The earlier multi-push form (resize_factory_buffers +
    /// resize_fluid_buffers + set_factory_recipe) panicked the wire
    /// re-keying when SFRWB was followed by any overlay-tracked op.
    pub fn set_factory_recipe_with_buffers(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        recipe: Recipe,
        ticks_per_cycle: u16,
        consumer_capacity: CompactFluidVolume,
        producer_capacity: CompactFluidVolume,
    ) -> &mut Self {
        self.pending
            .push(PendingOperation::SetFactoryRecipeWithBuffers {
                factory: factory.into(),
                recipe,
                ticks_per_cycle,
                consumer_capacity,
                producer_capacity,
            });
        self
    }

    // =========================================================================
    // Belt Extend / Shrink
    // =========================================================================

    /// Queues a belt extension from the specified end.
    ///
    /// The specified end must be dangling (not connected to a node).
    pub fn extend_belt(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        end: BeltEnd,
        amount: BeltDistance,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ExtendBelt {
            belt: belt.into(),
            end,
            amount,
        });
        self
    }

    /// Queues a belt shrink from the specified end.
    ///
    /// The amount must be less than the belt's current length.
    /// Returns displaced items in the commit result.
    pub fn shrink_belt(
        &mut self,
        belt: impl Into<BuilderBeltRef>,
        end: BeltEnd,
        amount: BeltDistance,
    ) -> &mut Self {
        self.pending.push(PendingOperation::ShrinkBelt {
            belt: belt.into(),
            end,
            amount,
        });
        self
    }

    // =========================================================================
    // Consumer transport-count queued operations: none here — the
    // consumer's transport-count mutation is the consumer crate's wire op
    // + apply pipeline. There are no builders for it on this batch;
    // callers issue the spatial wire op via the consumer crate's
    // spatial-batch apply entry point (or, in production, route through
    // the spatial mutation envelope).
    // =========================================================================

    /// Queues a storage pull. The pulled stacks land in
    /// [`CommitResult::op_results`] at this op's index as
    /// `Some(OpResult::StoragePull(...))`. Consumers (in-process
    /// callers, or remote clients reading `AppliedSegmentMutation.op_results`)
    /// read the slot to retrieve the result — there is no synchronous
    /// return.
    pub fn storage_pull(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        max_stacks: u32,
        stack_size: u16,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StoragePull {
            storage: storage.into(),
            max_stacks,
            stack_size,
        });
        self
    }

    /// Queues a `storage_set_slot`. Writes `OpResult::StorageSetSlot`
    /// at apply time with the displaced or merge-overflow stack.
    pub fn storage_set_slot(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        index: u32,
        stack: Stack,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StorageSetSlot {
            storage: storage.into(),
            index,
            stack,
        });
        self
    }

    /// Queues a `storage_take_slot`. Writes `OpResult::StorageTakeSlot`
    /// with the taken stack (or `None`).
    pub fn storage_take_slot(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        index: u32,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StorageTakeSlot {
            storage: storage.into(),
            index,
        });
        self
    }

    /// Queues a `storage_move_stack`. Writes `OpResult::StorageMoveStack`
    /// with whatever remains at the source slot.
    pub fn storage_move_stack(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        from: u32,
        to: u32,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StorageMoveStack {
            storage: storage.into(),
            from,
            to,
        });
        self
    }

    /// Queues a `storage_split_stack`. Writes `OpResult::StorageSplitStack`
    /// with the merge-overflow stack (or `None` on success / no-op).
    pub fn storage_split_stack(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        from: u32,
        count: u16,
        to: u32,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StorageSplitStack {
            storage: storage.into(),
            from,
            count,
            to,
        });
        self
    }

    /// Queues a `storage_push_stacks`. Writes
    /// `OpResult::StoragePushStacks` with leftover stacks.
    pub fn storage_push_stacks(
        &mut self,
        storage: impl Into<BuilderStorageRef>,
        stacks: Vec<Stack>,
    ) -> &mut Self {
        self.pending.push(PendingOperation::StoragePushStacks {
            storage: storage.into(),
            stacks,
        });
        self
    }

    /// Queues a `factory_buffer_push`. Writes `OpResult::FactoryBufferPush`
    /// with the leftover item count.
    pub fn factory_buffer_push(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> &mut Self {
        self.pending.push(PendingOperation::FactoryBufferPush {
            factory: factory.into(),
            port,
            stack,
        });
        self
    }

    /// Queues a `factory_buffer_pull`. Writes `OpResult::FactoryBufferPull`
    /// with the pulled stack (or `None` if the buffer was empty).
    pub fn factory_buffer_pull(
        &mut self,
        factory: impl Into<BuilderFactoryRef>,
        port: FactoryBufferPort,
        count: u16,
    ) -> &mut Self {
        self.pending.push(PendingOperation::FactoryBufferPull {
            factory: factory.into(),
            port,
            count,
        });
        self
    }

    /// Queues a `slot_add_items`. Writes
    /// `OpResult::SlotAddItems` with the new item count after
    /// the add.
    pub fn slot_add_items(
        &mut self,
        bank: impl Into<BuilderSlotBankRef>,
        slot: SlotId,
        quantity: u16,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SlotAddItems {
            bank: bank.into(),
            slot,
            quantity,
        });
        self
    }

    /// Queues a `slot_remove_items`. Writes
    /// `OpResult::SlotRemoveItems` with the count actually
    /// removed (clamped to the slot's current count).
    pub fn slot_remove_items(
        &mut self,
        bank: impl Into<BuilderSlotBankRef>,
        slot: SlotId,
        quantity: u16,
    ) -> &mut Self {
        self.pending.push(PendingOperation::SlotRemoveItems {
            bank: bank.into(),
            slot,
            quantity,
        });
        self
    }

    // =========================================================================
    // Compiled-mode control
    // =========================================================================

    /// Queues a request to compile this segment for optimized steady-state
    /// execution. The user-initiated, replicated compile trigger: it applies
    /// **strictly last in the batch** (after every mutation, so it validates
    /// against post-mutation topology) and fails per-op with
    /// [`MutationError::CompileRejected`] if the segment is ineligible at apply
    /// time. Compiling an already-compiled segment is a no-op. Preview / detail
    /// is a client-side concern — use `WorldRef::can_compile` to pre-validate
    /// before submitting.
    ///
    /// `sticky`: when `true`, arms a standing "keep compiled" intent on
    /// success (and on the already-compiled no-op — an upgrade-in-place); the
    /// segment then deterministically re-attempts compilation on a fixed
    /// cadence while decompiled. `sticky: false` compiles one-shot and never
    /// *disarms* an existing intent — only `decompile_segment` clears it.
    pub fn compile_segment(&mut self, sticky: bool) -> &mut Self {
        self.pending
            .push(PendingOperation::CompileSegment { sticky });
        self
    }

    /// Queues a request to decompile this segment back to interpreted
    /// execution ([`DecompileReason::UserRequested`](super::compiled_state::DecompileReason::UserRequested)).
    /// Applies last in the batch; a no-op on an already-interpreted segment.
    pub fn decompile_segment(&mut self) -> &mut Self {
        self.pending.push(PendingOperation::DecompileSegment);
        self
    }
}

// =============================================================================
// Commit result types
// =============================================================================

/// Failure case returned by [`SegmentMutation::commit`] when any op in the
/// batch failed.
///
/// Carries the full list of per-op failures plus the partial
/// [`CommitResult`] for the ops that *did* commit. Clients that want to
/// build an inverse-op batch use `partial_result` to find out which real
/// ids were allocated; tests that want to assert on specific failures
/// iterate `failures`.
#[derive(Debug, Clone)]
pub struct CommitFailures {
    /// Operations that failed, with their original index in the pending
    /// list, **returned in sequence order** (ascending `op_index` = the
    /// order operations were pushed to the batch). The sort runs inside
    /// `commit_inner` immediately before return, so every commit path is
    /// sequence-ordered uniformly — `SpatialSim::commit_segment_batch_paired`
    /// returns core's failures unchanged (spatial-op failures ride the
    /// separate `AppliedSpatialSegmentMutation::operation_failures` wire).
    ///
    /// `CommitFailures::first_direct()` therefore returns the
    /// smallest-`op_index` `Direct` failure (the first send-order
    /// Direct failure), and `Display` iteration walks failures in send
    /// order. Aligns with the client-side overlay paradigm documented
    /// in [`overlay.md`](../../../docs/claude/overlay.md) §"In-batch
    /// composition and apply order" and the `closed-core-boundary.md`
    /// §7 paragraph on sequence-order.
    pub failures: Vec<(usize, OperationFailure)>,
    /// Partial `CommitResult` for the ops that committed cleanly. The
    /// segment reflects the changes described here.
    pub partial_result: CommitResult,
}

impl std::fmt::Display for CommitFailures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let direct = self
            .failures
            .iter()
            .filter(|(_, f)| f.kind == FailureKind::Direct)
            .count();
        let cascaded = self.failures.len() - direct;
        write!(
            f,
            "commit failed: {direct} direct failure(s), {cascaded} dependency cascade(s)",
        )?;
        for (idx, failure) in &self.failures {
            if failure.kind == FailureKind::Direct {
                write!(f, "\n  op[{idx}]: {}", failure.error)?;
            }
        }
        Ok(())
    }
}

impl std::error::Error for CommitFailures {}

impl CommitFailures {
    /// Returns the first [`FailureKind::Direct`] failure in the batch,
    /// skipping dependency cascades. Convenient for tests that want the
    /// root cause without iterating.
    pub fn first_direct(&self) -> Option<(usize, &OperationFailure)> {
        self.failures
            .iter()
            .find(|(_, f)| f.kind == FailureKind::Direct)
            .map(|(i, f)| (*i, f))
    }

    /// Unwraps [`first_direct`] to the underlying `MutationError`.
    /// Panics if the batch has no `Direct` failures (only dependency
    /// cascades). Intended for tests that expect exactly one root-cause
    /// error and want to match against it.
    ///
    /// [`first_direct`]: Self::first_direct
    pub fn expect_direct(&self) -> &MutationError {
        &self
            .first_direct()
            .expect("CommitFailures contains no Direct failure")
            .1
            .error
    }
}

/// A single operation failure in a commit.
#[derive(Debug, Clone)]
pub struct OperationFailure {
    /// The error that occurred.
    pub error: MutationError,
    /// Whether this was a direct failure or caused by a dependency failing.
    pub kind: FailureKind,
}

/// Whether an operation failed directly or because a dependency failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The operation itself failed.
    Direct,
    /// The operation was skipped because a dependency (e.g., pending factory) failed.
    DependencyFailed,
}

// =============================================================================
// Categorized operations
// =============================================================================

/// Operations categorized by type for ordered processing.
///
/// Each tuple's first element is the original index in the pending list,
/// used by the commit pipeline to tag per-op failures in
/// [`CommitFailures::failures`].
struct CategorizedOps {
    factory_adds: Vec<(usize, PendingFactoryId, FactorySpec)>,
    storage_adds: Vec<(usize, PendingStorageId, StorageSpec)>,
    slot_bank_adds: Vec<(usize, PendingSlotBankId, SlotBankSpec)>,
    router_adds: Vec<(usize, PendingRouterId, RouterSpec)>,
    edge_adds: Vec<(usize, PendingBeltId, BuilderPendingEdgeSpec)>,
    recipe_ops: Vec<(usize, RecipeOp)>,
    belt_modifications: Vec<(usize, BuilderBeltRef, BeltEnd, BeltDistance, bool)>,
    removals: Vec<(usize, RemovalOp)>,
    reconnects: Vec<(usize, BuilderBeltRef, EndpointChange, EndpointChange)>,
    port_reassignments: Vec<(usize, BuilderRouterRef, BuilderBeltRef, RouterPortSlot)>,
    fluid_node_adds: Vec<(usize, PendingFluidNodeId)>,
    fluid_node_removals: Vec<(usize, BuilderFluidNodeRef)>,
    fluid_node_connects: Vec<(usize, BuilderFluidNodeRef, BuilderFluidNodeRef)>,
    fluid_node_disconnects: Vec<(usize, BuilderFluidNodeRef, BuilderFluidNodeRef)>,
    tank_adds: Vec<(usize, PendingFluidTankId, BuilderFluidNodeRef, FluidVolume)>,
    tank_removals: Vec<(usize, BuilderFluidTankRef)>,
    fluid_source_adds: Vec<(usize, PendingPassiveFluidSourceId, FluidRate)>,
    fluid_source_removals: Vec<(usize, BuilderPassiveFluidSourceRef)>,
    fluid_source_attaches: Vec<(usize, BuilderPassiveFluidSourceRef, BuilderFluidNodeRef)>,
    fluid_source_detaches: Vec<(usize, BuilderPassiveFluidSourceRef)>,
    fluid_port_input_connects: Vec<(usize, BuilderFactoryRef, u8, BuilderFluidNodeRef)>,
    fluid_port_input_disconnects: Vec<(usize, BuilderFactoryRef, u8)>,
    fluid_port_output_connects: Vec<(usize, BuilderFactoryRef, u8, BuilderFluidNodeRef)>,
    fluid_port_output_disconnects: Vec<(usize, BuilderFactoryRef, u8)>,
    slot_config_ops: Vec<(usize, SlotConfigOp)>,
    storage_slot_ops: Vec<(usize, StorageSlotOp)>,
    /// Consolidated bin for the 6 storage item ops (pull + 5 writes).
    /// Filled in wire order; commit_inner iterates in that order.
    /// See `StorageItemOp` doc for the rationale.
    storage_item_ops: Vec<(usize, StorageItemOp)>,
    /// Consolidated bin for the 2 factory connection-buffer item ops
    /// (push + pull). Filled in wire order; commit_inner iterates in
    /// that order. See `FactoryBufferItemOp` doc.
    factory_buffer_item_ops: Vec<(usize, FactoryBufferItemOp)>,
    /// Consolidated bin for the 2 slot item ops (add + remove).
    /// Filled in wire order; commit_inner iterates in that order. See
    /// `SlotItemOp` doc.
    slot_item_ops: Vec<(usize, SlotItemOp)>,
    /// Consumer-agnostic power buffer ops: adds run in the add
    /// phase, removals after, drains in wire order at the consolidated
    /// item-op position.
    power_buffer_adds: Vec<(usize, PendingPowerBufferId, CompactEnergy, CompactPower)>,
    power_buffer_removals: Vec<(usize, BuilderPowerBufferRef)>,
    power_buffer_drains: Vec<(
        usize,
        BuilderPowerBufferRef,
        Option<PowerBufferGeneration>,
        CompactEnergy,
    )>,
    /// Compiled-mode control ops. Applied **strictly last**, after
    /// every mutation category, so a mutate-then-compile batch compiles against
    /// post-mutation topology.
    compile_control: Vec<(usize, CompileControlOp)>,
}

/// Private error type for edge-add failures that carries the belt ID
/// so the caller can tombstone the belt on failure.
struct EdgeAddError {
    belt_id: BeltId,
    error: MutationError,
}

// =============================================================================
// Shared helper functions
// =============================================================================

/// Categorizes pending operations by type for ordered processing.
fn categorize_operations(pending: Vec<PendingOperation>) -> CategorizedOps {
    let mut factory_adds = Vec::new();
    let mut storage_adds = Vec::new();
    let mut edge_adds = Vec::new();
    let mut router_adds = Vec::new();
    let mut slot_bank_adds = Vec::new();
    let mut removals = Vec::new();
    let mut reconnects = Vec::new();
    let mut recipe_ops = Vec::new();
    let mut belt_modifications = Vec::new();
    let mut port_reassignments = Vec::new();
    let mut fluid_node_adds = Vec::new();
    let mut fluid_node_removals = Vec::new();
    let mut fluid_node_connects = Vec::new();
    let mut fluid_node_disconnects = Vec::new();
    let mut tank_adds = Vec::new();
    let mut tank_removals = Vec::new();
    let mut fluid_source_adds = Vec::new();
    let mut fluid_source_removals = Vec::new();
    let mut fluid_source_attaches = Vec::new();
    let mut fluid_source_detaches = Vec::new();
    let mut fluid_port_input_connects = Vec::new();
    let mut fluid_port_input_disconnects = Vec::new();
    let mut fluid_port_output_connects = Vec::new();
    let mut fluid_port_output_disconnects = Vec::new();
    let mut slot_config_ops = Vec::new();
    let mut storage_slot_ops = Vec::new();
    let mut storage_item_ops: Vec<(usize, StorageItemOp)> = Vec::new();
    let mut factory_buffer_item_ops: Vec<(usize, FactoryBufferItemOp)> = Vec::new();
    let mut slot_item_ops: Vec<(usize, SlotItemOp)> = Vec::new();
    let mut power_buffer_adds = Vec::new();
    let mut power_buffer_removals = Vec::new();
    let mut power_buffer_drains = Vec::new();
    let mut compile_control = Vec::new();

    for (op_index, op) in pending.into_iter().enumerate() {
        match op {
            PendingOperation::AddFactory { pending_id, spec } => {
                factory_adds.push((op_index, pending_id, spec));
            }
            PendingOperation::AddPowerBuffer {
                pending_id,
                capacity,
                charge_rate,
            } => {
                power_buffer_adds.push((op_index, pending_id, capacity, charge_rate));
            }
            PendingOperation::RemovePowerBuffer { buffer } => {
                power_buffer_removals.push((op_index, buffer));
            }
            PendingOperation::DrainPowerBuffer {
                buffer,
                claimed_generation,
                amount,
            } => {
                power_buffer_drains.push((op_index, buffer, claimed_generation, amount));
            }
            PendingOperation::AddStorage { pending_id, spec } => {
                storage_adds.push((op_index, pending_id, spec));
            }
            PendingOperation::AddEdge { pending_id, spec } => {
                edge_adds.push((op_index, pending_id, spec));
            }
            PendingOperation::AddRouter { pending_id, spec } => {
                router_adds.push((op_index, pending_id, spec));
            }
            PendingOperation::RemoveFactory { factory, cascade } => {
                removals.push((op_index, RemovalOp::Factory(factory, cascade)));
            }
            PendingOperation::RemoveStorage { storage, cascade } => {
                removals.push((op_index, RemovalOp::Storage(storage, cascade)));
            }
            PendingOperation::RemoveRouter { router, cascade } => {
                removals.push((op_index, RemovalOp::Router(router, cascade)));
            }
            PendingOperation::RemoveSlotBank { bank, cascade } => {
                removals.push((op_index, RemovalOp::SlotBank(bank, cascade)));
            }
            PendingOperation::RemoveBelt { belt } => {
                removals.push((op_index, RemovalOp::Belt(belt)));
            }
            PendingOperation::ReconnectEdge {
                belt,
                new_from,
                new_to,
            } => {
                reconnects.push((op_index, belt, new_from, new_to));
            }
            PendingOperation::ResizeFactoryBuffers {
                factory,
                target_inputs,
                target_outputs,
            } => {
                recipe_ops.push((
                    op_index,
                    RecipeOp::Resize(factory, target_inputs, target_outputs),
                ));
            }
            PendingOperation::ResizeFluidBuffers {
                factory,
                target_consumers,
                target_producers,
                consumer_capacity,
                producer_capacity,
            } => {
                recipe_ops.push((
                    op_index,
                    RecipeOp::ResizeFluid(
                        factory,
                        target_consumers,
                        target_producers,
                        consumer_capacity,
                        producer_capacity,
                    ),
                ));
            }
            PendingOperation::SetFactoryRecipe {
                factory,
                recipe,
                ticks_per_cycle,
            } => {
                recipe_ops.push((op_index, RecipeOp::Set(factory, recipe, ticks_per_cycle)));
            }
            PendingOperation::SetFactoryRecipeWithBuffers {
                factory,
                recipe,
                ticks_per_cycle,
                consumer_capacity,
                producer_capacity,
            } => {
                recipe_ops.push((
                    op_index,
                    RecipeOp::SetWithBuffers(
                        factory,
                        recipe,
                        ticks_per_cycle,
                        consumer_capacity,
                        producer_capacity,
                    ),
                ));
            }
            PendingOperation::ClearFactoryRecipe { factory } => {
                recipe_ops.push((op_index, RecipeOp::Clear(factory)));
            }
            PendingOperation::ExtendBelt { belt, end, amount } => {
                belt_modifications.push((op_index, belt, end, amount, true)); // true = extend
            }
            PendingOperation::ShrinkBelt { belt, end, amount } => {
                belt_modifications.push((op_index, belt, end, amount, false)); // false = shrink
            }
            PendingOperation::AddSlotBank { pending_id, spec } => {
                slot_bank_adds.push((op_index, pending_id, spec));
            }
            PendingOperation::ReassignRouterPortKind {
                router,
                belt,
                target,
            } => {
                port_reassignments.push((op_index, router, belt, target));
            }
            PendingOperation::AddFluidNode { pending_id } => {
                fluid_node_adds.push((op_index, pending_id));
            }
            PendingOperation::RemoveFluidNode { node } => {
                fluid_node_removals.push((op_index, node));
            }
            PendingOperation::ConnectFluidNodes { a, b } => {
                fluid_node_connects.push((op_index, a, b));
            }
            PendingOperation::DisconnectFluidNodes { a, b } => {
                fluid_node_disconnects.push((op_index, a, b));
            }
            PendingOperation::AddTank {
                pending_id,
                node,
                capacity,
            } => {
                tank_adds.push((op_index, pending_id, node, capacity));
            }
            PendingOperation::RemoveTank { tank } => {
                tank_removals.push((op_index, tank));
            }
            PendingOperation::AddPassiveFluidSource { pending_id, rate } => {
                fluid_source_adds.push((op_index, pending_id, rate));
            }
            PendingOperation::RemovePassiveFluidSource { source } => {
                fluid_source_removals.push((op_index, source));
            }
            PendingOperation::AttachPassiveFluidSource { source, node } => {
                fluid_source_attaches.push((op_index, source, node));
            }
            PendingOperation::DetachPassiveFluidSource { source } => {
                fluid_source_detaches.push((op_index, source));
            }
            PendingOperation::ConnectFluidInput {
                factory,
                port,
                node,
            } => {
                fluid_port_input_connects.push((op_index, factory, port, node));
            }
            PendingOperation::DisconnectFluidInput { factory, port } => {
                fluid_port_input_disconnects.push((op_index, factory, port));
            }
            PendingOperation::ConnectFluidOutput {
                factory,
                port,
                node,
            } => {
                fluid_port_output_connects.push((op_index, factory, port, node));
            }
            PendingOperation::DisconnectFluidOutput { factory, port } => {
                fluid_port_output_disconnects.push((op_index, factory, port));
            }
            PendingOperation::SetSlotItemType {
                bank,
                slot,
                item_type,
            } => {
                slot_config_ops.push((op_index, SlotConfigOp::SetItemType(bank, slot, item_type)));
            }
            PendingOperation::SetSlotMode { bank, slot, mode } => {
                slot_config_ops.push((op_index, SlotConfigOp::SetMode(bank, slot, mode)));
            }
            PendingOperation::SetSlotBankLimitConfigId { bank, config_id } => {
                slot_config_ops.push((
                    op_index,
                    SlotConfigOp::SetSlotLimitConfigId(bank, config_id),
                ));
            }
            PendingOperation::SetStorageSlotLimitConfigId { storage, config_id } => {
                storage_slot_ops
                    .push((op_index, StorageSlotOp::SetLimitConfig(storage, config_id)));
            }
            PendingOperation::SetStorageMode { storage, mode } => {
                storage_slot_ops.push((op_index, StorageSlotOp::SetMode(storage, mode)));
            }
            PendingOperation::StoragePull {
                storage,
                max_stacks,
                stack_size,
            } => {
                storage_item_ops.push((
                    op_index,
                    StorageItemOp::Pull {
                        storage,
                        max_stacks,
                        stack_size,
                    },
                ));
            }
            PendingOperation::StorageSetSlot {
                storage,
                index,
                stack,
            } => {
                storage_item_ops.push((
                    op_index,
                    StorageItemOp::SetSlot {
                        storage,
                        index,
                        stack,
                    },
                ));
            }
            PendingOperation::StorageTakeSlot { storage, index } => {
                storage_item_ops.push((op_index, StorageItemOp::TakeSlot { storage, index }));
            }
            PendingOperation::StorageMoveStack { storage, from, to } => {
                storage_item_ops.push((op_index, StorageItemOp::MoveStack { storage, from, to }));
            }
            PendingOperation::StorageSplitStack {
                storage,
                from,
                count,
                to,
            } => {
                storage_item_ops.push((
                    op_index,
                    StorageItemOp::SplitStack {
                        storage,
                        from,
                        count,
                        to,
                    },
                ));
            }
            PendingOperation::StoragePushStacks { storage, stacks } => {
                storage_item_ops.push((op_index, StorageItemOp::PushStacks { storage, stacks }));
            }
            PendingOperation::FactoryBufferPush {
                factory,
                port,
                stack,
            } => {
                factory_buffer_item_ops.push((
                    op_index,
                    FactoryBufferItemOp::Push {
                        factory,
                        port,
                        stack,
                    },
                ));
            }
            PendingOperation::FactoryBufferPull {
                factory,
                port,
                count,
            } => {
                factory_buffer_item_ops.push((
                    op_index,
                    FactoryBufferItemOp::Pull {
                        factory,
                        port,
                        count,
                    },
                ));
            }
            PendingOperation::SlotAddItems {
                bank,
                slot,
                quantity,
            } => {
                slot_item_ops.push((
                    op_index,
                    SlotItemOp::Add {
                        bank,
                        slot,
                        quantity,
                    },
                ));
            }
            PendingOperation::SlotRemoveItems {
                bank,
                slot,
                quantity,
            } => {
                slot_item_ops.push((
                    op_index,
                    SlotItemOp::Remove {
                        bank,
                        slot,
                        quantity,
                    },
                ));
            }
            PendingOperation::CompileSegment { sticky } => {
                compile_control.push((op_index, CompileControlOp::Compile { sticky }));
            }
            PendingOperation::DecompileSegment => {
                compile_control.push((op_index, CompileControlOp::Decompile));
            }
        }
    }

    CategorizedOps {
        factory_adds,
        storage_adds,
        slot_bank_adds,
        router_adds,
        edge_adds,
        recipe_ops,
        belt_modifications,
        removals,
        reconnects,
        port_reassignments,
        fluid_node_adds,
        fluid_node_removals,
        fluid_node_connects,
        fluid_node_disconnects,
        tank_adds,
        tank_removals,
        fluid_source_adds,
        fluid_source_removals,
        fluid_source_attaches,
        fluid_source_detaches,
        fluid_port_input_connects,
        fluid_port_input_disconnects,
        fluid_port_output_connects,
        fluid_port_output_disconnects,
        slot_config_ops,
        storage_slot_ops,
        storage_item_ops,
        factory_buffer_item_ops,
        slot_item_ops,
        power_buffer_adds,
        power_buffer_removals,
        power_buffer_drains,
        compile_control,
    }
}

/// Adds a factory to the segment with pre-allocated buffers.
///
/// Factories own their internal buffers. Buffer count is max of:
/// - Recipe slots (input_requirements.len() / output_products.len())
/// - Declared connection count (num_inputs / num_outputs)
fn add_factory_to_segment(
    segment: &mut Segment,
    pending_id: PendingFactoryId,
    spec: FactorySpec,
    registry: &SlotLimitConfigRegistry,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    if registry.try_get(spec.slot_limit_config_id).is_none() {
        return Err(MutationError::InvalidSlotLimitConfigId {
            config_id: spec.slot_limit_config_id,
        });
    }
    // Entity-cap gate: validate every mint before touching state so the
    // add is atomic (no partial factory). One factory row, plus connection
    // buffers for max(recipe slots, io count) inputs+outputs (the recipe
    // buffers minted by `add_factory_with_buffers` plus the extra-io loop
    // below), plus one fluid consumer/producer buffer per fluid io entry.
    // `kind` names the first family without headroom (connection buffers run
    // ~2× factories, so they bind first in practice).
    let recipe_inputs = spec.recipe_input_count();
    let recipe_outputs = spec.recipe_output_count();
    let connection_buffer_mints =
        recipe_inputs.max(spec.num_inputs) + recipe_outputs.max(spec.num_outputs);
    require_capacity(segment.factory_arrays().has_capacity(), EntityKind::Factory)?;
    require_capacity_for(
        segment.connection_buffers.alive_count(),
        connection_buffer_mints,
        EntityKind::ConnectionBuffer,
    )?;
    require_capacity_for(
        segment.fluid_buffers.consumers.alive_count(),
        spec.fluid_inputs.len(),
        EntityKind::FluidConsumerBuffer,
    )?;
    require_capacity_for(
        segment.fluid_buffers.producers.alive_count(),
        spec.fluid_outputs.len(),
        EntityKind::FluidProducerBuffer,
    )?;
    let buffer_config = FactoryBufferConfig {
        slot_limit_config_id: spec.slot_limit_config_id,
        output_stack_size: spec.output_stack_size.map(|s| s as u16),
    };
    let factory_id =
        segment.add_factory_with_buffers(spec.to_config(), spec.ticks_per_cycle, buffer_config);

    // Allocate additional buffers if num_inputs/num_outputs exceeds recipe slot count
    let recipe_inputs = spec.recipe_input_count();
    let recipe_outputs = spec.recipe_output_count();
    if spec.num_inputs > recipe_inputs {
        let extra_count = spec.num_inputs - recipe_inputs;
        for _ in 0..extra_count {
            let bid = segment
                .connection_buffers
                .allocate_input_item(spec.slot_limit_config_id, BufferFilter::RejectAll);
            segment.factory_arrays.add_input_buffer_id(factory_id, bid);
        }
    }
    if spec.num_outputs > recipe_outputs {
        let extra_count = spec.num_outputs - recipe_outputs;
        for _ in 0..extra_count {
            let bid = segment.connection_buffers.allocate_output_item(
                spec.slot_limit_config_id,
                spec.output_stack_size.map(|s| s as u16),
                BufferFilter::RejectAll,
            );
            segment.factory_arrays.add_output_buffer_id(factory_id, bid);
        }
    }

    // Allocate fluid buffers in segment's FluidBuffers
    // Buffers start unattached; network attachment is a separate operation.
    if !spec.fluid_inputs.is_empty() {
        let consumer_ids: Vec<_> = spec
            .fluid_inputs
            .iter()
            .map(|req| {
                segment.fluid_buffers_mut().add_consumer(
                    req.buffer_capacity,
                    req.volume_per_cycle,
                    spec.ticks_per_cycle,
                    req.fluid_type,
                )
            })
            .collect();
        for &cid in &consumer_ids {
            segment
                .fluid_buffers_mut()
                .register_consumer_owner(cid, factory_id);
        }
        segment
            .factory_arrays
            .set_fluid_consumer_ids(factory_id, &consumer_ids);
    }
    if !spec.fluid_outputs.is_empty() {
        let producer_ids: Vec<_> = spec
            .fluid_outputs
            .iter()
            .map(|req| {
                segment.fluid_buffers_mut().add_producer(
                    req.buffer_capacity,
                    req.volume_per_cycle,
                    req.fluid_type,
                )
            })
            .collect();
        for &pid in &producer_ids {
            segment
                .fluid_buffers_mut()
                .register_producer_owner(pid, factory_id);
        }
        segment
            .factory_arrays
            .set_fluid_producer_ids(factory_id, &producer_ids);
    }

    let generation = segment
        .factory_arrays()
        .generation(factory_id.idx())
        .expect("slot just allocated has a generation");
    set_slot(
        &mut result.added_factories,
        pending_id.0,
        (factory_id, generation),
    );
    Ok(())
}

/// Adds a storage container to the segment.
fn add_storage_to_segment(
    segment: &mut Segment,
    pending_id: PendingStorageId,
    spec: StorageSpec,
    registry: &SlotLimitConfigRegistry,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let config = registry.try_get(spec.slot_limit_config_id).ok_or(
        MutationError::InvalidSlotLimitConfigId {
            config_id: spec.slot_limit_config_id,
        },
    )?;
    // Entity-cap gate: one storage row.
    require_capacity(segment.storage_arrays().has_capacity(), EntityKind::Storage)?;
    let mut storage = Storage::new(spec.capacity, spec.slot_limit_config_id);
    storage.set_mode(spec.mode);
    if let Some(override_size) = spec.output_stack_size {
        storage.set_output_stack_size_override(Some(override_size as u16));
    }
    for stack in spec.initial_contents {
        // Push item_count items (not multiplicity - multiplicity is for batch representation)
        storage.push(stack.item_type, stack.item_count, config);
    }
    let storage_id = segment.add_storage(storage);
    let generation = segment
        .storage_arrays()
        .generation(storage_id.idx())
        .expect("slot just allocated has a generation");
    set_slot(
        &mut result.added_storages,
        pending_id.0,
        (storage_id, generation),
    );
    Ok(())
}

/// Adds a slot bank to the segment.
///
/// Mints exactly one `SlotBankId` — the `u16` bank row (the bank row
/// is `u16` and cap-subject; its per-bank `SlotId`s are `u32` and exempt). The
/// per-bank slot connection buffers are minted later by edge/reconnect endpoint
/// resolution, not here, and `spec.seed` (the opaque `factory_spatial::
/// TransportSeed` consumer payload) mints no core id — the closed core never
/// reads it (the consumer mirrors it into its spatial index via
/// `SpatialSim::commit_segment_batch_paired`), so the sole cap concern is the
/// bank row.
fn add_slot_bank_to_segment(
    segment: &mut Segment,
    pending_id: PendingSlotBankId,
    spec: SlotBankSpec,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Entity-cap gate: one slot-bank row.
    require_capacity(
        segment.port_state().slot_banks().has_capacity(),
        EntityKind::SlotBank,
    )?;
    let slot_bank_ref = segment.add_slot_bank(spec.config);
    let generation = segment
        .port_state
        .slot_banks()
        .generation(slot_bank_ref.local.idx())
        .expect("slot just allocated has a generation");
    set_slot(
        &mut result.added_slot_banks,
        pending_id.0,
        (slot_bank_ref.local, generation),
    );
    Ok(())
}

/// Adds a fluid node to the segment in its own singleton network.
/// The `FluidNetAlloc` inside `fluid_graph_add_node` materializes the new
/// `FluidNetwork` in `fluid_networks` at the same instant the graph mints
/// the id, so no post-insert is needed here.
fn add_fluid_node_to_segment(
    segment: &mut Segment,
    pending_id: PendingFluidNodeId,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Entity-cap gate: a node-add mints exactly one fluid node
    // plus its singleton fluid network. `fluid_graph_add_node` pre-checks both
    // caps and mints nothing on failure, naming the family that ran out (the
    // network side is an arm-level headroom bound; the node side is the fallible
    // graph mint). The typed error rides the wire as `EntityCapExceeded`.
    let (node_id, _network_id) = segment
        .fluid_graph_add_node()
        .map_err(|kind| MutationError::EntityCapExceeded { kind })?;
    // Stamp the slot's real generation onto the wire ref. Fresh slots are
    // `ZERO`; a reused (freed-then-readded) slot carries its bumped value, so a
    // client's later `FluidNodeIdRef::External { id, generation }` claim is
    // validated against the live sidecar by
    // `Universe::validate_fluid_node_ref`.
    let generation = segment
        .fluid_node_graph()
        .node_generation(node_id)
        .expect("freshly added fluid node has a generation")
        .raw();
    set_slot(
        &mut result.added_fluid_nodes,
        pending_id.0,
        (node_id, generation),
    );
    Ok(())
}

/// Applies a queued `RemoveFluidNode`. Resolves the ref, then delegates to
/// the shared segment-local helper that also powers
/// `Universe::remove_fluid_node`. Returns `MutationError::FluidNodeOperationFailed`
/// if the node still has attached entities or the ref points at a pending
/// add that failed earlier in the batch.
fn apply_fluid_node_removal(
    segment: &mut Segment,
    node_ref: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(node_id) = node_ref.resolve(&result.added_fluid_nodes) else {
        // The add this ref depends on failed earlier in the batch or was
        // never submitted — treat as silent skip, matching factory/storage removal
        // semantics for unresolvable pending refs.
        return Ok(());
    };
    // Entity-cap gate: removing a node that bridges its neighbours
    // re-mints one fresh network per surviving connected component — at most
    // `degree(node)` of them (component recompute). The freed old network is not
    // credited (conservative pre-mutation bound), and the infallible
    // `FluidNetAlloc` seam is never reached at the cap.
    let degree = segment.fluid_node_graph().node_degree(node_id);
    require_capacity(
        segment.fluid_networks_have_headroom(degree),
        EntityKind::FluidNetwork,
    )?;
    let removal = super::fluid_api::remove_fluid_node_from_segment(segment, node_id)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    result.removed_fluid_nodes.push((node_id, removal));
    Ok(())
}

/// Applies a queued `ConnectFluidNodes`. Resolves both refs, then delegates
/// to the shared segment-local helper that also powers
/// `Universe::connect_fluid_nodes`. Pending refs whose add failed
/// earlier in the batch silently skip — matches the
/// `apply_fluid_node_removal` convention for unresolvable pending refs.
fn apply_fluid_node_connect(
    segment: &mut Segment,
    a: BuilderFluidNodeRef,
    b: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let (Some(a_id), Some(b_id)) = (
        a.resolve(&result.added_fluid_nodes),
        b.resolve(&result.added_fluid_nodes),
    ) else {
        return Ok(());
    };
    let connection = super::fluid_api::connect_fluid_nodes_in_segment(segment, a_id, b_id)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    result.fluid_connections.push(connection);
    Ok(())
}

/// Applies a queued `DisconnectFluidNodes`. Resolves both refs, then delegates
/// to the shared segment-local helper that also powers
/// `Universe::disconnect_fluid_nodes`.
fn apply_fluid_node_disconnect(
    segment: &mut Segment,
    a: BuilderFluidNodeRef,
    b: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let (Some(a_id), Some(b_id)) = (
        a.resolve(&result.added_fluid_nodes),
        b.resolve(&result.added_fluid_nodes),
    ) else {
        return Ok(());
    };
    // Entity-cap gate: a disconnect that splits the network re-mints
    // exactly ONE fresh network for the split-off component (the other keeps the
    // original id); a no-op disconnect mints nothing. `disconnect_nodes`
    // confirms the exact bound of 1, tighter than a conservative
    // "<= 2". The infallible allocator seam is never reached at the cap.
    require_capacity(
        segment.fluid_networks_have_headroom(1),
        EntityKind::FluidNetwork,
    )?;
    let disconnection = super::fluid_api::disconnect_fluid_nodes_in_segment(segment, a_id, b_id)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    result.fluid_disconnections.push(disconnection);
    Ok(())
}

/// Applies a queued `AddTank`. Resolves the node ref, delegates to the
/// shared segment-local helper, and records the new tank id + generation
/// in `CommitResult`. A silent skip when the node ref can't be resolved
/// (e.g. an upstream `AddFluidNode` failed) matches the
/// convention established by `apply_fluid_node_connect`.
fn apply_tank_add(
    segment: &mut Segment,
    pending_id: PendingFluidTankId,
    node: BuilderFluidNodeRef,
    capacity: FluidVolume,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(node_id) = node.resolve(&result.added_fluid_nodes) else {
        return Ok(());
    };
    // Entity-cap gate: AddTank mints one `FluidTankId`.
    require_capacity(segment.fluid_tanks().has_capacity(), EntityKind::FluidTank)?;
    let (tank_id, generation) =
        super::fluid_api::add_tank_to_segment(segment, node_id, capacity)
            .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    set_slot(
        &mut result.added_fluid_tanks,
        pending_id.0,
        (tank_id, generation),
    );
    Ok(())
}

/// Applies a queued `RemoveTank`. Resolves the tank ref, delegates to the
/// shared segment-local helper, and records the removed tank's capacity.
fn apply_tank_removal(
    segment: &mut Segment,
    tank_ref: BuilderFluidTankRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(tank_id) = tank_ref.resolve(&result.added_fluid_tanks) else {
        return Ok(());
    };
    let capacity = super::fluid_api::remove_tank_from_segment(segment, tank_id)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    // `remove_tank_from_segment` already set the cache-removal bit via the
    // bitmap arg threaded into `FluidTankArrays::remove`.
    result.removed_tanks.push((tank_id, capacity));
    Ok(())
}

/// Applies a queued `AddPassiveFluidSource`. Delegates to the shared helper
/// and records the new source id + its sidecar generation in `CommitResult`.
/// Sources are allocated unattached; a later attach op binds them to a node.
fn apply_passive_fluid_source_add(
    segment: &mut Segment,
    pending_id: PendingPassiveFluidSourceId,
    rate: FluidRate,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Entity-cap gate: AddPassiveFluidSource mints one
    // `PassiveFluidSourceId`.
    require_capacity(
        segment.fluid_sources().has_capacity(),
        EntityKind::FluidSource,
    )?;
    let (source_id, generation) =
        super::fluid_api::add_passive_fluid_source_to_segment(segment, rate);
    set_slot(
        &mut result.added_fluid_sources,
        pending_id.0,
        (source_id, generation),
    );
    Ok(())
}

/// Applies a queued `RemovePassiveFluidSource`. Resolves the ref, delegates
/// to the shared helper, and records the returned rate so the direct-path
/// shim can surface it.
fn apply_passive_fluid_source_removal(
    segment: &mut Segment,
    source_ref: BuilderPassiveFluidSourceRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(source_id) = source_ref.resolve(&result.added_fluid_sources) else {
        return Ok(());
    };
    let rate = super::fluid_api::remove_passive_fluid_source_from_segment(segment, source_id)
        .map_err(|source| MutationError::PassiveFluidSourceOperationFailed { source })?;
    result.removed_fluid_sources.push((source_id, rate));
    Ok(())
}

/// Applies a queued `AttachPassiveFluidSource`. Resolves both refs
/// (source + target node) and delegates. Source refs resolve against
/// `added_fluid_sources`; node refs resolve against `added_fluid_nodes`.
/// Returns `FluidNodeOperationFailed` on error (attach returns
/// `FluidNodeError`, not `PassiveFluidSourceError`).
fn apply_passive_fluid_source_attach(
    segment: &mut Segment,
    source_ref: BuilderPassiveFluidSourceRef,
    node_ref: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let (Some(source_id), Some(node_id)) = (
        source_ref.resolve(&result.added_fluid_sources),
        node_ref.resolve(&result.added_fluid_nodes),
    ) else {
        return Ok(());
    };
    super::fluid_api::attach_passive_fluid_source_to_segment(segment, source_id, node_id)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    Ok(())
}

/// Applies a queued `DetachPassiveFluidSource`. Resolves the ref and
/// delegates. Returns `PassiveFluidSourceOperationFailed` on error (detach
/// returns `PassiveFluidSourceError`, with variants `SourceNotFound` and
/// `NotAttached`).
fn apply_passive_fluid_source_detach(
    segment: &mut Segment,
    source_ref: BuilderPassiveFluidSourceRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(source_id) = source_ref.resolve(&result.added_fluid_sources) else {
        return Ok(());
    };
    super::fluid_api::detach_passive_fluid_source_from_segment(segment, source_id)
        .map_err(|source| MutationError::PassiveFluidSourceOperationFailed { source })?;
    Ok(())
}

/// Applies a queued `ConnectFluidInput`. Silent skip if either ref is
/// unresolved (pending factory or pending node add failed earlier in
/// the batch).
fn apply_fluid_port_input_connect(
    segment: &mut Segment,
    factory: BuilderFactoryRef,
    port: u8,
    node: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let (Some(factory_id), Some(node_id)) = (
        factory.resolve(&result.added_factories),
        node.resolve(&result.added_fluid_nodes),
    ) else {
        return Ok(());
    };
    // The implicit-node mint inside the helper is entity-cap gated;
    // promote a cap failure to the top-level `EntityCapExceeded` so it rides the
    // wire structured (zero partial materialization is guaranteed by
    // `fluid_graph_add_node` checking before it mints).
    let connection =
        super::fluid_api::connect_fluid_input_to_segment(segment, factory_id, port, node_id)
            .map_err(fluid_node_error_to_mutation)?;
    result.fluid_port_connections.push(connection);
    Ok(())
}

/// Applies a queued `DisconnectFluidInput`.
fn apply_fluid_port_input_disconnect(
    segment: &mut Segment,
    factory: BuilderFactoryRef,
    port: u8,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(factory_id) = factory.resolve(&result.added_factories) else {
        return Ok(());
    };
    // Entity-cap gate (review C3): removing the implicit node that hosts
    // this port recomputes components and mints up to `node_degree` fresh
    // networks BEFORE freeing the old one (mint-before-free, same as
    // `RemoveFluidNode` — which is already gated). Pre-check that headroom; if
    // the port isn't connected the lookup returns `None`, the disconnect errors
    // with no mint, and we skip the gate.
    if let Some(implicit_node) = segment
        .fluid_node_graph
        .node_for_entity(factory_types::FluidEntityId::FactoryInput(factory_id, port))
    {
        let degree = segment.fluid_node_graph.node_degree(implicit_node);
        require_capacity(
            segment.fluid_networks_have_headroom(degree),
            EntityKind::FluidNetwork,
        )?;
    }
    let removal = super::fluid_api::disconnect_fluid_input_from_segment(segment, factory_id, port)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    result.fluid_port_disconnections.push(removal);
    Ok(())
}

/// Applies a queued `ConnectFluidOutput`. Mirror of
/// `apply_fluid_port_input_connect` for producer buffers.
fn apply_fluid_port_output_connect(
    segment: &mut Segment,
    factory: BuilderFactoryRef,
    port: u8,
    node: BuilderFluidNodeRef,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let (Some(factory_id), Some(node_id)) = (
        factory.resolve(&result.added_factories),
        node.resolve(&result.added_fluid_nodes),
    ) else {
        return Ok(());
    };
    // See `apply_fluid_port_input_connect`: promote the implicit-node cap
    // failure so it surfaces structured on the wire.
    let connection =
        super::fluid_api::connect_fluid_output_to_segment(segment, factory_id, port, node_id)
            .map_err(fluid_node_error_to_mutation)?;
    result.fluid_port_connections.push(connection);
    Ok(())
}

/// Applies a queued `DisconnectFluidOutput`.
fn apply_fluid_port_output_disconnect(
    segment: &mut Segment,
    factory: BuilderFactoryRef,
    port: u8,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    let Some(factory_id) = factory.resolve(&result.added_factories) else {
        return Ok(());
    };
    // Entity-cap gate (review C3): see `apply_fluid_port_input_disconnect`
    // — removing the implicit node mints up to `node_degree` fresh networks
    // before freeing the old one.
    if let Some(implicit_node) =
        segment
            .fluid_node_graph
            .node_for_entity(factory_types::FluidEntityId::FactoryOutput(
                factory_id, port,
            ))
    {
        let degree = segment.fluid_node_graph.node_degree(implicit_node);
        require_capacity(
            segment.fluid_networks_have_headroom(degree),
            EntityKind::FluidNetwork,
        )?;
    }
    let removal = super::fluid_api::disconnect_fluid_output_from_segment(segment, factory_id, port)
        .map_err(|source| MutationError::FluidNodeOperationFailed { source })?;
    result.fluid_port_disconnections.push(removal);
    Ok(())
}

/// Adds a router to the segment with pre-allocated stack buffers.
///
/// Routers start with empty port lists. Buffers are pre-allocated and stored
/// in `RouterArrays::preallocated_buffers` so they persist for later runtime
/// connection. Ports are only registered (via append_port) when a belt connects.
///
/// Mints one `RouterId` plus one stack `ConnectionBufferId` per spec port
/// (Σ of the four port counts), all up front — the entity-cap gate
/// pre-checks both before any mutation so the arm is atomic.
fn add_router_to_segment(
    segment: &mut Segment,
    pending_id: PendingRouterId,
    spec: RouterSpec,
    result: &mut CommitResult,
    routers_to_wake: &mut Vec<RouterId>,
) -> Result<(), MutationError> {
    let stack_buffer_mints = spec.priority_input_count
        + spec.rr_input_count
        + spec.priority_output_count
        + spec.rr_output_count;
    require_capacity(segment.router_arrays().has_capacity(), EntityKind::Router)?;
    require_capacity_for(
        segment.connection_buffers.alive_count(),
        stack_buffer_mints,
        EntityKind::ConnectionBuffer,
    )?;
    let router_id = segment.router_arrays.add_buffer_only();

    // Pre-allocate stack buffers and store them in the router
    let port_groups: [(RouterPort, usize); 4] = [
        (RouterPort::PRIORITY_INPUT, spec.priority_input_count),
        (RouterPort::RR_INPUT, spec.rr_input_count),
        (RouterPort::PRIORITY_OUTPUT, spec.priority_output_count),
        (RouterPort::RR_OUTPUT, spec.rr_output_count),
    ];
    for (port, count) in port_groups {
        for _ in 0..count {
            let buffer_id = if port.is_input() {
                segment.connection_buffers.allocate_input_stack()
            } else {
                segment.connection_buffers.allocate_output_stack()
            };
            segment
                .router_arrays
                .store_preallocated_buffer(router_id, port, buffer_id);
        }
    }

    let router_generation = segment
        .router_arrays()
        .generation(router_id.idx())
        .expect("slot just allocated has a generation");
    set_slot(
        &mut result.added_routers,
        pending_id.0,
        (router_id, router_generation.raw()),
    );

    if spec.priority_input_count > 0
        || spec.rr_input_count > 0
        || spec.priority_output_count > 0
        || spec.rr_output_count > 0
    {
        routers_to_wake.push(router_id);
    }
    Ok(())
}

/// Adds an edge (belt) to the segment.
///
/// All endpoint types (buffered nodes, routers, dangling) are handled uniformly.
/// Returns `EdgeAddError` on failure so the caller can tombstone the belt.
fn add_edge_to_segment(
    segment: &mut Segment,
    pending_id: PendingBeltId,
    spec: BuilderPendingEdgeSpec,
    result: &mut CommitResult,
    routers_to_wake: &mut Vec<RouterId>,
    factories_to_wake: &mut Vec<FactoryId>,
) -> Result<(), EdgeAddError> {
    let belt = Belt::new(spec.belt_length, spec.belt_speed);
    let belt_id = segment.add_belt(belt);

    // Track existing routers connected for waking
    for endpoint in [&spec.from, &spec.to] {
        if let BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::Router {
            router: BuilderRouterRef::Existing(router_id),
            ..
        }) = endpoint
        {
            routers_to_wake.push(*router_id);
        }
    }

    // Resolve each endpoint
    let from_resolved = resolve_belt_endpoint(segment, &spec.from, result, false)
        .map_err(|error| EdgeAddError { belt_id, error })?;
    let to_resolved = resolve_belt_endpoint(segment, &spec.to, result, true)
        .map_err(|error| EdgeAddError { belt_id, error })?;

    // Track source-side factories for waking (may be output-blocked and sleeping)
    if let Some((ref from_handle, _)) = from_resolved
        && let GraphNode::Factory(fid) = from_handle.node
    {
        factories_to_wake.push(fid);
    }

    let graph_edge = match (from_resolved, to_resolved) {
        (Some((from_handle, from_buf)), Some((to_handle, to_buf))) => GraphEdge::new(
            belt_id,
            GraphEndpoint::new(from_handle, from_buf),
            GraphEndpoint::new(to_handle, to_buf),
        ),
        (Some((from_handle, from_buf)), None) => {
            GraphEdge::dangling_from_source(belt_id, GraphEndpoint::new(from_handle, from_buf))
        }
        (None, Some((to_handle, to_buf))) => {
            GraphEdge::dangling_to_sink(belt_id, GraphEndpoint::new(to_handle, to_buf))
        }
        (None, None) => GraphEdge::disconnected(belt_id),
    };

    segment.add_graph_edge(graph_edge);
    segment.mark_belt_dirty(belt_id);
    let belt_generation = segment
        .belt_sleep_arrays()
        .generation(belt_id.idx())
        .expect("slot just allocated has a generation");
    set_slot(
        &mut result.added_belts,
        pending_id.0,
        (belt_id, belt_generation.raw()),
    );
    Ok(())
}

/// Applies a recipe modification operation (resize, set, or clear).
///
/// Skips factories that were removed in the same mutation batch (returns `Ok(())`).
fn apply_recipe_op(
    segment: &mut Segment,
    recipe_op: RecipeOp,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Resolve the factory ref against the pending→real map. Falling through
    // to `Ok(())` here matches the existing "skip factories that were removed
    // in this same mutation batch" behavior and covers the case where a
    // `AddFactory` earlier in the batch failed.
    let Some(id) = recipe_op.factory_ref().resolve(&result.added_factories) else {
        return Ok(());
    };
    match recipe_op {
        RecipeOp::Resize(_, target_inputs, target_outputs) => {
            // Skip factories that were removed in this same mutation batch
            if !segment.factory_arrays().is_valid(id) {
                return Ok(());
            }
            apply_resize_factory_buffers_inner(segment, id, target_inputs, target_outputs, result)
        }
        RecipeOp::ResizeFluid(
            _,
            target_consumers,
            target_producers,
            consumer_capacity,
            producer_capacity,
        ) => {
            if !segment.factory_arrays().is_valid(id) {
                return Ok(());
            }
            apply_resize_fluid_buffers_inner(
                segment,
                id,
                target_consumers,
                target_producers,
                consumer_capacity,
                producer_capacity,
                result,
            )
        }
        RecipeOp::Set(_, recipe, ticks_per_cycle) => {
            if !segment.factory_arrays().is_valid(id) {
                return Ok(());
            }
            apply_set_factory_recipe_inner(segment, id, recipe, ticks_per_cycle, result)
        }
        RecipeOp::SetWithBuffers(
            _,
            recipe,
            ticks_per_cycle,
            consumer_capacity,
            producer_capacity,
        ) => {
            // Atomic "resize buffers + set recipe" — single op_index, single
            // op_results slot. Replaces the prior multi-push expansion that
            // broke wire-side `op_results` re-keying when the wire batch
            // mixed `SetFactoryRecipeWithBuffers` with overlay-tracked ops.
            // Fail-fast: if any sub-step errors, the later steps don't run
            // and the failure surfaces against this single op_index.
            if !segment.factory_arrays().is_valid(id) {
                return Ok(());
            }
            let num_inputs = recipe.input_requirements.len();
            let num_outputs = recipe.output_products.len();
            let num_fluid_in = recipe.fluid_inputs.len();
            let num_fluid_out = recipe.fluid_outputs.len();
            apply_resize_factory_buffers_inner(segment, id, num_inputs, num_outputs, result)?;
            apply_resize_fluid_buffers_inner(
                segment,
                id,
                num_fluid_in,
                num_fluid_out,
                consumer_capacity,
                producer_capacity,
                result,
            )?;
            apply_set_factory_recipe_inner(segment, id, recipe, ticks_per_cycle, result)
        }
        RecipeOp::Clear(_) => {
            if !segment.factory_arrays().is_valid(id) {
                return Ok(());
            }
            apply_clear_factory_recipe_inner(segment, id, result)
        }
    }
}

/// Body of the `RecipeOp::Resize` apply path, factored out so
/// `RecipeOp::SetWithBuffers` can chain it with `_fluid` and `_set`
/// without duplicating ~80 lines of buffer-displacement / dangling-belt
/// cleanup. Caller has already validated that `id` is a live factory.
fn apply_resize_factory_buffers_inner(
    segment: &mut Segment,
    id: FactoryId,
    target_inputs: usize,
    target_outputs: usize,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Entity-cap gate: a grow appends one connection buffer per added
    // input/output slot. Inputs and outputs share ONE `connection_buffers` pool,
    // and `resize_buffers` executes shrink-in → grow-in → shrink-out → grow-out
    // — so the input grow appends BEFORE the output shrink frees. Crediting the
    // pooled output-shrink against the input-grow (a single `live - shrunk +
    // grown` gate) is non-conservative when inputs grow while outputs shrink: the
    // transient peak is `live - shrunk_inputs + grown_inputs`, which can hit the
    // cap even though the net fits (review C1). Two peaks must each fit:
    //   (1) input phase:  live − shrunk_inputs + grown_inputs
    //   (2) net / final:  live − (shrunk_inputs + shrunk_outputs) + grown
    // Within a dimension grow XOR shrink holds, so each phase only ever draws on
    // its own dimension's shrink credit. `id` is validated live by the caller.
    let cur_inputs = segment.factory_arrays().input_buffer_ids(id).len();
    let cur_outputs = segment.factory_arrays().output_buffer_ids(id).len();
    let grown_inputs = target_inputs.saturating_sub(cur_inputs);
    let grown_outputs = target_outputs.saturating_sub(cur_outputs);
    let shrunk_inputs = cur_inputs.saturating_sub(target_inputs);
    let shrunk_outputs = cur_outputs.saturating_sub(target_outputs);
    let live = segment.connection_buffers.alive_count();
    // (1) input-phase peak (grow-inputs runs before shrink-outputs frees).
    require_capacity_for(
        live.saturating_sub(shrunk_inputs),
        grown_inputs,
        EntityKind::ConnectionBuffer,
    )?;
    // (2) net/final count.
    require_capacity_for(
        live.saturating_sub(shrunk_inputs + shrunk_outputs),
        grown_inputs + grown_outputs,
        EntityKind::ConnectionBuffer,
    )?;
    let r = segment
        .resize_factory_buffers(id, target_inputs, target_outputs, BufferParams::default())
        .map_err(|source| MutationError::RecipeOperationFailed {
            factory: id,
            source,
        })?;

    // Disconnect graph edges that reference removed buffers.
    // Without this, belts would hold stale BufferRef::Buffer(id)
    // references to deallocated connection buffer slots.
    let removed_buffer_refs: Vec<BufferRef> = r
        .removed_inputs
        .iter()
        .chain(r.removed_outputs.iter())
        .map(|&buf_id| BufferRef::Buffer(buf_id))
        .collect();

    if !removed_buffer_refs.is_empty() {
        let next_tick = segment.current_tick + 1;
        let affected_belts: Vec<BeltId> = segment
            .graph_edges()
            .iter()
            .filter(|e| {
                e.from_buffer()
                    .as_ref()
                    .is_some_and(|b| removed_buffer_refs.contains(b))
                    || e.to_buffer()
                        .as_ref()
                        .is_some_and(|b| removed_buffer_refs.contains(b))
            })
            .map(|e| e.belt)
            .collect();

        for belt_id in affected_belts {
            if let Some(edge) = segment.graph_edge_mut(belt_id) {
                if edge
                    .from_buffer()
                    .as_ref()
                    .is_some_and(|b| removed_buffer_refs.contains(b))
                {
                    edge.disconnect_source();
                }
                if edge
                    .to_buffer()
                    .as_ref()
                    .is_some_and(|b| removed_buffer_refs.contains(b))
                {
                    edge.disconnect_sink();
                }
            }
            // wake folds in the dirty mark — endpoint disconnect is
            // exactly the kind of topology change the belt cache
            // needs to observe.
            segment
                .belt_sleep_arrays
                .wake(belt_id, next_tick, Some(&mut segment.cache_tracking));
        }
    }

    for ds in &r.displaced_inputs {
        result.item_loss.factory_buffers.push((
            id,
            vec![Stack {
                item_type: ds.item_type,
                item_count: ds.count,
            }],
        ));
    }
    for ds in &r.displaced_outputs {
        result.item_loss.factory_buffers.push((
            id,
            vec![Stack {
                item_type: ds.item_type,
                item_count: ds.count,
            }],
        ));
    }
    result.recipe_changes.push(RecipeChangeInfo::BufferResize {
        factory: id,
        new_input_buffers: r.new_input_buffers,
        new_output_buffers: r.new_output_buffers,
        removed_input_buffers: r.removed_inputs,
        removed_output_buffers: r.removed_outputs,
        displaced_inputs: r.displaced_inputs,
        displaced_outputs: r.displaced_outputs,
    });
    segment.mark_factory_dirty(id);
    // Buffer IDs only change on resize (not push/pull, set/clear).
    // Drives the client cache's buffer-ID invalidation directly,
    // letting `apply_dirty_caches` skip a per-dirty-factory
    // slice-compare on the hot push/pull path.
    segment.mark_factory_buffer_ids_changed(id);
    Ok(())
}

/// Body of the `RecipeOp::ResizeFluid` apply path. Symmetric extraction
/// to [`apply_resize_factory_buffers_inner`]; chained from
/// `RecipeOp::SetWithBuffers` to keep the atomic SFRWB single-op_index
/// contract intact. Caller has validated `id` is live.
///
/// No offline reporting here — resize alone doesn't change config or
/// online state. If resize causes the factory to stall, `batch_exec`
/// transitions it offline and reports the old rates.
fn apply_resize_fluid_buffers_inner(
    segment: &mut Segment,
    id: FactoryId,
    target_consumers: usize,
    target_producers: usize,
    consumer_capacity: CompactFluidVolume,
    producer_capacity: CompactFluidVolume,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Entity-cap gate: grows mint one consumer/producer fluid buffer per
    // added slot (same shrink-credit gate as the item-buffer resize).
    // Consumers and producers are independent containers, so each is checked
    // against its own headroom. `id` is validated live by the caller.
    let cur_consumers = segment.factory_arrays().fluid_consumer_ids(id).len();
    let cur_producers = segment.factory_arrays().fluid_producer_ids(id).len();
    require_capacity_for(
        segment
            .fluid_buffers
            .consumers
            .alive_count()
            .saturating_sub(cur_consumers.saturating_sub(target_consumers)),
        target_consumers.saturating_sub(cur_consumers),
        EntityKind::FluidConsumerBuffer,
    )?;
    require_capacity_for(
        segment
            .fluid_buffers
            .producers
            .alive_count()
            .saturating_sub(cur_producers.saturating_sub(target_producers)),
        target_producers.saturating_sub(cur_producers),
        EntityKind::FluidProducerBuffer,
    )?;
    let r = segment
        .resize_fluid_buffers(
            id,
            target_consumers,
            target_producers,
            consumer_capacity,
            producer_capacity,
        )
        .map_err(|source| MutationError::RecipeOperationFailed {
            factory: id,
            source,
        })?;

    for (cid, nid) in &r.removed_consumer_networks {
        if let Some(network) = segment.fluid_networks.get_mut(*nid) {
            network.remove_consumer(*cid);
        }
    }
    for (pid, nid, vpc) in &r.removed_producer_networks {
        if let Some(network) = segment.fluid_networks.get_mut(*nid) {
            network.remove_producer(*pid);
            // shed the removed row's pool_capacity contribution
            // (attach registered its then-current vpc; membership-only
            // removal left the stored capacity overstated). The clamp
            // inside `remove_tank_capacity` handles any displaced level.
            network.remove_tank_capacity(*vpc as FluidVolume);
        }
    }

    result
        .recipe_changes
        .push(RecipeChangeInfo::FluidBufferResize {
            factory: id,
            new_consumers: r.new_consumers,
            new_producers: r.new_producers,
            removed_consumers: r.removed_consumers,
            removed_producers: r.removed_producers,
            displaced_consumers: r.displaced_consumers,
            displaced_producers: r.displaced_producers,
        });
    segment.mark_factory_dirty(id);
    segment.mark_factory_buffer_ids_changed(id);
    Ok(())
}

/// Body of the `RecipeOp::Set` apply path, factored out for chaining
/// from `RecipeOp::SetWithBuffers`. Caller has validated `id` is live.
fn apply_set_factory_recipe_inner(
    segment: &mut Segment,
    id: FactoryId,
    recipe: Recipe,
    ticks_per_cycle: u16,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    collect_power_offline_reports(segment, id, result);
    collect_fluid_offline_reports(segment, id, result);
    let r = segment
        .set_factory_recipe(id, recipe, ticks_per_cycle)
        .map_err(|source| MutationError::RecipeOperationFailed {
            factory: id,
            source,
        })?;

    // keep pool_capacity current across in-place vpc changes on
    // attached producer rows (rewrite / reactivation / deactivation).
    // Attach registered the then-current vpc; the *rate* half of the
    // bookkeeping re-establishes itself via the offline-report +
    // next-online cycle, but capacity has no such healing path — apply the
    // deltas here, where the segment's fluid_networks are in reach.
    for &(nid, old_vpc, new_vpc) in &r.attached_producer_vpc_deltas {
        if let Some(network) = segment.fluid_networks.get_mut(nid) {
            if new_vpc > old_vpc {
                network.add_tank_capacity((new_vpc - old_vpc) as FluidVolume);
            } else {
                // Clamps pool_level to the shrunk capacity.
                network.remove_tank_capacity((old_vpc - new_vpc) as FluidVolume);
            }
        }
    }

    for ds in &r.displaced_inputs {
        result.item_loss.factory_buffers.push((
            id,
            vec![Stack {
                item_type: ds.item_type,
                item_count: ds.count,
            }],
        ));
    }
    for ds in &r.displaced_outputs {
        result.item_loss.factory_buffers.push((
            id,
            vec![Stack {
                item_type: ds.item_type,
                item_count: ds.count,
            }],
        ));
    }
    result.recipe_changes.push(RecipeChangeInfo::Set {
        factory: id,
        displaced_inputs: r.displaced_inputs,
        displaced_outputs: r.displaced_outputs,
        displaced_fluid_inputs: r.displaced_fluid_inputs,
        displaced_fluid_outputs: r.displaced_fluid_outputs,
    });
    segment.mark_factory_dirty(id);
    Ok(())
}

/// Body of the `RecipeOp::Clear` apply path. Caller has validated
/// `id` is live.
///
/// No `mark_factory_dirty(id)` — `clear_factory_recipe` wakes the
/// factory via `factory_arrays.wake`, which folds the dirty mark into
/// the schedule transition.
fn apply_clear_factory_recipe_inner(
    segment: &mut Segment,
    id: FactoryId,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    collect_power_offline_reports(segment, id, result);
    collect_fluid_offline_reports(segment, id, result);

    let displaced = segment.clear_factory_recipe(id).map_err(|source| {
        MutationError::RecipeOperationFailed {
            factory: id,
            source,
        }
    })?;

    for ds in &displaced {
        result.item_loss.factory_buffers.push((
            id,
            vec![Stack {
                item_type: ds.item_type,
                item_count: ds.count,
            }],
        ));
    }

    result.recipe_changes.push(RecipeChangeInfo::Clear {
        factory: id,
        displaced,
    });
    Ok(())
}

/// Applies a slot reconfiguration (item_type / mode /
/// slot_limit_config_id). Updates the `SlotBankConfig` on the bank,
/// then propagates the implied change to every connected belt buffer
/// (filter rebuild + item displacement, or stored config_id update).
///
/// Wakes belts feeding into the slot's input buffers so any belt that was
/// sleeping due to filter rejection re-evaluates on the next tick.
fn apply_slot_config_op(
    segment: &mut Segment,
    sid: SlotBankId,
    op: SlotConfigOp,
    registry: &SlotLimitConfigRegistry,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    match op {
        SlotConfigOp::SetItemType(_, slot_id, new_item_type) => {
            let prev = segment
                .port_state
                .slot_banks_mut()
                .set_slot_item_type(sid, slot_id, new_item_type)
                .ok_or(MutationError::SlotNotFound {
                    bank: sid,
                    slot: slot_id,
                })?;
            if prev != new_item_type {
                let new_filter = new_item_type.map_or(BufferFilter::RejectAll, BufferFilter::Typed);
                rebuild_slot_filters(segment, sid, slot_id, new_filter, result);
                // The old item-keyed supplier advertisement for
                // this slot is now stale (the periodic rebroadcast keys
                // by the new item). Record the slot so the spatial-side
                // commit scrub drops the old key.
                result.slot_config_changes.push((sid, slot_id));
            }
            // global_id is needed for downstream wake/cache; mark dirty after.
            segment.mark_slot_bank_dirty(sid);
        }
        SlotConfigOp::SetMode(_, slot_id, new_mode) => {
            // Capture the slot's item_type *before* mutating mode so we can
            // decide whether the implied filter changes. (Filter is
            // Typed(item_type) for any non-Disabled mode whose slot has
            // item_type=Some, RejectAll otherwise.)
            let (prev_mode, item_type) = {
                let arrays = segment.port_state().slot_banks();
                let cfg = arrays.config(sid).ok_or(MutationError::SlotNotFound {
                    bank: sid,
                    slot: slot_id,
                })?;
                let slot_cfg =
                    cfg.slots
                        .get(slot_id.0 as usize)
                        .ok_or(MutationError::SlotNotFound {
                            bank: sid,
                            slot: slot_id,
                        })?;
                (slot_cfg.mode, slot_cfg.item_type)
            };
            segment
                .port_state
                .slot_banks_mut()
                .set_slot_mode(sid, slot_id, new_mode)
                .ok_or(MutationError::SlotNotFound {
                    bank: sid,
                    slot: slot_id,
                })?;
            // Filter only changes when crossing the Disabled boundary.
            let was_disabled = matches!(prev_mode, SlotMode::Disabled);
            let now_disabled = matches!(new_mode, SlotMode::Disabled);
            if was_disabled != now_disabled {
                let new_filter = if now_disabled {
                    BufferFilter::RejectAll
                } else {
                    item_type.map_or(BufferFilter::RejectAll, BufferFilter::Typed)
                };
                rebuild_slot_filters(segment, sid, slot_id, new_filter, result);
            }
            if prev_mode != new_mode {
                // A mode change can flip the slot's supply
                // eligibility — Supply→Demand/Disabled strands the old
                // advertisement; the reverse direction makes the scrub a
                // harmless no-op. Record the slot unconditionally on any
                // real mode change; the spatial-side scrub is an
                // idempotent `(bank, slot)` retain.
                result.slot_config_changes.push((sid, slot_id));
            }
            segment.mark_slot_bank_dirty(sid);
        }
        SlotConfigOp::SetSlotLimitConfigId(_, new_config_id) => {
            if registry.try_get(new_config_id).is_none() {
                return Err(MutationError::InvalidSlotLimitConfigId {
                    config_id: new_config_id,
                });
            }
            segment
                .port_state
                .slot_banks_mut()
                .set_slot_limit_config_id(sid, new_config_id)
                .ok_or(MutationError::SlotBankNotFound(sid))?;
            // Walk every belt buffer attached to ANY slot of this slot bank
            // and update its stored config_id.
            let slot_count = segment
                .port_state()
                .slot_banks()
                .slot_bank(sid)
                .map(|s| s.slot_count())
                .unwrap_or(0);
            for slot_idx in 0..slot_count {
                let slot_id = SlotId::new(slot_idx as u32);
                let buffer_ids = slot_attached_buffers(segment, sid, slot_id);
                for buf_id in buffer_ids {
                    if let Some(buf) = segment.connection_buffers.get_mut(buf_id) {
                        buf.set_slot_limit_config_id(new_config_id);
                    }
                }
            }
            segment.mark_slot_bank_dirty(sid);
        }
    }
    Ok(())
}

/// Rebuilds the `BufferFilter` on every belt buffer attached to one slot
/// of a slot bank. Items incompatible with the new filter are displaced into
/// `result.item_loss.slots` keyed by the bank's global id.
/// Belts feeding into the slot's input-side buffers are woken so they
/// re-evaluate filter acceptance on the next tick.
fn rebuild_slot_filters(
    segment: &mut Segment,
    sid: SlotBankId,
    slot_id: SlotId,
    new_filter: BufferFilter,
    result: &mut CommitResult,
) {
    let attached = slot_attached_buffers(segment, sid, slot_id);
    if attached.is_empty() {
        return;
    }

    // Resolve global slot-bank id once (for item_loss attribution); falls
    // through with no displacement if the slot bank is tombstoned (defensive
    // — the caller already guarded against that).
    let global = match segment
        .port_state()
        .slot_banks()
        .global_id(sid)
        .map(|r| r.local)
    {
        Some(g) => g,
        None => return,
    };

    let mut displaced: Vec<Stack> = Vec::new();
    // Track which buffers are input-side so we can wake feeding belts.
    let mut input_buffer_ids: Vec<ConnectionBufferId> = Vec::new();
    for buf_id in &attached {
        let Some(buf) = segment.connection_buffers.get_mut(*buf_id) else {
            continue;
        };
        match buf {
            ConnectionBuffer::InputItem(b) => {
                if let Some(stack) = b.set_filter(new_filter) {
                    displaced.push(stack);
                }
                input_buffer_ids.push(*buf_id);
            }
            ConnectionBuffer::OutputItem(b) => {
                if let Some(stack) = b.set_filter(new_filter) {
                    displaced.push(stack);
                }
            }
            ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => {
                // Stack buffers belong to routers and never wire to
                // slots, so this arm is unreachable in practice.
            }
        }
    }

    if !displaced.is_empty() {
        result.item_loss.slots.push((global, displaced));
    }

    if !input_buffer_ids.is_empty() {
        let next_tick = segment.current_tick() + 1;
        // Disjoint-field destructure: graph_edges is read while
        // belt_sleep_arrays + cache_tracking are mutated. Same shape as
        // queries.rs `wake_belts_feeding_buffers_into`.
        let belt_ids: Vec<BeltId> = segment
            .graph_edges
            .iter()
            .filter_map(|e| {
                e.to.as_ref().and_then(|to| match to.buffer {
                    BufferRef::Buffer(buf_id) if input_buffer_ids.contains(&buf_id) => Some(e.belt),
                    _ => None,
                })
            })
            .collect();
        for belt_id in belt_ids {
            segment
                .belt_sleep_arrays
                .wake(belt_id, next_tick, Some(&mut segment.cache_tracking));
        }
    }
}

/// Applies a `slot_limit_config_id` change to a storage container.
/// Validates the new id against the registry first so an unregistered
/// id surfaces as a `Direct` failure rather than corrupting the field.
/// Storage belt-side connections wire as `BufferRef::Storage` directly,
/// so unlike the slot-bank counterpart there are no per-buffer copies of
/// the id to walk and update — the field write + dirty mark is the
/// whole apply.
/// Applies a queued [`PendingOperation::StoragePull`] op: pulls items
/// from `sid`, updates the storage's `became_non_full` flag if the
/// pull emptied a previously-full container, marks the storage dirty
/// when something was actually pulled, and stores the resulting
/// `Vec<MultiStack>` into `result.op_results[op_index]` as
/// `Some(OpResult::StoragePull(...))`.
///
/// Always writes a result slot (empty vec when the pull yielded
/// nothing) so consumers can distinguish "op applied with nothing to
/// pull" from "op didn't apply" by consulting
/// `AppliedSegmentMutation.operation_failures` instead of the slot.
fn apply_storage_pull(
    segment: &mut Segment,
    sid: StorageId,
    max_stacks: u32,
    stack_size: u16,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_pulls loop pre-validated sid via storage_arrays.is_valid");
    let was_full = storage.is_full();
    let pulled = storage.pull(max_stacks, stack_size);
    if was_full && !storage.is_full() {
        storage.set_became_non_full();
    }
    if !pulled.is_empty() {
        segment.mark_storage_dirty(sid);
    }
    result.op_results[op_index] = Some(OpResult::StoragePull(pulled));
}

/// Applies a queued [`PendingOperation::StorageSetSlot`] op:
/// resolves the slot-limit config, calls `Storage::set_slot`,
/// updates `became_*` flags + dirty mark, writes
/// `OpResult::StorageSetSlot(displaced)` into
/// `result.op_results[op_index]`.
fn apply_storage_set_slot(
    segment: &mut Segment,
    sid: StorageId,
    index: u32,
    stack: Stack,
    registry: &SlotLimitConfigRegistry,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_set_slots loop pre-validated sid via storage_arrays.is_valid");
    let config = registry.get(storage.slot_limit_config_id());
    let was_empty = storage.is_empty();
    let was_full = storage.is_full();
    let displaced = storage.set_slot(index as usize, stack, config);
    if was_empty && !storage.is_empty() {
        storage.set_became_non_empty();
    }
    if was_full && !storage.is_full() {
        storage.set_became_non_full();
    }
    segment.mark_storage_dirty(sid);
    result.op_results[op_index] = Some(OpResult::StorageSetSlot(displaced));
}

/// Applies a queued [`PendingOperation::StorageTakeSlot`] op.
/// Writes `OpResult::StorageTakeSlot(taken)`.
fn apply_storage_take_slot(
    segment: &mut Segment,
    sid: StorageId,
    index: u32,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_take_slots loop pre-validated sid via storage_arrays.is_valid");
    let was_full = storage.is_full();
    let taken = storage.take_slot(index as usize);
    if was_full && !storage.is_full() {
        storage.set_became_non_full();
    }
    segment.mark_storage_dirty(sid);
    result.op_results[op_index] = Some(OpResult::StorageTakeSlot(taken));
}

/// Applies a queued [`PendingOperation::StorageMoveStack`] op.
/// Writes `OpResult::StorageMoveStack(remaining_at_source)`.
fn apply_storage_move_stack(
    segment: &mut Segment,
    sid: StorageId,
    from: u32,
    to: u32,
    registry: &SlotLimitConfigRegistry,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_move_stacks loop pre-validated sid via storage_arrays.is_valid");
    let config = registry.get(storage.slot_limit_config_id());
    let was_full = storage.is_full();
    let remaining = storage.move_stack(from as usize, to as usize, config);
    if was_full && !storage.is_full() {
        storage.set_became_non_full();
    }
    segment.mark_storage_dirty(sid);
    result.op_results[op_index] = Some(OpResult::StorageMoveStack(remaining));
}

/// Applies a queued [`PendingOperation::StorageSplitStack`] op.
/// Writes `OpResult::StorageSplitStack(overflow)`.
#[allow(clippy::too_many_arguments)]
fn apply_storage_split_stack(
    segment: &mut Segment,
    sid: StorageId,
    from: u32,
    count: u16,
    to: u32,
    registry: &SlotLimitConfigRegistry,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_split_stacks loop pre-validated sid via storage_arrays.is_valid");
    let config = registry.get(storage.slot_limit_config_id());
    let overflow = storage.split_stack(from as usize, count, to as usize, config);
    segment.mark_storage_dirty(sid);
    result.op_results[op_index] = Some(OpResult::StorageSplitStack(overflow));
}

/// Applies a queued [`PendingOperation::StoragePushStacks`] op.
/// Writes `OpResult::StoragePushStacks(leftover)`.
fn apply_storage_push_stacks(
    segment: &mut Segment,
    sid: StorageId,
    stacks: &[Stack],
    registry: &SlotLimitConfigRegistry,
    op_index: usize,
    result: &mut CommitResult,
) {
    let storage = segment
        .storages
        .get_mut(sid)
        .expect("storage_push_stacks loop pre-validated sid via storage_arrays.is_valid");
    let config = registry.get(storage.slot_limit_config_id());
    let was_empty = storage.is_empty();
    let leftover = storage.push_stacks(stacks, config);
    if was_empty && !storage.is_empty() {
        storage.set_became_non_empty();
    }
    segment.mark_storage_dirty(sid);
    result.op_results[op_index] = Some(OpResult::StoragePushStacks(leftover));
}

/// Applies a queued [`PendingOperation::FactoryBufferPush`] op:
/// resolves the port to a connection-buffer id, calls
/// `inc_item_count` on the matching item-buffer variant (stack
/// buffers are skipped — only item buffers are valid push targets),
/// wakes the factory if any items were accepted, and writes
/// `OpResult::FactoryBufferPush(leftover)` into
/// `result.op_results[op_index]`.
fn apply_factory_buffer_push(
    segment: &mut Segment,
    factory_id: FactoryId,
    port: FactoryBufferPort,
    stack: Stack,
    registry: &SlotLimitConfigRegistry,
    op_index: usize,
    result: &mut CommitResult,
) {
    let Some(buffer_id) = segment.factory_arrays.resolve_buffer_port(factory_id, port) else {
        return;
    };
    let Some(buf) = segment.connection_buffers.get_mut(buffer_id) else {
        return;
    };
    let leftover = match buf {
        ConnectionBuffer::InputItem(b) => {
            let config = registry.get(b.slot_limit_config_id());
            b.inc_item_count(stack.item_type, stack.item_count, config)
        }
        ConnectionBuffer::OutputItem(b) => {
            let config = registry.get(b.slot_limit_config_id());
            b.inc_item_count(stack.item_type, stack.item_count, config)
        }
        ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return,
    };
    result.op_results[op_index] = Some(OpResult::FactoryBufferPush(leftover));
    if leftover == stack.item_count {
        // No-op fast-path: nothing was accepted (count 0 or filter rejected
        // everything). Skip wake + dirty so the cache doesn't get a spurious
        // resync on a state-preserving call.
        return;
    }
    let next_tick = segment.current_tick + 1;
    segment
        .factory_arrays
        .wake(factory_id, next_tick, Some(&mut segment.cache_tracking));
}

/// Applies a queued [`PendingOperation::FactoryBufferPull`] op:
/// resolves the port to a connection-buffer id, reads the current
/// item type, calls `dec_item_count`, wakes the factory if any
/// items were pulled, and writes
/// `OpResult::FactoryBufferPull(Option<Stack>)`. Mirrors the dropped
/// immediate `SegmentMutation::factory_buffer_pull` body exactly.
fn apply_factory_buffer_pull(
    segment: &mut Segment,
    factory_id: FactoryId,
    port: FactoryBufferPort,
    count: u16,
    op_index: usize,
    result: &mut CommitResult,
) {
    let Some(buffer_id) = segment.factory_arrays.resolve_buffer_port(factory_id, port) else {
        return;
    };
    let Some(buf) = segment.connection_buffers.get_mut(buffer_id) else {
        return;
    };
    let item_type = match buf {
        ConnectionBuffer::InputItem(b) => b.current_item_type(),
        ConnectionBuffer::OutputItem(b) => b.current_item_type(),
        ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => return,
    };
    let Some(item_type) = item_type else {
        // Empty buffer — nothing to pull, but the op is well-formed.
        result.op_results[op_index] = Some(OpResult::FactoryBufferPull(None));
        return;
    };
    let leftover = match buf {
        ConnectionBuffer::InputItem(b) => b.dec_item_count(count),
        ConnectionBuffer::OutputItem(b) => b.dec_item_count(count),
        ConnectionBuffer::InputStack(_) | ConnectionBuffer::OutputStack(_) => unreachable!(),
    };
    let pulled = count - leftover;
    if pulled == 0 {
        result.op_results[op_index] = Some(OpResult::FactoryBufferPull(None));
        return;
    }
    result.op_results[op_index] = Some(OpResult::FactoryBufferPull(Some(Stack::new(
        item_type, pulled,
    ))));
    let next_tick = segment.current_tick + 1;
    segment
        .factory_arrays
        .wake(factory_id, next_tick, Some(&mut segment.cache_tracking));
}

/// Applies a queued [`PendingOperation::SlotAddItems`] op:
/// looks up the slot's current count, adds `quantity`, wakes the
/// slot bank, and writes `OpResult::SlotAddItems(new_count)` into
/// `result.op_results[op_index]`.
fn apply_slot_add_items(
    segment: &mut Segment,
    slot_bank_id: SlotBankId,
    slot: SlotId,
    quantity: u16,
    op_index: usize,
    result: &mut CommitResult,
) {
    let sl = slot.0 as usize;
    let arrays = segment.port_state.slot_banks_mut();
    let Some(slots) = arrays.slot_bank(slot_bank_id) else {
        return;
    };
    let Some(count_before) = slots.item_count(sl) else {
        return;
    };
    arrays.add_items(slot_bank_id, slot, quantity);
    segment.mark_slot_bank_dirty(slot_bank_id);
    // Push a `PortObservable` onto
    // `result.port_observables`. Commit-time channel
    // — rides `CommitResult` (return value), bare callers ignore
    // harmlessly. The tick-time channel
    // (`Segment.port_observables`) is separate; commingling them
    // would leak commit-time observables across bare-commit
    // boundaries and trip `SpatialSim::pre_core`'s
    // sanity-check.
    //
    // The observable captures the slot's post-add state (including
    // any `became_non_empty` transition naturally read from the
    // bools, non-destructively).
    // `SpatialSim::commit_segment_batch_paired` drains this Vec
    // inside its spatial-guard block AFTER the add-mirror loop so
    // any same-batch Pending bank's spatial slot exists before
    // its wake fires (within the ambient
    // `wake_trace::current_tick` bucket).
    let observable = {
        let segment_id = segment.id();
        let port = &segment.port_state;
        port.snapshot_port_observable(segment_id, slot_bank_id, slot)
    };
    result.port_observables.push(observable);
    // Saturating mirrors `SlotBank::add_items` and the overlay
    // predictor; defense-in-depth against u16 overflow on wire input.
    result.op_results[op_index] = Some(OpResult::SlotAddItems(
        count_before.saturating_add(quantity),
    ));
}

/// Applies a queued [`PendingOperation::SlotRemoveItems`] op:
/// looks up the slot's current count, removes `min(quantity, count)`,
/// wakes the slot bank, and writes
/// `OpResult::SlotRemoveItems(removed)` into
/// `result.op_results[op_index]`.
fn apply_slot_remove_items(
    segment: &mut Segment,
    slot_bank_id: SlotBankId,
    slot: SlotId,
    quantity: u16,
    op_index: usize,
    result: &mut CommitResult,
) {
    let sl = slot.0 as usize;
    let arrays = segment.port_state.slot_banks_mut();
    // Skip (no `OpResult`) if the slot bank or slot is gone.
    if arrays
        .slot_bank(slot_bank_id)
        .and_then(|s| s.item_count(sl))
        .is_none()
    {
        return;
    }
    // External removal must respect outgoing trip reservations.
    // `remove_unreserved_items` clamps against `available_to_supply`
    // (= item_count - reserved_outgoing) and removes WITHOUT clearing the
    // reservation, so a legal `SlotRemoveItems` can't drain cargo the
    // transport agent has already committed to (which would over-deliver at
    // pickup time). Trip pickup uses `remove_items`
    // (fulfil + clear) in `Segment::apply_due_port_effects`'s
    // `PortWithdraw` arm.
    let removed = arrays.remove_unreserved_items(slot_bank_id, slot, quantity);
    segment.mark_slot_bank_dirty(slot_bank_id);
    // Commit-time observable: see `apply_slot_add_items` above.
    let observable = {
        let segment_id = segment.id();
        let port = &segment.port_state;
        port.snapshot_port_observable(segment_id, slot_bank_id, slot)
    };
    result.port_observables.push(observable);
    result.op_results[op_index] = Some(OpResult::SlotRemoveItems(removed));
}

fn apply_storage_slot_limit_config_id(
    segment: &mut Segment,
    sid: StorageId,
    new_config_id: SlotLimitConfigId,
    registry: &SlotLimitConfigRegistry,
) -> Result<(), MutationError> {
    if registry.try_get(new_config_id).is_none() {
        return Err(MutationError::InvalidSlotLimitConfigId {
            config_id: new_config_id,
        });
    }
    let storage = segment
        .storages
        .get_mut(sid)
        .ok_or(MutationError::StorageNotFound(sid))?;
    storage.set_slot_limit_config_id(new_config_id);
    segment.mark_storage_dirty(sid);
    Ok(())
}

/// Applies a queued [`PendingOperation::SetStorageMode`] op: flips
/// the FIFO/LIFO extraction mode and dirties the cache for sync. The
/// caller has already validated the storage id via `is_valid` so a
/// missing get is an invariant break here.
fn apply_storage_mode(
    segment: &mut Segment,
    sid: StorageId,
    new_mode: StorageMode,
) -> Result<(), MutationError> {
    let storage = segment
        .storages
        .get_mut(sid)
        .ok_or(MutationError::StorageNotFound(sid))?;
    storage.set_mode(new_mode);
    segment.mark_storage_dirty(sid);
    Ok(())
}

/// Applies a belt modification (extend or shrink).
fn apply_belt_modification(
    segment: &mut Segment,
    belt_ref: BuilderBeltRef,
    end: BeltEnd,
    amount: BeltDistance,
    is_extend: bool,
    result: &mut CommitResult,
) -> Result<(), MutationError> {
    // Resolve the belt ref. A missing pending means the corresponding
    // `AddEdge` failed or was never emitted — treat as a skip
    // since there's nothing to extend/shrink.
    let Some(belt_id) = belt_ref.resolve(&result.added_belts) else {
        return Ok(());
    };
    // Validate belt exists
    if segment.belts().get(belt_id.idx()).is_none() {
        return Err(MutationError::BeltNotFound(belt_id));
    }

    if is_extend {
        // Validate the end is dangling (read-only check first)
        if let Some(&edge_idx) = segment
            .belt_to_graph_edge
            .get(belt_id.idx())
            .filter(|&&v| v != NO_EDGE)
        {
            let edge: &GraphEdge = &segment.graph_edges[edge_idx];
            if edge.belt != belt_id {
                return Err(MutationError::BeltNotFound(belt_id));
            }
            match end {
                BeltEnd::Back => {
                    if edge.has_source() {
                        return Err(MutationError::CannotExtendConnectedEnd { belt: belt_id, end });
                    }
                }
                BeltEnd::Front => {
                    if edge.has_sink() {
                        return Err(MutationError::CannotExtendConnectedEnd { belt: belt_id, end });
                    }
                }
            }
        }

        // Apply the extension
        let belt_obj = &mut segment.belts_mut()[belt_id.idx()];
        match end {
            BeltEnd::Back => belt_obj.extend_back(amount as u32),
            BeltEnd::Front => belt_obj.extend_front(amount as u32),
        }
        result.belt_modifications.push(BeltModificationInfo {
            belt: belt_id,
            operation: BeltModificationOp::Extended { end, amount },
            displaced_items: vec![],
        });
    } else {
        // Shrink - validate length first
        let belt_length = segment.belts()[belt_id.idx()].length();
        if amount >= belt_length {
            return Err(MutationError::ShrinkExceedsBeltLength {
                belt: belt_id,
                amount,
                length: belt_length,
            });
        }
        let belt_obj = &mut segment.belts_mut()[belt_id.idx()];
        let displaced = match end {
            BeltEnd::Back => belt_obj.shrink_from_back(amount as u32),
            BeltEnd::Front => belt_obj.shrink_from_front(amount as u32),
        };
        result.belt_modifications.push(BeltModificationInfo {
            belt: belt_id,
            operation: BeltModificationOp::Shrunk { end, amount },
            displaced_items: displaced,
        });
    }

    // Wake the modified belt so it executes next tick. wake folds in the
    // dirty mark so the cache picks up new length / displaced items this
    // sync rather than waiting for next-tick execution.
    let next_tick = segment.current_tick + 1;
    segment
        .belt_sleep_arrays
        .wake(belt_id, next_tick, Some(&mut segment.cache_tracking));
    Ok(())
}

/// Applies a removal operation. Infallible (skips invalid IDs).
///
/// The `RemovalOp::SlotBank` arm emits
/// a carrier-clean `StructuralEvent::PortRemoved(CorePort)` — no
/// `network_id` is carried. The spatial-side consumer
/// (`SpatialSim::consume_structural`) joins `port → network_id` from
/// its own spatial index at consume time.
fn apply_removal(segment: &mut Segment, removal_op: RemovalOp, result: &mut CommitResult) {
    match removal_op {
        RemovalOp::Factory(factory_ref, cascade) => {
            let Some(id) = factory_ref.resolve(&result.added_factories) else {
                return; // pending add failed — nothing to remove
            };
            if !segment.factory_arrays().is_valid(id) {
                return; // Already removed or invalid
            }

            let factory_node = GraphNode::Factory(id);
            if cascade {
                // Find and remove all edges connected to this factory
                let edges_to_remove: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == factory_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == factory_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                for belt_id in edges_to_remove {
                    // Collect items from belt before removal (read-only snapshot)
                    if let Some(belt) = segment.belts().get(belt_id.idx()) {
                        let items: Vec<MultiStack> =
                            belt.items_iter().map(|(s, _, _)| *s).collect();
                        if !items.is_empty() {
                            result.item_loss.belt_items.push((belt_id, items));
                        }
                    }
                    // remove folds in the cache-removal mark.
                    segment
                        .belt_sleep_arrays
                        .remove(belt_id, Some(&mut segment.cache_tracking));
                    result.removed_belts.push(belt_id);
                }
            } else {
                // Non-cascade: disconnect endpoints pointing to the removed node
                // but keep the belts alive (making them dangling).
                // Wake affected belts so they don't stay permanently asleep.
                let affected_belts: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == factory_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == factory_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                let next_tick = segment.current_tick + 1;
                for belt_id in affected_belts {
                    if let Some(edge) = segment.graph_edge_mut(belt_id) {
                        if edge.from.as_ref().is_some_and(|f| f.node() == factory_node) {
                            edge.disconnect_source();
                        }
                        if edge.to.as_ref().is_some_and(|t| t.node() == factory_node) {
                            edge.disconnect_sink();
                        }
                    }
                    // wake folds in the dirty mark — endpoint disconnect
                    // is exactly the kind of topology change the belt cache
                    // needs to observe.
                    segment.belt_sleep_arrays.wake(
                        belt_id,
                        next_tick,
                        Some(&mut segment.cache_tracking),
                    );
                }
            }

            // Extract items from factory connection buffers and deallocate them.
            // Direct field access keeps the slice borrow on `segment.factory_arrays`
            // disjoint from the `&mut segment.connection_buffers` mutation.
            {
                let input_ids = segment.factory_arrays.input_buffer_ids(id);
                let output_ids = segment.factory_arrays.output_buffer_ids(id);
                let mut lost_stacks = Vec::new();
                let buffers = &mut segment.connection_buffers;
                for &buffer_id in input_ids.iter().chain(output_ids.iter()) {
                    // drain_and_remove always removes the slot (if valid),
                    // returning Some(stack) only when the buffer had items.
                    if let Some(stack) = buffers.drain_and_remove(buffer_id) {
                        lost_stacks.push(stack);
                    }
                }
                if !lost_stacks.is_empty() {
                    result.item_loss.factory_buffers.push((id, lost_stacks));
                }
            }

            // Unregister theoretical power and report offline if mid-cycle
            if let Some(config) = segment.factory_arrays().config(id)
                && let Some(network_id) = config.network_id
            {
                // Always unregister theoretical capacity
                match config.power_role {
                    PowerRole::Producer { power } => {
                        result.power_generators_removed.push((network_id, power));
                    }
                    PowerRole::Consumer { power } => {
                        result.power_consumers_removed.push((network_id, power));
                    }
                    PowerRole::None => {}
                }
                // Report offline only if mid-cycle
                if segment.factory_arrays().is_online(id) {
                    match config.power_role {
                        PowerRole::Producer { power } => {
                            result.power_generators_offline.push((network_id, power));
                        }
                        PowerRole::Consumer { power } => {
                            result.power_consumers_offline.push((network_id, power));
                        }
                        PowerRole::None => {}
                    }
                }
            }

            // Check for fluid consumers/producers going offline
            if let Some(config) = segment.factory_arrays().config(id)
                && segment.factory_arrays().is_online(id)
            {
                let tpc = segment.factory_arrays().ticks_per_cycle(id);
                let consumer_ids = segment.factory_arrays().fluid_consumer_ids(id);
                debug_assert_eq!(consumer_ids.len(), config.fluid_inputs.len());
                for (i, &cid) in consumer_ids.iter().enumerate() {
                    if let Some(network_id) = segment.fluid_buffers().consumer_network_id(cid) {
                        let rate = crate::fluid::fluid_rate_per_tick(
                            config.fluid_inputs[i].volume_per_cycle as u64,
                            tpc as u64,
                        );
                        result.fluid_consumers_offline.push((network_id, rate));
                    }
                }
                let producer_ids = segment.factory_arrays().fluid_producer_ids(id);
                debug_assert_eq!(producer_ids.len(), config.fluid_outputs.len());
                for (i, &pid) in producer_ids.iter().enumerate() {
                    if let Some(network_id) = segment.fluid_buffers().producer_network_id(pid) {
                        let rate = crate::fluid::fluid_rate_per_tick(
                            config.fluid_outputs[i].volume_per_cycle as u64,
                            tpc as u64,
                        );
                        result.fluid_producers_offline.push((network_id, rate));
                    }
                }
            }

            // Record producer implicit capacity removal (for all attached producers, not just online)
            {
                let producer_ids = segment.factory_arrays().fluid_producer_ids(id);
                for &pid in producer_ids {
                    if let Some(network_id) = segment.fluid_buffers().producer_network_id(pid) {
                        let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);
                        if vpc > 0 {
                            result
                                .fluid_producer_capacity_removed
                                .push((network_id, vpc as FluidVolume));
                        }
                    }
                }
            }

            // Record fluid port info for node graph cleanup (before tombstoning)
            if let Some(config) = segment.factory_arrays().config(id) {
                let num_inputs = config.fluid_inputs.len() as u8;
                let num_outputs = config.fluid_outputs.len() as u8;
                if num_inputs > 0 || num_outputs > 0 {
                    result
                        .fluid_port_factories_removed
                        .push((id, num_inputs, num_outputs));
                }
            }

            // Tombstone fluid buffers and remove from network membership lists.
            // Read network IDs before tombstoning clears them.
            {
                let consumer_ids = segment.factory_arrays.fluid_consumer_ids(id);
                let producer_ids = segment.factory_arrays.fluid_producer_ids(id);
                let fluid_buffers = &mut segment.fluid_buffers;

                // Collect (cid, network_id) pairs before tombstoning
                let consumer_networks: Vec<_> = consumer_ids
                    .iter()
                    .filter_map(|&cid| fluid_buffers.consumer_network_id(cid).map(|nid| (cid, nid)))
                    .collect();
                let producer_networks: Vec<_> = producer_ids
                    .iter()
                    .filter_map(|&pid| fluid_buffers.producer_network_id(pid).map(|nid| (pid, nid)))
                    .collect();

                for &cid in consumer_ids {
                    fluid_buffers.tombstone_consumer(cid);
                }
                for &pid in producer_ids {
                    fluid_buffers.tombstone_producer(pid);
                }

                // Remove from network membership lists
                for (cid, nid) in consumer_networks {
                    if let Some(network) = segment.fluid_networks.get_mut(nid) {
                        network.remove_consumer(cid);
                    }
                }
                for (pid, nid) in producer_networks {
                    if let Some(network) = segment.fluid_networks.get_mut(nid) {
                        network.remove_producer(pid);
                    }
                }
            }

            if id.idx() < segment.emission_pending.len() {
                segment.emission_pending.clear_bit(id.idx());
            }
            if id.idx() < segment.fluid_production_reported.len() {
                segment.fluid_production_reported.clear_bit(id.idx());
            }
            // remove folds in the cache-removal mark.
            segment
                .factory_arrays
                .remove(id, Some(&mut segment.cache_tracking));
            result.removed_factories.push(id);
        }
        RemovalOp::Storage(storage_ref, cascade) => {
            let Some(id) = storage_ref.resolve(&result.added_storages) else {
                return;
            };
            if !segment.storage_arrays().is_valid(id) {
                return; // Invalid or already tombstoned
            }

            let storage_node = GraphNode::Storage(id);
            if cascade {
                // Find and remove all edges connected to this storage
                let edges_to_remove: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == storage_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == storage_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                for belt_id in edges_to_remove {
                    if let Some(belt) = segment.belts().get(belt_id.idx()) {
                        let items: Vec<MultiStack> =
                            belt.items_iter().map(|(s, _, _)| *s).collect();
                        if !items.is_empty() {
                            result.item_loss.belt_items.push((belt_id, items));
                        }
                    }
                    // remove folds in the cache-removal mark.
                    segment
                        .belt_sleep_arrays
                        .remove(belt_id, Some(&mut segment.cache_tracking));
                    result.removed_belts.push(belt_id);
                }
            } else {
                // Non-cascade: disconnect endpoints pointing to the removed node.
                // Wake affected belts so they don't stay permanently asleep.
                let affected_belts: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == storage_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == storage_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                let next_tick = segment.current_tick + 1;
                for belt_id in affected_belts {
                    if let Some(edge) = segment.graph_edge_mut(belt_id) {
                        if edge.from.as_ref().is_some_and(|f| f.node() == storage_node) {
                            edge.disconnect_source();
                        }
                        if edge.to.as_ref().is_some_and(|t| t.node() == storage_node) {
                            edge.disconnect_sink();
                        }
                    }
                    // wake folds in the dirty mark — endpoint disconnect
                    // is exactly the kind of topology change the belt cache
                    // needs to observe.
                    segment.belt_sleep_arrays.wake(
                        belt_id,
                        next_tick,
                        Some(&mut segment.cache_tracking),
                    );
                }
            }

            // Collect items from storage before tombstoning
            if let Some(storage) = segment.storage_arrays().get(id) {
                let items: Vec<Stack> = storage.slots().iter().flatten().cloned().collect();
                if !items.is_empty() {
                    result.item_loss.storage_items.push((id, items));
                }
            }

            // Tombstone the slot. This bumps the per-slot generation sidecar
            // on the next `StorageArrays::add` into this slot, which is what
            // `Universe::validate_storage_ref` consults for wire-level stale-ref
            // rejection. The bitmap arg lets `remove` set the
            // client cache-pruning bit atomically with tombstoning.
            segment
                .storages
                .remove(id, Some(&mut segment.cache_tracking));
            result.removed_storages.push(id);
        }
        RemovalOp::Router(router_ref, cascade) => {
            let Some(id) = router_ref.resolve(&result.added_routers) else {
                return;
            };
            if !segment.router_arrays().is_valid(id) {
                return; // Already removed or invalid
            }

            let router_node = GraphNode::Router(id);
            if cascade {
                // Find all belts connected to this router via GraphEdges
                let router_belts: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == router_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == router_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                for belt_id in router_belts {
                    if let Some(belt) = segment.belts().get(belt_id.idx()) {
                        let items: Vec<MultiStack> =
                            belt.items_iter().map(|(s, _, _)| *s).collect();
                        if !items.is_empty() {
                            result.item_loss.belt_items.push((belt_id, items));
                        }
                    }
                    // remove folds in the cache-removal mark.
                    segment
                        .belt_sleep_arrays
                        .remove(belt_id, Some(&mut segment.cache_tracking));
                    result.removed_belts.push(belt_id);
                }
            } else {
                // Non-cascade: disconnect endpoints pointing to the removed node.
                // Wake affected belts so they don't stay permanently asleep.
                let affected_belts: Vec<BeltId> = segment
                    .graph_edges()
                    .iter()
                    .filter(|e| {
                        e.from.as_ref().is_some_and(|f| f.node() == router_node)
                            || e.to.as_ref().is_some_and(|t| t.node() == router_node)
                    })
                    .map(|e| e.belt)
                    .collect();

                let next_tick = segment.current_tick + 1;
                for belt_id in affected_belts {
                    if let Some(edge) = segment.graph_edge_mut(belt_id) {
                        if edge.from.as_ref().is_some_and(|f| f.node() == router_node) {
                            edge.disconnect_source();
                        }
                        if edge.to.as_ref().is_some_and(|t| t.node() == router_node) {
                            edge.disconnect_sink();
                        }
                    }
                    // wake folds in the dirty mark — endpoint disconnect
                    // is exactly the kind of topology change the belt cache
                    // needs to observe.
                    segment.belt_sleep_arrays.wake(
                        belt_id,
                        next_tick,
                        Some(&mut segment.cache_tracking),
                    );
                }
            }

            // Remove router and drain its connection buffers. remove folds
            // in the cache-removal mark.
            if let Some(buffer_ids) = segment
                .router_arrays
                .remove(id, Some(&mut segment.cache_tracking))
            {
                let buffers = &mut segment.connection_buffers;
                for buffer_id in &buffer_ids {
                    if let Some(stack) = buffers.drain_and_remove(*buffer_id) {
                        result.item_loss.router_buffers.push((id, stack));
                    }
                }
            }
            result.removed_routers.push(id);
        }
        RemovalOp::SlotBank(slot_bank_ref, cascade) => {
            let Some(id) = slot_bank_ref.resolve(&result.added_slot_banks) else {
                return;
            };
            if !segment.port_state.slot_banks().is_valid(id) {
                return; // Already removed or invalid
            }

            // Collect belts where either endpoint points at any of this
            // bank's slots. `GraphNode::Port` carries a `PortId`
            // (`bank` + `slot`); we match on the bank id and ignore
            // the slot id so every connected slot is covered in one pass.
            let node_matches_slot_bank =
                |node: GraphNode| -> bool { matches!(node, GraphNode::Port(p) if p.bank == id) };
            let slot_bank_belts: Vec<BeltId> = segment
                .graph_edges()
                .iter()
                .filter(|e| {
                    e.from
                        .as_ref()
                        .is_some_and(|f| node_matches_slot_bank(f.node()))
                        || e.to
                            .as_ref()
                            .is_some_and(|t| node_matches_slot_bank(t.node()))
                })
                .map(|e| e.belt)
                .collect();

            if cascade {
                for belt_id in slot_bank_belts {
                    if let Some(belt) = segment.belts().get(belt_id.idx()) {
                        let items: Vec<MultiStack> =
                            belt.items_iter().map(|(s, _, _)| *s).collect();
                        if !items.is_empty() {
                            result.item_loss.belt_items.push((belt_id, items));
                        }
                    }
                    // remove folds in the cache-removal mark.
                    segment
                        .belt_sleep_arrays
                        .remove(belt_id, Some(&mut segment.cache_tracking));
                    result.removed_belts.push(belt_id);
                }
            } else {
                // Non-cascade: disconnect endpoints pointing to this
                // slot bank but leave belts alive with dangling ends. Wake
                // affected belts so they don't stay permanently asleep.
                let next_tick = segment.current_tick + 1;
                for belt_id in slot_bank_belts {
                    if let Some(edge) = segment.graph_edge_mut(belt_id) {
                        if edge
                            .from
                            .as_ref()
                            .is_some_and(|f| node_matches_slot_bank(f.node()))
                        {
                            edge.disconnect_source();
                        }
                        if edge
                            .to
                            .as_ref()
                            .is_some_and(|t| node_matches_slot_bank(t.node()))
                        {
                            edge.disconnect_sink();
                        }
                    }
                    // wake folds in the dirty mark — endpoint disconnect
                    // is exactly the kind of topology change the belt cache
                    // needs to observe.
                    segment.belt_sleep_arrays.wake(
                        belt_id,
                        next_tick,
                        Some(&mut segment.cache_tracking),
                    );
                }
            }

            // Collect items currently held in the bank's slot buffers.
            // Slots with no configured item_type or zero item count are
            // skipped — there is nothing to displace.
            {
                let slot_banks = segment.port_state.slot_banks();
                if let (Some(config), Some(slots)) =
                    (slot_banks.config(id), slot_banks.slot_bank(id))
                {
                    let mut stacks = Vec::new();
                    for (slot_idx, slot_cfg) in config.slots.iter().enumerate() {
                        let Some(item_type) = slot_cfg.item_type else {
                            continue;
                        };
                        let count = slots
                            .item_count(slot_idx)
                            .expect("slot just allocated has a generation");
                        if count > 0 {
                            stacks.push(Stack::new(item_type, count));
                        }
                    }
                    if !stacks.is_empty() {
                        result.item_loss.slots.push((id, stacks));
                    }
                }
            }

            // No power bookkeeping: a slot bank carries no core
            // energy state — its trip-energy buffer is an independent
            // segment `PowerBufferArrays` row with its own lifecycle
            // (the spatial `power_source` link generation-decays).

            // Emit a carrier-clean `StructuralEvent::PortRemoved` for
            // the removed bank's port identity.
            // `SpatialSim::consume_structural` — driven from the tail
            // of `SpatialSim::commit_segment_batch_paired` —
            // joins `port → network_id` from its own
            // spatial index (the column-mirror's
            // `on_removed` is a no-op so the stale-but-correct value
            // sits at the spatial index's `[idx]` entry), then performs the
            // demander `pending_requests` clear *then* the
            // consumer-network cleanup, preserving the expiry-suppression
            // invariant. The per-commit drain (immediately after the
            // add-mirror in `commit_segment_batch_paired`) means the
            // lookup happens before any subsequent commit can reuse
            // the slot, so the join can't land on a reused slot's new
            // occupant. `slot` is 0: the cleanup keys on bank +
            // network only.
            let segment_id = segment.id();
            result
                .structural_removals
                .push(StructuralEvent::PortRemoved(CorePort {
                    segment: segment_id,
                    port: PortId {
                        bank: id,
                        slot: SlotId(0),
                    },
                }));

            // Tombstone the slot bank. `SlotBankArrays::remove_slot_bank`
            // drops the per-bank `SlotBank` heap and resets the cold
            // `SlotBankConfig` via `Default`, freeing `slots` in one step.
            // remove_slot_bank folds in the cache-removal mark.
            segment
                .port_state
                .slot_banks_mut()
                .remove_slot_bank(id, Some(&mut segment.cache_tracking));
            result.removed_slot_banks.push(id);
        }
        RemovalOp::Belt(belt_ref) => {
            let Some(id) = belt_ref.resolve(&result.added_belts) else {
                return;
            };
            if !segment.belt_sleep_arrays().is_valid(id) {
                return; // Already removed or invalid
            }

            // Collect items from belt before removal (read-only snapshot)
            if let Some(belt) = segment.belts().get(id.idx()) {
                let items: Vec<MultiStack> = belt.items_iter().map(|(s, _, _)| *s).collect();
                if !items.is_empty() {
                    result.item_loss.belt_items.push((id, items));
                }
            }

            segment
                .belt_sleep_arrays
                .remove(id, Some(&mut segment.cache_tracking));
            result.removed_belts.push(id);
        }
    }
}

/// Validates and resolves one reconnection.
fn resolve_reconnect(
    segment: &Segment,
    belt_ref: BuilderBeltRef,
    new_from: &EndpointChange,
    new_to: &EndpointChange,
    result: &CommitResult,
) -> Result<Option<ResolvedReconnect>, MutationError> {
    // A missing pending belt means the corresponding `AddEdge` failed
    // earlier in the batch — nothing to reconnect; emit `None` so callers
    // skip this entry rather than erroring.
    let Some(belt_id) = belt_ref.resolve(&result.added_belts) else {
        return Ok(None);
    };
    let edge_idx = *segment
        .belt_to_graph_edge
        .get(belt_id.idx())
        .filter(|&&v| v != NO_EDGE)
        .ok_or(MutationError::BeltNotFound(belt_id))?;
    let edge = segment
        .graph_edges()
        .get(edge_idx)
        .filter(|e| e.belt == belt_id)
        .ok_or(MutationError::BeltNotFound(belt_id))?;

    // Validate and resolve source (back) end
    let resolved_from = match new_from {
        EndpointChange::Keep => ResolvedEndpoint::Keep,
        EndpointChange::Disconnect => {
            if !edge.has_source() {
                return Err(MutationError::BeltEndAlreadyDangling {
                    belt: belt_id,
                    end: BeltEnd::Back,
                });
            }
            ResolvedEndpoint::Disconnect
        }
        EndpointChange::Connect(target) => {
            if edge.has_source() {
                return Err(MutationError::BeltEndNotDangling {
                    belt: belt_id,
                    end: BeltEnd::Back,
                });
            }
            match target {
                BuilderConnectionTarget::Buffered { node, index } => {
                    let node_id = resolve_buffered_node_ref(segment, *node, result)?;
                    ResolvedEndpoint::ConnectBuffered {
                        node_id,
                        index: *index,
                    }
                }
                BuilderConnectionTarget::Router { router, slot } => {
                    let router_id = resolve_router_ref(segment, *router, result, *slot)?;
                    ResolvedEndpoint::ConnectRouter {
                        router_id,
                        slot: *slot,
                    }
                }
            }
        }
    };

    // Validate and resolve sink (front) end
    let resolved_to = match new_to {
        EndpointChange::Keep => ResolvedEndpoint::Keep,
        EndpointChange::Disconnect => {
            if !edge.has_sink() {
                return Err(MutationError::BeltEndAlreadyDangling {
                    belt: belt_id,
                    end: BeltEnd::Front,
                });
            }
            ResolvedEndpoint::Disconnect
        }
        EndpointChange::Connect(target) => {
            if edge.has_sink() {
                return Err(MutationError::BeltEndNotDangling {
                    belt: belt_id,
                    end: BeltEnd::Front,
                });
            }
            match target {
                BuilderConnectionTarget::Buffered { node, index } => {
                    let node_id = resolve_buffered_node_ref(segment, *node, result)?;
                    ResolvedEndpoint::ConnectBuffered {
                        node_id,
                        index: *index,
                    }
                }
                BuilderConnectionTarget::Router { router, slot } => {
                    let router_id = resolve_router_ref(segment, *router, result, *slot)?;
                    ResolvedEndpoint::ConnectRouter {
                        router_id,
                        slot: *slot,
                    }
                }
            }
        }
    };

    // Compute final from/to nodes to check router-to-router
    let final_from_is_router = match &resolved_from {
        ResolvedEndpoint::Keep => edge.from.as_ref().is_some_and(|f| f.node().is_router()),
        ResolvedEndpoint::Disconnect => false,
        ResolvedEndpoint::ConnectBuffered { .. } => false,
        ResolvedEndpoint::ConnectRouter { .. } => true,
    };
    let final_to_is_router = match &resolved_to {
        ResolvedEndpoint::Keep => edge.to.as_ref().is_some_and(|t| t.node().is_router()),
        ResolvedEndpoint::Disconnect => false,
        ResolvedEndpoint::ConnectBuffered { .. } => false,
        ResolvedEndpoint::ConnectRouter { .. } => true,
    };
    if final_from_is_router && final_to_is_router {
        return Err(MutationError::RouterToRouterEdge { belt: belt_id });
    }

    Ok(Some(ResolvedReconnect {
        belt_id,
        from: resolved_from,
        to: resolved_to,
    }))
}

/// Applies a validated reconnection. Infallible after validation.
fn apply_resolved_reconnect(
    segment: &mut Segment,
    resolved: ResolvedReconnect,
    result: &mut CommitResult,
    routers_to_wake: &mut Vec<RouterId>,
    factories_to_wake: &mut Vec<FactoryId>,
) {
    // Apply source (back) end
    match resolved.from {
        ResolvedEndpoint::Keep => {}
        ResolvedEndpoint::Disconnect => {
            if let Some(lost) = disconnect_source_with_router_cleanup(segment, resolved.belt_id) {
                result.item_loss.router_buffers.push(lost);
            }
        }
        ResolvedEndpoint::ConnectBuffered { node_id, index } => {
            let graph_node: GraphNode = node_id.into();
            let buffer = allocate_buffer_for_node(segment, node_id, index, false);
            let handle = GraphConnectionHandle::new(graph_node, GraphConnectionKind::Output, index);
            segment
                .graph_edge_mut(resolved.belt_id)
                .unwrap()
                .connect_source(GraphEndpoint::new(handle, buffer));
        }
        ResolvedEndpoint::ConnectRouter { router_id, slot } => {
            // Source side of belt → router output port
            let port = RouterPort::new(slot.kind, PortDirection::Output);
            let graph_node: GraphNode = NodeId::Router(router_id).into();
            let buffer_id = segment
                .router_arrays
                .claim_preallocated_buffer(router_id, port)
                .unwrap_or_else(|| segment.connection_buffers.allocate_output_stack());
            let graph_kind = GraphConnectionKind::from(port);
            let port_index =
                insert_or_append_router_port(segment, router_id, port, buffer_id, &slot);
            let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
            segment
                .graph_edge_mut(resolved.belt_id)
                .unwrap()
                .connect_source(GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)));
        }
    }

    // Apply sink (front) end
    match resolved.to {
        ResolvedEndpoint::Keep => {}
        ResolvedEndpoint::Disconnect => {
            if let Some(lost) = disconnect_sink_with_router_cleanup(segment, resolved.belt_id) {
                result.item_loss.router_buffers.push(lost);
            }
        }
        ResolvedEndpoint::ConnectBuffered { node_id, index } => {
            let graph_node: GraphNode = node_id.into();
            let buffer = allocate_buffer_for_node(segment, node_id, index, true);
            let handle = GraphConnectionHandle::new(graph_node, GraphConnectionKind::Input, index);
            segment
                .graph_edge_mut(resolved.belt_id)
                .unwrap()
                .connect_sink(GraphEndpoint::new(handle, buffer));
        }
        ResolvedEndpoint::ConnectRouter { router_id, slot } => {
            // Sink side of belt → router input port
            let port = RouterPort::new(slot.kind, PortDirection::Input);
            let graph_node: GraphNode = NodeId::Router(router_id).into();
            let buffer_id = segment
                .router_arrays
                .claim_preallocated_buffer(router_id, port)
                .unwrap_or_else(|| segment.connection_buffers.allocate_input_stack());
            let graph_kind = GraphConnectionKind::from(port);
            let port_index =
                insert_or_append_router_port(segment, router_id, port, buffer_id, &slot);
            let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
            segment
                .graph_edge_mut(resolved.belt_id)
                .unwrap()
                .connect_sink(GraphEndpoint::new(handle, BufferRef::Buffer(buffer_id)));
        }
    }

    // Track routers connected via ConnectRouter for waking
    if let ResolvedEndpoint::ConnectRouter { router_id, .. } = &resolved.from {
        routers_to_wake.push(*router_id);
    }
    if let ResolvedEndpoint::ConnectRouter { router_id, .. } = &resolved.to {
        routers_to_wake.push(*router_id);
    }

    // Track source-side factories for waking (may be output-blocked and sleeping)
    if let ResolvedEndpoint::ConnectBuffered {
        node_id: NodeId::Factory(fid),
        ..
    } = &resolved.from
    {
        factories_to_wake.push(*fid);
    }

    // Wake belt so it resumes execution. wake folds in the dirty mark so
    // the cache observes the new endpoint topology this sync.
    let next_tick = segment.current_tick + 1;
    segment.belt_sleep_arrays.wake(
        resolved.belt_id,
        next_tick,
        Some(&mut segment.cache_tracking),
    );
}

/// Wakes routers/factories, recomputes execution order, and runs sanity check.
fn finalize_commit(
    segment: &mut Segment,
    routers_to_wake: &[RouterId],
    factories_to_wake: &[FactoryId],
    registry: &SlotLimitConfigRegistry,
) {
    // Wake all routers that had ports connected in this mutation. wake
    // folds in the cache dirty mark.
    let next_tick = segment.current_tick + 1;
    for router_id in routers_to_wake {
        segment
            .router_arrays
            .wake(*router_id, next_tick, Some(&mut segment.cache_tracking));
    }
    // Wake factories whose output buffers got new belt connections.
    // They may be sleeping (output-blocked) and need to re-evaluate.
    for factory_id in factories_to_wake {
        segment
            .factory_arrays
            .wake(*factory_id, next_tick, Some(&mut segment.cache_tracking));
    }

    // Rebuild execution order and caches eagerly so callers can query
    // topology-derived state (e.g. belt_has_input) immediately after commit.
    segment.recompute_execution_order();

    segment.sanity_check(registry);
}

/// Checks if a belt endpoint depends on a failed pending entity.
///
/// Returns `Some(MutationError)` if the endpoint references a failed pending ID.
/// Builds a `MutationError::InvalidEdgeEndpoint` carrying an opaque
/// `ConnectionTarget` placeholder. Used as the dependency-failure error
/// payload for non-edge ops (recipe / belt-mod / removal / port-reassign)
/// whose pending ref points to a failed add earlier in the batch.
fn dependency_failed_error(node: BuilderBufferedNodeRef) -> MutationError {
    MutationError::InvalidEdgeEndpoint {
        endpoint: BuilderConnectionTarget::Buffered { node, index: 0 },
    }
}

/// Returns `Some(error)` if the factory ref names a pending factory whose
/// `AddFactory` op failed in the same batch.
fn factory_ref_dep_failed(
    r: &BuilderFactoryRef,
    failed: &HashSet<PendingFactoryId>,
) -> Option<MutationError> {
    match r {
        BuilderFactoryRef::Pending(p) if failed.contains(p) => Some(dependency_failed_error(
            BuilderBufferedNodeRef::PendingFactory(*p),
        )),
        _ => None,
    }
}

/// Push a `FailureKind::DependencyFailed` entry into a failures vec.
/// Shared by the many `dep_failed` guard blocks in `commit_inner`.
fn push_dep_failure(
    failures: &mut Vec<(usize, OperationFailure)>,
    op_index: usize,
    error: MutationError,
) {
    failures.push((
        op_index,
        OperationFailure {
            error,
            kind: FailureKind::DependencyFailed,
        },
    ));
}

/// Push a `FailureKind::Direct` entry into a failures vec.
/// Shared by the many direct-apply error arms in `commit_inner`.
fn push_direct_failure(
    failures: &mut Vec<(usize, OperationFailure)>,
    op_index: usize,
    error: MutationError,
) {
    failures.push((
        op_index,
        OperationFailure {
            error,
            kind: FailureKind::Direct,
        },
    ));
}

fn storage_ref_dep_failed(
    r: &BuilderStorageRef,
    failed: &HashSet<PendingStorageId>,
) -> Option<MutationError> {
    match r {
        BuilderStorageRef::Pending(p) if failed.contains(p) => Some(dependency_failed_error(
            BuilderBufferedNodeRef::PendingStorage(*p),
        )),
        _ => None,
    }
}

fn router_ref_dep_failed(
    r: &BuilderRouterRef,
    failed: &HashSet<PendingRouterId>,
) -> Option<MutationError> {
    match r {
        BuilderRouterRef::Pending(p) if failed.contains(p) => {
            Some(MutationError::InvalidEdgeEndpoint {
                endpoint: BuilderConnectionTarget::Router {
                    router: *r,
                    slot: RouterPortSlot::append(RouterPortKind::Priority),
                },
            })
        }
        _ => None,
    }
}

fn slot_bank_ref_dep_failed(
    r: &BuilderSlotBankRef,
    failed: &HashSet<PendingSlotBankId>,
) -> Option<MutationError> {
    match r {
        BuilderSlotBankRef::Pending(p) if failed.contains(p) => Some(dependency_failed_error(
            BuilderBufferedNodeRef::PendingPort(*p, SlotId::new(0)),
        )),
        _ => None,
    }
}

/// Returns `Some(error)` if the belt ref names a pending belt whose
/// `AddEdge` op failed in the same batch. Failed belts are tracked via
/// `result.added_belts`: a successful add writes `Some((id, gen))` at
/// the kind-position; a failed add leaves `None`. So a pending belt
/// whose slot is `None` (or out of range) is a dependency failure.
fn belt_ref_dep_failed(r: &BuilderBeltRef, result: &CommitResult) -> Option<MutationError> {
    match r {
        BuilderBeltRef::Pending(p) if result.belt(*p).is_none() => {
            // Use a sentinel belt id; the caller cares about the kind, not the id.
            Some(MutationError::BeltNotFound(BeltId::new(0)))
        }
        _ => None,
    }
}

/// Returns `Some(error)` if the tank ref names a pending tank whose
/// `AddTank` op failed in the same batch. Mirrors
/// [`belt_ref_dep_failed`] for the fluid-tank kind: an `AddTank` that
/// returns `Err` (or silently skips because its node ref didn't
/// resolve) is recorded in `failed`, and a downstream
/// `RemoveTank { Pending(p) }` referencing it surfaces as a
/// [`FailureKind::DependencyFailed`] cascade instead of silently
/// returning `Ok(())` from `apply_tank_removal`.
fn tank_ref_dep_failed(
    r: &BuilderFluidTankRef,
    failed: &HashSet<PendingFluidTankId>,
) -> Option<MutationError> {
    match r {
        BuilderFluidTankRef::Pending(p) if failed.contains(p) => {
            Some(MutationError::FluidTankDependencyFailed { pending: *p })
        }
        _ => None,
    }
}

/// Returns a [`MutationError::FluidNodeDependencyFailed`] if `r` is a pending
/// fluid-node ref whose `AddFluidNode` op failed earlier in the same batch
/// (`AddFluidNode` became fallible at the node/network cap). Mirrors
/// [`tank_ref_dep_failed`]; used by the tank / fluid-port connect /
/// passive-source attach loops so a dependent surfaces as
/// [`FailureKind::DependencyFailed`] rather than silently skipping.
fn fluid_node_ref_dep_failed(
    r: &BuilderFluidNodeRef,
    failed: &HashSet<PendingFluidNodeId>,
) -> Option<MutationError> {
    match r {
        BuilderFluidNodeRef::Pending(p) if failed.contains(p) => {
            Some(MutationError::FluidNodeDependencyFailed { pending: *p })
        }
        _ => None,
    }
}

fn endpoint_depends_on_failed(
    endpoint: &BuilderBeltEndpointRef,
    failed_factories: &HashSet<PendingFactoryId>,
    failed_storages: &HashSet<PendingStorageId>,
    failed_routers: &HashSet<PendingRouterId>,
    failed_slot_banks: &HashSet<PendingSlotBankId>,
) -> Option<MutationError> {
    let target = match endpoint {
        BuilderBeltEndpointRef::Dangling => return None,
        BuilderBeltEndpointRef::Connected(target) => target,
    };
    match target {
        BuilderConnectionTarget::Buffered { node, .. } => match node {
            BuilderBufferedNodeRef::PendingFactory(pid) if failed_factories.contains(pid) => {
                Some(MutationError::InvalidEdgeEndpoint { endpoint: *target })
            }
            BuilderBufferedNodeRef::PendingStorage(pid) if failed_storages.contains(pid) => {
                Some(MutationError::InvalidEdgeEndpoint { endpoint: *target })
            }
            BuilderBufferedNodeRef::PendingPort(pid, _) if failed_slot_banks.contains(pid) => {
                Some(MutationError::InvalidEdgeEndpoint { endpoint: *target })
            }
            _ => None,
        },
        BuilderConnectionTarget::Router { router, .. } => match router {
            BuilderRouterRef::Pending(pid) if failed_routers.contains(pid) => {
                Some(MutationError::InvalidEdgeEndpoint { endpoint: *target })
            }
            _ => None,
        },
    }
}

/// Checks if a reconnection's endpoint changes depend on failed pending entities.
fn reconnect_depends_on_failed(
    new_from: &EndpointChange,
    new_to: &EndpointChange,
    failed_factories: &HashSet<PendingFactoryId>,
    failed_storages: &HashSet<PendingStorageId>,
    failed_routers: &HashSet<PendingRouterId>,
    failed_slot_banks: &HashSet<PendingSlotBankId>,
) -> Option<MutationError> {
    if let EndpointChange::Connect(target) = new_from {
        let endpoint_ref = BuilderBeltEndpointRef::Connected(*target);
        if let Some(e) = endpoint_depends_on_failed(
            &endpoint_ref,
            failed_factories,
            failed_storages,
            failed_routers,
            failed_slot_banks,
        ) {
            return Some(e);
        }
    }
    if let EndpointChange::Connect(target) = new_to {
        let endpoint_ref = BuilderBeltEndpointRef::Connected(*target);
        if let Some(e) = endpoint_depends_on_failed(
            &endpoint_ref,
            failed_factories,
            failed_storages,
            failed_routers,
            failed_slot_banks,
        ) {
            return Some(e);
        }
    }
    None
}

/// Disconnects a belt's source endpoint, cleaning up router port if connected to a router.
///
/// Returns `Some((router_id, stack))` if the disconnected port's buffer contained an item.
fn disconnect_source_with_router_cleanup(
    segment: &mut Segment,
    belt_id: BeltId,
) -> Option<(RouterId, Stack)> {
    // Extract router cleanup info from the graph edge (immutable borrow).
    // We use the buffer ID (not positional index) because indices can become
    // stale after append_port operations.
    let router_cleanup = {
        let edge_idx = segment.belt_to_graph_edge[belt_id.idx()];
        debug_assert!(edge_idx != NO_EDGE, "belt {belt_id:?} has no graph edge");
        let edge = &segment.graph_edges[edge_idx];
        debug_assert_eq!(
            edge.belt, belt_id,
            "belt generation mismatch in disconnect_from"
        );
        edge.from.as_ref().and_then(|endpoint| {
            if let GraphNode::Router(router_id) = endpoint.node() {
                let port = endpoint.kind().to_router_port()?;
                let buffer_id = match endpoint.buffer {
                    BufferRef::Buffer(id) => id,
                    _ => return None,
                };
                Some((router_id, port, buffer_id))
            } else {
                None
            }
        })
    };
    // Remove the router port and drain the buffer if this was a router connection
    let lost_item = if let Some((router_id, port, buffer_id)) = router_cleanup {
        let removed = segment
            .router_arrays
            .remove_port_by_buffer(router_id, port, buffer_id);
        removed.and_then(|id| {
            segment
                .connection_buffers
                .get_mut(id)
                .and_then(|buf| buf.take_stack())
                .map(|stack| (router_id, stack))
        })
    } else {
        None
    };
    segment.graph_edge_mut(belt_id).unwrap().disconnect_source();
    lost_item
}

/// Disconnects a belt's sink endpoint, cleaning up router port if connected to a router.
///
/// Returns `Some((router_id, stack))` if the disconnected port's buffer contained an item.
fn disconnect_sink_with_router_cleanup(
    segment: &mut Segment,
    belt_id: BeltId,
) -> Option<(RouterId, Stack)> {
    // Extract router cleanup info from the graph edge (immutable borrow).
    // We use the buffer ID (not positional index) because indices can become
    // stale after append_port operations.
    let router_cleanup = {
        let edge_idx = segment.belt_to_graph_edge[belt_id.idx()];
        debug_assert!(edge_idx != NO_EDGE, "belt {belt_id:?} has no graph edge");
        let edge = &segment.graph_edges[edge_idx];
        debug_assert_eq!(
            edge.belt, belt_id,
            "belt generation mismatch in disconnect_to"
        );
        edge.to.as_ref().and_then(|endpoint| {
            if let GraphNode::Router(router_id) = endpoint.node() {
                let port = endpoint.kind().to_router_port()?;
                let buffer_id = match endpoint.buffer {
                    BufferRef::Buffer(id) => id,
                    _ => return None,
                };
                Some((router_id, port, buffer_id))
            } else {
                None
            }
        })
    };
    // Remove the router port and drain the buffer if this was a router connection
    let lost_item = if let Some((router_id, port, buffer_id)) = router_cleanup {
        let removed = segment
            .router_arrays
            .remove_port_by_buffer(router_id, port, buffer_id);
        removed.and_then(|id| {
            segment
                .connection_buffers
                .get_mut(id)
                .and_then(|buf| buf.take_stack())
                .map(|stack| (router_id, stack))
        })
    } else {
        None
    };
    segment.graph_edge_mut(belt_id).unwrap().disconnect_sink();
    lost_item
}

/// Reassigns a router port's kind (Priority ↔ RoundRobin) without disconnecting.
///
/// Moves the connection buffer ID between the router's port lists, updates
/// the graph endpoint, and fixes stale indices on other endpoints sharing
/// the same router and old/new port kind.
fn apply_port_reassignment(
    segment: &mut Segment,
    router_ref: BuilderRouterRef,
    belt_ref: BuilderBeltRef,
    target: RouterPortSlot,
    result: &CommitResult,
    routers_to_wake: &mut Vec<RouterId>,
) -> Result<(), MutationError> {
    let Some(router_id) = router_ref.resolve(&result.added_routers) else {
        return Ok(());
    };
    let Some(belt_id) = belt_ref.resolve(&result.added_belts) else {
        return Ok(());
    };
    // 1. Look up the graph edge for this belt.
    let edge_idx = segment
        .belt_to_graph_edge
        .get(belt_id.idx())
        .copied()
        .unwrap_or(NO_EDGE);
    if edge_idx == NO_EDGE {
        return Err(MutationError::BeltNotFound(belt_id));
    }

    // 2. Find which endpoint connects to this router (read-only borrow).
    let reassign_info = {
        let edge = &segment.graph_edges[edge_idx];
        let find_router_buffer = |ep: &GraphEndpoint| -> Option<ConnectionBufferId> {
            if ep.node() != GraphNode::Router(router_id) {
                return None;
            }
            match ep.buffer {
                BufferRef::Buffer(id) => Some(id),
                _ => None,
            }
        };

        // Check `to` endpoint (Input direction) first, then `from` (Output direction).
        edge.to
            .as_ref()
            .and_then(find_router_buffer)
            .map(|id| (id, PortDirection::Input, false))
            .or_else(|| {
                edge.from
                    .as_ref()
                    .and_then(find_router_buffer)
                    .map(|id| (id, PortDirection::Output, true))
            })
    };

    let Some((buffer_id, direction, is_from)) = reassign_info else {
        return Err(MutationError::BeltNotFound(belt_id));
    };

    // 3. Check if already the target kind (no-op).
    let old_gck = {
        let edge = &segment.graph_edges[edge_idx];
        let ep = if is_from {
            edge.from.as_ref()
        } else {
            edge.to.as_ref()
        }
        .unwrap();
        let old_port = ep.kind().to_router_port();
        match old_port {
            Some(p) if p.kind == target.kind => return Ok(()), // already correct kind
            Some(_) => ep.kind(),
            None => return Err(MutationError::BeltNotFound(belt_id)), // not a router connection
        }
    };

    // 4. Move the buffer between port lists.
    let result = segment
        .router_arrays
        .reassign_port_kind(router_id, buffer_id, direction, target);
    let ReassignResult::Moved { from, to } = result else {
        return match result {
            ReassignResult::AlreadyCorrect(_) => Ok(()),
            ReassignResult::NotFound => Err(MutationError::RouterNotFound(router_id)),
            ReassignResult::Moved { .. } => unreachable!(),
        };
    };

    // 5. Compute new GraphConnectionKind.
    let new_port = RouterPort::new(target.kind, direction);
    let new_gck = GraphConnectionKind::from(new_port);

    // 6. Update this edge's endpoint.
    {
        let edge = &mut segment.graph_edges[edge_idx];
        let ep = if is_from {
            edge.from.as_mut()
        } else {
            edge.to.as_mut()
        }
        .unwrap();
        ep.handle.kind = new_gck;
        ep.handle.index = to.index;
    }

    // 7. Fix stale indices on other endpoints connected to same router.
    for (i, edge) in segment.graph_edges.iter_mut().enumerate() {
        if i == edge_idx {
            continue;
        }
        for ep in [&mut edge.from, &mut edge.to].into_iter().flatten() {
            if ep.node() != GraphNode::Router(router_id) {
                continue;
            }
            // Fix old list: indices after removed position shift down.
            if ep.handle.kind == old_gck && ep.handle.index > from.index {
                ep.handle.index -= 1;
            }
            // Fix new list: indices at or after inserted position shift up.
            if ep.handle.kind == new_gck && ep.handle.index >= to.index {
                ep.handle.index += 1;
            }
        }
    }

    // 8. Wake the router.
    routers_to_wake.push(router_id);
    Ok(())
}

/// Inserts or appends a port into a router's port list, fixing graph indices if needed.
///
/// When `slot.index == usize::MAX`, appends via `append_port` (no index fixup needed).
/// Otherwise, inserts at the specified position via `insert_port_at` and shifts all
/// existing graph endpoints at or beyond the insertion point.
///
/// # Important
/// Must be called BEFORE the new edge's `GraphEndpoint` is written to `graph_edges`,
/// otherwise the newly inserted port's endpoint would be double-shifted.
fn insert_or_append_router_port(
    segment: &mut Segment,
    router_id: RouterId,
    port: RouterPort,
    buffer_id: ConnectionBufferId,
    slot: &RouterPortSlot,
) -> usize {
    if slot.index == usize::MAX {
        segment
            .router_arrays
            .append_port(router_id, port, buffer_id)
    } else {
        let idx = segment
            .router_arrays
            .insert_port_at(router_id, port, buffer_id, slot.index);
        fix_router_indices_after_insert(segment, router_id, port, idx);
        idx
    }
}

/// Fixes graph endpoint indices after inserting a port into a router's port list.
///
/// All existing graph endpoints connected to the same router and port (kind + direction)
/// with an index >= `inserted_at` are shifted up by 1.
///
/// Must be called BEFORE the new edge's `GraphEndpoint` is set on the graph,
/// to avoid double-shifting the inserted port.
fn fix_router_indices_after_insert(
    segment: &mut Segment,
    router_id: RouterId,
    port: RouterPort,
    inserted_at: usize,
) {
    let graph_node = GraphNode::Router(router_id);
    let gck = GraphConnectionKind::from(port);
    for edge in segment.graph_edges.iter_mut() {
        for ep in [&mut edge.from, &mut edge.to].into_iter().flatten() {
            if ep.node() == graph_node && ep.handle.kind == gck && ep.handle.index >= inserted_at {
                ep.handle.index += 1;
            }
        }
    }
}

/// Resolves a BuilderBufferedNodeRef to a concrete NodeId (factory, storage, or slot).
fn resolve_buffered_node_ref(
    segment: &Segment,
    node_ref: BuilderBufferedNodeRef,
    result: &CommitResult,
) -> Result<NodeId, MutationError> {
    match node_ref {
        BuilderBufferedNodeRef::ExistingFactory(id) => {
            // Check bounds - tombstone checking will be added later
            if id.idx() < segment.factory_arrays().len() {
                Ok(NodeId::Factory(id))
            } else {
                Err(MutationError::FactoryNotFound(id))
            }
        }
        BuilderBufferedNodeRef::ExistingStorage(id) => {
            if segment.storage_arrays().is_valid(id) {
                Ok(NodeId::Storage(id))
            } else {
                Err(MutationError::StorageNotFound(id))
            }
        }
        BuilderBufferedNodeRef::ExistingPort(slot_bank_id, slot_id) => {
            let slot_arrays = segment.port_state().slot_banks().slot_states();
            let Some(slot_bank) = slot_arrays.get(slot_bank_id.0 as usize) else {
                return Err(MutationError::SlotNotFound {
                    bank: slot_bank_id,
                    slot: slot_id,
                });
            };
            if slot_id.0 as usize >= slot_bank.slot_count() {
                return Err(MutationError::SlotNotFound {
                    bank: slot_bank_id,
                    slot: slot_id,
                });
            }
            Ok(NodeId::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            }))
        }
        BuilderBufferedNodeRef::PendingFactory(pending_id) => result
            .factory(pending_id)
            .map(NodeId::Factory)
            .ok_or(MutationError::InvalidEdgeEndpoint {
                endpoint: BuilderConnectionTarget::Buffered {
                    node: node_ref,
                    index: 0,
                },
            }),
        BuilderBufferedNodeRef::PendingStorage(pending_id) => result
            .storage(pending_id)
            .map(NodeId::Storage)
            .ok_or(MutationError::InvalidEdgeEndpoint {
                endpoint: BuilderConnectionTarget::Buffered {
                    node: node_ref,
                    index: 0,
                },
            }),
        BuilderBufferedNodeRef::PendingPort(pending_id, slot_id) => {
            let local_id =
                result
                    .slot_bank(pending_id)
                    .ok_or(MutationError::InvalidEdgeEndpoint {
                        endpoint: BuilderConnectionTarget::Buffered {
                            node: node_ref,
                            index: 0,
                        },
                    })?;
            let slot_arrays = segment.port_state().slot_banks().slot_states();
            let Some(slot_bank) = slot_arrays.get(local_id.0 as usize) else {
                return Err(MutationError::SlotNotFound {
                    bank: local_id,
                    slot: slot_id,
                });
            };
            if slot_id.0 as usize >= slot_bank.slot_count() {
                return Err(MutationError::SlotNotFound {
                    bank: local_id,
                    slot: slot_id,
                });
            }
            Ok(NodeId::Port(PortId {
                bank: local_id,
                slot: slot_id,
            }))
        }
    }
}

/// Resolves a BuilderRouterRef to a concrete RouterId.
fn resolve_router_ref(
    segment: &Segment,
    router_ref: BuilderRouterRef,
    result: &CommitResult,
    slot: RouterPortSlot,
) -> Result<RouterId, MutationError> {
    match router_ref {
        BuilderRouterRef::Existing(id) => {
            if segment.router_arrays().is_valid(id) {
                Ok(id)
            } else {
                Err(MutationError::RouterNotFound(id))
            }
        }
        BuilderRouterRef::Pending(pending_id) => {
            result
                .router(pending_id)
                .ok_or(MutationError::InvalidEdgeEndpoint {
                    endpoint: BuilderConnectionTarget::Router {
                        router: router_ref,
                        slot,
                    },
                })
        }
    }
}

/// Resolves the `(SlotLimitConfigId, BufferFilter)` pair to allocate (or
/// re-derive when reconfiguring) a connection buffer attached to one slot of
/// a slot bank. Single source of truth so initial wiring and slot-reconfig
/// mutations agree on what filter / config-id a slot's buffer should carry.
///
/// - `config_id` falls back to `SlotLimitConfigId(0)` when the slot bank is
///   tombstoned (preserving the existing wiring-time tolerance for stale
///   refs).
/// - `filter` is `Typed(item_type)` when the slot has an item type set,
///   otherwise `RejectAll` — matching how `Disabled` slots and unconfigured
///   slots both report `item_type: None`.
fn slot_buffer_params(
    segment: &Segment,
    slot_bank_id: SlotBankId,
    slot_id: SlotId,
) -> (SlotLimitConfigId, BufferFilter) {
    let slot_bank_cfg = segment.port_state().slot_banks().config(slot_bank_id);
    let config_id = slot_bank_cfg
        .map(|c| c.slot_limit_config_id)
        .unwrap_or(SlotLimitConfigId(0));
    let filter = slot_bank_cfg
        .and_then(|c| c.slots.get(slot_id.0 as usize))
        .and_then(|s| s.item_type)
        .map_or(BufferFilter::RejectAll, BufferFilter::Typed);
    (config_id, filter)
}

/// Collects every live `ConnectionBufferId` attached to one slot of a
/// slot bank. Both directions are included: belt edges that feed into the
/// slot (slot is the `to` endpoint, belt → InputItem buffer) and belt
/// edges that drain out of the slot (slot is the `from` endpoint,
/// OutputItem buffer → belt). Storage refs and router-side stack refs are
/// not possible here because slots wire only to `BufferRef::Buffer`.
///
/// O(num_edges); used only on the cold reconfig / topology paths, not the
/// per-tick hot path.
fn slot_attached_buffers(
    segment: &Segment,
    slot_bank_id: SlotBankId,
    slot_id: SlotId,
) -> Vec<ConnectionBufferId> {
    let target = GraphNode::Port(PortId {
        bank: slot_bank_id,
        slot: slot_id,
    });
    let mut bufs = Vec::new();
    for edge in segment.graph_edges() {
        if let Some(ep) = edge.from
            && ep.node() == target
            && let BufferRef::Buffer(id) = ep.buffer
        {
            bufs.push(id);
        }
        if let Some(ep) = edge.to
            && ep.node() == target
            && let BufferRef::Buffer(id) = ep.buffer
        {
            bufs.push(id);
        }
    }
    bufs
}

/// Allocates the appropriate buffer for connecting a belt endpoint to a node.
///
/// `is_sink` indicates whether this is the destination (input) side of the belt.
/// For factories, uses the pre-allocated buffer at the given `index`.
/// For other node types, allocates a new buffer on demand.
///
/// **Keep [`node_buffer_mints`] in sync (review D4):** it is the read-only
/// pre-mint predictor the entity-cap edge/reconnect gate counts with. If the
/// per-node-kind mint decision here changes, update that predictor too — an
/// under-count is only caught by the append `debug_assert!` (debug-only), an
/// over-count silently over-rejects a valid build.
fn allocate_buffer_for_node(
    segment: &mut Segment,
    node_id: NodeId,
    index: usize,
    is_sink: bool,
) -> BufferRef {
    if is_sink {
        match node_id {
            NodeId::Storage(id) => BufferRef::Storage(id),
            NodeId::Factory(fid) => {
                let input_ids = segment.factory_arrays().input_buffer_ids(fid);
                let id = input_ids
                    .get(index)
                    .copied()
                    .expect("factory input buffer at index should exist");
                BufferRef::Buffer(id)
            }
            NodeId::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            }) => {
                let (config_id, filter) = slot_buffer_params(segment, slot_bank_id, slot_id);
                let id = segment
                    .connection_buffers
                    .allocate_input_item(config_id, filter);
                BufferRef::Buffer(id)
            }
            NodeId::Router(_) => {
                let id = segment.connection_buffers.allocate_input_stack();
                BufferRef::Buffer(id)
            }
        }
    } else {
        match node_id {
            NodeId::Storage(id) => BufferRef::Storage(id),
            NodeId::Factory(fid) => {
                let output_ids = segment.factory_arrays().output_buffer_ids(fid);
                let id = output_ids
                    .get(index)
                    .copied()
                    .expect("factory output buffer at index should exist");
                BufferRef::Buffer(id)
            }
            NodeId::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            }) => {
                let (config_id, filter) = slot_buffer_params(segment, slot_bank_id, slot_id);
                let id = segment.connection_buffers.allocate_output_item(
                    config_id,
                    Some(DEFAULT_OUTPUT_STACK_SIZE),
                    filter,
                );
                BufferRef::Buffer(id)
            }
            NodeId::Router(_) => {
                let id = segment.connection_buffers.allocate_output_stack();
                BufferRef::Buffer(id)
            }
        }
    }
}

/// Read-only count of the connection buffers a new belt's two endpoints would
/// mint (`AddEdge`), mirroring [`resolve_belt_endpoint`]'s allocation decisions
/// without side effects. The entity-cap gate pre-checks this against
/// connection-buffer headroom before minting the belt.
///
/// An unresolvable endpoint ref counts 0 — `add_edge_to_segment` surfaces the
/// resolution error on the normal path (its mint-then-tombstone rollback keeps
/// the belt-slot generation semantics intact), so the cap gate must not
/// pre-empt that path; it only guards headroom.
fn edge_endpoint_buffer_mints(
    segment: &Segment,
    spec: &BuilderPendingEdgeSpec,
    result: &CommitResult,
) -> usize {
    edge_endpoint_mints(segment, &spec.from, result, false)
        + edge_endpoint_mints(segment, &spec.to, result, true)
}

fn edge_endpoint_mints(
    segment: &Segment,
    endpoint: &BuilderBeltEndpointRef,
    result: &CommitResult,
    is_sink: bool,
) -> usize {
    let target = match endpoint {
        BuilderBeltEndpointRef::Dangling => return 0,
        BuilderBeltEndpointRef::Connected(target) => target,
    };
    match target {
        BuilderConnectionTarget::Router { router, slot } => {
            let Ok(router_id) = resolve_router_ref(segment, *router, result, *slot) else {
                return 0;
            };
            let port = RouterPort::new(slot.kind, port_direction(is_sink));
            usize::from(
                !segment
                    .router_arrays()
                    .has_preallocated_buffer(router_id, port),
            )
        }
        BuilderConnectionTarget::Buffered { node, .. } => {
            match resolve_buffered_node_ref(segment, *node, result) {
                Ok(node_id) => node_buffer_mints(node_id),
                Err(_) => 0,
            }
        }
    }
}

/// Whether [`allocate_buffer_for_node`] mints a connection buffer for
/// `node_id`: a slot-bank port or a router allocates a fresh item/stack
/// buffer; a storage or factory endpoint reuses an existing `BufferRef` and
/// mints none.
fn node_buffer_mints(node_id: NodeId) -> usize {
    match node_id {
        NodeId::Port(_) | NodeId::Router(_) => 1,
        NodeId::Storage(_) | NodeId::Factory(_) => 0,
    }
}

/// Read-only count of the connection buffers a validated reconnect would mint,
/// mirroring [`apply_resolved_reconnect`]: a `ConnectBuffered` to a slot bank
/// or a `ConnectRouter` whose preallocated pool is empty mints one; `Keep` /
/// `Disconnect` mint none. The `from` side connects as an output port, the
/// `to` side as an input port (matching the apply direction).
fn reconnect_buffer_mints(segment: &Segment, resolved: &ResolvedReconnect) -> usize {
    resolved_endpoint_mints(segment, &resolved.from, false)
        + resolved_endpoint_mints(segment, &resolved.to, true)
}

fn resolved_endpoint_mints(segment: &Segment, endpoint: &ResolvedEndpoint, is_sink: bool) -> usize {
    match endpoint {
        ResolvedEndpoint::Keep | ResolvedEndpoint::Disconnect => 0,
        ResolvedEndpoint::ConnectBuffered { node_id, .. } => node_buffer_mints(*node_id),
        ResolvedEndpoint::ConnectRouter { router_id, slot } => {
            let port = RouterPort::new(slot.kind, port_direction(is_sink));
            usize::from(
                !segment
                    .router_arrays()
                    .has_preallocated_buffer(*router_id, port),
            )
        }
    }
}

/// The router port direction a belt endpoint claims: the sink (front) end of a
/// belt feeds a router **input** port; the source (back) end drains a router
/// **output** port.
fn port_direction(is_sink: bool) -> PortDirection {
    if is_sink {
        PortDirection::Input
    } else {
        PortDirection::Output
    }
}

/// Resolves a `BeltEndpointRef` to a graph connection handle and buffer ref.
///
/// Returns `Ok(None)` for dangling endpoints, `Ok(Some(...))` for connected ones.
/// `is_sink` indicates whether this is the destination (input) side of the belt.
///
/// For routers with pre-allocated buffers, claims one from the router's pool.
/// Otherwise allocates a new buffer. Registers the port via `append_port` or
/// `insert_port_at` depending on the slot's index.
fn resolve_belt_endpoint(
    segment: &mut Segment,
    endpoint: &BuilderBeltEndpointRef,
    result: &CommitResult,
    is_sink: bool,
) -> Result<Option<(GraphConnectionHandle, BufferRef)>, MutationError> {
    let target = match endpoint {
        BuilderBeltEndpointRef::Dangling => return Ok(None),
        BuilderBeltEndpointRef::Connected(target) => target,
    };

    match target {
        BuilderConnectionTarget::Router { router, slot } => {
            let router_id = resolve_router_ref(segment, *router, result, *slot)?;

            let direction = if is_sink {
                PortDirection::Input
            } else {
                PortDirection::Output
            };
            let port = RouterPort::new(slot.kind, direction);

            // Claim a pre-allocated buffer if available, otherwise allocate a new one
            let buffer_id = if let Some(buf) = segment
                .router_arrays
                .claim_preallocated_buffer(router_id, port)
            {
                buf
            } else if is_sink {
                segment.connection_buffers.allocate_input_stack()
            } else {
                segment.connection_buffers.allocate_output_stack()
            };
            let port_index =
                insert_or_append_router_port(segment, router_id, port, buffer_id, slot);

            let graph_node = GraphNode::Router(router_id);
            let graph_kind = GraphConnectionKind::from(port);
            let handle = GraphConnectionHandle::new(graph_node, graph_kind, port_index);
            Ok(Some((handle, BufferRef::Buffer(buffer_id))))
        }
        BuilderConnectionTarget::Buffered { node, index } => {
            let node_id = resolve_buffered_node_ref(segment, *node, result)?;
            let graph_node: GraphNode = node_id.into();
            let buffer = allocate_buffer_for_node(segment, node_id, *index, is_sink);

            let kind = if is_sink {
                GraphConnectionKind::Input
            } else {
                GraphConnectionKind::Output
            };
            let handle = GraphConnectionHandle::new(graph_node, kind, *index);
            Ok(Some((handle, buffer)))
        }
    }
}

/// Internal enum for tracking removal operations.
#[derive(Debug, Clone)]
enum RemovalOp {
    Factory(BuilderFactoryRef, bool),
    Storage(BuilderStorageRef, bool),
    Router(BuilderRouterRef, bool),
    SlotBank(BuilderSlotBankRef, bool),
    Belt(BuilderBeltRef),
}

/// Internal enum for the trailing compiled-mode control category.
/// Compile/decompile apply strictly last in a batch so a mutate-then-compile
/// batch compiles against post-mutation topology.
#[derive(Debug, Clone, Copy)]
enum CompileControlOp {
    Compile { sticky: bool },
    Decompile,
}

/// Internal enum for tracking recipe modification operations.
///
/// `SetWithBuffers` is an atomic "resize buffers, resize fluid buffers,
/// and set recipe" op routed through a single op_index. It exists so
/// the wire variant `SegmentOp::SetFactoryRecipeWithBuffers` maps 1:1
/// to one pending entry — without that, the wire-side re-keying of
/// `op_results` and `builder_failures` assumed
/// `pending.len() == effective_ops.len()` and panicked when SFRWB was
/// followed by an overlay-tracked op.
#[derive(Debug, Clone)]
enum RecipeOp {
    Resize(BuilderFactoryRef, usize, usize),
    ResizeFluid(
        BuilderFactoryRef,
        usize,
        usize,
        CompactFluidVolume,
        CompactFluidVolume,
    ),
    Set(BuilderFactoryRef, Recipe, u16),
    /// Atomic SFRWB. Apply chains `apply_resize_factory_buffers_inner`
    /// → `apply_resize_fluid_buffers_inner` → `apply_set_factory_recipe_inner`
    /// fail-fast.
    SetWithBuffers(
        BuilderFactoryRef,
        Recipe,
        u16,
        CompactFluidVolume,
        CompactFluidVolume,
    ),
    Clear(BuilderFactoryRef),
}

impl RecipeOp {
    /// Returns the factory ref this operation targets.
    fn factory_ref(&self) -> BuilderFactoryRef {
        match self {
            RecipeOp::Resize(r, _, _)
            | RecipeOp::ResizeFluid(r, _, _, _, _)
            | RecipeOp::Set(r, _, _)
            | RecipeOp::SetWithBuffers(r, _, _, _, _)
            | RecipeOp::Clear(r) => *r,
        }
    }
}

/// Internal enum for tracking slot reconfiguration operations.
/// All three variants share the same dispatch shape: validate the slot bank
/// One of the six storage item ops (pull + 5 write ops). Carried in
/// the consolidated `CategorizedOps::storage_item_ops` bin so all six
/// apply in **wire order** within a single batch — unlike the broader
/// kind-based categorization, storage item ops have no Pending-ref or
/// removal-cascade dependency that requires kind grouping. Wire order
/// matches caller intuition for player-driven inventory flows ("push
/// then take" actually pushes then takes).
#[derive(Debug, Clone)]
enum StorageItemOp {
    Pull {
        storage: BuilderStorageRef,
        max_stacks: u32,
        stack_size: u16,
    },
    SetSlot {
        storage: BuilderStorageRef,
        index: u32,
        stack: Stack,
    },
    TakeSlot {
        storage: BuilderStorageRef,
        index: u32,
    },
    MoveStack {
        storage: BuilderStorageRef,
        from: u32,
        to: u32,
    },
    SplitStack {
        storage: BuilderStorageRef,
        from: u32,
        count: u16,
        to: u32,
    },
    PushStacks {
        storage: BuilderStorageRef,
        stacks: Vec<Stack>,
    },
}

impl StorageItemOp {
    /// Returns the `BuilderStorageRef` this op targets — used by the
    /// commit pipeline's dep_failed → resolve → is_valid pre-pass.
    fn storage_ref(&self) -> &BuilderStorageRef {
        match self {
            Self::Pull { storage, .. }
            | Self::SetSlot { storage, .. }
            | Self::TakeSlot { storage, .. }
            | Self::MoveStack { storage, .. }
            | Self::SplitStack { storage, .. }
            | Self::PushStacks { storage, .. } => storage,
        }
    }
}

/// One of the two factory connection-buffer item ops (push + pull).
/// Carried in the consolidated `CategorizedOps::factory_buffer_item_ops`
/// bin so push and pull apply in **wire order** within a single batch
/// — same shape as `StorageItemOp`. Wire order matches caller
/// intuition for player-driven inventory flows ("push then pull"
/// observes the post-push state).
#[derive(Debug, Clone)]
enum FactoryBufferItemOp {
    Push {
        factory: BuilderFactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    },
    Pull {
        factory: BuilderFactoryRef,
        port: FactoryBufferPort,
        count: u16,
    },
}

impl FactoryBufferItemOp {
    /// Returns the `BuilderFactoryRef` this op targets — used by the
    /// commit pipeline's dep_failed → resolve → is_valid pre-pass.
    fn factory_ref(&self) -> &BuilderFactoryRef {
        match self {
            Self::Push { factory, .. } | Self::Pull { factory, .. } => factory,
        }
    }
}

/// One of the two slot item-count ops (add + remove). Carried
/// in the consolidated `CategorizedOps::slot_item_ops` bin so
/// add and remove apply in **wire order** within a single batch — same
/// shape as `StorageItemOp` and `FactoryBufferItemOp` (the wire-order
/// bin pattern, generalized
/// to all "item-count" op families). Wire order matches caller
/// intuition for player-driven inventory flows.
#[derive(Debug, Clone)]
enum SlotItemOp {
    Add {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        quantity: u16,
    },
    Remove {
        bank: BuilderSlotBankRef,
        slot: SlotId,
        quantity: u16,
    },
}

impl SlotItemOp {
    /// Returns the `BuilderSlotBankRef` this op targets — used by the
    /// commit pipeline's dep_failed → resolve → is_valid pre-pass.
    fn slot_bank_ref(&self) -> &BuilderSlotBankRef {
        match self {
            Self::Add { bank, .. } | Self::Remove { bank, .. } => bank,
        }
    }
}

/// ref, then update slot-bank config + (when needed) every connected belt
/// buffer's filter or stored config_id.
#[derive(Debug, Clone)]
#[allow(clippy::enum_variant_names)] // all "Set*" because these are setters
enum SlotConfigOp {
    SetItemType(BuilderSlotBankRef, SlotId, Option<factory_types::ItemType>),
    SetMode(BuilderSlotBankRef, SlotId, SlotMode),
    SetSlotLimitConfigId(BuilderSlotBankRef, SlotLimitConfigId),
}

impl SlotConfigOp {
    fn slot_bank_ref(&self) -> BuilderSlotBankRef {
        match self {
            SlotConfigOp::SetItemType(s, _, _)
            | SlotConfigOp::SetMode(s, _, _)
            | SlotConfigOp::SetSlotLimitConfigId(s, _) => *s,
        }
    }

    /// The slot a *retype* op targets — `Some` for item-type / mode changes
    /// (the ops the 0-lead op-gate rejects under
    /// [`ApplyContext::Direct`]: a mid-flight retype races in-flight
    /// withdraws and orphans the paired deposit), `None` for
    /// `SetSlotLimitConfigId` (never changes which item a slot
    /// supplies/demands, so it applies freely under either context).
    fn retype_slot(&self) -> Option<SlotId> {
        match self {
            SlotConfigOp::SetItemType(_, slot, _) | SlotConfigOp::SetMode(_, slot, _) => {
                Some(*slot)
            }
            SlotConfigOp::SetSlotLimitConfigId(..) => None,
        }
    }
}

/// Storage-side reconfiguration ops that share the dep-fail / resolve /
/// is-valid silent-skip pipeline. Currently `slot_limit_config_id` and
/// extraction `mode`.
#[derive(Debug, Clone)]
#[allow(clippy::enum_variant_names)] // all "Set*" because these are setters
enum StorageSlotOp {
    SetLimitConfig(BuilderStorageRef, SlotLimitConfigId),
    SetMode(BuilderStorageRef, StorageMode),
}

impl StorageSlotOp {
    fn storage_ref(&self) -> BuilderStorageRef {
        match self {
            StorageSlotOp::SetLimitConfig(s, _) | StorageSlotOp::SetMode(s, _) => *s,
        }
    }
}

/// Collects fluid offline reports for a factory's current config before mutation.
///
/// If the factory is online and has fluid requirements, this snapshots the old
/// rates into `result.fluid_consumers_offline` / `fluid_producers_offline`.
/// The execution path naturally emits online reports with new rates when the
/// factory next starts a cycle.
/// Collects power offline reports for a factory that is about to be mutated.
/// If the factory is online (mid-cycle) and has a power role, records the
/// offline transition so the caller (Universe) can update the network.
fn collect_power_offline_reports(segment: &Segment, id: FactoryId, result: &mut CommitResult) {
    if !segment.factory_arrays().is_online(id) {
        return;
    }
    let Some(config) = segment.factory_arrays().config(id) else {
        return;
    };
    let Some(network_id) = config.network_id else {
        return;
    };
    match config.power_role {
        PowerRole::Producer { power } => {
            result.power_generators_offline.push((network_id, power));
        }
        PowerRole::Consumer { power } => {
            result.power_consumers_offline.push((network_id, power));
        }
        PowerRole::None => {}
    }
}

fn collect_fluid_offline_reports(segment: &Segment, id: FactoryId, result: &mut CommitResult) {
    if !segment.factory_arrays().is_online(id) {
        return;
    }
    let Some(config) = segment.factory_arrays().config(id) else {
        return;
    };
    let tpc = segment.factory_arrays().ticks_per_cycle(id);
    let consumer_ids = segment.factory_arrays().fluid_consumer_ids(id);
    debug_assert_eq!(consumer_ids.len(), config.fluid_inputs.len());
    for (i, &cid) in consumer_ids.iter().enumerate() {
        if let Some(network_id) = segment.fluid_buffers().consumer_network_id(cid) {
            let rate = crate::fluid::fluid_rate_per_tick(
                config.fluid_inputs[i].volume_per_cycle as u64,
                tpc as u64,
            );
            result.fluid_consumers_offline.push((network_id, rate));
        }
    }
    let producer_ids = segment.factory_arrays().fluid_producer_ids(id);
    debug_assert_eq!(producer_ids.len(), config.fluid_outputs.len());
    for (i, &pid) in producer_ids.iter().enumerate() {
        if let Some(network_id) = segment.fluid_buffers().producer_network_id(pid) {
            let rate = crate::fluid::fluid_rate_per_tick(
                config.fluid_outputs[i].volume_per_cycle as u64,
                tpc as u64,
            );
            result.fluid_producers_offline.push((network_id, rate));
        }
    }
}

/// Resolved endpoint action for the two-pass reconnection approach.
enum ResolvedEndpoint {
    Keep,
    Disconnect,
    /// Connect to a buffered node (factory, storage, slot).
    ConnectBuffered {
        node_id: NodeId,
        index: usize,
    },
    /// Connect to a router at a specific port slot.
    ConnectRouter {
        router_id: RouterId,
        slot: RouterPortSlot,
    },
}

/// A fully-validated reconnection ready to apply.
struct ResolvedReconnect {
    belt_id: BeltId,
    from: ResolvedEndpoint,
    to: ResolvedEndpoint,
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

    #[test]
    fn test_pending_id_creation() {
        let factory = PendingFactoryId(0);
        let storage = PendingStorageId(1);
        let router = PendingRouterId(2);
        let belt = PendingBeltId(3);

        assert_eq!(factory.0, 0);
        assert_eq!(storage.0, 1);
        assert_eq!(router.0, 2);
        assert_eq!(belt.0, 3);
    }

    #[test]
    fn test_buffered_node_ref_from_impls() {
        let factory_id = FactoryId::new(0);
        let storage_id = StorageId::new(1);
        let pending_factory = PendingFactoryId(2);
        let pending_storage = PendingStorageId(3);

        assert!(matches!(
            BuilderBufferedNodeRef::from(factory_id),
            BuilderBufferedNodeRef::ExistingFactory(_)
        ));
        assert!(matches!(
            BuilderBufferedNodeRef::from(storage_id),
            BuilderBufferedNodeRef::ExistingStorage(_)
        ));
        assert!(matches!(
            BuilderBufferedNodeRef::from(pending_factory),
            BuilderBufferedNodeRef::PendingFactory(_)
        ));
        assert!(matches!(
            BuilderBufferedNodeRef::from(pending_storage),
            BuilderBufferedNodeRef::PendingStorage(_)
        ));
    }

    #[test]
    fn test_router_ref_from_impls() {
        let router_id = RouterId::new(0);
        let pending_router = PendingRouterId(1);

        assert!(matches!(
            RouterIdRef::from((router_id, RouterGeneration::ZERO)),
            RouterIdRef::External { .. }
        ));
        assert!(matches!(
            RouterIdRef::from(pending_router),
            RouterIdRef::Pending(_)
        ));
    }

    #[test]
    fn test_connection_target_convenience() {
        let factory_id = FactoryId::new(0);
        let storage_id = StorageId::new(0);
        let router_id = RouterId::new(0);

        assert!(matches!(
            BuilderConnectionTarget::factory(factory_id, 0),
            BuilderConnectionTarget::Buffered {
                node: BuilderBufferedNodeRef::ExistingFactory(_),
                ..
            }
        ));
        assert!(matches!(
            BuilderConnectionTarget::storage(storage_id, 0),
            BuilderConnectionTarget::Buffered {
                node: BuilderBufferedNodeRef::ExistingStorage(_),
                ..
            }
        ));
        assert!(matches!(
            BuilderConnectionTarget::router_rr(router_id),
            BuilderConnectionTarget::Router {
                slot: RouterPortSlot {
                    kind: RouterPortKind::RoundRobin,
                    ..
                },
                ..
            }
        ));
        assert!(matches!(
            BuilderConnectionTarget::router_priority(router_id),
            BuilderConnectionTarget::Router {
                slot: RouterPortSlot {
                    kind: RouterPortKind::Priority,
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn test_commit_result_lookups() {
        let mut result = CommitResult::default();

        let pending = PendingFactoryId(0);
        let actual = FactoryId::new(5);
        set_slot(
            &mut result.added_factories,
            pending.0,
            (actual, FactoryGeneration::ZERO),
        );

        assert_eq!(result.factory(pending), Some(actual));
        assert_eq!(result.factory(PendingFactoryId(1)), None);
    }

    #[test]
    fn test_item_loss_report() {
        let mut report = ItemLossReport::default();
        assert!(!report.has_losses());
        assert_eq!(report.total_item_count(), 0);

        report.belt_items.push((
            BeltId::new(0),
            vec![MultiStack {
                item_type: 1,
                item_count: 10,
                multiplicity: 1,
            }],
        ));
        assert!(report.has_losses());
        assert_eq!(report.total_item_count(), 10);
    }

    #[test]
    fn test_mutation_error_display() {
        let error = MutationError::FactoryNotFound(FactoryId::new(0));
        assert!(error.to_string().contains("Factory not found"));

        let error = MutationError::DuplicateConnection {
            target: BuilderConnectionTarget::factory(FactoryId::new(0), 1),
        };
        assert!(error.to_string().contains("Duplicate connection"));
    }

    /// Helper to create an empty segment for testing.
    fn empty_segment() -> Segment {
        Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        )
    }

    #[test]
    fn test_add_factory_via_mutation() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![],
            vec![],
            10,
            1,
            1,
            TEST_CONFIG_ID,
        ));
        assert_eq!(pending.0, 0);
        assert_eq!(mutation.pending_count(), 1);

        let result = mutation.commit_default().unwrap();
        assert!(result.factory(pending).is_some());
        assert_eq!(segment.factory_arrays().len(), 1);
    }

    #[test]
    fn test_add_storage_via_mutation() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_storage(StorageSpec::new(100, cfg));
        assert_eq!(pending.0, 0);

        let result = mutation.commit_default().unwrap();
        assert!(result.storage(pending).is_some());
        assert_eq!(segment.storages().len(), 1);
    }

    #[test]
    fn test_add_factory_and_storage_with_edge() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();

        // Add a factory with one output
        let factory = mutation.add_factory(FactorySpec::simple(
            vec![],
            vec![],
            10,
            0,
            1,
            TEST_CONFIG_ID,
        ));

        // Add a storage
        let storage = mutation.add_storage(StorageSpec::new(100, cfg));

        // Connect factory output to storage input
        let belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(factory, 0),
            to: BuilderBeltEndpointRef::pending_storage(storage),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();

        // Verify all entities were created
        assert!(result.factory(factory).is_some());
        assert!(result.storage(storage).is_some());
        assert!(result.belt(belt).is_some());

        // Verify segment state
        assert_eq!(segment.factory_arrays().len(), 1);
        assert_eq!(segment.storages().len(), 1);
        assert_eq!(segment.belts().len(), 1);
        assert_eq!(segment.graph_edges().len(), 1);
    }

    #[test]
    fn test_remove_factory_cascade() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // First add a factory and storage with an edge
        {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default().unwrap();
        }

        assert_eq!(segment.factory_arrays().len(), 1);
        assert_eq!(segment.belts().len(), 1);

        // Now remove the factory with cascade
        {
            let factory_id = FactoryId::new(0);
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory(factory_id);
            let result = mutation.commit_default().unwrap();

            // Factory should be marked as dead
            assert!(!segment.factory_arrays().is_valid(factory_id));

            // Belt should also be marked as dead (cascade)
            let belt_id = BeltId::new(0);
            assert!(!segment.belt_sleep_arrays().is_valid(belt_id));

            // No item loss expected (empty belt and factory)
            assert!(!result.item_loss.has_losses());
        }
    }

    #[cfg(feature = "client-cache-tracking")]
    #[test]
    fn test_dirty_belts_bitmap_set_on_add_edge_and_cleared_on_sync() {
        // Verifies cache_tracking.belt_dirty is populated by add_edge
        // (mutation-time belt creation) and cleared by clear_dirty_bitmaps.
        // This is what lets the client cache layer observe new belts
        // without waiting for the next tick's execution to set
        // sync_executed_belts.
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let belt_id = BeltId::new(0);
        assert_eq!(segment.dirty_belts_bitmap().count_ones(), 0);

        {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default().unwrap();
        }

        // add_edge marked the belt dirty.
        assert!(segment.dirty_belts_bitmap().get(belt_id.idx()));

        // After sync clear, bitmap is empty.
        segment.clear_dirty_bitmaps();
        assert_eq!(segment.dirty_belts_bitmap().count_ones(), 0);
    }

    #[cfg(feature = "client-cache-tracking")]
    #[test]
    fn test_removed_bitmaps_set_on_tombstone_and_cleared_on_sync() {
        // Verifies the cache_tracking.*_removed bitmap lifecycle:
        // tombstoning sets the corresponding bit, and `clear_dirty_bitmaps()`
        // clears it. This is the segment-side foundation that lets the
        // client cache layer prune tombstoned entries by walking the
        // bitmaps instead of consuming the CommitResult.removed_* vectors.
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let factory_id = FactoryId::new(0);
        let storage_id = StorageId::new(0);
        let belt_id = BeltId::new(0);
        {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default().unwrap();
        }

        // No removals yet — bitmaps have no set bits.
        assert_eq!(segment.removed_factories_bitmap().count_ones(), 0);
        assert_eq!(segment.removed_storages_bitmap().count_ones(), 0);
        assert_eq!(segment.removed_belts_bitmap().count_ones(), 0);

        {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory(factory_id);
            mutation.remove_storage(storage_id);
            mutation.commit_default().unwrap();
        }

        // Both the directly-removed entities AND the cascaded belt are
        // marked. The order matters at consumption time (removals before
        // dirty resyncs) but at the bitmap level, bits are simply set.
        // mark_*_removed auto-resizes so the index is in bounds here.
        assert!(segment.removed_factories_bitmap().get(factory_id.idx()));
        assert!(segment.removed_storages_bitmap().get(storage_id.idx()));
        assert!(segment.removed_belts_bitmap().get(belt_id.idx()));

        // After the client syncs and calls clear_dirty_bitmaps(), every
        // removed-bitmap is cleared so the next tick's removals start fresh.
        segment.clear_dirty_bitmaps();
        assert_eq!(segment.removed_factories_bitmap().count_ones(), 0);
        assert_eq!(segment.removed_storages_bitmap().count_ones(), 0);
        assert_eq!(segment.removed_belts_bitmap().count_ones(), 0);
    }

    #[test]
    fn test_remove_slot_bank_reports_slot_items() {
        use crate::port::{SlotBankConfig, SlotConfig};
        use factory_types::ItemType;

        let mut segment = empty_segment();

        // Add a one-slot supply bank with no power (buffer won't charge).
        const ITEM: ItemType = 42;
        let slot_bank_pending = {
            let mut mutation = segment.begin_mutation();
            let pending = mutation.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(
                    vec![SlotConfig::supply(ITEM, 100, false)],
                    TEST_CONFIG_ID,
                ),
                seed: factory_spatial::TransportSeed::default(),
            });
            mutation.commit_default_no_assert().unwrap();
            pending
        };
        let slot_bank_id = SlotBankId::new(0);
        assert!(segment.port_state().slot_banks().is_valid(slot_bank_id));

        // Directly stage items in the slot buffer so removal has
        // something to displace.
        {
            let slot_states = segment.port_state_mut().slot_banks_mut().slot_states_mut();
            slot_states[slot_bank_id.idx()].set_item_count(0, 37);
        }

        // Remove the slot bank.
        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.remove_slot_bank(slot_bank_id);
            mutation.commit_default_no_assert().unwrap()
        };

        // Slot is tombstoned.
        assert!(!segment.port_state().slot_banks().is_valid(slot_bank_id));

        // Removal is tracked.
        assert_eq!(result.removed_slot_banks, vec![slot_bank_id]);

        // Item displacement is reported with the configured item type.
        assert!(result.item_loss.has_losses());
        assert_eq!(result.item_loss.slots.len(), 1);
        let (reported_id, ref stacks) = result.item_loss.slots[0];
        assert_eq!(reported_id, slot_bank_id);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, ITEM);
        assert_eq!(stacks[0].item_count, 37);

        // The ignored `pending` handle maps to the same id.
        assert_eq!(result.slot_bank(slot_bank_pending), None); // remove result has no new mapping
    }

    #[test]
    fn test_remove_slot_bank_cascade_drops_connected_belts() {
        use crate::port::{SlotBankConfig, SlotConfig};
        use factory_types::ItemType;

        let mut segment = empty_segment();
        const ITEM: ItemType = 7;

        // Slot bank with a supply slot and a belt pulling from it.
        let slot_bank_pending = {
            let mut mutation = segment.begin_mutation();
            let bank = mutation.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(
                    vec![SlotConfig::supply(ITEM, 100, false)],
                    TEST_CONFIG_ID,
                ),
                seed: factory_spatial::TransportSeed::default(),
            });
            let storage = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_port(bank, SlotId(0)),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default_no_assert().unwrap();
            bank
        };
        let _ = slot_bank_pending;
        let slot_bank_id = SlotBankId::new(0);
        let belt_id = BeltId::new(0);
        assert!(segment.belt_sleep_arrays().is_valid(belt_id));

        // Cascade remove — the belt should be dropped alongside the slot bank.
        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.remove_slot_bank(slot_bank_id);
            mutation.commit_default_no_assert().unwrap()
        };

        assert!(!segment.port_state().slot_banks().is_valid(slot_bank_id));
        assert!(!segment.belt_sleep_arrays().is_valid(belt_id));
        assert_eq!(result.removed_slot_banks, vec![slot_bank_id]);
        assert!(result.removed_belts.contains(&belt_id));
    }

    #[test]
    fn test_remove_slot_bank_only_leaves_belts_dangling() {
        use crate::port::{SlotBankConfig, SlotConfig};
        use factory_types::ItemType;

        let mut segment = empty_segment();
        const ITEM: ItemType = 7;

        let _ = {
            let mut mutation = segment.begin_mutation();
            let bank = mutation.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(
                    vec![SlotConfig::supply(ITEM, 100, false)],
                    TEST_CONFIG_ID,
                ),
                seed: factory_spatial::TransportSeed::default(),
            });
            let storage = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_port(bank, SlotId(0)),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default_no_assert().unwrap();
            bank
        };
        let slot_bank_id = SlotBankId::new(0);
        let belt_id = BeltId::new(0);

        // Non-cascade remove — the belt should stay alive with a dangling
        // source endpoint.
        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.remove_slot_bank_only(slot_bank_id);
            mutation.commit_default_no_assert().unwrap()
        };

        assert!(!segment.port_state().slot_banks().is_valid(slot_bank_id));
        assert!(segment.belt_sleep_arrays().is_valid(belt_id));
        assert_eq!(result.removed_slot_banks, vec![slot_bank_id]);
        assert!(!result.removed_belts.contains(&belt_id));

        // The belt's source end should now be dangling.
        let edge = segment
            .graph_edges()
            .iter()
            .find(|e| e.belt == belt_id)
            .expect("belt edge still present");
        assert!(
            edge.from.is_none(),
            "source endpoint should be disconnected after remove_slot_bank_only"
        );
    }

    #[test]
    fn test_factory_slot_reuse_after_removal() {
        let mut segment = empty_segment();

        // Add two factories
        let (factory1, factory2) = {
            let mut mutation = segment.begin_mutation();
            let f1 = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                0,
                TEST_CONFIG_ID,
            ));
            let f2 = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                20,
                0,
                0,
                TEST_CONFIG_ID,
            ));
            let result = mutation.commit_default().unwrap();
            (result.factory(f1).unwrap(), result.factory(f2).unwrap())
        };

        assert_eq!(factory1.idx(), 0);
        assert_eq!(factory2.idx(), 1);
        assert_eq!(
            segment.factory_arrays().generation(0).map(u16::from),
            Some(0)
        );
        assert_eq!(
            segment.factory_arrays().generation(1).map(u16::from),
            Some(0)
        );

        // Remove the first factory
        {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory(factory1);
            mutation.commit_default().unwrap();
        }

        // `is_valid` is pure liveness. The removed slot is no
        // longer alive; the sidecar records the pre-reuse generation.
        assert!(!segment.factory_arrays().is_valid(factory1));
        assert!(segment.factory_arrays().is_valid(factory2));

        // Add a new factory - should reuse slot 0 with incremented sidecar.
        let factory3 = {
            let mut mutation = segment.begin_mutation();
            let f3 = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                30,
                0,
                0,
                TEST_CONFIG_ID,
            ));
            let result = mutation.commit_default().unwrap();
            result.factory(f3).unwrap()
        };

        // Slot 0 is reused with the sidecar bumped to 1.
        assert_eq!(factory3.idx(), 0);
        assert_eq!(
            segment.factory_arrays().generation(0).map(u16::from),
            Some(1)
        );
        assert!(segment.factory_arrays().is_valid(factory3));

        // `factory1` and `factory3` are equal as narrow ids —
        // the slot is alive again, so internal `is_valid` returns true.
        // Wire-level ABA protection against reuse lives in
        // `Universe::validate_factory_ref` (checks the sidecar generation).
        assert_eq!(factory1, factory3);
        assert!(segment.factory_arrays().is_valid(factory1));
    }

    #[test]
    fn test_discard_mutation() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        {
            let mut mutation = segment.begin_mutation();
            mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                0,
                TEST_CONFIG_ID,
            ));
            mutation.add_storage(StorageSpec::new(100, cfg));
            // Discard without committing
            mutation.discard();
        }

        // Segment should be unchanged
        assert_eq!(segment.factory_arrays().len(), 0);
        assert_eq!(segment.storages().len(), 0);
    }

    #[test]
    fn test_empty_mutation_commit() {
        let mut segment = empty_segment();

        let mutation = segment.begin_mutation();
        assert!(mutation.is_empty());

        let result = mutation.commit_default().unwrap();
        assert!(result.added_factories.is_empty());
        assert!(result.added_storages.is_empty());
    }

    // =========================================================================
    // Reconnection Tests
    // =========================================================================

    #[test]
    fn connect_dangling_sink_to_storage() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create a factory with dangling belt (no sink)
        let (_factory_id, belt_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
                    factory, 0,
                )),
                to: BuilderBeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let result = mutation.commit_default().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify belt is dangling on front
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(!edge.has_sink());

        // Connect the dangling front to storage
        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Front,
                BuilderConnectionTarget::storage(storage_id, 0),
            );
            mutation.commit_default().unwrap();
        }

        // Verify belt is now fully connected
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
    }

    #[test]
    fn connect_dangling_source_to_factory() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create a storage and a dangling belt (no source)
        let (factory_id, belt_id, _storage_id) = {
            let mut mutation = segment.begin_mutation();
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Dangling,
                to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                    storage, 0,
                )),
                belt_length: 1000,
                belt_speed: 100,
            });
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let result = mutation.commit_default().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify belt is dangling on back
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(!edge.has_source());
        assert!(edge.has_sink());

        // Connect the dangling back to factory output
        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                BuilderConnectionTarget::factory(factory_id, 0),
            );
            mutation.commit_default().unwrap();
        }

        // Verify belt is now fully connected
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(factory_id)
        );
    }

    #[test]
    fn disconnect_belt_end_makes_it_dangling() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create fully-connected factory -> storage belt
        let (belt_id, _storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit_default().unwrap();
            (result.belt(belt).unwrap(), result.storage(storage).unwrap())
        };

        // Verify fully connected
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());

        // Disconnect front (sink) end
        {
            let mut mutation = segment.begin_mutation();
            mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
            mutation.commit_default().unwrap();
        }

        // Verify front is now dangling
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(!edge.has_sink());
        assert!(edge.to_buffer().is_none());
        assert!(edge.wake_on_front_item().is_none());
    }

    #[test]
    fn error_connect_non_dangling_end() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create fully-connected belt
        let belt_id = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit_default().unwrap();
            result.belt(belt).unwrap()
        };

        // Try to connect the already-connected front end
        let another_storage = {
            let mut mutation = segment.begin_mutation();
            let s = mutation.add_storage(StorageSpec::new(100, cfg));
            mutation.commit_default().unwrap().storage(s).unwrap()
        };

        {
            let mut mutation = segment.begin_mutation();
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Front,
                BuilderConnectionTarget::storage(another_storage, 0),
            );
            let err = mutation.commit_default().unwrap_err();
            assert!(matches!(
                err.expect_direct(),
                MutationError::BeltEndNotDangling {
                    end: BeltEnd::Front,
                    ..
                }
            ));
        }
    }

    #[test]
    fn error_disconnect_already_dangling() {
        let mut segment = empty_segment();

        // Create disconnected belt
        let belt_id = {
            let mut mutation = segment.begin_mutation();
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Dangling,
                to: BuilderBeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default().unwrap().belt(belt).unwrap()
        };

        // Try to disconnect the already-dangling back end
        {
            let mut mutation = segment.begin_mutation();
            mutation.disconnect_belt_end(belt_id, BeltEnd::Back);
            let err = mutation.commit_default().unwrap_err();
            assert!(matches!(
                err.expect_direct(),
                MutationError::BeltEndAlreadyDangling {
                    end: BeltEnd::Back,
                    ..
                }
            ));
        }
    }

    #[test]
    fn reconnect_after_non_cascade_removal() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create factory -> storage with belt
        let (factory_id, belt_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit_default().unwrap();
            (
                result.factory(factory).unwrap(),
                result.belt(belt).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Remove factory without cascade (leaves dangling belt)
        {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory_only(factory_id);
            mutation.commit_default().unwrap();
        }

        // Add a new factory and reconnect the dangling back end
        let new_factory_id = {
            let mut mutation = segment.begin_mutation();
            let new_factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                20,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                BuilderConnectionTarget::pending_factory(new_factory, 0),
            );
            let result = mutation.commit_default().unwrap();
            result.factory(new_factory).unwrap()
        };

        // Verify belt is reconnected to new factory
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(new_factory_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
    }

    #[test]
    fn connect_both_ends_of_disconnected_belt() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create a completely disconnected belt, a factory, and a storage
        let (belt_id, factory_id, storage_id) = {
            let mut mutation = segment.begin_mutation();
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Dangling,
                to: BuilderBeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let result = mutation.commit_default().unwrap();
            (
                result.belt(belt).unwrap(),
                result.factory(factory).unwrap(),
                result.storage(storage).unwrap(),
            )
        };

        // Verify fully disconnected
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(!edge.has_source());
        assert!(!edge.has_sink());

        // Connect both ends in one mutation
        {
            let mut mutation = segment.begin_mutation();
            mutation.reconnect_edge(
                belt_id,
                EndpointChange::Connect(BuilderConnectionTarget::factory(factory_id, 0)),
                EndpointChange::Connect(BuilderConnectionTarget::storage(storage_id, 0)),
            );
            mutation.commit_default().unwrap();
        }

        // Verify fully connected
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(factory_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Storage(storage_id)
        );
        assert!(edge.from_buffer().is_some());
        assert!(edge.to_buffer().is_some());
        assert!(edge.wake_on_back_space().is_some());
        assert!(edge.wake_on_front_item().is_some());
    }

    #[test]
    fn router_creation_wires_dangling_belt_endpoints() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create a storage with belts connecting through a router.
        // Router ports are pre-allocated; belts connect via BuilderConnectionTarget::Router.
        let (belt_id, belt2_id, router_id) = {
            let mut mutation = segment.begin_mutation();
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));

            // Create router with 1 priority input and 1 priority output
            let router = mutation.add_router(RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 1,
                rr_output_count: 0,
            });

            // Belt from storage to router priority input
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                    storage, 0,
                )),
                to: BuilderBeltEndpointRef::pending_router_priority(router),
                belt_length: 1000,
                belt_speed: 100,
            });

            // Belt from router priority output, dangling at sink
            let belt2 = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_router_priority(router),
                to: BuilderBeltEndpointRef::Dangling,
                belt_length: 1000,
                belt_speed: 100,
            });

            let result = mutation.commit_default().unwrap();
            (
                result.belt(belt).unwrap(),
                result.belt(belt2).unwrap(),
                result.router(router).unwrap(),
            )
        };

        // Belt 1: source → storage, sink → router (priority input)
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.to.as_ref().unwrap().node(),
            GraphNode::Router(router_id)
        );
        assert_eq!(
            edge.to.as_ref().unwrap().kind(),
            GraphConnectionKind::RouterPriorityInput,
        );
        assert!(matches!(edge.to_buffer(), Some(BufferRef::Buffer(_))));

        // Belt 2: source → router (priority output), sink → dangling
        let edge2 = &segment.graph_edges()[segment.belt_to_graph_edge()[belt2_id.idx()]];
        assert!(edge2.has_source());
        assert!(!edge2.has_sink());
        assert_eq!(
            edge2.from.as_ref().unwrap().node(),
            GraphNode::Router(router_id),
        );
        assert_eq!(
            edge2.from.as_ref().unwrap().kind(),
            GraphConnectionKind::RouterPriorityOutput,
        );
        assert!(matches!(edge2.from_buffer(), Some(BufferRef::Buffer(_))));

        // Verify router info reflects the ports
        let info = segment.router_info(router_id).unwrap();
        assert_eq!(info.num_priority_inputs, 1);
        assert_eq!(info.num_priority_outputs, 1);
        assert_eq!(info.num_rr_inputs, 0);
        assert_eq!(info.num_rr_outputs, 0);
    }

    #[test]
    fn same_mutation_remove_and_reconnect() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        // Create factory -> storage
        let (factory_id, belt_id) = {
            let mut mutation = segment.begin_mutation();
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                10,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            let storage = mutation.add_storage(StorageSpec::new(100, cfg));
            let belt = mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(factory, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            let result = mutation.commit_default().unwrap();
            (result.factory(factory).unwrap(), result.belt(belt).unwrap())
        };

        // In a single mutation: remove factory (non-cascade) and reconnect to new factory
        let new_factory_id = {
            let mut mutation = segment.begin_mutation();
            mutation.remove_factory_only(factory_id);
            let new_factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![],
                20,
                0,
                1,
                TEST_CONFIG_ID,
            ));
            // The non-cascade removal disconnects the source, then we reconnect it
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Back,
                BuilderConnectionTarget::pending_factory(new_factory, 0),
            );
            let result = mutation.commit_default().unwrap();
            result.factory(new_factory).unwrap()
        };

        // Verify belt now points to the new factory
        let edge = &segment.graph_edges()[segment.belt_to_graph_edge()[belt_id.idx()]];
        assert!(edge.has_source());
        assert!(edge.has_sink());
        assert_eq!(
            edge.from.as_ref().unwrap().node(),
            GraphNode::Factory(new_factory_id)
        );
    }

    // `round_trip_item_flow_after_reconnection` lives in the consumer
    // crate's mutation round-trip integration test: it drives
    // `SpatialSim::tick`, which a factory-core
    // in-`src` `#[cfg(test)]` module can't reach (`factory-core`
    // carries no consumer-crate edge, not even dev). That file
    // duplicates the `empty_segment`/`TEST_CONFIG_ID` helpers it
    // shares with this `mod tests`; everything here is core/`Segment`
    // only.

    // =========================================================================
    // Slot reconfiguration buffer-side propagation
    // =========================================================================

    /// Helper: build a segment with one supply bank for `item` and one
    /// belt pulling out of slot 0 into a storage. Returns the segment plus
    /// the BufferRef::Buffer ConnectionBufferId on the slot's output side.
    fn segment_with_supply_slot_and_outbound_belt(
        item: factory_types::ItemType,
    ) -> (Segment, ConnectionBufferId) {
        use crate::port::{SlotBankConfig, SlotConfig};

        let mut segment = empty_segment();
        {
            let mut mutation = segment.begin_mutation();
            let bank = mutation.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(
                    vec![SlotConfig::supply(item, 100, false)],
                    TEST_CONFIG_ID,
                ),
                seed: factory_spatial::TransportSeed::default(),
            });
            let storage = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_port(bank, SlotId(0)),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: 1000,
                belt_speed: 100,
            });
            mutation.commit_default_no_assert().unwrap();
        }
        // The slot is the *source* of the only edge; pull its output buffer id.
        let buf_id = segment
            .graph_edges()
            .iter()
            .find_map(|e| {
                let from = e.from?;
                if let GraphNode::Port(_) = from.node()
                    && let BufferRef::Buffer(id) = from.buffer
                {
                    return Some(id);
                }
                None
            })
            .expect("bank slot must have an outbound buffer");
        (segment, buf_id)
    }

    #[test]
    fn test_set_slot_item_type_displaces_incompatible_buffer_items() {
        const ITEM_A: factory_types::ItemType = 1;
        const ITEM_B: factory_types::ItemType = 2;

        let (mut segment, buf_id) = segment_with_supply_slot_and_outbound_belt(ITEM_A);

        // Stage items of ITEM_A in the slot's output buffer (filter is
        // Typed(A) at this point, so they're accepted).
        {
            let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
            let mut mutation = segment.begin_mutation();
            let leftover = mutation
                .buffer_inc_item_count(buf_id, ITEM_A, 5, &registry)
                .unwrap();
            assert_eq!(leftover, 0);
            mutation.commit_default().unwrap();
        }
        assert_eq!(segment.connection_buffers.buffered_item_count(buf_id), 5);

        // Swap item_type to ITEM_B → existing ITEM_A items must be
        // displaced and reported under item_loss.slots.
        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.set_slot_item_type(SlotBankId::new(0), SlotId(0), Some(ITEM_B));
            // Slot retypes are scheduled-only; use the scheduled
            // commit entry so the op-gate accepts the item-type change.
            mutation.commit_default_scheduled().unwrap()
        };

        assert_eq!(
            result.item_loss.slots.len(),
            1,
            "exactly one bank should appear in item_loss.slots"
        );
        let (sid, stacks) = &result.item_loss.slots[0];
        assert_eq!(*sid, SlotBankId::new(0));
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, ITEM_A);
        assert_eq!(stacks[0].item_count, 5);

        // Buffer is now empty and accepts ITEM_B but rejects ITEM_A.
        assert_eq!(segment.connection_buffers.buffered_item_count(buf_id), 0);
        assert_eq!(
            segment.connection_buffers.filter(buf_id),
            Some(BufferFilter::Typed(ITEM_B))
        );
    }

    #[test]
    fn test_set_slot_mode_to_disabled_displaces_buffer_items() {
        const ITEM: factory_types::ItemType = 7;

        let (mut segment, buf_id) = segment_with_supply_slot_and_outbound_belt(ITEM);
        {
            let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(buf_id, ITEM, 3, &registry)
                .unwrap();
            mutation.commit_default().unwrap();
        }

        // Disable the slot. Filter goes Typed(ITEM) → RejectAll, items
        // displaced.
        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.set_slot_mode(SlotBankId::new(0), SlotId(0), SlotMode::Disabled);
            // Slot retypes are scheduled-only.
            mutation.commit_default_scheduled().unwrap()
        };

        assert_eq!(result.item_loss.slots.len(), 1);
        let (_, stacks) = &result.item_loss.slots[0];
        assert_eq!(stacks[0].item_count, 3);
        assert_eq!(
            segment.connection_buffers.filter(buf_id),
            Some(BufferFilter::RejectAll)
        );
    }

    #[test]
    fn test_set_slot_mode_no_filter_change_preserves_items() {
        // Supply { push_enabled: false } → Supply { push_enabled: true }
        // doesn't change the filter, so existing items must NOT be
        // displaced.
        const ITEM: factory_types::ItemType = 3;

        let (mut segment, buf_id) = segment_with_supply_slot_and_outbound_belt(ITEM);
        {
            let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(buf_id, ITEM, 4, &registry)
                .unwrap();
            mutation.commit_default().unwrap();
        }

        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.set_slot_mode(
                SlotBankId::new(0),
                SlotId(0),
                SlotMode::Supply { push_enabled: true },
            );
            // Slot retypes are scheduled-only.
            mutation.commit_default_scheduled().unwrap()
        };

        assert!(result.item_loss.slots.is_empty());
        assert_eq!(segment.connection_buffers.buffered_item_count(buf_id), 4);
    }

    /// The 0-lead op-gate at the universal commit choke point: a
    /// slot retype (item-type / mode) is REJECTED under the `Direct`
    /// context with [`MutationError::ReconfigRequiresScheduling`] and does not
    /// mutate the slot, but is ACCEPTED under `Scheduled`. Retypes must be
    /// scheduled so they get a reconfiguration lock + lead
    /// time first. `SetSlotLimitConfigId` is not a retype and
    /// applies under `Direct` — see
    /// `test_set_slot_bank_limit_config_id_propagates_to_connected_buffers`,
    /// which commits one directly.
    #[test]
    fn reconfig_op_gate_rejects_direct_retype_accepts_scheduled() {
        const ITEM_A: factory_types::ItemType = 1;
        const ITEM_B: factory_types::ItemType = 2;
        let bank = SlotBankId::new(0);
        let slot = SlotId(0);
        let (mut segment, _buf_id) = segment_with_supply_slot_and_outbound_belt(ITEM_A);

        let read_item_type =
            |segment: &Segment| segment.port_state().slot_banks().slot_item_type(bank, slot);
        assert_eq!(read_item_type(&segment), Some(ITEM_A));

        // Direct item-type retype: rejected, and NOT applied.
        let failures = {
            let mut m = segment.begin_mutation();
            m.set_slot_item_type(bank, slot, Some(ITEM_B));
            m.commit_default()
                .expect_err("direct slot retype must be rejected by the op-gate")
                .failures
        };
        assert_eq!(failures.len(), 1, "exactly the retype op fails");
        assert!(
            matches!(
                failures[0].1.error,
                MutationError::ReconfigRequiresScheduling { bank: s, slot: sl }
                    if s == bank && sl == slot
            ),
            "expected ReconfigRequiresScheduling, got {:?}",
            failures[0].1.error
        );
        assert_eq!(
            read_item_type(&segment),
            Some(ITEM_A),
            "a rejected retype must not mutate the slot",
        );

        // Same retype via the scheduled entry: accepted and applied.
        {
            let mut m = segment.begin_mutation();
            m.set_slot_item_type(bank, slot, Some(ITEM_B));
            m.commit_default_scheduled()
                .expect("scheduled slot retype must be accepted");
        }
        assert_eq!(read_item_type(&segment), Some(ITEM_B));

        // Mode retypes are gated identically (not just item-type changes).
        let failures = {
            let mut m = segment.begin_mutation();
            m.set_slot_mode(bank, slot, SlotMode::Disabled);
            m.commit_default()
                .expect_err("direct mode retype must be rejected")
                .failures
        };
        assert!(matches!(
            failures[0].1.error,
            MutationError::ReconfigRequiresScheduling { .. }
        ));
    }

    #[test]
    fn test_set_slot_bank_limit_config_id_propagates_to_connected_buffers() {
        const ITEM: factory_types::ItemType = 9;

        let (mut segment, buf_id) = segment_with_supply_slot_and_outbound_belt(ITEM);

        // Initial buffer config_id matches the bank's.
        assert_eq!(
            segment
                .connection_buffers
                .get(buf_id)
                .and_then(|b| b.slot_limit_config_id()),
            Some(TEST_CONFIG_ID)
        );

        // Build a registry with a second config registered.
        let mut registry = SlotLimitConfigRegistry::new();
        registry.add(crate::logistics::SlotLimitConfig::unlimited()); // matches TEST_CONFIG_ID(0)
        let new_id = registry.add(crate::logistics::SlotLimitConfig::new(42));

        let result = {
            let mut mutation = segment.begin_mutation();
            mutation.set_slot_bank_limit_config_id(SlotBankId::new(0), new_id);
            mutation.commit(&registry).unwrap()
        };
        assert!(
            !result.item_loss.has_losses(),
            "id swap must not displace items"
        );

        // Both slot bank and buffer reflect the new id.
        assert_eq!(
            segment
                .port_state()
                .slot_banks()
                .config(SlotBankId::new(0))
                .unwrap()
                .slot_limit_config_id,
            new_id
        );
        assert_eq!(
            segment
                .connection_buffers
                .get(buf_id)
                .and_then(|b| b.slot_limit_config_id()),
            Some(new_id)
        );
    }

    #[test]
    fn test_set_slot_bank_limit_config_id_unregistered_id_returns_error() {
        const ITEM: factory_types::ItemType = 4;
        let (mut segment, _) = segment_with_supply_slot_and_outbound_belt(ITEM);

        let unregistered = SlotLimitConfigId(99);
        let registry = SlotLimitConfigRegistry::with_unlimited().0;

        let mut mutation = segment.begin_mutation();
        mutation.set_slot_bank_limit_config_id(SlotBankId::new(0), unregistered);
        let result = mutation.commit(&registry);
        match result {
            Err(failures) => {
                assert_eq!(failures.failures.len(), 1);
                assert!(matches!(
                    failures.failures[0].1.error,
                    MutationError::InvalidSlotLimitConfigId { .. }
                ));
            }
            Ok(_) => panic!("expected InvalidSlotLimitConfigId"),
        }
    }

    // =========================================================================
    // Migrated from tests/mutation_coverage.rs — these tests construct typed
    // PendingFooId values via the pub(crate) from_position constructor and so
    // must live in-crate.
    // =========================================================================

    #[test]
    fn test_invalid_edge_endpoint_pending_factory() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();

        // Try to create an edge with an invalid pending factory ID
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let invalid_factory = PendingFactoryId::from_position(999);
        let storage = mutation.add_storage(StorageSpec::new(100, cfg));

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(invalid_factory, 0),
            to: BuilderBeltEndpointRef::pending_storage(storage),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default();
        assert!(result.is_err());

        let err = result.unwrap_err();
        if let MutationError::InvalidEdgeEndpoint { endpoint, .. } = err.expect_direct() {
            assert_eq!(
                *endpoint,
                BuilderConnectionTarget::pending_factory(invalid_factory, 0)
            );
        } else {
            panic!("Expected InvalidEdgeEndpoint error, got {:?}", err);
        }
    }

    #[test]
    fn test_invalid_edge_endpoint_pending_storage() {
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();

        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg));
        let invalid_storage = PendingStorageId::from_position(999);

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(factory, 0),
            to: BuilderBeltEndpointRef::pending_storage(invalid_storage),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default();
        assert!(result.is_err());

        let err = result.unwrap_err();
        if let MutationError::InvalidEdgeEndpoint { endpoint, .. } = err.expect_direct() {
            assert_eq!(
                *endpoint,
                BuilderConnectionTarget::pending_storage(invalid_storage, 0)
            );
        } else {
            panic!("Expected InvalidEdgeEndpoint error, got {:?}", err);
        }
    }

    #[test]
    fn test_error_display_invalid_edge_endpoint() {
        let error = MutationError::InvalidEdgeEndpoint {
            endpoint: BuilderConnectionTarget::pending_factory(
                PendingFactoryId::from_position(5),
                0,
            ),
        };
        let display = format!("{}", error);
        assert!(display.contains("Invalid edge endpoint"));
    }

    #[test]
    fn test_commit_result_router_lookup() {
        let mut result = crate::world::mutation::CommitResult::default();

        let pending = PendingRouterId::from_position(0);
        let actual = RouterId::new(10);
        result.added_routers.push(Some((actual, 0)));

        assert_eq!(result.router(pending), Some(actual));
        assert_eq!(result.router(PendingRouterId::from_position(1)), None);
    }

    #[test]
    fn test_commit_result_belt_lookup() {
        let mut result = crate::world::mutation::CommitResult::default();

        let pending = PendingBeltId::from_position(0);
        let actual = factory_types::BeltId::new(7);
        result.added_belts.push(Some((actual, 0)));

        assert_eq!(result.belt(pending), Some(actual));
        assert_eq!(result.belt(PendingBeltId::from_position(1)), None);
    }

    #[test]
    fn test_fluid_node_add_then_remove_in_one_batch() {
        use crate::world::mutation::PendingFluidNodeId;

        let mut segment = empty_segment();
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_fluid_node();
        mutation.remove_fluid_node(pending);
        let commit = mutation.commit_default().expect("commit succeeds");

        let real_node = commit
            .fluid_node(pending)
            .expect("add_fluid_node populates added_fluid_nodes");
        assert_eq!(
            pending,
            PendingFluidNodeId::from_position(0),
            "first add_fluid_node allocates index 0",
        );
        let (removed_id, _removal_result) = commit
            .removed_fluid_nodes
            .first()
            .expect("remove_fluid_node populates removed_fluid_nodes");
        assert_eq!(*removed_id, real_node);
    }

    #[test]
    fn test_fluid_node_connect_disconnect_in_one_batch() {
        use crate::world::mutation::PendingFluidNodeId;

        let mut segment = empty_segment();
        let mut mutation = segment.begin_mutation();
        let a = mutation.add_fluid_node();
        let b = mutation.add_fluid_node();
        mutation.connect_fluid_nodes(a, b);
        mutation.disconnect_fluid_nodes(a, b);
        let commit = mutation.commit_default().expect("commit succeeds");

        assert_eq!(a, PendingFluidNodeId::from_position(0));
        assert_eq!(b, PendingFluidNodeId::from_position(1));
        let real_a = commit
            .fluid_node(a)
            .expect("add_fluid_node populates added_fluid_nodes for a");
        let real_b = commit
            .fluid_node(b)
            .expect("add_fluid_node populates added_fluid_nodes for b");
        assert_ne!(real_a, real_b);

        assert_eq!(
            commit.fluid_connections.len(),
            1,
            "connect_fluid_nodes populates fluid_connections",
        );
        assert_eq!(
            commit.fluid_disconnections.len(),
            1,
            "disconnect_fluid_nodes populates fluid_disconnections",
        );
        // Connecting two freshly-added singleton networks must merge them; the
        // connection result carries the graph-level topology change.
        let merge = &commit.fluid_connections[0];
        assert!(
            merge.connection.absorbed_network.is_some(),
            "connect across two singleton networks must absorb one side",
        );
    }

    /// Egress half of the fluid-node generation wire chain: a reused
    /// fluid-node slot stamps its
    /// bumped generation into `CommitResult.added_fluid_nodes` (which becomes
    /// `SegmentIdMappings.fluid_nodes` on the wire), not a hardcoded `0`. The
    /// add/remove/add MUST span separate commits — within one batch the apply
    /// pipeline runs every `Add*` before any `Remove*`, so the slot wouldn't be
    /// free in time to reuse.
    #[test]
    fn fluid_node_reuse_stamps_bumped_generation_in_commit() {
        let mut segment = empty_segment();

        // Batch 1: add a node → slot 0, generation 0.
        let mut m = segment.begin_mutation();
        let p0 = m.add_fluid_node();
        let c0 = m.commit_default().expect("commit 1");
        let (id0, gen0) =
            c0.added_fluid_nodes[p0.position() as usize].expect("added node at position 0");
        assert_eq!(gen0, 0, "fresh slot generation is 0");

        // Batch 2: remove it → frees slot 0 (its generation persists).
        let mut m = segment.begin_mutation();
        m.remove_fluid_node(id0);
        m.commit_default().expect("commit 2");

        // Batch 3: add again → reuses slot 0 at the bumped generation 1.
        let mut m = segment.begin_mutation();
        let p1 = m.add_fluid_node();
        let c1 = m.commit_default().expect("commit 3");
        let (id1, gen1) =
            c1.added_fluid_nodes[p1.position() as usize].expect("added node at position 0");
        assert_eq!(id1, id0, "lowest freed slot is reused");
        assert_eq!(gen1, 1, "egress stamps the bumped generation, not 0");
    }

    #[test]
    fn test_tank_add_then_remove_in_one_batch() {
        use crate::world::mutation::{PendingFluidNodeId, PendingFluidTankId};

        let mut segment = empty_segment();
        let mut mutation = segment.begin_mutation();
        let node = mutation.add_fluid_node();
        let tank = mutation.add_tank(node, 2_500);
        mutation.remove_tank(tank);
        let commit = mutation.commit_default().expect("commit succeeds");

        assert_eq!(node, PendingFluidNodeId::from_position(0));
        assert_eq!(tank, PendingFluidTankId::from_position(0));
        let real_tank = commit
            .fluid_tank(tank)
            .expect("add_tank populates added_fluid_tanks");
        let (removed_id, removed_cap) = commit
            .removed_tanks
            .first()
            .copied()
            .expect("remove_tank populates removed_tanks");
        assert_eq!(removed_id, real_tank);
        assert_eq!(removed_cap, 2_500);
        // Fresh allocation: generation sidecar starts at 0.
        assert_eq!(
            commit
                .added_fluid_tanks
                .get(tank.position() as usize)
                .and_then(|s| s.as_ref())
                .map(|(_, generation)| *generation),
            Some(0),
            "first add_tank on a fresh segment has generation 0",
        );
    }

    #[test]
    fn test_tank_remove_cascades_on_failed_add_in_same_batch() {
        use crate::world::mutation::{
            BuilderFluidNodeRef, BuilderFluidTankRef, MutationError, PendingFluidTankId,
        };
        use factory_types::FluidNodeId;

        let mut segment = empty_segment();
        let mut mutation = segment.begin_mutation();
        // Force the AddTank to fail: target a fluid-node id that doesn't
        // exist in the segment. `apply_tank_add` returns Err with
        // `FluidNodeOperationFailed { source: NodeNotFound(_) }`, marking
        // the pending tank as failed.
        let bogus_node = BuilderFluidNodeRef::Existing(FluidNodeId(999));
        let pending_tank = mutation.add_tank(bogus_node, 1_000);
        // Downstream removal references the failed pending tank — must
        // surface as DependencyFailed.
        mutation.remove_tank(BuilderFluidTankRef::Pending(pending_tank));
        let failures = mutation
            .commit_default()
            .expect_err("commit should fail with at least one entry");

        // Expect exactly two failures: AddTank (Direct) + RemoveTank
        // (DependencyFailed).
        assert_eq!(failures.failures.len(), 2, "{:?}", failures.failures);
        let add_failure = failures
            .failures
            .iter()
            .find(|(_, f)| f.kind == FailureKind::Direct)
            .expect("AddTank produces a Direct failure");
        assert!(
            matches!(
                &add_failure.1.error,
                MutationError::FluidNodeOperationFailed { .. }
            ),
            "AddTank's direct failure must surface the underlying NodeNotFound, got {:?}",
            add_failure.1.error,
        );
        let dep_failure = failures
            .failures
            .iter()
            .find(|(_, f)| f.kind == FailureKind::DependencyFailed)
            .expect("RemoveTank cascades as DependencyFailed");
        match &dep_failure.1.error {
            MutationError::FluidTankDependencyFailed { pending } => {
                assert_eq!(*pending, PendingFluidTankId::from_position(0));
            }
            other => panic!("expected FluidTankDependencyFailed, got {:?}", other),
        }
    }

    #[test]
    fn test_passive_fluid_source_lifecycle_in_one_batch() {
        use crate::world::mutation::{PendingFluidNodeId, PendingPassiveFluidSourceId};

        let mut segment = empty_segment();
        let mut mutation = segment.begin_mutation();
        let node = mutation.add_fluid_node();
        let source = mutation.add_passive_fluid_source(500);
        mutation.attach_passive_fluid_source(source, node);
        mutation.detach_passive_fluid_source(source);
        mutation.remove_passive_fluid_source(source);
        let commit = mutation.commit_default().expect("commit succeeds");

        assert_eq!(node, PendingFluidNodeId::from_position(0));
        assert_eq!(source, PendingPassiveFluidSourceId::from_position(0));
        let real_source = commit
            .fluid_source(source)
            .expect("add_passive_fluid_source populates added_fluid_sources");
        let (removed_id, removed_rate) = commit
            .removed_fluid_sources
            .first()
            .copied()
            .expect("remove_passive_fluid_source populates removed_fluid_sources");
        assert_eq!(removed_id, real_source);
        assert_eq!(removed_rate, 500);
        // Fresh allocation: generation starts at 0 (per-slot sidecar captured
        // in CommitResult).
        assert_eq!(
            commit
                .added_fluid_sources
                .get(source.position() as usize)
                .and_then(|s| s.as_ref())
                .map(|(_, generation)| *generation),
            Some(0),
            "first add_passive_fluid_source on a fresh segment has generation 0",
        );
    }

    #[test]
    fn test_factory_fluid_port_lifecycle_in_one_batch() {
        use crate::world::mutation::PendingFluidNodeId;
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

        let mut segment = empty_segment();
        // Batch 1: add factory + node, connect both ports. Disconnects run
        // before connects in the commit loop (so same-batch "port move"
        // works), so this batch only queues the forward lifecycle.
        let mut mutation = segment.begin_mutation();
        let factory = mutation.add_factory(spec);
        let node = mutation.add_fluid_node();
        mutation.connect_fluid_input(factory, 0, node);
        mutation.connect_fluid_output(factory, 0, node);
        let commit = mutation.commit_default().expect("commit succeeds");

        assert_eq!(node, PendingFluidNodeId::from_position(0));
        let real_factory = commit
            .factory(factory)
            .expect("pending factory ref must resolve");
        assert_eq!(
            commit.fluid_port_connections.len(),
            2,
            "two connects should record two results (input + output)"
        );

        // Batch 2: disconnect both ports via concrete ref. Separate batch so
        // we don't trip the builder invariant (disconnects-before-connects
        // inside a single batch would fail if the ports weren't connected
        // first).
        let mut mutation = segment.begin_mutation();
        mutation.disconnect_fluid_input(real_factory, 0);
        mutation.disconnect_fluid_output(real_factory, 0);
        let commit = mutation.commit_default().expect("commit succeeds");
        assert_eq!(
            commit.fluid_port_disconnections.len(),
            2,
            "two disconnects should record two results (input + output)"
        );
    }

    #[test]
    fn test_best_effort_fluid_port_dep_failed_cascades_from_failed_factory() {
        use crate::world::mutation::PendingFluidNodeId;

        let bad_cfg = SlotLimitConfigId(99); // unregistered → AddFactory fails
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let node = mutation.add_fluid_node();
        let bad_factory =
            mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 0, bad_cfg));
        // Exercise all four port-op loops. Each must emit DependencyFailed
        // because the factory pending-add failed upstream.
        mutation.connect_fluid_input(bad_factory, 0, node);
        mutation.connect_fluid_output(bad_factory, 0, node);
        mutation.disconnect_fluid_input(bad_factory, 0);
        mutation.disconnect_fluid_output(bad_factory, 0);
        let cf = mutation.commit_default().unwrap_err();

        assert_eq!(node, PendingFluidNodeId::from_position(0));
        // Five failure entries: AddFactory (Direct) + 4 port ops (DepFailed).
        assert_eq!(cf.failures.len(), 5, "expected one Direct + four DepFailed");
        let direct_count = cf
            .failures
            .iter()
            .filter(|(_, f)| matches!(f.kind, FailureKind::Direct))
            .count();
        let dep_count = cf
            .failures
            .iter()
            .filter(|(_, f)| matches!(f.kind, FailureKind::DependencyFailed))
            .count();
        assert_eq!(direct_count, 1, "exactly one Direct failure (AddFactory)");
        assert_eq!(
            dep_count, 4,
            "all four port ops must cascade as DependencyFailed",
        );
    }

    // =========================================================================
    // Entity-cap contract: commit_inner arm gates + gate arithmetic.
    // =========================================================================

    /// Fills `segment.storages` to exactly `SEGMENT_LOCAL_ID_CAP` live rows via
    /// direct arrays access (fast — no per-op builder overhead). Returns the
    /// first minted id so callers can tombstone it. All rows use
    /// `TEST_CONFIG_ID`, so `commit_default`'s unlimited registry accepts them.
    fn fill_storages_to_cap(segment: &mut Segment) -> StorageId {
        let cap = SEGMENT_LOCAL_ID_CAP;
        let mut first = None;
        for _ in 0..cap {
            let id = segment.storages.add(Storage::new(1, TEST_CONFIG_ID));
            first.get_or_insert(id);
        }
        assert_eq!(segment.storages.alive_count(), cap);
        assert!(!segment.storages.has_capacity());
        first.unwrap()
    }

    #[test]
    fn entity_cap_gate_arithmetic_boundary() {
        let cap = SEGMENT_LOCAL_ID_CAP;
        // Single-mint gate mirrors the container's `has_capacity` bool.
        assert!(require_capacity(true, EntityKind::Factory).is_ok());
        assert!(matches!(
            require_capacity(false, EntityKind::Factory),
            Err(MutationError::EntityCapExceeded {
                kind: EntityKind::Factory
            })
        ));
        // Multi-mint gate: exact `live + mints <= cap`.
        // The 65,535th entity (index 65,534) still fits.
        assert!(require_capacity_for(cap - 1, 1, EntityKind::Storage).is_ok());
        // A zero-mint op at the cap succeeds (e.g. a factory→storage edge that
        // reuses existing buffers) — the reuse path is never gated.
        assert!(require_capacity_for(cap, 0, EntityKind::Storage).is_ok());
        // Needs 3, has exactly 3 → ok; needs 3, has 2 → whole op fails atomically.
        assert!(require_capacity_for(cap - 3, 3, EntityKind::ConnectionBuffer).is_ok());
        assert!(matches!(
            require_capacity_for(cap - 2, 3, EntityKind::ConnectionBuffer),
            Err(MutationError::EntityCapExceeded {
                kind: EntityKind::ConnectionBuffer
            })
        ));
        // The 65,536th mint (would collide with the NONE sentinel) fails.
        assert!(matches!(
            require_capacity_for(cap, 1, EntityKind::Storage),
            Err(MutationError::EntityCapExceeded {
                kind: EntityKind::Storage
            })
        ));
    }

    #[test]
    fn entity_cap_edge_endpoint_mint_count_by_node_type() {
        // A slot-bank port or a router endpoint mints a fresh connection buffer;
        // a storage or factory endpoint reuses an existing ref (0 mints).
        assert_eq!(
            node_buffer_mints(NodeId::Port(PortId {
                bank: SlotBankId::new(0),
                slot: SlotId::new(0),
            })),
            1
        );
        assert_eq!(node_buffer_mints(NodeId::Router(RouterId::new(0))), 1);
        assert_eq!(node_buffer_mints(NodeId::Storage(StorageId::new(0))), 0);
        assert_eq!(node_buffer_mints(NodeId::Factory(FactoryId::new(0))), 0);
    }

    #[test]
    fn entity_cap_single_mint_arm_rejects_but_batch_continues() {
        let cap = SEGMENT_LOCAL_ID_CAP;
        let mut segment = empty_segment();
        fill_storages_to_cap(&mut segment);

        // One AddStorage (its container is full) + one AddFactory (its own
        // container is empty). Best-effort per-op: the storage op fails typed,
        // the factory op still applies.
        let mut mutation = segment.begin_mutation();
        let storage = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
        let factory = mutation.add_factory(FactorySpec::simple(
            vec![],
            vec![],
            10,
            0,
            0,
            TEST_CONFIG_ID,
        ));
        let err = mutation.commit_default().unwrap_err();

        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::Storage
            }
        ));
        // Batch continued: the factory committed; the storage did not.
        assert!(err.partial_result.factory(factory).is_some());
        assert!(err.partial_result.storage(storage).is_none());
        assert_eq!(segment.factory_arrays().alive_count(), 1);
        assert_eq!(segment.storages.alive_count(), cap);
    }

    #[test]
    fn entity_cap_multi_mint_arm_is_atomic() {
        let cap = SEGMENT_LOCAL_ID_CAP;
        let mut segment = empty_segment();
        // One connection buffer of headroom, but an AddFactory with 1 input +
        // 1 output needs two — so the whole op fails, minting nothing.
        for _ in 0..(cap - 1) {
            segment
                .connection_buffers
                .allocate_input_item(TEST_CONFIG_ID, BufferFilter::RejectAll);
        }
        assert_eq!(segment.connection_buffers.alive_count(), cap - 1);

        let mut mutation = segment.begin_mutation();
        mutation.add_factory(FactorySpec::simple(
            vec![],
            vec![],
            10,
            1,
            1,
            TEST_CONFIG_ID,
        ));
        let err = mutation.commit_default().unwrap_err();

        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::ConnectionBuffer
            }
        ));
        // Nothing minted: no factory row, connection-buffer count unchanged.
        assert_eq!(segment.factory_arrays().alive_count(), 0);
        assert_eq!(segment.connection_buffers.alive_count(), cap - 1);
    }

    #[test]
    fn entity_cap_adds_before_removes_then_freelist_reuse() {
        let cap = SEGMENT_LOCAL_ID_CAP;
        let mut segment = empty_segment();
        let s0 = fill_storages_to_cap(&mut segment);

        // Adds run before removes (D8): a same-batch remove frees no headroom
        // for that batch's add, so the add fails even though a slot is removed.
        let mut mutation = segment.begin_mutation();
        mutation.remove_storage(s0);
        let blocked = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
        let err = mutation.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::Storage
            }
        ));
        assert!(err.partial_result.storage(blocked).is_none());
        // The remove did apply, tombstoning one slot — reuse is never gated, so
        // capacity is back and a *later* batch mints into the freed slot.
        assert_eq!(segment.storages.alive_count(), cap - 1);
        assert!(segment.storages.has_capacity());

        let mut mutation2 = segment.begin_mutation();
        let reused = mutation2.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
        let result = mutation2.commit_default().unwrap();
        assert!(result.storage(reused).is_some());
        assert_eq!(segment.storages.alive_count(), cap);
    }

    // =========================================================================
    // Entity-cap contract: standalone fluid arm gates.
    // =========================================================================

    /// Fills `segment.fluid_networks` to exactly `SEGMENT_LOCAL_ID_CAP` live
    /// rows via direct `allocate_fluid_network` (fast; no per-op overhead).
    fn fill_fluid_networks_to_cap(segment: &mut Segment) {
        while segment.fluid_networks_have_headroom(1) {
            segment.allocate_fluid_network(crate::fluid::FluidNetwork::new());
        }
        assert_eq!(segment.entity_counts().fluid_network, SEGMENT_LOCAL_ID_CAP);
    }

    #[test]
    fn entity_cap_fluid_node_add_rejects_when_networks_full() {
        // A node-add mints a node AND its singleton network; the network side is
        // the network-headroom pre-check (checked first), so at network-cap the arm
        // rejects with `FluidNetwork` before minting the node — zero partial.
        let mut segment = empty_segment();
        fill_fluid_networks_to_cap(&mut segment);

        let mut m = segment.begin_mutation();
        m.add_fluid_node();
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
        assert_eq!(segment.entity_counts().fluid_node, 0, "no node minted");
        assert_eq!(
            segment.entity_counts().fluid_network,
            SEGMENT_LOCAL_ID_CAP,
            "no network minted",
        );
    }

    #[test]
    fn entity_cap_fluid_tank_rejects_at_cap() {
        let mut segment = empty_segment();
        // A real node for the tank to attach to.
        let mut m = segment.begin_mutation();
        let pending = m.add_fluid_node();
        let node = m.commit_default().unwrap().fluid_node(pending).unwrap();
        // Fill the tank array to cap directly.
        for _ in 0..SEGMENT_LOCAL_ID_CAP {
            segment.fluid_tanks_mut().add(1_000, node);
        }
        assert!(!segment.fluid_tanks().has_capacity());

        let mut m = segment.begin_mutation();
        m.add_tank(BuilderFluidNodeRef::Existing(node), 1_000);
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidTank
            }
        ));
        assert_eq!(segment.fluid_tanks().alive_count(), SEGMENT_LOCAL_ID_CAP);
    }

    #[test]
    fn entity_cap_fluid_source_rejects_at_cap() {
        let mut segment = empty_segment();
        for _ in 0..SEGMENT_LOCAL_ID_CAP {
            segment.fluid_sources_mut().add(10);
        }
        assert!(!segment.fluid_sources().has_capacity());

        let mut m = segment.begin_mutation();
        m.add_passive_fluid_source(10);
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidSource
            }
        ));
        assert_eq!(segment.fluid_sources().alive_count(), SEGMENT_LOCAL_ID_CAP);
    }

    #[test]
    fn entity_cap_fluid_disconnect_rejects_at_network_cap() {
        // Op-shaped network bound: a bridge disconnect re-mints one fresh
        // network for the split-off component. At network-cap that mint has no
        // headroom, so the arm rejects typed and the split does not apply.
        let mut segment = empty_segment();
        let mut m = segment.begin_mutation();
        let pa = m.add_fluid_node();
        let pb = m.add_fluid_node();
        m.connect_fluid_nodes(pa, pb);
        let r = m.commit_default().unwrap();
        let (a, b) = (r.fluid_node(pa).unwrap(), r.fluid_node(pb).unwrap());
        // One live network after the merge; fill the rest to cap.
        fill_fluid_networks_to_cap(&mut segment);

        let mut m = segment.begin_mutation();
        m.disconnect_fluid_nodes(
            BuilderFluidNodeRef::Existing(a),
            BuilderFluidNodeRef::Existing(b),
        );
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
        // Split did not apply — the pair stays on one network, count unchanged.
        assert_eq!(segment.entity_counts().fluid_network, SEGMENT_LOCAL_ID_CAP);
    }

    #[test]
    fn entity_cap_implicit_connect_promotes_node_error_to_top_level() {
        // The implicit-node connect arms (`ConnectFluidInput`/`ConnectFluidOutput`)
        // mint an implicit node + its singleton network via `fluid_graph_add_node`,
        // whose failure surfaces as `FluidNodeError::EntityCapExceeded`. The S3
        // wire-visibility rule requires that arm-level error to be PROMOTED to a
        // top-level `MutationError::EntityCapExceeded` (via
        // `fluid_node_error_to_mutation`), NOT wrapped in
        // `FluidNodeOperationFailed` — otherwise `operation_failure_detail` never
        // populates the wire `detail` and a remote embedder sees no structured
        // kind. This exercises the connect arm's promotion, which the direct
        // `AddFluidNode` arm does not.
        use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let water: FluidType = 1;
        let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
        spec.fluid_inputs = vec![FluidRequirement {
            fluid_type: water,
            volume_per_cycle: 100 as CompactFluidVolume,
            buffer_capacity: 1000 as CompactFluidVolume,
        }];

        let mut segment = empty_segment();
        // A factory with a fluid input port + a junction node (mints one network).
        let mut m = segment.begin_mutation();
        let factory = m.add_factory(spec);
        let node = m.add_fluid_node();
        let commit = m.commit_default().expect("setup commit succeeds");
        let real_factory = commit.factory(factory).unwrap();
        let junction = commit.fluid_node(node).unwrap();
        // Saturate the remaining network id space.
        fill_fluid_networks_to_cap(&mut segment);

        // Connecting the input mints the implicit node's singleton network, which
        // has no headroom → the arm rejects typed at the TOP level.
        let mut m = segment.begin_mutation();
        m.connect_fluid_input(real_factory, 0, BuilderFluidNodeRef::Existing(junction));
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
        // Zero partial materialization: only the junction node exists, and the
        // network count is unchanged at the cap.
        assert_eq!(
            segment.entity_counts().fluid_node,
            1,
            "only the junction node — the implicit node was never minted",
        );
        assert_eq!(segment.entity_counts().fluid_network, SEGMENT_LOCAL_ID_CAP);
    }

    #[test]
    fn entity_cap_guard_fires_under_scheduled_apply_context() {
        // The construction subsystem commits a ghost's born-config `Add` through
        // the scheduled paired path
        // (`commit_segment_batch_paired_internal_scheduled` →
        // `commit_no_assert_with_context(Scheduled)`), which funnels through the
        // same guarded `commit_inner` arms as the Direct path. The entity-cap
        // guard runs ahead of the ApplyContext-sensitive retype gate, so it is
        // context-agnostic: a born-config `Add` arriving at a full segment fails
        // typed at apply rather than wrapping the id space (the failed `Add`
        // then tears the ghost down via the handle-match teardown, surfacing an
        // observational `GhostBuildFailed`). This is the core guard the
        // construction bridge relies on.
        let cap = SEGMENT_LOCAL_ID_CAP;
        let mut segment = empty_segment();
        fill_storages_to_cap(&mut segment);

        let mut mutation = segment.begin_mutation();
        let blocked = mutation.add_storage(StorageSpec::new(100, TEST_CONFIG_ID));
        let err = mutation.commit_default_scheduled().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::Storage
            }
        ));
        assert!(err.partial_result.storage(blocked).is_none());
        assert_eq!(segment.storages.alive_count(), cap, "nothing minted");
    }

    /// Fills `segment.connection_buffers` to exactly `SEGMENT_LOCAL_ID_CAP` live
    /// rows via direct allocate (array pushes — fast). Used by the resize-gate
    /// boundary test.
    fn fill_connection_buffers_to_cap(segment: &mut Segment) {
        while segment.connection_buffers.has_capacity() {
            segment.connection_buffers.allocate_input_stack();
        }
        assert_eq!(
            segment.connection_buffers.alive_count(),
            SEGMENT_LOCAL_ID_CAP
        );
    }

    #[test]
    fn entity_cap_resize_gate_rejects_input_grow_at_pool_cap_despite_output_shrink() {
        // review C1: inputs and outputs share ONE `connection_buffers` pool,
        // and `resize_buffers` grows inputs BEFORE freeing shrunk outputs. A
        // resize that grows inputs by k while shrinking outputs by k has a net
        // delta of 0 but a transient peak of +k — at the pool cap it must be
        // rejected, not accepted on the (wrong) net shrink-credit.
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();
        // Factory with 1 input + 3 output buffers (4 connection buffers).
        let mut m = segment.begin_mutation();
        let f = m.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 3, cfg));
        let factory = m.commit_default().unwrap().factory(f).unwrap();
        fill_connection_buffers_to_cap(&mut segment);

        // Resize 1in/3out → 3in/1out: grow inputs +2, shrink outputs −2. The old
        // single `live - shrunk + grown = cap` gate PASSED; the two-peak gate
        // rejects the transient input-phase peak.
        let mut m = segment.begin_mutation();
        m.resize_factory_buffers(factory, 3, 1);
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::ConnectionBuffer
            }
        ));
        // Atomic: nothing minted, factory buffer shape unchanged.
        assert_eq!(
            segment.connection_buffers.alive_count(),
            SEGMENT_LOCAL_ID_CAP
        );
        assert_eq!(segment.factory_arrays().input_buffer_ids(factory).len(), 1,);
        assert_eq!(segment.factory_arrays().output_buffer_ids(factory).len(), 3,);
    }

    #[test]
    fn entity_cap_port_disconnect_rejects_at_network_cap() {
        // review C3: disconnecting a factory fluid port removes the implicit
        // node hosting it; `remove_node` recomputes components and mints a fresh
        // network BEFORE freeing the old one. At the network cap that transient
        // mint must be gated — the `RemoveFluidNode` twin was gated but these
        // port-disconnect arms were originally missed.
        use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let water: FluidType = 1;
        let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
        spec.fluid_inputs = vec![FluidRequirement {
            fluid_type: water,
            volume_per_cycle: 100 as CompactFluidVolume,
            buffer_capacity: 1000 as CompactFluidVolume,
        }];

        let mut segment = empty_segment();
        let mut m = segment.begin_mutation();
        let f = m.add_factory(spec);
        let n = m.add_fluid_node();
        let commit = m.commit_default().unwrap();
        let factory = commit.factory(f).unwrap();
        let junction = commit.fluid_node(n).unwrap();
        let mut m = segment.begin_mutation();
        m.connect_fluid_input(factory, 0, BuilderFluidNodeRef::Existing(junction));
        m.commit_default().expect("connect succeeds");
        // Saturate the network id space; the disconnect's split-mint has no room.
        fill_fluid_networks_to_cap(&mut segment);
        let nets = segment.entity_counts().fluid_network;

        let mut m = segment.begin_mutation();
        m.disconnect_fluid_input(factory, 0);
        let err = m.commit_default().unwrap_err();
        assert!(matches!(
            err.expect_direct(),
            MutationError::EntityCapExceeded {
                kind: EntityKind::FluidNetwork
            }
        ));
        // The disconnect did not apply — network count unchanged.
        assert_eq!(segment.entity_counts().fluid_network, nets);
    }

    #[test]
    fn entity_cap_failed_node_add_cascades_to_dependent_tank() {
        // review C4: `AddFluidNode` is fallible (node / network cap). A
        // same-batch `AddTank` referencing the failed pending node must cascade
        // as `DependencyFailed` (`FluidNodeDependencyFailed`), NOT silently drop
        // — a silent drop would leave no `operation_failures` entry AND trip the
        // `tank_adds` tripwire `debug_assert!`.
        let mut segment = empty_segment();
        fill_fluid_networks_to_cap(&mut segment);

        let mut m = segment.begin_mutation();
        let node = m.add_fluid_node();
        let tank = m.add_tank(node, 1_000);
        let cf = m.commit_default().unwrap_err();

        // The node add fails Direct with the cap error.
        assert!(
            cf.failures.iter().any(|(_, fail)| {
                matches!(fail.kind, FailureKind::Direct)
                    && matches!(
                        fail.error,
                        MutationError::EntityCapExceeded {
                            kind: EntityKind::FluidNetwork
                        }
                    )
            }),
            "node add should fail Direct with EntityCapExceeded",
        );
        // The tank cascades as DependencyFailed naming the failed node.
        assert!(
            cf.failures.iter().any(|(_, fail)| {
                matches!(fail.kind, FailureKind::DependencyFailed)
                    && matches!(fail.error, MutationError::FluidNodeDependencyFailed { .. })
            }),
            "tank should cascade as FluidNodeDependencyFailed, not silently drop",
        );
        // The tank was not minted.
        assert!(cf.partial_result.fluid_tank(tank).is_none());
    }
}
