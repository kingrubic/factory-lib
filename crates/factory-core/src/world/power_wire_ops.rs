//! Wire IR for world-scoped power-topology mutations.
//!
//! [`PowerTopologyOp`] is the canonical wire IR for server-authoritative
//! power-network mutations (connect / disconnect / attach / detach / create /
//! remove). Unlike segment-scoped [`SegmentOp`](crate::world::SegmentOp),
//! these ops operate on world-scoped power state and can cross segment
//! boundaries within a single world (the core legitimate case being
//! `ConnectPowerNodes` where the two nodes live in different segments of
//! the same world).
//!
//! Entity references carry `*IdRef` enums that mirror the pending-in-batch
//! pattern from segment ops: `Existing` references carry a per-slot
//! generation for wire-ABA validation, `PendingInBatch(u16)` references
//! name the 0-based index of the corresponding `Add*` op earlier in the
//! same request's `ops` vec.
//!
//! The companion wire envelope (`WorldMutationRequest`,
//! `WorldMutationScheduled`, `AppliedWorldMutation`, `WorldMutationRejected`)
//! lives in `factory-protocol::power_topology` and re-exports the types
//! defined here so in-process callers of `factory-core` don't have to
//! crate-hop.

use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, EnergyBufferId, PassiveConsumerId,
    PassiveGeneratorId, PowerBufferId, PowerNodeId, PowerNodeRef, PoweredEntityId, SegmentId,
    WorldId,
};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// *IdRef enums — pending-in-batch support
// =============================================================================

/// Wire reference to a power node.
///
/// `External` carries the per-slot generation from `Universe::power_node_generations`
/// for wire-ABA validation. `PendingInBatch(n)` names the `n`-th
/// `AddPowerNode` op earlier in the same request (0-based).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerNodeIdRef {
    External { node: PowerNodeRef, generation: u16 },
    PendingInBatch(u16),
}

impl PowerNodeIdRef {
    #[inline]
    pub const fn existing(node: PowerNodeRef, generation: u16) -> Self {
        Self::External { node, generation }
    }
}

/// Wire reference to a passive generator.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassiveGeneratorIdRef {
    External {
        id: PassiveGeneratorId,
        generation: u16,
    },
    PendingInBatch(u16),
}

/// Wire reference to an energy buffer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnergyBufferIdRef {
    External { id: EnergyBufferId, generation: u16 },
    PendingInBatch(u16),
}

/// Wire reference to a passive consumer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassiveConsumerIdRef {
    External {
        id: PassiveConsumerId,
        generation: u16,
    },
    PendingInBatch(u16),
}

/// Wire reference to an active power buffer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivePowerBufferIdRef {
    External {
        id: ActivePowerBufferId,
        generation: u16,
    },
    PendingInBatch(u16),
}

/// Wire reference to a **segment-resident** consumer-agnostic power buffer
/// (GH #191) named from a world-tier op. External-only by construction: the
/// buffer lives in a *segment* batch's id space, so a world batch cannot
/// name a pending one — place the buffer first
/// (`SegmentOp::AddPowerBuffer`), then attach it from a world batch.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentPowerBufferWireRef {
    /// The owning segment.
    pub segment: SegmentId,
    /// The buffer's slot id within that segment's `PowerBufferArrays`.
    pub buffer: PowerBufferId,
    /// The caller's claimed slot generation — checked at apply (the op
    /// applies ticks after acceptance, so accept-time validation alone
    /// leaves a remove-and-reuse window).
    pub generation: u16,
}

// =============================================================================
// PowerTopologyOp — canonical wire IR
// =============================================================================

/// A single world-scoped power-topology mutation operation.
///
/// Each variant maps to a method on [`WorldMut`](crate::world::WorldMut).
/// The server validates and replays these ops against the target world in
/// the pre-tick apply phase.
///
/// Note: `AddPowerNetwork` / `RemovePowerNetwork` are intentionally absent.
/// Power networks are managed implicitly by the core — every
/// `AddPowerNode` creates a singleton network, networks merge on
/// `ConnectPowerNodes`, and split on `DisconnectPowerNodes`. If a
/// bootstrap use case surfaces that needs explicit network lifecycle,
/// it can be added later without a wire break.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum PowerTopologyOp {
    // -------------------------------------------------------------------------
    // Power-node lifecycle.
    // -------------------------------------------------------------------------
    /// Allocate a new power node in the request's target world. Maps to
    /// [`WorldMut::add_power_node`](crate::world::WorldMut::add_power_node).
    /// Power nodes are world-scoped (not segment-scoped), so no segment field.
    AddPowerNode,
    /// Remove a power node. Maps to
    /// [`WorldMut::remove_power_node`](crate::world::WorldMut::remove_power_node).
    RemovePowerNode {
        node: PowerNodeIdRef,
    },

    // -------------------------------------------------------------------------
    // Graph connectivity (the cross-segment case; both endpoints must be in
    // the request's world).
    // -------------------------------------------------------------------------
    /// Connect two power nodes. Maps to
    /// [`WorldMut::connect_power_nodes`](crate::world::WorldMut::connect_power_nodes).
    ConnectPowerNodes {
        a: PowerNodeIdRef,
        b: PowerNodeIdRef,
    },
    /// Disconnect two power nodes. Maps to
    /// [`WorldMut::disconnect_power_nodes`](crate::world::WorldMut::disconnect_power_nodes).
    DisconnectPowerNodes {
        a: PowerNodeIdRef,
        b: PowerNodeIdRef,
    },

    // -------------------------------------------------------------------------
    // Entity ↔ node attachment.
    // -------------------------------------------------------------------------
    /// Attach a factory to a power node. Maps to
    /// [`WorldMut::attach_to_power_node`](crate::world::WorldMut::attach_to_power_node).
    AttachToPowerNode {
        entity: PoweredEntityId,
        node: PowerNodeIdRef,
    },
    /// Detach a factory from its power node. Maps to
    /// [`WorldMut::detach_from_power`](crate::world::WorldMut::detach_from_power).
    DetachFromPower {
        entity: PoweredEntityId,
    },

    // -------------------------------------------------------------------------
    // Passive generator lifecycle + attachment.
    // -------------------------------------------------------------------------
    AddPassiveGenerator {
        output_per_tick: CompactPower,
    },
    RemovePassiveGenerator {
        id: PassiveGeneratorIdRef,
    },
    AttachPassiveGenerator {
        id: PassiveGeneratorIdRef,
        node: PowerNodeIdRef,
    },
    DetachPassiveGenerator {
        id: PassiveGeneratorIdRef,
    },

    // -------------------------------------------------------------------------
    // Energy buffer lifecycle + attachment.
    // -------------------------------------------------------------------------
    AddEnergyBuffer {
        capacity: CompactEnergy,
    },
    RemoveEnergyBuffer {
        id: EnergyBufferIdRef,
    },
    AttachEnergyBuffer {
        id: EnergyBufferIdRef,
        node: PowerNodeIdRef,
    },
    DetachEnergyBuffer {
        id: EnergyBufferIdRef,
    },

    // -------------------------------------------------------------------------
    // Passive consumer lifecycle + attachment + config.
    // -------------------------------------------------------------------------
    AddPassiveConsumer {
        power: CompactPower,
    },
    RemovePassiveConsumer {
        id: PassiveConsumerIdRef,
    },
    AttachPassiveConsumer {
        id: PassiveConsumerIdRef,
        node: PowerNodeIdRef,
    },
    DetachPassiveConsumer {
        id: PassiveConsumerIdRef,
    },
    SetPassiveConsumerPower {
        id: PassiveConsumerIdRef,
        power: CompactPower,
    },

    // -------------------------------------------------------------------------
    // Active power buffer lifecycle + attachment + drain.
    // -------------------------------------------------------------------------
    AddActivePowerBuffer {
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    },
    RemoveActivePowerBuffer {
        id: ActivePowerBufferIdRef,
    },
    AttachActivePowerBuffer {
        id: ActivePowerBufferIdRef,
        node: PowerNodeIdRef,
    },
    DetachActivePowerBuffer {
        id: ActivePowerBufferIdRef,
    },
    DrainActivePowerBuffer {
        id: ActivePowerBufferIdRef,
        amount: CompactEnergy,
    },

    // -------------------------------------------------------------------------
    // Segment-resident consumer-agnostic power buffer attachment (GH #191).
    // Lifecycle (`Add`/`Remove`) and the best-effort drain are **segment**
    // ops (`SegmentOp::{AddPowerBuffer, RemovePowerBuffer,
    // DrainPowerBuffer}`); only the node attachment lives on the world tier,
    // because node validation and the node index are world state (the same
    // reason factories attach via `AttachToPowerNode`).
    // -------------------------------------------------------------------------
    /// Attach a segment power buffer to a power node. Maps to
    /// `World::attach_power_buffer`.
    AttachPowerBuffer {
        buffer: SegmentPowerBufferWireRef,
        node: PowerNodeIdRef,
    },
    /// Detach a segment power buffer from its node (charge retained). Maps
    /// to `World::detach_power_buffer`.
    DetachPowerBuffer {
        buffer: SegmentPowerBufferWireRef,
    },
}

impl PowerTopologyOp {
    /// Classify this world-tier op into its apply-latency lane — the
    /// world-power-topology sibling of
    /// [`SegmentOp::latency_class`](crate::world::SegmentOp::latency_class).
    ///
    /// Only [`PowerTopologyOp::DrainActivePowerBuffer`] is
    /// [`LatencyClass::Immediate`](crate::world::LatencyClass): it is the combat out-of-band consumer's
    /// energy debit (draining a turret's **active power buffer**), and it
    /// satisfies the §3.1 checklist — not cancellable, invalidates no
    /// in-flight effect (a clamped charge subtract, never a retype/remove of
    /// the buffer), reserves nothing, and is best-effort / infallible-at-apply
    /// (the wire apply uses
    /// [`drain_active_power_buffer_best_effort`](crate::world::World::drain_active_power_buffer_best_effort)).
    ///
    /// **ABA safety.** If a buffer slot is removed and reused by a *new* active
    /// power buffer between the consumer's read and the drain's apply, the
    /// drain must not hit the new occupant. This is closed at apply time by
    /// `drain_active_power_buffer_checked` (used by the wire apply for an
    /// `External` ref): it compares the ref's generation against the live slot
    /// generation and **skips** the debit on a mismatch — the world-tier analog
    /// of the segment tier's station-generation gate, needed here because
    /// `resolve_apb` resolves by index alone. Best-effort clamping is a second
    /// line of defense: a freshly-`Add`ed buffer starts at `charge = 0` (it is
    /// filled only later, in the core tick's `fill_active_power_buffers`, after
    /// the pre-tick mutation apply), so even an ungated same-tick reuse would
    /// debit 0. No generation gate runs on the *scheduling* path for either
    /// origin (the `validate_power_topology_ops` ingress validator is the
    /// embedder's pre-submit tool, not on the server accept/apply pipeline) —
    /// the gate is purely apply-time.
    ///
    /// Every **topology** op (add/remove/attach/detach a buffer, connect /
    /// disconnect nodes, …) restructures the network and stays `Scheduled`
    /// (the conservative default).
    pub fn latency_class(&self) -> crate::world::LatencyClass {
        use crate::world::LatencyClass;
        match self {
            PowerTopologyOp::DrainActivePowerBuffer { .. } => LatencyClass::Immediate,
            _ => LatencyClass::Scheduled,
        }
    }
}

// =============================================================================
// World-scope op family wrapper
// =============================================================================

/// World-scope wire-op family.
///
/// The segment / world tier split is reified in the type system;
/// `WorldOp` is the world-tier outer envelope. Today it carries only
/// `PowerTopology(PowerTopologyOp)` — every world-scoped op on the wire
/// is a power-topology op. Future world-scoped categories
/// (e.g. research, world lifecycle) land as new sibling variants on
/// this enum, not as new variants on `PowerTopologyOp`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
#[non_exhaustive]
pub enum WorldOp {
    PowerTopology(PowerTopologyOp),
}

impl From<PowerTopologyOp> for WorldOp {
    fn from(op: PowerTopologyOp) -> Self {
        WorldOp::PowerTopology(op)
    }
}

impl WorldOp {
    /// Borrow the inner [`PowerTopologyOp`] when this is a power-topology op.
    /// Returns `None` for any future non-power-topology variant.
    pub fn as_power_topology(&self) -> Option<&PowerTopologyOp> {
        match self {
            WorldOp::PowerTopology(op) => Some(op),
        }
    }
}

// =============================================================================
// Id mappings — pending→real resolution for `AppliedWorldMutation`
// =============================================================================

/// Pending→real id mappings produced by applying a `WorldMutationRequest`.
///
/// Each tuple is `(pending_index, actual_id, generation)` where
/// `pending_index` is the 0-based index of the corresponding `Add*` op
/// of that kind within the request's `ops` vec, and `generation` is
/// the per-slot sidecar value captured at allocation time. Clients
/// record the generation alongside the id so later wire ops that
/// reference the entity as `External { id, generation }` carry the
/// claim needed by wire-ABA validation.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default)]
pub struct WorldIdMappings {
    /// Power node allocations. Third element is the per-slot generation
    /// from `Universe::power_node_generations`.
    pub power_nodes: Vec<(u16, PowerNodeId, u16)>,
    pub passive_generators: Vec<(u16, PassiveGeneratorId, u16)>,
    pub energy_buffers: Vec<(u16, EnergyBufferId, u16)>,
    pub passive_consumers: Vec<(u16, PassiveConsumerId, u16)>,
    pub active_power_buffers: Vec<(u16, ActivePowerBufferId, u16)>,
}

// =============================================================================
// Error kinds — shared between the validator, apply executor, and wire protocol
// =============================================================================

/// Which kind of power id a ref was pointing at — tags
/// [`WorldMutationErrorKind::StaleReference`] and
/// [`WorldMutationErrorKind::UnresolvedPendingInBatch`] with the
/// originating entity family so clients can map back to the submitting
/// op's ref type.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PowerIdKind {
    PowerNode,
    PassiveGenerator,
    EnergyBuffer,
    PassiveConsumer,
    ActivePowerBuffer,
}

/// Categories of power-topology rejection errors.
///
/// Produced by the client-side validator
/// [`validate_power_topology_ops`](super::power_wire_validate::validate_power_topology_ops)
/// and by the apply executor. Re-exported from
/// `factory-protocol::power_topology` for wire callers.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
#[non_exhaustive]
pub enum WorldMutationErrorKind {
    /// The target world does not exist.
    WorldNotFound { world_id: WorldId },
    /// A ref in the request pointed at a different world than the request's
    /// declared `world_id`. `op_index` is the position in `ops`.
    CrossWorld {
        op_index: u32,
        ref_world: WorldId,
        request_world: WorldId,
    },
    /// An entity attach/detach op named a segment whose world differs from
    /// the request's `world_id`.
    EntityCrossWorld {
        op_index: u32,
        segment: SegmentId,
        request_world: WorldId,
    },
    /// A `PendingInBatch(index)` ref named an index past the number of
    /// creation ops of that kind earlier in the request, or an index
    /// whose creation op failed or was in-batch-removed.
    UnresolvedPendingInBatch { op_index: u32, kind: PowerIdKind },
    /// An `Existing` ref's claimed generation did not match the server's
    /// per-slot sidecar, or the slot was freed without reuse.
    StaleReference {
        op_index: u32,
        kind: PowerIdKind,
        claimed_gen: u16,
        actual_gen: Option<u16>,
    },
    /// An op failed structural validation (e.g., duplicate connection,
    /// entity already attached, consumer not on a network).
    InvalidOperation { op_index: u32, reason: String },
    /// Structural failure from the underlying core apply path (typically
    /// a race between two scheduled requests in the same tick).
    ApplyFailed { op_index: u32, reason: String },
    /// Client is not subscribed to the target world.
    WorldNotAssigned { world_id: WorldId },
    /// The client is in `AwaitingResync` and the server rejects any
    /// ingress until a `ResyncComplete` resets the sync state. The
    /// client-side gate (`factory-client`'s `world_mutations` submit
    /// paths, which return `WorldMutationError::AwaitingResync`) blocks
    /// well-behaved clients before the wire; this variant covers the
    /// belt-and-suspenders path for clients that bypass the local gate
    /// (race, misbehavior, third-party tooling).
    AwaitingResync,
}
