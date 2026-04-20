//! Wire IR for world-scoped power-topology mutations.
//!
//! [`PowerTopologyOp`] is the canonical wire IR for server-authoritative
//! power-network mutations (connect / disconnect / attach / detach / create /
//! remove). Unlike segment-scoped [`MutationOp`](crate::world::MutationOp),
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
//! The companion wire envelope (`PowerTopologyRequest`,
//! `PowerTopologyScheduled`, `AppliedPowerTopology`, `PowerTopologyRejected`)
//! lives in `factory-protocol::power_topology` and re-exports the types
//! defined here so in-process callers of `factory-core` don't have to
//! crate-hop.

use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, EnergyBufferId, PassiveConsumerId,
    PassiveGeneratorId, PowerNodeId, PowerNodeRef, PoweredEntityId,
};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// *IdRef enums — pending-in-batch support
// =============================================================================

/// Wire reference to a power node.
///
/// `Existing` carries the per-slot generation from `Universe::power_node_generations`
/// for wire-ABA validation. `PendingInBatch(n)` names the `n`-th
/// `AddPowerNode` op earlier in the same request (0-based).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerNodeIdRef {
    Existing { node: PowerNodeRef, generation: u16 },
    PendingInBatch(u16),
}

impl PowerNodeIdRef {
    #[inline]
    pub const fn existing(node: PowerNodeRef, generation: u16) -> Self {
        Self::Existing { node, generation }
    }
}

/// Wire reference to a passive generator.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassiveGeneratorIdRef {
    Existing {
        id: PassiveGeneratorId,
        generation: u16,
    },
    PendingInBatch(u16),
}

/// Wire reference to an energy buffer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnergyBufferIdRef {
    Existing { id: EnergyBufferId, generation: u16 },
    PendingInBatch(u16),
}

/// Wire reference to a passive consumer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassiveConsumerIdRef {
    Existing {
        id: PassiveConsumerId,
        generation: u16,
    },
    PendingInBatch(u16),
}

/// Wire reference to an active power buffer.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivePowerBufferIdRef {
    Existing {
        id: ActivePowerBufferId,
        generation: u16,
    },
    PendingInBatch(u16),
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
}

// =============================================================================
// Id mappings — pending→real resolution for `AppliedPowerTopology`
// =============================================================================

/// Pending→real id mappings produced by applying a `PowerTopologyRequest`.
///
/// Each tuple is `(pending_index, actual_id, generation)` where
/// `pending_index` is the 0-based index of the corresponding `Add*` op
/// of that kind within the request's `ops` vec, and `generation` is
/// the per-slot sidecar value captured at allocation time. Clients
/// record the generation alongside the id so later wire ops that
/// reference the entity as `Existing { id, generation }` carry the
/// claim needed by wire-ABA validation.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default)]
pub struct PowerIdMappings {
    /// Power node allocations. Third element is the per-slot generation
    /// from `Universe::power_node_generations`.
    pub power_nodes: Vec<(u16, PowerNodeId, u16)>,
    pub passive_generators: Vec<(u16, PassiveGeneratorId, u16)>,
    pub energy_buffers: Vec<(u16, EnergyBufferId, u16)>,
    pub passive_consumers: Vec<(u16, PassiveConsumerId, u16)>,
    pub active_power_buffers: Vec<(u16, ActivePowerBufferId, u16)>,
}
