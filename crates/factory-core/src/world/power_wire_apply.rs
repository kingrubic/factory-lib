//! Apply executor for [`PowerTopologyOp`] wire ops against [`WorldMut`].
//!
//! Resolves `*IdRef::PendingInBatch(n)` refs against an in-batch id table
//! built as creation ops execute, dispatches each op to the matching
//! [`WorldMut`] method, and collects id-mappings + affected factories for
//! client cache sync.
//!
//! # Atomic vs BestEffort semantics
//!
//! Phase 7's apply executor does **not** implement transactional rollback.
//! Both modes apply ops in order and collect per-op failures:
//!
//! - **Atomic**: the server's pre-schedule validation is responsible for
//!   rejecting batches that would fail. If a failure escapes validation
//!   and surfaces at apply time, `op_failures` is returned non-empty and
//!   the world is in a partially-applied state. The server's
//!   `AppliedPowerTopology.op_failures` propagates this to clients;
//!   recovery is a game-layer concern until true rollback lands.
//! - **BestEffort**: same behavior, expected use — callers treat
//!   `op_failures` as the per-op outcome.
//!
//! This mirrors the existing segment-mutation apply path loosely — the
//! tighter atomic guarantee there comes from `SegmentMutation`'s internal
//! commit abstraction, which has no analogue at the world level today.

use crate::world::power_wire_ops::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdMappings, PowerNodeIdRef, PowerTopologyOp,
};
use crate::world::view::WorldMut;
use factory_types::{
    ActivePowerBufferId, EnergyBufferId, FactoryRef, PassiveConsumerId, PassiveGeneratorId,
    PowerNodeId, PowerNodeRef,
};

/// Outcome of applying a `PowerTopologyOp` batch.
#[derive(Debug, Default, Clone)]
pub struct PowerTopologyApplyResult {
    /// Pending→real id mappings for creation ops, in op order.
    pub id_mappings: PowerIdMappings,
    /// Factories whose cached power state may be stale after apply;
    /// clients use this list to drive cache resyncs.
    pub affected_factories: Vec<FactoryRef>,
    /// Per-op failures: `(op_index, reason)`. Empty on success.
    pub op_failures: Vec<(u32, String)>,
}

/// Applies a sequence of [`PowerTopologyOp`]s against `world`.
///
/// See module docs for semantics around pending-in-batch ref resolution
/// and Atomic/BestEffort handling.
pub fn apply_power_topology_ops(
    world: &mut WorldMut<'_>,
    ops: &[PowerTopologyOp],
) -> PowerTopologyApplyResult {
    let world_id = world.id();
    let mut result = PowerTopologyApplyResult::default();

    // In-batch pending id tables. Each entry is `Some(id)` when the
    // creation op succeeded and `None` when it failed; downstream refs
    // to a failed creation produce `UnresolvedPendingInBatch`.
    let mut pending_nodes: Vec<Option<PowerNodeId>> = Vec::new();
    let mut pending_gens: Vec<Option<PassiveGeneratorId>> = Vec::new();
    let mut pending_bufs: Vec<Option<EnergyBufferId>> = Vec::new();
    let mut pending_cons: Vec<Option<PassiveConsumerId>> = Vec::new();
    let mut pending_apbs: Vec<Option<ActivePowerBufferId>> = Vec::new();

    for (idx, op) in ops.iter().enumerate() {
        let op_index = idx as u32;

        let resolve_node =
            |r: &PowerNodeIdRef, pending: &[Option<PowerNodeId>]| -> Result<PowerNodeRef, String> {
                match *r {
                    PowerNodeIdRef::Existing { node, .. } => Ok(node),
                    PowerNodeIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                        Some(Some(local)) => Ok(PowerNodeRef::new(world_id, local)),
                        _ => Err(format!("unresolved PendingInBatch({n}) for power node")),
                    },
                }
            };
        let resolve_gen = |r: &PassiveGeneratorIdRef,
                           pending: &[Option<PassiveGeneratorId>]|
         -> Result<PassiveGeneratorId, String> {
            match *r {
                PassiveGeneratorIdRef::Existing { id, .. } => Ok(id),
                PassiveGeneratorIdRef::PendingInBatch(n) => {
                    match pending.get(n as usize).copied() {
                        Some(Some(id)) => Ok(id),
                        _ => Err(format!(
                            "unresolved PendingInBatch({n}) for passive generator"
                        )),
                    }
                }
            }
        };
        let resolve_buf = |r: &EnergyBufferIdRef,
                           pending: &[Option<EnergyBufferId>]|
         -> Result<EnergyBufferId, String> {
            match *r {
                EnergyBufferIdRef::Existing { id, .. } => Ok(id),
                EnergyBufferIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok(id),
                    _ => Err(format!("unresolved PendingInBatch({n}) for energy buffer")),
                },
            }
        };
        let resolve_con = |r: &PassiveConsumerIdRef,
                           pending: &[Option<PassiveConsumerId>]|
         -> Result<PassiveConsumerId, String> {
            match *r {
                PassiveConsumerIdRef::Existing { id, .. } => Ok(id),
                PassiveConsumerIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok(id),
                    _ => Err(format!(
                        "unresolved PendingInBatch({n}) for passive consumer"
                    )),
                },
            }
        };
        let resolve_apb = |r: &ActivePowerBufferIdRef,
                           pending: &[Option<ActivePowerBufferId>]|
         -> Result<ActivePowerBufferId, String> {
            match *r {
                ActivePowerBufferIdRef::Existing { id, .. } => Ok(id),
                ActivePowerBufferIdRef::PendingInBatch(n) => match pending.get(n as usize).copied()
                {
                    Some(Some(id)) => Ok(id),
                    _ => Err(format!(
                        "unresolved PendingInBatch({n}) for active power buffer"
                    )),
                },
            }
        };

        macro_rules! fail {
            ($reason:expr) => {{
                result.op_failures.push((op_index, $reason));
                continue;
            }};
        }

        match op {
            PowerTopologyOp::AddPowerNode => {
                let local = world.add_power_node();
                let pending_index = pending_nodes.len() as u16;
                pending_nodes.push(Some(local));
                // Power-node generations: no sidecar today (#83 Part B), so
                // the third tuple element is always 0.
                result
                    .id_mappings
                    .power_nodes
                    .push((pending_index, local, 0));
            }
            PowerTopologyOp::RemovePowerNode { node } => {
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.remove_power_node(node) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::ConnectPowerNodes { a, b } => {
                let a = match resolve_node(a, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                let b = match resolve_node(b, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                match world.connect_power_nodes(a, b) {
                    Ok(conn) => result.affected_factories.extend(conn.affected_factories),
                    Err(e) => fail!(format!("{e:?}")),
                }
            }
            PowerTopologyOp::DisconnectPowerNodes { a, b } => {
                let a = match resolve_node(a, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                let b = match resolve_node(b, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                match world.disconnect_power_nodes(a, b) {
                    Ok(disc) => result.affected_factories.extend(disc.affected_factories),
                    Err(e) => fail!(format!("{e:?}")),
                }
            }
            PowerTopologyOp::AttachToPowerNode { entity, node } => {
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                match world.attach_to_power_node(*entity, node) {
                    Ok(_) => {
                        let factory_types::PoweredEntityId::Factory(f) = *entity;
                        result.affected_factories.push(f);
                    }
                    Err(e) => fail!(format!("{e:?}")),
                }
            }
            PowerTopologyOp::DetachFromPower { entity } => match world.detach_from_power(*entity) {
                Ok(_) => {
                    let factory_types::PoweredEntityId::Factory(f) = *entity;
                    result.affected_factories.push(f);
                }
                Err(e) => fail!(format!("{e:?}")),
            },
            PowerTopologyOp::AddPassiveGenerator { output_per_tick } => {
                let id = world.add_passive_generator(*output_per_tick);
                let pending_index = pending_gens.len() as u16;
                pending_gens.push(Some(id));
                result
                    .id_mappings
                    .passive_generators
                    .push((pending_index, id, 0));
            }
            PowerTopologyOp::RemovePassiveGenerator { id } => {
                let id = match resolve_gen(id, &pending_gens) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.remove_passive_generator(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AttachPassiveGenerator { id, node } => {
                let id = match resolve_gen(id, &pending_gens) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.attach_passive_generator(id, node) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::DetachPassiveGenerator { id } => {
                let id = match resolve_gen(id, &pending_gens) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_passive_generator(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AddEnergyBuffer { capacity } => {
                let id = world.add_energy_buffer(*capacity);
                let pending_index = pending_bufs.len() as u16;
                pending_bufs.push(Some(id));
                result
                    .id_mappings
                    .energy_buffers
                    .push((pending_index, id, 0));
            }
            PowerTopologyOp::RemoveEnergyBuffer { id } => {
                let id = match resolve_buf(id, &pending_bufs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.remove_energy_buffer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AttachEnergyBuffer { id, node } => {
                let id = match resolve_buf(id, &pending_bufs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.attach_energy_buffer(id, node) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::DetachEnergyBuffer { id } => {
                let id = match resolve_buf(id, &pending_bufs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_energy_buffer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AddPassiveConsumer { power } => {
                let id = world.add_passive_consumer(*power);
                let pending_index = pending_cons.len() as u16;
                pending_cons.push(Some(id));
                result
                    .id_mappings
                    .passive_consumers
                    .push((pending_index, id, 0));
            }
            PowerTopologyOp::RemovePassiveConsumer { id } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.remove_passive_consumer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AttachPassiveConsumer { id, node } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.attach_passive_consumer(id, node) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::DetachPassiveConsumer { id } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_passive_consumer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::SetPassiveConsumerPower { id, power } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.set_passive_consumer_power(id, *power) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AddActivePowerBuffer {
                capacity,
                charge_rate,
            } => {
                let id = world.add_active_power_buffer(*capacity, *charge_rate);
                let pending_index = pending_apbs.len() as u16;
                pending_apbs.push(Some(id));
                result
                    .id_mappings
                    .active_power_buffers
                    .push((pending_index, id, 0));
            }
            PowerTopologyOp::RemoveActivePowerBuffer { id } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.remove_active_power_buffer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::AttachActivePowerBuffer { id, node } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                let node = match resolve_node(node, &pending_nodes) {
                    Ok(n) => n,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.attach_active_power_buffer(id, node) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::DetachActivePowerBuffer { id } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_active_power_buffer(id) {
                    fail!(format!("{e:?}"));
                }
            }
            PowerTopologyOp::DrainActivePowerBuffer { id, amount } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.drain_active_power_buffer(id, *amount) {
                    fail!(format!("{e:?}"));
                }
            }
        }
    }

    result
}
