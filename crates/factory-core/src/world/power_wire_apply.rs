//! Apply executor for [`PowerTopologyOp`] wire ops against [`WorldMut`].
//!
//! Resolves `*IdRef::PendingInBatch(n)` refs against an in-batch id table
//! built as creation ops execute, dispatches each op to the matching
//! [`WorldMut`] method, and collects id-mappings + affected factories for
//! client cache sync.
//!
//! # Atomic vs BestEffort semantics
//!
//! This executor does not implement transactional rollback. Atomic mode
//! relies on [`validate_power_topology_ops`](crate::world::power_wire_validate::validate_power_topology_ops)
//! at ingress (pre-schedule) and at apply time (pre-mutation) to reject
//! batches that would fail, so a successful apply is guaranteed to mean
//! every op committed. `op_failures` is only populated under `BestEffort`,
//! where per-op failure is the expected outcome.
//!
//! If an apply-time failure escapes validation (multi-client race within
//! a single tick), `op_failures` is returned non-empty and the world is
//! in a partially-applied state; callers route the first failure as a
//! [`PowerTopologyErrorKind::ApplyFailed`] rejection back to the
//! originating client.

use crate::world::power_wire_ops::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerIdMappings, PowerNodeIdRef, PowerTopologyErrorKind, PowerTopologyOp,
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
    /// Per-op failures, typed. Empty after a clean apply.
    pub op_failures: Vec<(u32, PowerTopologyErrorKind)>,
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

        // Resolve helpers return a typed `PowerTopologyErrorKind::UnresolvedPendingInBatch`
        // when a `PendingInBatch(n)` ref points at a creation op that either
        // didn't happen or was in-batch-removed (see C1 invalidation on the
        // Remove* arms below).
        let resolve_node = |r: &PowerNodeIdRef,
                            pending: &[Option<PowerNodeId>]|
         -> Result<PowerNodeRef, PowerTopologyErrorKind> {
            match *r {
                PowerNodeIdRef::Existing { node, .. } => Ok(node),
                PowerNodeIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(local)) => Ok(PowerNodeRef::new(world_id, local)),
                    _ => Err(PowerTopologyErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: PowerIdKind::PowerNode,
                    }),
                },
            }
        };
        let resolve_gen = |r: &PassiveGeneratorIdRef,
                           pending: &[Option<PassiveGeneratorId>]|
         -> Result<PassiveGeneratorId, PowerTopologyErrorKind> {
            match *r {
                PassiveGeneratorIdRef::Existing { id, .. } => Ok(id),
                PassiveGeneratorIdRef::PendingInBatch(n) => {
                    match pending.get(n as usize).copied() {
                        Some(Some(id)) => Ok(id),
                        _ => Err(PowerTopologyErrorKind::UnresolvedPendingInBatch {
                            op_index,
                            kind: PowerIdKind::PassiveGenerator,
                        }),
                    }
                }
            }
        };
        let resolve_buf = |r: &EnergyBufferIdRef,
                           pending: &[Option<EnergyBufferId>]|
         -> Result<EnergyBufferId, PowerTopologyErrorKind> {
            match *r {
                EnergyBufferIdRef::Existing { id, .. } => Ok(id),
                EnergyBufferIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok(id),
                    _ => Err(PowerTopologyErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: PowerIdKind::EnergyBuffer,
                    }),
                },
            }
        };
        let resolve_con = |r: &PassiveConsumerIdRef,
                           pending: &[Option<PassiveConsumerId>]|
         -> Result<PassiveConsumerId, PowerTopologyErrorKind> {
            match *r {
                PassiveConsumerIdRef::Existing { id, .. } => Ok(id),
                PassiveConsumerIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok(id),
                    _ => Err(PowerTopologyErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: PowerIdKind::PassiveConsumer,
                    }),
                },
            }
        };
        let resolve_apb = |r: &ActivePowerBufferIdRef,
                           pending: &[Option<ActivePowerBufferId>]|
         -> Result<ActivePowerBufferId, PowerTopologyErrorKind> {
            match *r {
                ActivePowerBufferIdRef::Existing { id, .. } => Ok(id),
                ActivePowerBufferIdRef::PendingInBatch(n) => match pending.get(n as usize).copied()
                {
                    Some(Some(id)) => Ok(id),
                    _ => Err(PowerTopologyErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: PowerIdKind::ActivePowerBuffer,
                    }),
                },
            }
        };

        // `apply_failed(e)` produces the typed `ApplyFailed` variant that
        // carries the debug repr of the underlying `WorldMut` error. Only
        // fires in BestEffort mode; Atomic mode never reaches apply-time
        // failures because the validator rejects ingress-side.
        let apply_failed = |e: &dyn std::fmt::Debug| PowerTopologyErrorKind::ApplyFailed {
            op_index,
            reason: format!("{e:?}"),
        };
        // Same shape for an in-batch pending lookup that failed at a
        // Remove* arm (which doesn't go through `resolve_*`).
        let unresolved =
            |kind: PowerIdKind| PowerTopologyErrorKind::UnresolvedPendingInBatch { op_index, kind };

        macro_rules! fail {
            ($kind:expr) => {{
                result.op_failures.push((op_index, $kind));
                continue;
            }};
        }

        match op {
            PowerTopologyOp::AddPowerNode => {
                let local = world.add_power_node();
                let pending_index = pending_nodes.len() as u16;
                pending_nodes.push(Some(local));
                // `PowerNodeId` is monotonically allocated (see
                // `docs/claude/id-generation.md`) so no generation sidecar
                // exists; the third tuple element is always 0.
                result
                    .id_mappings
                    .power_nodes
                    .push((pending_index, local, 0));
            }
            PowerTopologyOp::RemovePowerNode { node } => {
                let (node_ref, pending_idx) = match *node {
                    PowerNodeIdRef::Existing { node, .. } => (node, None),
                    PowerNodeIdRef::PendingInBatch(n) => match pending_nodes
                        .get(n as usize)
                        .copied()
                    {
                        Some(Some(local)) => (PowerNodeRef::new(world_id, local), Some(n as usize)),
                        _ => fail!(unresolved(PowerIdKind::PowerNode)),
                    },
                };
                if let Err(e) = world.remove_power_node(node_ref) {
                    fail!(apply_failed(&e));
                }
                // Invalidate the in-batch slot so a subsequent Pending(n) ref
                // surfaces UnresolvedPendingInBatch rather than resolving
                // against the freed (and possibly reused) slot.
                if let Some(n) = pending_idx {
                    pending_nodes[n] = None;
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
                    Err(e) => fail!(apply_failed(&e)),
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
                    Err(e) => fail!(apply_failed(&e)),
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
                    Err(e) => fail!(apply_failed(&e)),
                }
            }
            PowerTopologyOp::DetachFromPower { entity } => match world.detach_from_power(*entity) {
                Ok(_) => {
                    let factory_types::PoweredEntityId::Factory(f) = *entity;
                    result.affected_factories.push(f);
                }
                Err(e) => fail!(apply_failed(&e)),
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
                let (gen_id, pending_idx) = match *id {
                    PassiveGeneratorIdRef::Existing { id, .. } => (id, None),
                    PassiveGeneratorIdRef::PendingInBatch(n) => {
                        match pending_gens.get(n as usize).copied() {
                            Some(Some(id)) => (id, Some(n as usize)),
                            _ => fail!(unresolved(PowerIdKind::PassiveGenerator)),
                        }
                    }
                };
                if let Err(e) = world.remove_passive_generator(gen_id) {
                    fail!(apply_failed(&e));
                }
                if let Some(n) = pending_idx {
                    pending_gens[n] = None;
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
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::DetachPassiveGenerator { id } => {
                let id = match resolve_gen(id, &pending_gens) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_passive_generator(id) {
                    fail!(apply_failed(&e));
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
                let (buf_id, pending_idx) = match *id {
                    EnergyBufferIdRef::Existing { id, .. } => (id, None),
                    EnergyBufferIdRef::PendingInBatch(n) => {
                        match pending_bufs.get(n as usize).copied() {
                            Some(Some(id)) => (id, Some(n as usize)),
                            _ => fail!(unresolved(PowerIdKind::EnergyBuffer)),
                        }
                    }
                };
                if let Err(e) = world.remove_energy_buffer(buf_id) {
                    fail!(apply_failed(&e));
                }
                if let Some(n) = pending_idx {
                    pending_bufs[n] = None;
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
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::DetachEnergyBuffer { id } => {
                let id = match resolve_buf(id, &pending_bufs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_energy_buffer(id) {
                    fail!(apply_failed(&e));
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
                let (con_id, pending_idx) = match *id {
                    PassiveConsumerIdRef::Existing { id, .. } => (id, None),
                    PassiveConsumerIdRef::PendingInBatch(n) => {
                        match pending_cons.get(n as usize).copied() {
                            Some(Some(id)) => (id, Some(n as usize)),
                            _ => fail!(unresolved(PowerIdKind::PassiveConsumer)),
                        }
                    }
                };
                if let Err(e) = world.remove_passive_consumer(con_id) {
                    fail!(apply_failed(&e));
                }
                if let Some(n) = pending_idx {
                    pending_cons[n] = None;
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
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::DetachPassiveConsumer { id } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_passive_consumer(id) {
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::SetPassiveConsumerPower { id, power } => {
                let id = match resolve_con(id, &pending_cons) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.set_passive_consumer_power(id, *power) {
                    fail!(apply_failed(&e));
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
                let (apb_id, pending_idx) = match *id {
                    ActivePowerBufferIdRef::Existing { id, .. } => (id, None),
                    ActivePowerBufferIdRef::PendingInBatch(n) => {
                        match pending_apbs.get(n as usize).copied() {
                            Some(Some(id)) => (id, Some(n as usize)),
                            _ => fail!(unresolved(PowerIdKind::ActivePowerBuffer)),
                        }
                    }
                };
                if let Err(e) = world.remove_active_power_buffer(apb_id) {
                    fail!(apply_failed(&e));
                }
                if let Some(n) = pending_idx {
                    pending_apbs[n] = None;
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
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::DetachActivePowerBuffer { id } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.detach_active_power_buffer(id) {
                    fail!(apply_failed(&e));
                }
            }
            PowerTopologyOp::DrainActivePowerBuffer { id, amount } => {
                let id = match resolve_apb(id, &pending_apbs) {
                    Ok(i) => i,
                    Err(e) => fail!(e),
                };
                if let Err(e) = world.drain_active_power_buffer(id, *amount) {
                    fail!(apply_failed(&e));
                }
            }
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::Universe;
    use crate::world::power_wire_ops::PowerTopologyOp;

    #[test]
    fn remove_invalidates_pending_slot_for_power_node() {
        let mut universe = Universe::new();
        let world_id = universe.sole_world().unwrap();
        let mut world = universe.world_mut(world_id).unwrap();

        // [Add, Remove(Pending(0)), Connect(Pending(0), Pending(0))]
        // The Connect resolves Pending(0) against the invalidated slot
        // and must surface UnresolvedPendingInBatch rather than resolving
        // against the freed (and possibly reused) slot.
        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::RemovePowerNode {
                node: PowerNodeIdRef::PendingInBatch(0),
            },
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(0),
            },
        ];

        let result = apply_power_topology_ops(&mut world, &ops);
        assert_eq!(result.op_failures.len(), 1);
        let (op_index, kind) = &result.op_failures[0];
        assert_eq!(*op_index, 2);
        assert!(
            matches!(
                kind,
                PowerTopologyErrorKind::UnresolvedPendingInBatch {
                    kind: PowerIdKind::PowerNode,
                    ..
                },
            ),
            "expected UnresolvedPendingInBatch(PowerNode), got {kind:?}",
        );
    }

    #[test]
    fn remove_invalidates_pending_slot_for_passive_generator() {
        let mut universe = Universe::new();
        let world_id = universe.sole_world().unwrap();
        let mut world = universe.world_mut(world_id).unwrap();

        let node_local = world.add_power_node();
        let node = PowerNodeRef::new(world_id, node_local);

        let ops = vec![
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 1000,
            },
            PowerTopologyOp::RemovePassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::Existing {
                    node,
                    generation: 0,
                },
            },
        ];

        let result = apply_power_topology_ops(&mut world, &ops);
        assert_eq!(result.op_failures.len(), 1);
        assert_eq!(result.op_failures[0].0, 2);
        assert!(matches!(
            result.op_failures[0].1,
            PowerTopologyErrorKind::UnresolvedPendingInBatch {
                kind: PowerIdKind::PassiveGenerator,
                ..
            },
        ));
    }
}
