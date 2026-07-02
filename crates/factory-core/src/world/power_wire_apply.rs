//! Apply executor for [`PowerTopologyOp`] wire ops against [`WorldMut`].
//!
//! Resolves `*IdRef::PendingInBatch(n)` refs against an in-batch id table
//! built as creation ops execute, dispatches each op to the matching
//! [`WorldMut`] method, and collects id-mappings + affected factories for
//! client cache sync.
//!
//! # Commit semantics
//!
//! Best-effort per-op: each op applies independently, and any that fail
//! populate `op_failures` while the rest commit. The executor does not
//! roll back — a partial-apply outcome is the normal reporting shape,
//! not an error. Clients that want all-or-nothing submission must run
//! [`validate_power_topology_ops`](crate::world::power_wire_validate::validate_power_topology_ops)
//! locally before submitting and treat any non-empty `op_failures` on
//! the applied response as a full-batch failure themselves.

use crate::world::power_wire_ops::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerNodeIdRef, PowerTopologyOp, WorldIdMappings, WorldMutationErrorKind, WorldOp,
};
use crate::world::view::WorldMut;
use factory_types::{
    ActivePowerBufferId, EnergyBufferId, FactoryRef, PassiveConsumerId, PassiveGeneratorId,
    PowerNodeId, PowerNodeRef, PoweredEntityId, WorldId,
};

/// Outcome of applying a `PowerTopologyOp` batch.
#[derive(Debug, Default, Clone)]
pub struct PowerTopologyApplyResult {
    /// Pending→real id mappings for creation ops, in op order.
    pub id_mappings: WorldIdMappings,
    /// Factories whose cached power state may be stale after apply;
    /// clients use this list to drive cache resyncs.
    pub affected_factories: Vec<FactoryRef>,
    /// Per-op failures, typed. Empty after a clean apply.
    pub op_failures: Vec<(u32, WorldMutationErrorKind)>,
}

/// Pending-in-batch id tables, one per creation-kind. `None` slots are
/// either "slot reserved but creation failed" or "slot invalidated by an
/// in-batch Remove*" — both surface as `UnresolvedPendingInBatch` to any
/// later ref.
#[derive(Default)]
struct PendingTables {
    nodes: Vec<Option<PowerNodeId>>,
    gens: Vec<Option<PassiveGeneratorId>>,
    bufs: Vec<Option<EnergyBufferId>>,
    cons: Vec<Option<PassiveConsumerId>>,
    apbs: Vec<Option<ActivePowerBufferId>>,
}

/// Applies a slice of world-tier wire ops against `world`. Thin wrapper
/// over [`apply_power_topology_ops`] that unwraps each
/// [`WorldOp::PowerTopology`] envelope. Future world-scoped variants
/// land here.
pub fn apply_world_ops(world: &mut WorldMut<'_>, ops: &[WorldOp]) -> PowerTopologyApplyResult {
    let inner: Vec<PowerTopologyOp> = ops
        .iter()
        .map(|w| match w {
            WorldOp::PowerTopology(op) => op.clone(),
        })
        .collect();
    apply_power_topology_ops(world, &inner)
}

/// Applies a sequence of [`PowerTopologyOp`]s against `world`.
///
/// See module docs for semantics around pending-in-batch ref resolution
/// and best-effort per-op commit behavior.
pub fn apply_power_topology_ops(
    world: &mut WorldMut<'_>,
    ops: &[PowerTopologyOp],
) -> PowerTopologyApplyResult {
    let world_id = world.id();
    let mut result = PowerTopologyApplyResult::default();
    let mut pending = PendingTables::default();

    for (idx, op) in ops.iter().enumerate() {
        let op_index = idx as u32;
        let outcome = match op {
            PowerTopologyOp::AddPowerNode
            | PowerTopologyOp::RemovePowerNode { .. }
            | PowerTopologyOp::ConnectPowerNodes { .. }
            | PowerTopologyOp::DisconnectPowerNodes { .. }
            | PowerTopologyOp::AttachToPowerNode { .. }
            | PowerTopologyOp::DetachFromPower { .. } => {
                apply_power_node_op(world, op, op_index, world_id, &mut pending, &mut result)
            }
            PowerTopologyOp::AddPassiveGenerator { .. }
            | PowerTopologyOp::RemovePassiveGenerator { .. }
            | PowerTopologyOp::AttachPassiveGenerator { .. }
            | PowerTopologyOp::DetachPassiveGenerator { .. } => {
                apply_passive_generator_op(world, op, op_index, world_id, &mut pending, &mut result)
            }
            PowerTopologyOp::AddEnergyBuffer { .. }
            | PowerTopologyOp::RemoveEnergyBuffer { .. }
            | PowerTopologyOp::AttachEnergyBuffer { .. }
            | PowerTopologyOp::DetachEnergyBuffer { .. } => {
                apply_energy_buffer_op(world, op, op_index, world_id, &mut pending, &mut result)
            }
            PowerTopologyOp::AddPassiveConsumer { .. }
            | PowerTopologyOp::RemovePassiveConsumer { .. }
            | PowerTopologyOp::AttachPassiveConsumer { .. }
            | PowerTopologyOp::DetachPassiveConsumer { .. }
            | PowerTopologyOp::SetPassiveConsumerPower { .. } => {
                apply_passive_consumer_op(world, op, op_index, world_id, &mut pending, &mut result)
            }
            PowerTopologyOp::AddActivePowerBuffer { .. }
            | PowerTopologyOp::RemoveActivePowerBuffer { .. }
            | PowerTopologyOp::AttachActivePowerBuffer { .. }
            | PowerTopologyOp::DetachActivePowerBuffer { .. }
            | PowerTopologyOp::DrainActivePowerBuffer { .. } => apply_active_power_buffer_op(
                world,
                op,
                op_index,
                world_id,
                &mut pending,
                &mut result,
            ),
            PowerTopologyOp::AttachPowerBuffer { .. }
            | PowerTopologyOp::DetachPowerBuffer { .. } => {
                apply_segment_power_buffer_op(world, op, op_index, world_id, &pending)
            }
        };
        if let Err(kind) = outcome {
            result.op_failures.push((op_index, kind));
        }
    }

    // Every push into `result.affected_factories` above happens at a
    // site that already marks the factory dirty in its owning segment:
    // `sync_factory_network` folds the dirty mark in on every change
    // (covers attach/detach + disconnect splits), and
    // `sync_network_merge::remap_power_network` does the same for
    // absorbed-side factories on a connect/merge. The merged-side
    // factories on a connect with `merged_has_power` are woken (which
    // marks dirty); the !merged_has_power case has no observable state
    // change for surviving-side factories (satisfaction stays 0), so
    // they don't need a dirty bit. The result.affected_factories list
    // is consumer-only — feeds ListenHost's `sync_factory_caches_batch`
    // fan-out, which does not inspect the dirty bitmap.
    result
}

// ---------------------------------------------------------------------------
// Pending-in-batch ref resolvers
// ---------------------------------------------------------------------------
//
// Four of these are generated via `apply_resolver!` because their bodies
// differ only in the `IdRef` variant name and the error kind — sibling to
// the validator's `resolver_for_world_scoped_kind!` macro in
// `power_wire_validate.rs`. `resolve_node` stays hand-rolled because it
// synthesizes a `PowerNodeRef` (needs the request's `world_id`).

fn resolve_node(
    r: &PowerNodeIdRef,
    pending: &[Option<PowerNodeId>],
    op_index: u32,
    world_id: WorldId,
) -> Result<PowerNodeRef, WorldMutationErrorKind> {
    match *r {
        PowerNodeIdRef::External { node, .. } => Ok(node),
        PowerNodeIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
            Some(Some(local)) => Ok(PowerNodeRef::new(world_id, local)),
            _ => Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                op_index,
                kind: PowerIdKind::PowerNode,
            }),
        },
    }
}

macro_rules! apply_resolver {
    ($fn_name:ident, $ref_ty:ident, $id_ty:ty, $kind:expr) => {
        fn $fn_name(
            r: &$ref_ty,
            pending: &[Option<$id_ty>],
            op_index: u32,
        ) -> Result<$id_ty, WorldMutationErrorKind> {
            match *r {
                $ref_ty::External { id, .. } => Ok(id),
                $ref_ty::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok(id),
                    _ => Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: $kind,
                    }),
                },
            }
        }
    };
}

apply_resolver!(
    resolve_gen,
    PassiveGeneratorIdRef,
    PassiveGeneratorId,
    PowerIdKind::PassiveGenerator
);
apply_resolver!(
    resolve_buf,
    EnergyBufferIdRef,
    EnergyBufferId,
    PowerIdKind::EnergyBuffer
);
apply_resolver!(
    resolve_con,
    PassiveConsumerIdRef,
    PassiveConsumerId,
    PowerIdKind::PassiveConsumer
);
apply_resolver!(
    resolve_apb,
    ActivePowerBufferIdRef,
    ActivePowerBufferId,
    PowerIdKind::ActivePowerBuffer
);

// Remove arms need "is this a pending slot? if so, return its index so we
// can invalidate it after the remove succeeds" — the apply-resolvers above
// throw away `Option<usize>`. These sibling helpers keep it.

fn resolve_node_for_remove(
    r: &PowerNodeIdRef,
    pending: &[Option<PowerNodeId>],
    op_index: u32,
    world_id: WorldId,
) -> Result<(PowerNodeRef, Option<usize>), WorldMutationErrorKind> {
    match *r {
        PowerNodeIdRef::External { node, .. } => Ok((node, None)),
        PowerNodeIdRef::PendingInBatch(n) => match pending.get(n as usize).copied() {
            Some(Some(local)) => Ok((PowerNodeRef::new(world_id, local), Some(n as usize))),
            _ => Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                op_index,
                kind: PowerIdKind::PowerNode,
            }),
        },
    }
}

macro_rules! apply_remove_resolver {
    ($fn_name:ident, $ref_ty:ident, $id_ty:ty, $kind:expr) => {
        fn $fn_name(
            r: &$ref_ty,
            pending: &[Option<$id_ty>],
            op_index: u32,
        ) -> Result<($id_ty, Option<usize>), WorldMutationErrorKind> {
            match *r {
                $ref_ty::External { id, .. } => Ok((id, None)),
                $ref_ty::PendingInBatch(n) => match pending.get(n as usize).copied() {
                    Some(Some(id)) => Ok((id, Some(n as usize))),
                    _ => Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                        op_index,
                        kind: $kind,
                    }),
                },
            }
        }
    };
}

apply_remove_resolver!(
    resolve_gen_for_remove,
    PassiveGeneratorIdRef,
    PassiveGeneratorId,
    PowerIdKind::PassiveGenerator
);
apply_remove_resolver!(
    resolve_buf_for_remove,
    EnergyBufferIdRef,
    EnergyBufferId,
    PowerIdKind::EnergyBuffer
);
apply_remove_resolver!(
    resolve_con_for_remove,
    PassiveConsumerIdRef,
    PassiveConsumerId,
    PowerIdKind::PassiveConsumer
);
apply_remove_resolver!(
    resolve_apb_for_remove,
    ActivePowerBufferIdRef,
    ActivePowerBufferId,
    PowerIdKind::ActivePowerBuffer
);

fn apply_failed(op_index: u32, e: &dyn std::fmt::Debug) -> WorldMutationErrorKind {
    WorldMutationErrorKind::ApplyFailed {
        op_index,
        reason: format!("{e:?}"),
    }
}

// ---------------------------------------------------------------------------
// Per-kind dispatch helpers
// ---------------------------------------------------------------------------

fn apply_power_node_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &mut PendingTables,
    result: &mut PowerTopologyApplyResult,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AddPowerNode => {
            let local = world.add_power_node();
            let pending_index = pending.nodes.len() as u16;
            pending.nodes.push(Some(local));
            // `PowerNodeId` is monotonically allocated (see
            // `docs/claude/id-generation.md`) so no generation sidecar
            // exists; the third tuple element is always 0.
            result
                .id_mappings
                .power_nodes
                .push((pending_index, local, 0));
            Ok(())
        }
        PowerTopologyOp::RemovePowerNode { node } => {
            let (node_ref, pending_idx) =
                resolve_node_for_remove(node, &pending.nodes, op_index, world_id)?;
            // `world.remove_power_node` marks heir-rekey and split-off
            // factories dirty inline (via `remap_power_network`'s
            // `cache_tracking` arg and `sync_factory_network`'s
            // change-detection branch), so we don't surface them through
            // `affected_factories` here — the dirty bits are already set
            // in the owning segments' bitmaps.
            world
                .remove_power_node(node_ref)
                .map_err(|e| apply_failed(op_index, &e))?;
            // Invalidate the in-batch slot so a subsequent Pending(n) ref
            // surfaces UnresolvedPendingInBatch rather than resolving
            // against the freed (and possibly reused) slot.
            if let Some(n) = pending_idx {
                pending.nodes[n] = None;
            }
            Ok(())
        }
        PowerTopologyOp::ConnectPowerNodes { a, b } => {
            let a = resolve_node(a, &pending.nodes, op_index, world_id)?;
            let b = resolve_node(b, &pending.nodes, op_index, world_id)?;
            let conn = world
                .connect_power_nodes(a, b)
                .map_err(|e| apply_failed(op_index, &e))?;
            result.affected_factories.extend(conn.affected_factories);
            Ok(())
        }
        PowerTopologyOp::DisconnectPowerNodes { a, b } => {
            let a = resolve_node(a, &pending.nodes, op_index, world_id)?;
            let b = resolve_node(b, &pending.nodes, op_index, world_id)?;
            let disc = world
                .disconnect_power_nodes(a, b)
                .map_err(|e| apply_failed(op_index, &e))?;
            result.affected_factories.extend(disc.affected_factories);
            Ok(())
        }
        PowerTopologyOp::AttachToPowerNode { entity, node } => {
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_to_power_node(*entity, node)
                .map_err(|e| apply_failed(op_index, &e))?;
            let PoweredEntityId::Factory(f) = *entity;
            result.affected_factories.push(f);
            Ok(())
        }
        PowerTopologyOp::DetachFromPower { entity } => {
            world
                .detach_from_power(*entity)
                .map_err(|e| apply_failed(op_index, &e))?;
            let PoweredEntityId::Factory(f) = *entity;
            result.affected_factories.push(f);
            Ok(())
        }
        _ => unreachable!("apply_power_node_op dispatched with non-power-node op"),
    }
}

fn apply_passive_generator_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &mut PendingTables,
    result: &mut PowerTopologyApplyResult,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AddPassiveGenerator { output_per_tick } => {
            let id = world.add_passive_generator(*output_per_tick);
            let pending_index = pending.gens.len() as u16;
            pending.gens.push(Some(id));
            result
                .id_mappings
                .passive_generators
                .push((pending_index, id, 0));
            Ok(())
        }
        PowerTopologyOp::RemovePassiveGenerator { id } => {
            let (gen_id, pending_idx) = resolve_gen_for_remove(id, &pending.gens, op_index)?;
            world
                .remove_passive_generator(gen_id)
                .map_err(|e| apply_failed(op_index, &e))?;
            if let Some(n) = pending_idx {
                pending.gens[n] = None;
            }
            Ok(())
        }
        PowerTopologyOp::AttachPassiveGenerator { id, node } => {
            let id = resolve_gen(id, &pending.gens, op_index)?;
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_passive_generator(id, node)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DetachPassiveGenerator { id } => {
            let id = resolve_gen(id, &pending.gens, op_index)?;
            world
                .detach_passive_generator(id)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        _ => unreachable!("apply_passive_generator_op dispatched with non-generator op"),
    }
}

fn apply_energy_buffer_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &mut PendingTables,
    result: &mut PowerTopologyApplyResult,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AddEnergyBuffer { capacity } => {
            let id = world.add_energy_buffer(*capacity);
            let pending_index = pending.bufs.len() as u16;
            pending.bufs.push(Some(id));
            result
                .id_mappings
                .energy_buffers
                .push((pending_index, id, 0));
            Ok(())
        }
        PowerTopologyOp::RemoveEnergyBuffer { id } => {
            let (buf_id, pending_idx) = resolve_buf_for_remove(id, &pending.bufs, op_index)?;
            world
                .remove_energy_buffer(buf_id)
                .map_err(|e| apply_failed(op_index, &e))?;
            if let Some(n) = pending_idx {
                pending.bufs[n] = None;
            }
            Ok(())
        }
        PowerTopologyOp::AttachEnergyBuffer { id, node } => {
            let id = resolve_buf(id, &pending.bufs, op_index)?;
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_energy_buffer(id, node)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DetachEnergyBuffer { id } => {
            let id = resolve_buf(id, &pending.bufs, op_index)?;
            world
                .detach_energy_buffer(id)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        _ => unreachable!("apply_energy_buffer_op dispatched with non-buffer op"),
    }
}

fn apply_passive_consumer_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &mut PendingTables,
    result: &mut PowerTopologyApplyResult,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AddPassiveConsumer { power } => {
            let id = world.add_passive_consumer(*power);
            let pending_index = pending.cons.len() as u16;
            pending.cons.push(Some(id));
            result
                .id_mappings
                .passive_consumers
                .push((pending_index, id, 0));
            Ok(())
        }
        PowerTopologyOp::RemovePassiveConsumer { id } => {
            let (con_id, pending_idx) = resolve_con_for_remove(id, &pending.cons, op_index)?;
            world
                .remove_passive_consumer(con_id)
                .map_err(|e| apply_failed(op_index, &e))?;
            if let Some(n) = pending_idx {
                pending.cons[n] = None;
            }
            Ok(())
        }
        PowerTopologyOp::AttachPassiveConsumer { id, node } => {
            let id = resolve_con(id, &pending.cons, op_index)?;
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_passive_consumer(id, node)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DetachPassiveConsumer { id } => {
            let id = resolve_con(id, &pending.cons, op_index)?;
            world
                .detach_passive_consumer(id)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::SetPassiveConsumerPower { id, power } => {
            let id = resolve_con(id, &pending.cons, op_index)?;
            world
                .set_passive_consumer_power(id, *power)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        _ => unreachable!("apply_passive_consumer_op dispatched with non-consumer op"),
    }
}

fn apply_active_power_buffer_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &mut PendingTables,
    result: &mut PowerTopologyApplyResult,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AddActivePowerBuffer {
            capacity,
            charge_rate,
        } => {
            let id = world.add_active_power_buffer(*capacity, *charge_rate);
            let pending_index = pending.apbs.len() as u16;
            pending.apbs.push(Some(id));
            result
                .id_mappings
                .active_power_buffers
                .push((pending_index, id, 0));
            Ok(())
        }
        PowerTopologyOp::RemoveActivePowerBuffer { id } => {
            let (apb_id, pending_idx) = resolve_apb_for_remove(id, &pending.apbs, op_index)?;
            world
                .remove_active_power_buffer(apb_id)
                .map_err(|e| apply_failed(op_index, &e))?;
            if let Some(n) = pending_idx {
                pending.apbs[n] = None;
            }
            Ok(())
        }
        PowerTopologyOp::AttachActivePowerBuffer { id, node } => {
            let id = resolve_apb(id, &pending.apbs, op_index)?;
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_active_power_buffer(id, node)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DetachActivePowerBuffer { id } => {
            let id = resolve_apb(id, &pending.apbs, op_index)?;
            world
                .detach_active_power_buffer(id)
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DrainActivePowerBuffer { id, amount } => {
            let apb_id = resolve_apb(id, &pending.apbs, op_index)?;
            // Best-effort / infallible-at-apply: a turret's out-of-band drain
            // clamps to the buffer's current charge rather than failing, so
            // `DrainActivePowerBuffer` qualifies for the world-tier `Immediate`
            // apply-latency lane. It produces no `op_failures` entry and no
            // drained-amount result — a clamped or gated drain is silent; the
            // out-of-band consumer reconciles via its next `active_power_buffer_charge`
            // snapshot read, not the apply result.
            //
            // ABA gate: an `External` ref carries the generation the consumer
            // observed; `drain_active_power_buffer_checked` skips the debit if
            // the slot was removed and reused by a new buffer (generation
            // mismatch) — the world-tier analog of the station-generation
            // gate, applied here because `resolve_apb` resolves by index alone.
            // A `PendingInBatch` ref names a buffer added earlier in *this*
            // batch, so it has no stale-generation hazard.
            match id {
                ActivePowerBufferIdRef::External { generation, .. } => {
                    world.drain_active_power_buffer_checked(apb_id, *generation, *amount);
                }
                ActivePowerBufferIdRef::PendingInBatch(_) => {
                    world.drain_active_power_buffer_best_effort(apb_id, *amount);
                }
            }
            Ok(())
        }
        _ => unreachable!("apply_active_power_buffer_op dispatched with non-apb op"),
    }
}

/// Applies the segment-resident consumer-agnostic power-buffer attachment
/// ops (GH #191). The buffer ref is external-only (its lifecycle lives in
/// segment batches), so there is no pending table to consult; the node ref
/// resolves against this batch's `AddPowerNode`s like every other
/// attachment. The World methods gate the caller's generation claim at
/// apply (the op applies ticks after acceptance).
fn apply_segment_power_buffer_op(
    world: &mut WorldMut<'_>,
    op: &PowerTopologyOp,
    op_index: u32,
    world_id: WorldId,
    pending: &PendingTables,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        PowerTopologyOp::AttachPowerBuffer { buffer, node } => {
            let node = resolve_node(node, &pending.nodes, op_index, world_id)?;
            world
                .attach_power_buffer(
                    factory_types::PowerBufferRef::new(buffer.segment, buffer.buffer),
                    buffer.generation,
                    node,
                )
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        PowerTopologyOp::DetachPowerBuffer { buffer } => {
            world
                .detach_power_buffer(
                    factory_types::PowerBufferRef::new(buffer.segment, buffer.buffer),
                    buffer.generation,
                )
                .map_err(|e| apply_failed(op_index, &e))?;
            Ok(())
        }
        _ => unreachable!("apply_segment_power_buffer_op dispatched with non-segment-buffer op"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::Universe;
    use crate::world::power_wire_ops::PowerTopologyOp;

    #[test]
    fn remove_invalidates_pending_slot_for_power_node() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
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
                WorldMutationErrorKind::UnresolvedPendingInBatch {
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
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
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
                node: PowerNodeIdRef::External {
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
            WorldMutationErrorKind::UnresolvedPendingInBatch {
                kind: PowerIdKind::PassiveGenerator,
                ..
            },
        ));
    }
}
