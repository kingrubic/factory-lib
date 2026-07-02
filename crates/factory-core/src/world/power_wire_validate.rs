//! Pre-submission validator for [`PowerTopologyOp`] batches.
//!
//! Runs on the client side before a request is put on the wire, so
//! obvious errors (cross-world refs, stale generations, contradictory
//! in-batch ops) never hit the server. The server itself does not run
//! this — the wire protocol is best-effort per-op, so any failure that
//! slips past the client-side check surfaces at apply time via
//! [`WorldMutationErrorKind::ApplyFailed`] in the broadcast
//! `AppliedWorldMutation::op_failures`. Upper layers that want
//! all-or-nothing submission must run this validator locally and treat
//! any non-empty `op_failures` on the applied response as a full-batch
//! failure themselves.
//!
//! # Coverage
//!
//! The validator catches the failure classes that would otherwise leak
//! partial state under apply:
//!
//! - **Cross-world refs**: every `*IdRef::External` naming an entity in
//!   a world other than the request's `world_id`.
//! - **Entity cross-world**: `AttachToPowerNode` / `DetachFromPower`
//!   with an entity whose segment is not owned by the request's world.
//! - **Unresolved pending-in-batch**: `PendingInBatch(n)` past the
//!   number of preceding creation ops of that kind, or pointing at a
//!   slot that was invalidated by an in-batch `Remove*`.
//! - **Stale refs / wire-ABA**: `Existing { id, generation }` whose
//!   claimed generation does not match the server's per-slot sidecar
//!   (for `PowerNetwork`, `PassiveGenerator`, `EnergyBuffer`,
//!   `PassiveConsumer`, `ActivePowerBuffer` — each has a real sidecar).
//!   `PowerNodeId` uses a monotonic counter, so stale-node refs surface
//!   as `NotFound` at existence check time (see
//!   [`docs/claude/id-generation.md`](../../../../../docs/claude/id-generation.md)
//!   for the rationale).
//! - **Existence**: every `Existing` ref whose id is not currently live
//!   (removed before the request arrived, or name slot out of range).
//!
//! # Structural-precondition projection
//!
//! The validator also catches structural failures that evolve through
//! the batch — things that only become errors when the batch is
//! examined as a whole. Examples:
//!
//! - `[Connect(a, b), Connect(a, b)]` → second is [`WorldMutationErrorKind::InvalidOperation`]
//!   because the first already added the edge.
//! - `[AttachToPowerNode(e, n1), AttachToPowerNode(e, n2)]` → second
//!   fails the same way (entity already attached).
//! - Similar "double-attach" and "double-detach" coverage for passive
//!   generators, energy buffers, passive consumers, and active power
//!   buffers.
//!
//! Entity attachment *is* seeded from live world state via
//! `network_for_entity`, so an `AttachToPowerNode` on an already-
//! attached entity is rejected at ingress even without any in-batch
//! detach first. Connect/Disconnect edge projection is batch-local
//! only — the core graph has no public direct-edge query today, so
//! the live-world seed is deferred. Live-world structural failures
//! (`Connect(a, b)` where the edge already exists pre-batch) still
//! surface at apply time via `ApplyFailed` entries in the per-op
//! failure list.

use std::collections::HashMap;

use crate::world::power_wire_ops::{
    ActivePowerBufferIdRef, EnergyBufferIdRef, PassiveConsumerIdRef, PassiveGeneratorIdRef,
    PowerIdKind, PowerNodeIdRef, PowerTopologyOp, WorldMutationErrorKind, WorldOp,
};
use crate::world::ref_validation::StaleRefError;
use crate::world::view::WorldRef;
use factory_types::{
    ActivePowerBufferId, EnergyBufferId, PassiveConsumerId, PassiveGeneratorId, PowerBufferRef,
    PowerNodeId, PoweredEntityId, WorldId,
};

/// Validates a slice of world-tier wire ops against `world`. Thin
/// wrapper over [`validate_power_topology_ops`] that unwraps each
/// [`WorldOp::PowerTopology`] envelope. Future world-scoped variants
/// land here.
pub fn validate_world_ops(
    world: &WorldRef<'_>,
    ops: &[WorldOp],
) -> Result<(), (u32, WorldMutationErrorKind)> {
    let inner: Vec<PowerTopologyOp> = ops
        .iter()
        .map(|w| match w {
            WorldOp::PowerTopology(op) => op.clone(),
        })
        .collect();
    validate_power_topology_ops(world, &inner)
}

/// Walks a [`PowerTopologyOp`] batch against the read-only world state
/// and returns the first failure found, or `Ok(())` if the whole batch
/// would apply cleanly.
///
/// See module docs for the specific checks performed.
pub fn validate_power_topology_ops(
    world: &WorldRef<'_>,
    ops: &[PowerTopologyOp],
) -> Result<(), (u32, WorldMutationErrorKind)> {
    let world_id = world.id();
    let universe = world.universe();
    let mut state = ProjectedState::default();

    for (idx, op) in ops.iter().enumerate() {
        let op_index = idx as u32;
        validate_op(universe, world, world_id, op_index, op, &mut state)
            .map_err(|kind| (op_index, kind))?;
    }
    Ok(())
}

/// Projected batch state: tracks creations (as `Option<Id>` slots) and
/// removals so `PendingInBatch` resolution matches the apply executor
/// exactly, including C1 (remove-in-batch invalidation). Also tracks
/// in-batch structural state (direct-edge set, per-entity attachment)
/// so batch-internal contradictions fail at ingress instead of apply.
#[derive(Default)]
struct ProjectedState {
    pending_nodes: Vec<Option<PowerNodeId>>,
    pending_gens: Vec<Option<PassiveGeneratorId>>,
    pending_bufs: Vec<Option<EnergyBufferId>>,
    pending_cons: Vec<Option<PassiveConsumerId>>,
    pending_apbs: Vec<Option<ActivePowerBufferId>>,

    // Track in-batch removals of `Existing` refs too — so a later op
    // referencing the removed id surfaces as a projected-state failure
    // rather than falling through to apply-time.
    removed_nodes: HashMap<PowerNodeId, ()>,
    removed_gens: HashMap<PassiveGeneratorId, ()>,
    removed_bufs: HashMap<EnergyBufferId, ()>,
    removed_cons: HashMap<PassiveConsumerId, ()>,
    removed_apbs: HashMap<ActivePowerBufferId, ()>,

    // Direct edges touched by `ConnectPowerNodes`/`DisconnectPowerNodes`
    // earlier in the batch, normalized so `(a, b)` and `(b, a)` collide.
    // Value = currently-connected-after-our-ops. Absence = untouched by
    // this batch (live-world state wins at apply time).
    in_batch_edge_state: HashMap<(ProjectedNode, ProjectedNode), bool>,

    // Per-entity attachment state. Entries created lazily when an op
    // touches the entity; live-world state is seeded via
    // `network_for_entity` for `Existing` refs.
    entity_attach: HashMap<PoweredEntityId, AttachState>,

    // Same shape for the four power-entity kinds that have their own
    // attach/detach wire ops. Batch-local only — the core arrays don't
    // expose a public "is attached?" query today, so `Existing` refs
    // touched exactly once are assumed detached (first-attach is never
    // an in-batch error; second is).
    gen_attach: HashMap<ProjectedEntity<PassiveGeneratorId>, AttachState>,
    buf_attach: HashMap<ProjectedEntity<EnergyBufferId>, AttachState>,
    con_attach: HashMap<ProjectedEntity<PassiveConsumerId>, AttachState>,
    apb_attach: HashMap<ProjectedEntity<ActivePowerBufferId>, AttachState>,
    // Segment-resident consumer-agnostic power buffers (GH #191):
    // external-only refs (their lifecycle lives in segment batches), so
    // keyed by the cross-segment ref directly.
    seg_pb_attach: HashMap<PowerBufferRef, AttachState>,
}

impl ProjectedNode {
    fn from_resolved(pending_idx: Option<usize>, local: PowerNodeId) -> Self {
        match pending_idx {
            Some(slot) => Self::InBatch(slot),
            None => Self::Existing(local),
        }
    }
}

impl<Id: Copy + Eq + std::hash::Hash> ProjectedEntity<Id> {
    fn from_resolved(pending_idx: Option<usize>, id: Id) -> Self {
        match pending_idx {
            Some(slot) => Self::InBatch(slot),
            None => Self::Existing(id),
        }
    }
}

/// Batch-local identity for a power node: either a stable `PowerNodeId`
/// from an `Existing` ref, or the pending-slot index from a
/// `PendingInBatch`. Keeping them in separate variants avoids collisions
/// between real ids and the sentinel ids we stuff into `pending_nodes`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ProjectedNode {
    Existing(PowerNodeId),
    InBatch(usize),
}

/// Same shape as `ProjectedNode` for the four power-entity kinds that
/// have their own attach/detach ops.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ProjectedEntity<Id: Copy + Eq + std::hash::Hash> {
    Existing(Id),
    InBatch(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AttachState {
    Attached,
    Detached,
}

/// Normalize an edge pair so `(a, b)` and `(b, a)` collide in the set.
fn edge_key(a: ProjectedNode, b: ProjectedNode) -> (ProjectedNode, ProjectedNode) {
    if a <= b { (a, b) } else { (b, a) }
}

/// Current in-batch attachment state for a `PoweredEntityId`, seeded
/// from live world if the batch hasn't touched it yet.
fn entity_attach_status(
    state: &ProjectedState,
    world: &WorldRef<'_>,
    entity: PoweredEntityId,
) -> AttachState {
    if let Some(&s) = state.entity_attach.get(&entity) {
        return s;
    }
    if world.network_for_entity(entity).is_some() {
        AttachState::Attached
    } else {
        AttachState::Detached
    }
}

fn validate_op(
    universe: &crate::world::Universe,
    world: &WorldRef<'_>,
    world_id: WorldId,
    op_index: u32,
    op: &PowerTopologyOp,
    state: &mut ProjectedState,
) -> Result<(), WorldMutationErrorKind> {
    match op {
        // ---------- Power node lifecycle ----------
        PowerTopologyOp::AddPowerNode => {
            // Allocated at apply time; we mirror with a placeholder so
            // downstream `PendingInBatch(n)` refs resolve to "this
            // batch will create it" even though we don't know the id.
            // Representing the placeholder as `Some(PowerNodeId(0))`
            // would be misleading — use a sentinel `None` slot and
            // reserve a fresh "unknown but live" marker in the pending
            // table. Since we only need bounds checking + "was it
            // removed?", a fresh sentinel is sufficient.
            state.pending_nodes.push(Some(PowerNodeId(op_index)));
            Ok(())
        }
        PowerTopologyOp::RemovePowerNode { node } => {
            let (id, pending_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_node_exists(world, id, op_index, pending_idx)?;
            if let Some(n) = pending_idx {
                state.pending_nodes[n] = None;
            } else {
                state.removed_nodes.insert(id.local, ());
            }
            Ok(())
        }
        PowerTopologyOp::ConnectPowerNodes { a, b } => {
            let (a_ref, a_idx) = resolve_node_with_index(world_id, a, state, op_index)?;
            let (b_ref, b_idx) = resolve_node_with_index(world_id, b, state, op_index)?;
            check_node_exists(world, a_ref, op_index, a_idx)?;
            check_node_exists(world, b_ref, op_index, b_idx)?;
            let key = edge_key(
                ProjectedNode::from_resolved(a_idx, a_ref.local),
                ProjectedNode::from_resolved(b_idx, b_ref.local),
            );
            if let Some(&true) = state.in_batch_edge_state.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "nodes already connected earlier in this batch".to_string(),
                });
            }
            state.in_batch_edge_state.insert(key, true);
            Ok(())
        }
        PowerTopologyOp::DisconnectPowerNodes { a, b } => {
            let (a_ref, a_idx) = resolve_node_with_index(world_id, a, state, op_index)?;
            let (b_ref, b_idx) = resolve_node_with_index(world_id, b, state, op_index)?;
            check_node_exists(world, a_ref, op_index, a_idx)?;
            check_node_exists(world, b_ref, op_index, b_idx)?;
            let key = edge_key(
                ProjectedNode::from_resolved(a_idx, a_ref.local),
                ProjectedNode::from_resolved(b_idx, b_ref.local),
            );
            if let Some(&false) = state.in_batch_edge_state.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "nodes already disconnected earlier in this batch".to_string(),
                });
            }
            state.in_batch_edge_state.insert(key, false);
            Ok(())
        }
        PowerTopologyOp::AttachToPowerNode { entity, node } => {
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            check_entity_world(universe, world_id, *entity, op_index)?;
            if let AttachState::Attached = entity_attach_status(state, world, *entity) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "entity already attached to a power node".to_string(),
                });
            }
            state.entity_attach.insert(*entity, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachFromPower { entity } => {
            check_entity_world(universe, world_id, *entity, op_index)?;
            if let AttachState::Detached = entity_attach_status(state, world, *entity) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "entity not attached to any power node".to_string(),
                });
            }
            state.entity_attach.insert(*entity, AttachState::Detached);
            Ok(())
        }

        // ---------- Passive generator ----------
        PowerTopologyOp::AddPassiveGenerator { .. } => {
            state.pending_gens.push(Some(PassiveGeneratorId::new(0)));
            Ok(())
        }
        PowerTopologyOp::RemovePassiveGenerator { id } => {
            let (real_id, pending_idx) = resolve_gen(id, state, op_index)?;
            check_gen_exists(universe, world_id, real_id, id, op_index, state)?;
            if let Some(n) = pending_idx {
                state.pending_gens[n] = None;
            } else {
                state.removed_gens.insert(real_id, ());
            }
            Ok(())
        }
        PowerTopologyOp::AttachPassiveGenerator { id, node } => {
            let (real_id, gen_idx) = resolve_gen(id, state, op_index)?;
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_gen_exists(universe, world_id, real_id, id, op_index, state)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            let key = ProjectedEntity::from_resolved(gen_idx, real_id);
            if let Some(AttachState::Attached) = state.gen_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "passive generator already attached earlier in this batch".to_string(),
                });
            }
            state.gen_attach.insert(key, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachPassiveGenerator { id } => {
            let (real_id, gen_idx) = resolve_gen(id, state, op_index)?;
            check_gen_exists(universe, world_id, real_id, id, op_index, state)?;
            let key = ProjectedEntity::from_resolved(gen_idx, real_id);
            if let Some(AttachState::Detached) = state.gen_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "passive generator already detached earlier in this batch".to_string(),
                });
            }
            state.gen_attach.insert(key, AttachState::Detached);
            Ok(())
        }

        // ---------- Energy buffer ----------
        PowerTopologyOp::AddEnergyBuffer { .. } => {
            state.pending_bufs.push(Some(EnergyBufferId::new(0)));
            Ok(())
        }
        PowerTopologyOp::RemoveEnergyBuffer { id } => {
            let (real_id, pending_idx) = resolve_buf(id, state, op_index)?;
            check_buf_exists(universe, world_id, real_id, id, op_index, state)?;
            if let Some(n) = pending_idx {
                state.pending_bufs[n] = None;
            } else {
                state.removed_bufs.insert(real_id, ());
            }
            Ok(())
        }
        PowerTopologyOp::AttachEnergyBuffer { id, node } => {
            let (real_id, buf_idx) = resolve_buf(id, state, op_index)?;
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_buf_exists(universe, world_id, real_id, id, op_index, state)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            let key = ProjectedEntity::from_resolved(buf_idx, real_id);
            if let Some(AttachState::Attached) = state.buf_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "energy buffer already attached earlier in this batch".to_string(),
                });
            }
            state.buf_attach.insert(key, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachEnergyBuffer { id } => {
            let (real_id, buf_idx) = resolve_buf(id, state, op_index)?;
            check_buf_exists(universe, world_id, real_id, id, op_index, state)?;
            let key = ProjectedEntity::from_resolved(buf_idx, real_id);
            if let Some(AttachState::Detached) = state.buf_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "energy buffer already detached earlier in this batch".to_string(),
                });
            }
            state.buf_attach.insert(key, AttachState::Detached);
            Ok(())
        }

        // ---------- Passive consumer ----------
        PowerTopologyOp::AddPassiveConsumer { .. } => {
            state.pending_cons.push(Some(PassiveConsumerId::new(0)));
            Ok(())
        }
        PowerTopologyOp::RemovePassiveConsumer { id } => {
            let (real_id, pending_idx) = resolve_con(id, state, op_index)?;
            check_con_exists(universe, world_id, real_id, id, op_index, state)?;
            if let Some(n) = pending_idx {
                state.pending_cons[n] = None;
            } else {
                state.removed_cons.insert(real_id, ());
            }
            Ok(())
        }
        PowerTopologyOp::AttachPassiveConsumer { id, node } => {
            let (real_id, con_idx) = resolve_con(id, state, op_index)?;
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_con_exists(universe, world_id, real_id, id, op_index, state)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            let key = ProjectedEntity::from_resolved(con_idx, real_id);
            if let Some(AttachState::Attached) = state.con_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "passive consumer already attached earlier in this batch".to_string(),
                });
            }
            state.con_attach.insert(key, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachPassiveConsumer { id } => {
            let (real_id, con_idx) = resolve_con(id, state, op_index)?;
            check_con_exists(universe, world_id, real_id, id, op_index, state)?;
            let key = ProjectedEntity::from_resolved(con_idx, real_id);
            if let Some(AttachState::Detached) = state.con_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "passive consumer already detached earlier in this batch".to_string(),
                });
            }
            state.con_attach.insert(key, AttachState::Detached);
            Ok(())
        }
        PowerTopologyOp::SetPassiveConsumerPower { id, .. } => {
            let (real_id, _) = resolve_con(id, state, op_index)?;
            check_con_exists(universe, world_id, real_id, id, op_index, state)?;
            Ok(())
        }

        // ---------- Active power buffer ----------
        PowerTopologyOp::AddActivePowerBuffer { .. } => {
            state.pending_apbs.push(Some(ActivePowerBufferId::new(0)));
            Ok(())
        }
        PowerTopologyOp::RemoveActivePowerBuffer { id } => {
            let (real_id, pending_idx) = resolve_apb(id, state, op_index)?;
            check_apb_exists(universe, world_id, real_id, id, op_index, state)?;
            if let Some(n) = pending_idx {
                state.pending_apbs[n] = None;
            } else {
                state.removed_apbs.insert(real_id, ());
            }
            Ok(())
        }
        PowerTopologyOp::AttachActivePowerBuffer { id, node } => {
            let (real_id, apb_idx) = resolve_apb(id, state, op_index)?;
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_apb_exists(universe, world_id, real_id, id, op_index, state)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            let key = ProjectedEntity::from_resolved(apb_idx, real_id);
            if let Some(AttachState::Attached) = state.apb_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "active power buffer already attached earlier in this batch"
                        .to_string(),
                });
            }
            state.apb_attach.insert(key, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachActivePowerBuffer { id } => {
            let (real_id, apb_idx) = resolve_apb(id, state, op_index)?;
            check_apb_exists(universe, world_id, real_id, id, op_index, state)?;
            let key = ProjectedEntity::from_resolved(apb_idx, real_id);
            if let Some(AttachState::Detached) = state.apb_attach.get(&key) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "active power buffer already detached earlier in this batch"
                        .to_string(),
                });
            }
            state.apb_attach.insert(key, AttachState::Detached);
            Ok(())
        }
        PowerTopologyOp::DrainActivePowerBuffer { id, .. } => {
            let (real_id, _) = resolve_apb(id, state, op_index)?;
            check_apb_exists(universe, world_id, real_id, id, op_index, state)?;
            Ok(())
        }

        // ---------- Segment-resident consumer-agnostic power buffer ----------
        PowerTopologyOp::AttachPowerBuffer { buffer, node } => {
            let r = PowerBufferRef::new(buffer.segment, buffer.buffer);
            universe
                .validate_power_buffer_ref(r, buffer.generation)
                .map_err(|_| WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "segment power buffer ref is stale or unknown".to_string(),
                })?;
            let (node_ref, node_idx) = resolve_node_with_index(world_id, node, state, op_index)?;
            check_node_exists(world, node_ref, op_index, node_idx)?;
            if let Some(AttachState::Attached) = state.seg_pb_attach.get(&r) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "segment power buffer already attached earlier in this batch"
                        .to_string(),
                });
            }
            state.seg_pb_attach.insert(r, AttachState::Attached);
            Ok(())
        }
        PowerTopologyOp::DetachPowerBuffer { buffer } => {
            let r = PowerBufferRef::new(buffer.segment, buffer.buffer);
            universe
                .validate_power_buffer_ref(r, buffer.generation)
                .map_err(|_| WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "segment power buffer ref is stale or unknown".to_string(),
                })?;
            if let Some(AttachState::Detached) = state.seg_pb_attach.get(&r) {
                return Err(WorldMutationErrorKind::InvalidOperation {
                    op_index,
                    reason: "segment power buffer already detached earlier in this batch"
                        .to_string(),
                });
            }
            state.seg_pb_attach.insert(r, AttachState::Detached);
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Ref resolution
// ---------------------------------------------------------------------------

fn resolve_node_with_index(
    world_id: WorldId,
    r: &PowerNodeIdRef,
    state: &ProjectedState,
    op_index: u32,
) -> Result<(factory_types::PowerNodeRef, Option<usize>), WorldMutationErrorKind> {
    match *r {
        PowerNodeIdRef::External { node, .. } => {
            if node.world != world_id {
                return Err(WorldMutationErrorKind::CrossWorld {
                    op_index,
                    ref_world: node.world,
                    request_world: world_id,
                });
            }
            if state.removed_nodes.contains_key(&node.local) {
                return Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                    op_index,
                    kind: PowerIdKind::PowerNode,
                });
            }
            Ok((node, None))
        }
        PowerNodeIdRef::PendingInBatch(n) => match state.pending_nodes.get(n as usize).copied() {
            Some(Some(local)) => Ok((
                factory_types::PowerNodeRef::new(world_id, local),
                Some(n as usize),
            )),
            _ => Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                op_index,
                kind: PowerIdKind::PowerNode,
            }),
        },
    }
}

macro_rules! resolver_for_world_scoped_kind {
    ($fn_name:ident, $ref_ty:ident, $id_ty:ty, $kind:expr, $pending_field:ident, $removed_field:ident) => {
        fn $fn_name(
            r: &$ref_ty,
            state: &ProjectedState,
            op_index: u32,
        ) -> Result<($id_ty, Option<usize>), WorldMutationErrorKind> {
            match *r {
                $ref_ty::External { id, .. } => {
                    if state.$removed_field.contains_key(&id) {
                        return Err(WorldMutationErrorKind::UnresolvedPendingInBatch {
                            op_index,
                            kind: $kind,
                        });
                    }
                    Ok((id, None))
                }
                $ref_ty::PendingInBatch(n) => match state.$pending_field.get(n as usize).copied() {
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

resolver_for_world_scoped_kind!(
    resolve_gen,
    PassiveGeneratorIdRef,
    PassiveGeneratorId,
    PowerIdKind::PassiveGenerator,
    pending_gens,
    removed_gens
);
resolver_for_world_scoped_kind!(
    resolve_buf,
    EnergyBufferIdRef,
    EnergyBufferId,
    PowerIdKind::EnergyBuffer,
    pending_bufs,
    removed_bufs
);
resolver_for_world_scoped_kind!(
    resolve_con,
    PassiveConsumerIdRef,
    PassiveConsumerId,
    PowerIdKind::PassiveConsumer,
    pending_cons,
    removed_cons
);
resolver_for_world_scoped_kind!(
    resolve_apb,
    ActivePowerBufferIdRef,
    ActivePowerBufferId,
    PowerIdKind::ActivePowerBuffer,
    pending_apbs,
    removed_apbs
);

// ---------------------------------------------------------------------------
// Existence / generation checks
// ---------------------------------------------------------------------------

/// `PowerNodeId` is allocated via a monotonic counter in `PowerNodeGraph`,
/// so stale refs surface as "not in `PowerNodeGraph.nodes`". No
/// generation sidecar exists for nodes by design (see
/// `id-generation.md`): an out-of-range or freed id produces
/// `WorldMutationErrorKind::StaleReference { actual_gen: None }`.
///
/// Pending-in-batch refs skip the existence check — the node only
/// materializes at apply time, and `resolve_node_with_index` has
/// already verified the pending slot is populated.
fn check_node_exists(
    world: &WorldRef<'_>,
    node: factory_types::PowerNodeRef,
    op_index: u32,
    pending_idx: Option<usize>,
) -> Result<(), WorldMutationErrorKind> {
    if pending_idx.is_some() {
        return Ok(());
    }
    if world.network_for_node(node).is_none() {
        return Err(WorldMutationErrorKind::StaleReference {
            op_index,
            kind: PowerIdKind::PowerNode,
            claimed_gen: 0,
            actual_gen: None,
        });
    }
    Ok(())
}

fn check_gen_exists(
    universe: &crate::world::Universe,
    world_id: WorldId,
    id: PassiveGeneratorId,
    r: &PassiveGeneratorIdRef,
    op_index: u32,
    _state: &ProjectedState,
) -> Result<(), WorldMutationErrorKind> {
    match *r {
        PassiveGeneratorIdRef::PendingInBatch(_) => Ok(()),
        PassiveGeneratorIdRef::External {
            generation: claimed,
            ..
        } => match universe.validate_passive_generator_ref(world_id, id, claimed) {
            Ok(_) => Ok(()),
            Err(e) => Err(stale_ref_kind(PowerIdKind::PassiveGenerator, op_index, &e)),
        },
    }
}

fn check_buf_exists(
    universe: &crate::world::Universe,
    world_id: WorldId,
    id: EnergyBufferId,
    r: &EnergyBufferIdRef,
    op_index: u32,
    _state: &ProjectedState,
) -> Result<(), WorldMutationErrorKind> {
    match *r {
        EnergyBufferIdRef::PendingInBatch(_) => Ok(()),
        EnergyBufferIdRef::External {
            generation: claimed,
            ..
        } => match universe.validate_energy_buffer_ref(world_id, id, claimed) {
            Ok(_) => Ok(()),
            Err(e) => Err(stale_ref_kind(PowerIdKind::EnergyBuffer, op_index, &e)),
        },
    }
}

fn check_con_exists(
    universe: &crate::world::Universe,
    world_id: WorldId,
    id: PassiveConsumerId,
    r: &PassiveConsumerIdRef,
    op_index: u32,
    _state: &ProjectedState,
) -> Result<(), WorldMutationErrorKind> {
    match *r {
        PassiveConsumerIdRef::PendingInBatch(_) => Ok(()),
        PassiveConsumerIdRef::External {
            generation: claimed,
            ..
        } => match universe.validate_passive_consumer_ref(world_id, id, claimed) {
            Ok(_) => Ok(()),
            Err(e) => Err(stale_ref_kind(PowerIdKind::PassiveConsumer, op_index, &e)),
        },
    }
}

fn check_apb_exists(
    universe: &crate::world::Universe,
    world_id: WorldId,
    id: ActivePowerBufferId,
    r: &ActivePowerBufferIdRef,
    op_index: u32,
    _state: &ProjectedState,
) -> Result<(), WorldMutationErrorKind> {
    match *r {
        ActivePowerBufferIdRef::PendingInBatch(_) => Ok(()),
        ActivePowerBufferIdRef::External {
            generation: claimed,
            ..
        } => match universe.validate_active_power_buffer_ref(world_id, id, claimed) {
            Ok(_) => Ok(()),
            Err(e) => Err(stale_ref_kind(PowerIdKind::ActivePowerBuffer, op_index, &e)),
        },
    }
}

fn check_entity_world(
    universe: &crate::world::Universe,
    world_id: WorldId,
    entity: PoweredEntityId,
    op_index: u32,
) -> Result<(), WorldMutationErrorKind> {
    let PoweredEntityId::Factory(factory) = entity;
    match universe.world_for_segment(factory.segment) {
        Some(w) if w == world_id => Ok(()),
        Some(_) | None => Err(WorldMutationErrorKind::EntityCrossWorld {
            op_index,
            segment: factory.segment,
            request_world: world_id,
        }),
    }
}

fn stale_ref_kind<R: std::fmt::Debug>(
    kind: PowerIdKind,
    op_index: u32,
    e: &StaleRefError<R>,
) -> WorldMutationErrorKind {
    match *e {
        StaleRefError::Mismatch {
            claimed_generation,
            current_generation,
            ..
        } => WorldMutationErrorKind::StaleReference {
            op_index,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: Some(current_generation),
        },
        StaleRefError::NotFound {
            claimed_generation, ..
        } => WorldMutationErrorKind::StaleReference {
            op_index,
            kind,
            claimed_gen: claimed_generation,
            actual_gen: None,
        },
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::Universe;
    use factory_spatial::WorldCoords;
    use factory_types::{FactoryId, FactoryRef, PowerNodeRef};

    fn fresh_universe_with_two_worlds() -> (Universe, WorldId, WorldId) {
        let mut universe = Universe::new();
        let world_a = universe.add_world(factory_spatial::WorldCoords::default());
        let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
        (universe, world_a, world_b)
    }

    #[test]
    fn cross_world_connect_rejects() {
        let (mut universe, world_a, world_b) = fresh_universe_with_two_worlds();
        let node_a_local = universe.world_mut(world_a).unwrap().add_power_node();
        let node_b_local = universe.world_mut(world_b).unwrap().add_power_node();
        let world = universe.world(world_a).unwrap();

        let ops = vec![PowerTopologyOp::ConnectPowerNodes {
            a: PowerNodeIdRef::External {
                node: PowerNodeRef::new(world_a, node_a_local),
                generation: 0,
            },
            b: PowerNodeIdRef::External {
                node: PowerNodeRef::new(world_b, node_b_local),
                generation: 0,
            },
        }];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::CrossWorld {
                ref_world,
                request_world,
                ..
            } if ref_world == world_b && request_world == world_a,
        ));
    }

    #[test]
    fn unresolved_pending_node_rejects() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        // Attach to a node that's never added.
        let ops = vec![PowerTopologyOp::ConnectPowerNodes {
            a: PowerNodeIdRef::PendingInBatch(0),
            b: PowerNodeIdRef::PendingInBatch(1),
        }];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::UnresolvedPendingInBatch {
                kind: PowerIdKind::PowerNode,
                ..
            },
        ));
    }

    #[test]
    fn in_batch_remove_invalidates_pending_node() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        // [Add, Remove(Pending(0)), Connect(Pending(0), Pending(0))]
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

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 2);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::UnresolvedPendingInBatch {
                kind: PowerIdKind::PowerNode,
                ..
            },
        ));
    }

    #[test]
    fn entity_cross_world_rejects() {
        let (mut universe, world_a, world_b) = fresh_universe_with_two_worlds();
        // Add a segment under world_b, build a FactoryRef pointing at it.
        let segment =
            crate::utils::builders::SegmentBuilder::new().build_for_world(&universe, world_b);
        let seg_b = universe.add_segment(world_b, segment).unwrap();
        let node_a_local = universe.world_mut(world_a).unwrap().add_power_node();
        let world = universe.world(world_a).unwrap();

        // Try to attach a world_b factory to a world_a node via a request
        // targeted at world_a. Validator must catch the entity's
        // cross-world segment.
        let ops = vec![PowerTopologyOp::AttachToPowerNode {
            entity: PoweredEntityId::Factory(FactoryRef::new(seg_b, FactoryId::new(0))),
            node: PowerNodeIdRef::External {
                node: PowerNodeRef::new(world_a, node_a_local),
                generation: 0,
            },
        }];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::EntityCrossWorld {
                segment,
                request_world,
                ..
            } if segment == seg_b && request_world == world_a,
        ));
    }

    #[test]
    fn stale_passive_generator_rejects() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let gen_id = universe
            .world_mut(world_id)
            .unwrap()
            .add_passive_generator(1000);
        // Remove and re-add to bump the sidecar.
        universe
            .world_mut(world_id)
            .unwrap()
            .remove_passive_generator(gen_id)
            .unwrap();
        let _reused = universe
            .world_mut(world_id)
            .unwrap()
            .add_passive_generator(2000);

        let world = universe.world(world_id).unwrap();
        // Client still holds generation=0 for the first allocation.
        let ops = vec![PowerTopologyOp::DetachPassiveGenerator {
            id: PassiveGeneratorIdRef::External {
                id: gen_id,
                generation: 0,
            },
        }];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::StaleReference {
                kind: PowerIdKind::PassiveGenerator,
                claimed_gen: 0,
                ..
            },
        ));
    }

    #[test]
    fn stale_node_existence_rejects() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let node_local = universe.world_mut(world_id).unwrap().add_power_node();
        let node = PowerNodeRef::new(world_id, node_local);
        universe
            .world_mut(world_id)
            .unwrap()
            .remove_power_node(node)
            .unwrap();

        let world = universe.world(world_id).unwrap();
        let ops = vec![PowerTopologyOp::RemovePowerNode {
            node: PowerNodeIdRef::External {
                node,
                generation: 0,
            },
        }];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::StaleReference {
                kind: PowerIdKind::PowerNode,
                actual_gen: None,
                ..
            },
        ));
    }

    #[test]
    fn valid_batch_passes() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 1000,
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::PendingInBatch(0),
            },
        ];

        validate_power_topology_ops(&world, &ops).unwrap();
    }

    #[test]
    fn valid_creation_chain_passes() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ];
        validate_power_topology_ops(&world, &ops).unwrap();
    }

    // ---------- Structural-projection tests ----------

    #[test]
    fn in_batch_duplicate_connect_rejects_at_ingress() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        // `[Add, Add, Connect(0, 1), Connect(0, 1)]` — second Connect is an
        // in-batch duplicate. Must be rejected at ingress; if the
        // structural projection misses it, it falls through to
        // apply-time as `ApplyFailed(AlreadyConnected)`.
        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 3);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }

    #[test]
    fn in_batch_connect_reverse_order_also_collides() {
        // Normalization: `Connect(a, b)` then `Connect(b, a)` still fires.
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(1),
                b: PowerNodeIdRef::PendingInBatch(0),
            },
        ];

        assert!(matches!(
            validate_power_topology_ops(&world, &ops).unwrap_err().1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }

    #[test]
    fn in_batch_double_disconnect_rejects_at_ingress() {
        // `[Add, Add, Connect, Disconnect, Disconnect]` — second disconnect
        // is an in-batch contradiction.
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::DisconnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::DisconnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 4);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }

    #[test]
    fn connect_disconnect_reconnect_is_fine() {
        // Full cycle: ensures the edge-state map doesn't get "stuck" after
        // a disconnect.
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::DisconnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
            PowerTopologyOp::ConnectPowerNodes {
                a: PowerNodeIdRef::PendingInBatch(0),
                b: PowerNodeIdRef::PendingInBatch(1),
            },
        ];

        validate_power_topology_ops(&world, &ops).unwrap();
    }

    #[test]
    fn in_batch_entity_double_attach_rejects_at_ingress() {
        // `[Add, Add, Attach(e, n1), Attach(e, n2)]` — second Attach is the
        // deferred-doc example for entity-already-attached projection.
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        // Factory needs to exist under this world's segment for the
        // attach-targeted entity to resolve. Create a segment.
        let segment =
            crate::utils::builders::SegmentBuilder::new().build_for_world(&universe, world_id);
        let seg = universe.add_segment(world_id, segment).unwrap();
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0)));

        let world = universe.world(world_id).unwrap();
        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AttachToPowerNode {
                entity,
                node: PowerNodeIdRef::PendingInBatch(0),
            },
            PowerTopologyOp::AttachToPowerNode {
                entity,
                node: PowerNodeIdRef::PendingInBatch(1),
            },
        ];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 3);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }

    #[test]
    fn in_batch_entity_double_detach_rejects_at_ingress() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let segment =
            crate::utils::builders::SegmentBuilder::new().build_for_world(&universe, world_id);
        let seg = universe.add_segment(world_id, segment).unwrap();
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0)));

        let world = universe.world(world_id).unwrap();
        let ops = vec![
            PowerTopologyOp::DetachFromPower { entity },
            PowerTopologyOp::DetachFromPower { entity },
        ];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        // First Detach: entity is not attached in live world → ingress
        // rejects immediately as InvalidOperation. This is stricter than
        // apply-time (which would also reject as ApplyFailed), and better:
        // the client learns at submit time, not at apply.
        assert_eq!(err.0, 0);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }

    #[test]
    fn in_batch_generator_double_attach_rejects() {
        let mut universe = Universe::new();
        let world_id = universe.add_world(factory_spatial::WorldCoords::default());
        let world = universe.world(world_id).unwrap();

        let ops = vec![
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPowerNode,
            PowerTopologyOp::AddPassiveGenerator {
                output_per_tick: 100,
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::PendingInBatch(0),
            },
            PowerTopologyOp::AttachPassiveGenerator {
                id: PassiveGeneratorIdRef::PendingInBatch(0),
                node: PowerNodeIdRef::PendingInBatch(1),
            },
        ];

        let err = validate_power_topology_ops(&world, &ops).unwrap_err();
        assert_eq!(err.0, 4);
        assert!(matches!(
            err.1,
            WorldMutationErrorKind::InvalidOperation { .. },
        ));
    }
}
