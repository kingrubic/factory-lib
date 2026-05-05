//! Cross-batch mutation-ref resolver.
//!
//! Rewrites [`MutationOp`] ref fields from
//! `PendingInScheduled { handle, op_index }` to
//! `Existing { id, generation }` using a participant-local
//! handle-mappings mirror. Both server and client run this before
//! forwarding ops to `apply_ops_to_mutation`, because the builder's
//! `From<FooIdRef> for BuilderFooRef` impls panic on `PendingInScheduled`
//! as a load-bearing safety net.
//!
//! Each participant is responsible for populating its own mirror at
//! local apply time and exposing it via [`HandleMappingLookup`]:
//! - Server: implements the trait on
//!   `HashMap<ScheduledMutationHandle, HandleIndexEntry>` (unwrapping
//!   the terminal `Applied { Segment(..) }` variant).
//! - Client: implements the trait on `ClientRequestBookkeeping` (which
//!   owns `handle_mappings: HashMap<Handle, IdMappings>`).
//!
//! The lockstep model hinges on every participant running this same
//! resolver against a byte-identical mapping set — see
//! `docs/claude/networking.md` for the invariant.

use std::collections::HashMap;

use factory_core::world::mutation::{BeltEndpointRef, BufferedNodeRef, ConnectionTarget};
use factory_core::world::wire_ops::WireRefKind;
use factory_core::world::{
    BeltIdRef, FactoryIdRef, FluidNodeIdRef, FluidTankIdRef, MutationOp, PassiveFluidSourceIdRef,
    PendingEdgeSpec, RouterIdRef, StationIdRef, StorageIdRef,
};
use factory_types::{
    BeltId, FactoryId, FluidNodeId, FluidTankId, PassiveFluidSourceId, RouterId,
    ScheduledMutationHandle, StationId, StorageId,
};

use crate::mutation::{IdMappings, MutationErrorKind};

/// Read-only view over a participant's handle-mappings mirror. The
/// resolver projects a cross-batch ref's `(handle, op_index)` against the
/// terminal `Applied` mappings exposed through this trait.
///
/// A `None` return covers every non-resolvable case — unknown handle,
/// still-`Scheduled`, `Failed`, wrong family — which the resolver then
/// surfaces as a per-op [`MutationErrorKind::UnresolvedHandle`] failure.
pub trait HandleMappingLookup {
    /// Returns the `IdMappings` for a handle whose apply succeeded, or
    /// `None` in any other case.
    fn get_applied_mappings(&self, handle: ScheduledMutationHandle) -> Option<&IdMappings>;
}

/// Bare-map impl: useful for clients that hold
/// `HashMap<ScheduledMutationHandle, IdMappings>` directly (no per-entry
/// terminal-state enum).
impl HandleMappingLookup for HashMap<ScheduledMutationHandle, IdMappings> {
    fn get_applied_mappings(&self, handle: ScheduledMutationHandle) -> Option<&IdMappings> {
        self.get(&handle)
    }
}

/// Rewrites `PendingInScheduled` refs on `ops` to `Existing` where the
/// referenced handle has applied successfully. Rewrites happen in place
/// (no new vector is allocated). Returns the per-op failures for refs
/// that couldn't be resolved — the caller filters ops whose `op_index`
/// appears in the returned list out of the effective batch.
///
/// Fast path: batches without any `PendingInScheduled` ref return
/// `Vec::new()` without walking ref structure.
///
/// Must run **before** the wire validator / builder: after rewrite,
/// cross-batch refs look identical to any other `Existing` ref, so the
/// wire validator's generation check covers them uniformly. If the
/// referenced entity was removed between the creating batch's apply and
/// the referencing batch's apply, that surfaces here as a normal
/// `StaleRef`, not as `UnresolvedHandle`.
pub fn resolve_cross_batch_refs<H: HandleMappingLookup>(
    ops: &mut [MutationOp],
    handle_index: &H,
) -> Vec<(u32, MutationErrorKind)> {
    if !has_cross_batch_refs(ops) {
        return Vec::new();
    }
    let mut failures: Vec<(u32, MutationErrorKind)> = Vec::new();
    for (i, op) in ops.iter_mut().enumerate() {
        let mut failed = false;
        let op_idx = i as u32;
        rewrite_op_refs(op, op_idx, handle_index, &mut failures, &mut failed);
    }
    failures
}

/// Cheap pre-scan: returns `true` iff any op carries a
/// `PendingInScheduled` ref that the resolver needs to rewrite.
pub fn has_cross_batch_refs(ops: &[MutationOp]) -> bool {
    ops.iter().any(op_has_cross_batch_ref)
}

/// Walks `ops` and extends `out` with every `ScheduledMutationHandle`
/// named by a `PendingInScheduled` / `Scheduled*` ref. Used by the
/// server's snapshot path to determine which terminal handle-index
/// entries need to be shipped so a resync / late-join client can
/// resolve its pending cross-batch refs locally — see
/// `SendUniverseSnapshot::handle_id_mappings`.
pub fn collect_referenced_handles(ops: &[MutationOp], out: &mut Vec<ScheduledMutationHandle>) {
    fn push_factory(r: &FactoryIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let FactoryIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_storage(r: &StorageIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let StorageIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_router(r: &RouterIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let RouterIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_belt(r: &BeltIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let BeltIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_station(r: &StationIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let StationIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_fluid_node(r: &FluidNodeIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let FluidNodeIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_fluid_tank(r: &FluidTankIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let FluidTankIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_source(r: &PassiveFluidSourceIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let PassiveFluidSourceIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_buffered(n: &BufferedNodeRef, out: &mut Vec<ScheduledMutationHandle>) {
        match n {
            BufferedNodeRef::ScheduledFactory { handle, .. }
            | BufferedNodeRef::ScheduledStorage { handle, .. }
            | BufferedNodeRef::ScheduledStationSlot { handle, .. } => out.push(*handle),
            _ => {}
        }
    }
    fn push_endpoint(ep: &BeltEndpointRef, out: &mut Vec<ScheduledMutationHandle>) {
        let target = match ep {
            BeltEndpointRef::Dangling => return,
            BeltEndpointRef::Connected(t) => t,
        };
        match target {
            ConnectionTarget::Buffered { node, .. } => push_buffered(node, out),
            ConnectionTarget::Router { router, .. } => push_router(router, out),
        }
    }
    for op in ops {
        match op {
            MutationOp::AddFactory { .. }
            | MutationOp::AddStorage { .. }
            | MutationOp::AddRouter { .. }
            | MutationOp::AddStation { .. }
            | MutationOp::AddFluidNode
            | MutationOp::AddPassiveFluidSource { .. } => {}
            MutationOp::RemoveFactory { factory, .. }
            | MutationOp::SetFactoryRecipe { factory, .. }
            | MutationOp::ClearFactoryRecipe { factory }
            | MutationOp::ResizeFactoryBuffers { factory, .. }
            | MutationOp::SetFactoryRecipeWithBuffers { factory, .. }
            | MutationOp::DisconnectFluidInput { factory, .. }
            | MutationOp::DisconnectFluidOutput { factory, .. }
            | MutationOp::FactoryBufferPush { factory, .. }
            | MutationOp::FactoryBufferPull { factory, .. } => push_factory(factory, out),
            MutationOp::RemoveStorage { storage, .. }
            | MutationOp::SetStorageSlotLimitConfigId { storage, .. }
            | MutationOp::SetStorageMode { storage, .. }
            | MutationOp::StoragePull { storage, .. }
            | MutationOp::StorageSetSlot { storage, .. }
            | MutationOp::StorageTakeSlot { storage, .. }
            | MutationOp::StorageMoveStack { storage, .. }
            | MutationOp::StorageSplitStack { storage, .. }
            | MutationOp::StoragePushStacks { storage, .. } => push_storage(storage, out),
            MutationOp::RemoveRouter { router, .. } => push_router(router, out),
            MutationOp::RemoveStation { station, .. }
            | MutationOp::SetStationSlotItemType { station, .. }
            | MutationOp::SetStationSlotMode { station, .. }
            | MutationOp::SetStationSlotLimitConfigId { station, .. }
            | MutationOp::SetStationDroneCount { station, .. }
            | MutationOp::StationSlotAddItems { station, .. }
            | MutationOp::StationSlotRemoveItems { station, .. } => push_station(station, out),
            MutationOp::RemoveBelt { belt } | MutationOp::DisconnectBeltEnd { belt, .. } => {
                push_belt(belt, out)
            }
            MutationOp::ConnectBeltToRouter { belt, router, .. } => {
                push_belt(belt, out);
                push_router(router, out);
            }
            MutationOp::RemoveFluidNode { node } | MutationOp::AddTank { node, .. } => {
                push_fluid_node(node, out)
            }
            MutationOp::ConnectFluidNodes { a, b } | MutationOp::DisconnectFluidNodes { a, b } => {
                push_fluid_node(a, out);
                push_fluid_node(b, out);
            }
            MutationOp::RemoveTank { tank } => push_fluid_tank(tank, out),
            MutationOp::RemovePassiveFluidSource { source }
            | MutationOp::DetachPassiveFluidSource { source } => push_source(source, out),
            MutationOp::AttachPassiveFluidSource { source, node } => {
                push_source(source, out);
                push_fluid_node(node, out);
            }
            MutationOp::ConnectFluidInput { factory, node, .. }
            | MutationOp::ConnectFluidOutput { factory, node, .. } => {
                push_factory(factory, out);
                push_fluid_node(node, out);
            }
            MutationOp::AddEdge { spec } => {
                push_endpoint(&spec.from, out);
                push_endpoint(&spec.to, out);
            }
        }
    }
}

fn op_has_cross_batch_ref(op: &MutationOp) -> bool {
    fn is_cb_factory(r: &FactoryIdRef) -> bool {
        matches!(r, FactoryIdRef::PendingInScheduled { .. })
    }
    fn is_cb_storage(r: &StorageIdRef) -> bool {
        matches!(r, StorageIdRef::PendingInScheduled { .. })
    }
    fn is_cb_router(r: &RouterIdRef) -> bool {
        matches!(r, RouterIdRef::PendingInScheduled { .. })
    }
    fn is_cb_belt(r: &BeltIdRef) -> bool {
        matches!(r, BeltIdRef::PendingInScheduled { .. })
    }
    fn is_cb_station(r: &StationIdRef) -> bool {
        matches!(r, StationIdRef::PendingInScheduled { .. })
    }
    fn is_cb_fluid_node(r: &FluidNodeIdRef) -> bool {
        matches!(r, FluidNodeIdRef::PendingInScheduled { .. })
    }
    fn is_cb_fluid_tank(r: &FluidTankIdRef) -> bool {
        matches!(r, FluidTankIdRef::PendingInScheduled { .. })
    }
    fn is_cb_source(r: &PassiveFluidSourceIdRef) -> bool {
        matches!(r, PassiveFluidSourceIdRef::PendingInScheduled { .. })
    }
    fn is_cb_buffered(n: &BufferedNodeRef) -> bool {
        matches!(
            n,
            BufferedNodeRef::ScheduledFactory { .. }
                | BufferedNodeRef::ScheduledStorage { .. }
                | BufferedNodeRef::ScheduledStationSlot { .. }
        )
    }
    fn endpoint_has_cb(ep: &BeltEndpointRef) -> bool {
        let target = match ep {
            BeltEndpointRef::Dangling => return false,
            BeltEndpointRef::Connected(t) => t,
        };
        match target {
            ConnectionTarget::Buffered { node, .. } => is_cb_buffered(node),
            ConnectionTarget::Router { router, .. } => is_cb_router(router),
        }
    }
    match op {
        MutationOp::AddFactory { .. }
        | MutationOp::AddStorage { .. }
        | MutationOp::AddRouter { .. }
        | MutationOp::AddStation { .. }
        | MutationOp::AddFluidNode
        | MutationOp::AddPassiveFluidSource { .. } => false,
        MutationOp::RemoveFactory { factory, .. }
        | MutationOp::SetFactoryRecipe { factory, .. }
        | MutationOp::ClearFactoryRecipe { factory }
        | MutationOp::ResizeFactoryBuffers { factory, .. }
        | MutationOp::SetFactoryRecipeWithBuffers { factory, .. }
        | MutationOp::DisconnectFluidInput { factory, .. }
        | MutationOp::DisconnectFluidOutput { factory, .. }
        | MutationOp::FactoryBufferPush { factory, .. }
        | MutationOp::FactoryBufferPull { factory, .. } => is_cb_factory(factory),
        MutationOp::RemoveStorage { storage, .. }
        | MutationOp::SetStorageSlotLimitConfigId { storage, .. }
        | MutationOp::SetStorageMode { storage, .. }
        | MutationOp::StoragePull { storage, .. }
        | MutationOp::StorageSetSlot { storage, .. }
        | MutationOp::StorageTakeSlot { storage, .. }
        | MutationOp::StorageMoveStack { storage, .. }
        | MutationOp::StorageSplitStack { storage, .. }
        | MutationOp::StoragePushStacks { storage, .. } => is_cb_storage(storage),
        MutationOp::RemoveRouter { router, .. } => is_cb_router(router),
        MutationOp::RemoveStation { station, .. }
        | MutationOp::SetStationSlotItemType { station, .. }
        | MutationOp::SetStationSlotMode { station, .. }
        | MutationOp::SetStationSlotLimitConfigId { station, .. }
        | MutationOp::SetStationDroneCount { station, .. }
        | MutationOp::StationSlotAddItems { station, .. }
        | MutationOp::StationSlotRemoveItems { station, .. } => is_cb_station(station),
        MutationOp::RemoveBelt { belt } | MutationOp::DisconnectBeltEnd { belt, .. } => {
            is_cb_belt(belt)
        }
        MutationOp::ConnectBeltToRouter { belt, router, .. } => {
            is_cb_belt(belt) || is_cb_router(router)
        }
        MutationOp::RemoveFluidNode { node } | MutationOp::AddTank { node, .. } => {
            is_cb_fluid_node(node)
        }
        MutationOp::ConnectFluidNodes { a, b } | MutationOp::DisconnectFluidNodes { a, b } => {
            is_cb_fluid_node(a) || is_cb_fluid_node(b)
        }
        MutationOp::RemoveTank { tank } => is_cb_fluid_tank(tank),
        MutationOp::RemovePassiveFluidSource { source }
        | MutationOp::DetachPassiveFluidSource { source } => is_cb_source(source),
        MutationOp::AttachPassiveFluidSource { source, node } => {
            is_cb_source(source) || is_cb_fluid_node(node)
        }
        MutationOp::ConnectFluidInput { factory, node, .. }
        | MutationOp::ConnectFluidOutput { factory, node, .. } => {
            is_cb_factory(factory) || is_cb_fluid_node(node)
        }
        MutationOp::AddEdge { spec } => endpoint_has_cb(&spec.from) || endpoint_has_cb(&spec.to),
    }
}

/// Looks up a cross-batch ref in the mapping mirror and returns the
/// `(id, generation)` for rewriting, or an `UnresolvedHandle` failure.
///
/// `project` extracts the kind-specific `(pending_index, real_id,
/// generation)` slice from the referenced handle's `IdMappings`.
/// Kind mismatch (wire ref is `FactoryIdRef::PendingInScheduled` but
/// `op_index` was an `AddRouter` in the referenced batch) resolves
/// against the wrong slice and misses — surfaces as the same
/// `UnresolvedHandle` failure as a genuine out-of-range `op_index`.
fn resolve_by_handle<ID: Copy + std::fmt::Debug, H: HandleMappingLookup>(
    handle_index: &H,
    handle: ScheduledMutationHandle,
    op_index: u16,
    kind: WireRefKind,
    project: impl Fn(&IdMappings) -> &[(u16, ID, u16)],
) -> Result<(ID, u16), MutationErrorKind> {
    match handle_index.get_applied_mappings(handle) {
        Some(m) => {
            for (pi, id, generation) in project(m) {
                if *pi == op_index {
                    return Ok((*id, *generation));
                }
            }
            Err(MutationErrorKind::UnresolvedHandle {
                handle,
                op_index,
                kind,
            })
        }
        None => Err(MutationErrorKind::UnresolvedHandle {
            handle,
            op_index,
            kind,
        }),
    }
}

macro_rules! rewrite_ref {
    ($r:expr, $kind:expr, $op_idx:expr, $handle_index:expr, $failures:expr, $failed:expr,
     $wire_ty:ident, $id_ty:ty, $project:expr) => {{
        // Short-circuit on prior failure in the same op: ops like
        // `ConnectBeltToRouter` or `AddEdge` carry multiple refs; once
        // one fails the op is already destined for
        // `unresolved_op_indices`, and we don't want duplicate
        // `(op_idx, UnresolvedHandle)` entries in `operation_failures`.
        if !*$failed {
            if let $wire_ty::PendingInScheduled { handle, op_index } = *$r {
                match resolve_by_handle::<$id_ty, _>(
                    $handle_index,
                    handle,
                    op_index,
                    $kind,
                    $project,
                ) {
                    Ok((id, generation)) => {
                        *$r = $wire_ty::External { id, generation };
                    }
                    Err(kind) => {
                        $failures.push(($op_idx, kind));
                        *$failed = true;
                    }
                }
            }
        }
    }};
}

fn rewrite_op_refs<H: HandleMappingLookup>(
    op: &mut MutationOp,
    op_idx: u32,
    handle_index: &H,
    failures: &mut Vec<(u32, MutationErrorKind)>,
    failed: &mut bool,
) {
    match op {
        MutationOp::AddFactory { .. }
        | MutationOp::AddStorage { .. }
        | MutationOp::AddRouter { .. }
        | MutationOp::AddStation { .. }
        | MutationOp::AddFluidNode
        | MutationOp::AddPassiveFluidSource { .. } => {
            // No refs to rewrite.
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
            rewrite_ref!(
                factory,
                WireRefKind::Factory,
                op_idx,
                handle_index,
                failures,
                failed,
                FactoryIdRef,
                FactoryId,
                |m: &IdMappings| m.factories.as_slice()
            );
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
            rewrite_ref!(
                storage,
                WireRefKind::Storage,
                op_idx,
                handle_index,
                failures,
                failed,
                StorageIdRef,
                StorageId,
                |m: &IdMappings| m.storages.as_slice()
            );
        }
        MutationOp::RemoveRouter { router, .. } => {
            rewrite_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                handle_index,
                failures,
                failed,
                RouterIdRef,
                RouterId,
                |m: &IdMappings| m.routers.as_slice()
            );
        }
        MutationOp::RemoveStation { station, .. }
        | MutationOp::SetStationSlotItemType { station, .. }
        | MutationOp::SetStationSlotMode { station, .. }
        | MutationOp::SetStationSlotLimitConfigId { station, .. }
        | MutationOp::SetStationDroneCount { station, .. }
        | MutationOp::StationSlotAddItems { station, .. }
        | MutationOp::StationSlotRemoveItems { station, .. } => {
            rewrite_ref!(
                station,
                WireRefKind::Station,
                op_idx,
                handle_index,
                failures,
                failed,
                StationIdRef,
                StationId,
                |m: &IdMappings| m.stations.as_slice()
            );
        }
        MutationOp::RemoveBelt { belt } | MutationOp::DisconnectBeltEnd { belt, .. } => {
            rewrite_ref!(
                belt,
                WireRefKind::Belt,
                op_idx,
                handle_index,
                failures,
                failed,
                BeltIdRef,
                BeltId,
                |m: &IdMappings| m.belts.as_slice()
            );
        }
        MutationOp::ConnectBeltToRouter { belt, router, .. } => {
            rewrite_ref!(
                belt,
                WireRefKind::Belt,
                op_idx,
                handle_index,
                failures,
                failed,
                BeltIdRef,
                BeltId,
                |m: &IdMappings| m.belts.as_slice()
            );
            rewrite_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                handle_index,
                failures,
                failed,
                RouterIdRef,
                RouterId,
                |m: &IdMappings| m.routers.as_slice()
            );
        }
        MutationOp::RemoveFluidNode { node } | MutationOp::AddTank { node, .. } => {
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                |m: &IdMappings| m.fluid_nodes.as_slice()
            );
        }
        MutationOp::ConnectFluidNodes { a, b } | MutationOp::DisconnectFluidNodes { a, b } => {
            rewrite_ref!(
                a,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                |m: &IdMappings| m.fluid_nodes.as_slice()
            );
            rewrite_ref!(
                b,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                |m: &IdMappings| m.fluid_nodes.as_slice()
            );
        }
        MutationOp::RemoveTank { tank } => {
            rewrite_ref!(
                tank,
                WireRefKind::FluidTank,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidTankIdRef,
                FluidTankId,
                |m: &IdMappings| m.fluid_tanks.as_slice()
            );
        }
        MutationOp::RemovePassiveFluidSource { source }
        | MutationOp::DetachPassiveFluidSource { source } => {
            rewrite_ref!(
                source,
                WireRefKind::PassiveFluidSource,
                op_idx,
                handle_index,
                failures,
                failed,
                PassiveFluidSourceIdRef,
                PassiveFluidSourceId,
                |m: &IdMappings| m.fluid_sources.as_slice()
            );
        }
        MutationOp::AttachPassiveFluidSource { source, node } => {
            rewrite_ref!(
                source,
                WireRefKind::PassiveFluidSource,
                op_idx,
                handle_index,
                failures,
                failed,
                PassiveFluidSourceIdRef,
                PassiveFluidSourceId,
                |m: &IdMappings| m.fluid_sources.as_slice()
            );
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                |m: &IdMappings| m.fluid_nodes.as_slice()
            );
        }
        MutationOp::ConnectFluidInput { factory, node, .. }
        | MutationOp::ConnectFluidOutput { factory, node, .. } => {
            rewrite_ref!(
                factory,
                WireRefKind::Factory,
                op_idx,
                handle_index,
                failures,
                failed,
                FactoryIdRef,
                FactoryId,
                |m: &IdMappings| m.factories.as_slice()
            );
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                |m: &IdMappings| m.fluid_nodes.as_slice()
            );
        }
        MutationOp::AddEdge { spec } => {
            rewrite_edge_spec(spec, op_idx, handle_index, failures, failed);
        }
    }
}

fn rewrite_edge_spec<H: HandleMappingLookup>(
    spec: &mut PendingEdgeSpec,
    op_idx: u32,
    handle_index: &H,
    failures: &mut Vec<(u32, MutationErrorKind)>,
    failed: &mut bool,
) {
    rewrite_endpoint(&mut spec.from, op_idx, handle_index, failures, failed);
    rewrite_endpoint(&mut spec.to, op_idx, handle_index, failures, failed);
}

fn rewrite_endpoint<H: HandleMappingLookup>(
    ep: &mut BeltEndpointRef,
    op_idx: u32,
    handle_index: &H,
    failures: &mut Vec<(u32, MutationErrorKind)>,
    failed: &mut bool,
) {
    let target = match ep {
        BeltEndpointRef::Dangling => return,
        BeltEndpointRef::Connected(t) => t,
    };
    match target {
        ConnectionTarget::Buffered { node, .. } => {
            rewrite_buffered_node(node, op_idx, handle_index, failures, failed);
        }
        ConnectionTarget::Router { router, .. } => {
            rewrite_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                handle_index,
                failures,
                failed,
                RouterIdRef,
                RouterId,
                |m: &IdMappings| m.routers.as_slice()
            );
        }
    }
}

fn rewrite_buffered_node<H: HandleMappingLookup>(
    node: &mut BufferedNodeRef,
    op_idx: u32,
    handle_index: &H,
    failures: &mut Vec<(u32, MutationErrorKind)>,
    failed: &mut bool,
) {
    // Mirror `rewrite_ref!`'s short-circuit — an `AddEdge`'s pair of
    // endpoint refs share an op_idx; first failure wins.
    if *failed {
        return;
    }
    match *node {
        BufferedNodeRef::ScheduledFactory { handle, op_index } => {
            match resolve_by_handle::<FactoryId, _>(
                handle_index,
                handle,
                op_index,
                WireRefKind::Factory,
                |m: &IdMappings| m.factories.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingFactory { id, generation };
                }
                Err(kind) => {
                    failures.push((op_idx, kind));
                    *failed = true;
                }
            }
        }
        BufferedNodeRef::ScheduledStorage { handle, op_index } => {
            match resolve_by_handle::<StorageId, _>(
                handle_index,
                handle,
                op_index,
                WireRefKind::Storage,
                |m: &IdMappings| m.storages.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingStorage { id, generation };
                }
                Err(kind) => {
                    failures.push((op_idx, kind));
                    *failed = true;
                }
            }
        }
        BufferedNodeRef::ScheduledStationSlot {
            handle,
            op_index,
            slot,
        } => {
            match resolve_by_handle::<StationId, _>(
                handle_index,
                handle,
                op_index,
                WireRefKind::Station,
                |m: &IdMappings| m.stations.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingStationSlot {
                        id,
                        slot,
                        generation,
                    };
                }
                Err(kind) => {
                    failures.push((op_idx, kind));
                    *failed = true;
                }
            }
        }
        // Existing* / Pending* already resolved or not cross-batch.
        _ => {}
    }
}
