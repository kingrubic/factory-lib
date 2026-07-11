//! Cross-batch mutation-ref resolver.
//!
//! Rewrites [`SegmentOp`] ref fields from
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
//!   the terminal `Applied { mappings, .. }` field, which carries the
//!   scope-typed [`AppliedMappings`] enum).
//! - Client: implements the trait on `ClientRequestBookkeeping` (which
//!   owns `handle_mappings: HashMap<Handle, AppliedMappings>`).
//!
//! The lockstep model hinges on every participant running this same
//! resolver against a byte-identical mapping set — see
//! `docs/claude/networking.md` for the invariant.

use std::collections::HashMap;

use factory_core::world::mutation::{BeltEndpointRef, BufferedNodeRef, ConnectionTarget};
use factory_core::world::wire_ops::WireRefKind;
use factory_core::world::{
    BeltIdRef, FactoryIdRef, FluidNodeIdRef, FluidTankIdRef, PassiveFluidSourceIdRef,
    PendingEdgeSpec, PowerBufferIdRef, RouterIdRef, SegmentOp, SlotBankIdRef, StorageIdRef,
};
use factory_types::{
    BeltGeneration, BeltId, FactoryGeneration, FactoryId, FluidNodeGeneration, FluidNodeId,
    PassiveFluidSourceGeneration, PassiveFluidSourceId, PowerBufferGeneration, PowerBufferId,
    RouterGeneration, RouterId, ScheduledMutationHandle, SegmentId, SlotBankGeneration, SlotBankId,
    StorageGeneration, StorageId,
};

use crate::AppliedMappings;
use crate::mutation::{SegmentIdMappings, SegmentMutationErrorKind};

/// Read-only view over a participant's handle-mappings mirror. The
/// resolver projects a cross-batch ref's `(handle, op_index)` against the
/// terminal `Applied` mappings exposed through this trait.
///
/// `None` covers every non-resolvable case — unknown handle,
/// still-`Scheduled`, `Failed`. The resolver then inspects the returned
/// [`AppliedMappings`] variant to enforce the same-segment / same-scope
/// contract (server-roadmap.md §6.3) and surfaces per-op
/// [`SegmentMutationErrorKind::UnresolvedHandle`] / `CrossSegmentRef` /
/// `CrossScopeRef` failures accordingly.
pub trait HandleMappingLookup {
    /// Returns the [`AppliedMappings`] for a handle whose apply
    /// succeeded, or `None` in any other case.
    fn get_applied_handle_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&AppliedMappings>;
}

/// Bare-map impl on the wire-shape mirror: useful for clients that hold
/// `HashMap<ScheduledMutationHandle, AppliedMappings>` directly (no
/// per-entry terminal-state enum).
impl HandleMappingLookup for HashMap<ScheduledMutationHandle, AppliedMappings> {
    fn get_applied_handle_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&AppliedMappings> {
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
    ops: &mut [SegmentOp],
    handle_index: &H,
    request_segment: SegmentId,
) -> Vec<(u32, SegmentMutationErrorKind)> {
    if !has_cross_batch_refs(ops) {
        return Vec::new();
    }
    let mut failures: Vec<(u32, SegmentMutationErrorKind)> = Vec::new();
    for (i, op) in ops.iter_mut().enumerate() {
        let mut failed = false;
        let op_idx = i as u32;
        rewrite_op_refs(
            op,
            op_idx,
            handle_index,
            request_segment,
            &mut failures,
            &mut failed,
        );
    }
    failures
}

/// Cheap pre-scan: returns `true` iff any op carries a
/// `PendingInScheduled` ref that the resolver needs to rewrite.
pub fn has_cross_batch_refs(ops: &[SegmentOp]) -> bool {
    ops.iter().any(op_has_cross_batch_ref)
}

/// Walks `ops` and extends `out` with every `ScheduledMutationHandle`
/// named by a `PendingInScheduled` / `Scheduled*` ref. Used by the
/// server's snapshot path to determine which terminal handle-index
/// entries need to be shipped so a resync / late-join client can
/// resolve its pending cross-batch refs locally — see
/// `WorldSnapshotBundle::handle_id_mappings`.
pub fn collect_referenced_handles(ops: &[SegmentOp], out: &mut Vec<ScheduledMutationHandle>) {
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
    fn push_slot_bank(r: &SlotBankIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let SlotBankIdRef::PendingInScheduled { handle, .. } = r {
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
    fn push_power_buffer(r: &PowerBufferIdRef, out: &mut Vec<ScheduledMutationHandle>) {
        if let PowerBufferIdRef::PendingInScheduled { handle, .. } = r {
            out.push(*handle);
        }
    }
    fn push_buffered(n: &BufferedNodeRef, out: &mut Vec<ScheduledMutationHandle>) {
        match n {
            BufferedNodeRef::ScheduledFactory { handle, .. }
            | BufferedNodeRef::ScheduledStorage { handle, .. }
            | BufferedNodeRef::ScheduledPort { handle, .. } => out.push(*handle),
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
            SegmentOp::AddFactory { .. }
            | SegmentOp::AddStorage { .. }
            | SegmentOp::AddRouter { .. }
            | SegmentOp::AddSlotBank { .. }
            | SegmentOp::AddFluidNode
            | SegmentOp::AddPassiveFluidSource { .. }
            | SegmentOp::AddPowerBuffer { .. }
            // Compile/decompile carry no entity refs.
            | SegmentOp::CompileSegment { .. }
            | SegmentOp::DecompileSegment => {}
            SegmentOp::RemovePowerBuffer { buffer }
            | SegmentOp::DrainPowerBuffer { buffer, .. } => push_power_buffer(buffer, out),
            SegmentOp::RemoveFactory { factory, .. }
            | SegmentOp::SetFactoryRecipe { factory, .. }
            | SegmentOp::ClearFactoryRecipe { factory }
            | SegmentOp::ResizeFactoryBuffers { factory, .. }
            | SegmentOp::SetFactoryRecipeWithBuffers { factory, .. }
            | SegmentOp::DisconnectFluidInput { factory, .. }
            | SegmentOp::DisconnectFluidOutput { factory, .. }
            | SegmentOp::FactoryBufferPush { factory, .. }
            | SegmentOp::FactoryBufferPull { factory, .. } => push_factory(factory, out),
            SegmentOp::RemoveStorage { storage, .. }
            | SegmentOp::SetStorageSlotLimitConfigId { storage, .. }
            | SegmentOp::SetStorageMode { storage, .. }
            | SegmentOp::StoragePull { storage, .. }
            | SegmentOp::StorageSetSlot { storage, .. }
            | SegmentOp::StorageTakeSlot { storage, .. }
            | SegmentOp::StorageMoveStack { storage, .. }
            | SegmentOp::StorageSplitStack { storage, .. }
            | SegmentOp::StoragePushStacks { storage, .. } => push_storage(storage, out),
            SegmentOp::RemoveRouter { router, .. } => push_router(router, out),
            SegmentOp::RemoveSlotBank { bank, .. }
            | SegmentOp::SetSlotItemType { bank, .. }
            | SegmentOp::SetSlotMode { bank, .. }
            | SegmentOp::SetSlotBankLimitConfigId { bank, .. }
            | SegmentOp::SlotAddItems { bank, .. }
            | SegmentOp::SlotRemoveItems { bank, .. } => push_slot_bank(bank, out),
            SegmentOp::RemoveBelt { belt } | SegmentOp::DisconnectBeltEnd { belt, .. } => {
                push_belt(belt, out)
            }
            SegmentOp::ConnectBeltToRouter { belt, router, .. } => {
                push_belt(belt, out);
                push_router(router, out);
            }
            SegmentOp::RemoveFluidNode { node } | SegmentOp::AddTank { node, .. } => {
                push_fluid_node(node, out)
            }
            SegmentOp::ConnectFluidNodes { a, b } | SegmentOp::DisconnectFluidNodes { a, b } => {
                push_fluid_node(a, out);
                push_fluid_node(b, out);
            }
            SegmentOp::RemoveTank { tank } => push_fluid_tank(tank, out),
            SegmentOp::RemovePassiveFluidSource { source }
            | SegmentOp::DetachPassiveFluidSource { source } => push_source(source, out),
            SegmentOp::AttachPassiveFluidSource { source, node } => {
                push_source(source, out);
                push_fluid_node(node, out);
            }
            SegmentOp::ConnectFluidInput { factory, node, .. }
            | SegmentOp::ConnectFluidOutput { factory, node, .. } => {
                push_factory(factory, out);
                push_fluid_node(node, out);
            }
            SegmentOp::AddEdge { spec } => {
                push_endpoint(&spec.from, out);
                push_endpoint(&spec.to, out);
            }
        }
    }
}

fn op_has_cross_batch_ref(op: &SegmentOp) -> bool {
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
    fn is_cb_slot_bank(r: &SlotBankIdRef) -> bool {
        matches!(r, SlotBankIdRef::PendingInScheduled { .. })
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
    fn is_cb_power_buffer(r: &PowerBufferIdRef) -> bool {
        matches!(r, PowerBufferIdRef::PendingInScheduled { .. })
    }
    fn is_cb_buffered(n: &BufferedNodeRef) -> bool {
        matches!(
            n,
            BufferedNodeRef::ScheduledFactory { .. }
                | BufferedNodeRef::ScheduledStorage { .. }
                | BufferedNodeRef::ScheduledPort { .. }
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
        SegmentOp::AddFactory { .. }
        | SegmentOp::AddStorage { .. }
        | SegmentOp::AddRouter { .. }
        | SegmentOp::AddSlotBank { .. }
        | SegmentOp::AddFluidNode
        | SegmentOp::AddPassiveFluidSource { .. }
        | SegmentOp::AddPowerBuffer { .. }
        // Compile/decompile carry no refs, cross-batch or otherwise.
        | SegmentOp::CompileSegment { .. }
        | SegmentOp::DecompileSegment => false,
        SegmentOp::RemovePowerBuffer { buffer } | SegmentOp::DrainPowerBuffer { buffer, .. } => {
            is_cb_power_buffer(buffer)
        }
        SegmentOp::RemoveFactory { factory, .. }
        | SegmentOp::SetFactoryRecipe { factory, .. }
        | SegmentOp::ClearFactoryRecipe { factory }
        | SegmentOp::ResizeFactoryBuffers { factory, .. }
        | SegmentOp::SetFactoryRecipeWithBuffers { factory, .. }
        | SegmentOp::DisconnectFluidInput { factory, .. }
        | SegmentOp::DisconnectFluidOutput { factory, .. }
        | SegmentOp::FactoryBufferPush { factory, .. }
        | SegmentOp::FactoryBufferPull { factory, .. } => is_cb_factory(factory),
        SegmentOp::RemoveStorage { storage, .. }
        | SegmentOp::SetStorageSlotLimitConfigId { storage, .. }
        | SegmentOp::SetStorageMode { storage, .. }
        | SegmentOp::StoragePull { storage, .. }
        | SegmentOp::StorageSetSlot { storage, .. }
        | SegmentOp::StorageTakeSlot { storage, .. }
        | SegmentOp::StorageMoveStack { storage, .. }
        | SegmentOp::StorageSplitStack { storage, .. }
        | SegmentOp::StoragePushStacks { storage, .. } => is_cb_storage(storage),
        SegmentOp::RemoveRouter { router, .. } => is_cb_router(router),
        SegmentOp::RemoveSlotBank { bank, .. }
        | SegmentOp::SetSlotItemType { bank, .. }
        | SegmentOp::SetSlotMode { bank, .. }
        | SegmentOp::SetSlotBankLimitConfigId { bank, .. }
        | SegmentOp::SlotAddItems { bank, .. }
        | SegmentOp::SlotRemoveItems { bank, .. } => is_cb_slot_bank(bank),
        SegmentOp::RemoveBelt { belt } | SegmentOp::DisconnectBeltEnd { belt, .. } => {
            is_cb_belt(belt)
        }
        SegmentOp::ConnectBeltToRouter { belt, router, .. } => {
            is_cb_belt(belt) || is_cb_router(router)
        }
        SegmentOp::RemoveFluidNode { node } | SegmentOp::AddTank { node, .. } => {
            is_cb_fluid_node(node)
        }
        SegmentOp::ConnectFluidNodes { a, b } | SegmentOp::DisconnectFluidNodes { a, b } => {
            is_cb_fluid_node(a) || is_cb_fluid_node(b)
        }
        SegmentOp::RemoveTank { tank } => is_cb_fluid_tank(tank),
        SegmentOp::RemovePassiveFluidSource { source }
        | SegmentOp::DetachPassiveFluidSource { source } => is_cb_source(source),
        SegmentOp::AttachPassiveFluidSource { source, node } => {
            is_cb_source(source) || is_cb_fluid_node(node)
        }
        SegmentOp::ConnectFluidInput { factory, node, .. }
        | SegmentOp::ConnectFluidOutput { factory, node, .. } => {
            is_cb_factory(factory) || is_cb_fluid_node(node)
        }
        SegmentOp::AddEdge { spec } => endpoint_has_cb(&spec.from) || endpoint_has_cb(&spec.to),
    }
}

/// Looks up a cross-batch ref in the mapping mirror and returns the
/// `(id, generation)` for rewriting, or an `UnresolvedHandle` failure.
///
/// `project` extracts the kind-specific `(pending_index, real_id,
/// generation)` slice from the referenced handle's `SegmentIdMappings`.
/// Kind mismatch (wire ref is `FactoryIdRef::PendingInScheduled` but
/// `op_index` was an `AddRouter` in the referenced batch) resolves
/// against the wrong slice and misses — surfaces as the same
/// `UnresolvedHandle` failure as a genuine out-of-range `op_index`.
fn resolve_by_handle<ID: Copy + std::fmt::Debug, H: HandleMappingLookup>(
    handle_index: &H,
    request_segment: SegmentId,
    handle: ScheduledMutationHandle,
    op_index: u16,
    kind: WireRefKind,
    project: impl Fn(&SegmentIdMappings) -> &[(u16, ID, u16)],
) -> Result<(ID, u16), SegmentMutationErrorKind> {
    match handle_index.get_applied_handle_mapping(handle) {
        Some(AppliedMappings::Segment {
            segment_id: source,
            mappings,
        }) => {
            if *source != request_segment {
                return Err(SegmentMutationErrorKind::CrossSegmentRef {
                    handle,
                    op_index,
                    kind,
                    ref_segment: *source,
                    request_segment,
                });
            }
            for (pi, id, generation) in project(mappings) {
                if *pi == op_index {
                    return Ok((*id, *generation));
                }
            }
            Err(SegmentMutationErrorKind::UnresolvedHandle {
                handle,
                op_index,
                kind,
            })
        }
        Some(
            AppliedMappings::World { .. }
            | AppliedMappings::Universe
            | AppliedMappings::SpatialSegment { .. },
        ) => Err(SegmentMutationErrorKind::CrossScopeRef {
            handle,
            op_index,
            kind,
        }),
        None => Err(SegmentMutationErrorKind::UnresolvedHandle {
            handle,
            op_index,
            kind,
        }),
    }
}

macro_rules! rewrite_ref {
    ($r:expr, $kind:expr, $op_idx:expr, $handle_index:expr, $req_seg:expr, $failures:expr, $failed:expr,
     $wire_ty:ident, $id_ty:ty, $gen_ty:ty, $project:expr) => {{
        // Short-circuit on prior failure in the same op: ops like
        // `ConnectBeltToRouter` or `AddEdge` carry multiple refs; once
        // one fails the op is already destined for
        // `unresolved_op_indices`, and we don't want duplicate
        // `(op_idx, UnresolvedHandle)` entries in `operation_failures`.
        if !*$failed {
            if let $wire_ty::PendingInScheduled { handle, op_index } = *$r {
                match resolve_by_handle::<$id_ty, _>(
                    $handle_index,
                    $req_seg,
                    handle,
                    op_index,
                    $kind,
                    $project,
                ) {
                    Ok((id, generation)) => {
                        // The `SegmentIdMappings` mirror keeps generations at
                        // wire-width `u16`; rehydrate the typed claim the
                        // `External` variant carries.
                        *$r = $wire_ty::External {
                            id,
                            generation: <$gen_ty>::from_raw(generation),
                        };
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

/// Rejects a `Remove*` op whose entity ref is `PendingInScheduled` with
/// [`SegmentMutationErrorKind::RemovalTargetsPending`].
///
/// Removal targets real entities only; cross-batch refs to pending
/// actions belong to cancellation (see `CancelScheduledMutation`), not
/// removal. The rejection runs **before** `rewrite_ref!` would have
/// rewritten the ref to `External`, so the op is dropped from the
/// effective batch without ever reaching the segment apply path —
/// preventing a Remove* from racing with the creating batch's apply.
macro_rules! reject_remove_ref {
    ($r:expr, $kind:expr, $op_idx:expr, $failures:expr, $failed:expr, $wire_ty:ident) => {{
        if !*$failed {
            if let $wire_ty::PendingInScheduled { op_index, .. } = *$r {
                $failures.push((
                    $op_idx,
                    SegmentMutationErrorKind::RemovalTargetsPending {
                        op_index,
                        kind: $kind,
                    },
                ));
                *$failed = true;
            }
        }
    }};
}

fn rewrite_op_refs<H: HandleMappingLookup>(
    op: &mut SegmentOp,
    op_idx: u32,
    handle_index: &H,
    request_segment: SegmentId,
    failures: &mut Vec<(u32, SegmentMutationErrorKind)>,
    failed: &mut bool,
) {
    match op {
        SegmentOp::AddFactory { .. }
        | SegmentOp::AddStorage { .. }
        | SegmentOp::AddRouter { .. }
        | SegmentOp::AddSlotBank { .. }
        | SegmentOp::AddFluidNode
        | SegmentOp::AddPassiveFluidSource { .. }
        | SegmentOp::AddPowerBuffer { .. }
        // Compile/decompile carry no refs to rewrite.
        | SegmentOp::CompileSegment { .. }
        | SegmentOp::DecompileSegment => {
            // No refs to rewrite.
        }
        SegmentOp::RemovePowerBuffer { buffer } => {
            reject_remove_ref!(
                buffer,
                WireRefKind::PowerBuffer,
                op_idx,
                failures,
                failed,
                PowerBufferIdRef
            );
        }
        SegmentOp::DrainPowerBuffer { buffer, .. } => {
            rewrite_ref!(
                buffer,
                WireRefKind::PowerBuffer,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                PowerBufferIdRef,
                PowerBufferId,
                PowerBufferGeneration,
                |m: &SegmentIdMappings| m.power_buffers.as_slice()
            );
        }
        SegmentOp::RemoveFactory { factory, .. } => {
            reject_remove_ref!(
                factory,
                WireRefKind::Factory,
                op_idx,
                failures,
                failed,
                FactoryIdRef
            );
        }
        SegmentOp::SetFactoryRecipe { factory, .. }
        | SegmentOp::ClearFactoryRecipe { factory }
        | SegmentOp::ResizeFactoryBuffers { factory, .. }
        | SegmentOp::SetFactoryRecipeWithBuffers { factory, .. }
        | SegmentOp::DisconnectFluidInput { factory, .. }
        | SegmentOp::DisconnectFluidOutput { factory, .. }
        | SegmentOp::FactoryBufferPush { factory, .. }
        | SegmentOp::FactoryBufferPull { factory, .. } => {
            rewrite_ref!(
                factory,
                WireRefKind::Factory,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FactoryIdRef,
                FactoryId,
                FactoryGeneration,
                |m: &SegmentIdMappings| m.factories.as_slice()
            );
        }
        SegmentOp::RemoveStorage { storage, .. } => {
            reject_remove_ref!(
                storage,
                WireRefKind::Storage,
                op_idx,
                failures,
                failed,
                StorageIdRef
            );
        }
        SegmentOp::SetStorageSlotLimitConfigId { storage, .. }
        | SegmentOp::SetStorageMode { storage, .. }
        | SegmentOp::StoragePull { storage, .. }
        | SegmentOp::StorageSetSlot { storage, .. }
        | SegmentOp::StorageTakeSlot { storage, .. }
        | SegmentOp::StorageMoveStack { storage, .. }
        | SegmentOp::StorageSplitStack { storage, .. }
        | SegmentOp::StoragePushStacks { storage, .. } => {
            rewrite_ref!(
                storage,
                WireRefKind::Storage,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                StorageIdRef,
                StorageId,
                StorageGeneration,
                |m: &SegmentIdMappings| m.storages.as_slice()
            );
        }
        SegmentOp::RemoveRouter { router, .. } => {
            reject_remove_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                failures,
                failed,
                RouterIdRef
            );
        }
        SegmentOp::RemoveSlotBank { bank, .. } => {
            reject_remove_ref!(
                bank,
                WireRefKind::SlotBank,
                op_idx,
                failures,
                failed,
                SlotBankIdRef
            );
        }
        SegmentOp::SetSlotItemType { bank, .. }
        | SegmentOp::SetSlotMode { bank, .. }
        | SegmentOp::SetSlotBankLimitConfigId { bank, .. }
        | SegmentOp::SlotAddItems { bank, .. }
        | SegmentOp::SlotRemoveItems { bank, .. } => {
            rewrite_ref!(
                bank,
                WireRefKind::SlotBank,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                SlotBankIdRef,
                SlotBankId,
                SlotBankGeneration,
                |m: &SegmentIdMappings| m.slot_banks.as_slice()
            );
        }
        SegmentOp::RemoveBelt { belt } => {
            reject_remove_ref!(belt, WireRefKind::Belt, op_idx, failures, failed, BeltIdRef);
        }
        SegmentOp::DisconnectBeltEnd { belt, .. } => {
            rewrite_ref!(
                belt,
                WireRefKind::Belt,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                BeltIdRef,
                BeltId,
                BeltGeneration,
                |m: &SegmentIdMappings| m.belts.as_slice()
            );
        }
        SegmentOp::ConnectBeltToRouter { belt, router, .. } => {
            rewrite_ref!(
                belt,
                WireRefKind::Belt,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                BeltIdRef,
                BeltId,
                BeltGeneration,
                |m: &SegmentIdMappings| m.belts.as_slice()
            );
            rewrite_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                RouterIdRef,
                RouterId,
                RouterGeneration,
                |m: &SegmentIdMappings| m.routers.as_slice()
            );
        }
        SegmentOp::RemoveFluidNode { node } => {
            reject_remove_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                failures,
                failed,
                FluidNodeIdRef
            );
        }
        SegmentOp::AddTank { node, .. } => {
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                FluidNodeGeneration,
                |m: &SegmentIdMappings| m.fluid_nodes.as_slice()
            );
        }
        SegmentOp::ConnectFluidNodes { a, b } | SegmentOp::DisconnectFluidNodes { a, b } => {
            rewrite_ref!(
                a,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                FluidNodeGeneration,
                |m: &SegmentIdMappings| m.fluid_nodes.as_slice()
            );
            rewrite_ref!(
                b,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                FluidNodeGeneration,
                |m: &SegmentIdMappings| m.fluid_nodes.as_slice()
            );
        }
        SegmentOp::RemoveTank { tank } => {
            reject_remove_ref!(
                tank,
                WireRefKind::FluidTank,
                op_idx,
                failures,
                failed,
                FluidTankIdRef
            );
        }
        SegmentOp::RemovePassiveFluidSource { source } => {
            reject_remove_ref!(
                source,
                WireRefKind::PassiveFluidSource,
                op_idx,
                failures,
                failed,
                PassiveFluidSourceIdRef
            );
        }
        SegmentOp::DetachPassiveFluidSource { source } => {
            rewrite_ref!(
                source,
                WireRefKind::PassiveFluidSource,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                PassiveFluidSourceIdRef,
                PassiveFluidSourceId,
                PassiveFluidSourceGeneration,
                |m: &SegmentIdMappings| m.fluid_sources.as_slice()
            );
        }
        SegmentOp::AttachPassiveFluidSource { source, node } => {
            rewrite_ref!(
                source,
                WireRefKind::PassiveFluidSource,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                PassiveFluidSourceIdRef,
                PassiveFluidSourceId,
                PassiveFluidSourceGeneration,
                |m: &SegmentIdMappings| m.fluid_sources.as_slice()
            );
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                FluidNodeGeneration,
                |m: &SegmentIdMappings| m.fluid_nodes.as_slice()
            );
        }
        SegmentOp::ConnectFluidInput { factory, node, .. }
        | SegmentOp::ConnectFluidOutput { factory, node, .. } => {
            rewrite_ref!(
                factory,
                WireRefKind::Factory,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FactoryIdRef,
                FactoryId,
                FactoryGeneration,
                |m: &SegmentIdMappings| m.factories.as_slice()
            );
            rewrite_ref!(
                node,
                WireRefKind::FluidNode,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                FluidNodeIdRef,
                FluidNodeId,
                FluidNodeGeneration,
                |m: &SegmentIdMappings| m.fluid_nodes.as_slice()
            );
        }
        SegmentOp::AddEdge { spec } => {
            rewrite_edge_spec(
                spec,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
            );
        }
    }
}

fn rewrite_edge_spec<H: HandleMappingLookup>(
    spec: &mut PendingEdgeSpec,
    op_idx: u32,
    handle_index: &H,
    request_segment: SegmentId,
    failures: &mut Vec<(u32, SegmentMutationErrorKind)>,
    failed: &mut bool,
) {
    rewrite_endpoint(
        &mut spec.from,
        op_idx,
        handle_index,
        request_segment,
        failures,
        failed,
    );
    rewrite_endpoint(
        &mut spec.to,
        op_idx,
        handle_index,
        request_segment,
        failures,
        failed,
    );
}

fn rewrite_endpoint<H: HandleMappingLookup>(
    ep: &mut BeltEndpointRef,
    op_idx: u32,
    handle_index: &H,
    request_segment: SegmentId,
    failures: &mut Vec<(u32, SegmentMutationErrorKind)>,
    failed: &mut bool,
) {
    let target = match ep {
        BeltEndpointRef::Dangling => return,
        BeltEndpointRef::Connected(t) => t,
    };
    match target {
        ConnectionTarget::Buffered { node, .. } => {
            rewrite_buffered_node(
                node,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
            );
        }
        ConnectionTarget::Router { router, .. } => {
            rewrite_ref!(
                router,
                WireRefKind::Router,
                op_idx,
                handle_index,
                request_segment,
                failures,
                failed,
                RouterIdRef,
                RouterId,
                RouterGeneration,
                |m: &SegmentIdMappings| m.routers.as_slice()
            );
        }
    }
}

fn rewrite_buffered_node<H: HandleMappingLookup>(
    node: &mut BufferedNodeRef,
    op_idx: u32,
    handle_index: &H,
    request_segment: SegmentId,
    failures: &mut Vec<(u32, SegmentMutationErrorKind)>,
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
                request_segment,
                handle,
                op_index,
                WireRefKind::Factory,
                |m: &SegmentIdMappings| m.factories.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingFactory {
                        id,
                        generation: FactoryGeneration::from_raw(generation),
                    };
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
                request_segment,
                handle,
                op_index,
                WireRefKind::Storage,
                |m: &SegmentIdMappings| m.storages.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingStorage {
                        id,
                        generation: StorageGeneration::from_raw(generation),
                    };
                }
                Err(kind) => {
                    failures.push((op_idx, kind));
                    *failed = true;
                }
            }
        }
        BufferedNodeRef::ScheduledPort {
            handle,
            op_index,
            slot,
        } => {
            match resolve_by_handle::<SlotBankId, _>(
                handle_index,
                request_segment,
                handle,
                op_index,
                WireRefKind::SlotBank,
                |m: &SegmentIdMappings| m.slot_banks.as_slice(),
            ) {
                Ok((id, generation)) => {
                    *node = BufferedNodeRef::ExistingPort {
                        id,
                        slot,
                        generation: SlotBankGeneration::from_raw(generation),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppliedMappings;
    use crate::mutation::{SegmentIdMappings, SegmentMutationErrorKind};
    use factory_core::world::FactoryIdRef;
    use factory_core::world::SegmentOp;
    use factory_core::world::WorldIdMappings;
    use factory_core::world::wire_ops::WireRefKind;
    use factory_types::{FactoryId, ScheduledMutationHandle, SegmentId, WorldId};

    fn make_set_recipe_ref(handle: ScheduledMutationHandle) -> SegmentOp {
        SegmentOp::SetFactoryRecipe {
            factory: FactoryIdRef::PendingInScheduled {
                handle,
                op_index: 0,
            },
            recipe: factory_core::production::Recipe {
                input_requirements: vec![],
                output_products: vec![],
                fluid_inputs: vec![],
                fluid_outputs: vec![],
                research_contributions: vec![],
            },
            ticks_per_cycle: 60,
        }
    }

    #[test]
    fn same_segment_cross_batch_ref_resolves() {
        let segment_a = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::Segment {
                segment_id: segment_a,
                mappings: SegmentIdMappings {
                    factories: vec![(0, FactoryId(42), 3)],
                    ..Default::default()
                },
            },
        );

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, segment_a);
        assert!(
            failures.is_empty(),
            "same-segment ref should resolve, got {failures:?}"
        );
        match &ops[0] {
            SegmentOp::SetFactoryRecipe {
                factory: FactoryIdRef::External { id, generation },
                ..
            } => {
                assert_eq!(*id, FactoryId(42));
                assert_eq!(generation.raw(), 3);
            }
            other => panic!("expected External after resolve, got {other:?}"),
        }
    }

    /// Pins generation propagation through the resolver: a cross-batch
    /// `FluidNodeIdRef` resolves to `External { id, generation }` carrying the
    /// slot's REAL generation from `SegmentIdMappings.fluid_nodes` (bumped on
    /// slot reuse), not a hardcoded `0`.
    #[test]
    fn fluid_node_cross_batch_ref_propagates_generation() {
        use factory_core::world::FluidNodeIdRef;
        use factory_types::FluidNodeId;
        let segment_a = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::Segment {
                segment_id: segment_a,
                mappings: SegmentIdMappings {
                    // op_index 0 created a node at a reused slot (generation 1).
                    fluid_nodes: vec![(0, FluidNodeId(5), 1), (1, FluidNodeId(6), 0)],
                    ..Default::default()
                },
            },
        );

        let mut ops = vec![SegmentOp::ConnectFluidNodes {
            a: FluidNodeIdRef::PendingInScheduled {
                handle,
                op_index: 0,
            },
            b: FluidNodeIdRef::PendingInScheduled {
                handle,
                op_index: 1,
            },
        }];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, segment_a);
        assert!(
            failures.is_empty(),
            "both refs should resolve, got {failures:?}"
        );
        match &ops[0] {
            SegmentOp::ConnectFluidNodes {
                a:
                    FluidNodeIdRef::External {
                        id: ida,
                        generation: gena,
                    },
                b:
                    FluidNodeIdRef::External {
                        id: idb,
                        generation: genb,
                    },
            } => {
                assert_eq!(*ida, FluidNodeId(5));
                assert_eq!(gena.raw(), 1, "reused-slot generation propagated, not 0");
                assert_eq!(*idb, FluidNodeId(6));
                assert_eq!(genb.raw(), 0, "fresh-slot generation stays 0");
            }
            other => panic!("expected both refs External after resolve, got {other:?}"),
        }
    }

    #[test]
    fn cross_segment_cross_batch_ref_rejects_with_cross_segment_ref() {
        let request_segment = SegmentId::new(1, 0);
        let other_segment = SegmentId::new(2, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::Segment {
                segment_id: other_segment,
                mappings: SegmentIdMappings {
                    factories: vec![(0, FactoryId(42), 3)],
                    ..Default::default()
                },
            },
        );

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(failures.len(), 1, "expected one failure, got {failures:?}");
        let (op_idx, err) = &failures[0];
        assert_eq!(*op_idx, 0);
        match err {
            SegmentMutationErrorKind::CrossSegmentRef {
                handle: h,
                op_index,
                kind,
                ref_segment,
                request_segment: rs,
            } => {
                assert_eq!(*h, handle);
                assert_eq!(*op_index, 0);
                assert!(matches!(kind, WireRefKind::Factory));
                assert_eq!(*ref_segment, other_segment);
                assert_eq!(*rs, request_segment);
            }
            other => panic!("expected CrossSegmentRef, got {other:?}"),
        }
        // Ref left unchanged on failure.
        assert!(matches!(
            ops[0],
            SegmentOp::SetFactoryRecipe {
                factory: FactoryIdRef::PendingInScheduled { .. },
                ..
            }
        ));
    }

    #[test]
    fn cross_scope_world_ref_rejects_with_cross_scope_ref() {
        let request_segment = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::World {
                world_id: WorldId(0),
                mappings: WorldIdMappings::default(),
            },
        );

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(failures.len(), 1, "expected one failure, got {failures:?}");
        let (op_idx, err) = &failures[0];
        assert_eq!(*op_idx, 0);
        match err {
            SegmentMutationErrorKind::CrossScopeRef {
                handle: h,
                op_index,
                kind,
            } => {
                assert_eq!(*h, handle);
                assert_eq!(*op_index, 0);
                assert!(matches!(kind, WireRefKind::Factory));
            }
            other => panic!("expected CrossScopeRef, got {other:?}"),
        }
    }

    #[test]
    fn unknown_handle_still_surfaces_unresolved_handle() {
        let request_segment = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(failures.len(), 1);
        let (op_idx, err) = &failures[0];
        assert_eq!(*op_idx, 0);
        match err {
            SegmentMutationErrorKind::UnresolvedHandle {
                handle: h,
                op_index,
                kind,
            } => {
                assert_eq!(*h, handle);
                assert_eq!(*op_index, 0);
                assert!(matches!(kind, WireRefKind::Factory));
            }
            other => panic!("expected UnresolvedHandle, got {other:?}"),
        }
    }

    #[test]
    fn universe_scope_ref_rejects_with_cross_scope_ref() {
        // A segment-tier cross-batch ref whose handle applied at the
        // *universe* scope is a scope mismatch — `CrossScopeRef`, same as
        // the world-scope case. The resolver folds World | Universe |
        // SpatialSegment into one `CrossScopeRef` arm; this pins the
        // Universe variant explicitly (only World was covered before).
        let request_segment = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(handle, AppliedMappings::Universe);

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(failures.len(), 1, "expected one failure, got {failures:?}");
        let (op_idx, err) = &failures[0];
        assert_eq!(*op_idx, 0);
        match err {
            SegmentMutationErrorKind::CrossScopeRef {
                handle: h,
                op_index,
                kind,
            } => {
                assert_eq!(*h, handle);
                assert_eq!(*op_index, 0);
                assert!(matches!(kind, WireRefKind::Factory));
            }
            other => panic!("expected CrossScopeRef, got {other:?}"),
        }
        // Ref left unchanged on failure.
        assert!(matches!(
            ops[0],
            SegmentOp::SetFactoryRecipe {
                factory: FactoryIdRef::PendingInScheduled { .. },
                ..
            }
        ));
    }

    #[test]
    fn spatial_segment_scope_ref_rejects_with_cross_scope_ref() {
        // The `SpatialSegment` terminal marker is also a scope mismatch
        // for a segment-tier ref — even when its `segment_id` matches the
        // request segment, it is the wrong *scope*, so `CrossScopeRef`.
        let request_segment = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::SpatialSegment {
                segment_id: request_segment,
            },
        );

        let mut ops = vec![make_set_recipe_ref(handle)];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(failures.len(), 1, "expected one failure, got {failures:?}");
        assert!(matches!(
            failures[0].1,
            SegmentMutationErrorKind::CrossScopeRef { .. }
        ));
    }

    #[test]
    fn multi_ref_op_short_circuits_to_one_failure() {
        // An op carrying two cross-batch refs (here `ConnectFluidNodes`,
        // standing in for `ConnectBeltToRouter` / `AddEdge` — same
        // `rewrite_ref!` short-circuit path) must yield exactly ONE
        // `operation_failures` entry, not one per ref. The handle resolves
        // at a *different* segment, so the first ref fails `CrossSegmentRef`
        // and sets the `failed` flag, which skips the second ref.
        use factory_core::world::FluidNodeIdRef;
        let request_segment = SegmentId::new(1, 0);
        let other_segment = SegmentId::new(2, 0);
        let handle = ScheduledMutationHandle(7);
        let mut mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::Segment {
                segment_id: other_segment,
                mappings: SegmentIdMappings {
                    fluid_nodes: vec![(0, factory_types::FluidNodeId(1), 0)],
                    ..Default::default()
                },
            },
        );

        let mut ops = vec![SegmentOp::ConnectFluidNodes {
            a: FluidNodeIdRef::PendingInScheduled {
                handle,
                op_index: 0,
            },
            b: FluidNodeIdRef::PendingInScheduled {
                handle,
                op_index: 0,
            },
        }];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, request_segment);
        assert_eq!(
            failures.len(),
            1,
            "two failing refs on one op must short-circuit to a single failure, got {failures:?}"
        );
        let (op_idx, err) = &failures[0];
        assert_eq!(*op_idx, 0);
        assert!(
            matches!(err, SegmentMutationErrorKind::CrossSegmentRef { .. }),
            "expected CrossSegmentRef from the first ref, got {err:?}"
        );
        // Both refs left unchanged — the op is destined to be filtered.
        assert!(matches!(
            ops[0],
            SegmentOp::ConnectFluidNodes {
                a: FluidNodeIdRef::PendingInScheduled { .. },
                b: FluidNodeIdRef::PendingInScheduled { .. },
            }
        ));
    }

    // =========================================================================
    // Remove* + PendingInScheduled boundary
    //
    // Removal targets real entities only; cross-batch refs to pending
    // actions belong to cancellation (CancelScheduledMutation). The
    // resolver rejects every Remove* variant carrying a
    // PendingInScheduled ref with `RemovalTargetsPending`, even when the
    // handle would otherwise resolve — proving the rejection runs
    // before the rewrite. A separate regression confirms `External`
    // refs in the same Remove* variants still pass through cleanly.
    // =========================================================================

    /// Builds a populated `SegmentIdMappings` so a resolver run against
    /// the mirror would otherwise succeed for any of the 8 Remove*
    /// variants. If the rejection were wired *after* the rewrite, these
    /// tests would silently start rewriting the ref to `External` and
    /// only fail on a downstream effect — so the mappings are
    /// deliberately rich to make any regression visible.
    fn populated_mappings() -> SegmentIdMappings {
        use factory_types::{
            BeltId, FluidNodeId, FluidTankId, PassiveFluidSourceId, RouterId, SlotBankId, StorageId,
        };
        SegmentIdMappings {
            factories: vec![(0, FactoryId(1), 1)],
            storages: vec![(0, StorageId(1), 1)],
            routers: vec![(0, RouterId(1), 1)],
            slot_banks: vec![(0, SlotBankId(1), 1)],
            belts: vec![(0, BeltId(1), 1)],
            fluid_nodes: vec![(0, FluidNodeId(1), 1)],
            fluid_tanks: vec![(0, FluidTankId(1), 1)],
            fluid_sources: vec![(0, PassiveFluidSourceId(1), 1)],
            power_buffers: vec![(0, PowerBufferId(1), 1)],
        }
    }

    fn populated_mirror(
        segment_id: SegmentId,
        handle: ScheduledMutationHandle,
    ) -> HashMap<ScheduledMutationHandle, AppliedMappings> {
        let mut mirror = HashMap::new();
        mirror.insert(
            handle,
            AppliedMappings::Segment {
                segment_id,
                mappings: populated_mappings(),
            },
        );
        mirror
    }

    /// Every Remove* variant constructed with `PendingInScheduled`.
    /// Drives the parameterized rejection test below.
    fn remove_ops_pending(handle: ScheduledMutationHandle) -> Vec<(SegmentOp, WireRefKind)> {
        use factory_core::world::{
            BeltIdRef, FluidNodeIdRef, FluidTankIdRef, PassiveFluidSourceIdRef, RouterIdRef,
            SlotBankIdRef, StorageIdRef,
        };
        let pis_factory = FactoryIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_storage = StorageIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_router = RouterIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_station = SlotBankIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_belt = BeltIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_node = FluidNodeIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_tank = FluidTankIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        let pis_source = PassiveFluidSourceIdRef::PendingInScheduled {
            handle,
            op_index: 0,
        };
        vec![
            (
                SegmentOp::RemoveFactory {
                    factory: pis_factory,
                    cascade: false,
                },
                WireRefKind::Factory,
            ),
            (
                SegmentOp::RemoveStorage {
                    storage: pis_storage,
                    cascade: false,
                },
                WireRefKind::Storage,
            ),
            (
                SegmentOp::RemoveRouter {
                    router: pis_router,
                    cascade: false,
                },
                WireRefKind::Router,
            ),
            (
                SegmentOp::RemoveSlotBank {
                    bank: pis_station,
                    cascade: false,
                },
                WireRefKind::SlotBank,
            ),
            (SegmentOp::RemoveBelt { belt: pis_belt }, WireRefKind::Belt),
            (
                SegmentOp::RemoveFluidNode { node: pis_node },
                WireRefKind::FluidNode,
            ),
            (
                SegmentOp::RemoveTank { tank: pis_tank },
                WireRefKind::FluidTank,
            ),
            (
                SegmentOp::RemovePassiveFluidSource { source: pis_source },
                WireRefKind::PassiveFluidSource,
            ),
        ]
    }

    /// Every Remove* variant carrying a `PendingInScheduled` ref is
    /// rejected with `RemovalTargetsPending`, **even when the
    /// referenced handle would otherwise resolve cleanly**. The mirror
    /// here has every kind populated at `op_index = 0`, so any
    /// regression that lets the resolver rewrite the ref first would
    /// silently succeed without this test.
    #[test]
    fn every_remove_op_rejects_pending_in_scheduled() {
        let segment_id = SegmentId::new(1, 0);
        let handle = ScheduledMutationHandle(7);
        let mirror = populated_mirror(segment_id, handle);

        for (op, kind) in remove_ops_pending(handle) {
            let mut ops = vec![op.clone()];
            let failures = resolve_cross_batch_refs(&mut ops, &mirror, segment_id);
            assert_eq!(
                failures.len(),
                1,
                "Remove* with PendingInScheduled should produce exactly one failure for {op:?}, got {failures:?}",
            );
            let (op_idx, err) = &failures[0];
            assert_eq!(*op_idx, 0);
            match err {
                SegmentMutationErrorKind::RemovalTargetsPending {
                    op_index,
                    kind: failed_kind,
                } => {
                    assert_eq!(*op_index, 0);
                    assert_eq!(
                        *failed_kind, kind,
                        "kind mismatch in rejection for {op:?}: expected {kind:?} got {failed_kind:?}",
                    );
                }
                other => panic!("expected RemovalTargetsPending for {op:?}, got {other:?}",),
            }
            // Confirm the ref was NOT rewritten — every Remove* should
            // be left as PendingInScheduled so the cascade filter drops
            // the op.
            assert!(
                matches!(
                    &ops[0],
                    SegmentOp::RemoveFactory {
                        factory: FactoryIdRef::PendingInScheduled { .. },
                        ..
                    } | SegmentOp::RemoveStorage {
                        storage: factory_core::world::StorageIdRef::PendingInScheduled { .. },
                        ..
                    } | SegmentOp::RemoveRouter {
                        router: factory_core::world::RouterIdRef::PendingInScheduled { .. },
                        ..
                    } | SegmentOp::RemoveSlotBank {
                        bank: factory_core::world::SlotBankIdRef::PendingInScheduled { .. },
                        ..
                    } | SegmentOp::RemoveBelt {
                        belt: factory_core::world::BeltIdRef::PendingInScheduled { .. },
                    } | SegmentOp::RemoveFluidNode {
                        node: factory_core::world::FluidNodeIdRef::PendingInScheduled { .. },
                    } | SegmentOp::RemoveTank {
                        tank: factory_core::world::FluidTankIdRef::PendingInScheduled { .. },
                    } | SegmentOp::RemovePassiveFluidSource {
                        source: factory_core::world::PassiveFluidSourceIdRef::PendingInScheduled { .. },
                    },
                ),
                "rejection ran AFTER rewrite for {op:?}: ref is no longer PendingInScheduled in {:?}",
                ops[0],
            );
        }
    }

    /// `RemoveBelt` with an `External` ref must pass through the
    /// resolver untouched (no failures). Regression for the rejection
    /// landing too aggressively — Remove* with a real entity ref is
    /// the supported call shape.
    #[test]
    fn remove_belt_with_external_ref_passes_through() {
        use factory_core::world::BeltIdRef;
        use factory_types::{BeltGeneration, BeltId};
        let segment_id = SegmentId::new(1, 0);
        let mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut ops = vec![SegmentOp::RemoveBelt {
            belt: BeltIdRef::External {
                id: BeltId(99),
                generation: BeltGeneration::from_raw(4),
            },
        }];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, segment_id);
        assert!(
            failures.is_empty(),
            "Remove* with External should pass through, got {failures:?}",
        );
        match &ops[0] {
            SegmentOp::RemoveBelt {
                belt: BeltIdRef::External { id, generation },
            } => {
                assert_eq!(*id, BeltId(99));
                assert_eq!(generation.raw(), 4);
            }
            other => panic!("expected RemoveBelt(External) unchanged, got {other:?}"),
        }
    }

    /// `RemoveStation` with `External` regression — the most complex
    /// Remove* variant in the wire family. Pairs with the parameterized
    /// rejection test above to ensure External + cascade still works.
    #[test]
    fn remove_station_with_external_ref_passes_through() {
        use factory_core::world::SlotBankIdRef;
        use factory_types::{SlotBankGeneration, SlotBankId};
        let segment_id = SegmentId::new(1, 0);
        let mirror: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let mut ops = vec![SegmentOp::RemoveSlotBank {
            bank: SlotBankIdRef::External {
                id: SlotBankId(7),
                generation: SlotBankGeneration::from_raw(2),
            },
            cascade: true,
        }];
        let failures = resolve_cross_batch_refs(&mut ops, &mirror, segment_id);
        assert!(
            failures.is_empty(),
            "Remove* with External should pass through, got {failures:?}",
        );
        match &ops[0] {
            SegmentOp::RemoveSlotBank {
                bank: SlotBankIdRef::External { id, generation },
                cascade,
            } => {
                assert_eq!(*id, SlotBankId(7));
                assert_eq!(generation.raw(), 2);
                assert!(*cascade);
            }
            other => panic!("expected RemoveSlotBank(External) unchanged, got {other:?}"),
        }
    }
}
