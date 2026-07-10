//! Protocol messages for mutation requests and responses.
//!
//! These types define the wire format for client-initiated mutations
//! (building placement, removal, recipe changes) and server responses
//! (scheduling, application results, rejections).
//!
//! # Message Flow
//!
//! 1. Client sends `SegmentMutationRequest` with operations + metadata
//! 2. Server validates and schedules → broadcasts `SegmentMutationScheduled` to all clients
//!    (or sends `SegmentMutationRejected` to originating client)
//! 3. At `apply_at_tick`, server applies mutation → includes `AppliedSegmentMutation` in `ServerTick`
//! 4. All clients apply the same mutation at the same tick (deterministic)

use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};
use factory_core::world::{ItemLossReport, MutationError, SegmentMutationBatch};
use factory_types::{
    BeltId, EntityKind, FactoryId, FluidNodeId, FluidTankId, PassiveFluidSourceId, PowerBufferId,
    RouterId, SegmentId, SlotBankId, StorageId, Ticks,
};
use rkyv::{Archive, Deserialize, Serialize};

// Re-export the shared wire IR + executor so callers that reach for
// `factory_protocol::mutation::{SegmentOp, apply_ops_to_mutation,
// validate_wire_ops}` don't have to know the definitions now live in
// factory-core. Keeping the re-export here also avoids a wire-level crate
// boundary hop for consumers that already import from this module.
pub use factory_core::world::{
    CompileRejectionKind, OpResult, SegmentOp, WireCascadeReason, WireRefKind, WireStaleRefDetail,
    WireValidationError, apply_ops_to_batch, apply_ops_to_mutation, build_pending_remap_tables,
    collect_wire_validation_failures, invert_pending_remap, remap_pending_refs_in_op,
    validate_wire_ops,
};

/// Build `SegmentIdMappings` from a [`CommitResult`], pairing each real id with
/// the generation its per-array sidecar held at allocation time. The
/// resulting mapping is keyed by **builder kind-position**, which is the
/// same as the original wire kind-position when no `Add*` op was
/// filtered before the builder ran. Use this overload when no remap
/// took place (no wire-layer filter ran, or the filter dropped no
/// `AddEdge` / `AddTank` ops). Otherwise call
/// [`build_id_mappings_remapped`] with inverse remap tables so cross-
/// batch refs (`PendingInScheduled.op_index`) resolve against the
/// original wire kind-position.
///
/// Every pending id in a `{kind}_id_map` must have a matching entry in
/// `{kind}_generations` — populated in the same `add_*_to_segment`
/// helpers that populate the id maps. A missing entry is a builder bug;
/// the panic below catches it loudly. Silently defaulting to generation
/// 0 would produce wire mappings that pass validation on fresh slots
/// but break the moment a slot is reused.
///
/// Pure function of `CommitResult` — no server/client state. Both the
/// server's post-apply broadcast path and the client's local
/// [`crate::resolver::HandleMappingLookup`] mirror call this. The
/// returned per-kind `Vec`s are sorted by `pending_index` so the
/// structure is byte-identical across participants under the
/// lockstep contract — the underlying `{kind}_id_map` HashMaps use
/// `RandomState` with process-local seeds, so raw iteration order is
/// nondeterministic and would diverge the serialized form even when
/// the contents agree.
///
/// [`CommitResult`]: factory_core::world::CommitResult
pub fn build_id_mappings(result: &factory_core::world::CommitResult) -> SegmentIdMappings {
    build_id_mappings_remapped(result, &[], &[])
}

/// Like [`build_id_mappings`] but applies inverse remap tables so the
/// `pending_index` of every belt / fluid-tank tuple is the **original
/// wire kind-position**, not the post-filter builder position.
///
/// `belt_inverse[N]` is the original wire kind-position (i.e., index of
/// the N-th surviving `AddEdge` in the pre-filter batch); `tank_inverse`
/// is the same shape for `AddTank`. Both are produced by
/// [`invert_pending_remap`] from the tables that
/// [`build_pending_remap_tables`] returns. Empty tables behave as the
/// identity map (no remap), so callers that don't filter can pass
/// `&[]` for either.
///
/// Required for cross-batch ref correctness: the resolver
/// (`crate::resolver::resolve_cross_batch_refs`) compares
/// `PendingInScheduled.op_index` against the tuple's first field. That
/// op_index is in original-wire kind-space (the user wrote it against
/// the wire batch they submitted, not the post-filter batch the server
/// applied). Without remapping the keys here, a future batch's ref
/// would land on the wrong belt / tank when an earlier `AddEdge` /
/// `AddTank` was filtered.
pub fn build_id_mappings_remapped(
    result: &factory_core::world::CommitResult,
    belt_inverse: &[u16],
    tank_inverse: &[u16],
) -> SegmentIdMappings {
    /// Walk a position-indexed slot vec and collect successful adds.
    /// `translate` rewrites a builder kind-position into the original
    /// wire kind-position so cross-batch refs from later batches resolve
    /// against the wire-side numbering the user wrote (only meaningful
    /// for `belts` / `fluid_tanks`, which can be filtered by the wire
    /// pre-pass; other kinds pass identity via empty inverse).
    fn collect<I: Copy, G: Copy + Into<u16>>(
        slots: &[Option<(I, G)>],
        translate: impl Fn(u16) -> u16,
    ) -> Vec<(u16, I, u16)> {
        slots
            .iter()
            .enumerate()
            .filter_map(|(builder_pos, slot)| {
                slot.as_ref().map(|(id, generation)| {
                    (translate(builder_pos as u16), *id, (*generation).into())
                })
            })
            .collect()
    }
    let translate = |inverse: &[u16], builder_pos: u16| -> u16 {
        if inverse.is_empty() {
            builder_pos
        } else {
            *inverse
                .get(builder_pos as usize)
                .expect("builder kind-position must be in range of the inverse remap table")
        }
    };
    SegmentIdMappings {
        factories: collect(&result.added_factories, |p| p),
        storages: collect(&result.added_storages, |p| p),
        routers: collect(&result.added_routers, |p| p),
        belts: collect(&result.added_belts, |p| translate(belt_inverse, p)),
        slot_banks: collect(&result.added_slot_banks, |p| p),
        fluid_nodes: collect(&result.added_fluid_nodes, |p| p),
        fluid_tanks: collect(&result.added_fluid_tanks, |p| translate(tank_inverse, p)),
        fluid_sources: collect(&result.added_fluid_sources, |p| p),
        power_buffers: collect(&result.added_power_buffers, |p| p),
    }
}

// =============================================================================
// Shared apply pipeline
// =============================================================================

/// Outcome of running [`apply_wire_segment_batch`] against a segment.
///
/// The pipeline is best-effort: per-op failures populate [`Self::failures`]
/// but the segment commits all successfully-applied ops and is left in a
/// valid state. Callers handle their own broadcast / cache-sync /
/// handle-mappings storage on top of this result.
#[derive(Debug)]
pub struct WireApplyOutcome {
    /// Builder commit result. Successful ops update the segment;
    /// `removed_*` / `item_loss` carry side effects.
    pub commit_result: factory_core::world::CommitResult,
    /// Pending→real id mappings, keyed by **original wire kind-position**
    /// for belt and fluid-tank entries. Other kinds keep builder
    /// kind-position == wire kind-position because their `Add*` ops can't
    /// be filtered.
    pub id_mappings: SegmentIdMappings,
    /// All per-op failures keyed by the original wire batch index, with
    /// `is_dependency_failure` distinguishing direct failures from
    /// in-batch cascades.
    pub failures: Vec<(u32, OperationFailureInfo)>,
    /// Per-op synchronous return values, length equal to the original
    /// wire batch size and indexed by **original wire op_index**. Re-
    /// keyed from `commit_result.op_results` (which is keyed by
    /// apply-time op_index) via the same `original_op_index_for` shim
    /// the failure pipeline uses. Dropped/failed ops stay `None`.
    pub op_results: Vec<Option<OpResult>>,
}

/// Categorizes hard apply-time errors that abort the whole batch.
/// Per-op failures live in [`WireApplyOutcome::failures`] instead.
#[derive(Debug)]
pub enum WireApplyError {
    /// Target segment isn't in the universe at apply time.
    SegmentMissing,
}

/// Single source of truth for the wire-mutation apply pipeline. Called
/// by both server (`apply_single_mutation`) and client
/// (`apply_scheduled_mutations_impl`) so they apply byte-identical
/// effective ops to byte-identical segment state — load-bearing for
/// lockstep determinism.
///
/// Pipeline:
///
/// 1. Cross-batch resolver: rewrites `PendingInScheduled` → `External`
///    via `handle_lookup`. Unresolvable refs go to per-op failures.
/// 2. Wire validation: checks `External` generation claims against
///    the universe's per-array sidecars. Stale refs go to per-op
///    failures. `SegmentMissing` aborts.
/// 3. Cascade + remap: drops ops that failed (1) or (2), rewrites
///    surviving `BeltIdRef::Pending` / `FluidTankIdRef::Pending` to
///    their post-filter kind-positions, and surfaces dropped-target
///    refs as `is_dependency_failure: true` cascades.
/// 4. Apply: lowers the post-filter `effective_ops` into a
///    `SegmentMutationBatch` via `apply_ops_to_batch`, then submits it
///    through `spatial.commit_segment_batch_paired_scheduled` (the
///    paired commit mirrors station lifecycle into the spatial-owned
///    `SegmentStationSpatialIndex`; the SCHEDULED context lets slot
///    retypes through the op-gate — gameplay reconfigs ride the
///    wire, which always schedules).
/// 5. Re-key: builds `SegmentIdMappings` keyed by original wire kind-position
///    so cross-batch refs from later batches resolve correctly.
///
/// All four failure sources land in `failures` keyed by the original
/// wire batch index — consumers can correlate against the pre-rewrite
/// `SegmentOp` slice they broadcast / received.
pub fn apply_wire_segment_batch<H: crate::resolver::HandleMappingLookup>(
    universe: &mut factory_core::world::Universe,
    hook: &mut dyn factory_composition::ScheduledApplyHook,
    handle_lookup: &H,
    segment_id: SegmentId,
    mut operations: Vec<SegmentOp>,
    reconfig_rejected: &[(u32, Ticks)],
) -> Result<WireApplyOutcome, WireApplyError> {
    use factory_core::world::FailureKind;

    // 1. Cross-batch resolver pre-pass. Plumb `segment_id` so the
    //    resolver can enforce same-segment cross-batch refs
    //    (server-roadmap.md §6.3) and surface cross-scope refs as
    //    `CrossScopeRef`.
    let unresolved_failures =
        crate::resolver::resolve_cross_batch_refs(&mut operations, handle_lookup, segment_id);

    // 2. Wire-validation pre-pass.
    let wire_failures = collect_wire_validation_failures(universe, segment_id, &operations);
    if wire_failures
        .iter()
        .any(|e| matches!(e, WireValidationError::SegmentMissing))
    {
        return Err(WireApplyError::SegmentMissing);
    }

    // 3. Cascade + remap. Walk the operations once, categorizing each
    //    by op_index without materializing a `dropped` HashSet — `is_dropped`
    //    folds the two filter sources into a single closure.
    let is_dropped = |i: usize| -> bool {
        wire_failures
            .iter()
            .any(|e| matches!(e, WireValidationError::StaleRef { op_index, .. } if *op_index == i))
            || unresolved_failures
                .iter()
                .any(|(idx, _)| *idx as usize == i)
            // Accept-gate-rejected ops (reconfiguration conflict): the
            // server marked these at accept; skip + report as a per-op failure
            // (best-effort apply). Wire-carried, so all peers drop the same set.
            || reconfig_rejected.iter().any(|(idx, _)| *idx as usize == i)
    };
    let (belt_remap, tank_remap) = build_pending_remap_tables(&operations, &is_dropped);

    let cap = operations.len();
    let mut effective_ops: Vec<SegmentOp> = Vec::with_capacity(cap);
    let mut original_op_index_for: Vec<usize> = Vec::with_capacity(cap);
    let mut cascade_failures: Vec<(u32, OperationFailureInfo)> = Vec::new();
    for (i, mut op) in operations.into_iter().enumerate() {
        if is_dropped(i) {
            continue;
        }
        match remap_pending_refs_in_op(&mut op, &belt_remap, &tank_remap) {
            Ok(()) => {
                effective_ops.push(op);
                original_op_index_for.push(i);
            }
            Err(reason) => cascade_failures.push((
                i as u32,
                OperationFailureInfo {
                    reason: reason.to_string(),
                    is_dependency_failure: true,
                    detail: None,
                },
            )),
        }
    }

    // 4. Apply via the segment builder. Build the batch outside the
    // segment lock — wire ops carry no immediate-op variants, so the
    // owned-batch path is sufficient and minimises the lock-holding
    // window to commit only.
    let mut batch = SegmentMutationBatch::new();
    apply_ops_to_batch(&mut batch, &effective_ops);
    // Route through the addon's
    // paired commit hook so the addon-owned per-segment index (the
    // spatial `SegmentStationSpatialIndex`) mirrors any station
    // adds/removes in lockstep with core. This is the shared
    // scheduled-apply executor (server scheduled-apply + the client
    // mutation pump both reach here), so it drives the SCHEDULED op-context:
    // station-slot retypes ride the wire, which always schedules,
    // so they are accepted here — the direct (0-lead) commit path rejects
    // them. The hook (`ScheduledApplyHook`, core-typed) replaces the former
    // direct `factory_drone::SpatialSim` edge.
    let result = hook.commit_segment_batch_scheduled(universe, segment_id, batch);
    let (commit_result, builder_failures) = match result {
        Some(Ok(r)) => (r, Vec::new()),
        Some(Err(cf)) => (cf.partial_result, cf.failures),
        None => return Err(WireApplyError::SegmentMissing),
    };

    // 5. Re-key id_mappings against original wire kind-positions.
    let belt_inverse = invert_pending_remap(&belt_remap);
    let tank_inverse = invert_pending_remap(&tank_remap);
    let id_mappings = build_id_mappings_remapped(&commit_result, &belt_inverse, &tank_inverse);

    // 6. Aggregate per-op failures (all keyed by original wire index).
    let mut failures: Vec<(u32, OperationFailureInfo)> = Vec::with_capacity(
        wire_failures.len()
            + builder_failures.len()
            + unresolved_failures.len()
            + cascade_failures.len(),
    );
    failures.extend(wire_failures.iter().filter_map(|e| match e {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => Some((
            *op_index as u32,
            OperationFailureInfo {
                reason: format!("stale {kind:?} ref: {error:?}"),
                is_dependency_failure: false,
                detail: None,
            },
        )),
        WireValidationError::SegmentMissing => None,
    }));
    failures.extend(builder_failures.iter().map(|(post_idx, failure)| {
        // `original_op_index_for` is built in lockstep with `effective_ops`,
        // so `post_idx` is in range by construction. Use `expect` so a
        // future regression where the builder reports out-of-range op_index
        // surfaces loudly rather than silently misattributing the failure.
        let original_idx = original_op_index_for
            .get(*post_idx)
            .copied()
            .expect("builder op_index must be in range of the effective_ops vec");
        (
            original_idx as u32,
            OperationFailureInfo {
                reason: failure.error.to_string(),
                is_dependency_failure: failure.kind == FailureKind::DependencyFailed,
                // Structured detail for a cap failure; `None` for every
                // other error, including the dependency-cascade victims of a
                // cap-failed op (their `failure.error` is the dependency miss,
                // not the cap).
                detail: operation_failure_detail(&failure.error),
            },
        )
    }));
    failures.extend(unresolved_failures.into_iter().map(|(idx, kind)| {
        (
            idx,
            OperationFailureInfo {
                reason: format!("{kind:?}"),
                is_dependency_failure: false,
                detail: None,
            },
        )
    }));
    failures.extend(cascade_failures);

    // Report each accept-gate-rejected op as a per-op failure (it was
    // skipped above via `is_dropped`). Skip any index already failed for
    // another reason to avoid a duplicate entry. `retry_after` is the tick the
    // conflicting reconfiguration applies — the unit is free after it.
    for &(idx, retry_after) in reconfig_rejected {
        if !failures.iter().any(|(i, _)| *i == idx) {
            failures.push((
                idx,
                OperationFailureInfo {
                    reason: format!("bank slot is reconfiguring; retry after tick {retry_after}"),
                    is_dependency_failure: false,
                    detail: None,
                },
            ));
        }
    }

    // 7. Re-key `op_results` from apply-time op_index (the position in
    //    `effective_ops`) back to original wire op_index, mirroring the
    //    builder-failure re-keying above. Dropped/failed ops stay `None`
    //    in the output. Length matches the original wire batch length
    //    (`cap`); consumers compose against `AppliedSegmentMutation.operations`,
    //    which is the same length.
    let mut op_results: Vec<Option<OpResult>> = Vec::with_capacity(cap);
    op_results.resize_with(cap, || None);
    // `commit_result.op_results` is keyed by apply-time op_index — i.e.
    // the position in the `pending` queue `commit_inner` walked. Wire
    // apply enqueues `effective_ops` into a fresh batch, so apply-time
    // op_index matches `effective_ops` index, which `original_op_index_for`
    // maps back to original wire op_index.
    for (post_idx, slot) in commit_result.op_results.iter().enumerate() {
        if let Some(result) = slot.clone() {
            let original_idx = original_op_index_for
                .get(post_idx)
                .copied()
                .expect("op_results post_idx must be in range of effective_ops");
            op_results[original_idx] = Some(result);
        }
    }

    Ok(WireApplyOutcome {
        commit_result,
        id_mappings,
        failures,
        op_results,
    })
}

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a mutation on a segment.
///
/// The client does NOT apply this locally — it waits for the server's
/// `SegmentMutationScheduled` response. The game frontend MAY show a ghost/placeholder
/// visual, but that is purely cosmetic (not managed by factory-lib).
///
/// Commit semantics are best-effort per-op: the server applies every op
/// that validates at apply time, and any that fail surface in
/// [`AppliedSegmentMutation::operation_failures`]. There is no all-or-nothing
/// mode — upper layers that want all-or-nothing guarantees must
/// construct batches they've already locally validated, or treat any
/// non-empty `operation_failures` as a full-batch failure themselves.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SegmentMutationRequest {
    /// Client-local ID for matching the server's response.
    /// Monotonically increasing per client session.
    pub request_id: u64,
    /// Which segment to mutate.
    pub segment_id: SegmentId,
    /// The requested mutation operations.
    pub operations: Vec<SegmentOp>,
}

// `SegmentOp` lives in `factory_core::world::wire_ops`; re-exported at the
// top of this module so existing `factory_protocol::mutation::SegmentOp`
// paths keep working.

// =============================================================================
// Server → All Clients (broadcast)
// =============================================================================

/// Server confirms a mutation and schedules it for all clients.
///
/// Broadcast to ALL clients. The originating client (if any) matches by
/// `request_id` and treats it as an ack; other clients queue the entry
/// for apply. Non-originators can also inspect [`Self::origin`] to
/// distinguish player-driven mutations from server-driven ones.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SegmentMutationScheduled {
    /// Echoed from the originating client's request. `0` for server-
    /// originated mutations that have no request_id to echo (clients
    /// should rely on [`Self::origin`] instead of matching request_id
    /// for server-origin entries).
    pub request_id: u64,
    /// Unique identifier for this scheduled entry. Used by
    /// [`crate::CancelScheduledMutation`] to name the entry for cancel
    /// and by `FactoryIdRef::PendingInScheduled` (and siblings) for
    /// cross-batch entity resolution.
    pub handle: ScheduledMutationHandle,
    /// Origin of this scheduled mutation. `Client(ClientId)` for player-
    /// initiated submissions; `Server` for upper-layer-game-rules /
    /// construction-drone / NPC / timed-event mutations injected via
    /// `ServerSubsystem::schedule_server_mutation`.
    pub origin: ScheduledMutationOrigin,
    /// Which segment is being mutated.
    pub segment_id: SegmentId,
    /// The operations being performed (same as request, possibly normalized).
    pub operations: Vec<SegmentOp>,
    /// Operations the server's accept-gate rejected because they
    /// targeted a unit with a pending reconfiguration: `(original op index,
    /// retry_after_tick)`. These ops are **skipped at apply** and reported as
    /// `AppliedSegmentMutation::operation_failures` (best-effort apply); the
    /// rest of the batch applies. Empty for the common case. Rides the wire so
    /// every peer skips the **same** ops deterministically — the conflict is a
    /// server-only-lock decision made at accept, and the lock is gone by apply,
    /// so peers cannot re-derive it. See `docs/claude/reconfiguration-lockout.md`.
    pub reconfig_rejected: Vec<(u32, Ticks)>,
    /// Tick when the server validated and accepted the mutation.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the mutation. At the earliest
    /// `accepted_at_tick + min_apply_latency` (the lead-time
    /// floor, default 3); further in the future for a larger configured
    /// floor or per-mutation delay.
    pub apply_at_tick: Ticks,
}

impl factory_types::ScheduledMutation for SegmentMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

/// A mutation that has been applied by the server at the current tick.
///
/// Included in `ServerTick::segment_mutations_applied` for the tick when the mutation
/// takes effect. Contains ID mappings so clients can resolve pending IDs
/// to actual entity IDs assigned by the server.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedSegmentMutation {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// The [`ScheduledMutationHandle`] this apply belongs to. Carries
    /// the same value that was broadcast via
    /// [`SegmentMutationScheduled::handle`]. Lets non-originating clients
    /// correlate the authoritative `id_mappings` against the entry
    /// they locally populated in `handle_mappings`, so a lockstep
    /// divergence surfaces immediately at apply time (instead
    /// of waiting for the next checksum cadence or a later
    /// cross-batch-ref resolution failure).
    pub handle: ScheduledMutationHandle,
    /// Which segment was mutated.
    pub segment_id: SegmentId,
    /// The operations that were applied.
    pub operations: Vec<SegmentOp>,
    /// Mapping from pending indices to actual entity IDs.
    pub id_mappings: SegmentIdMappings,
    /// Report of any items lost during removal operations.
    pub item_loss: ItemLossReport,
    /// Per-operation failures. Each entry is `(op_index, failure_info)`
    /// where `op_index` is the position in `operations`. Empty if every
    /// op committed cleanly.
    pub operation_failures: Vec<(u32, OperationFailureInfo)>,
    /// Per-op synchronous return values, indexed by **broadcast wire
    /// op_index** (i.e. the position in [`Self::operations`]). Length
    /// equals `operations.len()`. `Some(OpResult::*)` for ops that
    /// produced a sync return value (e.g. `storage_pull` →
    /// `OpResult::StoragePull(Vec<MultiStack>)`); `None` otherwise.
    ///
    /// **Disambiguation contract**: a `None` slot means either (a) the
    /// op succeeded but had no sync return value (e.g. queued config
    /// ops like `SetSlotMode`), or (b) the op was dropped /
    /// failed at apply time. Consult [`Self::operation_failures`] —
    /// if `op_index` appears there, the op didn't apply; otherwise it
    /// applied with no result. Ops that *do* emit a result will
    /// always have `Some(OpResult)` on success, so for those a `None`
    /// slot unambiguously means "didn't apply."
    ///
    /// **Re-keying note**: the in-process `CommitResult.op_results`
    /// is keyed by apply-time op_index (post-categorize order);
    /// `apply_wire_segment_batch` re-keys to broadcast op_index for
    /// this field. Mirrors the existing
    /// [`Self::operation_failures`] keying contract.
    pub op_results: Vec<Option<OpResult>>,
}

/// Describes why a single operation failed during apply.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct OperationFailureInfo {
    /// Human-readable description of the error. A diagnostic/log line — its
    /// exact text is **not** a wire contract; match on [`Self::detail`] for
    /// programmatic handling.
    pub reason: String,
    /// Whether this was a direct failure or cascaded from a dependency.
    pub is_dependency_failure: bool,
    /// Structured error kind, when one is available. Populated today for
    /// [`SegmentMutationErrorKind::EntityCapExceeded`] — so an embedder's
    /// entity-limit UI can read the `EntityKind` without parsing `reason` — and
    /// [`SegmentMutationErrorKind::CompileRejected`] — the compact
    /// first-error-kind + count of a rejected `CompileSegment`; every other
    /// failure producer leaves this `None`. A dependency-cascade victim of a
    /// cap-failed op keeps `None` — its own error is the dependency miss, not
    /// the cap, so the structured detail is not propagated down the cascade.
    pub detail: Option<SegmentMutationErrorKind>,
}

/// Maps a core [`MutationError`] to the structured wire detail carried on
/// [`OperationFailureInfo::detail`]. Two errors have a structured wire twin
/// today: [`MutationError::EntityCapExceeded`] and
/// [`MutationError::CompileRejected`]; every other error surfaces
/// through the human-readable `reason` alone, so this returns `None` for them.
fn operation_failure_detail(error: &MutationError) -> Option<SegmentMutationErrorKind> {
    match error {
        MutationError::EntityCapExceeded { kind } => {
            Some(SegmentMutationErrorKind::EntityCapExceeded { kind: *kind })
        }
        MutationError::CompileRejected { first, error_count } => {
            Some(SegmentMutationErrorKind::CompileRejected {
                first: *first,
                error_count: *error_count,
            })
        }
        _ => None,
    }
}

/// Mapping from pending ids to `(pending_index, actual_id, generation)`.
///
/// `pending_index` is the 0-based index within the `operations` list for
/// `Add*` ops of that kind. For example, if `operations` contains two
/// `AddFactory` ops, the first gets `pending_index = 0` and the second gets
/// `pending_index = 1`. The index matches the `u16` inside the corresponding
/// `Pending*Id` produced by the builder.
///
/// `generation` is the per-array sidecar value captured at the moment the
/// entity was allocated. Clients record it alongside the id so later wire
/// mutations that reference the entity as `External { id, generation }`
/// carry the claim needed by `validate_wire_ops`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct SegmentIdMappings {
    pub factories: Vec<(u16, FactoryId, u16)>,
    pub storages: Vec<(u16, StorageId, u16)>,
    pub routers: Vec<(u16, RouterId, u16)>,
    pub belts: Vec<(u16, BeltId, u16)>,
    pub slot_banks: Vec<(u16, SlotBankId, u16)>,
    /// Fluid-node id mappings. The third tuple element is the slot's
    /// generation (`FluidNodeGeneration` lowered to `u16`): `0` for a fresh
    /// slot, bumped for a reused (freed-then-readded) slot. Clients record it
    /// and supply it back via `FluidNodeIdRef::External { id, generation }` so
    /// later wire ops pass `validate_wire_ops`.
    pub fluid_nodes: Vec<(u16, FluidNodeId, u16)>,
    /// Fluid-tank id mappings. Clients record the third tuple element (the
    /// per-slot generation) and supply it back via
    /// `FluidTankIdRef::External { id, generation }` so later wire ops pass
    /// `validate_wire_ops`.
    pub fluid_tanks: Vec<(u16, FluidTankId, u16)>,
    /// Passive-fluid-source id mappings. The third tuple element is the
    /// per-slot generation; used by `{Remove,Attach,Detach}PassiveFluidSource`
    /// wire ops that cite the generation on `External` refs.
    pub fluid_sources: Vec<(u16, PassiveFluidSourceId, u16)>,
    /// Consumer-agnostic power-buffer id mappings. The third
    /// tuple element is the per-slot generation; clients record it and
    /// supply it back on `PowerBufferIdRef::External` refs (and on the
    /// world-tier `PowerTopologyOp::{Attach,Detach}PowerBuffer` claims).
    pub power_buffers: Vec<(u16, PowerBufferId, u16)>,
}

/// Out-of-band outcome returned by [`apply_universe_op`]. Carries
/// post-apply facts that aren't part of the wire-broadcast
/// `AppliedUniverseMutation` payload but that callers need to drive
/// downstream cleanup.
///
/// Today the only populated field is [`Self::world_removed`], set when
/// [`UniverseOp::RemoveWorld`] applies. The client-side caller
/// (`apply_scheduled_universe_mutations_impl` in `factory-client`)
/// consumes this to run `on_world_removed_inner` against its
/// `SimState` / `ClientServices`; the server-side caller uses it to
/// drive the `assigned_worlds` scrub + `SendWorldUnsubscribed` emit
/// without a pre-apply peek at the op.
///
/// Not on the wire — pure function return. Future universe ops that
/// mint ids would add new fields here without a wire change to
/// `AppliedUniverseMutation`.
#[derive(Debug, Clone, Default)]
pub struct UniverseOpOutcome {
    /// Set by [`UniverseOp::RemoveWorld`] when the world was
    /// locally present pre-apply and got dropped. Carries the
    /// segment list of the removed world so callers can drive
    /// per-segment bookkeeping cleanup (client-side caches,
    /// handle-mapping scrub) without re-deriving from a now-gone
    /// world.
    pub world_removed: Option<factory_core::world::RemovedWorldCache>,
}

// =============================================================================
// Universe-tier mutation lifecycle (server-origin only)
// =============================================================================

/// Universe-scoped operations applied at universe granularity (not
/// per-world, not per-segment). Server-origin only — there is no client
/// request/reject path because the upper-layer game logic owns when a
/// universe op fires.
///
/// Every variant is server-origin and applies at a future tick
/// deterministically across server + every client (the lockstep
/// contract). The enum is `#[non_exhaustive]` so new per-slice ops can
/// land without re-touching downstream matches. See
/// [`docs/claude/server-roadmap.md`](../../../docs/claude/server-roadmap.md)
/// §6.4 and [`docs/claude/universe-mutation-audit.md`](../../../docs/claude/universe-mutation-audit.md)
/// for the per-slice op inventory.
///
/// Cancellation: server-origin universe ops can be cancelled via
/// [`crate::CancelScheduledMutation`] like the segment / power-topology
/// tiers; the [`crate::Cancelled`] broadcast carries the same handle.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UniverseOp {
    /// Sets or removes the cap for a research type.
    /// `Some(cap)` sets to that value; `None` removes the cap entirely.
    ///
    /// **Wake decoupling**: the apply path calls
    /// [`factory_core::world::Universe::set_research_cap`] /
    /// [`factory_core::world::Universe::remove_research_cap`] for the
    /// cap update only — it does *not* wake research factories. The
    /// follow-up wake fires in the
    /// `Self::UpdateResearchBlocked` apply after the server's pure-
    /// function `proposed_research_blocked_bitmap` detection picks up
    /// the cap change.
    SetResearchCap {
        rt: factory_types::ResearchTypeId,
        cap: Option<u64>,
    },
    /// Server-derived bitmap of research types whose caps
    /// currently block production. Mutates
    /// `Universe::research_blocked_bitmap` deterministically across
    /// server + every client at the same apply tick.
    ///
    /// **Server-origin only.** The server detects bitmap-flip events
    /// after each tick's mutation apply pass (cap changes from
    /// [`Self::SetResearchCap`], accumulator changes from segment
    /// production) by diffing
    /// [`factory_core::world::Universe::proposed_research_blocked_bitmap`]
    /// against the current authoritative bitmap; if they differ, the
    /// server schedules this op with `apply_delay = effective_floor`.
    ///
    /// **Server-side revalidation**: apply checks the
    /// current proposed bitmap matches the bundled value and drops
    /// the op as a no-op if state moved during the apply window
    /// (e.g. a drain landed first). The next tick's detection
    /// schedules a fresh op.
    ///
    /// **Client-side trust-mode**: clients with partial subscriptions
    /// see only a subset of the accumulator (their assigned worlds'
    /// contributions), so their locally-computed proposed bitmap may
    /// not match the server's. Clients skip revalidation and apply
    /// the bundled bitmap unconditionally — the per-world `state_hash`
    /// still matches because the bitmap field is universe-tier (not
    /// per-world state).
    UpdateResearchBlocked {
        bitmap: factory_core::utils::PackedBitmap,
    },
    /// Destructively remove a world from the universe.
    /// Runs the station-removal cascade for every station in every
    /// segment of the world (emits `DemandExpired` events for
    /// in-flight flights touching those stations) and then drops the
    /// world via
    /// [`factory_core::world::Universe::remove_world_cache`]. Drone
    /// networks survive (universe-scoped; some networks may still
    /// serve stations in remaining worlds); `active_flights` entries
    /// that touched the removed world's segments are left intact
    /// (render-only registry; readers no-op on missing segments).
    ///
    /// Cross-world flights cascade per disposition: src ∈ removed
    /// world becomes `OwnerKilledOutbound` (drone gone); dst ∈
    /// removed world becomes `Converted` (drone returns home empty).
    /// Intra-world `DemandExpired` events (demander segment ∈
    /// removed world) are filtered before queue insertion since
    /// their target segment is about to be dropped.
    ///
    /// **Server-origin only.** Embedder game logic invokes
    /// `ServerSubsystem::schedule_server_universe_mutation` (defined
    /// in `factory-server`) when a world is destroyed in game state.
    /// The server's apply path additionally scrubs every client's
    /// `assigned_worlds` and emits a [`crate::WorldUnsubscribed`]
    /// with [`crate::UnsubscribeReason::WorldRemoved`] per affected
    /// client.
    RemoveWorld { world_id: factory_types::WorldId },
    /// Replace the slot-limit config at `id` in the universe registry
    ///. The consumer is server-side game logic changing storage
    /// slot limits mid-session (the classic progression case: research
    /// raises limits); it also closes the silent-desync foot-gun the direct
    /// [`factory_core::world::Universe::set_slot_limit_config`] boot API is
    /// in networked mode.
    ///
    /// **Raise-only (v1 contract)**: applies only if `config` is a per-item
    /// raise of the registry's *current* value at apply
    /// ([`factory_core::logistics::SlotLimitConfig::is_raise_of`]). A shrink
    /// below a storage's live occupancy would trip the `sanity-check`
    /// occupancy assertions; shrink support is future work. A raced shrink
    /// (an earlier `SetSlotLimitConfig` moved the value between schedule and
    /// apply) or an out-of-bounds `id` **no-ops with a `tracing::warn!`
    /// identically on both peers** — the universe-tier failure taxonomy has
    /// no `Cancelled` escalation.
    ///
    /// **Wake**: the apply wakes every factory and belt in each segment
    /// citing `id` (blanket per-affected-segment) so a raise unblocks a
    /// stalled producer instead of leaving it silently asleep.
    SetSlotLimitConfig {
        id: factory_types::SlotLimitConfigId,
        config: factory_core::logistics::SlotLimitConfig,
    },
    /// Append a new slot-limit config to the universe registry, minting a
    /// fresh [`factory_types::SlotLimitConfigId`].
    ///
    /// **Deterministic mint, read-after-apply**: the minted id is
    /// `registry.len()` at apply. Every peer applies the same ordered op
    /// stream against registries seeded in lockstep from `UniverseContext`,
    /// so the id is identical everywhere without a wire mapping —
    /// [`AppliedUniverseMutation`] stays payload-free. The id is **readable
    /// after `apply_at_tick`** (query the registry), *not* at schedule time:
    /// a segment op citing the new id (e.g. `AddStorage`) must be submitted
    /// **after** this add applies, or the server's projected-state
    /// validation rejects it (the id does not exist yet).
    ///
    /// Pure append — validates nothing, always succeeds, never wakes
    /// (nothing cites the new id yet).
    AddSlotLimitConfig {
        config: factory_core::logistics::SlotLimitConfig,
    },
    /// Replace the universe-wide output stack-size config. Closes
    /// the same networked-mode desync foot-gun as
    /// [`factory_core::world::Universe::set_stack_size_config`].
    ///
    /// **Unrestricted**: no raise constraint (no sanity assertion ties state
    /// to stack size — a shrink only changes future belt-emission batching,
    /// and there is no "sleeping because stack size is small" state, so no
    /// wake fires). The apply arm defensively no-ops with a `tracing::warn!`
    /// on a config containing a zero value (the constructors'
    /// `debug_assert!(size > 0)` invariant is not enforced in release).
    ///
    /// **Override caveat**: entities created with an
    /// `output_stack_size_override` bake their size at creation and never
    /// observe a global change.
    SetStackSizeConfig {
        config: factory_core::logistics::StackSizeConfig,
    },
    /// Add a new **empty** world to the universe, minting a fresh
    /// [`factory_types::WorldId`]. Makes the op stream the
    /// steady-state topology channel: welcome-time `UniverseContext` is the
    /// boot snapshot; ops announce everything after — so a mid-session new
    /// world (a planet/dimension unlock, procedural expansion) reaches
    /// connected clients instead of being reachable only via reconnect.
    ///
    /// **Deterministic mint, read-after-apply** (contract): the id
    /// is [`factory_core::world::Universe::add_world_checked`]'s allocation —
    /// `DenseMap`'s lowest-free index, else `worlds.len()` — identical on
    /// every peer because each applies the same ordered op stream against a
    /// world set seeded in lockstep from `UniverseContext` (and reconciled
    /// at full resync, D9). The minted id is **readable after
    /// `apply_at_tick`** (query the universe), *not* at schedule time:
    /// [`AppliedUniverseMutation`] stays payload-free. A caller needing the
    /// id to schedule follow-on ops (an `AddWorldSegment` into the new
    /// world) submits **after** this add applies.
    ///
    /// **No auto-subscription**: clients drive subscription via the existing
    /// `SubscribeWorld` flow (`WorldNotFound` before apply, success after);
    /// no welcome-shape or `UniverseContext` re-ship changes.
    ///
    /// **Failure**: world-id-space exhaustion (65 535 live worlds — the next
    /// mint would collide with `WorldId::NONE`) no-ops with a `tracing::warn!`
    /// identically on both peers (the universe-tier taxonomy has no
    /// `Cancelled` escalation). A buggy caller gets the loud typed
    /// `ScheduleError` at schedule time.
    AddWorld {
        coords: factory_spatial::WorldCoords,
    },
    /// Add a new **empty** segment (topology shell) to `world_id`, minting a
    /// fresh [`factory_types::SegmentId`].
    ///
    /// **Payload-free by design**: the op creates
    /// only *topology* — the apply arm constructs the empty
    /// [`factory_core::world::Segment`] itself
    /// ([`factory_core::world::Segment::empty`]). *Content* rides the
    /// existing subscription-filtered, projected-state-validated segment-tier
    /// channel (`SegmentOp::Add*` batches), as mid-session entity creation
    /// always has. A populated payload citing power nodes would be validated
    /// against the target world's `power_node_graph` — which is skeletal
    /// (empty) on mirrors not subscribed to that world — so the same op would
    /// succeed on the server + subscribed clients and no-op on unsubscribed
    /// ones: non-uniform verdicts in a shared lockstep body. The empty shell
    /// reads only **universe-universal** state (worlds-map membership + the
    /// `next_segment` cursor, both context-shipped unfiltered), so verdicts
    /// are uniform by construction. Populated payloads are forward work.
    ///
    /// **Deterministic mint, read-after-apply**: the id is
    /// `SegmentId::new(next_segment, 0)` — the monotonic universe-wide cursor,
    /// never reused. Read it back after `apply_at_tick`; a segment op citing
    /// the new segment must be submitted **after** this applies (a same-tick
    /// citation is not a supported contract).
    ///
    /// **Uniform apply under partial subscription** (D4): every peer applies
    /// this unconditionally (universe ops are unfiltered by subscription).
    /// A subscriber folds the identical empty segment into `World::state_hash`
    /// → hash lockstep holds. An **unsubscribed** client materializes the
    /// new segment then goes stale (segment-tier traffic is filtered) — the
    /// established `RemoveWorld`-class harmless staleness; a later subscribe
    /// wholesale REPLACE-installs the world bundle, dropping accumulated stale
    /// segments.
    ///
    /// **Failure** (no-op-warn identically on both peers): the world was
    /// removed in the schedule→apply window (existence re-checked before
    /// `add_segment`), or segment-id-space exhaustion. Nothing else can fail
    /// — the empty shell makes the entity-cap, bank, and power-node gates
    /// vacuous.
    AddWorldSegment { world_id: factory_types::WorldId },
}

/// A universe-mutation scheduled for future application. Universally
/// broadcast (no per-world filter — universe ops affect every client).
///
/// Mirrors [`SegmentMutationScheduled`] / [`WorldMutationScheduled`](crate::power_topology::WorldMutationScheduled)
/// for the universe tier. Origin is implicitly
/// [`crate::ScheduledMutationOrigin::Server`] — universe ops are server-
/// origin only, so no `origin` field is carried on the wire.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct UniverseMutationScheduled {
    /// Unique identifier for this scheduled entry. Allocated by the
    /// server's monotonic counter, shared with the segment / power-
    /// topology tiers under [`crate::SERVER_ORIGIN_PREFIX`].
    pub handle: crate::ScheduledMutationHandle,
    /// Tick at which every participant applies this op deterministically.
    pub apply_at_tick: factory_types::Ticks,
    /// The op to apply.
    pub op: UniverseOp,
}

impl factory_types::ScheduledMutation for UniverseMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

/// A universe-mutation that has been applied at the current tick.
/// Universally broadcast.
///
/// No pending→real id mappings field today — neither
/// `SetResearchCap`, `UpdateResearchBlocked`, nor `RemoveWorld` mints
/// ids visible to clients. Future ops that mint ids will add fields
/// here (a wire bump at that time). Out-of-band post-apply facts
/// (e.g. the removed world's segments after `RemoveWorld`) flow via
/// [`UniverseOpOutcome`] rather than the wire payload.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedUniverseMutation {
    /// Echoed from the matching [`UniverseMutationScheduled::handle`].
    pub handle: crate::ScheduledMutationHandle,
    /// Tick at which this op applied.
    pub apply_at_tick: factory_types::Ticks,
}

/// Apply one [`UniverseOp`] against `universe` and return a
/// [`UniverseOpOutcome`] carrying out-of-band post-apply facts.
///
/// **Determinism contract**: every participant (server + every client)
/// must produce byte-identical universe-tier state after applying the
/// same op at the same tick. The body lives in `factory-protocol` so
/// both the server-side [`apply_pending_universe_mutations_impl`] and
/// the client-side mutation pump share one source of truth.
///
/// **Wake decoupling**: the cap setters
/// ([`factory_core::world::Universe::set_research_cap`] et al.) do
/// not wake factories internally. `apply_universe_op` mirrors that
/// contract — `SetResearchCap` is cap-update only; the follow-up wake
/// fires in the `UniverseOp::UpdateResearchBlocked` apply
/// after the proposed-bitmap detection picks up the cap change.
///
/// [`apply_pending_universe_mutations_impl`]: ../../factory_server/index.html
pub fn apply_universe_op(
    universe: &mut factory_core::world::Universe,
    hook: &mut dyn factory_composition::ScheduledApplyHook,
    op: UniverseOp,
) -> UniverseOpOutcome {
    // `UniverseOp` is `#[non_exhaustive]` for downstream consumers,
    // but this match is *inside* the defining crate so it can stay
    // exhaustive — the compiler will force a new arm here on every
    // future variant, which is what we want.
    match op {
        // Cap-only update. No wake — see method-level doc on
        // `set_research_cap` for the wake-decoupling rationale.
        UniverseOp::SetResearchCap { rt, cap } => {
            match cap {
                Some(value) => universe.set_research_cap(rt, value),
                None => universe.remove_research_cap(rt),
            }
            UniverseOpOutcome::default()
        }
        // Blocked-bitmap update with split apply semantics.
        //
        // Server (`!is_client_mirror`): revalidate. If the current
        // proposed bitmap doesn't match the bundled value, state
        // moved during the apply window (typically a drain landed
        // first) — drop the op as a no-op. The next tick's detection
        // schedules a fresh op against the new proposed bitmap.
        //
        // Client (`is_client_mirror`): trust-mode. Partial-subscription
        // clients only have a subset of the accumulator (their
        // assigned worlds' contributions), so their locally-computed
        // proposed bitmap may not match the server's. Skipping
        // revalidation and applying the bundled bitmap unconditionally
        // keeps the bitmap field in lockstep; the per-world
        // `state_hash` still matches because the bitmap is
        // universe-tier (not per-world state).
        //
        // After applying, wake research factories for newly-unblocked
        // types (1→0 transitions in the bitmap). The wake is what
        // brings factories that had hit their cap back into the active
        // queue on the tick after the cap raise / drain.
        UniverseOp::UpdateResearchBlocked { bitmap } => {
            if !hook.is_client_mirror() {
                let proposed = universe.proposed_research_blocked_bitmap();
                if proposed != bitmap {
                    // Stale: state moved during the apply window
                    // (typically a drain landed first). Drop as no-op;
                    // the next-tick detection reschedules.
                    return UniverseOpOutcome::default();
                }
            }
            // Compute the wake list against the OLD bitmap before
            // replacing — avoids a separate clone of the new bitmap.
            let mut to_wake: Vec<factory_types::ResearchTypeId> = Vec::new();
            for rt_idx in universe.research_blocked_bitmap().iter_set_bits() {
                // ResearchTypeId is u8; the bitmap is bounded at 256
                // entries. Skip-on-overflow defensively so a malformed
                // wire payload never silently aliases via `as u8`.
                if rt_idx > u8::MAX as usize {
                    continue;
                }
                if !bitmap.get(rt_idx) {
                    to_wake.push(factory_types::ResearchTypeId(rt_idx as u8));
                }
            }
            universe.replace_research_blocked_bitmap(bitmap);
            // 1→0 transitions: rt was blocked, now unblocked. Wake the
            // producers so they can re-enter the active queue.
            for rt in to_wake {
                universe.wake_research_factories(rt);
            }
            UniverseOpOutcome::default()
        }
        // Destructive world removal. The station-removal
        // cascade is server-only (the
        // drone subsystem is server-authoritative; clients are pure
        // mirrors). The server's cascade emits DemandExpired entries
        // for in-flight flights touching the removed world's
        // stations; those events flow to clients via the normal
        // `DemandExpired` wire path. The client's apply here just
        // calls `remove_world_cache` to drop the local mirror.
        //
        // The cascade emits cleanup signals for every affected flight,
        // including those whose `demander_segment` is in the world
        // being removed. Intra-W entries become graceful no-ops on
        // apply: the bucketing layer drops them (no `world_for_segment`
        // and no live `active_flights` entry once cleanup runs), and
        // `apply_demand_expired`'s `segment_arc(...)?` guard would
        // no-op anyway. Cross-world entries route to the surviving
        // endpoint's world through the per-flight broadcast filter.
        //
        // Returns the [`RemovedWorldCache`] on
        // [`UniverseOpOutcome::world_removed`] so the client caller
        // (`apply_scheduled_universe_mutations_impl`) can drive
        // `on_world_removed_inner` to scrub its `SimState` /
        // `ClientServices` bookkeeping in lockstep with the apply.
        // The server caller likewise consumes it to drive the
        // `assigned_worlds` scrub + `SendWorldUnsubscribed` emit
        // without a pre-apply op peek.
        //
        // The mirror's drone-network bookkeeping (`pending_demands` /
        // `pending_dispatches` / `supplier_cache` entries naming the
        // removed world's segments) is scrubbed inside
        // `SpatialSim::remove_world_cache` — the cancel-free half of
        // the cascade; on the server that scrub is a debug-asserted
        // no-op because the cascade above already cleared it.
        UniverseOp::RemoveWorld { world_id } => {
            // The addon owns the cascade-(server-only)-then-core-drop
            // ordering + its own cache scrub behind `on_world_removed`.
            let world_removed = hook.on_world_removed(universe, world_id);
            UniverseOpOutcome { world_removed }
        }
        // Slot-limit config replace. Apply-time is the deterministic
        // authority: re-validate against the registry AT APPLY
        // — bounds, non-zero, raise-only — because a pending earlier
        // `SetSlotLimitConfig` can move the value after the schedule-time
        // check. On any violation, no-op with a warn identically on both
        // peers (the universe tier has no `Cancelled` escalation;
        // the precedent `UpdateResearchBlocked` self-drops the same way).
        //
        // The `wake_slot_limit_config_consumers` sweep runs on
        // both peers via this shared body, so the wake set is identical at
        // the same tick — the one side effect of the op.
        UniverseOp::SetSlotLimitConfig { id, config } => {
            // Compute the verdict while borrowing the registry, then drop the
            // borrow before mutating.
            let verdict: Result<(), &'static str> = match universe.slot_limit_config(id) {
                None => Err("id out of registry bounds"),
                Some(_) if config.has_zero_value() => Err("config contains a zero value"),
                Some(old) if !config.is_raise_of(old) => {
                    Err("not a per-item raise (v1 raise-only contract)")
                }
                Some(_) => Ok(()),
            };
            match verdict {
                Ok(()) => {
                    universe.set_slot_limit_config(id, config);
                    universe.wake_slot_limit_config_consumers(id);
                }
                Err(reason) => {
                    tracing::warn!(
                        id = ?id,
                        reason,
                        "SetSlotLimitConfig rejected at apply; no-op"
                    );
                }
            }
            UniverseOpOutcome::default()
        }
        // Pure append: mints `registry.len()` as the id,
        // identical on every peer. No validation, no wake (nothing cites the
        // new id yet). The minted id is intentionally not echoed on the wire
        // — callers read it back from the registry after `apply_at_tick`.
        //
        // Deliberately *no* `has_zero_value` defense here, unlike
        // `SetSlotLimitConfig`. A silent no-op on a zero config would be
        // wrong: the append is the read-after-apply mint contract, so
        // skipping it would leave `registry.len()` unchanged and every peer
        // (and the caller) would compute the wrong id for this and every
        // later add. The config is caller-supplied and infallible-by-mint —
        // garbage-in is the caller's bug (the `SlotLimitConfig` constructors
        // `debug_assert!(value > 0)`), symmetric with the direct
        // `Universe::add_slot_limit_config` boot API, which also appends
        // unchecked. Any release-mode zero guard belongs at schedule time
        // (before an id is promised), not in this apply arm.
        UniverseOp::AddSlotLimitConfig { config } => {
            let _id = universe.add_slot_limit_config(config);
            UniverseOpOutcome::default()
        }
        // Stack-size config replace. Unrestricted (no raise
        // constraint, no wake — stack size sizes pull batches, it never
        // *blocks*). The zero-value defense is the last line before install:
        // the constructors' `debug_assert!(size > 0)` is not enforced in
        // release, and a zero stack size is not installable state.
        UniverseOp::SetStackSizeConfig { config } => {
            if config.has_zero_value() {
                tracing::warn!(
                    "SetStackSizeConfig rejected at apply: config contains a zero value; no-op"
                );
            } else {
                universe.set_stack_size_config(config);
            }
            UniverseOpOutcome::default()
        }
        // Add an empty world. Deterministic read-after-apply
        // mint via `add_world_checked` (the id-space-guarded primitive). The
        // apply reads only universe-universal state (the worlds map), so the
        // verdict is uniform on every peer (the D3 uniformity rule). The only
        // failure is world-id-space exhaustion → no-op-warn identically on
        // both peers (no `Cancelled` escalation). No spatial hook:
        // the world-position datum lives in core `World.geometry`, installed
        // by `add_world_checked` on every peer (D7).
        UniverseOp::AddWorld { coords } => {
            match universe.add_world_checked(coords) {
                Ok(_id) => {
                    // Minted; the id is read back from the universe after
                    // `apply_at_tick` (never echoed on the wire).
                }
                Err(e) => {
                    tracing::warn!(reason = %e, "AddWorld rejected at apply; no-op");
                }
            }
            UniverseOpOutcome::default()
        }
        // Add an empty segment shell to `world_id`. Step
        // order is load-bearing (see the §7 executor pitfall): (1) re-check
        // world existence — the world may have been removed in the
        // schedule→apply window, and `add_segment` panics on a missing world;
        // (2) construct the empty shell; (3) `add_segment` (its monotonic
        // cursor mints the id and its id-space gate is the only other failure
        // — vacuous entity-cap/bank/power gates on an empty segment);
        // (4) `on_segment_added(id)` so the paired addon seeds the
        // post-registration id. Every read is universe-universal (worlds-map
        // membership + the `next_segment` cursor), so the verdict + mint are
        // uniform on every peer (D3/D4).
        UniverseOp::AddWorldSegment { world_id } => {
            if !universe.world_exists(world_id) {
                tracing::warn!(
                    world_id = ?world_id,
                    "AddWorldSegment rejected at apply: world absent (removed in the \
                     schedule→apply window); no-op"
                );
                return UniverseOpOutcome::default();
            }
            match universe.add_segment(world_id, factory_core::world::Segment::empty()) {
                Ok(id) => hook.on_segment_added(universe, id),
                Err(e) => {
                    tracing::warn!(
                        world_id = ?world_id,
                        reason = ?e,
                        "AddWorldSegment rejected at apply; no-op"
                    );
                }
            }
            UniverseOpOutcome::default()
        }
    }
}

// =============================================================================
// Server → Originating Client Only
// =============================================================================

/// Server rejects a client's mutation request.
///
/// Sent only to the originating client, not broadcast.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SegmentMutationRejected {
    /// Echoed from the client's request.
    pub request_id: u64,
    /// Why the mutation was rejected.
    pub error: SegmentMutationErrorKind,
}

/// Categories of mutation rejection errors.
///
/// Categorized by appropriate client response:
/// - Validation errors: don't retry (fix the request)
/// - Conflict errors: refresh state, possibly retry
/// - Protocol errors: reconnect
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum SegmentMutationErrorKind {
    /// Referenced entity not found (wrong ID, unknown segment, or slot freed
    /// without reuse).
    NodeNotFound { description: String },
    /// Operation is structurally invalid.
    InvalidOperation { reason: String },
    /// Client is not authorized to mutate this segment.
    SegmentNotAssigned,
    /// An `External` wire ref did not resolve to a live slot matching the
    /// caller's generation claim. `op_index` is the position within the
    /// request's `operations` vec; `kind` identifies which entity kind the
    /// failing ref pointed at.
    ///
    /// `actual_gen = Some(n)` means the slot is alive but the caller's
    /// claimed generation differed (`Mismatch`). `actual_gen = None` means
    /// the slot is empty or freed without reuse (`NotFound`) — the caller
    /// was probably holding a stale id from before a removal.
    StaleReference {
        op_index: u32,
        kind: WireRefKind,
        claimed_gen: u16,
        actual_gen: Option<u16>,
    },
    /// Another mutation is pending on overlapping entities.
    ConcurrentModification,
    /// A `PendingInScheduled { handle, op_index }` cross-batch ref in
    /// the submitted batch could not be resolved at apply time.
    ///
    /// Surfaces as a per-op failure in
    /// [`AppliedSegmentMutation::operation_failures`]; the rest of the batch
    /// applies normally per best-effort commit semantics.
    ///
    /// Causes:
    ///
    /// - The referenced handle never existed (stale client state or
    ///   forgery).
    /// - The referenced batch was rejected, cancelled, or its apply
    ///   failed — no `SegmentIdMappings` entry exists.
    /// - **Same-tick forward ref**: the referenced batch sits later in
    ///   the tick's apply vec than the referencing batch. The server
    ///   drains the vec in insertion order without topological sorting,
    ///   so same-tick resolution depends on the ordering the server
    ///   observed submissions in — not something the submitting client
    ///   can reason about from its own perspective. Clients expecting
    ///   a cross-batch ref to resolve should space the referencing
    ///   batch to a later `apply_at_tick` (resubmit once batch 1 has
    ///   applied — the `min_apply_latency` lead-time floor guarantees a
    ///   gap between accept and apply).
    /// - `op_index` is out of range for the referenced handle's
    ///   `Add{Kind}` count.
    /// - `kind` doesn't match the actual entity kind the ref is used as
    ///   (e.g. a `FactoryIdRef::PendingInScheduled` pointing at an
    ///   op_index that named an `AddRouter`). The resolver reads the
    ///   kind-specific slice of `SegmentIdMappings` and reports the miss as an
    ///   out-of-range op_index — kind mismatch is indistinguishable
    ///   from op_index OOR from the failure payload.
    UnresolvedHandle {
        handle: ScheduledMutationHandle,
        /// Position within the referenced batch's `operations` of the
        /// `Add{Kind}` the caller wanted to reference.
        op_index: u16,
        /// Which entity kind the cross-batch ref was used as.
        kind: WireRefKind,
    },
    /// A `PendingInScheduled` cross-batch ref pointed at a handle whose
    /// applied mappings belong to a *different* segment than the
    /// referencing batch's `segment_id`. Cross-segment cross-batch refs
    /// are a design rule violation (server-roadmap.md §6.3):
    /// same-segment is the contract,
    /// because local IDs are u16 and segment-scoped — generation
    /// sidecars across segments collide eagerly, so silently resolving
    /// against the wrong segment would corrupt state.
    CrossSegmentRef {
        handle: ScheduledMutationHandle,
        op_index: u16,
        kind: WireRefKind,
        /// Segment the referenced handle's mappings actually belong to.
        ref_segment: SegmentId,
        /// Segment the referencing batch is targeting.
        request_segment: SegmentId,
    },
    /// A `PendingInScheduled` cross-batch ref in a `SegmentMutationRequest`
    /// pointed at a handle whose applied mappings sit in a non-segment
    /// scope (world / universe). Defends preemptively against future
    /// world- or universe-scoped `PendingInScheduled` ever existing.
    CrossScopeRef {
        handle: ScheduledMutationHandle,
        op_index: u16,
        kind: WireRefKind,
    },
    /// A `Remove*` op (`RemoveFactory`, `RemoveStorage`, `RemoveRouter`,
    /// `RemoveStation`, `RemoveBelt`, `RemoveFluidNode`, `RemoveTank`,
    /// `RemovePassiveFluidSource`) carried a `PendingInScheduled`
    /// cross-batch ref.
    ///
    /// Removal targets real entities only — cross-batch refs to pending
    /// actions belong to cancellation
    /// ([`CancelScheduledMutation`](crate::CancelScheduledMutation)),
    /// not removal. The resolver rejects these before any rewrite so
    /// the request cannot accidentally remove the entity the referenced
    /// batch will create.
    RemovalTargetsPending { op_index: u16, kind: WireRefKind },
    /// Internal mutation error from the segment.
    MutationFailed { reason: String },
    /// An add op would mint a segment-local id past the per-family cap
    /// (`factory_types::SEGMENT_LOCAL_ID_CAP` = 65,535 — `u16::MAX` is the
    /// `NONE` sentinel) for the named [`EntityKind`] family. The
    /// structured form of the per-op apply failure a full segment produces:
    /// carried on [`OperationFailureInfo::detail`] (the actual apply-time
    /// path), and available as a whole-request rejection kind for embedders
    /// that pre-check headroom via `segment_entity_counts` and reject the
    /// build client-side before submitting. `kind` names the *binding* family
    /// for a multi-mint op (the first to run out of headroom).
    EntityCapExceeded { kind: EntityKind },
    /// A user-initiated `SegmentOp::CompileSegment` failed
    /// apply-time eligibility validation. The structured form of the per-op
    /// apply failure a rejected compile produces: carried on
    /// [`OperationFailureInfo::detail`] (the actual apply-time path). A
    /// **compact mirror** — the [`CompileRejectionKind`] of the
    /// *first* eligibility error plus the total error count — so the heavy
    /// `Vec<ValidationError>` never rides the wire. An embedder that wants the
    /// full detail runs the client-side read-only pre-submit validator
    /// (`WorldRef::can_compile`) against its mirror. `first` names which check
    /// bit so a UI can label the failure without parsing `reason`.
    CompileRejected {
        first: CompileRejectionKind,
        error_count: u32,
    },
    /// The client is in `AwaitingResync` and the server
    /// rejects any ingress until a `ResyncComplete` resets the sync
    /// state. The client-side gate blocks well-behaved
    /// clients before the wire; this variant covers the
    /// belt-and-suspenders path for clients that bypass the local
    /// gate (race, misbehavior, third-party tooling).
    AwaitingResync,
}

// `apply_ops_to_mutation` lives in `factory_core::world::wire_ops`;
// re-exported at the top of this module.

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::RouterPortSlot;
    use factory_core::logistics::StorageMode;
    use factory_core::logistics::router::RouterPortKind;
    use factory_core::production::Recipe;
    use factory_core::world::{
        BeltEnd, BeltIdRef, FactoryIdRef, FactorySpec, RouterIdRef, RouterSpec, StorageSpec,
    };
    use factory_types::{
        BeltGeneration, FactoryGeneration, ItemBatch, PowerRole, RouterGeneration,
        SlotLimitConfigId,
    };

    /// Serialize and deserialize via rkyv zero-copy archive, returning the deserialized value.
    macro_rules! roundtrip {
        ($value:expr, $ty:ty) => {{
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&$value).unwrap();
            rkyv::from_bytes::<$ty, rkyv::rancor::Error>(&bytes).unwrap()
        }};
    }

    // =========================================================================
    // SegmentMutationRequest Tests
    // =========================================================================

    #[test]
    fn mutation_request_roundtrip_empty() {
        let req = SegmentMutationRequest {
            request_id: 42,
            segment_id: SegmentId::new(1, 0),
            operations: vec![],
        };
        let rt = roundtrip!(req, SegmentMutationRequest);
        assert_eq!(rt.request_id, 42);
        assert_eq!(rt.segment_id.index, 1);
        assert!(rt.operations.is_empty());
    }

    #[test]
    fn mutation_request_roundtrip_with_ops() {
        let req = SegmentMutationRequest {
            request_id: 1,
            segment_id: SegmentId::new(0, 0),
            operations: vec![
                SegmentOp::AddStorage {
                    spec: StorageSpec::new(1000, SlotLimitConfigId::NONE),
                },
                SegmentOp::RemoveBelt {
                    belt: BeltIdRef::existing(BeltId::new(5), BeltGeneration::ZERO),
                },
            ],
        };
        let rt = roundtrip!(req, SegmentMutationRequest);
        assert_eq!(rt.operations.len(), 2);
    }

    // =========================================================================
    // SegmentOp Variant Tests
    // =========================================================================

    #[test]
    fn mutation_op_add_factory_roundtrip() {
        let op = SegmentOp::AddFactory {
            spec: FactorySpec {
                input_requirements: None,
                output_products: None,
                power_role: PowerRole::None,
                power_node_id: None,
                ticks_per_cycle: 60,
                num_inputs: 0,
                num_outputs: 1,
                slot_limit_config_id: SlotLimitConfigId::NONE,
                output_stack_size: None,
                input_filters: None,
                fluid_inputs: vec![],
                fluid_outputs: vec![],
                research_contributions: vec![],
            },
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::AddFactory { spec } => {
                assert_eq!(spec.ticks_per_cycle, 60);
                assert_eq!(spec.num_outputs, 1);
            }
            _ => panic!("expected AddFactory"),
        }
    }

    #[test]
    fn mutation_op_add_storage_roundtrip() {
        let op = SegmentOp::AddStorage {
            spec: StorageSpec {
                capacity: 500,
                slot_limit_config_id: SlotLimitConfigId::NONE,
                output_stack_size: Some(10),
                initial_contents: vec![],
                mode: StorageMode::Fifo,
            },
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::AddStorage { spec } => {
                assert_eq!(spec.capacity, 500);
                assert_eq!(spec.output_stack_size, Some(10));
            }
            _ => panic!("expected AddStorage"),
        }
    }

    #[test]
    fn mutation_op_add_router_roundtrip() {
        let op = SegmentOp::AddRouter {
            spec: RouterSpec {
                priority_input_count: 1,
                rr_input_count: 2,
                priority_output_count: 0,
                rr_output_count: 3,
            },
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::AddRouter { spec } => {
                assert_eq!(spec.priority_input_count, 1);
                assert_eq!(spec.rr_output_count, 3);
            }
            _ => panic!("expected AddRouter"),
        }
    }

    #[test]
    fn mutation_op_remove_factory_roundtrip() {
        let op = SegmentOp::RemoveFactory {
            factory: FactoryIdRef::existing(FactoryId::new(3), FactoryGeneration::from_raw(7)),
            cascade: true,
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::RemoveFactory {
                factory: FactoryIdRef::External { id, generation },
                cascade,
            } => {
                assert_eq!(id.idx(), 3);
                assert_eq!(generation.raw(), 7);
                assert!(cascade);
            }
            _ => panic!("expected RemoveFactory with existing ref"),
        }
    }

    #[test]
    fn mutation_op_set_recipe_roundtrip() {
        let op = SegmentOp::SetFactoryRecipe {
            factory: FactoryIdRef::existing(FactoryId::new(0), FactoryGeneration::ZERO),
            recipe: Recipe {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_products: vec![ItemBatch {
                    item_type: 3,
                    quantity: 4,
                }],
                fluid_inputs: vec![],
                fluid_outputs: vec![],
                research_contributions: vec![],
            },
            ticks_per_cycle: 120,
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::SetFactoryRecipe {
                recipe,
                ticks_per_cycle,
                ..
            } => {
                assert_eq!(recipe.input_requirements.len(), 1);
                assert_eq!(recipe.input_requirements[0].item_type, 1);
                assert_eq!(recipe.output_products.len(), 1);
                assert_eq!(recipe.output_products[0].item_type, 3);
                assert_eq!(ticks_per_cycle, 120);
            }
            _ => panic!("expected SetFactoryRecipe"),
        }
    }

    #[test]
    fn mutation_op_connect_belt_to_router_roundtrip() {
        let op = SegmentOp::ConnectBeltToRouter {
            belt: BeltIdRef::existing(BeltId::new(1), BeltGeneration::from_raw(4)),
            belt_end: BeltEnd::Front,
            router: RouterIdRef::existing(RouterId::new(2), RouterGeneration::from_raw(9)),
            port_slot: RouterPortSlot::new(RouterPortKind::RoundRobin, 3),
        };
        let rt = roundtrip!(op, SegmentOp);
        match rt {
            SegmentOp::ConnectBeltToRouter {
                belt:
                    BeltIdRef::External {
                        id: belt,
                        generation: belt_gen,
                    },
                belt_end,
                router:
                    RouterIdRef::External {
                        id: router,
                        generation: router_gen,
                    },
                port_slot,
            } => {
                assert_eq!(belt.idx(), 1);
                assert_eq!(belt_gen.raw(), 4);
                assert_eq!(belt_end, BeltEnd::Front);
                assert_eq!(router.idx(), 2);
                assert_eq!(router_gen.raw(), 9);
                assert_eq!(port_slot.kind, RouterPortKind::RoundRobin);
                assert_eq!(port_slot.index, 3);
            }
            _ => panic!("expected ConnectBeltToRouter with existing refs"),
        }
    }

    // =========================================================================
    // Server Response Tests
    // =========================================================================

    #[test]
    fn mutation_scheduled_roundtrip() {
        use crate::{ClientId, ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = SegmentMutationScheduled {
            request_id: 99,
            handle: ScheduledMutationHandle(17),
            origin: ScheduledMutationOrigin::Client(ClientId(5)),
            segment_id: SegmentId::new(0, 0),
            operations: vec![SegmentOp::ClearFactoryRecipe {
                factory: FactoryIdRef::existing(FactoryId::new(0), FactoryGeneration::ZERO),
            }],
            reconfig_rejected: vec![(0, 101)],
            accepted_at_tick: 100,
            apply_at_tick: 101,
        };
        let rt = roundtrip!(msg, SegmentMutationScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.handle.0, 17);
        assert!(matches!(
            rt.origin,
            ScheduledMutationOrigin::Client(ClientId(5))
        ));
        assert_eq!(rt.accepted_at_tick, 100);
        assert_eq!(rt.apply_at_tick, 101);
        assert_eq!(rt.operations.len(), 1);
        assert_eq!(rt.reconfig_rejected, vec![(0, 101)]);
    }

    #[test]
    fn mutation_scheduled_server_origin_roundtrip() {
        use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = SegmentMutationScheduled {
            request_id: 0,
            handle: ScheduledMutationHandle(u64::MAX - 3),
            origin: ScheduledMutationOrigin::Server,
            segment_id: SegmentId::new(2, 0),
            operations: vec![],
            reconfig_rejected: Vec::new(),
            accepted_at_tick: 50,
            apply_at_tick: 55,
        };
        let rt = roundtrip!(msg, SegmentMutationScheduled);
        assert_eq!(rt.handle.0, u64::MAX - 3);
        assert!(matches!(rt.origin, ScheduledMutationOrigin::Server));
    }

    #[test]
    fn applied_mutation_roundtrip() {
        let msg = AppliedSegmentMutation {
            request_id: 7,
            handle: ScheduledMutationHandle::new(1, 99),
            segment_id: SegmentId::new(2, 0),
            operations: vec![SegmentOp::AddRouter {
                spec: RouterSpec {
                    priority_input_count: 1,
                    rr_input_count: 0,
                    priority_output_count: 0,
                    rr_output_count: 1,
                },
            }],
            id_mappings: SegmentIdMappings {
                fluid_sources: vec![],
                fluid_tanks: vec![],
                factories: vec![],
                storages: vec![],
                routers: vec![(0, RouterId::new(3), 0)],
                belts: vec![],
                slot_banks: vec![],
                fluid_nodes: vec![],
                power_buffers: vec![],
            },
            item_loss: ItemLossReport::default(),
            operation_failures: vec![],
            op_results: vec![None],
        };
        let rt = roundtrip!(msg, AppliedSegmentMutation);
        assert_eq!(rt.request_id, 7);
        assert_eq!(rt.id_mappings.routers.len(), 1);
        assert_eq!(rt.id_mappings.routers[0].0, 0);
        assert_eq!(rt.id_mappings.routers[0].1.idx(), 3);
        assert!(!rt.item_loss.has_losses());
    }

    #[test]
    fn id_mappings_roundtrip() {
        let mappings = SegmentIdMappings {
            fluid_sources: vec![(0, PassiveFluidSourceId::new(5), 6)],
            fluid_tanks: vec![(0, FluidTankId::new(3), 4)],
            factories: vec![(0, FactoryId::new(10), 0), (1, FactoryId::new(11), 2)],
            storages: vec![(0, StorageId::new(5), 0)],
            routers: vec![],
            belts: vec![(0, BeltId::new(20), 0), (1, BeltId::new(21), 5)],
            slot_banks: vec![],
            power_buffers: vec![(0, PowerBufferId::new(2), 3)],
            fluid_nodes: vec![(0, FluidNodeId(7), 0)],
        };
        let rt = roundtrip!(mappings, SegmentIdMappings);
        assert_eq!(rt.factories.len(), 2);
        assert_eq!(rt.storages.len(), 1);
        assert!(rt.routers.is_empty());
        assert_eq!(rt.belts.len(), 2);
    }

    // =========================================================================
    // Universe-tier op roundtrips (closing the discovered gap:
    // previously only the segment tier had rkyv roundtrip coverage)
    // =========================================================================

    fn sample_slot_limit_config() -> factory_core::logistics::SlotLimitConfig {
        let mut c = factory_core::logistics::SlotLimitConfig::new(64);
        c.set_for_item(5, 100);
        c.set_for_item(9, 200);
        c
    }

    fn sample_stack_size_config() -> factory_core::logistics::StackSizeConfig {
        let mut c = factory_core::logistics::StackSizeConfig::new(4);
        c.set_for_item(7, 16);
        c
    }

    #[test]
    fn universe_op_set_research_cap_roundtrip() {
        let op = UniverseOp::SetResearchCap {
            rt: factory_types::ResearchTypeId(5),
            cap: Some(777),
        };
        assert_eq!(roundtrip!(op, UniverseOp), op);
        let op_none = UniverseOp::SetResearchCap {
            rt: factory_types::ResearchTypeId(0),
            cap: None,
        };
        assert_eq!(roundtrip!(op_none, UniverseOp), op_none);
    }

    #[test]
    fn universe_op_update_research_blocked_roundtrip() {
        let mut bitmap = factory_core::utils::PackedBitmap::new(256);
        bitmap.set(3);
        bitmap.set(200);
        let op = UniverseOp::UpdateResearchBlocked { bitmap };
        assert_eq!(roundtrip!(op, UniverseOp), op);
    }

    #[test]
    fn universe_op_remove_world_roundtrip() {
        let op = UniverseOp::RemoveWorld {
            world_id: factory_types::WorldId(3),
        };
        assert_eq!(roundtrip!(op, UniverseOp), op);
    }

    #[test]
    fn universe_op_set_slot_limit_config_roundtrip() {
        let op = UniverseOp::SetSlotLimitConfig {
            id: SlotLimitConfigId(2),
            config: sample_slot_limit_config(),
        };
        let rt = roundtrip!(op, UniverseOp);
        assert_eq!(rt, op);
        // Spot-check the nested config's per-item Vec survived.
        match rt {
            UniverseOp::SetSlotLimitConfig { id, config } => {
                assert_eq!(id, SlotLimitConfigId(2));
                assert_eq!(config.get(5), 100);
                assert_eq!(config.get(9), 200);
                assert_eq!(config.get(1), 64); // default
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn universe_op_add_slot_limit_config_roundtrip() {
        let op = UniverseOp::AddSlotLimitConfig {
            config: sample_slot_limit_config(),
        };
        assert_eq!(roundtrip!(op, UniverseOp), op);
    }

    #[test]
    fn universe_op_set_stack_size_config_roundtrip() {
        let op = UniverseOp::SetStackSizeConfig {
            config: sample_stack_size_config(),
        };
        let rt = roundtrip!(op, UniverseOp);
        assert_eq!(rt, op);
        match rt {
            UniverseOp::SetStackSizeConfig { config } => {
                assert_eq!(config.get(7), 16);
                assert_eq!(config.get(1), 4);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn universe_op_add_world_roundtrip() {
        let op = UniverseOp::AddWorld {
            coords: factory_spatial::WorldCoords::new(11, 22, 33),
        };
        let rt = roundtrip!(op, UniverseOp);
        assert_eq!(rt, op);
        match rt {
            UniverseOp::AddWorld { coords } => {
                assert_eq!(coords, factory_spatial::WorldCoords::new(11, 22, 33));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn universe_op_add_world_segment_roundtrip() {
        let op = UniverseOp::AddWorldSegment {
            world_id: factory_types::WorldId(7),
        };
        let rt = roundtrip!(op, UniverseOp);
        assert_eq!(rt, op);
        match rt {
            UniverseOp::AddWorldSegment { world_id } => {
                assert_eq!(world_id, factory_types::WorldId(7));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn universe_mutation_scheduled_roundtrip() {
        use crate::ScheduledMutationHandle;
        let msg = UniverseMutationScheduled {
            handle: ScheduledMutationHandle(42),
            apply_at_tick: 101,
            op: UniverseOp::SetSlotLimitConfig {
                id: SlotLimitConfigId(0),
                config: sample_slot_limit_config(),
            },
        };
        let rt = roundtrip!(msg, UniverseMutationScheduled);
        assert_eq!(rt.handle.0, 42);
        assert_eq!(rt.apply_at_tick, 101);
        assert_eq!(rt.op, msg.op);
    }

    #[test]
    fn applied_universe_mutation_roundtrip() {
        use crate::ScheduledMutationHandle;
        let msg = AppliedUniverseMutation {
            handle: ScheduledMutationHandle(7),
            apply_at_tick: 55,
        };
        let rt = roundtrip!(msg, AppliedUniverseMutation);
        assert_eq!(rt.handle.0, 7);
        assert_eq!(rt.apply_at_tick, 55);
    }

    // =========================================================================
    // Rejection Tests
    // =========================================================================

    #[test]
    fn mutation_rejected_roundtrip() {
        let msg = SegmentMutationRejected {
            request_id: 13,
            error: SegmentMutationErrorKind::StaleReference {
                op_index: 2,
                kind: WireRefKind::Factory,
                claimed_gen: 1,
                actual_gen: Some(3),
            },
        };
        let rt = roundtrip!(msg, SegmentMutationRejected);
        assert_eq!(rt.request_id, 13);
        match rt.error {
            SegmentMutationErrorKind::StaleReference {
                op_index,
                kind,
                claimed_gen,
                actual_gen,
            } => {
                assert_eq!(op_index, 2);
                assert_eq!(kind, WireRefKind::Factory);
                assert_eq!(claimed_gen, 1);
                assert_eq!(actual_gen, Some(3));
            }
            _ => panic!("expected StaleReference"),
        }
    }

    #[test]
    fn stale_reference_not_found_roundtrip() {
        // `NotFound` path: slot is tombstoned or never existed; `actual_gen`
        // is `None`.
        let msg = SegmentMutationRejected {
            request_id: 21,
            error: SegmentMutationErrorKind::StaleReference {
                op_index: 0,
                kind: WireRefKind::Belt,
                claimed_gen: 5,
                actual_gen: None,
            },
        };
        let rt = roundtrip!(msg, SegmentMutationRejected);
        match rt.error {
            SegmentMutationErrorKind::StaleReference {
                kind, actual_gen, ..
            } => {
                assert_eq!(kind, WireRefKind::Belt);
                assert!(actual_gen.is_none());
            }
            _ => panic!("expected StaleReference"),
        }
    }

    // Wire-IR pending-ref end-to-end test (`apply_ops_to_mutation_resolves_
    // pending_factory_ref`) lives in `factory-core/src/world/wire_ops.rs`.
    // It needs `pub(crate) PendingFactoryId::from_position` to construct
    // the wire-side `FactoryIdRef::Pending` value, which factory-protocol
    // (a separate crate) cannot reach. Since `apply_ops_to_mutation` and
    // its tests already live in factory-core, the test is naturally
    // placed there.

    #[test]
    fn mutation_error_variants_roundtrip() {
        let variants = vec![
            SegmentMutationErrorKind::NodeNotFound {
                description: "factory 5 not found".into(),
            },
            SegmentMutationErrorKind::InvalidOperation {
                reason: "belt too short".into(),
            },
            SegmentMutationErrorKind::SegmentNotAssigned,
            SegmentMutationErrorKind::ConcurrentModification,
            SegmentMutationErrorKind::MutationFailed {
                reason: "internal error".into(),
            },
            SegmentMutationErrorKind::RemovalTargetsPending {
                op_index: 3,
                kind: WireRefKind::Belt,
            },
            SegmentMutationErrorKind::EntityCapExceeded {
                kind: EntityKind::ConnectionBuffer,
            },
            SegmentMutationErrorKind::CompileRejected {
                first: CompileRejectionKind::ProductionSurplus,
                error_count: 3,
            },
        ];
        for variant in variants {
            let rejected = SegmentMutationRejected {
                request_id: 0,
                error: variant,
            };
            let rt = roundtrip!(rejected, SegmentMutationRejected);
            assert_eq!(rt.request_id, 0);
        }
    }

    /// The entity-cap contract's structured wire surface: the core→wire
    /// `operation_failure_detail` mapping populates `OperationFailureInfo.detail`
    /// only for `EntityCapExceeded`, and both the field and the reject-enum
    /// variant survive an rkyv round-trip carrying their `EntityKind`.
    #[test]
    fn entity_cap_detail_conversion_and_roundtrip() {
        // Only EntityCapExceeded maps to a structured detail; every other core
        // error stays `None` (the reason string carries it).
        assert!(matches!(
            operation_failure_detail(&MutationError::EntityCapExceeded {
                kind: EntityKind::FluidProducerBuffer,
            }),
            Some(SegmentMutationErrorKind::EntityCapExceeded {
                kind: EntityKind::FluidProducerBuffer,
            }),
        ));
        assert!(operation_failure_detail(&MutationError::BeltNotFound(BeltId::new(3))).is_none());

        // The per-op carrier round-trips with the structured kind intact.
        let info = OperationFailureInfo {
            reason: "segment full".into(),
            is_dependency_failure: false,
            detail: Some(SegmentMutationErrorKind::EntityCapExceeded {
                kind: EntityKind::SlotBank,
            }),
        };
        let rt = roundtrip!(info, OperationFailureInfo);
        assert!(matches!(
            rt.detail,
            Some(SegmentMutationErrorKind::EntityCapExceeded {
                kind: EntityKind::SlotBank
            })
        ));
        assert!(!rt.is_dependency_failure);
    }

    /// The compiled-mode reject contract's structured wire surface:
    /// `operation_failure_detail` maps `MutationError::CompileRejected` to the
    /// compact `SegmentMutationErrorKind::CompileRejected` (first kind + count),
    /// and both survive an rkyv round-trip on `OperationFailureInfo.detail`.
    #[test]
    fn compile_rejected_detail_conversion_and_roundtrip() {
        let detail = operation_failure_detail(&MutationError::CompileRejected {
            first: CompileRejectionKind::ExecutedFactoryNotSteadyState,
            error_count: 2,
        });
        assert!(matches!(
            detail,
            Some(SegmentMutationErrorKind::CompileRejected {
                first: CompileRejectionKind::ExecutedFactoryNotSteadyState,
                error_count: 2,
            }),
        ));

        let info = OperationFailureInfo {
            reason: "compile rejected".into(),
            is_dependency_failure: false,
            detail,
        };
        let rt = roundtrip!(info, OperationFailureInfo);
        assert!(matches!(
            rt.detail,
            Some(SegmentMutationErrorKind::CompileRejected {
                first: CompileRejectionKind::ExecutedFactoryNotSteadyState,
                error_count: 2,
            })
        ));
    }

    /// The priority-router rejection kinds round-trip on the compile-reject wire
    /// carrier (the four variants that replaced the old blanket router-mode
    /// reject).
    #[test]
    fn priority_router_rejection_kinds_roundtrip() {
        for kind in [
            CompileRejectionKind::PriorityOutputSinkStarvation,
            CompileRejectionKind::PriorityOutputUnbackpressured,
            CompileRejectionKind::PriorityBranchThroughputExceeded,
            CompileRejectionKind::PriorityTargetContended,
        ] {
            let info = OperationFailureInfo {
                reason: "priority reject".into(),
                is_dependency_failure: false,
                detail: Some(SegmentMutationErrorKind::CompileRejected {
                    first: kind,
                    error_count: 1,
                }),
            };
            let rt = roundtrip!(info, OperationFailureInfo);
            match rt.detail {
                Some(SegmentMutationErrorKind::CompileRejected { first, error_count }) => {
                    assert_eq!(first, kind);
                    assert_eq!(error_count, 1);
                }
                other => panic!("expected CompileRejected, got {other:?}"),
            }
        }
    }

    /// End-to-end guard for the SOLE production scheduled-apply
    /// path. `apply_wire_segment_batch` is the shared server+client wire
    /// executor; it must drive core's commit under the SCHEDULED op-context
    /// (`SpatialSim::commit_segment_batch_paired_scheduled`) so a wire
    /// slot-retype APPLIES rather than being rejected by the 0-lead op-gate.
    /// If this call ever reverts to the Direct paired commit, the retype is
    /// rejected and this test fails — a production regression no other test
    /// catches (the migrated unit tests call the `*_scheduled` entries
    /// directly, not the wire executor).
    #[test]
    fn apply_wire_segment_batch_applies_slot_retype_under_scheduled_context() {
        use crate::AppliedMappings;
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::port::{SlotBankConfig, SlotConfig};
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
        use factory_core::world::{SlotBankIdRef, Universe};
        use factory_drone::SpatialSim;
        use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
        use factory_types::{
            DroneNetworkId, ItemType, ScheduledMutationHandle, SlotBankGeneration, SlotBankId,
            SlotBankRef, SlotId,
        };
        use std::collections::HashMap;

        const ITEM_A: ItemType = 1;
        const ITEM_B: ItemType = 2;

        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(WorldCoords::default());
        spatial.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

        // Empty segment + one supply station (item-type A). Station adds are
        // not retypes, so the Direct paired commit accepts the setup.
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_A, 100, true)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: DroneNetworkId(0),
                    local_drones: DroneModeConfig::new(1),
                    global_drones: DroneModeConfig::default(),
                },
            });
            spatial
                .commit_segment_batch_paired(&mut universe, seg_id, batch)
                .unwrap()
                .unwrap();
        }

        let slot_bank_ref = SlotBankRef {
            segment: seg_id,
            local: SlotBankId::new(0),
        };
        assert_eq!(
            spatial
                .station_info(&universe, slot_bank_ref)
                .unwrap()
                .slots[0]
                .config
                .item_type,
            Some(ITEM_A),
        );

        // Retype A→B through the WIRE executor (the path under test). An empty
        // handle map is a valid lookup here — the op carries an `Existing`
        // station ref (no `PendingInScheduled` cross-batch resolution needed).
        let lookup: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        let outcome = apply_wire_segment_batch(
            &mut universe,
            &mut spatial,
            &lookup,
            seg_id,
            vec![SegmentOp::SetSlotItemType {
                bank: SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO),
                slot: SlotId(0),
                item_type: Some(ITEM_B),
            }],
            &[],
        )
        .expect("segment present");
        assert!(
            outcome.failures.is_empty(),
            "wire slot-retype must apply under the scheduled op-context (op-gate bypassed), \
             got failures: {:?}",
            outcome.failures,
        );
        assert_eq!(
            spatial
                .station_info(&universe, slot_bank_ref)
                .unwrap()
                .slots[0]
                .config
                .item_type,
            Some(ITEM_B),
            "the wire retype must have changed the slot's item_type",
        );
    }

    /// The shared wire executor skips each `reconfig_rejected` op (a unit
    /// mid-reconfiguration, decided by the server's accept-gate) and reports it
    /// as a per-op failure, while the rest of the batch applies (best-effort).
    /// Server + client call this same function with the wire-carried set, so the
    /// skip is identical on both — the determinism contract.
    #[test]
    fn apply_wire_segment_batch_skips_reconfig_rejected_ops() {
        use crate::AppliedMappings;
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::port::{SlotBankConfig, SlotConfig};
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::{SegmentMutationBatch, SlotBankSpec};
        use factory_core::world::{SlotBankIdRef, Universe};
        use factory_drone::SpatialSim;
        use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
        use factory_types::{
            DroneNetworkId, ItemType, ScheduledMutationHandle, SlotBankGeneration, SlotBankId,
            SlotId,
        };
        use std::collections::HashMap;

        const ITEM_A: ItemType = 1;

        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(WorldCoords::default());
        spatial.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_A, 100, true)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: DroneNetworkId(0),
                    local_drones: DroneModeConfig::new(1),
                    global_drones: DroneModeConfig::default(),
                },
            });
            spatial
                .commit_segment_batch_paired(&mut universe, seg_id, batch)
                .unwrap()
                .unwrap();
        }

        let add = |q| SegmentOp::SlotAddItems {
            bank: SlotBankIdRef::existing(SlotBankId::new(0), SlotBankGeneration::ZERO),
            slot: SlotId(0),
            quantity: q,
        };
        let lookup: HashMap<ScheduledMutationHandle, AppliedMappings> = HashMap::new();
        // op 0 applies; op 1 is reconfig-rejected (retry tick 99).
        let outcome = apply_wire_segment_batch(
            &mut universe,
            &mut spatial,
            &lookup,
            seg_id,
            vec![add(5), add(7)],
            &[(1, 99)],
        )
        .expect("segment present");

        assert!(
            outcome
                .failures
                .iter()
                .any(|(idx, info)| *idx == 1 && info.reason.contains("reconfiguring")),
            "the reconfig-rejected op (index 1) must be reported as a failure; got {:?}",
            outcome.failures,
        );
        assert!(
            !outcome.failures.iter().any(|(idx, _)| *idx == 0),
            "the non-rejected op (index 0) must apply (absent from failures); got {:?}",
            outcome.failures,
        );
    }
}
