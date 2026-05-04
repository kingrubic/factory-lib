//! World-scoped wire-submission sub-view.
//!
//! [`WorldMutationClient`] is the unified submission surface for both
//! wire-mutation families (segment [`MutationRequest`] and world-scoped
//! [`PowerTopologyRequest`]). Reached via
//! [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
//! Holds disjoint reborrows of the pending/next-id bookkeeping from the
//! client subsystem so both families share a unified `request_id` space.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::{Universe, validate_power_topology_ops};
use factory_protocol::mutation::{IdMappings, MutationOp, MutationRequest, MutationScheduled};
use factory_protocol::power_topology::{
    PowerTopologyErrorKind, PowerTopologyOp, PowerTopologyRequest, PowerTopologyScheduled,
};
use factory_protocol::{CancelScheduledMutation, ScheduledMutationHandle};
use factory_types::{SegmentId, Ticks, WorldId};

use crate::ClientOutput;
use crate::overlay::{
    DomainKey, OpPrediction, OverlayService, PendingOp, PendingOpInputs, RequestKey,
    buffer_slot_info_for, predict_factory_buffer_pull, predict_factory_buffer_push,
    predict_station_slot_add_items, predict_station_slot_remove_items, predict_storage_move_stack,
    predict_storage_pull, predict_storage_push_stacks, predict_storage_set_slot,
    predict_storage_split_stack, predict_storage_take_slot,
};
use crate::pending_constructions::{ConstructionSpec, PendingConstruction, PendingConstructions};
use crate::services::OverlayCacheView;

/// Per-subsystem request tracking shared by every wire family.
///
/// Owned by [`crate::SimState`] and reborrowed through
/// [`crate::ClientWorldMut`] / [`WorldMutationClient`] so adding a new wire
/// family (e.g. fluid-topology, drone-topology) grows this struct and its
/// accessors instead of widening every downstream facade's lifetime-bound
/// borrow list.
#[derive(Default)]
pub(crate) struct ClientRequestBookkeeping {
    /// Requests awaiting server acknowledgement (`request_id → sent_at_tick`).
    /// Shared across all wire families — the `u64` id space is unified so
    /// collisions are impossible.
    pub pending: HashMap<u64, Ticks>,
    /// Next request id to assign (monotonically increasing).
    pub next_request_id: u64,
    /// Segment mutations scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_mutations: BTreeMap<Ticks, Vec<MutationScheduled>>,
    /// Power-topology requests scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_power_topology: BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    /// `request_id → server-allocated handle` map, populated on
    /// [`MutationScheduled`] / [`PowerTopologyScheduled`] broadcast
    /// receipt. Used by [`WorldMutationClient::cancel`] to look up the
    /// handle for a cancellation by `request_id`. Entries are removed
    /// when the corresponding scheduled entry transitions out of the
    /// local queue (apply / cancel), keeping the map tightly bounded.
    pub request_to_handle: HashMap<u64, ScheduledMutationHandle>,
    /// Mirrors the terminal `Applied { mappings }` slice of the server's
    /// handle index — populated at local apply time (in
    /// [`crate::mutation_pump::apply_scheduled_mutations_impl`]) from the
    /// builder's `CommitResult`. Read by the
    /// [`factory_protocol::resolver`] pre-pass that runs before every
    /// wire-batch apply, letting a networked client resolve
    /// `PendingInScheduled` refs without the server broadcasting
    /// already-resolved ops. The lockstep contract: each
    /// participant applies the same ops in the same order from the same
    /// state, so each participant's mirror converges by construction.
    pub handle_mappings: HashMap<ScheduledMutationHandle, IdMappings>,
    /// Apply tick per entry in [`handle_mappings`], used by the GC
    /// sweep in [`crate::mutation_pump::apply_scheduled_mutations_impl`]
    /// to drop stale entries once `current_tick` moves past the liveness
    /// window (see [`factory_protocol::LIVENESS_TIMEOUT_TICKS`]). Stored
    /// alongside rather than on `IdMappings` so the wire-format type
    /// stays untouched.
    pub handle_mapping_apply_ticks: HashMap<ScheduledMutationHandle, Ticks>,
}

/// Ack for a submission that made it to the wire. Carries the
/// client-local `request_id` (for matching future `AppliedMutation` /
/// `MutationRejected`), the outputs to dispatch on the transport, and
/// (for segment mutations) per-op render-overlay predictions parallel
/// to the submitted ops vec.
///
/// The server-allocated handle is not known at submit time — it arrives
/// later via the [`MutationScheduled`] broadcast. Callers that need the
/// handle (e.g. to reference a pending entity in a follow-up batch via
/// [`factory_core::world::FactoryIdRef::PendingInScheduled`], or to
/// cancel) observe the broadcast through the normal client-output
/// stream. Cancel is by `request_id`; see [`WorldMutationClient::cancel`].
///
/// `predictions` is non-empty only for `request_segment` submissions:
/// `predictions[i]` is `Some` when the overlay can predict op `i`
/// locally (PR3: `MutationOp::StoragePull`; PR4-PR6 fill in more), and
/// `None` for ops without a prediction layer (`MutationOp::AddFactory`,
/// `MutationOp::SetFactoryRecipe`, etc.). For non-segment submissions
/// (`request_power_topology`) the field is an empty vec.
#[derive(Debug, Clone)]
pub struct SubmissionAck {
    pub request_id: u64,
    pub outputs: Vec<ClientOutput>,
    /// Per-op predicted result. `None` for non-predicted ops; the
    /// cache-miss / pending-ref case surfaces as
    /// [`OpPrediction::Unobserved`](crate::overlay::OpPrediction::Unobserved).
    /// Empty for non-segment submission paths.
    pub predictions: Vec<Option<OpPrediction>>,
}

/// Collects every prior `PendingOp` for `domain` in submission order:
/// first the entries already in the overlay queue, then any earlier
/// in-batch entries staged during this `request_segment` call.
/// Used by `predict_one()` to pass to the value-resolver functions.
fn collect_priors<'a>(
    overlay: &'a OverlayService,
    staged_pending: &'a [PendingOp],
    domain: DomainKey,
) -> Vec<&'a PendingOp> {
    let mut priors: Vec<&PendingOp> = overlay.pending_for_domain(domain).collect();
    for staged in staged_pending {
        if staged.domain == domain {
            priors.push(staged);
        }
    }
    priors
}

/// True if any prior on the same domain produced no real prediction
/// (cache miss / pending ref). Used by [`WorldMutationClient::predict_one`]
/// to poison the chain: once an `Unobserved` enters the prior list for
/// a domain, every subsequent op on that domain must also be
/// `Unobserved`. The replay paths skip `Unobserved` priors, so a later
/// op would otherwise predict against a state that doesn't reflect the
/// missing prior — producing a guaranteed `PendingResultMismatch` at
/// apply time. Marking the chain `Unobserved` from first miss onward
/// avoids the spurious mismatch.
fn priors_chain_is_poisoned(priors: &[&PendingOp]) -> bool {
    priors
        .iter()
        .any(|p| matches!(p.predicted, OpPrediction::Unobserved))
}

/// Errors produced by [`WorldMutationClient::cancel`] when the local
/// state already says the cancel can't succeed. Network-level
/// "you don't own this handle" rejections are silently dropped server-
/// side; this enum only models conditions the client can detect
/// locally.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelError {
    /// No submission carries this `request_id`. Either it was never
    /// submitted, has already drained past `apply_at_tick`, or was
    /// previously cancelled.
    UnknownRequestId { request_id: u64 },
    /// The submission is known (its `request_id` is still in
    /// `pending`) but the `MutationScheduled` broadcast carrying the
    /// server-allocated handle hasn't arrived yet. Callers can retry
    /// after one transport RTT or drop the cancel if the user's intent
    /// no longer applies.
    NotYetScheduled { request_id: u64 },
}

/// Errors produced by [`WorldMutationClient`] during local-side request
/// preparation (before the request hits the wire).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum WorldMutationError {
    /// `segment` is known to the universe but belongs to a different
    /// world than this submission surface.
    CrossWorldSegment {
        segment: SegmentId,
        facade_world: WorldId,
        segment_world: WorldId,
    },
    /// `segment` is not known to the universe at all.
    SegmentNotFound { segment: SegmentId },
    /// A power-topology op failed the local validator before reaching
    /// the wire. `op_index` is the position in the submitted `ops`;
    /// `kind` is the exact server-side failure shape, so client code
    /// can pattern-match without touching the wire response.
    InvalidPowerTopology {
        op_index: u32,
        kind: PowerTopologyErrorKind,
    },
    /// The request would have pushed the render-overlay queue past
    /// its cap. The whole submission is rejected — nothing hits the
    /// wire — so the UI can surface a clear "couldn't submit" signal
    /// without partial-application ambiguity. Caller can retry once
    /// some in-flight ops complete (the cap drops on every
    /// authoritative apply, reject, cancel, or resync).
    OverlayQueueFull {
        /// Pending ops in the overlay at the time of submission.
        current: usize,
        /// Configured cap on pending ops.
        cap: usize,
        /// Number of newly-predicted ops the failed submission
        /// would have added.
        attempted: usize,
    },
}

/// World-scoped wire-submission facade.
///
/// Holds a reborrow of the client's [`ClientRequestBookkeeping`], the
/// render-overlay's `OverlayService` (mutable, for predicted-op
/// queueing), and a cache view (immutable, for predicted-op
/// computation) so the rest of the client stays usable. Reached via
/// [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
pub struct WorldMutationClient<'a> {
    world_id: WorldId,
    universe: &'a Universe,
    requests: &'a mut ClientRequestBookkeeping,
    overlay: &'a mut OverlayService,
    pending_constructions: &'a mut PendingConstructions,
    cache_view: OverlayCacheView<'a>,
}

impl<'a> WorldMutationClient<'a> {
    pub(crate) fn new(
        world_id: WorldId,
        universe: &'a Universe,
        requests: &'a mut ClientRequestBookkeeping,
        overlay: &'a mut OverlayService,
        pending_constructions: &'a mut PendingConstructions,
        cache_view: OverlayCacheView<'a>,
    ) -> Self {
        Self {
            world_id,
            universe,
            requests,
            overlay,
            pending_constructions,
            cache_view,
        }
    }

    /// Returns the world this submission surface is scoped to.
    pub fn world_id(&self) -> WorldId {
        self.world_id
    }

    /// Submits a segment-scoped [`MutationRequest`] to the server.
    ///
    /// Validates `segment ∈ self.world_id` locally before enqueueing
    /// the wire request; a cross-world segment is rejected as
    /// [`WorldMutationError::CrossWorldSegment`] without hitting the wire.
    ///
    /// Walks `operations` in order: for each op the render-overlay can
    /// predict (PR3: `MutationOp::StoragePull`; PR4-PR6 fill in
    /// more), the value resolver runs against the cached state plus
    /// any earlier in-batch predictions plus any earlier-batch
    /// pending overlay entries, producing an
    /// [`OpPrediction`](crate::overlay::OpPrediction) returned in
    /// `predictions[i]` and stored as a [`PendingOp`](crate::overlay::PendingOp).
    /// Ops without a predicted return value
    /// (`MutationOp::AddFactory`, etc.) get `predictions[i] = None`.
    ///
    /// If pushing all newly-predicted entries would exceed the
    /// overlay's [`capacity`](crate::overlay::OverlayService::capacity),
    /// the **whole** submission is rejected with
    /// [`WorldMutationError::OverlayQueueFull`] — nothing hits the
    /// wire, and the overlay is left untouched. Caller can retry
    /// once some pending ops complete.
    ///
    /// Commit semantics are best-effort: server applies every op that
    /// survives validation at apply time; per-op failures surface in
    /// `AppliedMutation::operation_failures`.
    pub fn request_segment(
        &mut self,
        segment: SegmentId,
        operations: Vec<MutationOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        match self.universe.world_for_segment(segment) {
            None => return Err(WorldMutationError::SegmentNotFound { segment }),
            Some(w) if w != self.world_id => {
                return Err(WorldMutationError::CrossWorldSegment {
                    segment,
                    facade_world: self.world_id,
                    segment_world: w,
                });
            }
            Some(_) => {}
        }

        // Reserve the request_id eagerly so it can key the in-batch
        // overlay entries we're about to produce. Bump after we know
        // the submission isn't going to be rejected by the overlay
        // queue cap below.
        let request_id = self.requests.next_request_id;

        // Pass 1: compute predictions against (cache + earlier-in-batch
        // predicted entries + earlier-batch overlay entries). Stage
        // pending overlay entries in `staged_pending` rather than
        // pushing into `self.overlay` directly so a queue-cap rejection
        // is fully transactional — nothing is observed on the overlay
        // if the request doesn't go through.
        //
        // Iterate in wire order. Within one consolidated bin server-side
        // (storage_item_ops / factory_buffer_item_ops / station_slot_item_ops),
        // `categorize_operations` already preserves op-index order, so
        // wire order is the same order the server applies. Across bins
        // (e.g. a same-batch `[SetStorageSlotLimitConfigId, StoragePush]`),
        // the server applies the config bin first while we read cached
        // pre-batch state — that drift is detected at apply time via
        // mismatch detection (see `pair_matches`). Cross-bin same-batch
        // composition is a documented best-effort path; the safety net
        // is `PendingResultMismatch`.
        let mut predictions: Vec<Option<OpPrediction>> = vec![None; operations.len()];
        let mut staged_pending: Vec<PendingOp> = Vec::new();
        for (op_index, op) in operations.iter().enumerate() {
            let pred = self.predict_one(op, segment, request_id, op_index, &staged_pending);
            if let Some((pending, _)) = pred.as_ref() {
                staged_pending.push(pending.clone());
            }
            predictions[op_index] = pred.map(|(_, p)| p);
        }

        // Cap check: would the staged entries push us past capacity?
        // Reject the whole submission if so.
        let attempted = staged_pending.len();
        if attempted > 0 && self.overlay.pending_count() + attempted > self.overlay.capacity() {
            return Err(WorldMutationError::OverlayQueueFull {
                current: self.overlay.pending_count(),
                cap: self.overlay.capacity(),
                attempted,
            });
        }

        // Past the cap check — commit overlay entries and bump the
        // request id counter.
        for pending in staged_pending {
            self.overlay.push(pending);
        }
        // Capture every `Add*` op into the pending-construction
        // registry so the embedder can render placeholders without
        // waiting for the `MutationScheduled` broadcast roundtrip
        // (~1 RTT). `handle` is `None` here; the broadcast handler
        // calls `rebind_to_handle` once the server-allocated handle
        // arrives.
        for (op_index, op) in operations.iter().enumerate() {
            if let Some(spec) = ConstructionSpec::from_op(op) {
                self.pending_constructions.push(PendingConstruction {
                    key: RequestKey {
                        request_id,
                        op_index: op_index as u32,
                    },
                    segment_id: segment,
                    spec,
                    handle: None,
                });
            }
        }
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        let request = MutationRequest {
            request_id,
            segment_id: segment,
            operations,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendMutationRequest(request)],
            predictions,
        })
    }

    /// Predict one op against the current cache + staged in-batch
    /// pending entries. Returns `Some((PendingOp, OpPrediction))` if
    /// the op is overlayable (the caller stages the `PendingOp`),
    /// `None` for non-overlayable ops.
    ///
    /// The two values are strictly mirrors: `PendingOp.predicted` ==
    /// `OpPrediction`. Returning the pair (rather than just the
    /// prediction) lets the caller stage without a redundant clone
    /// of the op metadata. `PendingOp.op_inputs` carries the
    /// resolved input parameters so later predictions on the same
    /// domain can replay this op deterministically against a temp
    /// `Storage`.
    fn predict_one(
        &self,
        op: &MutationOp,
        segment: SegmentId,
        request_id: u64,
        op_index: usize,
        staged_pending: &[PendingOp],
    ) -> Option<(PendingOp, OpPrediction)> {
        // Resolve the storage id from a wire `StorageIdRef`. Returns
        // `(Some(id), None)` when fully resolved against an existing
        // entity; `(None, None)` for in-batch / cross-batch pending
        // refs we can't predict against (the prediction will be
        // recorded as `Unobserved`).
        fn resolve_storage_id(
            storage: &factory_core::world::StorageIdRef,
        ) -> Option<factory_types::StorageId> {
            match storage {
                factory_core::world::StorageIdRef::External { id, .. } => Some(*id),
                factory_core::world::StorageIdRef::Pending(_)
                | factory_core::world::StorageIdRef::PendingInScheduled { .. } => None,
            }
        }
        // Mirror of `resolve_storage_id` for factory refs. PR5: the
        // `FactoryBufferPush` / `FactoryBufferPull` ops carry a
        // `FactoryIdRef`, which the overlay can predict against only
        // when it resolves to an existing entity (not Pending /
        // PendingInScheduled refs).
        fn resolve_factory_id(
            factory: &factory_core::world::FactoryIdRef,
        ) -> Option<factory_types::FactoryId> {
            match factory {
                factory_core::world::FactoryIdRef::External { id, .. } => Some(*id),
                factory_core::world::FactoryIdRef::Pending(_)
                | factory_core::world::FactoryIdRef::PendingInScheduled { .. } => None,
            }
        }
        // Mirror of `resolve_storage_id` / `resolve_factory_id` for
        // station refs. PR6: the `StationSlotAddItems` /
        // `StationSlotRemoveItems` ops carry a `StationIdRef`.
        fn resolve_station_id(
            station: &factory_core::world::StationIdRef,
        ) -> Option<factory_types::StationId> {
            match station {
                factory_core::world::StationIdRef::External { id, .. } => Some(*id),
                factory_core::world::StationIdRef::Pending(_)
                | factory_core::world::StationIdRef::PendingInScheduled { .. } => None,
            }
        }
        // Build a `PendingOp` from a (predicted, op_inputs, domain) triple.
        let mk_op = |predicted: OpPrediction,
                     op_inputs: PendingOpInputs,
                     domain: DomainKey|
         -> (PendingOp, OpPrediction) {
            let pred_clone = predicted.clone();
            (
                PendingOp {
                    key: RequestKey {
                        request_id,
                        op_index: op_index as u32,
                    },
                    domain,
                    predicted,
                    op_inputs,
                },
                pred_clone,
            )
        };

        match op {
            MutationOp::StoragePull {
                storage,
                max_stacks,
                stack_size,
            } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StoragePull {
                            storage_id: factory_types::StorageId::NONE,
                            max_stacks: *max_stacks,
                            stack_size: *stack_size,
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => OpPrediction::StoragePull(predict_storage_pull(
                            cached,
                            &priors,
                            *max_stacks,
                            *stack_size,
                            self.universe.slot_limit_registry(),
                        )),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StoragePull {
                        storage_id,
                        max_stacks: *max_stacks,
                        stack_size: *stack_size,
                    },
                    domain,
                ))
            }
            MutationOp::StorageSetSlot {
                storage,
                index,
                stack,
            } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StorageSetSlot {
                            storage_id: factory_types::StorageId::NONE,
                            index: *index,
                            stack: *stack,
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => OpPrediction::StorageSetSlot(predict_storage_set_slot(
                            cached,
                            &priors,
                            *index,
                            *stack,
                            self.universe.slot_limit_registry(),
                        )),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StorageSetSlot {
                        storage_id,
                        index: *index,
                        stack: *stack,
                    },
                    domain,
                ))
            }
            MutationOp::StorageTakeSlot { storage, index } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StorageTakeSlot {
                            storage_id: factory_types::StorageId::NONE,
                            index: *index,
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => OpPrediction::StorageTakeSlot(predict_storage_take_slot(
                            cached,
                            &priors,
                            *index,
                            self.universe.slot_limit_registry(),
                        )),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StorageTakeSlot {
                        storage_id,
                        index: *index,
                    },
                    domain,
                ))
            }
            MutationOp::StorageMoveStack { storage, from, to } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StorageMoveStack {
                            storage_id: factory_types::StorageId::NONE,
                            from: *from,
                            to: *to,
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => OpPrediction::StorageMoveStack(predict_storage_move_stack(
                            cached,
                            &priors,
                            *from,
                            *to,
                            self.universe.slot_limit_registry(),
                        )),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StorageMoveStack {
                        storage_id,
                        from: *from,
                        to: *to,
                    },
                    domain,
                ))
            }
            MutationOp::StorageSplitStack {
                storage,
                from,
                count,
                to,
            } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StorageSplitStack {
                            storage_id: factory_types::StorageId::NONE,
                            from: *from,
                            count: *count,
                            to: *to,
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => {
                            OpPrediction::StorageSplitStack(predict_storage_split_stack(
                                cached,
                                &priors,
                                *from,
                                *count,
                                *to,
                                self.universe.slot_limit_registry(),
                            ))
                        }
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StorageSplitStack {
                        storage_id,
                        from: *from,
                        count: *count,
                        to: *to,
                    },
                    domain,
                ))
            }
            MutationOp::StoragePushStacks { storage, stacks } => {
                let Some(storage_id) = resolve_storage_id(storage) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StoragePushStacks {
                            storage_id: factory_types::StorageId::NONE,
                            stacks: stacks.clone(),
                        },
                        DomainKey::Storage(factory_types::StorageId::NONE),
                    ));
                };
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self.cache_view.observed_storage(segment, storage_id) {
                        None => OpPrediction::Unobserved,
                        Some(cached) => {
                            OpPrediction::StoragePushStacks(predict_storage_push_stacks(
                                cached,
                                &priors,
                                stacks,
                                self.universe.slot_limit_registry(),
                            ))
                        }
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StoragePushStacks {
                        storage_id,
                        stacks: stacks.clone(),
                    },
                    domain,
                ))
            }
            MutationOp::FactoryBufferPush {
                factory,
                port,
                stack,
            } => {
                let Some(factory_id) = resolve_factory_id(factory) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::FactoryBufferPush {
                            factory_id: factory_types::FactoryId::NONE,
                            port: *port,
                            stack: *stack,
                        },
                        DomainKey::FactoryItemBuffer(factory_types::FactoryId::NONE, *port),
                    ));
                };
                let domain = DomainKey::FactoryItemBuffer(factory_id, *port);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self
                        .cache_view
                        .observed_factory_buffer(segment, factory_id)
                        .and_then(|cached| {
                            buffer_slot_info_for(cached, *port).map(|info| (cached, info.clone()))
                        }) {
                        None => OpPrediction::Unobserved,
                        Some((_cached, info)) => {
                            OpPrediction::FactoryBufferPush(predict_factory_buffer_push(
                                &info,
                                &priors,
                                *stack,
                                self.universe.slot_limit_registry(),
                            ))
                        }
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::FactoryBufferPush {
                        factory_id,
                        port: *port,
                        stack: *stack,
                    },
                    domain,
                ))
            }
            MutationOp::FactoryBufferPull {
                factory,
                port,
                count,
            } => {
                let Some(factory_id) = resolve_factory_id(factory) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::FactoryBufferPull {
                            factory_id: factory_types::FactoryId::NONE,
                            port: *port,
                            count: *count,
                        },
                        DomainKey::FactoryItemBuffer(factory_types::FactoryId::NONE, *port),
                    ));
                };
                let domain = DomainKey::FactoryItemBuffer(factory_id, *port);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    match self
                        .cache_view
                        .observed_factory_buffer(segment, factory_id)
                        .and_then(|cached| {
                            buffer_slot_info_for(cached, *port).map(|info| (cached, info.clone()))
                        }) {
                        None => OpPrediction::Unobserved,
                        Some((_cached, info)) => {
                            OpPrediction::FactoryBufferPull(predict_factory_buffer_pull(
                                &info,
                                &priors,
                                *count,
                                self.universe.slot_limit_registry(),
                            ))
                        }
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::FactoryBufferPull {
                        factory_id,
                        port: *port,
                        count: *count,
                    },
                    domain,
                ))
            }
            MutationOp::StationSlotAddItems {
                station,
                slot,
                quantity,
            } => {
                let Some(station_id) = resolve_station_id(station) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StationSlotAddItems {
                            station_id: factory_types::StationId::NONE,
                            slot: *slot,
                            quantity: *quantity,
                        },
                        DomainKey::StationSlot(factory_types::StationId::NONE, *slot),
                    ));
                };
                let domain = DomainKey::StationSlot(station_id, *slot);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    let cached_count = self
                        .cache_view
                        .observed_station(segment, station_id)
                        .and_then(|entry| entry.slots().get(slot.0 as usize))
                        .map(|info| info.item_count);
                    match cached_count {
                        None => OpPrediction::Unobserved,
                        Some(count) => OpPrediction::StationSlotAddItems(
                            predict_station_slot_add_items(count, &priors, *quantity),
                        ),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StationSlotAddItems {
                        station_id,
                        slot: *slot,
                        quantity: *quantity,
                    },
                    domain,
                ))
            }
            MutationOp::StationSlotRemoveItems {
                station,
                slot,
                quantity,
            } => {
                let Some(station_id) = resolve_station_id(station) else {
                    return Some(mk_op(
                        OpPrediction::Unobserved,
                        PendingOpInputs::StationSlotRemoveItems {
                            station_id: factory_types::StationId::NONE,
                            slot: *slot,
                            quantity: *quantity,
                        },
                        DomainKey::StationSlot(factory_types::StationId::NONE, *slot),
                    ));
                };
                let domain = DomainKey::StationSlot(station_id, *slot);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let predicted = if priors_chain_is_poisoned(&priors) {
                    OpPrediction::Unobserved
                } else {
                    let cached_count = self
                        .cache_view
                        .observed_station(segment, station_id)
                        .and_then(|entry| entry.slots().get(slot.0 as usize))
                        .map(|info| info.item_count);
                    match cached_count {
                        None => OpPrediction::Unobserved,
                        Some(count) => OpPrediction::StationSlotRemoveItems(
                            predict_station_slot_remove_items(count, &priors, *quantity),
                        ),
                    }
                };
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StationSlotRemoveItems {
                        station_id,
                        slot: *slot,
                        quantity: *quantity,
                    },
                    domain,
                ))
            }
            // Anything else is non-overlayable.
            _ => None,
        }
    }

    /// Submits a world-scoped [`PowerTopologyRequest`] to the server.
    ///
    /// Runs the local validator before enqueueing so obvious errors
    /// (cross-world refs, unresolved pending-in-batch, stale
    /// generations, unknown entities) never hit the wire. Commit
    /// semantics are best-effort: per-op failures at apply time surface
    /// in `AppliedPowerTopology::op_failures`.
    pub fn request_power_topology(
        &mut self,
        ops: Vec<PowerTopologyOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        // World existence is guaranteed by `ClientWorldMut` construction,
        // but we re-check through `universe.world()` so the early-validator
        // path is self-contained.
        let Some(world_ref) = self.universe.world(self.world_id) else {
            return Err(WorldMutationError::InvalidPowerTopology {
                op_index: 0,
                kind: PowerTopologyErrorKind::WorldNotFound {
                    world_id: self.world_id,
                },
            });
        };
        if let Err((op_index, kind)) = validate_power_topology_ops(&world_ref, &ops) {
            return Err(WorldMutationError::InvalidPowerTopology { op_index, kind });
        }

        let request_id = self.requests.next_request_id;
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        let request = PowerTopologyRequest {
            request_id,
            world_id: self.world_id,
            ops,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendPowerTopologyRequest(request)],
            // Power-topology ops have no overlay layer — caller
            // observes the empty vec to know there's nothing to
            // unwrap.
            predictions: Vec::new(),
        })
    }

    /// Withdraw a previously-submitted mutation by `request_id`.
    ///
    /// The client doesn't know the server-allocated handle at submit
    /// time — it's learned from the [`MutationScheduled`] /
    /// [`PowerTopologyScheduled`] broadcast. This method resolves the
    /// `request_id` to that handle via the client's
    /// `request_to_handle` bookkeeping and emits the wire envelope.
    ///
    /// Returns the [`ClientOutput`] stream to dispatch on the transport
    /// (a single `SendCancelScheduledMutation` envelope). This method
    /// does **not** mutate the client's local scheduled queues — the
    /// authoritative teardown happens when the server's broadcast
    /// `MutationCancelled` arrives back through
    /// [`crate::ClientInput::ReceiveMutationCancelled`], which is
    /// already handled idempotently. Doing a local optimistic clear
    /// here would force a compensation path on server-side rejection
    /// (e.g. the cancel raced the apply); waiting on the broadcast is
    /// simpler and observable.
    ///
    /// Errors:
    /// - [`CancelError::UnknownRequestId`] when `request_id` isn't
    ///   tracked at all.
    /// - [`CancelError::NotYetScheduled`] when the submission is still
    ///   awaiting the `MutationScheduled` broadcast that carries the
    ///   handle.
    pub fn cancel(&mut self, request_id: u64) -> Result<Vec<ClientOutput>, CancelError> {
        if let Some(&handle) = self.requests.request_to_handle.get(&request_id) {
            return Ok(vec![ClientOutput::SendCancelScheduledMutation(
                CancelScheduledMutation { handle },
            )]);
        }
        if self.requests.pending.contains_key(&request_id) {
            return Err(CancelError::NotYetScheduled { request_id });
        }
        Err(CancelError::UnknownRequestId { request_id })
    }

    /// Total pending request count (both families share the `u64` id space).
    pub fn pending_count(&self) -> usize {
        self.requests.pending.len()
    }

    /// Segment-scoped mutations scheduled but not yet applied.
    pub fn scheduled_segment_count(&self) -> usize {
        self.requests
            .scheduled_mutations
            .values()
            .map(|v| v.len())
            .sum()
    }

    /// Power-topology requests scheduled but not yet applied.
    pub fn scheduled_power_topology_count(&self) -> usize {
        self.requests
            .scheduled_power_topology
            .values()
            .map(|v| v.len())
            .sum()
    }
}
