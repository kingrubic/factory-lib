//! World-scoped wire-submission sub-view.
//!
//! [`WorldMutator`] is the unified submission surface for both
//! wire-mutation families (segment [`SegmentMutationRequest`] and world-scoped
//! [`WorldMutationRequest`]). Reached via
//! [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
//! Holds disjoint reborrows of the pending/next-id bookkeeping from the
//! client subsystem so both families share a unified `request_id` space.

use std::collections::{BTreeMap, HashMap};

use factory_core::world::{Universe, validate_power_topology_ops};
use factory_protocol::mutation::{SegmentMutationRequest, SegmentMutationScheduled, SegmentOp};
use factory_protocol::power_topology::{
    PowerTopologyOp, WorldMutationErrorKind, WorldMutationRequest, WorldMutationScheduled, WorldOp,
};
use factory_protocol::{AppliedMappings, CancelScheduledMutation, ScheduledMutationHandle};
use factory_types::{SegmentId, Ticks, WorldId};

use crate::ClientOutput;
use crate::overlay::{
    DomainKey, OpPrediction, OverlayService, PendingOp, PendingOpInputs, RequestKey,
    buffer_slot_info_for, predict_factory_buffer_pull, predict_factory_buffer_push,
    predict_slot_add_items, predict_slot_remove_items, predict_storage_move_stack,
    predict_storage_pull, predict_storage_push_stacks, predict_storage_set_slot,
    predict_storage_split_stack, predict_storage_take_slot,
};
use crate::pending_constructions::{ConstructionSpec, PendingConstruction, PendingConstructions};
use crate::pending_removals::{PendingRemoval, PendingRemovals, RemovalSpec};
use crate::services::{OverlayCacheView, OverlayRegistries};

/// Per-subsystem request tracking shared by every wire family.
///
/// Owned by [`crate::SimState`] and reborrowed through
/// [`crate::ClientWorldMut`] / [`WorldMutator`] so adding a new wire
/// family (e.g. fluid-topology, drone-topology) grows this struct and its
/// accessors instead of widening every downstream facade's lifetime-bound
/// borrow list.
#[derive(Default)]
pub struct ClientRequestBookkeeping {
    /// Requests awaiting server acknowledgement (`request_id → sent_at_tick`).
    /// Shared across all wire families — the `u64` id space is unified so
    /// collisions are impossible.
    pub pending: HashMap<u64, Ticks>,
    /// Next request id to assign (monotonically increasing).
    pub next_request_id: u64,
    /// Segment mutations scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_mutations: BTreeMap<Ticks, Vec<SegmentMutationScheduled>>,
    /// Power-topology requests scheduled for future application, keyed by
    /// `apply_at_tick`.
    pub scheduled_power_topology: BTreeMap<Ticks, Vec<WorldMutationScheduled>>,
    /// Universe-tier mutations scheduled for future application,
    /// keyed by `apply_at_tick`. Server-origin only — the only insert site
    /// is [`crate::handle_universe_mutation_scheduled_inner`]. Drained at
    /// the matching apply tick by
    /// [`crate::mutation_pump::apply_scheduled_universe_mutations_impl`].
    pub scheduled_universe_mutations:
        BTreeMap<Ticks, Vec<factory_protocol::mutation::UniverseMutationScheduled>>,
    /// Spatial-segment mutations scheduled
    /// for future application, keyed by `apply_at_tick`. Parallel to
    /// [`Self::scheduled_mutations`] for the spatial wire family
    /// (`factory_drone::mutation::SpatialSegmentOp`). Populated on
    /// receipt of `BroadcastAddonScheduled`
    /// (`ClientInput::ReceiveAddonScheduled`); drained
    /// at the matching apply tick by
    /// [`crate::mutation_pump::apply_scheduled_spatial_mutations_impl`].
    pub scheduled_spatial:
        BTreeMap<Ticks, Vec<factory_drone::mutation::SpatialSegmentMutationScheduled>>,
    /// Client-originated **ghost mutations** scheduled for
    /// future application, keyed by `apply_at_tick`. World-scoped sibling
    /// of [`Self::scheduled_spatial`] for the ghost wire family
    /// (`factory_drone::mutation::GhostOp`). Populated on receipt of
    /// `BroadcastAddonScheduled` carrying a `SpatialAddonScheduled::Ghost`
    /// (`ClientInput::ReceiveAddonScheduled`) and on resync
    /// (`SpatialWorldBundle.pending_ghost_mutations`); drained at the
    /// matching apply tick by
    /// [`crate::mutation_pump::apply_scheduled_ghost_mutations_impl`].
    pub scheduled_ghost: BTreeMap<Ticks, Vec<factory_drone::mutation::GhostMutationScheduled>>,
    /// Server-origin **spatial-tier universe-scoped** mutations scheduled for
    /// future application, keyed by `apply_at_tick` (GH #145). Sibling of
    /// [`Self::scheduled_universe_mutations`] for the spatial tier (the
    /// drone-network / transport-cost registry lifecycle,
    /// `factory_drone::mutation::SpatialUniverseOp`). Populated on receipt of
    /// `BroadcastAddonScheduled` carrying a `SpatialAddonScheduled::Universe`
    /// (`ClientInput::ReceiveAddonScheduled`) and on full-resync replay;
    /// drained at the matching apply tick by
    /// [`crate::mutation_pump::apply_scheduled_spatial_universe_mutations_impl`].
    /// The only insert site is
    /// [`crate::handle_spatial_universe_mutation_scheduled_inner`] (server-origin
    /// — no client-request path).
    pub scheduled_spatial_universe:
        BTreeMap<Ticks, Vec<factory_drone::mutation::SpatialUniverseMutationScheduled>>,
    /// `request_id → server-allocated handle` map, populated on
    /// [`SegmentMutationScheduled`] / [`WorldMutationScheduled`] broadcast
    /// receipt. Used by [`WorldMutator::cancel`] to look up the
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
    pub handle_mappings: HashMap<ScheduledMutationHandle, AppliedMappings>,
    /// Apply tick per entry in [`handle_mappings`], used by the GC
    /// sweep in [`crate::mutation_pump::apply_scheduled_mutations_impl`]
    /// to drop stale entries once `current_tick` moves past the liveness
    /// window (see [`factory_protocol::LIVENESS_TIMEOUT_TICKS`]). Stored
    /// alongside rather than on `SegmentIdMappings` so the wire-format type
    /// stays untouched.
    pub handle_mapping_apply_ticks: HashMap<ScheduledMutationHandle, Ticks>,
    /// Ghost-tier sibling of [`Self::handle_mappings`]: mirrors the
    /// server's `HandleIndexEntry::AppliedGhost { mappings }`, populated at local
    /// ghost-apply time from each batch's allocated
    /// [`GhostIdMappings`](factory_drone::mutation::GhostIdMappings). Read by the
    /// spatial-tier `factory_drone::mutation::resolve_ghost_cross_batch_refs`
    /// pre-pass so a client resolves a `PendingInScheduled` ghost ref locally
    /// (lockstep). Rehydrated on resync from
    /// `SpatialWorldBundle.ghost_handle_mappings`.
    pub ghost_handle_mappings:
        HashMap<ScheduledMutationHandle, factory_drone::mutation::GhostIdMappings>,
    /// Apply tick per entry in [`Self::ghost_handle_mappings`] for the same GC
    /// sweep as [`Self::handle_mapping_apply_ticks`].
    pub ghost_handle_mapping_apply_ticks: HashMap<ScheduledMutationHandle, Ticks>,
}

/// Ack for a submission that made it to the wire. Carries the
/// client-local `request_id` (for matching future `AppliedSegmentMutation` /
/// `SegmentMutationRejected`), the outputs to dispatch on the transport, and
/// (for segment mutations) per-op render-overlay predictions parallel
/// to the submitted ops vec.
///
/// The server-allocated handle is not known at submit time — it arrives
/// later via the [`SegmentMutationScheduled`] broadcast. Callers that need the
/// handle (e.g. to reference a pending entity in a follow-up batch via
/// [`factory_core::world::FactoryIdRef::PendingInScheduled`], or to
/// cancel) observe the broadcast through the normal client-output
/// stream. Cancel is by `request_id`; see [`WorldMutator::cancel`].
///
/// `predictions` is non-empty only for `request_segment` submissions:
/// `predictions[i]` is `Some` when the overlay can predict op `i`
/// locally (storage item ops, factory connection-buffer push/pull,
/// station-slot add/remove), and
/// `None` for ops without a prediction layer (`SegmentOp::AddFactory`,
/// `SegmentOp::SetFactoryRecipe`, etc.). For non-segment submissions
/// (`request_power_topology`) the field is an empty vec.
#[derive(Debug, Clone)]
pub struct SubmissionAck {
    pub request_id: u64,
    pub outputs: Vec<ClientOutput>,
    /// Per-op predicted return value. `None` covers "non-overlayable
    /// op kind" (e.g. `AddFactory`), "couldn't predict" (cache miss /
    /// pending ref / target slot OOB), **and config-class ops** (e.g.
    /// `SetStorageMode`) which are overlay-tracked for the render-side
    /// projection but have no return value to surface to the cursor —
    /// the embedder treats all three identically here; the per-tick
    /// cache resync (and the projected-read query) surface the
    /// authoritative / projected result. Empty for non-segment
    /// submission paths.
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

/// Errors produced by [`WorldMutator::cancel`] when the local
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
    /// `pending`) but the `SegmentMutationScheduled` broadcast carrying the
    /// server-allocated handle hasn't arrived yet. Callers can retry
    /// after one transport RTT or drop the cancel if the user's intent
    /// no longer applies.
    NotYetScheduled { request_id: u64 },
    /// The cancel arrived too late for a tick-aligned
    /// fan-out. Computed locally as `local_current_tick + 1 >=
    /// scheduled_apply_at_tick`; the server applies the same check
    /// (with its own `current_tick + effective_floor()`) and silently
    /// drops the wire cancel when it fails, so a passing local check
    /// is necessary but not sufficient. The entry will apply on its
    /// originally-scheduled tick.
    TooLate {
        request_id: u64,
        apply_at_tick: factory_types::Ticks,
    },
    /// The client is in AwaitingResync. The local gate
    /// rejects player-initiated cancels before they hit the wire.
    AwaitingResync { request_id: u64 },
}

/// Errors produced by [`WorldMutator`] during local-side request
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
        kind: WorldMutationErrorKind,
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
    /// The request would have pushed one of the captured-intent
    /// registries — [`PendingConstructions`](crate::pending_constructions)
    /// for `Add*` ops, [`PendingRemovals`](crate::pending_removals) for
    /// `Remove*` ops — past its cap. Structural ops are not overlay-
    /// predicted, so they don't count against the overlay queue; this is
    /// the parallel bound that stops a structural-only batch from growing
    /// the registries without limit. Like [`Self::OverlayQueueFull`] the
    /// whole submission is rejected (nothing hits the wire), and the cap
    /// is shared with the overlay (all three hold in-flight client intent
    /// and are cleared together on resync). Caller can retry once some
    /// in-flight structural ops resolve (apply / reject / cancel /
    /// resync).
    PendingRegistryFull {
        /// Entries already tracked in the affected registry.
        current: usize,
        /// Configured cap on the registry (shared with the overlay).
        cap: usize,
        /// Newly-captured structural ops the failed submission would add.
        attempted: usize,
    },
    /// The client is in AwaitingResync. The local gate
    /// rejects player input before it hits the wire so the UI can
    /// grey out controls during the resync window. The server's
    /// matching gate covers the path for clients that
    /// bypass this check.
    AwaitingResync,
}

/// World-scoped wire-submission facade.
///
/// Holds a reborrow of the client's request-bookkeeping table, the
/// render-overlay's `OverlayService` (mutable, for predicted-op
/// queueing), and a cache view (immutable, for predicted-op
/// computation) so the rest of the client stays usable. Reached via
/// [`ClientWorldMut::mutations`](crate::ClientWorldMut::mutations).
pub struct WorldMutator<'a> {
    world_id: WorldId,
    universe: &'a Universe,
    requests: &'a mut ClientRequestBookkeeping,
    overlay: &'a mut OverlayService,
    pending_constructions: &'a mut PendingConstructions,
    pending_removals: &'a mut PendingRemovals,
    /// Captured-intent registry for client-origin `GhostOp::PlaceGhost`
    /// placeholders. Separate from `pending_constructions`.
    pending_ghost_constructions: &'a mut PendingConstructions,
    cache_view: OverlayCacheView<'a>,
    /// Snapshot of `SimState.awaiting_resync` at WorldMutator
    /// construction. The top-of-method gates check this flag and reject
    /// player input before the wire pipeline runs. The constructor
    /// snapshots the value to avoid re-borrowing `SimState` past the
    /// disjoint-field split that yields the WorldMutator.
    awaiting_resync: bool,
}

impl<'a> WorldMutator<'a> {
    pub(crate) fn new(
        world_id: WorldId,
        universe: &'a Universe,
        requests: &'a mut ClientRequestBookkeeping,
        registries: &'a mut OverlayRegistries,
        cache_view: OverlayCacheView<'a>,
        awaiting_resync: bool,
    ) -> Self {
        // Split the grouped registries back into the disjoint field
        // borrows the submission path uses (overlay write vs the two
        // captured-intent registries vs the immutable cache view).
        let OverlayRegistries {
            overlay,
            pending_constructions,
            pending_removals,
            pending_ghost_constructions,
        } = registries;
        Self {
            world_id,
            universe,
            requests,
            overlay,
            pending_constructions,
            pending_removals,
            pending_ghost_constructions,
            cache_view,
            awaiting_resync,
        }
    }

    /// Returns the world this submission surface is scoped to.
    pub fn world_id(&self) -> WorldId {
        self.world_id
    }

    /// Submits a segment-scoped [`SegmentMutationRequest`] to the server.
    ///
    /// Validates `segment ∈ self.world_id` locally before enqueueing
    /// the wire request; a cross-world segment is rejected as
    /// [`WorldMutationError::CrossWorldSegment`] without hitting the wire.
    ///
    /// Walks `operations` in order: for each op the render-overlay can
    /// predict (storage item ops, factory connection-buffer push/pull,
    /// station-slot add/remove), the value resolver runs against the cached state plus
    /// any earlier in-batch predictions plus any earlier-batch
    /// pending overlay entries, producing an
    /// [`OpPrediction`](crate::overlay::OpPrediction) returned in
    /// `predictions[i]` and stored as a [`PendingOp`](crate::overlay::PendingOp).
    /// Ops without a predicted return value
    /// (`SegmentOp::AddFactory`, etc.) get `predictions[i] = None`.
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
    /// `AppliedSegmentMutation::operation_failures`.
    pub fn request_segment(
        &mut self,
        segment: SegmentId,
        operations: Vec<SegmentOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        // Local gate. Reject player input before it hits
        // the wire so the UI can grey out controls during the resync
        // window. The server-side gate covers the bypass path.
        if self.awaiting_resync {
            return Err(WorldMutationError::AwaitingResync);
        }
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
        // (storage_item_ops / factory_buffer_item_ops / slot_item_ops),
        // `categorize_operations` already preserves op-index order, so
        // wire order is the same order the server applies. Across bins
        // (e.g. a same-batch `[SetStorageSlotLimitConfigId, StoragePush]`),
        // the server applies the config bin first while we read cached
        // pre-batch state — that drift is detected at apply time via
        // mismatch detection (see `pair_matches`). Cross-bin same-batch
        // composition is a documented best-effort path; the safety net
        // is `PendingResultMismatch`.
        let mut predictions: Vec<Option<OpPrediction>> = vec![None; operations.len()];
        let mut staged_pending: Vec<PendingOp> = Vec::with_capacity(operations.len());
        for (op_index, op) in operations.iter().enumerate() {
            if let Some(pending) =
                self.predict_one(op, segment, request_id, op_index, &staged_pending)
            {
                // Value ops carry `Some(prediction)`; config-class ops
                // carry `None` (no return value to surface to the
                // cursor). `None` is indistinguishable from a
                // non-overlayable op to the embedder — the projection
                // and reconcile still track the entry.
                predictions[op_index] = pending.predicted.clone();
                staged_pending.push(pending);
            }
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

        // Parallel cap on the captured-intent registries. `Add*`/`Remove*`
        // ops are not overlay-predicted, so a structural-only batch slips
        // past the overlay check above; bound the registries against the
        // same cap so they can't grow without limit. Checked before any
        // state is committed so the rejection stays transactional. The two
        // registries are checked independently (a batch can carry both
        // `Add*` and `Remove*`).
        let cap = self.overlay.capacity();
        let add_count = operations
            .iter()
            .filter(|op| ConstructionSpec::from_op(op).is_some())
            .count();
        if add_count > 0 && self.pending_constructions.len() + add_count > cap {
            return Err(WorldMutationError::PendingRegistryFull {
                current: self.pending_constructions.len(),
                cap,
                attempted: add_count,
            });
        }
        let remove_count = operations
            .iter()
            .filter(|op| RemovalSpec::from_op(op).is_some())
            .count();
        if remove_count > 0 && self.pending_removals.len() + remove_count > cap {
            return Err(WorldMutationError::PendingRegistryFull {
                current: self.pending_removals.len(),
                cap,
                attempted: remove_count,
            });
        }

        // Past the cap check — commit overlay entries and bump the
        // request id counter.
        for pending in staged_pending {
            self.overlay.push(pending);
        }
        // Capture every `Add*` op into the pending-construction
        // registry so the embedder can render placeholders without
        // waiting for the `SegmentMutationScheduled` broadcast roundtrip
        // (~1 RTT). `handle` is `None` here; the broadcast handler
        // calls `rebind_to_handle` once the server-allocated handle
        // arrives.
        for (op_index, op) in operations.iter().enumerate() {
            let key = RequestKey {
                request_id,
                op_index: op_index as u32,
            };
            if let Some(spec) = ConstructionSpec::from_op(op) {
                self.pending_constructions.push(PendingConstruction {
                    key,
                    segment_id: segment,
                    spec,
                    handle: None,
                });
            }
            // Capture every `Remove*` op into the pending-removal
            // registry — the twin of the construction capture above — so
            // the embedder can render a "being torn down" affordance
            // instantly. `handle` is bound on the scheduled broadcast.
            if let Some(spec) = RemovalSpec::from_op(op) {
                self.pending_removals.push(PendingRemoval {
                    key,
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

        let request = SegmentMutationRequest {
            request_id,
            segment_id: segment,
            operations,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendSegmentMutationRequest(request)],
            predictions,
        })
    }

    /// Predict one op against the current cache + staged in-batch
    /// pending entries. Returns `Some(PendingOp)` if the op is
    /// overlayable (caller stages it), `None` for non-overlayable ops.
    /// Caller reads `pending.predicted.clone()` once for the
    /// `predictions[op_index]` slot before moving the rest into
    /// `staged_pending`.
    fn predict_one(
        &self,
        op: &SegmentOp,
        segment: SegmentId,
        request_id: u64,
        op_index: usize,
        staged_pending: &[PendingOp],
    ) -> Option<PendingOp> {
        // Resolve the storage id from a wire `StorageIdRef`. `None`
        // for in-batch / cross-batch pending refs — caller short-
        // circuits with `?` and the op gets no overlay entry
        // (predictions[op_index] stays `None`, embedder treats as
        // non-overlayable, no per-op events fire at apply / cancel).
        fn resolve_storage_id(
            storage: &factory_core::world::StorageIdRef,
        ) -> Option<factory_types::StorageId> {
            match storage {
                factory_core::world::StorageIdRef::External { id, .. } => Some(*id),
                factory_core::world::StorageIdRef::Pending(_)
                | factory_core::world::StorageIdRef::PendingInScheduled { .. } => None,
            }
        }
        fn resolve_factory_id(
            factory: &factory_core::world::FactoryIdRef,
        ) -> Option<factory_types::FactoryId> {
            match factory {
                factory_core::world::FactoryIdRef::External { id, .. } => Some(*id),
                factory_core::world::FactoryIdRef::Pending(_)
                | factory_core::world::FactoryIdRef::PendingInScheduled { .. } => None,
            }
        }
        fn resolve_station_id(
            station: &factory_core::world::SlotBankIdRef,
        ) -> Option<factory_types::SlotBankId> {
            match station {
                factory_core::world::SlotBankIdRef::External { id, .. } => Some(*id),
                factory_core::world::SlotBankIdRef::Pending(_)
                | factory_core::world::SlotBankIdRef::PendingInScheduled { .. } => None,
            }
        }
        // Build a `PendingOp` from a (predicted, op_inputs, domain) triple.
        // Returns `PendingOp` only; caller derives the prediction slot
        // for `predictions[op_index]` via a single `predicted.clone()`
        // before moving the rest of the entry into `staged_pending`.
        let mk_op =
            |predicted: OpPrediction, op_inputs: PendingOpInputs, domain: DomainKey| -> PendingOp {
                PendingOp {
                    key: RequestKey {
                        request_id,
                        op_index: op_index as u32,
                    },
                    segment_id: segment,
                    domain,
                    predicted: Some(predicted),
                    op_inputs,
                }
            };
        // Build a config-class `PendingOp` — no return value to
        // predict (`predicted: None`). Tracked only so the read-side
        // fold replays it (mode / slot-limit change visible in the
        // projection and to later same-domain value ops) and so
        // reconcile drops it / snaps back on a per-op apply failure.
        let mk_config_op = |op_inputs: PendingOpInputs, domain: DomainKey| -> PendingOp {
            PendingOp {
                key: RequestKey {
                    request_id,
                    op_index: op_index as u32,
                },
                segment_id: segment,
                domain,
                predicted: None,
                op_inputs,
            }
        };

        match op {
            SegmentOp::StoragePull {
                storage,
                max_stacks,
                stack_size,
            } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StoragePull(predict_storage_pull(
                    cached,
                    &priors,
                    *max_stacks,
                    *stack_size,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::StorageSetSlot {
                storage,
                index,
                stack,
            } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StorageSetSlot(predict_storage_set_slot(
                    cached,
                    &priors,
                    *index,
                    *stack,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::StorageTakeSlot { storage, index } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StorageTakeSlot(predict_storage_take_slot(
                    cached,
                    &priors,
                    *index,
                    self.universe.slot_limit_registry(),
                ));
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StorageTakeSlot {
                        storage_id,
                        index: *index,
                    },
                    domain,
                ))
            }
            SegmentOp::StorageMoveStack { storage, from, to } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StorageMoveStack(predict_storage_move_stack(
                    cached,
                    &priors,
                    *from,
                    *to,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::StorageSplitStack {
                storage,
                from,
                count,
                to,
            } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StorageSplitStack(predict_storage_split_stack(
                    cached,
                    &priors,
                    *from,
                    *count,
                    *to,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::StoragePushStacks { storage, stacks } => {
                let storage_id = resolve_storage_id(storage)?;
                let domain = DomainKey::Storage(storage_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_storage(segment, storage_id)?;
                let predicted = OpPrediction::StoragePushStacks(predict_storage_push_stacks(
                    cached,
                    &priors,
                    stacks,
                    self.universe.slot_limit_registry(),
                ));
                Some(mk_op(
                    predicted,
                    PendingOpInputs::StoragePushStacks {
                        storage_id,
                        stacks: stacks.clone(),
                    },
                    domain,
                ))
            }
            SegmentOp::FactoryBufferPush {
                factory,
                port,
                stack,
            } => {
                let factory_id = resolve_factory_id(factory)?;
                let domain = DomainKey::Factory(factory_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self
                    .cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                // Gate on the port existing in the cached factory — keeps
                // the existing "no entry for an OOB port" behaviour. The
                // fold itself tolerates a port a prior recipe/resize later
                // removes (composition soundness).
                buffer_slot_info_for(cached, *port)?;
                let predicted = OpPrediction::FactoryBufferPush(predict_factory_buffer_push(
                    cached.info(),
                    cached.slot_limit_config_id(),
                    &priors,
                    *port,
                    *stack,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::FactoryBufferPull {
                factory,
                port,
                count,
            } => {
                let factory_id = resolve_factory_id(factory)?;
                let domain = DomainKey::Factory(factory_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self
                    .cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                buffer_slot_info_for(cached, *port)?;
                let predicted = OpPrediction::FactoryBufferPull(predict_factory_buffer_pull(
                    cached.info(),
                    cached.slot_limit_config_id(),
                    &priors,
                    *port,
                    *count,
                    self.universe.slot_limit_registry(),
                ));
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
            SegmentOp::SlotAddItems {
                bank: station,
                slot,
                quantity,
            } => {
                let station_id = resolve_station_id(station)?;
                let domain = DomainKey::Station(station_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_station(segment, station_id)?;
                // Gate on the slot existing in the cached station — keeps
                // the existing "no entry for an OOB slot" behaviour.
                cached.slots().get(slot.0 as usize)?;
                let predicted = OpPrediction::SlotAddItems(predict_slot_add_items(
                    cached.info(),
                    &priors,
                    *slot,
                    *quantity,
                ));
                Some(mk_op(
                    predicted,
                    PendingOpInputs::SlotAddItems {
                        station_id,
                        slot: *slot,
                        quantity: *quantity,
                    },
                    domain,
                ))
            }
            SegmentOp::SlotRemoveItems {
                bank: station,
                slot,
                quantity,
            } => {
                let station_id = resolve_station_id(station)?;
                let domain = DomainKey::Station(station_id);
                let priors = collect_priors(self.overlay, staged_pending, domain);
                let cached = self.cache_view.observed_station(segment, station_id)?;
                cached.slots().get(slot.0 as usize)?;
                let predicted = OpPrediction::SlotRemoveItems(predict_slot_remove_items(
                    cached.info(),
                    &priors,
                    *slot,
                    *quantity,
                ));
                Some(mk_op(
                    predicted,
                    PendingOpInputs::SlotRemoveItems {
                        station_id,
                        slot: *slot,
                        quantity: *quantity,
                    },
                    domain,
                ))
            }
            // Config-class storage ops: no return value, tracked so the
            // read-side fold projects the new mode / slot-limit and
            // reconcile snaps back on per-op apply failure. Gated on
            // observation (same as the value ops) so we only track ops
            // we can render.
            SegmentOp::SetStorageMode { storage, mode } => {
                let storage_id = resolve_storage_id(storage)?;
                self.cache_view.observed_storage(segment, storage_id)?;
                let domain = DomainKey::Storage(storage_id);
                Some(mk_config_op(
                    PendingOpInputs::SetStorageMode {
                        storage_id,
                        mode: *mode,
                    },
                    domain,
                ))
            }
            SegmentOp::SetStorageSlotLimitConfigId { storage, config_id } => {
                let storage_id = resolve_storage_id(storage)?;
                self.cache_view.observed_storage(segment, storage_id)?;
                let domain = DomainKey::Storage(storage_id);
                Some(mk_config_op(
                    PendingOpInputs::SetStorageSlotLimitConfigId {
                        storage_id,
                        config_id: *config_id,
                    },
                    domain,
                ))
            }
            // Config-class factory ops: no return value, tracked so the
            // read-side fold projects the new buffer shape (filters /
            // counts / displacement) and reconcile snaps back on per-op
            // apply failure. Gated on observation (the factory buffer
            // cache entry) so we only track ops we can render.
            SegmentOp::SetFactoryRecipe {
                factory,
                recipe,
                ticks_per_cycle,
            } => {
                let factory_id = resolve_factory_id(factory)?;
                self.cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                let domain = DomainKey::Factory(factory_id);
                Some(mk_config_op(
                    PendingOpInputs::SetFactoryRecipe {
                        factory_id,
                        recipe: recipe.clone(),
                        ticks_per_cycle: *ticks_per_cycle,
                    },
                    domain,
                ))
            }
            SegmentOp::SetFactoryRecipeWithBuffers {
                factory,
                recipe,
                ticks_per_cycle,
            } => {
                let factory_id = resolve_factory_id(factory)?;
                self.cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                let domain = DomainKey::Factory(factory_id);
                Some(mk_config_op(
                    PendingOpInputs::SetFactoryRecipeWithBuffers {
                        factory_id,
                        recipe: recipe.clone(),
                        ticks_per_cycle: *ticks_per_cycle,
                    },
                    domain,
                ))
            }
            SegmentOp::ClearFactoryRecipe { factory } => {
                let factory_id = resolve_factory_id(factory)?;
                self.cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                let domain = DomainKey::Factory(factory_id);
                Some(mk_config_op(
                    PendingOpInputs::ClearFactoryRecipe { factory_id },
                    domain,
                ))
            }
            SegmentOp::ResizeFactoryBuffers {
                factory,
                target_inputs,
                target_outputs,
            } => {
                let factory_id = resolve_factory_id(factory)?;
                self.cache_view
                    .observed_factory_buffer(segment, factory_id)?;
                let domain = DomainKey::Factory(factory_id);
                Some(mk_config_op(
                    PendingOpInputs::ResizeFactoryBuffers {
                        factory_id,
                        target_inputs: *target_inputs,
                        target_outputs: *target_outputs,
                    },
                    domain,
                ))
            }
            // Config-class station ops: no return value, tracked so the
            // read-side fold projects the new slot config and reconcile
            // snaps back on per-op apply failure. Gated on observation.
            SegmentOp::SetSlotItemType {
                bank: station,
                slot,
                item_type,
            } => {
                let station_id = resolve_station_id(station)?;
                self.cache_view.observed_station(segment, station_id)?;
                let domain = DomainKey::Station(station_id);
                Some(mk_config_op(
                    PendingOpInputs::SetSlotItemType {
                        station_id,
                        slot: *slot,
                        item_type: *item_type,
                    },
                    domain,
                ))
            }
            SegmentOp::SetSlotMode {
                bank: station,
                slot,
                mode,
            } => {
                let station_id = resolve_station_id(station)?;
                self.cache_view.observed_station(segment, station_id)?;
                let domain = DomainKey::Station(station_id);
                Some(mk_config_op(
                    PendingOpInputs::SetSlotMode {
                        station_id,
                        slot: *slot,
                        mode: *mode,
                    },
                    domain,
                ))
            }
            SegmentOp::SetSlotBankLimitConfigId {
                bank: station,
                config_id,
            } => {
                let station_id = resolve_station_id(station)?;
                self.cache_view.observed_station(segment, station_id)?;
                let domain = DomainKey::Station(station_id);
                Some(mk_config_op(
                    PendingOpInputs::SetSlotBankLimitConfigId {
                        station_id,
                        config_id: *config_id,
                    },
                    domain,
                ))
            }
            // Anything else is non-overlayable.
            _ => None,
        }
    }

    /// Submits a world-scoped [`WorldMutationRequest`] to the server.
    ///
    /// Runs the local validator before enqueueing so obvious errors
    /// (cross-world refs, unresolved pending-in-batch, stale
    /// generations, unknown entities) never hit the wire. Commit
    /// semantics are best-effort: per-op failures at apply time surface
    /// in `AppliedWorldMutation::op_failures`.
    pub fn request_power_topology(
        &mut self,
        ops: Vec<PowerTopologyOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        // Local gate. See request_segment for rationale.
        if self.awaiting_resync {
            return Err(WorldMutationError::AwaitingResync);
        }
        // World existence is guaranteed by `ClientWorldMut` construction,
        // but we re-check through `universe.world()` so the early-validator
        // path is self-contained.
        let Some(world_ref) = self.universe.world(self.world_id) else {
            return Err(WorldMutationError::InvalidPowerTopology {
                op_index: 0,
                kind: WorldMutationErrorKind::WorldNotFound {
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

        let request = WorldMutationRequest {
            request_id,
            world_id: self.world_id,
            ops: ops.into_iter().map(WorldOp::PowerTopology).collect(),
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendWorldMutationRequest(request)],
            // Power-topology ops have no overlay layer — caller
            // observes the empty vec to know there's nothing to
            // unwrap.
            predictions: Vec::new(),
        })
    }

    /// Submit a spatial-segment mutation
    /// request (the wire surface for
    /// [`factory_drone::mutation::SpatialSegmentOp::SetStationDroneCount`]).
    ///
    /// Mirrors [`Self::request_segment`] for the spatial wire family
    /// but is simpler: no overlay predictions (spatial wire ops are not
    /// overlay-predicted), no pending-construction registry rebind
    /// (spatial ops are not construction-related), and External-only
    /// refs (no cross-batch resolver pass).
    ///
    /// Schedule-time validation is server-side via
    /// `handle_client_spatial_mutation_impl`; the local checks here
    /// are only the `AwaitingResync` gate + segment-existence /
    /// world-ownership pre-flight (so obvious mistakes don't hit the
    /// wire).
    pub fn request_spatial_segment(
        &mut self,
        segment: SegmentId,
        operations: Vec<factory_drone::mutation::SpatialSegmentOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        if self.awaiting_resync {
            return Err(WorldMutationError::AwaitingResync);
        }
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

        let request_id = self.requests.next_request_id;
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        let request = factory_drone::mutation::SpatialSegmentMutationRequest {
            request_id,
            segment_id: segment,
            operations,
        };
        // Encode the typed request into the generic outbound addon frame
        // (thin-layer encode; tag 0 = spatial). The embedder ships
        // it to the server's `ServerInput::ClientAddonMutation`.
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendAddonMutationRequest {
                tag: crate::SPATIAL_ADDON_TAG,
                payload: factory_addon_types::encode_addon_frame(
                    &factory_drone::mutation::SpatialAddonRequest::Segment(request),
                ),
            }],
            // No overlay predictions for spatial wire ops — the
            // post-apply cache refresh flows through the
            // `mark_stations_dirty_batch` cross-crate seam.
            predictions: Vec::new(),
        })
    }

    /// Submit a **world-scoped** ghost-placement request (the wire surface
    /// for [`factory_drone::mutation::GhostOp::PlaceGhost`]).
    ///
    /// Unlike [`Self::request_spatial_segment`] this is world-scoped
    /// ([`Self::world_id`]) rather than segment-scoped — each op carries
    /// its own target `segment` (a paste spans segments). The only
    /// local gate is `AwaitingResync`; the server validates world
    /// ownership at schedule and per-op segment liveness at apply
    /// (best-effort, surfaced in `AppliedGhostMutation::operation_failures`).
    ///
    /// World-scoped, heterogeneous: a `Vec<GhostOp>` may mix `PlaceGhost` and
    /// `ConfigureGhost` (copy-paste is a batch of `ConfigureGhost`).
    ///
    /// Each `PlaceGhost` op pushes an eager
    /// [`PendingConstruction`] into `pending_ghost_constructions`
    /// (handle `None` until the `GhostMutationScheduled` broadcast rebinds
    /// it) so the embedder renders a placeholder instantly, ~1 RTT before
    /// the authoritative apply. `ConfigureGhost` renders no placeholder
    /// (its eager in-flight config fold is render-only). No overlay
    /// value-predictions (ghost ops have no predicted return value).
    pub fn request_ghost_mutations(
        &mut self,
        operations: Vec<factory_drone::mutation::GhostOp>,
    ) -> Result<SubmissionAck, WorldMutationError> {
        if self.awaiting_resync {
            return Err(WorldMutationError::AwaitingResync);
        }

        let request_id = self.requests.next_request_id;
        self.requests.next_request_id += 1;
        self.requests
            .pending
            .insert(request_id, self.universe.current_tick());

        // Capture an eager placeholder per PlaceGhost op (handle bound
        // later on the scheduled broadcast). `match` (not irrefutable
        // `let`) so a future `GhostOp` variant forces a decision here.
        for (i, op) in operations.iter().enumerate() {
            match op {
                factory_drone::mutation::GhostOp::PlaceGhost { spec, segment, .. } => {
                    self.pending_ghost_constructions.push(PendingConstruction {
                        key: RequestKey {
                            request_id,
                            op_index: i as u32,
                        },
                        segment_id: *segment,
                        // The overlay placeholder renders the born-config
                        // target; the material bill is construction-process
                        // data with no render surface here.
                        spec: spec.target.clone(),
                        handle: None,
                    });
                }
                // No eager placeholder for a configure — the eager in-flight
                // config fold over the already-replicated ghost is render-only
                // and originator-local. The configure still applies
                // + replicates at `apply_at_tick`.
                factory_drone::mutation::GhostOp::ConfigureGhost { .. } => {}
                // No eager render for a cancel (an eager removal-prediction
                // is a future option); the cancel still applies at `apply_at_tick`,
                // dropping the replicated ghost on every peer.
                factory_drone::mutation::GhostOp::CancelGhost { .. } => {}
                // No eager render for a capacity config — it has no
                // per-ghost placeholder; it applies at `apply_at_tick` and the
                // replicated pool converges via the per-world checksum.
                factory_drone::mutation::GhostOp::SetConstructionCapacity { .. } => {}
                // Likewise the build-time config — no placeholder.
                factory_drone::mutation::GhostOp::SetConstructionBuildTime { .. } => {}
                // Likewise the depot ops + trip-cost config — world-keyed
                // config-class state with no per-ghost placeholder; they
                // apply at `apply_at_tick` and the replicated depot converges
                // via the per-world checksum.
                factory_drone::mutation::GhostOp::PlaceConstructionDepot { .. }
                | factory_drone::mutation::GhostOp::RemoveConstructionDepot
                | factory_drone::mutation::GhostOp::SetConstructionTransportCost { .. } => {}
            }
        }

        let request = factory_drone::mutation::GhostMutationRequest {
            request_id,
            world_id: self.world_id,
            operations,
        };
        Ok(SubmissionAck {
            request_id,
            outputs: vec![ClientOutput::SendAddonMutationRequest {
                tag: crate::SPATIAL_ADDON_TAG,
                payload: factory_addon_types::encode_addon_frame(
                    &factory_drone::mutation::SpatialAddonRequest::Ghost(request),
                ),
            }],
            // No overlay predictions for ghost wire ops.
            predictions: Vec::new(),
        })
    }

    /// Withdraw a previously-submitted mutation by `request_id`.
    ///
    /// The client doesn't know the server-allocated handle at submit
    /// time — it's learned from the [`SegmentMutationScheduled`] /
    /// [`WorldMutationScheduled`] broadcast. This method resolves the
    /// `request_id` to that handle via the client's
    /// `request_to_handle` bookkeeping and emits the wire envelope.
    ///
    /// Returns the [`ClientOutput`] stream to dispatch on the transport
    /// (a single `SendCancelScheduledMutation` envelope). This method
    /// does **not** mutate the client's local scheduled queues — the
    /// authoritative teardown happens when the server's broadcast
    /// `Cancelled` arrives back through
    /// [`crate::ClientInput::ReceiveCancelled`], which is
    /// already handled idempotently. Doing a local optimistic clear
    /// here would force a compensation path on server-side rejection
    /// (e.g. the cancel raced the apply); waiting on the broadcast is
    /// simpler and observable.
    ///
    /// Errors:
    /// - [`CancelError::UnknownRequestId`] when `request_id` isn't
    ///   tracked at all.
    /// - [`CancelError::NotYetScheduled`] when the submission is still
    ///   awaiting the `SegmentMutationScheduled` broadcast that carries the
    ///   handle.
    pub fn cancel(&mut self, request_id: u64) -> Result<Vec<ClientOutput>, CancelError> {
        // Local gate. See request_segment for rationale.
        if self.awaiting_resync {
            return Err(CancelError::AwaitingResync { request_id });
        }
        if let Some(&handle) = self.requests.request_to_handle.get(&request_id) {
            // Conservative local pre-check. Walk the
            // scheduled queues for this handle; if the apply tick is
            // already too close (`current_tick + 1 >= apply_at_tick`),
            // the server's matching check will reject too — surface
            // the failure here so the caller can avoid sending a
            // doomed wire cancel.
            //
            // Note: the local current_tick may lag the server by an
            // RTT, so a *passing* local check is necessary but not
            // sufficient. The server's silent drop on rejection is
            // the authoritative gate.
            let apply_at_tick = scheduled_apply_at_tick_for(self.requests, handle);
            if let Some(apply_at_tick) = apply_at_tick {
                let current_tick = self.universe.current_tick();
                if current_tick + 1 >= apply_at_tick {
                    return Err(CancelError::TooLate {
                        request_id,
                        apply_at_tick,
                    });
                }
            }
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

    /// Spatial-segment mutations scheduled
    /// but not yet applied. Parallel to [`Self::scheduled_segment_count`]
    /// for the spatial wire family.
    pub fn scheduled_spatial_count(&self) -> usize {
        self.requests
            .scheduled_spatial
            .values()
            .map(|v| v.len())
            .sum()
    }
}

/// Locate the `apply_at_tick` for a [`ScheduledMutationHandle`]
/// across all four scheduled-mutation queues. O(n) over pending
/// entries; pending counts are bounded by the effective-floor window
/// so the walk stays cheap.
fn scheduled_apply_at_tick_for(
    requests: &ClientRequestBookkeeping,
    handle: ScheduledMutationHandle,
) -> Option<factory_types::Ticks> {
    for (&tick, entries) in &requests.scheduled_mutations {
        if entries.iter().any(|m| m.handle == handle) {
            return Some(tick);
        }
    }
    for (&tick, entries) in &requests.scheduled_power_topology {
        if entries.iter().any(|r| r.handle == handle) {
            return Some(tick);
        }
    }
    for (&tick, entries) in &requests.scheduled_universe_mutations {
        if entries.iter().any(|m| m.handle == handle) {
            return Some(tick);
        }
    }
    for (&tick, entries) in &requests.scheduled_spatial_universe {
        if entries.iter().any(|m| m.handle == handle) {
            return Some(tick);
        }
    }
    None
}
