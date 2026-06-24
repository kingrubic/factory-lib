//! Render-overlay prediction for in-flight mutation requests.
//!
//! See [`docs/claude/overlay.md`](../../docs/claude/overlay.md) for
//! the full design and lifecycle. This module owns the pending-op
//! queue + per-domain index + value resolvers; the per-call-site
//! contracts (lifecycle hooks, mismatch detection, etc.) live in
//! `factory-client/src/lib.rs` and `factory-host/src/lib.rs`.
//!
//! # Big picture
//!
//! Remote clients can't synchronously read the result of a mutation —
//! the wire pipeline schedules ops for `current + min_apply_latency` and
//! only emits authoritative `OpResult`s once the apply tick fires. For
//! latency-sensitive UI (storage pulls from a chest, item-buffer push,
//! station-slot tweaks) that's an unacceptable delay. The overlay layer
//! lets the local client render an *optimistic* answer immediately:
//!
//! 1. **Submit time** — `WorldMutator::request_segment` walks
//!    the submitted `Vec<SegmentOp>`. For each op the overlay can
//!    predict, the resolver runs against the cached state plus any
//!    earlier overlay entries that touch the same domain, producing an
//!    `OpPrediction` returned to the caller and stored as a
//!    [`PendingOp`].
//! 2. **Schedule** — server broadcasts `SegmentMutationScheduled`. We
//!    [`OverlayService::rebind_to_handle`] the entry by `request_id` →
//!    `ScheduledMutationHandle` so later apply/cancel paths can match
//!    by handle.
//! 3. **Apply** — server broadcasts `AppliedSegmentMutation`. We compare the
//!    authoritative `op_results[op_index]` against our prediction.
//!    Match → drop the entry silently. Mismatch → drop and surface
//!    `ClientOutput::PendingResultMismatch` so the UI can correct.
//! 4. **Reject / cancel** — drop the entry, surface a corresponding
//!    `ClientOutput::Pending*` event.
//! 5. **Resync** — wholesale `clear()`; the snapshot rehydration drops
//!    every in-flight entry along with the rest of the prediction
//!    state.
//!
//! # Domain composition
//!
//! Predictions chain: if the queue already has a `StoragePull` entry
//! against `Storage(s)`, a new `StoragePull` against the same storage
//! must see the post-first-pull state. The per-domain index
//! (`per_domain`) lets the resolver enumerate prior entries touching a
//! given domain without walking the full queue, and the prediction
//! function applies them to the cached state in submission order.
//!
//! # Determinism contract
//!
//! Overlay entries **must not** influence the deterministic sim. They
//! are render-only state that exists to mask latency for the local
//! client; server and remote clients see no overlay. The lockstep
//! `state_hash` cross-check still must pass with overlay active.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use factory_core::logistics::{
    MultiStack, ObservedStorageState, SlotLimitConfigRegistry, Stack, StorageMode,
};
use factory_core::production::FactoryBufferPort;
use factory_protocol::ScheduledMutationHandle;
use factory_types::{FactoryId, SegmentId, SlotLimitConfigId, StationId, StationSlotId, StorageId};

use crate::factory_buffer_state_cache::FactoryBufferStateCacheEntry;

/// Default per-`OverlayService` cap on in-flight prediction entries.
/// Submitting a request that would push the queue past this cap returns
/// [`crate::WorldMutationError::OverlayQueueFull`] without hitting the
/// wire. Tuned high enough that legitimate UI flows (1-2 in-flight per
/// click at 32 TPS, ~3 tick apply latency — the GH #172 lead-time
/// floor) never hit it; low enough
/// that a runaway loop doesn't unbounded-grow memory before the cap
/// surfaces. Override via [`OverlayService::with_capacity`] for tests.
pub const DEFAULT_OVERLAY_CAPACITY: usize = 256;

/// Stable composite key for a pending overlay entry. `request_id` plus
/// `op_index` matches the keying used by `AppliedSegmentMutation.op_results`,
/// `AppliedSegmentMutation.operation_failures`, and the wire `SegmentOp` vec
/// — the same composite addresses the entry on every lifecycle edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestKey {
    pub request_id: u64,
    pub op_index: u32,
}

/// Display domain a prediction touches. The per-domain index lets the
/// resolver enumerate prior overlay entries against the same view
/// without walking the full queue. `FactoryItemBuffer` is keyed
/// per-port — two ops on the same factory but different ports touch
/// disjoint state and don't compose. `StationSlot` is keyed per
/// `(station, slot)` — slots on the same station hold disjoint
/// item-count state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DomainKey {
    Storage(StorageId),
    /// One factory connection-buffer port. Push and pull on the same
    /// `(factory, port)` chain; ops on different ports of the same
    /// factory don't.
    FactoryItemBuffer(FactoryId, FactoryBufferPort),
    /// One station slot. Add and remove on the same `(station, slot)`
    /// chain; ops on different slots of the same station don't.
    StationSlot(StationId, StationSlotId),
}

/// Predicted return value for a **value-class** overlayable op. Mirrors
/// `OpResult`'s per-variant payloads so apply-time comparison is a
/// structural equality check.
///
/// Every variant carries a real prediction. Two cases produce no
/// prediction: ops we couldn't predict (cache miss, pending ref, target
/// slot/port OOB) get no overlay entry at all, and **config-class** ops
/// ([`PendingOp::predicted`] = `None`, e.g. `SetStorageMode`) get an
/// entry with no value to compare. Both surface as `None` in the
/// `predictions` vec. The per-op overlay-event rule:
/// `PendingResultMismatch` fires only when there was a real prediction
/// to compare against (value class); `PendingOpFailedAtApply` fires for
/// **any** tracked entry whose op landed in `operation_failures`
/// (value *or* config — the config-class snap-back).
#[derive(Debug, Clone, PartialEq)]
pub enum OpPrediction {
    StoragePull(Vec<MultiStack>),
    StorageSetSlot(Option<Stack>),
    StorageTakeSlot(Option<Stack>),
    StorageMoveStack(Option<Stack>),
    StorageSplitStack(Option<Stack>),
    StoragePushStacks(Vec<Stack>),
    FactoryBufferPush(u16),
    FactoryBufferPull(Option<Stack>),
    StationSlotAddItems(u16),
    StationSlotRemoveItems(u16),
}

/// Resolved input parameters for a predicted op, carried alongside
/// the `OpPrediction` so prior ops can be replayed deterministically
/// against a temp Storage when computing later predictions on the
/// same domain. `StorageId` is resolved at predict time (not
/// `StorageIdRef`) because we already looked it up to compute the
/// initial prediction; storing it resolved avoids a second lookup
/// on replay.
///
/// Determinism contract: `op_inputs` is render-side only. It feeds
/// stack-local temp Storage instances inside `predict_one()` and
/// prior replay; mutations to those temps never escape into sim or
/// caches.
#[derive(Debug, Clone)]
pub enum PendingOpInputs {
    StoragePull {
        storage_id: StorageId,
        max_stacks: u32,
        stack_size: u16,
    },
    StorageSetSlot {
        storage_id: StorageId,
        index: u32,
        stack: Stack,
    },
    StorageTakeSlot {
        storage_id: StorageId,
        index: u32,
    },
    StorageMoveStack {
        storage_id: StorageId,
        from: u32,
        to: u32,
    },
    StorageSplitStack {
        storage_id: StorageId,
        from: u32,
        count: u16,
        to: u32,
    },
    StoragePushStacks {
        storage_id: StorageId,
        stacks: Vec<Stack>,
    },
    /// Config op: set a storage's extraction mode (FIFO/LIFO). No
    /// return value — a config-class entry whose `PendingOp::predicted`
    /// is `None`. Replayed into the temp `Storage` so the projection
    /// (and any later same-domain value op) composes against the new
    /// mode.
    SetStorageMode {
        storage_id: StorageId,
        mode: StorageMode,
    },
    /// Config op: set a storage's slot-limit config id. No return
    /// value (config-class). Replayed into the temp `Storage` so later
    /// same-domain `set_slot`/`move`/`split`/`push` ops resolve their
    /// per-item-type stack limits against the new config (composition
    /// soundness — the fold owns the new state).
    SetStorageSlotLimitConfigId {
        storage_id: StorageId,
        config_id: SlotLimitConfigId,
    },
    FactoryBufferPush {
        factory_id: FactoryId,
        port: FactoryBufferPort,
        stack: Stack,
    },
    FactoryBufferPull {
        factory_id: FactoryId,
        port: FactoryBufferPort,
        count: u16,
    },
    StationSlotAddItems {
        station_id: StationId,
        slot: StationSlotId,
        quantity: u16,
    },
    StationSlotRemoveItems {
        station_id: StationId,
        slot: StationSlotId,
        quantity: u16,
    },
}

/// State retained per in-flight predicted op. Lives in the overlay
/// queue between submit and authoritative-apply (or reject / cancel).
///
/// - `predicted` is the value-op return prediction we'll structurally
///   compare against the authoritative `OpResult` at apply time.
///   `None` for **config-class** entries (e.g. `SetStorageMode`,
///   `SetStorageSlotLimitConfigId`) — those produce no `OpResult`, so
///   there is nothing to compare; they're tracked only so the
///   read-side fold replays them and reconcile drops them (a per-op
///   apply failure still snaps back via `PendingOpFailedAtApply`).
/// - `op_inputs` is the resolved input parameters used at submit
///   time, retained so the read-side fold (and later same-domain
///   predictions) can replay this op deterministically against a temp
///   Storage.
/// - `segment_id` is the target segment of the submitted op. Carried
///   so per-world cleanup paths (per-world snapshot REPLACE,
///   `NetworkedClient::on_world_removed`) can drop the right entries
///   via [`OverlayService::drop_for_segments`].
#[derive(Debug, Clone)]
pub struct PendingOp {
    pub key: RequestKey,
    pub segment_id: SegmentId,
    pub domain: DomainKey,
    /// `Some` for value ops (apply-time comparison baseline); `None`
    /// for config-class ops with no `OpResult`.
    pub predicted: Option<OpPrediction>,
    pub op_inputs: PendingOpInputs,
}

/// Logical per-op queue + per-domain index for in-flight predicted
/// mutations. See module-level docs for the lifecycle.
#[derive(Debug, Clone)]
pub struct OverlayService {
    /// Logical queue of pending ops, ordered by submission via the
    /// `BTreeMap` sort on `RequestKey`. Composition reads this in
    /// order through the per-domain index below.
    pending: BTreeMap<RequestKey, PendingOp>,
    /// `domain → ordered list of RequestKeys touching that domain`,
    /// kept in submission order (matches the BTreeMap sort because
    /// `RequestKey` is `(request_id, op_index)` lex-sorted). Lets the
    /// resolver enumerate prior entries in O(touched) instead of O(n).
    per_domain: HashMap<DomainKey, Vec<RequestKey>>,
    /// Maps `request_id` → `ScheduledMutationHandle` after the
    /// `SegmentMutationScheduled` broadcast. Tracked here so cancel / apply
    /// paths can resolve handle-keyed broadcasts back to the affected
    /// queue entries without re-scanning `pending`.
    request_to_handle: HashMap<u64, ScheduledMutationHandle>,
    /// Cap on `pending.len()`. Submit-time check; rejection on
    /// overflow surfaces as `WorldMutationError::OverlayQueueFull`.
    capacity: usize,
}

impl Default for OverlayService {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_OVERLAY_CAPACITY)
    }
}

impl OverlayService {
    /// Construct an overlay with a custom queue cap. Tests use this
    /// to exercise the cap-rejection path without spinning up 256 ops.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            per_domain: HashMap::new(),
            request_to_handle: HashMap::new(),
            capacity,
        }
    }

    /// Returns the configured overflow cap.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Reset the overflow cap. Tests use this to exercise the
    /// `OverlayQueueFull` rejection path without filling the default
    /// 256-entry queue. Production callers should set the cap at
    /// construction via [`Self::with_capacity`].
    pub fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
    }

    /// Number of in-flight predicted entries.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Push a new pending entry into the queue + per-domain index.
    /// Caller is responsible for the cap check (compare
    /// [`Self::pending_count`] + new-entry count against
    /// [`Self::capacity`] before pushing) — returns silently here so
    /// the `request_segment` path can batch-validate before mutating.
    pub fn push(&mut self, op: PendingOp) {
        let key = op.key;
        let domain = op.domain;
        self.pending.insert(key, op);
        self.per_domain.entry(domain).or_default().push(key);
    }

    /// Drop a single pending entry by key. No-op if the entry is
    /// already gone (apply may race rejection paths in pathological
    /// cases; tolerating absence keeps lifecycle handlers idempotent).
    pub fn drop_entry(&mut self, key: RequestKey) -> Option<PendingOp> {
        let removed = self.pending.remove(&key)?;
        if let Some(domain_keys) = self.per_domain.get_mut(&removed.domain) {
            domain_keys.retain(|k| *k != key);
            if domain_keys.is_empty() {
                self.per_domain.remove(&removed.domain);
            }
        }
        Some(removed)
    }

    /// Drop every pending entry sharing `request_id`. Returns the
    /// removed entries in submission order so callers can emit one
    /// `ClientOutput` per dropped op.
    pub fn drop_request(&mut self, request_id: u64) -> Vec<PendingOp> {
        let keys: Vec<RequestKey> = self
            .pending
            .range(
                RequestKey {
                    request_id,
                    op_index: 0,
                }..=RequestKey {
                    request_id,
                    op_index: u32::MAX,
                },
            )
            .map(|(k, _)| *k)
            .collect();
        let mut removed = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(entry) = self.drop_entry(k) {
                removed.push(entry);
            }
        }
        self.request_to_handle.remove(&request_id);
        removed
    }

    /// Returns the server-allocated handle bound to `request_id`, or
    /// `None` if no `SegmentMutationScheduled` rebind has run yet for this
    /// request_id. Used by the apply-time reconciler to filter out
    /// `AppliedSegmentMutation` broadcasts that originated from a different
    /// client (cross-client `request_id` collisions are routine —
    /// each client's `request_id` counter starts at 0).
    pub fn handle_for_request(&self, request_id: u64) -> Option<ScheduledMutationHandle> {
        self.request_to_handle.get(&request_id).copied()
    }

    /// Drops every pending entry whose request was bound to `handle`.
    /// Used by the `Cancelled` lifecycle path, which keys by
    /// the server-allocated handle.
    pub fn drop_by_handle(&mut self, handle: ScheduledMutationHandle) -> Vec<PendingOp> {
        let request_id = self
            .request_to_handle
            .iter()
            .find_map(|(rid, h)| if *h == handle { Some(*rid) } else { None });
        match request_id {
            Some(rid) => self.drop_request(rid),
            None => Vec::new(),
        }
    }

    /// Records the server-allocated handle for a request after
    /// `SegmentMutationScheduled` arrives. Lookup by handle isn't needed at
    /// apply time (apply paths key by `(request_id, op_index)` from
    /// `AppliedSegmentMutation`) but is required for cancellation, which
    /// keys by handle (see [`Self::drop_by_handle`]).
    pub fn rebind_to_handle(&mut self, request_id: u64, handle: ScheduledMutationHandle) {
        if self
            .pending
            .range(
                RequestKey {
                    request_id,
                    op_index: 0,
                }..=RequestKey {
                    request_id,
                    op_index: u32::MAX,
                },
            )
            .next()
            .is_none()
        {
            // Don't track handles for requests we have no overlay
            // entries for — saves a stale entry sitting around for
            // every non-predicted submission.
            return;
        }
        self.request_to_handle.insert(request_id, handle);
    }

    /// Returns every pending op touching `domain` in submission
    /// order. Used by the value resolvers when composing predictions.
    pub fn pending_for_domain(&self, domain: DomainKey) -> impl Iterator<Item = &PendingOp> + '_ {
        self.per_domain
            .get(&domain)
            .into_iter()
            .flatten()
            .filter_map(|key| self.pending.get(key))
    }

    /// Iterate every pending entry. Used by `clear`-equivalent paths
    /// that need to enumerate before dropping (e.g. resync).
    pub fn iter(&self) -> impl Iterator<Item = &PendingOp> + '_ {
        self.pending.values()
    }

    /// Drops every in-flight entry. Called wholesale on resync since
    /// the snapshot rehydration invalidates whatever predictions were
    /// in flight against the pre-snapshot universe.
    pub fn clear(&mut self) {
        self.pending.clear();
        self.per_domain.clear();
        self.request_to_handle.clear();
    }

    /// Drops every in-flight entry whose `segment_id` is in `segments`.
    /// Used by per-world resync paths (per-world snapshot REPLACE,
    /// world removal) to invalidate just the affected world's
    /// predictions without disturbing entries for other still-live
    /// worlds. Returns the dropped entries in submission order so
    /// callers can emit per-entry cancellation events if needed.
    pub fn drop_for_segments(&mut self, segments: &BTreeSet<SegmentId>) -> Vec<PendingOp> {
        if segments.is_empty() {
            return Vec::new();
        }
        let keys: Vec<RequestKey> = self
            .pending
            .iter()
            .filter(|(_, op)| segments.contains(&op.segment_id))
            .map(|(k, _)| *k)
            .collect();
        keys.into_iter()
            .filter_map(|k| self.drop_entry(k))
            .collect()
    }
}

// =============================================================================
// Value resolvers — temp Storage strategy
//
// `predict_one_storage_op` is the single entry point. It:
//   1. Constructs a temp `Storage` from the cached `ObservedStorageState`
//      via `Storage::from_observed_state` (single source of truth for
//      slot/cursor reconstruction).
//   2. Replays every prior in-flight overlay entry on the same domain
//      via `replay_into_temp_storage` — uses each prior's `op_inputs`
//      to re-execute the matching `Storage::*` method against the temp.
//   3. Runs the new op's `Storage::*` method against the post-replay
//      temp, captures the result.
//   4. Returns the result to the caller; the temp Storage is dropped.
//
// Storage methods (`Storage::pull`, `set_slot`, etc.) are the single
// source of truth for arithmetic — overlay can never drift from sim
// apply because they call the same code.
// =============================================================================

use factory_core::logistics::Storage;

/// Replay a prior in-flight pending op against a temp `Storage` so
/// the next prediction sees the post-replay state. Match on
/// `op_inputs` and call the corresponding `Storage::*` method;
/// discard the return (the prior already captured it as `predicted`).
///
/// All priors carry real predictions — `predict_one` returns `None`
/// (no overlay entry) when it can't predict, so the queue never
/// holds an unpredictable entry to replay against.
fn replay_into_temp_storage(
    temp: &mut Storage,
    prior: &PendingOp,
    registry: &SlotLimitConfigRegistry,
) {
    let config = registry.get(temp.slot_limit_config_id());
    match &prior.op_inputs {
        PendingOpInputs::StoragePull {
            max_stacks,
            stack_size,
            ..
        } => {
            let _ = temp.pull(*max_stacks, *stack_size);
        }
        PendingOpInputs::StorageSetSlot { index, stack, .. } => {
            let _ = temp.set_slot(*index as usize, *stack, config);
        }
        PendingOpInputs::StorageTakeSlot { index, .. } => {
            let _ = temp.take_slot(*index as usize);
        }
        PendingOpInputs::StorageMoveStack { from, to, .. } => {
            let _ = temp.move_stack(*from as usize, *to as usize, config);
        }
        PendingOpInputs::StorageSplitStack {
            from, count, to, ..
        } => {
            let _ = temp.split_stack(*from as usize, *count, *to as usize, config);
        }
        PendingOpInputs::StoragePushStacks { stacks, .. } => {
            let _ = temp.push_stacks(stacks, config);
        }
        // Config ops mutate the temp in place so later same-domain
        // value ops in the replay (and the projected `observe()`) see
        // the new mode / slot-limit config — composition soundness.
        // The `config` read at the top of this function is the OLD
        // config; the next prior re-reads `temp.slot_limit_config_id()`
        // so a slot-limit change here takes effect for subsequent ops.
        PendingOpInputs::SetStorageMode { mode, .. } => {
            temp.set_mode(*mode);
        }
        PendingOpInputs::SetStorageSlotLimitConfigId { config_id, .. } => {
            temp.set_slot_limit_config_id(*config_id);
        }
        // Non-storage priors shouldn't appear on a Storage-keyed prior
        // list — the per-domain index is the source of truth. Tolerate
        // by leaving the temp untouched.
        PendingOpInputs::FactoryBufferPush { .. }
        | PendingOpInputs::FactoryBufferPull { .. }
        | PendingOpInputs::StationSlotAddItems { .. }
        | PendingOpInputs::StationSlotRemoveItems { .. } => {}
    }
}

/// Build a temp `Storage` from the cached `ObservedStorageState`
/// and replay every prior in-flight overlay entry that touches the
/// same domain. Returns the post-replay temp ready for the new
/// op's `Storage::*` method to run against.
fn build_replayed_temp_storage(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    registry: &SlotLimitConfigRegistry,
) -> Storage {
    let mut temp = Storage::from_observed_state(cached);
    for prior in priors {
        replay_into_temp_storage(&mut temp, prior, registry);
    }
    temp
}

/// Predict `Storage::pull` against the cached state plus priors.
pub fn predict_storage_pull(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    max_stacks: u32,
    stack_size: u16,
    registry: &SlotLimitConfigRegistry,
) -> Vec<MultiStack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    temp.pull(max_stacks, stack_size)
}

/// Predict `Storage::set_slot` against the cached state plus priors.
pub fn predict_storage_set_slot(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    index: u32,
    stack: Stack,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    let config = registry.get(temp.slot_limit_config_id());
    temp.set_slot(index as usize, stack, config)
}

/// Predict `Storage::take_slot` against the cached state plus priors.
pub fn predict_storage_take_slot(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    index: u32,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    temp.take_slot(index as usize)
}

/// Predict `Storage::move_stack` against the cached state plus priors.
pub fn predict_storage_move_stack(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    from: u32,
    to: u32,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    let config = registry.get(temp.slot_limit_config_id());
    temp.move_stack(from as usize, to as usize, config)
}

/// Predict `Storage::split_stack` against the cached state plus priors.
pub fn predict_storage_split_stack(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    from: u32,
    count: u16,
    to: u32,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    let config = registry.get(temp.slot_limit_config_id());
    temp.split_stack(from as usize, count, to as usize, config)
}

/// Predict `Storage::push_stacks` against the cached state plus priors.
pub fn predict_storage_push_stacks(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    stacks: &[Stack],
    registry: &SlotLimitConfigRegistry,
) -> Vec<Stack> {
    let mut temp = build_replayed_temp_storage(cached, priors, registry);
    let config = registry.get(temp.slot_limit_config_id());
    temp.push_stacks(stacks, config)
}

/// Project the full **new** storage state by folding every in-flight
/// op on the `Storage` domain over the cached base state.
///
/// This is the read-side half of the fold: where the submit-time
/// resolvers above run one op and keep only its *return value*
/// ([`OpPrediction`]), this builds the same replayed temp `Storage`
/// and instead surfaces the post-replay **observable state** the
/// resolvers throw away — slots, cursors (`next_drain`/`next_fill`),
/// mode, and `slot_limit_config_id` all reflect the in-flight ops. The
/// renderer draws this; authoritative reads (the unfolded cache entry)
/// still give the old state side by side (transition rendering is the
/// embedder's choice — see `docs/claude/overlay.md`).
///
/// `priors` must be the domain's in-flight ops in submission order
/// (from [`OverlayService::pending_for_domain`]); composition is
/// against the new state, so a config op earlier in the list (mode /
/// slot-limit change) is visible to later value ops here. The caller
/// short-circuits the empty-`priors` (miss) path to a zero-copy
/// borrow of the cache entry; this function is only the hit path.
pub fn project_storage(
    cached: &ObservedStorageState,
    priors: &[&PendingOp],
    registry: &SlotLimitConfigRegistry,
) -> ObservedStorageState {
    let temp = build_replayed_temp_storage(cached, priors, registry);
    temp.observe(cached.storage_id)
}

// =============================================================================
// Factory connection-buffer item ops (push + pull)
// =============================================================================
//
// Value-resolver follows the same pattern as the storage ops above:
// build a temp `InputItemBuffer` from the cached `BufferSlotInfo`
// (`InputItemBuffer::from_observed_buffer_state`), replay any prior
// overlay entries against the same `(factory, port)` domain, then run
// the new op's `inc_item_count` / `dec_item_count` against the temp.
// `InputItemBuffer` and `OutputItemBuffer` share `ItemBufferState`
// arithmetic, so we always build the temp as `InputItemBuffer`
// regardless of port direction — see
// `InputItemBuffer::from_observed_buffer_state` doc.

use factory_core::logistics::buffer::{BufferSlotInfo, InputItemBuffer};

/// Replay a prior in-flight pending op against a temp
/// `InputItemBuffer` so the next prediction sees the post-replay state.
/// Match on `op_inputs` and call the corresponding `inc_item_count` /
/// `dec_item_count`; discard the return (the prior already captured it
/// as `predicted`).
fn replay_into_temp_factory_buffer(
    temp: &mut InputItemBuffer,
    prior: &PendingOp,
    registry: &SlotLimitConfigRegistry,
) {
    let config = registry.get(temp.slot_limit_config_id());
    match &prior.op_inputs {
        PendingOpInputs::FactoryBufferPush { stack, .. } => {
            let _ = temp.inc_item_count(stack.item_type, stack.item_count, config);
        }
        PendingOpInputs::FactoryBufferPull { count, .. } => {
            let _ = temp.dec_item_count(*count);
        }
        // The other PendingOpInputs variants only touch storage domains —
        // they should never appear on a FactoryItemBuffer-keyed prior,
        // but the per-domain index is the source of truth here so we
        // tolerate a mismatch by leaving the temp untouched.
        _ => {}
    }
}

/// Build a temp `InputItemBuffer` from the cached `BufferSlotInfo` and
/// replay every prior in-flight overlay entry that touches the same
/// `(factory, port)` domain. Returns the post-replay temp ready for
/// the new op's `inc_item_count` / `dec_item_count` to run against.
fn build_replayed_temp_factory_buffer(
    cached: &BufferSlotInfo,
    priors: &[&PendingOp],
    registry: &SlotLimitConfigRegistry,
) -> InputItemBuffer {
    let mut temp = InputItemBuffer::from_observed_buffer_state(cached);
    for prior in priors {
        replay_into_temp_factory_buffer(&mut temp, prior, registry);
    }
    temp
}

/// Predict `factory_buffer_push` against the cached buffer slot plus
/// priors. Returns the leftover (un-accepted) item count.
pub fn predict_factory_buffer_push(
    cached: &BufferSlotInfo,
    priors: &[&PendingOp],
    stack: Stack,
    registry: &SlotLimitConfigRegistry,
) -> u16 {
    let mut temp = build_replayed_temp_factory_buffer(cached, priors, registry);
    let config = registry.get(temp.slot_limit_config_id());
    temp.inc_item_count(stack.item_type, stack.item_count, config)
}

/// Predict `factory_buffer_pull` against the cached buffer slot plus
/// priors. Returns `Some(stack)` if items were pulled, `None` for an
/// empty buffer (or `count == 0`).
pub fn predict_factory_buffer_pull(
    cached: &BufferSlotInfo,
    priors: &[&PendingOp],
    count: u16,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let mut temp = build_replayed_temp_factory_buffer(cached, priors, registry);
    let item_type = temp.current_item_type()?;
    let leftover = temp.dec_item_count(count);
    let pulled = count - leftover;
    if pulled == 0 {
        return None;
    }
    Some(Stack::new(item_type, pulled))
}

/// Looks up the `BufferSlotInfo` for a `(factory, port)` view inside
/// the cache entry. Returns `None` if the port index is out of range
/// for the cached factory's buffer arrays. `pub(crate)` so the
/// world-mutations module can call it without re-implementing the
/// port-resolution match.
pub(crate) fn buffer_slot_info_for(
    cached: &FactoryBufferStateCacheEntry,
    port: FactoryBufferPort,
) -> Option<&BufferSlotInfo> {
    match port {
        FactoryBufferPort::Input(idx) => cached.inputs().get(idx),
        FactoryBufferPort::Output(idx) => cached.outputs().get(idx),
    }
}

// =============================================================================
// Station-slot item ops (add + remove)
// =============================================================================
//
// Value-resolver follows the simplest variant of the overlay
// pattern. The arithmetic is trivial:
//
// - add_items: `new_count = count + quantity` (sim path is unchecked
//   add; capacity is not enforced at the apply helper).
// - remove_items: `removed = quantity.min(count)`.
//
// `StationCacheEntry::slots()` exposes both `item_count` and
// `capacity` directly via `StationSlotInfo`, so a `from_observed_*`
// constructor would be ceremony — we duplicate the two-line
// arithmetic (see `docs/claude/overlay.md`).

/// Walks priors that touch the same `(station, slot)` domain and
/// computes the predicted item count after replaying them, starting
/// from `cached_count`. Each prior either adds its quantity (Add) or
/// subtracts what was actually removed (Remove).
///
/// A Remove prior subtracts `min(qty, available)` where
/// `available = running_count - cached_reserved_outgoing`, mirroring the
/// authoritative `apply_station_slot_remove_items` clamp against
/// `available_to_supply` (a supply slot's items committed to a drone
/// flight are NOT externally removable). `reserved_outgoing` is constant
/// through the replay — priors only mutate `item_count` (the drone
/// reserve/release is a server-authoritative sync, not a client-predicted
/// op) — so the cached value is the correct basis at every step.
/// Saturating arithmetic handles `running_count < reserved` (⇒ 0 removed,
/// matching the server). For demand slots (`reserved_outgoing == 0`) this
/// is byte-identical to clamping against the raw running count.
fn replayed_station_slot_count(
    cached_count: u16,
    cached_reserved_outgoing: u16,
    priors: &[&PendingOp],
) -> u16 {
    let mut count = cached_count;
    for prior in priors {
        match &prior.op_inputs {
            PendingOpInputs::StationSlotAddItems { quantity, .. } => {
                count = count.saturating_add(*quantity);
            }
            PendingOpInputs::StationSlotRemoveItems { quantity, .. } => {
                let available = count.saturating_sub(cached_reserved_outgoing);
                count = count.saturating_sub((*quantity).min(available));
            }
            // Other PendingOpInputs variants only touch storage / factory
            // domains — they should never appear on a StationSlot-keyed
            // prior list.
            _ => {}
        }
    }
    count
}

/// Predict `station_slot_add_items` against the cached slot count plus
/// priors. Returns the new item count after the add. Mirrors the sim
/// path's unchecked `count + quantity` (no capacity clamp at apply
/// time). `cached_reserved_outgoing` is threaded only so the prior
/// replay clamps Remove priors against available; the add itself is
/// unaffected by outgoing reservations.
pub fn predict_station_slot_add_items(
    cached_count: u16,
    cached_reserved_outgoing: u16,
    priors: &[&PendingOp],
    quantity: u16,
) -> u16 {
    let count = replayed_station_slot_count(cached_count, cached_reserved_outgoing, priors);
    count.saturating_add(quantity)
}

/// Predict `station_slot_remove_items` against the cached slot count
/// plus priors. Returns the count actually removed. Clamps against
/// `available = running_count - cached_reserved_outgoing`, mirroring the
/// sim path's `quantity.min(available_to_supply)` — so a predicted
/// removal on a supply slot with committed drone cargo matches the
/// authoritative result (otherwise `PendingResultMismatch` fires on
/// reconciliation).
pub fn predict_station_slot_remove_items(
    cached_count: u16,
    cached_reserved_outgoing: u16,
    priors: &[&PendingOp],
    quantity: u16,
) -> u16 {
    let count = replayed_station_slot_count(cached_count, cached_reserved_outgoing, priors);
    let available = count.saturating_sub(cached_reserved_outgoing);
    quantity.min(available)
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::Stack;
    use factory_core::production::FactoryBufferPort;

    fn entry(request_id: u64, op_index: u32, segment_id: SegmentId) -> PendingOp {
        let factory = FactoryId(0);
        let port = FactoryBufferPort::Output(0);
        PendingOp {
            key: RequestKey {
                request_id,
                op_index,
            },
            segment_id,
            domain: DomainKey::FactoryItemBuffer(factory, port),
            predicted: Some(OpPrediction::FactoryBufferPush(0)),
            op_inputs: PendingOpInputs::FactoryBufferPush {
                factory_id: factory,
                port,
                stack: Stack::new(0, 0),
            },
        }
    }

    #[test]
    fn drop_for_segments_removes_only_matching_segments() {
        let seg_a = SegmentId::new(0, 0);
        let seg_b = SegmentId::new(1, 0);
        let mut overlay = OverlayService::with_capacity(16);
        overlay.push(entry(0, 0, seg_a));
        overlay.push(entry(1, 0, seg_b));
        overlay.push(entry(2, 0, seg_a));

        let affected: BTreeSet<SegmentId> = [seg_a].into_iter().collect();
        let dropped = overlay.drop_for_segments(&affected);

        assert_eq!(dropped.len(), 2, "two seg_a entries match");
        assert_eq!(overlay.pending_count(), 1, "seg_b entry survives");
    }

    #[test]
    fn drop_for_segments_empty_set_is_noop() {
        let mut overlay = OverlayService::with_capacity(16);
        overlay.push(entry(0, 0, SegmentId::new(0, 0)));
        let dropped = overlay.drop_for_segments(&BTreeSet::new());
        assert!(dropped.is_empty());
        assert_eq!(overlay.pending_count(), 1);
    }
}
