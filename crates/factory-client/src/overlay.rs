//! Render-overlay prediction for in-flight mutation requests.
//!
//! See `.tmp/plan_render_overlay_prediction.md` for the full design and
//! `.tmp/plan_overlay_implementation.md` for the implementation roadmap
//! (PR3 ships the scaffolding + `storage_pull`; PR4-PR6 fill in the rest
//! of the predictable ops).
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
//! 1. **Submit time** — `WorldMutationClient::request_segment` walks
//!    the submitted `Vec<MutationOp>`. For each op the overlay can
//!    predict, the resolver runs against the cached state plus any
//!    earlier overlay entries that touch the same domain, producing an
//!    `OpPrediction` returned to the caller and stored as a
//!    [`PendingOp`].
//! 2. **Schedule** — server broadcasts `MutationScheduled`. We
//!    [`OverlayService::rebind_to_handle`] the entry by `request_id` →
//!    `ScheduledMutationHandle` so later apply/cancel paths can match
//!    by handle.
//! 3. **Apply** — server broadcasts `AppliedMutation`. We compare the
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

use std::collections::{BTreeMap, HashMap};

use factory_core::logistics::{
    MultiStack, ObservedStorageState, SlotLimitConfigRegistry, Stack, StorageMode,
};
use factory_protocol::ScheduledMutationHandle;
use factory_types::StorageId;

/// Default per-`OverlayService` cap on in-flight prediction entries.
/// Submitting a request that would push the queue past this cap returns
/// [`crate::WorldMutationError::OverlayQueueFull`] without hitting the
/// wire. Tuned high enough that legitimate UI flows (1-2 in-flight per
/// click at 32 TPS, ~1 tick apply latency) never hit it; low enough
/// that a runaway loop doesn't unbounded-grow memory before the cap
/// surfaces. Override via [`OverlayService::with_capacity`] for tests.
pub const DEFAULT_OVERLAY_CAPACITY: usize = 256;

/// Stable composite key for a pending overlay entry. `request_id` plus
/// `op_index` matches the keying used by `AppliedMutation.op_results`,
/// `AppliedMutation.operation_failures`, and the wire `MutationOp` vec
/// — the same composite addresses the entry on every lifecycle edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestKey {
    pub request_id: u64,
    pub op_index: u32,
}

/// Display domain a prediction touches. The per-domain index lets the
/// resolver enumerate prior overlay entries against the same view
/// without walking the full queue. PR3 only ships the storage variant;
/// later PRs add `FactoryItemBuffer` and `StationSlot` per their op
/// families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DomainKey {
    Storage(StorageId),
}

/// Predicted return value for an overlayable op. Mirrors the
/// `OpResult` variants emitted by the sim apply pipeline so apply-time
/// comparison is a structural equality check.
#[derive(Debug, Clone, PartialEq)]
pub enum OpPrediction {
    /// `MutationOp::StoragePull` — locally-computed
    /// `Vec<MultiStack>` produced against the cache plus earlier
    /// overlay entries.
    StoragePull(PredictedStoragePull),
}

/// Per-op prediction result for a `StoragePull`. `Predicted` carries
/// the locally-resolved stacks; `Unobserved` flags that the storage
/// wasn't in the cache so we couldn't compute a prediction. The
/// request still hits the wire; the authoritative result arrives via
/// `AppliedMutation.op_results`.
#[derive(Debug, Clone, PartialEq)]
pub enum PredictedStoragePull {
    Predicted(Vec<MultiStack>),
    Unobserved,
}

/// State retained per in-flight predicted op. Lives in the overlay
/// queue between submit and authoritative-apply (or reject / cancel).
/// The `predicted` field is what we'll structurally compare against
/// the authoritative `OpResult` at apply time.
#[derive(Debug, Clone)]
pub struct PendingOp {
    pub key: RequestKey,
    pub domain: DomainKey,
    pub predicted: OpPrediction,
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
    /// `MutationScheduled` broadcast. Tracked here so cancel / apply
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

    /// `true` if the queue is at capacity. Callers consult this
    /// before submission to decide whether to reject.
    pub fn is_at_capacity(&self) -> bool {
        self.pending.len() >= self.capacity
    }

    /// Push a new pending entry into the queue + per-domain index.
    /// Caller is responsible for the cap check (see
    /// [`Self::is_at_capacity`]) — returns silently here so the
    /// `request_segment` path can batch-validate before mutating.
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
    /// `None` if no `MutationScheduled` rebind has run yet for this
    /// request_id. Used by the apply-time reconciler to filter out
    /// `AppliedMutation` broadcasts that originated from a different
    /// client (cross-client `request_id` collisions are routine —
    /// each client's `request_id` counter starts at 0).
    pub fn handle_for_request(&self, request_id: u64) -> Option<ScheduledMutationHandle> {
        self.request_to_handle.get(&request_id).copied()
    }

    /// Drops every pending entry whose request was bound to `handle`.
    /// Used by the `MutationCancelled` lifecycle path, which keys by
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
    /// `MutationScheduled` arrives. Lookup by handle isn't needed at
    /// apply time (apply paths key by `(request_id, op_index)` from
    /// `AppliedMutation`) but is required for cancellation, which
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
}

// =============================================================================
// Value resolvers
// =============================================================================

/// Predict the result of `MutationOp::StoragePull` against a cached
/// `ObservedStorageState` plus any prior overlay entries touching the
/// same storage. Returns the predicted multi-stacks; the caller wraps
/// them in `PredictedStoragePull::Predicted`.
///
/// **Duplicates** the FIFO/LIFO cursor walk in `Storage::pull`
/// (`crates/factory-core/src/logistics/storage.rs:520+`). Per the
/// "duplicate first, extract on third copy" policy in the design
/// plan: extract a `pull_pure` helper into `factory-core` only when
/// PR4 brings storage write ops as additional callers (see PR4
/// decision point in `.tmp/plan_overlay_implementation.md`).
///
/// Operates on a `Vec<Option<Stack>>` clone of the cached slots so
/// it doesn't mutate the cache. The resolver is total: an empty
/// storage returns an empty result, mirroring `Storage::pull`'s
/// behavior.
pub fn predict_storage_pull(
    cached: &ObservedStorageState,
    pending_before: &[&PendingOp],
    max_stacks: u32,
    stack_size: u16,
    registry: &SlotLimitConfigRegistry,
) -> Vec<MultiStack> {
    // Working slot set: start from the cache, then fold every prior
    // predicted op against this storage so this prediction sees the
    // latest predicted post-state.
    let mut slots = cached.slots.clone();
    let mut occupied_count = cached.occupied_count;
    let mut drain_cursor: u32 = cached.next_drain.unwrap_or(0);
    let mode = cached.mode;
    let capacity = cached.capacity;
    if capacity == 0 {
        return Vec::new();
    }

    // Per-item-type stack-size override: storage ops without a custom
    // stack-size config use the caller-supplied `stack_size` directly.
    // The cache doesn't carry an explicit `StackSizeConfig` reference
    // — `Storage::pull` is invoked with `None`, the default. Mirror
    // that here: pass `None`, let the resolver use `stack_size`
    // uniformly. The registry parameter is reserved for parity with
    // `Storage::pull_with_config`'s shape; PR4's storage write ops
    // need the slot-limit config and will exercise it.
    let _ = registry;

    // Apply prior predictions in submission order.
    for prior in pending_before {
        match &prior.predicted {
            OpPrediction::StoragePull(PredictedStoragePull::Predicted(stacks)) => {
                apply_pull_in_place(
                    &mut slots,
                    &mut occupied_count,
                    &mut drain_cursor,
                    capacity,
                    mode,
                    stacks,
                );
            }
            OpPrediction::StoragePull(PredictedStoragePull::Unobserved) => {
                // We couldn't predict; we can't predictively apply
                // either. Fall through — the new prediction is
                // computed against the unmodified prior state. The
                // mismatch handler will rebase if the in-flight
                // unobserved op turns out to have changed things.
            }
        }
    }

    // Now run the actual pull arithmetic against the post-prior
    // working slots.
    pull_pure(
        &mut slots,
        &mut occupied_count,
        &mut drain_cursor,
        capacity,
        mode,
        max_stacks,
        stack_size,
    )
}

/// Pure FIFO/LIFO pull against a working slot set. Mirrors the body
/// of [`factory_core::logistics::Storage::pull_with_config`] called
/// with `config = None` — the duplicated arithmetic the design plan
/// flagged. See PR4 decision point for extraction.
fn pull_pure(
    slots: &mut [Option<Stack>],
    occupied_count: &mut u32,
    drain_cursor: &mut u32,
    capacity: u32,
    mode: StorageMode,
    max_stacks: u32,
    stack_size: u16,
) -> Vec<MultiStack> {
    if max_stacks == 0 || *occupied_count == 0 {
        return Vec::new();
    }
    let mut result = Vec::new();
    let mut stacks_remaining = max_stacks;

    match mode {
        StorageMode::Fifo => {
            while stacks_remaining > 0 && *occupied_count > 0 {
                let Some(idx) = find_next_occupied_from(slots, *drain_cursor, capacity) else {
                    break;
                };
                let slot = slots[idx as usize]
                    .as_mut()
                    .expect("find_next_occupied lied");
                let to_take = slot.item_count.min(stack_size);
                let item_type = slot.item_type;
                slot.item_count -= to_take;
                result.push(MultiStack {
                    item_type,
                    item_count: to_take,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
                if slot.item_count == 0 {
                    slots[idx as usize] = None;
                    *occupied_count -= 1;
                    *drain_cursor = (idx + 1) % capacity;
                } else {
                    *drain_cursor = idx;
                }
            }
        }
        StorageMode::Lifo => {
            while stacks_remaining > 0 && *occupied_count > 0 {
                let Some(idx) = find_highest_occupied(slots, capacity) else {
                    break;
                };
                let slot = slots[idx as usize]
                    .as_mut()
                    .expect("find_highest_occupied lied");
                let to_take = slot.item_count.min(stack_size);
                let item_type = slot.item_type;
                slot.item_count -= to_take;
                result.push(MultiStack {
                    item_type,
                    item_count: to_take,
                    multiplicity: 1,
                });
                stacks_remaining -= 1;
                if slot.item_count == 0 {
                    slots[idx as usize] = None;
                    *occupied_count -= 1;
                }
            }
        }
    }
    result
}

/// Replays a previously-predicted pull against the working slot set.
/// Doesn't compute the result (it's already in `predicted`), just
/// removes the items so the next pull's prediction sees the post
/// state. Mirrors `pull_pure` but consumes `predicted` directly
/// rather than re-deriving by stack-size — a future-proofing for
/// storage write ops in PR4 that prefer "apply this exact predicted
/// effect" semantics.
fn apply_pull_in_place(
    slots: &mut [Option<Stack>],
    occupied_count: &mut u32,
    drain_cursor: &mut u32,
    capacity: u32,
    mode: StorageMode,
    predicted: &[MultiStack],
) {
    for ms in predicted {
        // Pull `ms.item_count` of `ms.item_type` from the next
        // available slot under `mode`. Mirrors the FIFO/LIFO scan in
        // `pull_pure` but takes the count directly from the
        // prediction rather than recomputing against `stack_size`.
        let mut remaining = ms.item_count;
        while remaining > 0 && *occupied_count > 0 {
            let next = match mode {
                StorageMode::Fifo => find_next_occupied_from(slots, *drain_cursor, capacity),
                StorageMode::Lifo => find_highest_occupied(slots, capacity),
            };
            let Some(idx) = next else {
                break;
            };
            let slot = slots[idx as usize].as_mut().expect("scan lied");
            // Replay precondition: predicted item_type must match the
            // slot we're pulling from. If it doesn't (cache drifted
            // between the prior prediction and this one), bail —
            // composition is best-effort, the mismatch will surface
            // at apply time.
            if slot.item_type != ms.item_type {
                break;
            }
            let to_take = slot.item_count.min(remaining);
            slot.item_count -= to_take;
            remaining -= to_take;
            if slot.item_count == 0 {
                slots[idx as usize] = None;
                *occupied_count -= 1;
                if matches!(mode, StorageMode::Fifo) {
                    *drain_cursor = (idx + 1) % capacity;
                }
            } else if matches!(mode, StorageMode::Fifo) {
                *drain_cursor = idx;
            }
        }
    }
}

fn find_next_occupied_from(slots: &[Option<Stack>], start: u32, capacity: u32) -> Option<u32> {
    if capacity == 0 {
        return None;
    }
    for offset in 0..capacity {
        let idx = (start + offset) % capacity;
        if slots[idx as usize].is_some() {
            return Some(idx);
        }
    }
    None
}

fn find_highest_occupied(slots: &[Option<Stack>], capacity: u32) -> Option<u32> {
    (0..capacity)
        .rev()
        .find(|&idx| slots[idx as usize].is_some())
}
