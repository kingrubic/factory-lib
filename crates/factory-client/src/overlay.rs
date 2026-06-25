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

use factory_core::drone::{SlotMode, StationInfo};
use factory_core::logistics::{
    MultiStack, ObservedStorageState, SlotLimitConfigRegistry, Stack, StorageMode,
};
use factory_core::production::{FactoryBufferInfo, FactoryBufferPort, Recipe};
use factory_protocol::ScheduledMutationHandle;
use factory_types::{
    FactoryId, ItemBatch, ItemType, SegmentId, SlotLimitConfigId, StationId, StationSlotId,
    StorageId,
};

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
/// without walking the full queue.
///
/// The key is the **coarsest** granularity touched by composing ops — an
/// entity, not a sub-slot/port. A factory's per-port buffer ops
/// (`FactoryBufferPush`/`Pull`) AND its whole-factory config ops
/// (`SetFactoryRecipe`, `ResizeFactoryBuffers`, …) all share state (the
/// recipe reshapes the very buffers the value ops target), so they must
/// compose in one replay — keyed by `Factory(FactoryId)`, with the port
/// a replay attribute. A station's per-slot value ops
/// (`StationSlotAddItems`/`RemoveItems`) AND its slot-config ops
/// (`SetStationSlotItemType`/`Mode`, `SetStationSlotLimitConfigId`) share
/// state, so they compose under `Station(StationId)` with the slot a
/// replay attribute. `Storage(StorageId)` was already entity-grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DomainKey {
    Storage(StorageId),
    /// One factory's connection buffers (all ports) + its recipe/buffer
    /// config. Push/pull on any port and recipe/resize ops on the same
    /// factory all compose; the port is a replay attribute, not a key.
    Factory(FactoryId),
    /// One station (all slots) + its slot config. Add/remove on any slot
    /// and the slot-config ops on the same station all compose; the slot
    /// is a replay attribute, not a key.
    Station(StationId),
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
    /// Config op: set a factory's recipe (no buffer resize). No return
    /// value (config-class). Replayed into the temp factory buffers so
    /// the projection (and later same-factory push/pull) composes
    /// against the new per-port filters: used slots get `Typed`, unused
    /// trailing buffers get `RejectAll` (displacing incompatible items).
    /// `recipe` is also the source the recipe-identity captured-intent
    /// registry reads; `ticks_per_cycle` is projected onto the factory
    /// cache. Mirrors core `Factory::set_recipe`.
    SetFactoryRecipe {
        factory_id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Config op: set a factory's recipe AND resize its buffers to fit
    /// (the "atomic reconfigure"). No return value. Replay resizes the
    /// temp buffers to the recipe's input/output counts (truncating —
    /// displaced contents discarded; the embedder derives `old − new` —
    /// or growing with empty reject-all buffers) then applies the recipe
    /// filters. Mirrors core `set_factory_recipe_with_buffers`
    /// (item-buffer half; fluid buffers are not in the render cache).
    SetFactoryRecipeWithBuffers {
        factory_id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Config op: clear a factory's recipe. No return value. Replay sets
    /// every input + output buffer to `RejectAll` (displacing contents),
    /// mirroring core `Segment::clear_factory_recipe`. Buffer counts are
    /// unchanged.
    ClearFactoryRecipe {
        factory_id: FactoryId,
    },
    /// Config op: resize a factory's item buffers. No return value.
    /// Replay truncates / grows the temp buffer arrays, mirroring core
    /// `Factory::resize_buffers` (grown buffers are empty reject-all).
    ResizeFactoryBuffers {
        factory_id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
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
    /// Config op: set a station slot's item-type filter. No return value
    /// (config-class). Replayed into the projected `StationInfo` so the
    /// new filter shows (and later same-slot value ops compose against
    /// the new config). Mirrors core `set_station_slot_item_type`.
    SetStationSlotItemType {
        station_id: StationId,
        slot: StationSlotId,
        item_type: Option<ItemType>,
    },
    /// Config op: set a station slot's mode (supply/demand). No return
    /// value. Mirrors core `set_station_slot_mode`.
    SetStationSlotMode {
        station_id: StationId,
        slot: StationSlotId,
        mode: SlotMode,
    },
    /// Config op: set a station's slot-limit config id (station-level,
    /// all slots). No return value. Mirrors core
    /// `set_station_slot_limit_config_id`.
    SetStationSlotLimitConfigId {
        station_id: StationId,
        config_id: SlotLimitConfigId,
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
        // Only adopt a *registered* id. Core's apply rejects an
        // unregistered id (`MutationError::InvalidSlotLimitConfigId`) and
        // leaves the old config in force, so the projection must too — the
        // guard makes an unregistered id fall through to the no-op arm.
        // Guarding here, not at the `registry.get` read sites, keeps the
        // temp's `slot_limit_config_id` provably registered at all times,
        // so every later `registry.get` in the fold is panic-free
        // (`registry.get` panics on an unregistered id).
        PendingOpInputs::SetStorageSlotLimitConfigId { config_id, .. }
            if registry.try_get(*config_id).is_some() =>
        {
            temp.set_slot_limit_config_id(*config_id);
        }
        // Factory / station priors shouldn't appear on a Storage-keyed
        // prior list — the per-domain index is the source of truth.
        // Tolerate by leaving the temp untouched.
        _ => {}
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
// Factory connection-buffer ops — whole-factory fold (value + config)
// =============================================================================
//
// The `Factory(FactoryId)` domain composes per-port value ops
// (`FactoryBufferPush`/`Pull`) with whole-factory config ops
// (`SetFactoryRecipe`, `ResizeFactoryBuffers`, …) — the recipe reshapes
// the very buffers the value ops target, so a single replay maintains
// the **whole** factory's input+output buffer arrays and routes each op
// by its port. The fold mirrors core's buffer methods (`inc_item_count`,
// `dec_item_count`, `set_filter`, `set_reject_all`, resize) on temp
// buffers, so the projection can never drift from sim apply.
//
// Every port is modelled as `InputItemBuffer` regardless of direction —
// `InputItemBuffer` and `OutputItemBuffer` share `ItemBufferState`
// arithmetic (see `InputItemBuffer::from_observed_buffer_state`), and the
// projection only reads the direction-agnostic `BufferSlotInfo` fields.

use factory_core::logistics::buffer::{BufferFilter, BufferSlotInfo, InputItemBuffer};

/// Reconstruct the factory's input + output temp buffers from cached
/// state, ready for replay.
fn factory_temp_buffers(
    cached: &FactoryBufferInfo,
) -> (Vec<InputItemBuffer>, Vec<InputItemBuffer>) {
    let inputs = cached
        .inputs
        .iter()
        .map(InputItemBuffer::from_observed_buffer_state)
        .collect();
    let outputs = cached
        .outputs
        .iter()
        .map(InputItemBuffer::from_observed_buffer_state)
        .collect();
    (inputs, outputs)
}

/// A grown buffer: empty, reject-all, the factory's config id — matches
/// core `resize_buffers`/`set_recipe_with_buffers` growth.
fn grown_factory_buffer(config_id: SlotLimitConfigId) -> InputItemBuffer {
    InputItemBuffer::with_buffer(config_id, BufferFilter::RejectAll, None)
}

/// Resize a temp buffer array to `target` ports: truncate from the end
/// (displaced contents discarded — the embedder derives `old − new`) or
/// grow with empty reject-all buffers. Mirrors core `resize_buffers`.
fn resize_factory_temp(
    buffers: &mut Vec<InputItemBuffer>,
    target: usize,
    config_id: SlotLimitConfigId,
) {
    if buffers.len() > target {
        buffers.truncate(target);
    } else {
        while buffers.len() < target {
            buffers.push(grown_factory_buffer(config_id));
        }
    }
}

/// Apply a recipe's per-slot filters to already-sized temp buffers:
/// slot `i` with a requirement gets `Typed(requirements[i].item_type)`
/// (displacing incompatible items); trailing buffers beyond
/// `requirements.len()` get `RejectAll`. Mirrors core
/// `Factory::set_recipe`. Reads `ItemBatch::item_type` inline so the
/// render fold doesn't materialise a throwaway `Vec<ItemType>` per recipe
/// prior per read.
fn apply_recipe_filters(buffers: &mut [InputItemBuffer], requirements: &[ItemBatch]) {
    for (i, buf) in buffers.iter_mut().enumerate() {
        match requirements.get(i) {
            Some(req) => {
                let _ = buf.set_filter(BufferFilter::Typed(req.item_type));
            }
            None => {
                let _ = buf.set_reject_all();
            }
        }
    }
}

/// Resolve a `FactoryBufferPort` against the temp input/output arrays.
/// Returns `None` when the port index is out of range — e.g. a prior
/// recipe/resize removed the port (the value op then accepts nothing).
fn port_buffer_mut<'a>(
    inputs: &'a mut [InputItemBuffer],
    outputs: &'a mut [InputItemBuffer],
    port: FactoryBufferPort,
) -> Option<&'a mut InputItemBuffer> {
    match port {
        FactoryBufferPort::Input(idx) => inputs.get_mut(idx),
        FactoryBufferPort::Output(idx) => outputs.get_mut(idx),
    }
}

/// Replay one prior in-flight op into the whole-factory temp buffers.
/// Routes value ops by port and reshapes the arrays for config ops.
fn replay_into_factory_temp(
    inputs: &mut Vec<InputItemBuffer>,
    outputs: &mut Vec<InputItemBuffer>,
    config_id: SlotLimitConfigId,
    prior: &PendingOp,
    registry: &SlotLimitConfigRegistry,
) {
    match &prior.op_inputs {
        PendingOpInputs::FactoryBufferPush { port, stack, .. } => {
            if let Some(buf) = port_buffer_mut(inputs, outputs, *port) {
                let config = registry.get(buf.slot_limit_config_id());
                let _ = buf.inc_item_count(stack.item_type, stack.item_count, config);
            }
        }
        PendingOpInputs::FactoryBufferPull { port, count, .. } => {
            if let Some(buf) = port_buffer_mut(inputs, outputs, *port) {
                let _ = buf.dec_item_count(*count);
            }
        }
        PendingOpInputs::SetFactoryRecipe { recipe, .. } => {
            apply_recipe_filters(inputs, &recipe.input_requirements);
            apply_recipe_filters(outputs, &recipe.output_products);
        }
        PendingOpInputs::SetFactoryRecipeWithBuffers { recipe, .. } => {
            resize_factory_temp(inputs, recipe.input_requirements.len(), config_id);
            resize_factory_temp(outputs, recipe.output_products.len(), config_id);
            apply_recipe_filters(inputs, &recipe.input_requirements);
            apply_recipe_filters(outputs, &recipe.output_products);
        }
        PendingOpInputs::ResizeFactoryBuffers {
            target_inputs,
            target_outputs,
            ..
        } => {
            resize_factory_temp(inputs, *target_inputs, config_id);
            resize_factory_temp(outputs, *target_outputs, config_id);
        }
        PendingOpInputs::ClearFactoryRecipe { .. } => {
            for buf in inputs.iter_mut().chain(outputs.iter_mut()) {
                let _ = buf.set_reject_all();
            }
        }
        // Storage / station priors never appear on a Factory-keyed prior
        // list — the per-domain index is the source of truth. Tolerate by
        // leaving the temp untouched.
        _ => {}
    }
}

/// Build the whole-factory temp buffers from cached state and replay
/// every prior in-flight overlay entry on the `Factory` domain (in
/// submission order). Returns `(inputs, outputs)` ready for the new op
/// to run against (submit path) or to read back as `BufferSlotInfo`
/// (read path).
///
/// `factory_config_id` is the factory's own slot-limit config id (from
/// [`FactoryBufferStateCacheEntry::slot_limit_config_id`]) — stamped onto
/// buffers a resize/recipe *grows*, mirroring core. Sourcing it from the
/// factory (not an existing buffer) is what makes the grow-from-zero-ports
/// projection panic-free: a guaranteed-registered id, never the `NONE`
/// sentinel that would make `registry.get` panic.
fn build_replayed_factory_buffers(
    cached: &FactoryBufferInfo,
    factory_config_id: SlotLimitConfigId,
    priors: &[&PendingOp],
    registry: &SlotLimitConfigRegistry,
) -> (Vec<InputItemBuffer>, Vec<InputItemBuffer>) {
    let (mut inputs, mut outputs) = factory_temp_buffers(cached);
    for prior in priors {
        replay_into_factory_temp(
            &mut inputs,
            &mut outputs,
            factory_config_id,
            prior,
            registry,
        );
    }
    (inputs, outputs)
}

/// Read a temp buffer back into a `BufferSlotInfo` (the cache-tier
/// projection shape), resolving capacity against the registry.
fn temp_buffer_slot_info(
    buf: &InputItemBuffer,
    registry: &SlotLimitConfigRegistry,
) -> BufferSlotInfo {
    let config = registry.get(buf.slot_limit_config_id());
    BufferSlotInfo {
        filter: buf.filter(),
        current_item_type: buf.current_item_type(),
        item_count: buf.buffered_item_count(),
        capacity: buf.item_limit(config),
        slot_limit_config_id: buf.slot_limit_config_id(),
    }
}

/// Predict `factory_buffer_push` on `port` against the cached factory
/// buffers plus priors. Returns the leftover (un-accepted) item count. A
/// port removed by a prior recipe/resize accepts nothing (the full stack
/// is leftover) — no silent `None`, so chained/same-batch ops compose
/// soundly.
pub fn predict_factory_buffer_push(
    cached: &FactoryBufferInfo,
    factory_config_id: SlotLimitConfigId,
    priors: &[&PendingOp],
    port: FactoryBufferPort,
    stack: Stack,
    registry: &SlotLimitConfigRegistry,
) -> u16 {
    let (mut inputs, mut outputs) =
        build_replayed_factory_buffers(cached, factory_config_id, priors, registry);
    match port_buffer_mut(&mut inputs, &mut outputs, port) {
        Some(buf) => {
            let config = registry.get(buf.slot_limit_config_id());
            buf.inc_item_count(stack.item_type, stack.item_count, config)
        }
        None => stack.item_count,
    }
}

/// Predict `factory_buffer_pull` on `port` against the cached factory
/// buffers plus priors. Returns `Some(stack)` if items were pulled,
/// `None` for an empty / removed buffer (or `count == 0`).
pub fn predict_factory_buffer_pull(
    cached: &FactoryBufferInfo,
    factory_config_id: SlotLimitConfigId,
    priors: &[&PendingOp],
    port: FactoryBufferPort,
    count: u16,
    registry: &SlotLimitConfigRegistry,
) -> Option<Stack> {
    let (mut inputs, mut outputs) =
        build_replayed_factory_buffers(cached, factory_config_id, priors, registry);
    let buf = port_buffer_mut(&mut inputs, &mut outputs, port)?;
    let item_type = buf.current_item_type()?;
    let leftover = buf.dec_item_count(count);
    let pulled = count - leftover;
    if pulled == 0 {
        return None;
    }
    Some(Stack::new(item_type, pulled))
}

/// Project the full **new** factory buffer state by folding every
/// in-flight op on the `Factory` domain over the cached base state. The
/// renderer draws this; authoritative reads (the unfolded cache entry)
/// still give the old state side by side. Read-side half of the fold —
/// see [`project_storage`] for the storage analogue.
pub fn project_factory_buffers(
    cached: &FactoryBufferInfo,
    factory_config_id: SlotLimitConfigId,
    priors: &[&PendingOp],
    registry: &SlotLimitConfigRegistry,
) -> FactoryBufferInfo {
    let (inputs, outputs) =
        build_replayed_factory_buffers(cached, factory_config_id, priors, registry);
    FactoryBufferInfo {
        inputs: inputs
            .iter()
            .map(|b| temp_buffer_slot_info(b, registry))
            .collect(),
        outputs: outputs
            .iter()
            .map(|b| temp_buffer_slot_info(b, registry))
            .collect(),
    }
}

/// Looks up the `BufferSlotInfo` for a `(factory, port)` view inside
/// the cache entry. Returns `None` if the port index is out of range
/// for the cached factory's buffer arrays. `pub(crate)` so the
/// world-mutations module can use it to gate the value-op overlay entry
/// on port existence without re-implementing the port-resolution match.
pub(crate) fn buffer_slot_info_for(
    cached: &FactoryBufferStateCacheEntry,
    port: FactoryBufferPort,
) -> Option<&BufferSlotInfo> {
    match port {
        FactoryBufferPort::Input(idx) => cached.inputs().get(idx),
        FactoryBufferPort::Output(idx) => cached.outputs().get(idx),
    }
}

/// The in-flight recipe change a factory's overlay ops imply.
///
/// Recipe **identity** (item quantities, fluid I/O, research) lives only
/// on the core tier — no render cache carries a recipe — so it isn't
/// folded into the cache-tier buffer projection. It is *captured intent*:
/// the originator already submitted the [`Recipe`], so the projection
/// surfaces it straight from the overlay's in-flight `SetFactoryRecipe` /
/// `SetFactoryRecipeWithBuffers` / `ClearFactoryRecipe` entries (their
/// `op_inputs` carry the recipe — captured for the buffer fold). The
/// overlay's existing handle-matched reconcile drops those entries at
/// apply / reject / cancel / resync, so this view's lifecycle is correct
/// for free.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PendingRecipeChange<'a> {
    /// An in-flight `SetFactoryRecipe`/`SetFactoryRecipeWithBuffers` — the
    /// recipe the player is applying. The embedder draws this identity.
    Set(&'a Recipe),
    /// An in-flight `ClearFactoryRecipe` — the recipe is being removed.
    Clear,
}

/// Scan a factory's in-flight overlay ops (submission order) and surface
/// the **captured-intent** recipe view: the latest recipe-affecting op (if
/// any) plus the projected `ticks_per_cycle`.
///
/// Returns `(None, base_ticks)` when no recipe op is in flight — the
/// authoritative recipe (read via the core facade) and the cached
/// `ticks_per_cycle` stand. A later op supersedes an earlier one, matching
/// the apply order. `ClearFactoryRecipe` projects `ticks_per_cycle = 1`,
/// mirroring core `Factory::clear_recipe` (placeholder, unused until a
/// recipe is set).
pub fn project_factory_recipe<'a>(
    priors: &[&'a PendingOp],
    base_ticks: u16,
) -> (Option<PendingRecipeChange<'a>>, u16) {
    let mut change = None;
    let mut ticks = base_ticks;
    for prior in priors {
        match &prior.op_inputs {
            PendingOpInputs::SetFactoryRecipe {
                recipe,
                ticks_per_cycle,
                ..
            }
            | PendingOpInputs::SetFactoryRecipeWithBuffers {
                recipe,
                ticks_per_cycle,
                ..
            } => {
                change = Some(PendingRecipeChange::Set(recipe));
                ticks = *ticks_per_cycle;
            }
            PendingOpInputs::ClearFactoryRecipe { .. } => {
                change = Some(PendingRecipeChange::Clear);
                ticks = 1;
            }
            _ => {}
        }
    }
    (change, ticks)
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

/// Apply one in-flight op to a mutable `StationInfo`, routing per-slot
/// value/config ops by slot. The whole-station fold for the
/// `Station(StationId)` domain — composes the per-slot add/remove value
/// ops with the slot-config ops in submission order.
///
/// Mirrors the authoritative arithmetic: add is unchecked
/// (`count + quantity`); remove clamps against
/// `available = item_count - reserved_outgoing` (a supply slot's items
/// committed to a drone flight are NOT externally removable —
/// `apply_station_slot_remove_items`). `reserved_outgoing` is never
/// mutated by an overlay op (the drone reserve/release is a
/// server-authoritative sync, not a client-predicted op), so the cached
/// value is the correct clamp basis at every step. Saturating arithmetic
/// handles `count < reserved` (⇒ 0 removed, matching the server).
fn apply_station_op(info: &mut StationInfo, prior: &PendingOp) {
    match &prior.op_inputs {
        PendingOpInputs::StationSlotAddItems { slot, quantity, .. } => {
            if let Some(s) = info.slots.get_mut(slot.0 as usize) {
                s.item_count = s.item_count.saturating_add(*quantity);
            }
        }
        PendingOpInputs::StationSlotRemoveItems { slot, quantity, .. } => {
            if let Some(s) = info.slots.get_mut(slot.0 as usize) {
                let available = s.item_count.saturating_sub(s.reserved_outgoing);
                s.item_count = s.item_count.saturating_sub((*quantity).min(available));
            }
        }
        PendingOpInputs::SetStationSlotItemType {
            slot, item_type, ..
        } => {
            if let Some(s) = info.slots.get_mut(slot.0 as usize) {
                s.config.item_type = *item_type;
            }
        }
        PendingOpInputs::SetStationSlotMode { slot, mode, .. } => {
            if let Some(s) = info.slots.get_mut(slot.0 as usize) {
                s.config.mode = *mode;
            }
        }
        PendingOpInputs::SetStationSlotLimitConfigId { config_id, .. } => {
            info.config.slot_limit_config_id = *config_id;
        }
        // Storage / factory priors never appear on a Station-keyed prior
        // list — the per-domain index is the source of truth.
        _ => {}
    }
}

/// Clone the cached `StationInfo` and replay every in-flight op on the
/// `Station` domain (submission order). The shared fold for the
/// submit-time value resolvers and the read-side projection.
fn build_replayed_station(cached: &StationInfo, priors: &[&PendingOp]) -> StationInfo {
    let mut info = cached.clone();
    for prior in priors {
        apply_station_op(&mut info, prior);
    }
    info
}

/// Predict `station_slot_add_items` on `slot` against the cached station
/// plus priors. Returns the new item count after the add. Mirrors the
/// sim path's unchecked `count + quantity` (no capacity clamp at apply
/// time).
pub fn predict_station_slot_add_items(
    cached: &StationInfo,
    priors: &[&PendingOp],
    slot: StationSlotId,
    quantity: u16,
) -> u16 {
    let info = build_replayed_station(cached, priors);
    let count = info
        .slots
        .get(slot.0 as usize)
        .map(|s| s.item_count)
        .unwrap_or(0);
    count.saturating_add(quantity)
}

/// Predict `station_slot_remove_items` on `slot` against the cached
/// station plus priors. Returns the count actually removed, clamped
/// against `available = item_count - reserved_outgoing` (mirrors the sim
/// path's `quantity.min(available_to_supply)`).
pub fn predict_station_slot_remove_items(
    cached: &StationInfo,
    priors: &[&PendingOp],
    slot: StationSlotId,
    quantity: u16,
) -> u16 {
    let info = build_replayed_station(cached, priors);
    let (count, reserved) = info
        .slots
        .get(slot.0 as usize)
        .map(|s| (s.item_count, s.reserved_outgoing))
        .unwrap_or((0, 0));
    let available = count.saturating_sub(reserved);
    quantity.min(available)
}

/// Project the full **new** station state by folding every in-flight op
/// on the `Station` domain over the cached base state. The renderer
/// draws this; authoritative reads (the unfolded cache entry) give the
/// old state side by side. Read-side half of the fold — see
/// [`project_storage`] / [`project_factory_buffers`] for the analogues.
pub fn project_station(cached: &StationInfo, priors: &[&PendingOp]) -> StationInfo {
    build_replayed_station(cached, priors)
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
            domain: DomainKey::Factory(factory),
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

    #[test]
    fn project_factory_buffers_grow_from_zero_ports_stamps_factory_config_id() {
        // A factory with zero cached buffers, grown by an in-flight
        // recipe-with-buffers prior. The grown buffer must take the
        // factory's own (registered) config id — threaded in from the
        // cache entry — not the `NONE` sentinel a buffer-derived guess
        // would yield, which would make the fold's `registry.get` panic.
        use factory_core::logistics::SlotLimitConfig;
        use factory_types::ItemBatch;

        let mut registry = SlotLimitConfigRegistry::new();
        let cfg = registry.add(SlotLimitConfig::unlimited());
        let factory = FactoryId(0);
        let cached = FactoryBufferInfo {
            inputs: vec![],
            outputs: vec![],
        };
        let grow = PendingOp {
            key: RequestKey {
                request_id: 0,
                op_index: 0,
            },
            segment_id: SegmentId::new(0, 0),
            domain: DomainKey::Factory(factory),
            predicted: None,
            op_inputs: PendingOpInputs::SetFactoryRecipeWithBuffers {
                factory_id: factory,
                recipe: Recipe::new(
                    vec![ItemBatch {
                        item_type: 1,
                        quantity: 1,
                    }],
                    vec![],
                ),
                ticks_per_cycle: 4,
            },
        };
        let priors = vec![&grow];
        // Must not panic; the grown input buffer carries `cfg`.
        let projected = project_factory_buffers(&cached, cfg, &priors, &registry);
        assert_eq!(projected.inputs.len(), 1, "recipe grew one input port");
        assert_eq!(
            projected.inputs[0].slot_limit_config_id, cfg,
            "grown buffer takes the factory's config id, not NONE",
        );
    }
}
