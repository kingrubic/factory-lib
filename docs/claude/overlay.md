# Render-overlay prediction + pending-construction registry

Two distinct client-side subsystems sharing a lifecycle but with separate concerns:

- **`OverlayService`** ([`crates/factory-client/src/overlay.rs`](../../crates/factory-client/src/overlay.rs)) — value-prediction queue. For every overlayable `SegmentOp` the local client submits, the resolver runs against cached state plus prior in-flight overlay entries, producing an `OpPrediction` returned to the caller and stored as a `PendingOp`. At apply time the authoritative `op_results[op_index]` is compared structurally; mismatch → drop and emit `ClientOutput::PendingResultMismatch`. Latency-sensitive UI flows (storage pulls, buffer push/pull, station-slot tweaks) read an optimistic answer immediately instead of waiting for the server's apply tick.

- **`PendingConstructions`** ([`crates/factory-client/src/pending_constructions.rs`](../../crates/factory-client/src/pending_constructions.rs)) — query-only registry of in-flight `SegmentOp::Add*` ops. Captured at submit time so the embedder can render placeholders without maintaining a parallel "what did I just submit" cache. Pure query interface; embedders read `services.pending_constructions().iter()` each frame and decide what to draw (ghosts, hover tooltips, build-cost panels, cancel buttons). The registry itself does not render and does not emit events — lifecycle is observable through the existing `ClientOutput` stream.

Both live on `ClientServices` as siblings; both sit entirely render-side and never feed the deterministic sim. The lockstep `state_hash` cross-check holds with both active.

**Resync lifecycle (Phase-3 follow-up).** Both subsystems were previously reset/rehydrated via the legacy full-universe `ReceiveUniverseSnapshot` path, which Phase 2L deleted. The replacement hooks into the Phase-2J resync stream (`SendUniverseContext` + per-world `SendWorldSnapshot` + `ResyncComplete`) are tracked as Phase-3 follow-ups (`overlay-reset-on-resync` and `pending-constructions-rehydration` in [`server-roadmap.md`](server-roadmap.md) §9). Until they land, an `AwaitingResync` cycle leaves both registries untouched; the per-world REPLACE applier clears `ClientServices` observations but does not currently clear overlay entries or pending constructions.

The wire side has no awareness of either subsystem — server delivers `SegmentMutationScheduled` / `AppliedSegmentMutation` / `SegmentMutationRejected` / `Cancelled` exactly as it does for clients without overlays, and these subsystems consume those broadcasts to drive their lifecycle.

## Determinism contract

**Overlay and pending-construction state never feed the deterministic sim.** Both are render-only state, scoped to the originator's local client. Server and remote clients see no overlay and no pending-construction registry. The lockstep `state_hash` cross-check still must pass with both active — this is enforced by:

- `OverlayService::push` and `PendingConstructions::push` only run on the originator's local client (the submit path); broadcasts arriving from other clients never produce entries.
- `predict_one()` reads cached entity state but never mutates it — predictions feed stack-local temp `Storage` instances, mutations to those temps never escape into sim or caches.
- Submit-time captures are the only authoritative source of overlay/pending-construction state. Resync-time rehydration is a Phase-3 follow-up (`overlay-reset-on-resync` / `pending-constructions-rehydration`); after Phase 2L deleted the legacy full-snapshot wire op, both registries are simply preserved across an `AwaitingResync` cycle. Filtering on `origin == Client(my_client_id)` (the legacy rehydrate's filter) returns when those follow-ups land against the Phase-2J `WorldSnapshotBundle.pending_segment_mutations`.

Tests in [`crates/factory-core/tests/execution/determinism.rs`](../../crates/factory-core/tests/execution/determinism.rs) enforce the lockstep contract independent of the overlay subsystems; the per-op overlay tests assert mismatch detection separately.

# `OverlayService` — value prediction

## Lifecycle

```
Submit → Schedule → Apply
  |        |          ├── op_results[op_index] matches predicted → silent drop
  |        |          ├── op_results[op_index] differs           → drop + PendingResultMismatch
  |        |          └── operation_failures[op_index] present   → drop + PendingOpFailedAtApply
  |        └── rebind_to_handle (binds ScheduledMutationHandle for cancel-by-handle)
  └── push (with op_inputs captured, OpPrediction computed against cache + priors)

Reject → drop_request (drops every entry sharing request_id, no per-op signal)
Cancel → drop_by_handle (drops every entry whose bound handle matches)
Resync → no-op today (Phase-3 follow-up `overlay-reset-on-resync`; the legacy
         wholesale-clear on `ReceiveUniverseSnapshot` was removed in 2L when
         that wire op was deleted)
```

Lifecycle hook sites in [`crates/factory-client/src/lib.rs`](../../crates/factory-client/src/lib.rs):

| Wire event | Hook | Registry call |
|---|---|---|
| `WorldMutator::request_segment` (submit) | inline staging + cap check | `OverlayService::push` per overlayable op |
| `ReceiveSegmentMutationScheduled` | `handle_segment_mutation_scheduled_inner` | `rebind_to_handle` |
| `ReceiveTick(segment_mutations_applied)` | `handle_tick_post_sync_phase_inner` → `reconcile_overlay_with_applied` | `drop_entry` per op_index after structural compare |
| `ReceiveSegmentMutationRejected` | `handle_segment_mutation_rejected_inner` | `drop_request` |
| `ReceiveCancelled` | `handle_cancelled_inner` | `drop_by_handle` |
| Phase-2J resync stream (`ReceiveUniverseContext` + per-world `ReceiveWorldSnapshot` + `ReceiveResyncComplete`) | _no hook_ — Phase-3 follow-up `overlay-reset-on-resync`; legacy wholesale-clear on `ReceiveUniverseSnapshot` removed in 2L |
| Listen-host (in-process server outputs) | `dispatch_overlay_events` in `factory-host/src/lib.rs` | mirrors apply/reject/cancel paths |

## Domain composition

Predictions chain. If the queue already has a `StoragePull` entry against `Storage(s)`, a new `StoragePull` against the same storage must see the post-first-pull state. The per-domain index lets the resolver enumerate prior entries touching a given domain without walking the full queue, and the prediction function applies them in submission order.

`DomainKey` (`crates/factory-client/src/overlay.rs`):

| Key | Scope | Composes |
|---|---|---|
| `Storage(StorageId)` | one storage | all six storage item ops (pull / set / take / move / split / push) |
| `FactoryItemBuffer(FactoryId, FactoryBufferPort)` | one buffer port (input or output) | `factory_buffer_push` + `_pull` on the same port |
| `StationSlot(StationId, StationSlotId)` | one station slot | `station_slot_add_items` + `_remove_items` on the same slot |

Different ports of the same factory don't compose; different slots of the same station don't compose. Disjoint state, disjoint domains.

## Mismatch detection

At apply time, every overlay entry whose `(request_id, op_index)` lands in an `AppliedSegmentMutation` is reconciled by `reconcile_overlay_with_applied` ([`factory-client/src/lib.rs`](../../crates/factory-client/src/lib.rs)):

1. Walk `applied.operation_failures` first. If `op_index` appears there: drop the entry, emit `PendingOpFailedAtApply`. The op didn't apply — prediction is unconditionally invalid.
2. Otherwise consult `applied.op_results[op_index]`:
   - `Some(authoritative)`: structural compare against the stored prediction. Match → silent drop. Mismatch → drop + `PendingResultMismatch`.
   - `None` for an op the overlay tracked: reachable from cache-vs-sim drift (factory port rebound between submit and apply, station slot count shrunk, buffer tombstoned, etc. — apply silently early-returns without writing an `OpResult`). Log `tracing::warn!` and drop the entry; the next-tick cache resync brings the embedder's render set back in line. This is *not* unambiguously a bug, so no `debug_assert!`. Storage item ops never reach this case (their apply helpers always write a `Some(OpResult::*)` on the in-bounds path).

Cross-client `request_id` collisions are filtered: each client's counter starts at 0, so an `AppliedSegmentMutation` broadcast from another originator may share our pending entry's `request_id`. The reconciler checks `overlay.handle_for_request(request_id) == Some(applied.handle)` before proceeding — handles are globally unique (server-allocated), so this disambiguates.

## Apply-logic sharing strategy

For value resolvers, default to **mirroring the sim's apply path via a `from_observed_state`-equivalent constructor on the natural domain type**:

- [`Storage::from_observed_state`](../../crates/factory-core/src/logistics/storage.rs) (PR4 extraction) — reconstructs a fresh `Storage` from cached observed fields; overlay calls the existing `Storage::*` methods against it. ~80 lines of duplicated FIFO/LIFO walk eliminated.
- [`InputItemBuffer::from_observed_buffer_state`](../../crates/factory-core/src/logistics/buffer.rs) (PR5 extraction) — same pattern for factory connection buffers. Calls the existing `inc_item_count` / `dec_item_count`.

**Exception:** when the cache entry already exposes the value the resolver needs AND the apply arithmetic is trivial (saturating add / `min(qty, count)` — no filter / slot-limit / cursor semantics), duplicate the 1-2 lines in the overlay. PR6's `station_slot_add_items` / `_remove_items` resolvers compute against `StationCacheEntry::slots()` directly without a constructor extraction; the constructor would be ceremony.

**Decision rule**: build the constructor when sim-apply uses non-trivial domain logic (filter / slot-limit / FIFO-LIFO cursors); duplicate when sim-apply is one or two arithmetic ops on already-exposed cache fields.

## In-batch composition and apply order

`request_segment` walks the submitted `Vec<SegmentOp>` in **wire order** and stages each overlayable op against the cache + earlier-batch overlay entries + earlier-in-batch staged entries. Predictions are indexed by original wire `op_index` (so `predictions[i]` matches `operations[i]`).

The server's `categorize_operations` puts ops into kind-bucketed bins and applies bins in a fixed order (factory_adds, edge_adds, …, recipe_ops, station_slot_ops, …, storage_item_ops, factory_buffer_item_ops, station_slot_item_ops, …). The three consolidated item-op bins each apply in op-index order (`categorize_operations` enumerates `pending` once and pushes in traversal order), so wire order = apply order **within** an item-op bin.

**Failure-Vec ordering** (Phase 7a-iii + 7b update): `CommitFailures.failures` is returned in **sequence order** (ascending `op_index` = the order operations were pushed to the batch) — the explicit "failures returned in send order" contract documented in [`closed-core-boundary.md` §7](closed-core-boundary.md). 7a-iii invoked the paradigm at the Channel-A merge layer; **Phase 7b (Commit A) closed the gap by sorting inside `commit_inner` itself**, so every commit path (paired AND bare) returns failures in sequence order uniformly. `CommitFailures::first_direct()` therefore returns the smallest-`op_index` Direct failure on every path. Pre-7a-iii failures were in bin-major order from `commit_inner`'s `categorize_operations` traversal — a side effect, never a contract. The `commit_segment_batch_paired` Channel-A merge sort is retained: it extends core's already-sorted failures with the spatial-drain failures and re-sorts to preserve the merged ordering.

**Cross-bin same-batch composition** (e.g. `[SetStorageSlotLimitConfigId, StoragePushStacks]` on the same storage) is the only place the overlay can drift from server semantics. The server applies the config bin first; the overlay reads cached pre-batch state for the push prediction. If the new config affects push semantics, the prediction differs from the server's apply result and `pair_matches` fires `PendingResultMismatch` at apply time. This is documented best-effort: same-source-of-truth (`categorize_operations`) lives on the server only; the overlay does not mirror it. Mismatch detection is the safety net for both cross-bin same-batch divergence and the more common cross-batch case (another client's mutation lands between submit and apply).

**Ops we can't predict get no overlay entry.** Pending refs (`StorageIdRef::Pending` / `PendingInScheduled`), cache misses on the target entity, and player-reachable port/slot OOB cases all cause `predict_one` to return `None`. The caller leaves `predictions[i] = None` (treated identically to a non-overlayable op like `AddFactory`); no `PendingOp` is staged. The wire request still ships and applies normally; the embedder picks up the result via the per-tick cache resync. Per-op overlay events (`PendingResultMismatch`, `PendingOpFailedAtApply`) only fire for ops that had a real prediction to compare against — there is no edge-trigger event for "we couldn't predict and now you have a value." That signal is the per-batch `SegmentMutationApplied(applied)` event plus the dirty-bitmap cache sync, which the embedder consumes regardless of overlay tracking.

## Per-op queue cap

Default cap = `DEFAULT_OVERLAY_CAPACITY = 256` per `OverlayService` (overridable via `with_capacity` for tests). Submit-time check: if pushing all newly-staged entries would exceed capacity, the **whole submission rejects with `WorldMutationError::OverlayQueueFull`** — nothing hits the wire, the overlay stays untouched. Caller can retry once some in-flight ops complete.

Drop-oldest was rejected: silent loss of work the player has already moved past is worse UX than a clear "couldn't submit" signal the UI can surface.

# `PendingConstructions` — query-only registry

## Lifecycle

```
Submit → Schedule → Apply / Reject / Cancel → entry gone
  |        |
  |        └── rebind_to_handle (for cancel-by-handle teardown)
  └── push (handle: None until broadcast)

Resync → no-op today (Phase-3 follow-up `pending-constructions-rehydration`;
         the legacy clear+repopulate ran on `ReceiveUniverseSnapshot` and was
         removed in 2L when that wire op was deleted)
```

Lifecycle hook sites:

| Wire event | Hook | Registry call |
|---|---|---|
| `request_segment` (submit) | inline after overlay cap check | `push` per `Add*` op |
| `ReceiveSegmentMutationScheduled` | `handle_segment_mutation_scheduled_inner` | `rebind_to_handle` (mirrors overlay) |
| `ReceiveTick(segment_mutations_applied)` | `handle_tick_post_sync_phase_inner` | `drop_request` per applied batch |
| `ReceiveSegmentMutationRejected` | `handle_segment_mutation_rejected_inner` | `drop_request` |
| `ReceiveCancelled` | `handle_cancelled_inner` | `drop_by_handle` |
| Phase-2J resync stream (`ReceiveUniverseContext` + per-world `ReceiveWorldSnapshot` + `ReceiveResyncComplete`) | _no hook_ — Phase-3 follow-up `pending-constructions-rehydration`; legacy `ReceiveUniverseSnapshot` clear+repopulate removed in 2L |
| Listen-host | `dispatch_overlay_events` | mirrors apply/reject/cancel paths |

Eight construction op kinds covered — the full set of `SegmentOp::Add*`:

| `ConstructionKind` | `SegmentOp` variant | `ConstructionSpec` payload |
|---|---|---|
| `Factory` | `AddFactory { spec }` | `FactorySpec` |
| `Storage` | `AddStorage { spec }` | `StorageSpec` |
| `Router` | `AddRouter { spec }` | `RouterSpec` |
| `Station` | `AddStation { spec }` | `StationSpec` |
| `Belt` | `AddEdge { spec }` | `PendingEdgeSpec` |
| `Tank` | `AddTank { node, capacity }` | `{ node: FluidNodeIdRef, capacity: FluidVolume }` |
| `FluidNode` | `AddFluidNode` | `()` (no payload) |
| `PassiveFluidSource` | `AddPassiveFluidSource { rate }` | `{ rate: FluidRate }` |

## Detecting removals (edge-triggered notifications)

The registry is poll-only: there is no event log emitted by the registry itself. Embedders that want to fire one-shot transitions ("ghost X was just torn down") consume the existing `ClientOutput` stream, which is already edge-triggered at the **batch grain** that matches the registry's lifecycle:

| Output | Registry effect | Embedder action |
|---|---|---|
| `SegmentMutationApplied(applied)` | drop entries where `key.request_id == applied.request_id` | release the placeholder; cache iteration picks up the real entity automatically |
| `SegmentMutationRejected { request_id, .. }` | drop entries with that `request_id` | tear down the placeholder; surface error in UI |
| `Cancelled { handle, .. }` | drop entries whose `handle` matches | tear down the placeholder |
| `Ready` after `RequestResync` | wholesale clear (then repopulated from snapshot) | wipe the embedder's placeholder cache |

Per-frame work is `O(outputs) × O(matches per request_id)` — typically 1-5 ghosts per submission — not `O(N)` lookups across every tracked entry. Per-handle polling is unnecessary; consume the `ClientOutput` stream and apply removals to your render set there.

A registry-side event log (`drain_events()` returning per-removal events) is intentionally **not** provided — it would duplicate the `ClientOutput` stream's information. Reconsider only if a concrete consumer reports the bookkeeping is awkward.

## Why no real-id resolution

Cross-batch entity references go on the wire as `FactoryIdRef::PendingInScheduled { handle, op_index }` — opaque to the embedder, resolved at apply time by the server's pre-apply resolver (see [networking.md — Cross-batch refs](networking.md#cross-batch-refs)). For rendering, the embedder's render loop iterates the entity cache; once the apply lands, the new entity appears in the cache with its real id automatically. Stop drawing the ghost (it's gone from the query), and the cache iteration draws the real entity in the same coords. No flicker, no `kind_position → real_id` resolution required from this layer.

The earlier design carried a `real_id` field plus a one-tick "Resolved" lingering state. Closer inspection showed every plausible consumer either didn't need the mapping (rendering case — cache iteration covers it) or could derive it themselves from `AppliedSegmentMutation.id_mappings` (camera-focus / select-after-build cases). Stripping the resolution machinery shrunk the entry shape and removed two enum variants without losing functionality.

## At-submit capture vs. post-broadcast

Entries push at **submit time** (in `WorldMutator::request_segment`), not on `SegmentMutationScheduled` broadcast. The ~1 RTT between submit and broadcast is the difference between an instant placeholder and a delayed one. The cost is one allocation of the spec per `Add*` op submitted, which is bounded by submission rate.

Pre-broadcast entries have `handle: None`. The broadcast handler calls `rebind_to_handle(request_id, handle)` to populate it for cancel-by-handle symmetry.

## Listen-host symmetry

Listen-host (`factory-host::ListenHost`) runs the in-process server then translates its outputs to `LocalClientEvent`s — but the loopback path doesn't re-enter the embedded client's `handle_mutation_*` lifecycle, so neither registry sees accept / apply / reject / cancel transitions through that path. `dispatch_overlay_events` ([`factory-host/src/lib.rs`](../../crates/factory-host/src/lib.rs)) bridges this:

```
LocalClientEvent::SegmentMutationAccepted { request_id, handle, .. } →
  overlay.rebind_to_handle(request_id, handle) +
  pending_constructions.rebind_to_handle(request_id, handle)

LocalClientEvent::SegmentMutationApplied(applied) →
  reconcile_overlay_with_applied(...) +
  pending_constructions.drop_request(applied.request_id)

LocalClientEvent::SegmentMutationRejected { request_id, .. } →
  overlay.drop_request(request_id) + pending_constructions.drop_request(request_id)

LocalClientEvent::Cancelled { handle, .. } →
  overlay.drop_by_handle(handle) + pending_constructions.drop_by_handle(handle)
```

**Handle binding contract**: every `*Accepted` event carries the server-allocated handle. Both networked (`handle_segment_mutation_scheduled_inner`) and listen-host (`dispatch_overlay_events`) bind at accept time — same shape, same point in the lifecycle. This is what makes `Cancelled` (which keys by handle) work for cancel-before-apply requests on listen-host: the binding is in place before the cancel arrives. The earlier "lazy bind on apply" workaround left a window where cancel-before-apply leaked overlay and pending-construction entries on listen-host; closed by carrying `handle` through `LocalClientEvent::SegmentMutationAccepted` and `LocalClientEvent::WorldMutationAccepted` (the latter for symmetry — overlay doesn't track power-topology ops today, but the binding hook is wired for future-proofing).

## Tracing

`PendingConstructions` mutation methods (`push` / `rebind_to_handle` / `drop_request` / `drop_by_handle` / `clear`) emit `tracing::trace!` events. Enable with `RUST_LOG=factory_client::pending_constructions=trace` for full lifecycle visibility. Snapshot rehydration emits a `tracing::debug!` summary with the rehydrated count. `OverlayService` mutation methods are not currently traced — add inline tracing there if a debugging session demands it.

# Out of scope

These were considered during design and explicitly deferred:

| Item | Reason for deferral |
|---|---|
| Belt / feeder-wake invalidation on predicted storage push | Secondary effect; the next authoritative tick supplies it. Adding prediction here would multiply the resolver's cross-domain knowledge beyond what the cache layer carries. |
| Factory-status (`recipe`, `progress`) prediction | Recipe ops are queued config (no sync return value) — no prediction need. Status fields are sim-driven and reading them through the overlay would conflate config-change UX with sim-state display. |
| Authorization model for shared inventory | Game-layer concern. Factory-lib's existing rejection types (`OperationFailureInfo`, `SegmentMutationErrorKind::SegmentNotAssigned`) cover the wire-level cases. |
| Force-observe an unobserved entity at submit time | First-iteration scope: callers either pre-observe or accept that the op gets no overlay entry (`predictions[i] = None`). A future extension could lazily observe the entity targeted by a submission. |
| Pending-construction registry event log | Existing `ClientOutput` stream covers the edge-triggered notifications at batch grain. Re-evaluate when a concrete consumer needs per-entry transitions. |
| Real-id resolution on `PendingConstructions` entries | Opaque handles + cache iteration cover both wire-side cross-batch refs and render-side post-apply transitions. |
| Atomic same-tick batching with cross-op coupling tighter than overlay composition provides | The unified `request_segment` already covers it (predictions compute in batch order). Re-evaluate if real usage shows a gap. |

# Maintenance

This doc is the canonical design reference for the overlay subsystems. Update when:

- A new op kind joins `OverlayService` — add to the domain table and the `op_apply_order_kind` table.
- A new `SegmentOp::Add*` variant joins `PendingConstructions` — add to the construction-kind table.
- The mismatch-detection contract changes (e.g. a new `OpResult` variant lands).
- The wire-order-bin pattern grows beyond three bins (consider extracting a generic helper at four).
- The "out of scope" decisions reverse — replace the row with a link to the implementation.

The crate-level docs in `crates/factory-client/src/overlay.rs` and `crates/factory-client/src/pending_constructions.rs` carry the per-call-site contracts and tracing details. Keep this doc focused on architecture; defer per-method specifics to the source.
