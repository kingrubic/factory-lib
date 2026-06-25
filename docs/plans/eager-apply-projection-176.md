# Eager-apply state projection ([#176](https://github.com/richkcho/factory-lib/issues/176))

**Status: Phase 1 COMPLETE — storage + factory + station projections, recipe identity, `PendingRemovals`, and the handle-match reconcile contract all landed. Phase 2 (pending-entity interaction) deferred as planned.**

## Implementation status

- **Slice 1 — storage domain (value + config): DONE.** Pure `factory-client`:
  `OverlayService::project_storage` fold surfaces the projected
  `ObservedStorageState` the temp-replay threw away; `RenderView::projected_storage`
  (returns `Cow<ObservedStorageState>` — zero-copy `Borrowed` miss path, `Owned`
  hit path); `RenderView::factory_buffer_state_cache` accessor added (step 1);
  storage config ops (`SetStorageMode` / `SetStorageSlotLimitConfigId`) folded via
  new `PendingOpInputs` variants + `PendingOp::predicted: Option<OpPrediction>`
  (`None` = config class) + `predict_one` config arms gated on observation; reconcile
  extended for the no-`OpResult` config class (clean apply → silent drop; per-op
  failure → `PendingOpFailedAtApply` snap-back). 8 tests: container projection
  (slots + cursor), value composition (chained pulls), config projection
  (`SetStorageMode`), config↔value composition soundness (slot-limit ↔ push), miss
  path == cached + unobserved → `None`, determinism (`state_hash` unaffected), config
  clean-apply silent drop, #174 reconfig-rejected snap-back. Full gate green; no
  wire/protocol/save bump. `Storage`'s `DomainKey` was already entity-grain, so no
  re-key was needed (only Factory/Station need that).
- **Slice 2 — factory domain (two commits): DONE.**
  - *Buffer fold:* `DomainKey::FactoryItemBuffer(FactoryId, port)` re-keyed to entity
    grain `Factory(FactoryId)` (the v1 round-1 fix — per-port value ops compose with
    whole-factory config ops in one replay; port is now a replay attribute). New
    whole-factory buffer fold maintains input/output temp-buffer arrays and mirrors
    core's own buffer methods (`inc`/`dec_item_count`, `set_filter`, `set_reject_all`,
    resize) so it can't drift: `SetFactoryRecipe` (filters + reject-unused),
    `SetFactoryRecipeWithBuffers` (resize-to-fit + filters), `ResizeFactoryBuffers`
    (grow/shrink), `ClearFactoryRecipe` (reject-all). `predict_factory_buffer_push`/
    `pull` take the whole `FactoryBufferInfo` + port; a port a prior recipe/resize
    removes accepts nothing (no silent `None`). `RenderView::projected_factory_buffer`
    → `Cow<FactoryBufferInfo>`. Config ops ride the existing config-class reconcile.
  - *Recipe identity + `ticks_per_cycle` + unified query:* recipe identity is **sourced
    from the overlay-view, not a separate registry** (user-decided) — the `Recipe` is
    already captured in `PendingOpInputs::SetFactoryRecipe{..}` for the buffer fold, and
    the overlay's existing handle-matched reconcile already drops the entry at
    apply/reject/cancel/resync, so recipe identity is born handle-correct with no new
    lifecycle wiring. `overlay::project_factory_recipe` scans the in-flight config ops
    for the latest `PendingRecipeChange::{Set(&Recipe), Clear}` + projected
    `ticks_per_cycle`. `RenderView::projected_factory` is the **unified projected-read
    query** (`ProjectedFactory { buffers, pending_recipe, ticks_per_cycle }`) — the
    embedder reads one value, the tier/mechanism split is invisible. This satisfies
    locked decision 5 (captured-intent, core-tier, behind one query) via a cleaner
    mechanism than the plan's "separate registry sibling" framing (no duplicate
    `Recipe`, lifecycle for free). 9 factory tests; full gate green; no wire/protocol/
    save bump.
- **Slice 3 — station domain: DONE.** `DomainKey::StationSlot(StationId, slot)` re-keyed
  to entity grain `Station(StationId)` (completes the re-key — storage/factory already
  done). Whole-station fold clones the cached `StationInfo` and replays per-slot
  add/remove value ops (mirroring the authoritative `available = item_count -
  reserved_outgoing` clamp) + the slot-config ops (`SetStationSlotItemType`/`Mode`,
  `SetStationSlotLimitConfigId`). `RenderView::projected_station` → `Cow<StationInfo>`
  (no registry param — direct field arithmetic). 5 tests; config ops ride the existing
  config-class reconcile.
- **Slice 4 — handle-match apply-drop fix + `PendingRemovals`: DONE (two commits).**
  - *Handle-match fix:* the `PendingConstructions` apply-drop keyed on
    `applied.request_id` (the `lib.rs:2402` bug) → now `drop_by_handle(applied.handle)`
    in both the networked (`handle_tick_post_sync_phase`) and listen-host
    (`dispatch_overlay_events`) paths, so a colliding cross-client apply can't
    prematurely tear down a ghost. Test: cross-client request_id collision.
  - *`PendingRemovals`:* the twin of `PendingConstructions` for `SegmentOp::Remove*`
    (`pending_removals.rs` — captures the submitted wire ref so the embedder can render
    a "being torn down" affordance). Threaded through every lifecycle site alongside its
    sibling (submit capture, scheduled rebind, **handle-matched** apply-drop, reject /
    cancel / resync-clear / world-removal / resync-bundle-repopulate; networked +
    listen-host + both concurrent wrappers). Born handle-correct. 7 tests (capture,
    handle-bind + apply-drop, cross-client collision, reject + cancel teardown).
  - Recipe identity needed no separate registry — it rides the overlay-view (slice 2b),
    already handle-correct via the overlay's existing reconcile.
- **Review pass — DONE (`014bf49`).** Multi-reviewer code review (Claude domain agents +
  Codex) of `9c405e6..3676891`. Fixes, all pure `factory-client`(+host):
  - **C1 (critical) — render-side `registry.get` panic.** The fold called the panicking
    `SlotLimitConfigRegistry::get` on ids that can be unregistered (core uses `try_get`).
    Two reachable triggers fixed: a client-submitted `SetStorageSlotLimitConfigId` with an
    **unregistered** `config_id` (storage replay arm now a `try_get` match guard — falls
    through to no-op, old config stays, matching core); and a zero-buffer factory grow
    using the `NONE` sentinel (`FactoryBufferStateCacheEntry` now caches the factory's real
    `slot_limit_config_id` from `factory_arrays()`, stamped onto grown buffers). The
    projection fold is a **second mutation ingress that bypasses core's apply-time
    validation** — the durable lesson, captured in memory
    (`reference_render_projection_try_get.md`). 3 regression tests (all panicked pre-fix).
  - **D1** — bound `PendingConstructions`/`PendingRemovals` against the shared overlay cap
    (`WorldMutationError::PendingRegistryFull`) so a structural-only batch can't grow the
    registries unbounded (transactional reject + test).
  - **D3 / P1** — grouped the three registries into one `OverlayRegistries` value on
    `ClientServices` (collapses the per-hook threading, drops the `too_many_arguments`
    allows); `apply_recipe_filters` reads `ItemBatch::item_type` inline (no throwaway
    `Vec<ItemType>`). Plus doc/dead-code cleanups.

Full gate green at each commit (2519 tests post-review); pure factory-client (+ factory-host
symmetry); no factory-core / wire / protocol / save change anywhere in Phase 1.

---

The original locked design follows.

**Status: locked design (v2), review-clean, pre-implementation (paused before coding).**
Six scoping decisions are user-locked; the design passed the constrained design-review pass
(`docs/claude/design-review.md`) twice — **v1: Codex GO, 2 rounds; v2: Codex GO, 1 round
+ 1 SHOULD folded** (the v2 refinements: two-tier read surface, recipe handling). A post-v2
simplification replaced the library-side conservation policy with plain old+new state
exposure (rendering = embedder's choice; strictly removes library mechanism, no re-review
needed — see Review history). Phase 1 is specced and the read-path survey is done; the user
has chosen to review this plan before code starts.

`factory-client` (+ `factory-host` listen-host symmetry) **render-side** plan. On
completion the enduring architecture distills into
[`docs/claude/overlay.md`](../claude/overlay.md) and this plan is pruned (per
[`docs/plans/README.md`](README.md)).

## Issue map

| Issue | Relation |
|---|---|
| [#176](https://github.com/richkcho/factory-lib/issues/176) | this workstream (re-scoped from "eager visual apply for reconfiguration" to the general projection; reconfig is one consumer, the container gap is the sharper driver) |
| [#172](https://github.com/richkcho/factory-lib/issues/172) / [#174](https://github.com/richkcho/factory-lib/issues/174) | the reconfig lock-drain + accept-gate that create the latency #176 masks; the #174 `reconfig_rejected` skip is the config-class snap-back trigger |
| [#163](https://github.com/richkcho/factory-lib/issues/163) | resync rehydration of projection state — deferred (cleared, not repopulated), unchanged here |

## Problem

A client submits a mutation; the deterministic sim only applies it at
`apply_at_tick = current + min_apply_latency` (plus the #172 lock-drain window for
station-slot retypes). Each client runs its **own** lockstep core, so the player sees no
effect until that apply tick. #176 framed this for reconfiguration UX, but the sharper gap
is **direct manipulation of container contents** — pulling from / pushing to a chest must
update the cursor *and* the displayed slots instantly or it reads as a dropped input.
Reconfig has a forgiving latency budget; direct manipulation has none.

## Existing machinery (current code)

- `OverlayService` (`crates/factory-client/src/overlay.rs`) — a **return-value oracle**.
  Per overlayable op it replays the op against a stack-local temp `Storage`/buffer (via
  `Storage::from_observed_state`), reads the **return value**, stores it as an
  `OpPrediction`, and **discards** the temp. At apply it structurally compares
  `AppliedSegmentMutation.op_results[i]` (`reconcile_overlay_with_applied`, `lib.rs:2542`).
  Covers the 10 value ops. Per-domain index `per_domain: HashMap<DomainKey, Vec<RequestKey>>`
  (submission-ordered, `overlay.rs:225`); 256-entry cap.
- `PendingConstructions` (`pending_constructions.rs`) — query-only existence registry of
  in-flight `SegmentOp::Add*`. A **captured-input registry** ("so the embedder doesn't keep
  a parallel 'what did I just submit' cache"). Entries carry `key`, `segment_id`, `spec`,
  `handle: Option<...>`.
- Render caches (`storage_cache`, `factory_cache`, `factory_buffer_state_cache`,
  `station_cache`) — **authoritative-only**, `SegmentId`-keyed `EntityCache<Id, Entry>`,
  read via `RenderView` (`render_view.rs`) → `EntityCache::get(id)`.
- `OpResult` (`mutation.rs:1508`) has exactly the 10 value-op variants — **no**
  config/recipe variant.

## Core insight #1 — value-prediction vs state-projection

`OverlayService` predicts a **return value** (consumed by the submit caller — cursor). The
renderer needs a **state projection** (consumed by the render loop reading the cache). Both
are outputs of the **same** per-domain replay the fold already runs and discards:

```
project(domain) = fold(base_state, in_flight_ops_on_domain)
                → projected_state      // renderer draws this (container gap closed)
                → per_op_results[i]     // submit caller / cursor (existing behavior)
```

## Core insight #2 — the client read surface is TWO-tier

`ClientWorldRef` deliberately holds both ("to keep the mutation/observation split visible in
types", `world.rs:60`):

- **Render cache** (`RenderView` → `EntityCache`): hot, interpolated, *observable* fields.
- **Core facade** (`ClientWorldRef::core() -> WorldRef`, `client.universe()`): authoritative
  reads of sim state not lifted into the cache.

**Recipe is replicated to every client but lives only on the core tier** — no render cache
carries a recipe. In lockstep a `SetFactoryRecipe` op (carrying the full `Recipe`) is
broadcast to every client and re-applied locally via `apply_wire_segment_batch` (the shared
server+client executor); `FactoryConfig` (incl. `recipe`) is rkyv-serialized into snapshots
for resync. So clients *have* the recipe — just core-tier, not cache-tier.

## Architecture — one fold + sibling intent registries, behind one query

- **The fold (cache tier):** storage, station, factory-buffers. Value + config compose per
  entity-grain `DomainKey`. Hooked at `RenderView`.
- **Intent registries (captured-input, siblings):** `PendingConstructions` (Add) +
  `PendingRemovals` (Remove) + **recipe-identity capture** (Set-recipe). Each captures the
  submitted op and renders its intent until the lifecycle resolves. Recipe identity belongs
  here (display is core-tier, composes with nothing — Core insight #3); the originator
  already holds the `Recipe` it submitted, so capture is free.
- **Unified projected-read query:** the embedder asks "what should I draw for entity E?" and
  receives fold output + captured intent; the tier/mechanism split is invisible at the API.
  This is the symmetry/cleanliness goal ("every op I submit surfaces eagerly") with no
  `Recipe` blob forced into the hot cache.

## Core insight #3 — composition is per-EFFECT, not per-op

A recipe change is mostly buffer work (`set_recipe`, `factory.rs:2360+`: per-slot
`set_filter`, `reject_all` of unused buffers, count validate/derive). It fans out into
distinct field effects, each classified independently:

| Effect of a recipe change | Cache field | Composes with | Tier → mechanism |
|---|---|---|---|
| buffer **filters** (item types) | `BufferSlotInfo.filter`/`current_item_type` | `FactoryBufferPush` (filter gates accept) | cache → **fold** |
| buffer **counts** (with-buffers / resize) | `inputs()/outputs().len()` | push/pull (port existence) | cache → **fold** |
| `ticks_per_cycle` | `FactoryCacheEntry.ticks_per_cycle` | nothing | cache → **fold** |
| recipe **quantities / fluid I/O / research** | *not cached* (`FactoryConfig.recipe`) | nothing in cache tier | core → **captured-intent** |

Projecting `SetFactoryRecipeWithBuffers`'s buffer-shape effect requires mirroring core's
recipe→buffer derivation (the "share apply path via a `from_observed`-style constructor"
strategy `overlay.md` already uses; `InputItemBuffer::from_observed_buffer_state` exists,
`buffer.rs:698`) — **in Phase 1 scope**.

## Core insight #4 — expose old + new; transition rendering is the embedder's choice

The projection exposes **two complete states** and stays out of the rendering decision:

- **Old / authoritative** — the previous buffer state *including current contents*. Already
  known (it's what the sim layer holds), readable via the existing authoritative reads
  (`FactoryBufferStateCacheEntry` for contents, core facade for recipe). No special handling.
- **New / projected** — the full next buffer state from the fold (structure + filters +
  post-displacement contents), computed by mirroring `set_recipe`.

**The embedder chooses how to render the transition** (show old until apply, snap to new,
cross-fade, animate the displaced items back, diff-highlight) — `scope-boundaries`: library
= data, embedder = rendering. Both states are accessible side by side because the projection
**layers on top of** authoritative reads (plain cache/core reads give old; the projected-read
query gives new). The displaced delta is just `old − new`, derivable by the embedder; the
authoritative version lands at apply as `item_loss` (`item_loss.factory_buffers`,
`mutation.rs:5958`; batch-aggregated by entity; factory-lib never auto-returns, the embedder
does, `mutation.rs:4169`).

**Composition vs rendering are decoupled.** Internally the fold *always* computes against the
new state, so chained / same-batch ops compose correctly — a same-batch `FactoryBufferPush`
to a port the recipe *removes* sees the port gone (no silent-`None`; the v1 round-1 concern).
That is independent of how the embedder draws the transition. There is therefore **no
library-side conservation policy and no occupied-port tiebreak** — the fold owns the new
state for composition, authoritative reads own the old, and rendering is the caller's.
"Retain old contents until apply" is a *recommended embedder pattern* (avoids showing items
in limbo), not a library guarantee.

## Determinism contract (unchanged)

Render-only: reads cache + the local client's own in-flight ops, writes only stack-local
temps, **never feeds the sim or mutates the cache**. Server and remote clients see no
projection; the lockstep `state_hash` cross-check holds (drone determinism suite,
`crates/factory-drone/tests/execution/determinism.rs`, is the backstop).

## Locked decisions

1. **Evolve `OverlayService` in place** into the state-projection layer.
2. **Replay-on-read (live) display** — fold runs against the current cache each read;
   dependent chains self-heal. Submit-time prediction retained only as the apply-time
   comparison baseline for value ops.
3. **All config ops in Phase 1**, including `SetFactoryRecipeWithBuffers`'s buffer-count
   derivation.
4. **Removal ghosts (`PendingRemovals`) in Phase 1.**
5. **Recipe identity supported via captured-intent** (registry sibling, behind the unified
   query) — not folded into the cache-tier value fold.
6. **Expose old + new state; transition rendering is the embedder's choice** — the fold
   projects the full new state (structure + contents); authoritative reads give the old
   state; the library bakes in **no** conservation/displacement policy and no occupied-port
   tiebreak. "Retain old contents until apply" is a recommended embedder pattern, not a
   library guarantee. The fold still computes the new state internally for *composition*
   soundness (chained/same-batch ops), independent of rendering.

## Domain model — composition unit = coarsest touching granularity

A `DomainKey` must be the coarsest granularity among all ops touching shared state (v1
round-1 fix). Three variants, replacing the current per-port / per-slot keys:

| `DomainKey` | Owns (value + config, composed in one replay) |
|---|---|
| `Storage(StorageId)` | 6 storage item ops + `SetStorageMode` + `SetStorageSlotLimitConfigId` |
| `Factory(FactoryId)` | `FactoryBufferPush`/`Pull` (all ports) + `SetFactoryRecipe` + `ClearFactoryRecipe` + `ResizeFactoryBuffers` + `SetFactoryRecipeWithBuffers` (full new buffer state — structure + post-displacement contents; recipe **identity** rides captured-intent) |
| `Station(StationId)` | `StationSlotAddItems`/`RemoveItems` (all slots) + `SetStationSlotItemType` + `SetStationSlotMode` (all slots) + `SetStationSlotLimitConfigId` |

Port/slot are replay attributes, not keys. `per_domain` index structure unchanged; miss path
O(1), hit path O(in-flight on the entity). Caches are `SegmentId`-keyed and `PendingOp`
already carries `segment_id`, so lookups align.

## Reconcile taxonomy (per-op, against authoritative truth)

A bad speculative apply costs at most one correction frame (snap-back) + a `Pending*`
event — never a desync (render-only).

| Class | applied correctly | bad / rejected |
|---|---|---|
| **value** (10 ops) | `op_results[i]` matches prediction → silent drop | mismatch → `PendingResultMismatch`; `operation_failures[i]` → `PendingOpFailedAtApply` |
| **config in the fold** (storage/station/factory structure **+ contents**) | applied → silent drop; local sim now shows it | `operation_failures[i]` (e.g. #174 `reconfig_rejected`) → `PendingOpFailedAtApply` → snap back |
| **captured-intent** (Add / Remove / recipe identity) | entry dropped on `SegmentMutationApplied` **whose bound handle == `applied.handle`** (handle-matched, not `request_id` alone) | `Rejected`/`Cancelled` → drop entry → ghost/identity reverts |
| **displaced delta** | derivable by the embedder as `old − new`; authoritative `item_loss` lands at apply (batch-aggregated, by entity) | n/a |

**Cross-client `request_id` collision contract (v2 review SHOULD, folded).** `request_id` is
client-local (counters start at 0, `overlay.md`), so another originator's
`AppliedSegmentMutation` routinely shares a local pending entry's `request_id`. The value/fold
path disambiguates via `handle_for_request(request_id) == Some(applied.handle)`
(`lib.rs:2561`). **All captured-intent / existence drops on apply must match the entry's bound
handle against `applied.handle`, never `request_id` alone.** This is the contract for the new
`PendingRemovals` + recipe-identity registries **and corrects the existing
`PendingConstructions` apply-drop**, which currently calls `drop_request(applied.request_id)`
(`lib.rs:2402`) with no handle guard → vulnerable to a false premature ghost drop (render-only
→ cosmetic, not a desync). The handle is always bound by apply time (schedule precedes apply;
`rebind_to_handle`).

## Read-path survey (Phase 1 step 1 — done)

- `RenderView` (`lib.rs:927`) is the `&self` render-facade chokepoint; per-segment/world typed
  `EntityCache` getters → `.get(id)`. The projection hooks here.
- Per-domain read surface (value reads / config reads / sim-state passthrough) mapped for
  Storage / Factory / Station.
- **`factory_buffer_state_cache` is on `ClientServices` (`services.rs:385`) but NOT surfaced on
  `RenderView`** — Phase 1 adds a `RenderView` accessor (additive, no behavior change).
- **No recipe in any render cache** (core-tier only) — recipe identity is captured-intent.
- Factory sim-state (`progress`/`status`/`satisfaction`/`remaining_ticks`) is out of scope;
  only `ticks_per_cycle` is config and projected.

## Phase 1 — applied-entity interaction (build + test first)

`base_state = cache`. No pending-entity coupling.

1. **Projected accessors on `RenderView`** (+ add the missing `factory_buffer_state_cache`
   accessor). Miss path returns the cache entry verbatim (O(1)). Projection layers on top of
   the existing authoritative reads (old) — the projected query returns new.
2. **Surface `projected_state`** from the existing temp replay; return
   `(projected_state, per_op_results)` per domain.
3. **Re-key `DomainKey`** to entity grain; extend `PendingOpInputs` for the in-fold config
   ops; mirror core's recipe→buffer derivation (full new state) for `SetFactoryRecipeWithBuffers`.
4. **Captured-intent for recipe identity** (capture submitted `Recipe`; lifecycle mirrors
   `PendingConstructions`, **handle-matched drops**); surface fold + captured-intent through
   one query.
5. **`PendingRemovals`** existence registry (twin of `PendingConstructions`, handle-matched
   drops).
6. **Extend reconcile** for the no-`OpResult` config class; apply the handle-match contract to
   all captured-intent / existence drops (fixes the `PendingConstructions` `request_id`-only
   drop at `lib.rs:2402`).
7. **Tests:** container display projection; config projection; composition (mode↔pull,
   slot-limit↔push, resize↔push correct-in-preview); recipe identity eager + revert;
   old + new both exposed (projected-read returns new state, authoritative read returns old
   incl. current contents); composition soundness for same-batch recipe/resize + push (fold
   composes against the new state — no silent `None`); displaced delta `= old − new`;
   cross-client `request_id`-collision handle disambiguation (captured-intent not falsely
   dropped); mismatch + #174 reconfig-rejected snap-back; removal-ghost lifecycle;
   replay-on-read self-heal; cap; resync teardown; determinism (`state_hash` unaffected). Test
   homes per [`docs/claude/test-organization.md`](../claude/test-organization.md).

## Phase 2 — pending-entity interaction (planned, not built)

"Retool the ghost." Adds: (1) base-resolver seam (fold base = cache for applied entities /
`PendingConstructions` spec for pending ones); (2) per-kind index helper on
`PendingConstructions` (`PendingInScheduled.op_index` is per-kind, `resolver.rs:381`;
`PendingConstruction.key.op_index` is wire-vec). Cross-batch refs already require the schedule
ack (`handle`); in-batch composition (`[AddFactory, SetFactoryRecipe { factory: Pending(0) }]`)
needs no ack and is unaffected.

## Out of scope / deferred / known limitations

- **A dedicated eager `item_loss` prediction channel** — unneeded: the embedder derives the
  displaced delta from `old − new` (both states are exposed), and the authoritative
  `item_loss` lands at apply. No separate by-entity eager-loss reconcile channel is built.
- **Phase 2** pending-entity interaction, base-resolver seam, per-kind index helper.
- **Connectivity projection** (belt/router, fluid connect/disconnect, port connect/disconnect,
  source attach/detach) — derived-state (network merge/split, pool redistribution)
  re-implements sim apply render-side.
- **Factory sim-state prediction** (recipe `progress`/`status`) — recipe *config* in scope,
  *progress* not.
- **Construction-progress / build-animation, ghost pathing/clickability** — embedder concerns
  (`docs/claude/scope-boundaries.md`).
- **Resync rehydration** of projection state (#163); **drop-oldest** on cap overflow;
  shared-inventory authorization; atomic same-tick batching tighter than the fold.

## Hard constraints

- **Deterministic lockstep**: projection must not influence sim or `state_hash`.
- **No `factory-core` / wire / protocol / save-format change** — pure `factory-client`
  (+ `factory-host` listen-host symmetry). The `RenderView` accessor and captured-intent
  registry are `factory-client`-internal additions.
- **Replay-on-read cost**: O(1) miss path, O(in-flight on the entity) otherwise (render loop).

## Review history

- **v1, round 1 (Codex, high effort):** 1 BLOCKING — separate factory-config domain couldn't
  compose with per-port buffer ops; bad projection silently dropped via the `None` path.
  Verified real + in-scope; generalized to the station slot-limit case. Fixed by the
  entity-grain `DomainKey` re-key.
- **v1, round 2 (Codex, resume):** GO — BLOCKING closed; no new fatal flaw.
- **v2 (Codex, high effort):** GO, no BLOCKING. 1 SHOULD — cross-client `request_id` collision
  on captured-intent drops; verified real (also a pre-existing `PendingConstructions`
  cosmetic bug); folded as the handle-match reconcile contract above.
- **Post-v2 (design refinement, no re-review):** replaced the library-side conservation /
  displacement-deferral policy with plain old+new state exposure — the fold projects the full
  new state, authoritative reads give the old, and transition rendering is the embedder's
  choice. Strictly removes library mechanism (drops the occupied-port tiebreak), so no
  re-review needed.
