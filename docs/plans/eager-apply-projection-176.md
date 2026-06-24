# Eager-apply state projection ([#176](https://github.com/richkcho/factory-lib/issues/176))

**Status: locked design, review-clean, pre-implementation (paused before coding).**
The four scoping decisions are user-locked; the design passed the constrained
design-review pass (`docs/claude/design-review.md`) — **Codex GO, 2 rounds** (round 1
surfaced one real BLOCKING, fixed; round 2 confirmed closed, no new fatal flaw). Phase 1
is specced and ready to implement; the user has chosen to review this plan before code
starts.

This is a `factory-client` (+ `factory-host` listen-host symmetry) **render-side** plan.
On completion the enduring architecture distills into
[`docs/claude/overlay.md`](../claude/overlay.md) and this plan is pruned (per
[`docs/plans/README.md`](README.md)).

## Issue map

| Issue | Relation |
|---|---|
| [#176](https://github.com/richkcho/factory-lib/issues/176) | this workstream (re-scoped from "eager visual apply for reconfiguration" to the general projection; reconfig is one consumer) |
| [#172](https://github.com/richkcho/factory-lib/issues/172) / [#174](https://github.com/richkcho/factory-lib/issues/174) | the reconfig lock-drain + accept-gate that create the latency #176 masks; the #174 `reconfig_rejected` skip is the config-class snap-back trigger |
| [#163](https://github.com/richkcho/factory-lib/issues/163) | resync rehydration of projection state — deferred (entries cleared, not repopulated), unchanged here |

## Problem

A client submits a mutation; the deterministic sim only applies it at
`apply_at_tick = current + min_apply_latency` (plus the #172 lock-drain window for
station-slot retypes). Because the client runs its **own** lockstep core, the player
doesn't see the effect until that apply tick — no eager feedback. #176 framed this for
reconfiguration UX, but the sharper gap is **direct manipulation of container contents**:
when a player pulls from / pushes to a chest, the cursor and the chest's displayed slots
must agree *instantly* or it reads as a dropped input. Reconfig has a forgiving latency
budget (animation-maskable); direct container manipulation has none.

## Existing machinery (current code)

- `OverlayService` (`crates/factory-client/src/overlay.rs`) — a **return-value oracle**.
  Per overlayable op it replays the op against a stack-local temp `Storage`/buffer (via
  `Storage::from_observed_state`), reads the op's **return value**, stores it as an
  `OpPrediction`, and **discards the temp**. At apply it structurally compares
  `AppliedSegmentMutation.op_results[i]` (`reconcile_overlay_with_applied`, `lib.rs:2542`).
  Covers the 10 value ops. Has `per_domain: HashMap<DomainKey, Vec<RequestKey>>`
  (submission-ordered; `overlay.rs:225`) and a 256-entry cap (`OverlayQueueFull`).
- `PendingConstructions` (`crates/factory-client/src/pending_constructions.rs`) —
  query-only existence registry of in-flight `SegmentOp::Add*` (build ghosts). Entries:
  `key: RequestKey` (wire op_index), `segment_id`, `spec: ConstructionSpec`,
  `handle: Option<ScheduledMutationHandle>` (None until schedule broadcast).
- Cache layer (`storage_cache`, `factory_cache`, `factory_buffer_state_cache`,
  `station_cache`) — **authoritative-only**, driven by the local lockstep core; an entity
  is cached iff the sim applied it. The renderer reads it directly.
- `OpResult` (`crates/factory-core/src/world/mutation.rs:1508`) has exactly the 10
  value-op variants — **no** config/recipe/mode variant (config ops return nothing).

## Core insight — value-prediction vs state-projection

`OverlayService` predicts a **return value** (consumed by the *submit caller* — "what
landed in my cursor"). The renderer needs a **state projection** (consumed by the
*per-frame render loop* reading the cache — "what does this entity look like now,
including my in-flight ops"). Both are outputs of the **same** per-domain replay:

```
project(domain) = fold(base_state, in_flight_ops_on_domain)
                → projected_state      // renderer draws this (container gap closed)
                → per_op_results[i]     // submit caller / cursor (existing behavior)
```

The fold *already runs* inside `predict_one`; it just throws `projected_state` away. The
work is to **expose** it, then widen the op set the fold accepts.

## Why one unified fold (not separate registries per op category)

Value ops and config ops **project against the same entity and must compose**:
`SetStorageMode` (FIFO↔LIFO) changes which items a later `StoragePull` returns;
`SetStorageSlotLimitConfigId` changes how much a later `StoragePushStacks` accepts (the
cross-bin drift case `overlay.md` documents as best-effort, caught only at apply).
Separate registries can't see each other; one fold per `DomainKey` makes the composition
**correct in the preview**, not just reconciled at apply.

Entity **existence** (construction / removal ghosts) is *not* a domain-value fold — it's
"does this render at all." It stays a sibling registry. Architecture = **unified fold for
value+config domains** + **existence registries** (`PendingConstructions` +
new `PendingRemovals`).

## Domain model — composition unit = coarsest touching granularity

(This section is the round-1 review fix. Original BLOCKING: a separate "factory-config
domain" couldn't compose with per-port buffer ops, so a pending `ResizeFactoryBuffers`
that removes a port would be missed by a later push's per-port replay — and the bad
projection would be *silently* dropped at apply via the `None`-not-`operation_failures`
path, not snapped back. The same hazard existed unflagged for station-scoped
`SetStationSlotLimitConfigId` vs per-slot value ops.)

**A `DomainKey` must be the coarsest granularity among all ops that touch shared state.**
A config op whose scope is coarser than the value ops it affects forces those value ops up
to its granularity:

- `ResizeFactoryBuffers` / `SetFactoryRecipeWithBuffers` change a factory's **port set** →
  compose with `FactoryBufferPush`/`Pull` on *any* port → the **factory** is the unit.
- `SetStationSlotLimitConfigId` is **station-scoped** (per the
  [`reconfiguration-lockout.md`](../claude/reconfiguration-lockout.md) conflict matrix) →
  composes with slot ops on *any* slot → the **station** is the unit.
- Storage config is already storage-scoped → no coarsening needed.

| `DomainKey` | Owns (value + config, composed in one replay) |
|---|---|
| `Storage(StorageId)` | 6 storage item ops + `SetStorageMode` + `SetStorageSlotLimitConfigId` |
| `Factory(FactoryId)` | `FactoryBufferPush`/`Pull` (all ports) + `SetFactoryRecipe` + `ClearFactoryRecipe` + `ResizeFactoryBuffers` + `SetFactoryRecipeWithBuffers` |
| `Station(StationId)` | `StationSlotAddItems`/`RemoveItems` (all slots) + `SetStationSlotItemType` + `SetStationSlotMode` (all slots) + `SetStationSlotLimitConfigId` |

Port/slot become **replay attributes**, not domain keys. Cost unchanged: `per_domain`
index structure identical, miss path O(1), hit path O(in-flight on the **entity**) — still
1-5 ops, grouped by entity instead of by port/slot. This widening is what keeps the
reconcile taxonomy sound for the config-removes-port case — the preview itself accounts for
the pending resize/slot-limit, so the projection is correct in-preview and reconciles
cleanly at apply. (The current per-port / per-slot keys were correct *only because*
recipe/resize/slot-limit didn't exist yet.)

## Determinism contract (unchanged)

The projection is render-only: reads the cache + the local client's own in-flight ops,
writes only stack-local temps, **never feeds the sim or mutates the cache**. Server and
remote clients see no projection. The lockstep `state_hash` cross-check holds — same
contract `OverlayService`/`PendingConstructions` already satisfy (drone determinism suite,
`crates/factory-drone/tests/execution/determinism.rs`, is the backstop).

## Locked decisions

1. **Evolve `OverlayService` in place** into the state-projection layer; the return value
   becomes one fold output, not the only one.
2. **Replay-on-read (live) display** — the fold runs against the **current** cache each
   read, so the entity reflects other actors' authoritative changes + the local player's
   pending delta, and dependent chains self-heal (dropping a wrong early op re-bases later
   ops on truth next frame). The submit-time prediction is retained **only** as the
   apply-time comparison baseline for value ops.
3. **All config ops in Phase 1** (recipe, slot type/mode, slot-limit, storage-mode, buffer
   resize) — they share the fold even where lag is small.
4. **Removal ghosts in the Phase 1 workstream** — `PendingRemovals` is the structural twin
   of `PendingConstructions`; base = cache (entity is applied when removed), no Phase 2
   dependency.

## Reconcile taxonomy (per-op, against authoritative truth)

A bad speculative apply costs at most one visible correction frame (a snap-back) plus a
`Pending*` event — never a desync (render-only).

| Class | applied correctly | bad / rejected |
|---|---|---|
| **value** (10 ops) | `op_results[i]` matches stored prediction → silent drop | mismatch → drop + `PendingResultMismatch`; `operation_failures[i]` → drop + `PendingOpFailedAtApply` |
| **config** (no `OpResult`) | op applied (not in `operation_failures`) → silent drop; local sim now shows the real config | `operation_failures[i]` (e.g. #174 `reconfig_rejected` skip) → drop + `PendingOpFailedAtApply` → display snaps back |
| **existence** (construction/removal) | entry dropped on `SegmentMutationApplied` (cache iteration shows real / absent entity) | `SegmentMutationRejected`/`Cancelled` → drop entry → ghost disappears / dimmed entity returns |

Cross-client `request_id` collisions filtered by the existing
`handle_for_request(request_id) == Some(applied.handle)` check (handles globally unique).

## Phase 1 — applied-entity interaction (build + test first)

Everything here has `base_state = cache`. No registry coupling, no index issues.

1. **Read-path survey + projected accessors.** Route renderer reads through projection
   accessors on `ClientServices` (`projected_storage(id)`, `projected_station(id)`,
   `projected_factory(...)`); the cache stays authoritative and is read directly on the
   O(1) miss path. In-scope caches: `storage_cache`, `factory_cache`,
   `factory_buffer_state_cache`, `station_cache`. (First implementation step is the survey
   of exactly which cache accessors the renderer hits, to size this surface.)
2. **Surface `projected_state`** from the existing temp replay (currently discarded);
   return `(projected_state, per_op_results)` from one replay per domain.
3. **Re-key `DomainKey` to entity grain** (`Storage`/`Factory`/`Station`, see §"Domain
   model") and extend `PendingOpInputs` to carry the config ops, folding them into the same
   entity domain as that entity's value ops. Config ops contribute to `projected_state` but
   produce no `per_op_results` entry.
4. **Extend `reconcile_overlay_with_applied`** (`lib.rs:2542`) for the no-`OpResult` config
   class (applied = silent drop, `operation_failures` = `PendingOpFailedAtApply`).
5. **`PendingRemovals`** existence registry (twin of `PendingConstructions`): push at submit
   per `Remove*`, rebind handle on schedule, drop on apply/reject/cancel, teardown on
   resync; renderer dims/ghosts-out members. (Item removal is a value op already in the
   fold — `PendingRemovals` is buildings only.)
6. **Tests:** container display projection (pull/push/take reflect in displayed slots);
   config projection (recipe/slot-type/mode/limit/storage-mode show eagerly); composition
   (mode↔pull, slot-limit↔push, resize↔buffer-push correct-in-preview); mismatch + #174
   reconfig-rejected snap-back; removal-ghost lifecycle; replay-on-read self-heal of a
   poisoned dependent chain; determinism (`state_hash` unaffected); cap rejection; resync
   teardown (per-segment + wholesale). Test homes per
   [`docs/claude/test-organization.md`](../claude/test-organization.md).

## Phase 2 — pending-entity interaction (follow-up, planned not built)

Enables "retool the ghost" (config a not-yet-applied entity). Two pieces, both absent from
Phase 1:

1. **Base-resolver seam:** the fold's base becomes cache for applied entities, the
   `PendingConstructions` `spec` for pending ones — the only place the fold and the
   existence registry talk.
2. **Per-kind index helper on `PendingConstructions`:** `PendingInScheduled.op_index` is
   the **per-kind** position (resolver matches `*pi == op_index`,
   `crates/factory-protocol/src/resolver.rs:381`), but `PendingConstruction.key.op_index`
   is the **wire-vec** position. They coincide only for single-add batches; multi-add
   cross-batch interaction needs a helper mapping wire op_index → per-kind position so the
   embedder can build a correct `FactoryIdRef::pending_in_scheduled(handle, op_index)`
   (`crates/factory-core/src/world/mutation.rs:317`).

Cross-batch referencing of a pending entity already requires the schedule **ack** (the
`handle`); until then `PendingConstruction.handle == None`. In-batch composition
(`[AddFactory, SetFactoryRecipe { factory: Pending(0) }]`) needs no ack and is unaffected.

## Out of scope / deferred / known limitations

- **Phase 2** pending-entity interaction, base-resolver seam, per-kind index helper.
- **Connectivity projection** (belt↔router, fluid connect/disconnect, port connect/disconnect,
  source attach/detach) — predicting derived state (fluid network merge/split, proportional
  pool redistribution, network ids) re-implements sim apply render-side. Deferred, like the
  belt/feeder-wake invalidation already deferred in `overlay.md`.
- **Factory sim-state prediction** (recipe `progress`, status) — sim-driven; recipe *config*
  is in scope, recipe *progress* is not.
- **Construction-progress / build-animation sim state, ghost pathing/clickability** —
  embedder concerns (`docs/claude/scope-boundaries.md`: sim, not renderer).
- **Resync rehydration** of projection state — cleared, not repopulated (#163).
- **Drop-oldest on cap overflow** — rejected; whole-submission `OverlayQueueFull` retained.
- **Shared-inventory authorization** — game-layer concern.
- **Atomic same-tick batching** tighter than the fold's in-batch composition.

## Hard constraints (review checks against these)

- **Deterministic lockstep**: projection must not influence sim or `state_hash`.
- **No `factory-core` / wire / protocol / save-format change** — pure `factory-client`
  (+ `factory-host` listen-host symmetry) render-side change, like the existing
  overlay/pending-constructions subsystems.
- **Replay-on-read cost**: per-frame projection O(1) on the miss path, O(in-flight on the
  entity) otherwise (it sits in the render loop).

## Review history

- **Round 1 (Codex, high effort):** 1 BLOCKING — separate factory-config domain couldn't
  compose with per-port buffer ops; bad projection silently dropped via `None` path.
  Verified real + in-scope; generalized to the station slot-limit case. Fixed by the
  entity-grain `DomainKey` re-key (§"Domain model").
- **Round 2 (Codex, resume):** GO — round-1 BLOCKING closed; no new fatal flaw in reconcile
  coverage, determinism, lifecycle, or O(1) miss-path cost.
