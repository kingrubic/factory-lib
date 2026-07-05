# Render-side state projection + intent registries

Four client-side subsystems, grouped under `OverlayRegistries` on `ClientServices`
([`crates/factory-client/src/services.rs`](../../crates/factory-client/src/services.rs)),
sharing a lifecycle but with separate concerns:

- **`OverlayService`** ([`crates/factory-client/src/overlay.rs`](../../crates/factory-client/src/overlay.rs)) —
  a **state-projection + value-prediction** layer. For every overlayable `SegmentOp`
  the local client submits, the op is captured as a `PendingOp` (its inputs in
  `op_inputs`, an optional value `predicted` for the apply-time comparison). On read,
  a per-entity **fold** replays every in-flight op against the cached base, producing
  *two* outputs from the *same* replay: a **projected state** the renderer draws
  (`RenderView::projected_*`), and **per-op value results** (the cursor/submit answer,
  compared structurally at apply). Latency-sensitive UI — chest pulls/pushes, buffer
  push/pull, station-slot tweaks, storage/station/factory **config** changes, recipe
  retools — updates the display instantly instead of waiting for the server's apply
  tick (`current + min_apply_latency`, default 3).

- **`PendingConstructions`** ([`crates/factory-client/src/pending_constructions.rs`](../../crates/factory-client/src/pending_constructions.rs)) —
  query-only registry of in-flight `SegmentOp::Add*` ops. Captured at submit time (the
  full `ConstructionSpec`) so the embedder can render placeholders ("ghosts") without a
  parallel "what did I just submit" cache.

- **`PendingRemovals`** ([`crates/factory-client/src/pending_removals.rs`](../../crates/factory-client/src/pending_removals.rs)) —
  the twin of `PendingConstructions` for in-flight `SegmentOp::Remove*` ops (captured
  `RemovalSpec` = the submitted wire ref), so the embedder can render a "being torn
  down" affordance.

- **`pending_ghost_constructions`** (a second `PendingConstructions` instance) —
  captures client-originated **ghost placements** (`GhostOp::PlaceGhost`) at submit
  time, a distinct render category from the real-`Add` placeholders above. Same
  render-only lifecycle: pushed at submit, rebound on the `GhostMutationScheduled`
  broadcast, dropped at apply (`SpatialTick.ghost_mutations_applied`) / reject / resync.

All four sit entirely render-side and **never feed the deterministic sim**; the
lockstep `state_hash` cross-check holds with all active.

## Core insight — one replay, two outputs

The fold the value-prediction queue already ran (and discarded) yields both the
renderer's state and the cursor's value:

```
project(entity) = fold(base = cache, in_flight_ops_on_entity)
                → projected_state      // renderer draws this (RenderView::projected_*)
                → per_op_results[i]     // submit caller / cursor (value-op baseline)
```

The renderer needs the **state**; the submit caller needs the **return value**. Both
fall out of the same per-entity replay.

## State projection — the fold

The fold mirrors **core's own apply methods** against a stack-local temp built from the
cached observed state, so it cannot drift from the sim's semantics:

| Fold fn (`overlay.rs`) | Base | Surfaced on `RenderView` (`render_view.rs`) |
|---|---|---|
| `project_storage` | `&ObservedStorageState` (cache) | `projected_storage(seg, storage) -> Option<Cow<ObservedStorageState>>` |
| `project_factory_buffers` | `&FactoryBufferInfo` (cache) | `projected_factory_buffer(seg, factory, registry) -> Option<Cow<FactoryBufferInfo>>` |
| `project_station` | `&StationInfo` (cache) | `projected_station(seg, station) -> Option<Cow<StationInfo>>` |
| `project_factory_recipe` | in-flight config ops (no cache base) | folded into `projected_factory` below |

**Unified factory query.** `projected_factory(seg, factory, registry) -> Option<ProjectedFactory>`
returns `ProjectedFactory { buffers: Cow<FactoryBufferInfo>, pending_recipe: Option<PendingRecipeChange>, ticks_per_cycle: u16 }`
in one read — the embedder doesn't see the tier/mechanism split (buffers + ticks ride
the cache-tier fold; recipe **identity** rides captured config ops). `PendingRecipeChange::{Set(&Recipe), Clear}`
is scanned from the in-flight `SetFactoryRecipe`/`ClearFactoryRecipe` op_inputs — recipe
identity is **not** a separate registry; it is born handle-correct because the overlay's
existing handle-matched reconcile already drops the op at apply/reject/cancel/resync.

**Cost.** Each accessor returns `Cow::Borrowed` on the miss path (no in-flight op on the
entity — O(1), the cache entry verbatim) and `Cow::Owned` on the hit path (replay-on-read,
O(in-flight on the entity)). `None` only when the entity is absent from the cache.

**Old + new, side by side.** The projected query returns the **new** state (structure +
filters + post-displacement contents); the existing authoritative cache/core reads still
give the **old** state including current contents. **Transition rendering is the
embedder's choice** (show old until apply, snap, cross-fade, animate displaced items) —
`docs/claude/scope-boundaries.md`: library = data, embedder = rendering. The library bakes
in **no** conservation/displacement policy. The displaced delta is just `old − new`,
derivable by the embedder; the authoritative version lands at apply as `item_loss`. The
fold *internally* always computes against the new state so chained / same-batch ops
compose correctly (a same-batch push to a port the recipe removes sees the port gone — no
silent `None`), independent of how the transition is drawn.

### The fold is a second mutation ingress — use `try_get`, never `get`

The projection fold reads core config registries (`SlotLimitConfigRegistry`) **render-side,
bypassing core's apply-time wire validation**. Core's own apply path validates ids before
acting; the fold does not. A client can submit a `SetStorageSlotLimitConfigId` /
`SetFactoryRecipeWithBuffers` referencing an **unregistered** `config_id`, or grow a
zero-buffer factory off the `NONE` sentinel — and `SlotLimitConfigRegistry::get`
**panics** on an unregistered id. **Any fold path that resolves a config id must use
`try_get` and degrade** (fall through to a no-op, keeping the old config — matching how
core's apply silently early-returns), never `get`. Two reachable panics were fixed this
way (`overlay.rs` storage slot-limit arm guards on `registry.try_get(*config_id).is_some()`;
`FactoryBufferStateCacheEntry` caches the factory's real `slot_limit_config_id` so a grow
never stamps `NONE`). The three regression tests all panicked pre-fix. Apply the same
discipline to any future fold path that reads a registry.

## Determinism contract

**Projection and intent-registry state never feed the deterministic sim.** All three
subsystems are render-only, scoped to the originator's local client. Server and remote
clients see none of them. The lockstep `state_hash` cross-check still must pass with all
active — enforced by:

- `OverlayService::push` / `PendingConstructions::push` / `PendingRemovals::push` only run
  on the originator's local client (the submit path); broadcasts arriving from other
  clients never produce entries.
- the fold reads cached entity state and the local client's own in-flight ops but **never
  mutates** them — it folds into stack-local temps that never escape into sim or caches.
- submit-time captures are the only authoritative source. Resync clears entries for the
  resynced scope (per-segment `drop_for_segments` / wholesale on full resync) and does not
  rehydrate — rehydration would read `WorldSnapshotBundle.pending_segment_mutations`
  (filtered on `origin == Client(my_client_id)`).

Tests in [`crates/factory-drone/tests/execution/determinism.rs`](../../crates/factory-drone/tests/execution/determinism.rs)
enforce the lockstep contract independent of these subsystems; per-domain determinism
tests assert `state_hash` is unaffected by an active projection.

The wire side has no awareness of any of the three — the server delivers
`SegmentMutationScheduled` / `AppliedSegmentMutation` / `SegmentMutationRejected` /
`Cancelled` exactly as for clients without overlays; these subsystems consume those
broadcasts to drive their lifecycle.

# `OverlayService`

## Lifecycle

```
Submit → Schedule → Apply
  |        |          ├── value op:  op_results[i] matches predicted → silent drop
  |        |          │              op_results[i] differs           → drop + PendingResultMismatch
  |        |          ├── config op (predicted: None): applied clean → silent drop
  |        |          └── any op:     operation_failures[i] present  → drop + PendingOpFailedAtApply
  |        └── rebind_to_handle (binds ScheduledMutationHandle for cancel-by-handle)
  └── push (op_inputs captured; predicted = Some(value-op) | None(config-op))

Reject → drop_request (drops every entry sharing request_id, no per-op signal)
Cancel → drop_by_handle (drops every entry whose bound handle matches)
Resync → drop_for_segments (per-world REPLACE bundle) /
         wholesale clear (full resync, ReceiveUniverseContext)
```

Lifecycle hook sites in [`crates/factory-client/src/lib.rs`](../../crates/factory-client/src/lib.rs):

| Wire event | Hook | Registry call |
|---|---|---|
| `WorldMutator::request_segment` (submit) | inline staging + cap check | `OverlayService::push` per overlayable op |
| `ReceiveSegmentMutationScheduled` | `handle_segment_mutation_scheduled_inner` | `rebind_to_handle` |
| `ReceiveTick(segment_mutations_applied)` | `handle_tick_post_sync_phase_inner` → `reconcile_overlay_with_applied` | `drop_entry` per op_index after reconcile |
| `ReceiveSegmentMutationRejected` | `handle_segment_mutation_rejected_inner` | `drop_request` |
| `ReceiveCancelled` | `handle_cancelled_inner` | `drop_by_handle` |
| Resync stream (`ReceiveUniverseContext` + per-world `ReceiveWorldSnapshot` + `ReceiveResyncComplete`) | `handle_universe_context_inner` / `apply_world_snapshot_bundle_immediate_inner` | wholesale `clear` / `drop_for_segments` |
| Listen-host (in-process server outputs) | `dispatch_overlay_events` in `factory-host/src/lib.rs` | mirrors apply/reject/cancel paths |

## Domain composition — entity-grain keys

A `DomainKey` is the **coarsest granularity** among all ops touching shared state, so
value and config ops on one entity compose in **one** replay. `DomainKey`
(`crates/factory-client/src/overlay.rs`):

| Key | Composes (value + config, one replay) |
|---|---|
| `Storage(StorageId)` | 6 storage item ops (pull / set / take / move / split / push) + `SetStorageMode` + `SetStorageSlotLimitConfigId` |
| `Factory(FactoryId)` | `FactoryBufferPush`/`Pull` (**all ports**) + `SetFactoryRecipe` + `ClearFactoryRecipe` + `ResizeFactoryBuffers` + `SetFactoryRecipeWithBuffers` |
| `Station(SlotBankId)` | `SlotAddItems`/`RemoveItems` (**all slots**) + `SetSlotItemType` + `SetSlotMode` + `SetSlotBankLimitConfigId` |

**Port and slot are replay attributes, not keys** (the v1 design review's BLOCKING fix: a
per-port buffer key couldn't compose with a whole-factory recipe op, so a bad projection
silently dropped via the `None` path). A port a prior recipe/resize removes accepts
nothing on replay — no silent `None`. The `per_domain` index lets the resolver enumerate
prior entries on a given entity without walking the full queue; lookups align with the
`SegmentId`-keyed caches because `PendingOp` carries `segment_id`.

## Config-class ops

`PendingOp::predicted: Option<OpPrediction>` — `Some` for the value ops (a return value
to compare at apply), `None` for **config-class** ops (storage/station/factory structure
+ contents changes, which produce no `OpResult`). The fold still projects config ops onto
the entity; reconcile handles the no-`OpResult` class: a clean apply → silent drop (the
local sim now shows it); an `operation_failures[i]` (e.g. a `reconfig_rejected`
skip) → `PendingOpFailedAtApply`, snapping the projection back. `op_inputs`
(`PendingOpInputs`) carries the captured config payload (`SetStorageMode { mode }`,
`SetFactoryRecipe { recipe, .. }`, …) the fold replays.

## Reconcile taxonomy (per-op, against authoritative truth)

A bad speculative apply costs at most one correction frame (snap-back) + a `Pending*`
event — never a desync (render-only). `reconcile_overlay_with_applied`
([`factory-client/src/lib.rs`](../../crates/factory-client/src/lib.rs)):

| Class | applied correctly | bad / rejected |
|---|---|---|
| **value** (10 ops, `predicted: Some`) | `op_results[i]` matches → silent drop | mismatch → `PendingResultMismatch`; `operation_failures[i]` → `PendingOpFailedAtApply` |
| **config** (`predicted: None`) | applied → silent drop | `operation_failures[i]` → `PendingOpFailedAtApply` → snap back |
| **captured-intent** (`PendingConstructions` / `PendingRemovals`) | dropped on `SegmentMutationApplied` **whose bound handle == `applied.handle`** | `Rejected` / `Cancelled` → drop → ghost reverts |

1. Walk `applied.operation_failures` first. If `op_index` is there: drop, emit
   `PendingOpFailedAtApply`. The op didn't apply.
2. Otherwise, for a value entry, consult `applied.op_results[op_index]`: `Some` → structural
   compare (match = silent drop, mismatch = `PendingResultMismatch`); `None` for a tracked
   op (cache-vs-sim drift: port rebound, slot count shrunk, buffer tombstoned) →
   `tracing::warn!` + drop (the next-tick cache resync realigns; not unambiguously a bug, no
   `debug_assert!`). Config entries carry no return value, so a non-failed apply is a clean
   silent drop.

**Cross-client `request_id` collision (the handle-match contract).** `request_id` is
client-local (counters start at 0), so another originator's `AppliedSegmentMutation`
routinely shares a local entry's `request_id`. The value/config path disambiguates via
`overlay.handle_for_request(request_id) == Some(applied.handle)` — handles are globally
unique (server-allocated). **All captured-intent drops on apply match the entry's bound
handle against `applied.handle`, never `request_id` alone** (`drop_by_handle(applied.handle)`);
this corrected a pre-existing `PendingConstructions` apply-drop that keyed on `request_id`
(render-only → the bug was a cosmetic premature ghost drop, not a desync). The handle is
always bound by apply time (schedule precedes apply via `rebind_to_handle`).

## Apply-logic sharing strategy

For value resolvers, default to **mirroring the sim's apply path via a
`from_observed_state`-equivalent constructor on the natural domain type**:

- [`Storage::from_observed_state`](../../crates/factory-core/src/logistics/storage.rs) —
  reconstructs a fresh `Storage` from cached observed fields; the fold calls the existing
  `Storage::*` methods against it.
- [`InputItemBuffer::from_observed_buffer_state`](../../crates/factory-core/src/logistics/buffer.rs) —
  same for factory connection buffers; the buffer fold calls core's own `inc`/`dec_item_count`,
  `set_filter`, `reject_all`, resize so the recipe→buffer derivation can't drift.

**Exception:** when the cache entry already exposes the value AND the apply arithmetic is
trivial (saturating add / `min(qty, count)` — no filter / slot-limit / cursor semantics),
duplicate the 1-2 lines. The station-slot resolvers compute against `StationInfo` slot
fields directly (the `available = item_count − reserved_outgoing` clamp); a constructor
would be ceremony.

**Decision rule**: build the constructor when sim-apply uses non-trivial domain logic
(filter / slot-limit / FIFO-LIFO cursors); duplicate when it's one or two arithmetic ops
on already-exposed cache fields.

## In-batch composition and apply order

`request_segment` walks the submitted `Vec<SegmentOp>` in **wire order** and stages each
overlayable op against the cache + earlier-batch overlay entries + earlier-in-batch staged
entries. Predictions are indexed by original wire `op_index` (so `predictions[i]` matches
`operations[i]`).

The server's `categorize_operations` bins ops by kind and applies bins in a fixed order
(factory_adds, …, recipe_ops, station_slot_ops, …, storage_item_ops,
factory_buffer_item_ops, station_slot_item_ops, …); the three item-op bins each apply in
op-index order, so wire order = apply order **within** an item-op bin. `CommitFailures.failures`
is sorted into **sequence order** (ascending `op_index`) inside `commit_inner`, uniformly
across paired and bare paths (the "failures returned in send order" contract,
[`closed-core-boundary.md` §7](closed-core-boundary.md)).

**Cross-bin same-batch composition** (e.g. `[SetStorageSlotLimitConfigId, StoragePushStacks]`
on the same storage) is the only place the projection can drift from server semantics: the
server applies the config bin first; the fold reads cached pre-batch state for the push. If
the new config affects push semantics the projection differs and `PendingResultMismatch`
fires at apply. Documented best-effort — same-source-of-truth (`categorize_operations`)
lives on the server only; mismatch detection is the safety net for both this and the more
common cross-batch case (another client's mutation lands between submit and apply).

**Ops we can't predict get no overlay entry.** Pending refs (`StorageIdRef::Pending` /
`PendingInScheduled`), cache misses on the target entity, and player-reachable port/slot
OOB cases cause `predict_one` to return `None`; no `PendingOp` is staged. The wire request
still ships and applies normally; the embedder picks up the result via the per-tick cache
resync. (See *Out of scope* on why interacting with a not-yet-applied entity is not a
projection concern.)

## Per-op queue cap

Default cap = `DEFAULT_OVERLAY_CAPACITY = 256` per `OverlayService` (overridable via
`with_capacity`). Submit-time check: if pushing all newly-staged entries would exceed
capacity, the **whole submission rejects with `WorldMutationError::OverlayQueueFull`** —
nothing hits the wire. The intent registries are bounded against the **same** shared cap
(`WorldMutationError::PendingRegistryFull`, `world_mutations.rs`) so a structural-only batch
(`Add*`/`Remove*` with no value ops) can't grow them unbounded — the check is transactional
(reject before anything is captured). Drop-oldest was rejected: silent loss of work the
player has moved past is worse UX than a clear "couldn't submit" signal.

# `PendingConstructions` — Add* ghosts

## Lifecycle

```
Submit → Schedule → Apply / Reject / Cancel → entry gone
  |        |
  |        └── rebind_to_handle (for cancel-by-handle teardown)
  └── push (handle: None until broadcast)

Resync → drop_for_segments (per-world REPLACE) / wholesale clear (full resync);
         not rehydrated from the bundle
```

| Wire event | Hook | Registry call |
|---|---|---|
| `request_segment` (submit) | inline after overlay cap check | `push` per `Add*` op |
| `ReceiveSegmentMutationScheduled` | `handle_segment_mutation_scheduled_inner` | `rebind_to_handle` |
| `ReceiveTick(segment_mutations_applied)` | `handle_tick_post_sync_phase_inner` | **`drop_by_handle(applied.handle)`** |
| `ReceiveSegmentMutationRejected` | `handle_segment_mutation_rejected_inner` | `drop_request` |
| `ReceiveCancelled` | `handle_cancelled_inner` | `drop_by_handle` |
| Resync stream | `handle_universe_context_inner` / `apply_world_snapshot_bundle_immediate_inner` | wholesale `clear` / `drop_for_segments` |
| Listen-host | `dispatch_overlay_events` | mirrors apply/reject/cancel paths |

Eight construction kinds — the full set of `SegmentOp::Add*`:

| `ConstructionKind` | `SegmentOp` variant | `ConstructionSpec` payload |
|---|---|---|
| `Factory` | `AddFactory { spec }` | `FactorySpec` |
| `Storage` | `AddStorage { spec }` | `StorageSpec` |
| `Router` | `AddRouter { spec }` | `RouterSpec` |
| `SlotBank` | `AddSlotBank { spec }` | `SlotBankSpec` |
| `Belt` | `AddEdge { spec }` | `PendingEdgeSpec` |
| `Tank` | `AddTank { node, capacity }` | `{ node, capacity }` |
| `FluidNode` | `AddFluidNode` | `()` |
| `PassiveFluidSource` | `AddPassiveFluidSource { rate }` | `{ rate }` |

**Born configured.** Every spec carries the entity's full initial configuration —
`FactorySpec` the recipe (`input_requirements`/`output_products`), filters, fluid I/O,
research, `ticks_per_cycle`, buffer counts, power role; `StorageSpec` even
`initial_contents` + `mode`; `SlotBankSpec` the full `SlotBankConfig`. The embedder renders a
fully-configured ghost from the captured spec for the entire pre-apply window with no extra
machinery. This registry covers only the brief in-flight (apply-latency) window of a
**submitted core `Add`**; long-lived ghosts that construction drones build out over time —
surviving the placing client's disconnect, visible to all clients — are a separate
server-authoritative subsystem (landed — see
[construction-subsystem.md](construction-subsystem.md)), not this layer. That
subsystem **reuses this layer's handle-match teardown** for its ghost-drop (the ghost and the
born entity coincide at the `Add`'s apply tick → no flicker).

## Detecting transitions (edge-triggered)

Both registries are poll-only — no event log. Embedders fire one-shot transitions ("ghost
X was just torn down") off the existing `ClientOutput` stream, already edge-triggered at
the **batch grain** matching the registry lifecycle:

| Output | Registry effect | Embedder action |
|---|---|---|
| `SegmentMutationApplied(applied)` | drop entries whose bound `handle == applied.handle` | release the placeholder; cache iteration picks up the real entity |
| `SegmentMutationRejected { request_id, .. }` | drop entries with that `request_id` | tear down the placeholder; surface error |
| `Cancelled { handle, .. }` | drop entries whose `handle` matches | tear down the placeholder |
| `Ready` after `RequestResync` | wholesale clear (not repopulated) | wipe the placeholder cache |

A registry-side `drain_events()` is intentionally **not** provided — it would duplicate the
`ClientOutput` stream. Reconsider only if a concrete consumer reports the bookkeeping is
awkward.

## Why no real-id resolution

Cross-batch entity references go on the wire as `FactoryIdRef::PendingInScheduled { handle, op_index }` —
opaque to the embedder, resolved at apply time by the server's pre-apply resolver (see
[networking.md — Cross-batch refs](networking.md#cross-batch-refs)). For rendering, the
embedder iterates the entity cache; once the apply lands, the real entity appears in the
cache automatically. Stop drawing the ghost (gone from the registry), and cache iteration
draws the real entity in the same coords. No flicker, no `kind_position → real_id`
resolution from this layer. (The earlier design carried a `real_id` field + a "Resolved"
lingering state; every plausible consumer either didn't need it or could derive it from
`AppliedSegmentMutation.id_mappings`, so it was stripped.)

## At-submit capture

Entries push at **submit time** (in `WorldMutator::request_segment`), not on
`SegmentMutationScheduled` broadcast — the ~1 RTT difference between an instant placeholder
and a delayed one. Cost is one spec allocation per `Add*` op, bounded by submission rate.
Pre-broadcast entries have `handle: None`; the broadcast handler calls
`rebind_to_handle(request_id, handle)`.

# `PendingRemovals` — Remove* teardown ghosts

The twin of `PendingConstructions` for in-flight `SegmentOp::Remove*`. A `PendingRemoval`
carries `{ key, segment_id, spec: RemovalSpec, handle }`; `RemovalSpec` captures the
submitted wire ref (`RemovalSpec::from_op` returns `None` for non-`Remove*`, so callers
filter the batch by matching the result):

| `RemovalSpec` variant | `SegmentOp` |
|---|---|
| `Factory(FactoryIdRef)` | `RemoveFactory` |
| `Storage(StorageIdRef)` | `RemoveStorage` |
| `Router(RouterIdRef)` | `RemoveRouter` |
| `SlotBank(SlotBankIdRef)` | `RemoveSlotBank` |
| `Belt(BeltIdRef)` | `RemoveBelt` |
| `FluidNode(FluidNodeIdRef)` | `RemoveFluidNode` |
| `Tank(FluidTankIdRef)` | `RemoveTank` |
| `PassiveFluidSource(PassiveFluidSourceIdRef)` | `RemovePassiveFluidSource` |

It is threaded through **every** lifecycle site alongside `PendingConstructions` — submit
capture, scheduled rebind, **handle-matched** apply-drop, reject / cancel /
resync-clear / world-removal / resync-bundle-repopulate, on networked + listen-host + both
concurrent wrappers — and is born handle-correct (drops match `applied.handle`, never
`request_id`).

# Listen-host symmetry

Listen-host (`factory-host::ListenHost`) runs the in-process server then translates its
outputs to `LocalClientEvent`s — but the loopback path doesn't re-enter the embedded
client's `handle_mutation_*` lifecycle, so the registries don't see accept/apply/reject/cancel
through that path. `dispatch_overlay_events` ([`factory-host/src/lib.rs`](../../crates/factory-host/src/lib.rs))
bridges all three:

```
SegmentMutationAccepted { request_id, handle, .. } →
  overlay.rebind_to_handle + pending_constructions.rebind_to_handle + pending_removals.rebind_to_handle
SegmentMutationApplied(applied) →
  reconcile_overlay_with_applied + pending_constructions.drop_by_handle(applied.handle) + pending_removals.drop_by_handle(applied.handle)
SegmentMutationRejected { request_id, .. } →
  overlay.drop_request + pending_constructions.drop_request + pending_removals.drop_request
Cancelled { handle, .. } →
  overlay.drop_by_handle + pending_constructions.drop_by_handle + pending_removals.drop_by_handle
```

**Handle binding contract**: every `*Accepted` event carries the server-allocated handle;
both networked (`handle_segment_mutation_scheduled_inner`) and listen-host
(`dispatch_overlay_events`) bind at accept time — same shape, same lifecycle point. This is
what makes handle-keyed `Cancelled` work for cancel-before-apply on listen-host (binding is
in place before the cancel arrives). The earlier "lazy bind on apply" left a window where
cancel-before-apply leaked entries; closed by carrying `handle` through
`LocalClientEvent::SegmentMutationAccepted` / `WorldMutationAccepted`.

# Tracing

`PendingConstructions` and `PendingRemovals` mutation methods (`push` / `rebind_to_handle` /
`drop_request` / `drop_by_handle` / `clear`) emit `tracing::trace!`. Enable with
`RUST_LOG=factory_client::pending_constructions=trace` (and `…::pending_removals=trace`).
`OverlayService` methods are not currently traced — add inline tracing if a debugging
session demands it.

# Out of scope

Considered during design and explicitly deferred or declined:

| Item | Reason |
|---|---|
| **Pending-entity interaction ("retool the ghost")** — render-side projection of a *second* op composed against a not-yet-applied `Add*` | **Cancelled** (Phase 2). The place → configure → copy-paste loop **is supported**: for **applied** entities the fold above composes config + value ops instantly (configure one, paste to the rest — the Phase 1 happy path); for not-yet-built **construction ghosts** (drones build over time, surviving the placer's disconnect, visible to all clients) that is a **server-authoritative construction-request subsystem**, which *reuses this fold pattern* on its replicated ghost entities. What is declined is specifically projecting onto a not-yet-applied **core** `Add`: a cross-batch ref to an unapplied entity fails `UnresolvedHandle` until the `Add` applies (`factory-protocol::resolver`), so the projection would paint state the sim refuses. |
| Dedicated eager `item_loss` prediction channel | The embedder derives the displaced delta from `old − new` (both states exposed); authoritative `item_loss` lands at apply. |
| Connectivity projection (belt/router, fluid/port connect-disconnect, source attach/detach) | Derived state (network merge/split, pool redistribution) re-implements sim apply render-side. |
| Factory sim-state prediction (recipe `progress`/`status`/`satisfaction`) | Recipe *config* is in scope (filters, counts, `ticks_per_cycle`); *progress* is sim-driven — reading it through the projection would conflate config-change UX with sim-state display. |
| Belt / feeder-wake invalidation on a predicted storage push | Secondary effect; the next authoritative tick supplies it. |
| Authorization model for shared inventory | Game-layer concern; existing rejection types cover the wire-level cases. |
| Force-observe an unobserved entity at submit time | Callers pre-observe or accept that the op gets no overlay entry (`predictions[i] = None`). |
| Registry-side event log | The `ClientOutput` stream covers edge-triggered notifications at batch grain. |
| Real-id resolution on registry entries | Opaque handles + cache iteration cover both wire cross-batch refs and render-side post-apply transitions. |
| Resync rehydration of projection state | Entries cleared, not repopulated, across a resync. |

# Maintenance

This doc is the canonical design reference for the render-side projection + intent
registries. Update when:

- A new op kind joins the fold — add to the *Domain composition* table and, if it produces
  no `OpResult`, note it as config-class.
- A new `SegmentOp::Add*` / `Remove*` variant lands — add to the construction-kind /
  `RemovalSpec` table.
- A new `RenderView::projected_*` accessor is added — add to the *State projection* table.
- A new fold path reads a config registry — confirm it uses `try_get` (the second-ingress
  discipline) and is covered by a panic-regression test.
- The reconcile contract changes (a new `OpResult` variant, a new failure class).
- An *Out of scope* decision reverses — replace the row with a link to the implementation.

The crate-level docs in `crates/factory-client/src/overlay.rs`,
`pending_constructions.rs`, and `pending_removals.rs` carry the per-call-site contracts and
tracing details. Keep this doc focused on architecture; defer per-method specifics to the
source.
