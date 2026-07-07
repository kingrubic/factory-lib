# Universe world-lifecycle wire ops (#144) — implementation plan

**Status: P1 + P2 LANDED (2026-07-07) — mechanism + unit tests (P1) and
integration tests + docs (P2), full gate green, `PROTOCOL` 51→52. Close-out
(prune this plan + tick #144 off #138 + close #144/#140) is Fable's, not the
executor's — NOT yet done.** See the **P1 as-built notes** and the **P2
as-built notes** at the end of §5 for decisions + divergences raised for
review (P1: `add_world` kept infallible with an `add_world_checked` sibling;
P2: the `force_full_resync` checksum-mismatch trigger for the straddle
tests, since integration tests see only the public client API).

**Design status: GO (2026-07-07), Wave 2 — design-reviewed (5 rounds,
converged, no open findings), user implementation GO given 2026-07-07.**
Unlike #143
(pattern-following; decisions challenged at landing review), this wave
warrants the constrained **design-review round**
([`design-review.md`](../claude/design-review.md)): it decides mid-session
topology semantics under partial subscription and disposes of the
folded-#140 `world_generations` ABA gate. Sequence: user locked §4
2026-07-07 → constrained review (Codex + one internal Claude pass, same
mandate) → user GO → implement (two sessions, P1 mechanism / P2
integration + docs).

**Review history: 3 rounds (2 Codex + 1 internal), 2 BLOCKING findings
folded.** Round 1 — Codex BLOCKING (verified against source): the drafted
populated-`Segment` payload read per-world power topology at apply, which
is skeletal on unsubscribed mirrors → non-uniform verdicts. **D1 revised to
payload-free `AddWorldSegment`**; the uniformity rule added to D3. Round 2a
(fresh Codex pass over the revision) — **GO**: round-1 BLOCKING closed, no
new fatal flaw. Round 2b — internal Claude constrained pass (ran against
the round-0 draft): **independently corroborated the round-1 power hole**
(graded SHOULD via the cursor-pre-increment accident — invariant since
pinned in §7), and found a **new BLOCKING surviving the D1 revision**: the
full-resync straddle ghost-world → `AddWorld` mint divergence (every
load-bearing line re-verified) → **D9 added**; also its D6 FIFO-wording
correction folded; its `Box<Segment>` NIT mooted by D1. Round 3a — fresh
Codex over D9: **GO** (probes on context-vs-bundle ordering, kept buffered
inputs, other callers all clean; wrapper-ownership note → §7). Round 3b —
internal re-check over D9: D9 confirmed closing the buffered ingress +
(2a)/(2c) probes clean, but **BLOCKING on the second ingress** (the
retained `scheduled_universe_mutations` queue refiring `<= at_tick`
entries post-install; verified against `lib.rs:1606-1631` +
`mutation_pump.rs:127-137`) → **D10 added** (same staleness predicate,
second ingress); its §6 parity-caveat NIT folded; its value-op-refire
FUTURE filed via §9. Round 4a — fresh Codex over D10: mechanism probes clean (dedupe
interplay, Full-only placement), but **BLOCKING on D10's coverage claim**:
a dropped retained `AddWorldSegment` into an unsubscribed world is not
bundle-covered. Triaged as a **claims-precision defect, not a mechanism
defect** — the residue is the pre-existing sanctioned skeletal class (a
late-joiner holds zero segments for unsubscribed worlds today; no apply
path reads them; monotonic cursor precludes collisions; heals at
subscribe) — the false "segment_to_world in lockstep on every peer" claim
was the actual bug: **D4 rewritten** to state the true two-element
determinism-bearing set (worlds set + `next_segment`), **D10's coverage
sentence scoped** to determinism-bearing effects, (c)-test scope note
added. Round 4b — internal re-check over D10: **corroborated the round-4a
disposition** (its (2a): the unsubscribed-shell residue is "not
lockstep-load-bearing", same late-joiner reasoning — graded NIT, already
fixed), upgraded D10's Full-only placement from sound to *required*
((2c)), but found a **third BLOCKING on D10's own tier**: the cancel
pairing for retained `> at_tick` entries leaks (in-window server cancel →
buffered `Cancelled` drain-discarded, op absent from the replay, retained
entry fires an op the server never applies; premises verified —
universe-tier `cancel_scheduled` exists, `lib.rs:5080-5100`) → **D10
rewritten from retain-filter to clear-and-rebuild** (REPLACE posture; the
clear-before-drain ordering is structural, `:1606` < `:1644`), (f3) cancel
regression added. Round 5 — both
reviewers over the clear-and-rebuild D10: **GO × 2, converged.** Codex:
all probes clean (leak closed; no lossy retained class; rebuild window
structurally safe; replay verified on every full-resync flavor). Internal:
GO with deep confirmation (pending ⇒ `apply > at_tick` proved from the
server's exact-drain; concurrent wrappers serialize the rebuild window;
the pre-snapshot-accepted future-cancel case composes under both
server-drop models) + two wording NITs, both folded (the cancel
bookkeeping survives the clear — pinned in D10 + a P1 sibling test; the
mid-stream-schedule prose fixed to atomic-batch reality). **Final: no
open findings. The user holds the implementation GO.**

Issue [#144](https://github.com/richkcho/factory-lib/issues/144) (absorbs
[#140](https://github.com/richkcho/factory-lib/issues/140)). Grounded in code
as of `e12e457` (PROTOCOL 51 / SAVE 41 / SPATIAL 40). File:line refs rot —
re-verify anchors at session start with the greps in §7.

## 1. Problem

Worlds and segments are the last core-tier §6.4 audit rows with no add-side
wire coverage (`RemoveWorld` landed Phase 3D). `Universe::add_world` /
`add_segment` are direct server-side APIs; used at boot (before clients
connect) they're fine — topology rides `UniverseContext` at welcome. Used
**mid-session** on a networked server:

- a segment added to a **subscribed** world desyncs every subscriber —
  `World::state_hash` folds *every segment the world owns*
  (`orchestrator.rs:356-370`), so the next per-world checksum trips the
  client's structural-divergence arm (`factory-client/src/lib.rs:3075-3091`)
  → resync loop;
- a new **world** is simply unreachable: welcome-time `UniverseContext` is
  today the *single* authoritative topology source
  ([`server-roadmap.md`](../claude/server-roadmap.md) §6.6 exit criteria), no
  channel announces the new `WorldId`, so connected clients can never
  subscribe to it (reconnect is the only path).

The fix lands `UniverseOp::{AddWorld, AddWorldSegment}` on the landed
server-origin §6.4 lifecycle, making the op stream the **steady-state
topology channel** (welcome = boot snapshot; ops = everything after — the
§6.4 goal stated in `server-roadmap.md` Phase 2 scaffolding).

**Consumer honesty**: every current `add_world`/`add_segment` caller is a
boot fixture — there is no mid-session production caller today. The concrete
consumer is future topology-expanding game logic (new planet/dimension
unlock, procedural expansion); the driving rationale now is the same as
Wave 1's: close the silent-desync foot-gun the direct APIs are in networked
mode, and complete the core-tier §6.4 table so the audit's "every mutable
universe slice rides the wire or is documented-not-exposed" invariant holds.

## 2. Current-state code map

Lifecycle template (all landed; copy, don't reinvent):

- `UniverseOp` enum `factory-protocol/src/mutation.rs:673`
  (`#[non_exhaustive]` :672); variants: `SetResearchCap` :685,
  `UpdateResearchBlocked` :715, `RemoveWorld` :743, `SetSlotLimitConfig`
  :764, `AddSlotLimitConfig` :783, `SetStackSizeConfig` :800.
- Shared apply body `apply_universe_op(universe, hook, op) ->
  UniverseOpOutcome` :864 — the single implementation server
  (`factory-server/src/lib.rs:4816`) and client
  (`factory-client/src/mutation_pump.rs:574`) both run.
  `UniverseOpOutcome` :624 carries `world_removed` only.
- `ScheduledApplyHook` (`factory-composition/src/lib.rs:310`): three methods
  today — `is_client_mirror` :314, `commit_segment_batch_scheduled` :319,
  `on_world_removed` :332. `SpatialSim` is the production impl
  (`factory-drone/src/sim.rs:7766` for `on_world_removed`).
- Server schedule `ServerSubsystem::schedule_server_universe_mutation`
  `factory-server/src/lib.rs:2209` (schedule-time validation precedent
  :2220-2236; floor clamp :2239; recipients = **all** clients :2274 —
  universe tier is deliberately unfiltered by subscription :2200-2202).
  Apply drain :4780 (bucket sort by handle :4799 — handle order == schedule
  order, so the lane is FIFO-by-schedule). Universe ops apply **first** in
  the per-tick order (:5206-5247), mirrored client-side
  (`mutation_pump.rs:538-542`). Late-join/resync in-flight replay is generic
  (:3419-3425, :3756-3762) — new ops ride it with zero work.
- Failure taxonomy: apply-time violations no-op with `tracing::warn!`
  identically on both peers; the universe tier has no `Cancelled` escalation
  (`mutation.rs:757-759`, precedent arms :989-1008, :1038-1041).
- Deterministic id mint precedent (`AddSlotLimitConfig`): mint at apply from
  lockstep state, id readable **after** `apply_at_tick`, no wire mapping —
  `AppliedUniverseMutation` stays payload-free (`mutation.rs:833-838`).

The world/segment surface:

- `Universe::add_world(coords: WorldCoords) -> WorldId`
  `orchestrator.rs:692` — one line: `worlds.allocate_with(|id|
  World::new_with_coords(id, coords))`. Empty world (segments
  `BTreeMap::new()`). `worlds: DenseMap<WorldId, World>` :395;
  `DenseMap::allocate_with` reuses the **lowest** freed index first
  (`utils/dense_map.rs:122-138`), `remove` frees it (:196-203) — so
  `RemoveWorld` → `AddWorld` can re-mint the same `WorldId(N)`.
- `Universe::ensure_world(world_id, coords)` :705 — client-mirror
  placeholder helper (welcome path, `factory-client/src/lib.rs:3369-3371`),
  **not** a wire-op backing mutator.
- `Universe::add_segment(world_id, segment: Segment) ->
  Result<SegmentId, AddSegmentError>` :799 — id-space gate (`next_segment >=
  u16::MAX` → `IdSpaceExhausted` :809-811), mints
  `SegmentId::new(next_segment, 0)` monotonically (universe-wide cursor, no
  reuse — #139 audited safe), delegates to `insert_segment_internal` :838:
  entity-cap re-gate :849-860, **bank-empty precondition enforced only as a
  `sanity-check` `debug_assert`** :872-878 (slot banks carry spatial-owned
  state only `SpatialSim::commit_segment_batch_paired` can seed),
  `segment.set_id(id)` re-stamp :879, power-node existence validation per
  powered factory (`PowerNodeNotFound` :911-921) + consumer registration
  :923-941, `w.segments` + `segment_ids_cache` + `segment_to_world` updates
  :945-948, `power_node_graph.attach_entity` :963-967. **Does not touch
  spatial state** (comment :950-958).
- `Segment` is already a wire type (`WorldSnapshotBundle.segments:
  Vec<(SegmentId, Segment)>`, `factory-protocol/src/lib.rs:149`, REPLACE
  semantics :140-144); `WorldCoords` is already a wire type
  (`UniverseContext.worlds: Vec<(WorldId, WorldCoords)>`,
  `snapshot.rs:238`; defined `factory-spatial/src/lib.rs:45`).
- Spatial pairing: `SpatialSim::seed_segment_spatial(id)`
  (`factory-drone/src/sim.rs:8444`) is the owner-boundary seed hook;
  `reconcile_segment_spatial` :8532 is the tick-start lazy net for bare core
  adds (fast path compares **counts** :8533-8534; slow path drops stale +
  seeds missing :8540-8546). Every non-bare creation path seeds **eagerly**
  with the post-registration id (`SpatialSim::add_segment` :8402-8411,
  `ListenHost::add_segment` `factory-host/src/lib.rs:928-946` — which also
  notes the placeholder-id `RequestId`-collision hazard of seeding early).
- Client mirror topology: clients hold **all** worlds (metadata via
  unfiltered `UniverseContext.worlds`; `apply_universe_context`
  `orchestrator.rs:3031` inserts/updates every listed world); unsubscribed
  worlds stay skeletal (no segments) until a subscribe-driven
  `WorldSnapshotBundle` REPLACE-install. Per-tick `world_checksums` cover
  **subscribed** worlds only (`mutation.rs:271-278`).
- `WorldId` ABA scaffolding note: `factory-types/src/lib.rs:882-908` — no
  `world_generations` sidecar exists (grep-confirmed); `RemoveWorld` is
  documented as a **leaf apply-time consumer**, and the sidecar trigger is
  "a wire op citing a `WorldId` via a cross-batch ref".
- ListenHost: generic `schedule_server_universe_mutation` forwarder landed
  (#143, `factory-host/src/lib.rs:701`); broadcast translator arm
  deliberately no-ops (shared memory, :1685-1691). Direct
  `add_segment`/`insert_segment` (:928/:948) are boot-path conveniences:
  core insert + eager spatial seed + subscribe-on-add
  (`append_client_world`).

## 3. What this is NOT

- **No `RemoveSegment` wire op** — no universe-level mutator exists
  (segment removal is a `ClientWorldMut`/world-tier surface); no consumer.
- **No `world_generations` sidecar / `ValidatedWorldRef`** — deferred with a
  sharpened documented trigger (D6). This *is* the folded-#140 disposition.
- **No `UniverseIdMappings` / cross-batch refs** — both minted ids follow
  the #143 D4 read-after-apply contract. Scheduling an `AddWorldSegment`
  that names a world minted by a still-pending `AddWorld` is unsupported
  (it no-op-warns at apply via the existence check).
- **No client-origin path** (§6.4 default; server-only).
- **No auto-subscription on `AddWorld`** — clients drive subscription via
  the existing `SubscribeWorld` flow (`WorldNotFound` before apply, success
  after). No welcome-shape or `UniverseContext` re-ship changes.
- **No `insert_segment` (explicit-id) wire form** — auto-mint only; the
  explicit-id route stays a restore/resync-internal surface.
- **No segment payload on the wire at all** (round-1 revision, D1) — the op
  creates an empty shell; entities arrive via segment-tier ops, banks via
  the paired spatial commit, as everywhere else. Populated payloads = §9
  forward work.
- **No other `ScheduledApplyHook` additions** beyond D7's single
  `on_segment_added` (no `on_world_added` — a new world has no spatial
  state to seed).

## 4. Design decisions (present to lock; then reviewed)

### D1 — Op surface (revised at design review, round 1)

```rust
UniverseOp::AddWorld { coords: WorldCoords }
UniverseOp::AddWorldSegment { world_id: WorldId }
```

Appended to the `#[non_exhaustive]` enum (PROTOCOL 51→52, §6). `WorldCoords`
covers `add_world`'s entire parameter surface and already rides the wire
today (§2). **`AddWorldSegment` is payload-free**: the apply arm constructs
the empty segment itself (`Segment` empty constructor; the mint re-stamps
the id, §2) and inserts it into `world_id`. The wire op creates
**topology**; **content** rides the existing segment-tier channel
(`SegmentOp::Add*` batches), which is already subscription-filtered and
projected-state-validated — mid-session entity creation always worked that
way, and a topology op has no business duplicating it.

This shape is the round-1 review revision. The drafted design carried
`segment: Box<Segment>` (populated, bank-empty payloads), rationalized by
boot-fixture parity. Codex found the fatal flaw (corroborated against
source): a populated payload citing power nodes is validated against the
target world's `power_node_graph` at apply
(`insert_segment_internal`, `orchestrator.rs:911-921`), and per-world power
topology is **not universal state** — unsubscribed mirrors hold skeletal
worlds with empty graphs (`apply_universe_context` installs coords only,
`:3039-3051`; topology arrives only via the subscribe-driven
`WorldSnapshotBundle`, `:3175-3180`). The same op would succeed on the
server and subscribed clients and no-op on unsubscribed ones — non-uniform
verdicts in a shared lockstep body. Payload-free, every apply-path read is
**universe-universal** state (worlds-map membership; the `next_segment`
cursor — both context-shipped unfiltered at welcome and op-maintained
after), so verdicts are uniform by construction. Populated payloads are
**filed as forward work** (§9), gated on a power-ref resolution design.

### D2 — Mint contracts: deterministic, read-after-apply (both ids)

- `AddWorld` mints via `DenseMap::allocate_with` — lowest freed index first,
  else `worlds.len()`. Deterministic in lockstep (same map state on every
  peer at the same apply tick) — a premise that requires world-**set**
  parity on every peer, which one resync path breaks today; **D9 secures
  it**. (Late-joiners are fine as-is: `DenseMap::insert` back-fills growth
  holes into the free list and removes re-occupied slots from it,
  `dense_map.rs:178-194`, so a context-built map yields the same `mex` as
  the server's allocate/remove-built one.)
- `AddWorldSegment` mints `SegmentId::new(next_segment, 0)` — monotonic
  universe-wide cursor, never reused.

Both follow #143 D4: the id is readable **after** `apply_at_tick` (query the
universe), never at schedule time; `AppliedUniverseMutation` stays
payload-free. Rustdoc on both variants + the schedule helper. A caller
needing the id to schedule follow-on ops (an `AddWorldSegment` into a new
world; segment ops into a new segment) submits **after** the mint applies.

### D3 — Validation: schedule-time best-effort, apply-time authority

Following the #143 D2 two-layer pattern (schedule = loud typed error for
buggy callers; apply = the deterministic authority, no-op-warn on both
peers):

- **`AddWorld`**: schedule-time + apply-time guard on world-id-space
  exhaustion — the next mint must stay below the `WorldId::NONE` sentinel
  (`u16::MAX`), mirroring the #211 segment-mint guard (`add_segment`'s
  :809-811). `add_world` today has **no such guard** (`allocate_with` would
  happily mint the sentinel at 65 535 live worlds); P1 adds it to the
  mutator itself (typed `AddWorldError::IdSpaceExhausted` or an
  Option-return — executor grounds the minimal shape) so every ingress is
  covered, and the apply arm maps it to no-op-warn.
- **`AddWorldSegment`**: (a) world exists — schedule-time typed
  `ScheduleError` variant; apply-time re-check **before** calling
  `add_segment` → no-op-warn (the world may have been removed in the
  window). (b) segment-id-space exhaustion — the mutator's existing gate
  (`next_segment >= u16::MAX`, checked before the mint) maps `Err` →
  no-op-warn. Nothing else can fail: the empty shell makes the entity-cap,
  bank, and power-node gates vacuous.

  **The uniformity rule (the round-1 lesson, D1)**: every check reads only
  **universe-universal** state — the worlds map and the `next_segment`
  cursor, both shipped unfiltered in `UniverseContext` and maintained by
  the (universally-broadcast) op stream after. A universe-op apply path
  must never read per-world *content* state (power graphs, segment
  internals), which is skeletal on unsubscribed mirrors. This rule is the
  distill-to-audit-doc deliverable at landing.

### D4 — Uniform apply under partial subscription

The shared body runs identically on the server and **every** client —
universe-tier broadcasts are unfiltered by design (§2), and the apply arm
must not branch on per-client subscription state (a per-client branch in a
shared lockstep body is the determinism anti-pattern). Consequences, in
order of importance:

- Subscribed-world hash lockstep holds for free: every subscriber applies
  the same op at the same tick, and `World::state_hash` folds the identical
  (empty) new segment.
- The **determinism-bearing** universe bookkeeping stays in lockstep on
  every peer — and the doc is precise about what that set is (the round-4
  wording finding): the **worlds occupied set** (welcome context ships
  `worlds` unfiltered; the op stream + D9 reconcile maintain it) and the
  **`next_segment` cursor** (context REPLACE, `orchestrator.rs:3037`; op
  stream after). Those are the only two things any new-op apply path or
  mint reads (D3's uniformity rule), so mint + verdict parity is
  guaranteed by construction. **`segment_to_world` / segment membership of
  *unsubscribed* worlds is expressly NOT in the lockstep set** — it is
  advisory content: a late-joiner holds zero segments for unsubscribed
  worlds *today* (`UniverseContext` carries no `segment_to_world`; bundles
  ship `assigned_worlds` only), no universe-op apply path reads it, a
  fresh mint can never collide with a stale entry (the cursor is monotonic
  and context-snapped), and it heals wholesale at subscribe. Live uniform
  apply keeps established clients incidentally whole (the (c) test), but
  the *contract* is the late-joiner's skeletal baseline.
- An **unsubscribed** client materializes the new world/segment and its copy
  then goes stale (segment-tier traffic is subscription-filtered). This is
  the established harmless-staleness class (the `RemoveWorld` known
  limitation, `server-roadmap.md` §6.6), and a later subscribe wholesale
  REPLACE-installs the world bundle (§2) — accumulated stale segments are
  dropped, not merged. Documented on the op rustdoc.

### D5 — Failure taxonomy: silent deterministic no-op + warn

#143 D5 verbatim: apply-time violations no-op with `tracing::warn!`
identically on both peers; schedule-time validation is where a buggy caller
gets a loud typed error; no universe-tier rejection wire family.

### D6 — Folded-#140 ABA disposition: defer the sidecar, sharpen the trigger

`AddWorldSegment.world_id` is a **leaf apply-time consumer** — the exact
class `RemoveWorld` already shipped as, sidecar-free (the `WorldId` rustdoc,
§2). The deferral holds because every structural condition that would make
ABA observable is absent:

- **Single author**: server-only origin — one sequential embedder authors
  every universe op; there is no concurrent untrusted author to interleave.
- **Ordered lane (with a caveat the disposition does not rest on)**: within
  an apply tick the drain sorts by handle == schedule order; across ticks,
  authoring order holds only for equal effective delays —
  `schedule_server_universe_mutation` accepts a caller-chosen per-op
  `delay` clamped *up* to the floor (`lib.rs:2239-2240`), so mixed delays
  can reorder applies. The deferral therefore rests on the existence check
  + latest-binding semantics below, not on strict lane FIFO.
- **Read-after-apply**: D2's contract means a correctly-written embedder
  names a world id it read from live state *after* any remove/re-add
  settled.
- **Existence check**: D3 catches remove-without-readd (the common stale
  case) as a no-op-warn.

The residual window — the embedder schedules `AddWorldSegment(W)`, *then*
`RemoveWorld(W)`, *then* `AddWorld` re-minting `W`, all within one latency
window, with the segment op applying after the re-add — requires the single
author to remove a world it just targeted, and the "failure" lands the
segment in the world currently named `W`, which is what the op literally
says. That is a self-inflicted sequencing bug upstream, not a wire-integrity
hole; a generation gate would convert it from silent-latest-binding to
loud-rejection at the cost of a sidecar column + `WorldRef` wire shape +
ingress plumbing with no other consumer.

**Disposition**: sidecar stays deferred. The trigger sharpens from "a wire
op names a world" to: **the first cross-batch world ref** (an op citing a
`WorldId` minted by a still-pending op — needs `UniverseIdMappings` anyway)
**or the first client-origin world-ref op** (untrusted author ⇒ the
single-author premise collapses). Deliverables: update the `WorldId`
rustdoc (two leaf consumers now — `RemoveWorld`, `AddWorldSegment` — trigger
unchanged in kind), the audit-table Gen-tracking cell, and the
`server-roadmap.md` §9 #137-umbrella line.

### D7 — Spatial pairing: one hook method, eager seed, reconcile stays the net

Add **one** method to `ScheduledApplyHook`:

```rust
fn on_segment_added(&mut self, universe: &Universe, segment_id: SegmentId) {}
```

(default no-op; exact signature grounded in P1 — it needs nothing beyond
the id). Called by the `AddWorldSegment` apply arm immediately after a
successful insert. `SpatialSim`'s impl calls `seed_segment_spatial(id)` —
the same owner-boundary seed every other creation path uses (§2).

Why not lean on `reconcile_segment_spatial` alone (the tempting
zero-hook-change design): the reconcile's fast path compares **counts**, so
an offsetting bare-remove + wire-add inside one tick window would skip the
slow path and leave the new segment unseeded alongside a stale entry —
a known edge the eager-seed convention exists to avoid; and the wire op
would otherwise be the *only* segment-creation path that seeds lazily, an
unmotivated divergence from the uniform eager-seed posture (ListenHost,
`SpatialSim::add_segment`, resync install). The hook is the established
seam for addon work inside universe-op apply (`on_world_removed` is the
exact precedent, same trait, same crate). The reconcile net stays as
defense-in-depth for the documented bare paths.

`AddWorld` needs **no** hook: the world-position datum the spatial side
cares about (`WorldGeometry`, built from the op's `coords`) lives in
**core** `World.geometry` (`orchestrator.rs:209/:247`) and is installed by
the shared apply body itself, on every peer. `factory-drone` holds no
per-world spatial mirror to seed — grep-verified: every non-test
`WorldCoords` use in the crate constructs per-station `GlobalPosition`s,
which is how cross-world vs same-world flights are (and will keep being)
distinguished; those positions are stamped at slot-bank attachment via the
paired spatial commit, which post-dates both the world and the segment
existing. Drone networks are network-keyed, and
`SpatialSim::remove_world_cache`'s spatial half exists for segment *drops*.
If a future scheduler wants spatial-side **derived** per-world state (e.g.
a precomputed world-distance cache for cross-world flight planning), that
is the `on_world_added` trigger — one defaulted method on this same seam
(§9), not a reason to add it consumer-less now.

### D8 — ListenHost posture: wire path for mid-session, rustdoc the direct path

- Mid-session topology changes on a listen host ride the **existing**
  generic `schedule_server_universe_mutation` forwarder (#143) — zero new
  forwarder code. The op applies through the server half's shared body;
  the broadcast translator no-op stands (shared memory).
- The wire path does **not** auto-subscribe the local client — parity with
  dedicated-server semantics (clients drive subscription; the #223 lesson:
  parity is the documented contract). Rustdoc on the forwarder: after an
  `AddWorld` applies, a listen-host embedder that wants the new world
  locally-owned subscribes exactly like a networked client.
- The direct `ListenHost::add_segment`/`insert_segment` (+ the direct
  `Universe::add_world`/`add_segment` on every facade layer) get the #143 D6
  boot-fixture foot-gun rustdoc: "boot/setup API; mid-session use in
  networked mode silently desyncs clients — ride
  `UniverseOp::{AddWorld, AddWorldSegment}`."

### D9 — World-set reconcile at full-resync context apply (round-2 internal finding)

The D2 mint premise requires world-**set** parity on every peer, and one
documented machinery path breaks it today: a client whose **full resync
straddles a `RemoveWorld` apply** discards the buffered scheduled op as
stale (`is_stale_input`, `factory-client/src/lib.rs:3495-3502`; rationale
"the bundle already reflects that effect" :3432-3443) — true for every
existing op, **false for `RemoveWorld`**, because `apply_universe_context`
never removes locally-present worlds absent from the context
(`orchestrator.rs:3039-3051`; hedge comment :3053-3059), and a client never
subscribed to the removed world gets no healing `SendWorldUnsubscribed`
(the server scrubs affected clients only, `lib.rs:4828-4846`). The ghost
world is consequence-free **today**; the moment `AddWorld` lands it becomes
permanent, silent mint divergence (`mex` sees the ghost), which amplifies
through D3(a)'s world-exists verdicts into `next_segment` skew and finally
a *subscribed*-world hash desync that resync cannot heal (the root cause
survives every resync). Found by the internal review pass; every
load-bearing line re-verified against source before folding.

**Fix — close the applier's documented-hedged gap, not new machinery**:
`apply_universe_context` becomes authoritative for the world set. After
installing/updating `ctx.worlds`, remove every locally-present world absent
from the context (the pre-built `segment_to_world` retain hedge +
`remove_world_cache` per world) and return the removed set; the client's
full-resync context-apply path pairs the spatial drop + per-world
bookkeeping scrub (the §6.6 on-world-removed scrub family — the wholesale
overlay/pending clear already runs at this exact seam,
`lib.rs:4100-4110`). This makes the client's own "applier rebuilt the
universe's world set from scratch" comment (:4104-4107) *true* and makes
the resync-drain discard rationale universally valid (a `RemoveWorld`'s
effect now IS baked into the context). D9 closes the **buffered** ingress
of the straddle race; the round-3 internal pass found the race has a
second, **retained-queue** ingress with opposite semantics at the same
seam — D10 closes that one. Together they make the full-resync seam
stale-universe-op-proof.

Boundaries: welcome-time apply is unaffected (fresh universe — the removal
loop is vacuous); subscribe-driven resync intentionally ships no context
(unchanged); no wire-shape, save-shape, or subscription-model change —
this is core-applier semantics + client-internal pairing. **Rejected
alternative**: special-casing `RemoveWorld` out of the resync-drain discard
— replaying it against the post-bundle state wrongly kills a same-id world
re-added before the snapshot (an ABA in the heal path); set-reconcile is
idempotent and ABA-proof. Per the breaking-changes policy, tests feeding
partial contexts to populated universes update to the new REPLACE-set
semantics.

### D10 — Retained-queue clear-and-rebuild at full-resync complete (round-3 + round-4b internal findings)

The straddle race D9 fixes has **two stale-op ingresses**. A scheduled
universe op ingested **before** the client enters AwaitingResync already
sits in the retained `scheduled_universe_mutations` queue
(`factory-client/src/lib.rs:4687-4699` ingest), which **nothing clears at
full resync** — the `ResyncComplete` Full branch clears stashes only
(`lib.rs:1606-1631`, verified), the world-bundle scrub explicitly leaves it
alone (`:4333`), and the pump's `drain_due_scheduled` is **range-based**
(`scheduled.range(..=apply_tick)`, `mutation_pump.rs:127`). Post-resync,
a retained entry with `apply_at_tick <= at_tick` **refires against
post-snapshot state** — the drain's own stale-warn documents the
pre-existing heal contract as "desyncs this world until the next
checksum-driven resync" (`mutation_pump.rs:131-137`), which the new ops
break because their refire divergence is **unhashed**: an `AddWorld`
refire mints a phantom `WorldId` (the context already reflects the
server's mint of that same op) — the D9 divergence class through the
other door; a `RemoveWorld` refire on a world re-added before `T_snap` is
exactly the ABA heal-path kill D9's rejected-alternative paragraph warns
about, arriving via the queue instead of the buffer.

A first-cut fix (retain-filter the queue to `apply_at_tick > at_tick`)
closed the refire half but **leaked the cancel pairing** (round-4b
internal finding, premises verified): universe ops are cancellable
(`HandleFamily::Universe` arm of `cancel_scheduled`; the client cancel
drain scans this queue, `lib.rs:5080-5100`), and a cancel with
`cancel_at_tick <= T_snap < apply_at_tick` is a real window — the client's
buffered `Cancelled` is drain-discarded as stale (`lib.rs:3502`; its
"bundle excluded the cancelled mutation" rationale covers only the
*buffered* scheduled copy), the cancelled op is correctly **absent from
the 2N replay** (no longer pending server-side), and nothing else kills a
*retained* `> at_tick` entry → the client fires an op the server never
applies. A cancelled `AddWorld` refire mints a phantom world — the same
silent unhashed class again.

**Fix — clear-and-rebuild (REPLACE posture, like everything else at this
seam)**: at `ResyncComplete { Full }`, **clear
`scheduled_universe_mutations` entirely**, then let the buffered-input
drain rebuild it from the server's 2N pending replay
(`factory-server/src/lib.rs:3756-3762`). Coverage is total, case by case:
ops **applied** ≤ `T_snap` are not replayed and their determinism-bearing
effects ride the context/bundles (worlds set via D9, `next_segment` via
the context REPLACE `orchestrator.rs:3037`, configs/research per #143;
the one residue — an `AddWorldSegment` shell in an *unsubscribed* world —
is the **sanctioned skeletal class, not a loss**: exactly the state every
late-joiner starts in, read by no apply path, healed wholesale at
subscribe, per D4); ops **cancelled** before `T_snap` are not replayed and
die with the clear (the round-4b leak, closed by omission); ops
**pending** at `T_snap` are replayed, buffered during AwaitingResync,
kept by `is_stale_buffered_input` (`apply_at_tick > at_tick` always holds:
the server exact-drains every bucket ≤ current before snapshotting), and
re-ingested into the empty queue (handle-dedupe vacuous); ops **scheduled
or cancelled after the stream was emitted** arrive after the terminator
(the resync stream is one atomic outputs batch — nothing interleaves
mid-stream; round-5 internal NIT fixed) and **live-ingest** into the
already-rebuilt queue (`awaiting_resync` is false by then); a cancel
accepted pre-snapshot with `cancel_at_tick > T_snap` composes either way
(entry replayed → the kept cancel kills the rebuilt copy at the same tick
the server drops its own; entry dropped at accept → not replayed, dies
with the clear, the kept cancel no-ops). **The clear is the scheduled
queue ONLY — the pending-cancel bookkeeping is deliberately NOT cleared at
this seam**: a kept (`cancel_at_tick > at_tick`) cancel, buffered or
pre-ingested, is load-bearing for killing a rebuilt (replayed) entry;
over-generalizing the REPLACE posture to the cancel structure would
silently break the replayed-then-cancelled case (round-5 internal NIT —
pinned here and by the P1 sibling unit test). **Ordering is load-bearing and already structural**: the
Full-branch bookkeeping (`lib.rs:1606-1631`) runs *before* the buffered
take/drain (`:1644-1646`) inside `handle_resync_complete`, so
clear-before-rebuild holds by construction — pin it with a comment at the
clear plus the (f2)/(f3) regressions (§5). The earlier retain-filter's
dedupe/ordering worry dissolves: the queue is empty when the replay
re-ingests. Full-only placement is **required, not just chosen**
(round-4b (2c)): under a subscribe-driven resync the cursor stays behind
`at_tick`, retained universe entries are *future* ops both peers will
apply, and clearing them would itself desync — mirroring
`is_stale_buffered_input`'s `SubscribeDriven => false` arm (`lib.rs:3511`).
Segment/world/spatial/ghost retained queues keep today's warn-documented,
hash-covered contract — their pre-existing value-op refire wart is
**filed at landing, not folded** (§9).

## 5. Phase breakdown (one session ≈ one commit, green through the full gate)

### P1 — mechanism + unit tests

- `factory-protocol/src/mutation.rs`: 2 variants + rustdoc (D1
  topology-only contract, D2 read-after-apply, D4 staleness note); apply
  arms (D3 validation → D5 no-op-warns; empty-shell construction; D7 hook
  call); `PROTOCOL_VERSION` 51→52 + history entry.
- `factory-composition`: `ScheduledApplyHook::on_segment_added` default
  no-op (D7).
- `factory-drone`: `SpatialSim::on_segment_added` → `seed_segment_spatial`.
- `factory-core`: `add_world` id-space guard (D3; typed error or Option —
  ground the minimal shape) + unit test; **D9 world-set reconcile in
  `apply_universe_context`** (remove-absent via the :3053 retain hedge +
  `remove_world_cache`; return the removed set) + a core unit test
  (populated universe, partial context → absent worlds dropped,
  `segment_to_world` scrubbed, subsequent `add_world` mints the reconciled
  `mex`); confirm `add_segment` gate coverage is test-backed (extend if the
  existing tests don't pin `IdSpaceExhausted`/cap paths).
- `factory-client`: D9 pairing at the full-resync context-apply seam —
  per removed world, the spatial drop + the §6.6 bookkeeping scrub
  (compose from `on_world_removed_inner`; ground what the wholesale clear
  at `lib.rs:4100-4110` already covers and scrub only the per-world
  residue); **D10 clear-and-rebuild** at the `ResyncComplete
  { Full }` branch (`lib.rs:1606-1631`) — clear
  `scheduled_universe_mutations`, comment pinning the
  clear-before-buffered-drain ordering (structural: the Full branch
  precedes the `:1644` take) + cross-reference to
  `is_stale_buffered_input`'s rationale; unit tests: retained stale entry
  dies with the clear; retained pending entry is rebuilt from the
  replayed copy; retained entry whose cancel landed in the
  `cancel_at_tick <= T_snap < apply_at_tick` window dies with the clear
  and is NOT rebuilt (the round-4b cancel-leak case); a rebuilt (replayed)
  entry whose pre-snapshot-accepted cancel has `cancel_at_tick > at_tick`
  is killed by the kept cancel at its tick (pins that the cancel
  bookkeeping survives the clear — round-5 internal NIT).
- `factory-server`: schedule-time validation (D3: world-exists +
  world-id-space `ScheduleError` variants); lifecycle unit tests per op
  mirroring the #143 set: schedule→broadcast→apply full cycle,
  schedule-reject (unknown world), apply-time no-op-warn (world removed in
  the window — schedule `RemoveWorld(W)` first, then `AddWorldSegment(W)`,
  assert the segment op no-ops; the reverse order is **not expressible**,
  handles are monotonic), id read-after-apply (server-side mint equals
  client-side mint under the ordered stream).
- `factory-protocol` roundtrips: the 2 new variants + re-run the full-enum
  roundtrip.
- `factory-host`: D8 rustdoc sweep (forwarder + direct mutators, every
  facade layer); listen-mode smoke: op through the forwarder → applied in
  shared memory → id readable; local client subscribes → mutations against
  the new segment pass ownership.

#### P1 as-built notes (landed 2026-07-07 — decisions + one divergence)

Full gate green: fmt, clippy (all-features + no-default-features), doc
(intra-doc links), nextest sanity-check (2814) + `--all-features` (2843,
wake-trace parity oracle — goldens byte-identical), doctests, core
`--no-default-features` (1510). `PROTOCOL_VERSION` 51→52; SAVE 41 / SPATIAL
40 untouched.

- **DIVERGENCE (raise for review) — `add_world` kept infallible.** D3
  delegated "typed error or Option — executor grounds the minimal shape."
  `add_world` has **617 call sites**, all boot fixtures using it infallibly;
  making it `Result` would mean 617 `.unwrap()`s for a defensive-only guard
  (65 535 live worlds is unreachable — worlds are planets/dimensions). As
  built: `add_world(coords) -> WorldId` stays a thin wrapper that `.expect()`s
  on the (unreachable) exhaustion, delegating to a **new**
  `add_world_checked(coords) -> Result<WorldId, AddWorldError>` (the guarded
  primitive the wire apply arm calls) + `can_add_world() -> bool` (the
  non-mutating predicate the server's schedule-time validator reads). The
  invariant "no ingress silently mints the sentinel" holds — the direct path
  panics loudly rather than corrupting; the wire path returns the typed error
  → no-op-warn. New `AddWorldError` enum (single `IdSpaceExhausted` variant,
  mirrors `AddSegmentError`); new `DenseMap::peek_next_index()` implements the
  guard without mutating.
- **D9 return-type change is non-breaking at call sites.**
  `apply_universe_context` now returns `Vec<RemovedWorldCache>` (was `()`).
  `Vec` isn't `#[must_use]`, so the 10 existing callers that use it as a
  statement compile unchanged; only the client's `handle_universe_context_inner`
  consumes the return. Behavioral break (absent worlds now removed) hit **zero**
  existing tests — the drone `universe_context` suite feeds full-or-additive
  contexts. The stale "worlds absent are NOT removed" doc paragraph above the
  method was rewritten (it contradicted D9).
- **D9 client pairing.** Threaded `spatial: &mut SpatialSim` into
  `handle_universe_context_inner` (2 call sites: the bare method + the
  concurrent wrapper's `SimSlot` destructure). Extracted
  `SpatialSim::scrub_removed_world_addon_state(world_id, &cache)` — the
  addon-half of `remove_world_cache` **without** the `core.remove_world_cache`
  call — so the D9 flow (core already dropped the world) doesn't re-drop-and-
  early-`None` (the §7 pitfall). `remove_world_cache` now delegates to it.
- **Apply-arm building blocks.** `Segment::empty()` (the payload-free shell)
  + `Universe::world_exists()` (the mandatory pre-`add_segment` existence
  re-check — `add_segment` *panics* on a missing world, so this is a
  correctness gate, not just UX).
- **`add_segment` id-space gate already test-backed** (orchestrator
  `add_segment_rejects_at_id_space_cap`, verified) — no new test added there,
  per the plan's "extend if not pinned." The `AddWorld` 65 535-world
  schedule-reject is impractical to drive at the server level; covered by the
  `DenseMap::peek_next_index` full-fill unit test (`()` values, cheap) +
  `can_add_world` + `add_world_checked` core tests.
- **Server schedule-validation shape.** `AddWorldSegment` reuses the existing
  `ScheduleError::WorldNotFound`; `AddWorld` adds `WorldIdSpaceExhausted`
  (payload-free). Written as two `if`/`if let`-chain guards (not a `match`) to
  satisfy `clippy::collapsible_match`.
- Tests added: core `world_lifecycle_144_tests` (5) + `DenseMap` peek (2);
  protocol roundtrips (2); client `world_lifecycle_144_tests` (6: D10 clear /
  Full-only / rebuild / cancel-leak / kept-cancel-survives / D9 drop-omitted);
  server (4: AddWorld+AddWorldSegment full-cycle+lockstep, schedule-reject,
  apply-noop-when-removed); host listen-mode smoke (1). The client "kept cancel
  survives the clear" case is realized as: the buffered `Cancelled` defers to
  `pending_cancellations` (NOT the scheduled queue the clear touches), and a
  direct `drain_pending_cancellations_sim_inner` at its tick removes the
  rebuilt entry — pinning that the clear is scheduled-queue-only.

### P2 — integration + docs

- `client_server_integration.rs`:
  - (a) **end-to-end topology expansion**: mid-session `AddWorld` →
    read minted id → `AddWorldSegment` → populate via a normal segment-tier
    mutation batch (the content channel, D1) → client subscribes to the new
    world → bundle installs → client commits a segment op against the new
    segment → per-world hash lockstep at every checksum boundary through
    the whole window (the multi-world traffic harness,
    `build_three_world_universe` pattern).
  - (b) **late-joiner during the in-flight window**: connect while both ops
    are pending → generic replay delivers → joiner applies at the same
    ticks → hash lockstep (the #143 (b) shape).
  - (c) **unsubscribed-client uniform apply**: client never subscribes to
    the new world; assert its universe-level bookkeeping matches
    (`world_for_segment`, next mint parity via a subsequent op) and a later
    subscribe REPLACE-install yields hash lockstep with no duplicate
    segment. (Scope note: `world_for_segment` parity here comes from *live*
    uniform apply — it is incidental, not contractual; the guaranteed
    invariant across resync seams is mint parity, per D4's round-4
    precision. Don't extend this assertion across a full-resync boundary.)
  - (d) **WorldId-reuse smoke pinning D6**: `RemoveWorld(W)` → `AddWorld`
    re-mints `W` → a pre-scheduled `AddWorldSegment(W)` applies into the
    *new* world; assert the documented latest-binding semantics (and that
    the existence check caught the pre-re-add window in variant (d′) where
    no re-add happens).
  - (f) **the round-2/round-3 regressions (both straddle ingresses)**:
    an established client (welcomed, holding the world set) full-resyncs
    across a `RemoveWorld(W)` apply, in **both** timings — (f1)
    *buffered*: the scheduled op arrives during AwaitingResync with
    `apply_at_tick <= at_tick` and is discarded by `is_stale_input`; (f2)
    *retained*: the op was ingested into `scheduled_universe_mutations`
    **before** the resync began and would refire from the retained queue
    post-install. In each: both peers then run `AddWorld`; assert no ghost
    `W` on the client AND mint parity on the new `WorldId` (non-vacuous:
    with the D9 reconcile neutered, (f1) retains the ghost; with the D10
    clear neutered, (f2) refires and mints a phantom — each half must
    fail under its own neuter); plus (f3) *the cancel leak*: an op
    ingested pre-resync with `apply_at_tick > at_tick`, cancelled
    server-side in the `cancel_at_tick <= T_snap < apply_at_tick` window,
    full resync straddles — assert the client never applies it and a
    subsequent `AddWorld` mints in parity (neuter: without the D10 clear
    the retained entry fires an op the server cancelled).
  - (e) **the round-1 regression (uniformity under partial subscription)**:
    a server world W carrying live power topology; a client deliberately
    NOT subscribed to W; `AddWorldSegment(W)` → assert the unsubscribed
    client installed the shell identically (its `world_for_segment` knows
    the new segment; a subsequent universe-tier mint agrees with the
    server's). This reconstructs the exact scenario the round-1 BLOCKING
    found (the old populated-payload design diverged here because the
    client's skeletal W has an empty power graph) and pins the D3
    uniformity rule.
- Docs: audit table rows (Worlds lifecycle → ✅ both directions; Segment
  lifecycle → ✅) + landed-ops section entry; `networking.md` op-variant
  lists; `server-roadmap.md` §6.4 remaining-slices line + §9 rows (#144
  close, #137-umbrella trigger note); `WorldId` rustdoc (D6);
  `multiplayer.md` if it enumerates op families; fix the stale
  `handle_universe_context_inner` doc-comment
  (`factory-client/src/lib.rs:3405-3409` names a field `UniverseContext`
  doesn't have — drive-by, one line).
- Close-out (Fable, not the executor): prune this plan, distill into
  `universe-mutation-audit.md` + `server-roadmap.md`, tick #144 off #138,
  close #144 (and confirm #140 stays closed-as-folded).

#### P2 as-built notes (landed 2026-07-07 — decisions + one divergence)

Full gate green: fmt, clippy (all-features + no-default-features), doc
(intra-doc links), nextest sanity-check (**2823**, +9 from P1's 2814) +
`--all-features` (**2852**, wake-trace parity oracle — goldens
byte-identical) + doctests, plus `factory-server --no-default-features`
check + `factory-core --no-default-features` (1510). `PROTOCOL_VERSION`
untouched (52 from P1); SAVE 41 / SPATIAL 40 untouched. No production-code
changes in P2 — tests + docs only (the P1 mechanism was complete).

- **DIVERGENCE (raise for review) — the `force_full_resync` straddle
  trigger.** The (f) tests need the real client in AwaitingResync so the
  straddling op buffers, but the `tests/` crate sees only the **public**
  `NetworkedClient` API (the P1 client unit tests poke `pub(crate)`
  `sim_state` directly; an integration test cannot). So the straddle tests
  open the window via the **documented checksum-mismatch full-resync
  trigger** — a `force_full_resync` helper feeds a `ReceiveTick` carrying a
  deliberately-wrong `world_checksums` entry for the (storage-only, so
  hash-stable) subscribed world, and asserts the client emitted a full
  `RequestResync`. The resync itself is benign (world A re-installs
  identical). The server side is advanced with `force_tick` (no client
  acks) to apply the straddling op *ahead* of the client without ticking
  it, so the client keeps the ghost / never drains its retained entry. This
  is a test-harness mechanism, not a design change; the exercised seam
  (context-omits-removed-world + 2N replay ⊗ client D9/D10) is the real one.
- **Test inventory: 9 integration tests** (plan (a)–(f), with (d) split
  into (d)/(d′) and (f) into f1/f2/f3). All in
  `mod multi_world_state_hash_tests` (reusing `build_three_world_universe`
  / `dispatch`; a local `build_two_world_universe` + `drive_ticks_dispatch`
  / `drive_to_apply` / `force_full_resync` helpers added):
  `add_world_and_segment_topology_expansion_end_to_end` (a),
  `late_joiner_applies_in_flight_world_ops_via_replay` (b),
  `unsubscribed_client_uniform_apply_and_replace_reinstall` (c),
  `world_id_reuse_latest_binding_d6` (d),
  `add_world_segment_noops_into_removed_world_on_client` (d′),
  `add_world_segment_uniform_under_partial_subscription_e` (e),
  `full_resync_straddle_drops_ghost_world_d9` (f1),
  `full_resync_straddle_clears_retained_add_world_d10` (f2),
  `full_resync_straddle_clears_cancelled_retained_add_world_d10` (f3).
- **f1 tests D9; f2 + f3 test D10.** The plan's (f) prose folds the ghost
  (D9) and phantom (D10) cases together; as built, (f1) is the buffered
  RemoveWorld → D9-context-drop case, (f2) the retained applied-AddWorld →
  D10-clear case, (f3) the round-4b cancel-leak. **Non-vacuity was verified
  by hand** (recorded in each test's rustdoc): neuter the D9 remove-absent
  loop → f1 fails (ghost survives → count divergence); neuter the D10
  `ResyncComplete { Full }` `scheduled_universe_mutations.clear()` → f2 + f3
  fail (retained AddWorld refires → phantom world). Confirmed and restored.
- **(d′) vs the P1 server-unit test.** The apply-time no-op-into-a-removed-
  world is already pinned by the P1 `add_world_segment_apply_noops_when_
  world_removed_in_window`; (d′) adds the **real-client parity leg** (the
  client no-ops identically under uniform apply, D4) — kept as a distinct
  compact test rather than duplicated.
- **(a) client-origin mutation needs an ack-to-clear-resync.** A mid-session
  subscribe drives a subscribe-driven resync that leaves the *server-side*
  client `AwaitingResync`; a client-origin `ClientMutation` submitted before
  acking the resync tick is rejected `AwaitingResync`. The test acks the
  resync tick first (same pattern as the `join_client_via_snapshot` helper)
  — then the client-origin op on the new segment is accepted, proving
  ownership.
- **Stale doc-comment fix (drive-by).** The plan's target
  (`handle_universe_context_inner`'s doc naming a field `UniverseContext`
  lacks) resolved to an **orphaned + stale** doc block — the "Free-fn body
  for `ClientInput::ReceiveUniverseContext`" comment describing
  `context.assigned_worlds` / `context.last_drone_apply_tick` (both live on
  the `SpatialUniverseContext` sibling, not the core context), stranded
  above `is_bufferable_during_resync` after P1's refactor. Deleted it — the
  real handler (now at `lib.rs:4106`) already carries a correct in-body
  explanation.
- **Docs updated:** `universe-mutation-audit.md` (Worlds row → ✅ both
  directions, Segment row → ✅ payload-free, new "World/segment lifecycle
  ops — ✅ landed (#144)" section, config-section parenthetical);
  `server-roadmap.md` (§6.4 heading + op-variant list + remaining-slices
  lines + §9 landed entry + table row + the `world_generations` sharpened
  D6 trigger); `networking.md` + `multiplayer.md` op-variant lists;
  `WorldId` rustdoc (two leaf consumers + the sharpened trigger, D6).

## 6. Versions / parity / gates

- **PROTOCOL 51→52** (two new `UniverseOp` variants + new `ScheduleError`
  variants = wire break). Re-read `PROTOCOL_VERSION` at session start —
  whichever workstream lands second takes the next number.
- **SAVE / SPATIAL untouched**: no snapshot-shape change (`worlds`,
  `segments`, `segment_to_world`, `next_segment` already ride
  `UniverseSnapshot`/`UniverseContext`; `Segment` itself is unchanged).
  `ScheduledApplyHook` gains a defaulted method — trait-shape only, no
  serialized state.
- Parity goldens expected **byte-identical**. Caveat (round-3 NIT): "no
  existing code path changes behavior" holds for the tick/wake paths the
  goldens exercise, but D9/D10 **deliberately** change two existing resync
  seams (`apply_universe_context` remove-absent semantics; the
  `ResyncComplete { Full }` retained-queue filter) — `universe_context.rs`
  and any resync-drain tests update to the new semantics per the
  breaking-changes policy; don't misread those deltas as regressions. New
  op arms fire only on new-op traffic no golden contains. Run the
  wake-trace-gated oracle explicitly: `cargo nextest run --all-features`
  in addition to the sanity-check gate.
- Full pre-commit gate per phase: fmt, clippy (all-features +
  no-features), doc, nextest sanity-check.

## 7. Executor pitfalls

- **Ground before editing** (anchors rot): `grep -n "non_exhaustive" -A3
  crates/factory-protocol/src/mutation.rs`; `grep -rn "UniverseOp::"
  --include=*.rs crates/ | grep -v test` (wildcard-arm sweep — the
  `#[non_exhaustive]` enum means non-defining crates may have `_` arms that
  silently swallow the new variants; the shared apply body must stay the
  ONLY behavior site); `grep -n "fn schedule_server_universe_mutation" -A30
  crates/factory-server/src/lib.rs`; `grep -n "trait ScheduledApplyHook"
  -A40 crates/factory-composition/src/lib.rs`.
- **Don't reorder the apply arm's steps**: validate world-exists →
  construct the empty shell → `add_segment` → `on_segment_added(id)` — the
  hook needs the post-registration id (the placeholder-id
  `RequestId`-collision note on `ListenHost::add_segment`, §2).
- **D9 pairing must not re-drop core** (Codex round-3 note):
  `SpatialSim::remove_world_cache(universe, world_id)` *owns* the core drop
  today (it wraps `Universe::remove_world_cache`). The D9 flow inverts
  that — core's context apply already removed the world and returned the
  `RemovedWorldCache` — so the client pairing consumes the returned cache
  (an addon-side scrub over its `segments` list), never the wrapper.
- **The cursor-increment-before-insert wart**: `add_segment` bumps
  `next_segment` *before* `insert_segment_internal` can still `Err`
  (:812-814) — with the empty shell no divergent-Err path is reachable
  (world-exists is pre-checked; cap-gate precedes the mint; the remaining
  gates are vacuous on an empty segment), but any future `Err` path added
  after the increment would advance the cursor on a peer that installed
  nothing. Keep the D3 uniformity rule in view if `add_segment` grows
  gates.
- **Schedule-order realism in tests**: handles are minted monotonically at
  schedule time — a test cannot make a later-scheduled op apply earlier
  within a tick bucket. Raced-window tests sequence by scheduling order
  (see P1's reworked no-op test).
- **Don't touch the floor machinery** or the subscription filters — the
  universe lane is unfiltered by design; do not "fix" that while adding the
  broadcast.
- The client applies universe ops **first** in the per-tick order — a
  same-tick segment op citing a just-minted segment would work locally but
  is NOT a supported contract (D2: server-side projected-state validation
  runs at request time); don't bless same-tick citation in a test.

## 8. Locked defaults (presented as decided)

- Payload-free `AddWorldSegment`; the apply arm constructs the empty shell;
  content rides the segment tier (D1, round-1 revision).
- Deterministic mints, read-after-apply, no `UniverseIdMappings` (D2).
- Two-layer validation; apply paths read only universe-universal state —
  the uniformity rule (D3).
- Uniform unconditional apply on every peer; unsubscribed staleness is the
  documented `RemoveWorld`-class limitation (D4).
- Silent deterministic no-op + warn; no rejection wire family (D5).
- `world_generations` deferred; trigger = first cross-batch or
  client-origin world ref (D6).
- One `on_segment_added` hook, eager seed, reconcile as net; no
  `on_world_added` (D7).
- Existing forwarder for mid-session listen-host use; no auto-subscribe;
  boot-fixture rustdoc sweep (D8).
- Full-resync context apply reconciles the world set (remove-absent +
  paired client scrub); the resync-drain discard rationale becomes
  universally true (D9, round-2 revision).
- Full-resync complete **clears** the retained universe queue and rebuilds
  it from the 2N replay — REPLACE posture for the pending set, closing
  both the refire and the cancel-leak ingresses (D10, round-3 + round-4b
  revisions). Full-only (required, not chosen). Other tiers' queues keep
  the warn-documented contract; their wart is filed.

## 9. Forward work (file at landing, only if warranted)

- `RemoveSegment` wire op — when a mid-session segment-teardown consumer
  appears (would also force the segment-id-reuse question; today's cursor
  never reuses).
- `world_generations` + `ValidatedWorldRef` — on the D6 trigger.
- Mid-session world-*metadata* mutation (`SetWorldCoords` etc.) — no
  mutator exists today; a consumer brings its own design.
- Populated segment payloads (with or without banks) — the round-1 finding
  is the design constraint: a payload citing power nodes (or any per-world
  content state) needs a resolution scheme that is uniform on skeletal
  mirrors, and banks additionally need the paired spatial-commit path on
  the wire; consumer-gated.
- `ScheduledApplyHook::on_world_added` — trigger: the first spatial-side
  *derived* per-world state (e.g. a world-distance cache for cross-world
  flight scheduling). Until then the op-installed core `World.geometry` is
  the single source of world position (D7).
- **File at landing** (round-3 internal FUTURE): the pre-existing
  range-drain refire wart for the *other* scheduled tiers' retained queues
  at the full-resync seam (e.g. a stale segment-tier value op refiring
  post-install) — today inside the drain-warn's documented, hash-covered
  heal contract (`mutation_pump.rs:131-137`), so it predates and survives
  #144; D10's predicate is the template if/when it's closed.

## 10. Design-review mandate (as run)

Deferral list injected verbatim: §3's bullets + §9. Phase constraints: "no
new hook methods beyond `on_segment_added`; no subscription-model changes;
no save-shape changes; PROTOCOL +1 only." BLOCKING bar: the design as
locked fails lockstep determinism, desyncs a subscribed client, or cannot
express the stated mid-session topology expansion — not "could be more
general" (no `RemoveSegment`, no generation sidecar, no auto-subscribe, no
segment payload are all *decided*). Prompts: `.tmp/design-review-prompt.txt` (+ `-round2-` … `-round5-`
siblings); reviewers: Codex (`gpt-5.5`, high effort, read-only) + one
internal Claude constrained pass, corroborated at merge. Outcome: **three
BLOCKING classes found, each verified against source before folding, each
fixed as a design revision** — (1) populated payload → payload-free D1 +
the D3 uniformity rule; (2) full-resync ghost worlds → D9 world-set
reconcile; (3) retained-queue refire + cancel leak → D10 clear-and-rebuild
— plus the D4 claims-precision rewrite (corroborated by both reviewers
independently), the D6 FIFO-wording fix, the §7 wrapper-ownership and
cursor-wart pitfalls, and two round-5 pinning NITs. Final round: **GO from
both reviewers, no open findings.** Full narrative in the header's review
history; the user decides implementation GO (reviewers inform, never
gate).
