# Compiled mode v1: PoC → production (#217) — implementation design

**Status: design LOCKED (user, 2026-07-05); constrained design review DONE
2026-07-05 — GO from both reviewers. P1 LANDED 2026-07-05 (see §11 for the
as-built notes + decisions). P2 LANDED 2026-07-05 (see §12). P3 LANDED
2026-07-06 (see §13). P4 LANDED 2026-07-06 (SAVE 40→41 / PROTOCOL 47→48; see
§14). READY FOR P5 (docs).**
Tracking issue:
[#217](https://github.com/richkcho/factory-lib/issues/217). **Review history
(per `docs/claude/design-review.md`): Codex 2 rounds** (r1 NO-GO: 2 BLOCKING —
the §5.2 balance-domain/D3 contradiction + the attach/detach power-topology
hole; both fixed, r2 GO, fixes verified no-new-flaws) **+ internal Claude
constrained pass GO** (3 SHOULD folded: StorageOverflow mid-apply
double-tick hazard, late-join unilateral-decompile divergence, all-site
observability; 1 NIT accepted; 1 FUTURE recorded as the §9 horizon-v2
precondition). All five findings are folded in place, marked "review r1
fix". Cite anchors are function names first, line numbers second (2026-07-05
HEAD `63ed7f7`) — re-anchor by name if lines drift.

## 1. Problem statement + consumer

Compiled mode (a segment whose flow is closed and balanced skips per-tick
execution of its intermediate layer — **both factories and belts** — and steps
only boundary factories) landed as a PoC (2025-12-28, rebuilt 2026-01-05, last
substantive change `0ba9fc0` 2026-04-30) and has been passively carried through
every refactor since. It is **test-only**: no facade, wire op, or server code
calls `Segment::compile`. A 2026-07-05 investigation (4-agent fan-out,
load-bearing claims re-verified in code) found the conservation guarantee has
real holes, the lockstep/persistence story is absent, and the design doc
(`docs/claude/compiled-mode.md`) has drifted from the code.

**The consumer** is the player, via the embedder UI: *user-initiated* compile
of a segment they consider finished, for perf on deep factories. The perf case
(user ruling 2026-07-05: no benchmark gate) is that interpreted mode's
sleep/wake already skips mid-cycle factories but **flowing belts run every
tick**; a deep chain's belt+intermediate layer is the dominant per-tick cost,
and compiled mode eliminates it wholesale.

## 2. Decisions of record (user, 2026-07-05)

- **D1 — No benchmark gate.** Perf rationale stands on skipping the whole
  intermediate layer (factories *and* belts) on deep chains.
- **D2 — User-initiated, one-shot compile.** The player triggers compile via a
  lockstep wire op; the library validates (reject with typed errors) and
  decompiles when invariants fail at runtime. Any decompile turns the mode off
  until the player re-compiles. No auto-compile / no sticky-intent flag in v1
  (parked, §9).
- **D3 — Storage-fed external inputs are in scope via a depletion horizon.**
  Do NOT model storages as rate sources in the flow graph. Instead maintain
  "ticks till depletion" per compiled segment, updated whenever referenced
  storage contents change, as the scheduled forced-decompile signal. Start
  simple; smarter maintenance is LATER (§9).
- **D4 — Power: keep the single-network rule; frozen demand is accepted.**
  All powered factories in the segment on one `PowerNetworkId` (existing rule
  5). A compiled segment's factory demand stays pinned at compile-instant
  accumulator values; this is documented as contract, not fixed (§5.6). No
  network-isolation requirement.
- **D5 — Decompile-hook exemption is exactly** `{StoragePull,
  StoragePushStacks, DrainPowerBuffer}` (the queued Immediate-lane ops
  out-of-band consumers use). Everything else stays coarse.
- **D6 — Compiled state persists.** `CompiledSegmentState` rides the save blob
  and the welcome/resync snapshot (un-Skip + rkyv derives; SAVE/PROTOCOL
  bumps). Decompile-on-save rejected: it does not compose with late-join
  resync (the server cannot decompile live state because a client connected,
  and sending "not compiled" bytes while running compiled is an immediate
  hash divergence).
- **D7 — This plan includes the `docs/claude/compiled-mode.md` rewrite** (§6)
  as a deliverable; the current doc has factual drift.

## 3. Current-state findings (ground truth for implementers)

Verified 2026-07-05; all in `crates/factory-core` unless noted.

| # | Finding | Anchor |
|---|---|---|
| F1 | Validator is deficit-only: surplus passes (`can_satisfy` is `>=`; only `ProductionDeficit` is emitted) | `ThroughputRate::can_satisfy` validation.rs:57-66; `validate_production_balance` :992 |
| F2 | Fan-out over-count: `trace_upstream_production` sums full upstream rate per consumer, no split attribution → under-supplied compiled exits mint items | validation.rs:1035-1062 |
| F3 | `DecompileReason::StorageOverflow` is dead: apply-pass push failure is only `debug_assert!` (release: items destroyed) | `run_compiled` apply pass, segment.rs:1883-1884 |
| F4 | Completer predicate `remaining <= 1` conflates completes-this-tick with idle-at-R=0 and ignores `emission_pending` → possible phantom emit on first compiled tick | segment.rs:1862 vs `batch_exec.rs` emission_pending handling ~:1170-1264 |
| F5 | Research from a *frozen intermediate* silently stops accruing; executed factories accrue correctly | segment.rs:1904-1911 |
| F6 | Frozen power demand: `run_compiled` never calls `report_consumer_online/offline`; network demand pinned at compile-instant accumulators. Correct at steady state; diverges from interpreted off steady state on shared networks | network.rs online_consumption; batch_exec.rs:1002-1048 |
| F7 | Storage-fed inputs are unreachable through validation: storages carry no production rate → `ProductionDeficit`; the rule-1 drain machinery + `SourceInputDepleted` are effectively dead code | `FlowGraph::build` validation.rs:813-844 |
| F8 | Cross-segment connection buffers are not modeled: dangling edges skipped from the flow graph; outbound cross-segment flow can compile-and-freeze (downstream starves) | validation.rs:852-854, 1342/1364 |
| F9 | Decompile hook is coarse: any non-empty queued batch decompiles — including the non-structural Immediate-lane ops (dimensional, combat, construction pickups), so any active out-of-band endpoint thrashes compiled mode; the in-place "immediate methods" exemption does NOT cover them | `commit_inner` mutation.rs:3062-3085; enqueues :4067/:4779/:4858 |
| F10 | Wave-head substrate apply is compiled-agnostic and safe: `apply_due_port_effects` → power cache → `fill_power_buffers` all run **before** the compiled/interpreted dispatch, and `run_compiled`/`CompiledSegmentState` never read slot banks or power buffers | `prepare_and_run_segment` orchestrator.rs:2697-2732 |
| F11 | `compiled_state` is `#[rkyv(with = Skip)]` + excluded from `PartialEq`/hash, but the SoA it freezes (belts, intermediate phases) IS hashed → peers disagreeing on compile status desync; save silently drops the mode and restore bypasses `decompile()`'s wake-fixup pass | segment.rs:598, :716; decompile wake pass segment.rs:1526-1560 |
| F12 | Power-topology ops never reach the segment decompile hook → stale `power_network_id` after a split/merge; `AttachToPowerNode`/`DetachFromPower` change a factory's membership without any segment mutation at all | power_wire_ops.rs:148/154; power_wire_apply.rs:334/343 (no decompile path) |
| F13 | Tests never exercise a frozen intermediate factory (all topologies are 1-2 executed factories); the "equivalence" test asserts tick counters only | tests/execution/compiled_mode.rs |
| F14 | Doc drift: "restored from snapshot" is fiction (freeze-in-place + wake), `factory_phases` field doesn't exist, rule 9 says "station-slot" (pre-#212), StorageOverflow trigger row describes behavior the code doesn't have | docs/claude/compiled-mode.md:139/143/175/71/126 |

History: #59 (closed) replaced compiled brownout *scaling* with
decompile-on-any-brownout; #74 (closed) added the mutation decompile hook;
#99 (open) defers the external-I/O SoA flatten until a profile flags it;
#210 S5 names compiled-factory-as-segment as a strategy fork.

## 4. Non-goals (v1)

Auto-compile / recompile heuristics (D2); fluid segments; slot-bank(`Port`)-fed
executed factories; cross-segment compiled flow (rejected instead, §5.2);
adaptive-routing-aware validation (§5.2 is conservative); output-fill horizon
(§5.3 is inputs-only unless trivially symmetric); #99 SoA flatten (unchanged,
profile-gated); changing the compiled *unit* (segment stays the unit; the #210
S5 fork is untouched).

## 5. Design

### 5.1 Wire op + facade (the lockstep trigger)

**Why this dissolves the determinism problem:** the *trigger* rides the wire
as a normal segment-tier queued op, so both peers compile at the same apply
tick; every *decompile* trigger is already deterministic sim-internal logic
(`run_compiled` pre-checks, the `commit_inner` hook), so peers decompile
identically with zero extra messages.

- New `SegmentOp::CompileSegment` and `SegmentOp::DecompileSegment` (the
  latter → `DecompileReason::UserRequested`). **Scheduled lane** (standard
  `segment_batch_floor`), not `Immediate`: compile is not best-effort
  consumption (the out-of-band-consumers.md §3.1 checklist does not apply) and
  it must order cleanly against structural mutations. PROTOCOL bump.
- **Apply ordering: compile applies strictly last in its batch.** The coarse
  decompile hook fires once *before* a batch applies (mutation.rs:3083); a
  compile op applying mid-batch would leave a stale compile against
  ops applied after it. `commit_inner` already routes through
  `categorize_operations` (mutation.rs:3087) — add a trailing compile
  category. A batch that mutates-then-compiles therefore compiles against
  post-mutation topology, which is the intuitive semantics.
- **Apply-time validation, typed per-op failure.** On apply, run the
  eligibility validators against post-batch state; on failure the op fails
  per-op (#211 pattern) via `operation_failures` /
  `OperationFailureInfo.detail` with a new `MutationError::CompileRejected`
  carrying a compact mirror enum of `ValidationError` kinds (first error +
  count; ruling R2, §10) — the full heavy payload stays off the wire; the
  client already has `can_compile` for detail (next bullet).
- **`can_compile` as a read-only pre-submit validator** on the client facade
  (`WorldRef`-level), same philosophy as the reconfiguration accept-gate:
  preview/detail is a client-side concern; the wire carries the decision.
- **No accept-gate/conflict-matrix integration.** Compile is non-destructive;
  a later mutating batch simply decompiles (one-shot D2). Last-write-wins is
  the intended multiplayer semantics.
- **Decompile observability (no wire): a PUSHED client event (P2
  clarification, user-ratified 2026-07-05).** Both peers compute every
  decompile identically in their own core, so nothing rides the wire. The
  core→client transport stays the per-tick output path (segments drain their
  decompile log post-run, same pattern as `satisfaction_changed`); the
  client-facing edge is a pushed `ClientOutput::SegmentDecompiled { segment,
  reason }` returned from `tick_sim` — the `CargoDropped` precedent covers
  the **networked arm only**. **Listen-host arm: YES, both arms
  (user-ratified 2026-07-05)** — a NEW `LocalClientEvent::SegmentDecompiled`
  variant, drained from the shared universe's segment decompile logs in
  `tick_sim_inner`. This deliberately diverges from the (networked-only)
  ambient observational family: `SegmentDecompiled` is not ambient telemetry
  but the **delayed lifecycle completion of a user-initiated op** — the D2
  one-shot feedback loop (compile → learn it reverted → re-compile) must
  reach the player in single-player mode too, where compile
  acceptance/rejection is already visible via op results. The pre-existing
  family-wide listen-host gap (CargoDropped etc.) is filed as #223, not
  folded here. Rationale over a polled `ClientServices` getter: a decompile
  is an edge-triggered occurrence with a reason payload, not state — the
  state ("compiled?") is already readable from the segment, and
  event-for-transition / getter-for-state is the clean split; a polled
  event-vec is neither, with drain-ownership ambiguity for usually-empty
  reads. Fed from **every decompile site** (review r1 fix — a
  post-run compiled-status diff would lose the reason): the `commit_inner`
  coarse hook (mutation-triggered, the most common), `run_compiled`'s runtime
  triggers, and the §5.2 power-topology hook. Accepted cosmetic quirk: a
  mutate+compile batch on an already-compiled segment surfaces a
  decompile→recompile pair within one tick. Compile success is observable via
  the op result; rejection via the per-op failure.

### 5.2 Validator hardening (conservation becomes real)

The throughput validator is load-bearing for conservation; v1 closes F1/F2 by
being **conservative — reject anything the runtime cannot model**, matching
D2's validate-and-decompile philosophy. New `ValidationError` variants as
needed.

- **Per-item, per-flow-component exact balance over INTERNAL flow (fixes F1;
  review r1 fix).** The balance domain is the intra-segment flow graph only:
  a factory's externally-attributed I/O (declared `ExternalInput` drains /
  `ExternalOutput` pushes) is excluded from the equation — an external drain
  is not internal consumption and an external push is not internal
  production (those flows are owned by the drain/push machinery, the §5.3
  horizon, and the runtime pre-checks). For every item type, partition the
  internal flow graph into connected components; within each: internal
  production rate == internal consumption rate (rational equality via
  cross-multiplication; `ThroughputRate` both-ways `can_satisfy`). Surplus
  now rejects (`ProductionSurplus`) — compiled mode has no back-pressure, so
  imbalance in either direction drifts. Per-component, not segment-wide: two
  disjoint sub-flows of the same item can hide a surplus in one against a
  deficit in the other. (A storage→factory→storage pure converter has empty
  internal flow for its item — trivially balanced, externally owned; without
  the internal-flow scoping, exact balance would reject every storage-fed
  component as 0-production and contradict D3.)
- **Executed-set completion (P1 clarification, user-ratified 2026-07-05).**
  `executed = sources ∪ dests ∪ generators ∪ {factories with ≥1 storage
  edge}` — a superset of the existing classification, not a redefinition.
  Required by the internal-flow balance model above: external attribution
  and the rule-1/rule-2 drain/push machinery exist only for executed
  factories, so a storage-touching factory left frozen would make a deep
  chain ending in factory→storage compile into a no-op (its push never
  happens — a conservation break). The pure-converter example above and the
  T1 deep-chain topology both presuppose this. Safety: the rule-9 per-side
  homogeneity check (`MixedExternalInternalIO`) applies to the enlarged set
  unchanged and rejects the ambiguous shapes (e.g. one output slot feeding
  both a storage and a downstream factory); the clean shapes classify as
  source-shaped (storage-in/internal-out), exit-shaped
  (internal-in/storage-out), or pure converter (storage both sides). The
  readiness guard covers the enlarged set; the research guard keeps applying
  to frozen intermediates only (a storage-touching research contributor is
  executed and accrues correctly).
- **Fan-out attribution is demand-driven (fixes F2; ruling R1, §10).**
  Round-robin routers skip blocked outputs, so under sustained flow a split
  self-balances to downstream demand — produce 3 feeding consume 1 + consume 2
  is legal and must validate. Replace the per-consumer upstream-production
  sum with demand propagation: assign each edge the sum of consumption rates
  downstream of it, then check (a) the per-component balance above and
  (b) every belt/router on the path sustains its assigned flow (the existing
  capacity checks, run against attributed flow rather than raw belt speed).
  At fan-in the demand-sum over-estimates a single edge's true share —
  conservative-safe (may demand a faster belt than strictly needed).
  *Implementer verify:* whether non-round-robin router modes exist today; if
  so they reject compile (`UnsupportedRouterMode`) — priority routers are a
  parked follow-up (§9).
- **Readiness extends to all factories (hardens F4/F6).** Today
  `validate_factory_readiness` checks executed factories only
  (validation.rs:1506-1553). Extend to intermediates: every factory must be in
  a clean steady state at compile — mid-cycle or cleanly startable, and
  power-online. This (a) makes the frozen demand of D4 accurate (the pinned
  accumulator values equal true steady-state demand), and (b) closes the F4
  phantom-emit edge: reject compile while any executed factory sits at
  `remaining == 0` or has `emission_pending` set. *Implementer verify:* the
  precise R=0/`emission_pending` semantics in `batch_exec.rs:1170-1264` before
  fixing predicate vs eligibility; eligibility-side rejection is the default.
- **Research guard (fixes F5).** Reject compile if any *intermediate* factory
  has non-empty `research_contributions`
  (`ResearchIntermediateInCompiledSegment`). Executed factories already accrue
  correctly (segment.rs:1904-1911).
- **Cross-segment guard (fixes F8).** Reject compile if the segment has any
  connection buffer whose peer endpoint is remote
  (`CrossSegmentFlowInCompiledSegment`), both directions — inbound already
  self-rejects via deficit; make it explicit so outbound can never
  compile-and-freeze.
- **Storage-fed inputs become legal (fixes F7, per D3).** Lift the
  `ProductionDeficit` rejection for a consumer slot whose feed is a declared
  `ExternalInput` storage — the drain machinery + runtime pre-checks + the
  §5.3 horizon own that flow now (consistent with the internal-flow balance
  domain above: the externally-fed slot's demand is excluded from the
  component equation). The storage is a finite reservoir, not a rate source;
  validation checks only that the drain is *attributable* (existing
  `AmbiguousExternalIO`/`MixedExternalInternalIO` rules unchanged).
- **StorageOverflow resurrection (fixes F3; review r1 fix for the mid-apply
  hazard).** The overflow fires *mid-apply* — after `run_compiled` has
  already advanced `current_tick` (segment.rs:1854) and applied earlier
  completers — so it must NOT reuse the pre-apply `Err` path: the `run()`
  handler (segment.rs:1637-1642) responds to `Err` with `decompile()` +
  `run_interpreted()`, which would advance the tick a second time and
  re-apply the wave. Instead: push what fits, land the overflow remainder in
  the completing factory's own (frozen) output buffer, **complete the
  compiled tick**, then decompile at the end of the run *without* re-running
  interpreted (a post-apply decompile status distinct from the pre-apply
  `Err`s; interpreted execution resumes next tick and drains the unfrozen
  buffer). The pre-apply runtime triggers (NoPower / SourceInputDepleted /
  ExitOutputBlocked / ResearchCapped) keep the existing same-tick `Err` →
  `run_interpreted` path — they fail in the plan pass, before anything
  mutates. The `debug_assert` stays as a sanity-check diagnostic. Exact
  conservation, no lost items, no tick skew.
- **Power-topology hook (fixes F12; review r1 fix).** The trigger is any
  applied power-topology op that changes the **network membership of any
  entity in a compiled segment** — `PowerTopologyOp::AttachToPowerNode` /
  `DetachFromPower` on an entity inside the segment (applied by
  `power_wire_apply.rs` without touching segment `commit_inner`, so the
  coarse hook never fires for them) as well as split/merge/re-key of the
  segment's `power_network_id` (both pre-images on a merge). Hook site: the
  power-wire apply path resolves the affected entity's segment and decompiles
  it if compiled. Coarse on purpose — compiled segments are rare, correctness
  is cheap. New `DecompileReason::PowerTopologyChanged` (or reuse
  `TopologyChanged`; implementer's call, prefer the distinct reason for UI).

### 5.3 Depletion horizon (D3)

Per compiled segment, a scheduled forced-decompile signal for finite external
inputs:

- **State:** a non-serialized sidecar on `Segment` beside `compiled_state`
  (e.g. `compiled_depletion_check_at: Ticks`; `TICK_NEVER` when no external
  inputs) — NOT a field of the persisted `CompiledSegmentState` (ruling R4,
  §10). Pure derived data: fully recomputable from storage contents +
  `ExternalInput` attribution + cycle phases, so it is recomputed at compile
  and at restore rather than serialized.
- **Computation:** for each `ExternalInput` (storage, item, qty per cycle,
  cycle period, phase): `cycles_available = contents / qty` (integer); the
  horizon is the drain boundary of cycle `cycles_available + 1`. Segment
  horizon = min over inputs. Exact integer math at cycle boundaries —
  deterministic on both peers by construction.
- **Update points:** on compile; after each completer's drain in the apply
  pass (only the storages touched); and from a `poke_compiled_horizon(storage)`
  hook **colocated with the existing `mark_storage_dirty` sites** — the set of
  seams that mutate a storage is exactly the set that already dirty-marks it
  (the D5-exempted queued ops, the in-place immediate methods, and any future
  depositor inherit the poke for free).
- **Semantics (v1):** the horizon *schedules* the earliest possible
  `SourceInputDepleted`; when `current_tick` reaches it, `run_compiled`
  re-evaluates (the existing per-completer pre-checks remain the
  **authoritative conservation backstop** — the horizon is a scheduling/UX
  layer, not a correctness dependency). It is also surfaceable to the player
  ("compiled, projected stable until tick T").
- **LATER (parked, §9):** output-fill (ticks-till-full) symmetry; letting the
  horizon subsume the per-completer pre-checks (skip checks until horizon);
  smarter incremental maintenance.

### 5.4 Decompile-hook narrowing (D5)

`commit_inner`'s hook (mutation.rs:3083) skips decompile when the batch
consists **exclusively** of `PendingOperation::{StoragePull, StoragePushStacks,
DrainPowerBuffer}`. Soundness is the same argument the in-place exemption
comment already makes (mutation.rs:3071-3082): `run_compiled` reads storages
fresh each tick with runtime pre-checks (depletion/overflow decompile with the
right reason), and `DrainPowerBuffer` targets state compiled execution never
reads (F10). The exempted storage ops must poke the §5.3 horizon (colocation
makes this automatic). Any mixed batch (exempt + anything else) decompiles —
membership check, no per-op cleverness. This is what stops dimensional
storage, combat, and construction pickups from thrashing compiled segments
(F9).

### 5.5 Persistence + resync (D6)

- rkyv derives on `CompiledSegmentState` / `ExternalInput` / `ExternalOutput`;
  remove the `Skip` on `Segment::compiled_state` (segment.rs:598). **SAVE
  bump**; the welcome/full-resync snapshot shares the segment serialization,
  so **PROTOCOL bump** rides along (bumps are not a design constraint — no
  external consumers for now; ruling R3, §10). *Implementer verify:* the
  resync path actually reuses `Segment` rkyv (expected — `state_hash` already
  hashes `rkyv::to_bytes(core.snapshot())`); if any projection re-encodes
  segments, sweep it — a sweep-completeness check, not bump avoidance.
- The maps inside (`BTreeMap<FactoryId, Vec<_>>`) serialize as-is; the #99
  SoA flatten stays independent and profile-gated (doing it first would avoid
  one layout churn, but is NOT a dependency).
- **Include `compiled_state` in `Segment::PartialEq`** (drop the :716 skip):
  with a replicated trigger, peers must agree on it, and the parity oracle
  should say so.
- **Restore/late-join: trust the serialized `compiled_state` (review r1
  fix).** No unilateral re-validate-and-decompile: a late-joiner decompiling
  while the live server stays compiled is itself an instant hash divergence.
  The real safety argument is **eligibility invariance under compiled
  execution** — every invalidating change decompiles at its source (the
  coarse hook, the runtime pre-checks, the power-topology hook), so a
  serialized compiled segment is eligible by construction. Deserialize
  compiled, recompute the §5.3 horizon, and debug-assert eligibility under
  `sanity-check` only; a genuine eligibility violation on restore is
  corruption → hard-fail the load/resync, never silently decompile one peer.
  This also retires the F11 wake-fixup hazard — a restored compiled segment
  keeps its frozen wake state exactly like a live one, and any future
  decompile runs the full wake pass.
- **Parity goldens:** SAVE/PROTOCOL bumps regenerate per policy (verify with
  parity, never predict layout). Add **one compiled-segment scenario to the
  parity matrix** — compile via the wire op mid-scenario, save/restore, run
  on — so byte-identity of the whole feature is oracle-enforced from P4 on.

### 5.6 Frozen power demand — contract (D4)

Documented semantics, not a bug: while compiled, the segment's factory power
demand (and non-cyclic generator production) stays pinned at compile-instant
accumulator values; segment power buffers keep charging live at the wave head
(F10); cyclic/environmental generation keeps modulating. With §5.2's
readiness-extension, the pinned values equal steady-state demand, so
shared-network satisfaction matches interpreted execution at steady state and
diverges only transiently around compile boundaries. Deterministic on both
peers (identical frozen values). The compiled-mode.md rewrite (§6) states
this as the power contract.

*Post-landing review note (2026-07-06):* P1 as-built had silently dropped the
locked power-online clause, which made the equality claim above false for an
idle-at-compile consumer intermediate (its demand pinned OUT of the
accumulators for the whole compiled window). Restored post-review:
`ValidationError::FactoryOffline` — every power-consuming factory must be
online (cycling) at compile; `CompileRejectionKind::FactoryOffline` appended
(PROTOCOL 48→49). The contract as written now holds as-built.

## 6. Architecture-doc rewrite (`docs/claude/compiled-mode.md`) — deliverable

Rewrite, not patch (D7). Corrections (F14): freeze-in-place + wake-on-decompile
replaces every "restored from snapshot" claim; drop `factory_phases`; rule 9
vocabulary → `Port`; the trigger table matches the as-built reasons (including
resurrected `StorageOverflow` and `PowerTopologyChanged`). New sections:

- **Lifecycle** — user-initiated one-shot compile: wire op → apply-last-in-
  batch → typed rejection; decompile taxonomy + per-tick observability; the
  depletion horizon.
- **Addon interaction contract** — the wave-head ordering (F10): substrate
  effects + buffer charging are compiled-agnostic; compiled execution never
  reads slot banks/buffers; the D5 exemption set and why it is sound; a
  construction build decompiles (real topology change).
- **Power contract** — §5.6 verbatim intent.
- **Lockstep + persistence contract** — replicated trigger, deterministic
  decompiles, compiled_state in save/resync/hash/PartialEq, restore
  revalidation.
- Maintenance clause naming the invariants that must hold on future core
  changes (wave-head ordering; exemption-set membership; validator
  conservatism).

## 7. Test plan

Per the non-vacuous discipline (bidirectional where feasible; conservation
over exact-value; wake-trace assertions where wakes are the oracle):

- **T1 (P1) Deep-chain conservation E2E** — source → belts → router →
  intermediates → combiner → exit with real frozen intermediates (closes F13):
  compiled-vs-interpreted twin segments, net-inventory equality through
  compile → tick* → decompile → tick*; wake-trace assertion that decompile
  wakes the frozen set.
- **T2 (P1) Balance validation, both directions** — surplus config rejects;
  disjoint same-item sub-flows (surplus component + deficit component,
  segment-wide balanced) reject; and the demand-adaptive split (produce 3 →
  consume 1 + consume 2 through a round-robin router) **accepts** and
  conserves compiled-vs-interpreted — the case an even-split rule would
  falsely reject. The reject cases all pass validation today (proof the new
  checks bite).
- **T3 (P1) StorageOverflow** — forced pre-check miss → real decompile +
  overflow lands in the factory output buffer, zero items lost.
- **T4 (P1) Readiness/research/cross-segment rejects** — R=0/emission_pending,
  research-intermediate, remote connection buffer each reject.
- **T5 (P1) Power-topology decompile** — network split/merge decompiles the
  compiled segment.
- **T6 (P2) Exemption + horizon** — an exempt-only batch (StoragePull) leaves
  the segment compiled AND moves the horizon; a mixed batch decompiles; a
  deposit pushes the horizon out; horizon-reached forces the re-evaluate.
- **T7 (P3) Lockstep E2E** — listen-host + client/server: compile via wire op,
  hashes match while compiled; decompile fires identically both peers.
- **T8 (P4) Persistence** — save mid-compiled → restore → still compiled,
  horizon recomputed, hashes match a never-saved twin; late-join resync
  mirrors compiled; the corruption path (eligibility violation in restored
  bytes) hard-fails under `sanity-check` rather than silently decompiling
  one peer (§5.5).
- **T9 (P4) Parity golden** — the new compiled scenario, byte-identical
  thereafter.

## 8. Phasing (each phase lands gate-green, independently)

Kickoff: *"Execute P\<n\> of docs/plans/compiled-mode-217.md"*.

- **P1 — Core conservation hardening** (factory-core only, no bumps):
  §5.2 in full (balance, fan-out, readiness-extension, research +
  cross-segment + storage-fed-legal, StorageOverflow, power-topology hook) +
  T1–T5. **LANDED 2026-07-05 — see §11 for as-built notes + decisions.**
- **P2 — Lifecycle plumbing** (factory-core + client read-side, no bumps):
  §5.4 hook narrowing, §5.3 horizon (+ poke colocation), decompile
  observability surface (§5.1 last bullet) + T6. **LANDED 2026-07-05 — see
  §12 for as-built notes + decisions.**
- **P3 — Wire + facade** (PROTOCOL bump): `CompileSegment`/`DecompileSegment`
  + apply-last categorization + `CompileRejected` + `can_compile` facade
  validator + T7. **LANDED 2026-07-06 — see §13 for as-built notes +
  decisions.**
- **P4 — Persistence + resync** (SAVE + PROTOCOL bumps): §5.5 in full +
  T8/T9 + golden regen. **LANDED 2026-07-06 — see §14 for as-built notes +
  decisions.**
- **P5 — Docs**: §6 rewrite, CLAUDE.md reference-table gloss refresh, prune
  this plan into it.

Dependencies: P1 stands alone (worth landing even if nothing else proceeds).
P2 before P3 (observability + horizon make the op user-meaningful). P3 before
P4 (persisting a mode nothing can trigger is dead weight; T9 needs the op).

## 9. Parked (filed-not-folded — all FILED 2026-07-05)

- **#218** — Sticky-intent compile (auto-recompile when eligibility returns);
  the deterministic path back to "auto" without a heuristic in core.
- **#219** — Horizon v2: output-fill symmetry; subsuming the per-completer
  pre-checks; incremental maintenance. **Hard precondition on the subsume
  step** (review r1, recorded in the issue): the v1 horizon is
  determinism-inert (non-hashed, non-serialized, UX/scheduling only) — the
  moment it gates execution or triggers decompile directly it must become
  hashed/serialized state, or peers and restores diverge.
- **#220** — Priority-router support (v1 validates round-robin only;
  non-round-robin modes, if any exist, reject compile). Related: #62.
- **#221** — Slot-bank(`Port`)-fed compiled factories (drain/fill of ports).
- **#222** — Fluid + cross-segment compiled flow (both validation rejects in
  v1). Pre-existing elsewhere: #99 SoA flatten (unchanged); #210 S5
  compiled-unit question (untouched by v1).

## 10. Resolved questions (user rulings, 2026-07-05)

1. **R1 — Router splits validate against demand, not even-split.** What
   matters in round-robin mode is aggregate consumption == production; the
   split self-balances to downstream demand provided the belts sustain the
   rates. Produce 3 → consume 1 + consume 2 is legal (§5.2). Priority routers
   are a follow-up (§9).
2. **R2 — `CompileRejected` is a compact mirror enum** (§5.1).
3. **R3 — PROTOCOL/SAVE bumps are not a design constraint** — no external
   consumers for now; the §5.5 resync verify is sweep completeness only.
4. **R4 — Depletion horizon is a non-serialized sidecar** — easily derivable,
   so recompute at compile/restore instead of serializing (§5.3).

## 11. P1 as-built (landed 2026-07-05, factory-core only, no bumps)

All of §5.2 landed + T1–T5. Full gate green (fmt / clippy no-features + all-
features `-D warnings` / `cargo doc` / `nextest --features sanity-check`
2718/2718 / `--all-features` 2743/2743 incl. wake-trace parity goldens
byte-identical / doctests). Compiled mode stays **test-only** (no facade/wire
yet — that is P3), so blast radius is tests + the compiled path.

**Decisions & divergences (raised + confirmed during implementation):**

- **D-A — Executed classification extended to storage-touching factories
  (user-confirmed, Option A).** `executed = graph-sources ∪ graph-dests ∪
  power-generators ∪ {factories with ≥1 storage edge}` (was: no storage-touch
  term). *Why:* the §5.2 balance domain excludes declared external I/O, and its
  own "storage→factory→storage pure converter … externally owned" example only
  holds if a storage-touching factory actually *runs* in compiled mode to
  perform that I/O. Without this, the terminal factory of a
  `source → proc → proc → storage` deep chain is misclassified as a frozen
  intermediate — the exact-balance then sees its storage output as an
  unconsumed surplus AND compiled mode never performs the push (silent
  divergence). Required for T1's non-vacuous conservation oracle. Blast radius
  is test-only (`compile()` is test-only). Site: `validate_compilation_eligibility`
  + new `storage_touching_factories` helper (`validation.rs`).

- **D-B — F8 is *dangling belts*, not "remote connection buffers."** Ground
  truth: `factory-core` has **no** cross-segment connection-buffer concept —
  connection buffers/graph edges are strictly segment-local; cross-segment flow
  rides the port / slot-bank seam (`CorePort`), not belts. The concrete,
  checkable guard is therefore "reject any **dangling** graph edge (exactly one
  endpoint connected)" — a half-connected belt is a cross-segment seam or dead
  end compiled mode cannot model. Error: `CrossSegmentFlowInCompiledSegment
  { belts }` (`validate_no_cross_segment_flow`).

- **D-C — §5.2(b) fan-out scope.** The exact **per-component internal-flow
  balance** (part a, `validate_internal_flow_balance`) is what actually fixes
  both F1 (surplus passes) and F2 (fan-out minting): it compares total
  component consumption vs production, so `produce-3 → consume-1+consume-2`
  accepts (3==3) and `produce-2 → consume-2+consume-2` rejects (2≠4) — all of
  T2. The existing **production-based** belt/router capacity checks
  (`validate_belt_throughput`/`validate_router_throughput`) are **kept** for the
  compile path (they pass every P1 topology conservatively; fan-out via a router
  makes router-output belts pass trivially). The demand-based *per-edge* fan-out
  refinement — which would additionally catch an individually-slow
  router-output belt while its siblings are fast — is **deferred** (not
  conservation-critical given part a; noted as a follow-up rather than folded,
  to keep P1 low-risk). The **round-robin-only guard** *did* land:
  `validate_router_modes` rejects any priority router port
  (`UnsupportedRouterMode { routers }`, → #220). *Post-landing review
  (2026-07-06): the deferral is conservation-SOUND (the component balance
  locks external drain/fill in recipe ratio; router-output belts are assigned
  zero required rate, so nothing rejects — and nothing mints), but it leaves
  a real compiled-vs-interpreted THROUGHPUT-fidelity divergence: a
  belt-bottlenecked segment compiles and runs at nominal where interpreted
  would throttle. Filed as **#224**; the §6 doc states nominal-rate execution
  as the interim contract.*

- **D-D — Readiness strictness (F4/F6).** Executed factories must be **strictly
  mid-cycle** (`remaining > 0`) with no pending emission; intermediates may be
  mid-cycle **or** cleanly startable. Errors: `ExecutedFactoryNotSteadyState
  { factory, emission_pending }` (executed at `remaining == 0` or with a
  latched emission) + `FactoryNotReady` (renamed from `ExitFactoryNotReady`;
  idle intermediate that cannot start). Consequence: a freshly-built
  (un-primed) segment is **not** eligible — 6 existing compile tests that
  compiled un-primed were updated to prime first, and
  `test_multi_stage_processing_chain` now asserts *only readiness* blocks the
  (otherwise valid) chain, which doubles as the reclassification/balance
  acceptance proof for the canonical deep chain. *Post-landing review
  (2026-07-06): this decision silently dropped the locked design's
  power-online clause — restored as `ValidationError::FactoryOffline` (every
  power-consuming factory must be online at compile; PROTOCOL 48→49 for the
  appended `CompileRejectionKind`), with the bidirectional regression test
  `compile_rejects_offline_startable_consumer_intermediate`. See the §5.6
  note.*

- **D-E — StorageOverflow (F3).** New private `CompiledOutcome`
  enum { `Ok`, `AbortBeforeApply(reason)`, `DecompileAfterApply(reason)` }
  replaces `run_compiled`'s `Result`. Pre-apply pre-checks (NoPower /
  ResearchCapped / ExitOutputBlocked / SourceInputDepleted) →
  `AbortBeforeApply` (atomic, interpreted runs this tick). A mid-apply push
  overflow (distinct item types contending for shared storage slots that each
  passed the per-item `can_accept` pre-check) pushes what fits, lands the
  remainder in the completing factory's own output buffer (via the new
  `ExternalOutput.output_index` → `output_buffer_ids(fid)[idx]`), completes the
  tick, then → `DecompileAfterApply` (no interpreted re-run). The old
  `debug_assert_eq!(overflow, 0)` is repurposed to assert the output buffer
  accepts the remainder (zero loss). *Post-landing review (2026-07-06): the
  "(zero loss)" is debug-only — the buffer landing can itself overflow (frozen
  residuals + remainder > capacity) and release silently drops the leftover;
  F3 narrowed, not closed. Filed as **#225** (fix direction: shared-slot-
  cumulative pre-check so apply overflow is unreachable).*

- **D-F — Power-topology hook (F12).** `DecompileReason::PowerTopologyChanged`.
  Decompile fires in `sync_factory_network` (attach / detach / disconnect-split
  / remove-split-off — the `old != new` branch) and at the two
  `remap_power_network` call sites that bypass it (`sync_network_merge` +
  `reconcile_node_removal_split` heir re-key), the latter two gated on
  `compiled_state.power_network_id == old_network`.

- **D-G — Old raw-graph throughput methods kept.** `validate_throughput` /
  `validate_belt_throughput` / `validate_router_throughput` /
  `validate_production_balance` remain as `FlowGraph` primitives (still
  directly unit-tested in `validation_coverage.rs` / `full_factory_manifold.rs`);
  the compile path composes belt + router + the new segment-aware
  `validate_internal_flow_balance` instead of calling `validate_throughput`.

**New `ValidationError` variants:** `ProductionSurplus`,
`ExecutedFactoryNotSteadyState`, `ResearchIntermediateInCompiledSegment`,
`CrossSegmentFlowInCompiledSegment`, `UnsupportedRouterMode`; `ExitFactoryNotReady`
→ `FactoryNotReady`.

**Tests (`tests/execution/compiled_mode.rs`):** T1 `deep_chain_conservation_with_frozen_intermediates`
(exact net-storage-inventory match through compile→tick→decompile→tick + a
frozen-intermediate-does-not-advance assertion, closing F13); T2
`balance_rejects_surplus` / `balance_rejects_disjoint_same_item_components` /
`balance_accepts_demand_adaptive_split` (bidirectional); T3
`storage_overflow_lands_in_output_buffer_and_decompiles`; T4
`compile_rejects_{unprimed_executed_factory,emission_pending_executed_factory,
research_intermediate,dangling_cross_segment_belt}`; T5
`power_topology_split_decompiles`.

## 12. P2 as-built (landed 2026-07-05, factory-core + client/host, no bumps)

§5.4 hook narrowing + §5.3 horizon + the §5.1 observability surface (both
arms) + T6. Full gate green (fmt / clippy no-features + all-features
`-D warnings` / `cargo doc` / `nextest --features sanity-check` 2722/2722 /
`--all-features` 2747/2747 incl. wake-trace parity goldens **byte-identical** /
doctests). Compiled mode stays test-only (no wire op until P3), so the two new
Skip fields never touch a hashed byte in production and the observability arms
are dormant until a real compile happens.

**Decisions & divergences (raised + confirmed during implementation):**

- **D-H — Observability is a PUSHED event on BOTH arms (user-ratified; §5.1
  updated in-place).** Networked `ClientOutput::SegmentDecompiled { segment,
  reason }` (drained in the mirror's `tick_sim_inner`) + a NEW listen-host
  `LocalClientEvent::SegmentDecompiled` (drained in the host's
  `tick_sim_inner` after `force_tick`). Chosen over a polled `ClientServices`
  getter: a decompile is an edge-triggered transition with a reason payload,
  not state (event-for-transition / getter-for-state). **The user's initial
  premise — "`CargoDropped` proves the pushed path is symmetric with a
  `LocalClientEvent` variant" — was corrected against the code:** the entire
  ambient observational-client-event family (`CargoDropped`, `GhostBuildFailed`,
  `ConstructionDispatchAborted`) is **networked-only** — no `LocalClientEvent`
  variant, and the listen-host runs a server-authoritative tick that never
  builds `ClientOutput`. So the listen-host arm is genuinely NEW surface, not a
  copy; ratified anyway because `SegmentDecompiled` is the delayed lifecycle
  completion of a *user-initiated* compile op (the D2 feedback loop), which must
  reach the single-player embedder. The pre-existing family-wide listen-host
  gap is filed as **#223**.

- **D-I — Every decompile is logged inside `Segment::decompile()` itself, not
  at the call sites.** All six decompile sites (the `commit_inner` coarse hook,
  `run_compiled`'s two `CompiledOutcome` dispatches, the three power-topology
  hooks) funnel through `decompile(reason)`, so a single `push` after the
  `compiled_state.take()` guard covers them structurally — no per-site
  plumbing, no missable site (the review-r1 "fed from every site" requirement,
  realized as one funnel). The buffer is a Skip `Vec<DecompileReason>` on
  `Segment` (`sync_decompile_events`); it is NOT cleared in
  `prepare_sync_bitmaps` (mutation-time reasons land *before* prepare — the
  cache-tracking-bitmap lifecycle), and is drained by the per-tick consumer via
  `take_decompile_events`.

- **D-J — Horizon does a FULL recompute per update, not the plan's "only the
  storages touched".** `compute_depletion_horizon` = min over all
  `ExternalInput`s of `now + remaining + cycles_available * period` (integer,
  saturating). Recomputed at compile, inline at the `run_compiled` apply-pass
  tail, and from the `mark_storage_dirty` poke. Within D3 "start simple"
  (incremental maintenance parked in #219; `external_inputs` is small). The
  apply-pass recompute is **not** redundant despite the horizon being invariant
  under pure drains: a completer that PUSHES into a storage another
  `ExternalInput` drains (both externally attributed on one storage) does move
  it. Field `compiled_depletion_check_at: Ticks` is Skip + excluded from
  `PartialEq` (the #219 determinism-inert precondition — the moment it gates
  execution or triggers decompile it must become hashed/serialized); reset to
  `TICK_NEVER` on `decompile()` and in `rebuild_derived_state` (restore).

- **D-K — Horizon poke colocated inside `Segment::mark_storage_dirty` (the
  `&mut self` form), guarded by `is_compiled()`.** The interpreted hot path
  (belt-step endpoint marks) pays only an `is_some` branch; only a compiled
  segment recomputes. `run_compiled`'s own drains use the disjoint dirty-mark
  form and refresh the horizon inline instead. Confirms the §5.3 colocation
  premise on the as-built code: the set of seams that mutate a storage is
  exactly the set that dirty-marks it.

- **D-L — The stale `commit_inner` exemption comment was rewritten.** It named
  "the Immediate methods on `SegmentMutation` (`storage_set_slot`,
  `factory_buffer_push`, …) operate outside the queue" — but those are
  **queued** `PendingOperation`s today (the closed-2026-05-04 queue migration).
  The D5 exemption is a membership check on `self.pending`: exempt iff *every*
  op ∈ `{StoragePull, StoragePushStacks, DrainPowerBuffer}` (empty batch
  vacuously exempt). Any non-exempt op — including a queued in-place storage
  edit like `StorageSetSlot` — decompiles the whole batch.

- **D-M — Networked-arm test deferred to P3's T7.** The networked
  `ClientOutput` arm is structurally identical to the listen-host arm (same
  `take_decompile_events` drain, same mutations-before-prepare ordering). A
  bespoke standalone-`NetworkedClient` test would need welcome/resync segment
  plumbing (offline segment-management is stubbed out) — disproportionate for a
  duplicate mechanism. Covered now by symmetry + the core T6 log tests + the
  listen-host arm test; exercised E2E when P3's T7 compiles via the wire op on
  both peers.

**New public surface:** `Segment::{compiled_depletion_horizon() -> Option<Ticks>,
decompile_events() -> &[DecompileReason], take_decompile_events() -> Vec<…>}`;
`ClientOutput::SegmentDecompiled`; `LocalClientEvent::SegmentDecompiled`.
No `ValidationError` / wire / save-format changes.

**Tests:** T6 in `tests/execution/compiled_mode.rs` —
`exempt_batch_leaves_compiled_and_moves_horizon` (exempt `StoragePull` stays
compiled + horizon moves earlier; exempt deposit pushes it out — over a
`storage→proc→storage` pure converter),
`mixed_batch_decompiles_and_logs_reason` (membership check + `decompile_events`
surfaces `TopologyChanged` + `take` drains),
`horizon_reached_forces_source_input_depleted` (the horizon predicts the *exact*
depletion tick; the pre-check fires `SourceInputDepleted`). Listen-host arm:
`listen_mode.rs::listen_mode_compiled_segment_decompile_surfaces_event`
(compile → non-exempt scheduled mutation → coarse hook decompiles inside
`force_tick` *before* `prepare_sync_bitmaps` → drained after the tick →
`LocalClientEvent::SegmentDecompiled` — non-vacuously covers the ordering
hazard).

## 13. P3 as-built (landed 2026-07-06, PROTOCOL 46→47)

§5.1 in full: `SegmentOp::{CompileSegment, DecompileSegment}` (Scheduled lane) +
apply-last categorization + `MutationError::CompileRejected` compact mirror +
the `can_compile` facade + T7 (both arms). Full gate green (fmt / clippy
no-features + all-features `-D warnings` / `cargo doc` / `nextest
--features sanity-check` 2727/2727 / `--all-features` 2752/2752 incl. wake-trace
parity goldens **byte-identical** / `-p factory-core --no-default-features`
1470/1470 / doctests). **SAVE 40 / SPATIAL 40 unchanged** — `compiled_state`
stays `Skip` until P4, so no save-state byte moved; the PROTOCOL bump is purely
the `SegmentOp` + `SegmentMutationErrorKind` rkyv-archive reshape (verified with
parity, not predicted).

**Decisions & divergences (raised + confirmed during implementation):**

- **D-N — `CompileRejectionKind` lives in `factory-core` (`validation.rs`),
  rkyv-derived, re-exported through `factory-protocol`** — mirroring
  `WireRefKind`'s home/pattern (a core wire-mirror enum the protocol crate
  re-exports). `ValidationError::rejection_kind()` is the **exhaustive** mapping,
  so a new `ValidationError` variant forces a matching `CompileRejectionKind` at
  compile time. `MutationError::CompileRejected { first, error_count }` (core,
  non-wire) and `SegmentMutationErrorKind::CompileRejected { first, error_count }`
  (wire) both carry it; `operation_failure_detail` maps the former to the latter
  (the second structured-`detail` producer after `EntityCapExceeded`). The heavy
  `Vec<ValidationError>` never rides the wire (ruling R2).

- **D-O — Compile/decompile apply BEFORE `finalize_commit`, not after.** The
  trailing `compile_control` category runs after every mutation loop but before
  `finalize_commit`, so the transition composes with it exactly like the
  established decompile paths: a `Decompile`'s `order_dirty` + wakes are finalized
  immediately by `finalize_commit`'s `recompute_execution_order` (matching the
  coarse-hook decompile path), and a `Compile` freezes a fully-mutated segment
  that `finalize_commit`'s `sanity_check` then validates (as the per-tick `run()`
  path already sanity-checks compiled segments). `validate_compilation_eligibility`
  builds its own `FlowGraph` from the arrays (execution-order-independent), so
  compile does not need the rebuilt order; `recompute_execution_order` verified
  safe on a compiled segment (reads topology only, ignores `compiled_state`).

- **D-P — Compile-control ops are exempt from the coarse decompile hook's
  invalidation decision** (the D5 `all_exempt` membership check now also matches
  `CompileSegment` / `DecompileSegment`). NOT because they are harmless like the
  D5 out-of-band set, but because the trailing category owns the
  compiled↔interpreted transition + its *reason*. Without the exemption a bare
  `[DecompileSegment]` would have the coarse hook clobber `UserRequested` with
  `TopologyChanged`, and a bare `[CompileSegment]` on an already-compiled segment
  would spuriously decompile→recompile. A batch that *also* carries a real
  mutation still decompiles via that mutation — the §5.1 mutate-then-recompile
  cosmetic quirk (proven by
  `compile_op_applies_last_after_the_coarse_decompile_hook`: end-state *compiled*
  + a `TopologyChanged` logged uniquely proves the compile ran last).

- **D-Q — `can_compile` on the core `WorldRef`, not a client-only facade.**
  Reached by the client via `ClientWorldRef`'s `Deref` — the exact
  `segment_entity_counts` pre-submit-validator pattern (a `WorldRef` method
  delegating to a `Universe::segment_can_compile` helper that locks the segment).
  Available server-side too (harmless). Returns the FULL `Vec<ValidationError>`
  (the detail the wire's compact `CompileRejected` omits — R2's client-side half).

- **D-R — `SegmentOp` exhaustive-match consumers swept; compile/decompile ride
  through as opaque scheduled ops.** They carry no entity refs, so the wire
  ingress/resolver matches (`validate_op_at_index`, `remap_pending_refs_in_op`,
  the resolver's collect / cross-batch-detect / rewrite passes) gained no-op arms.
  Every *other* consumer (the server reconfig accept-gate / conflict matrix, the
  client render-overlay / pending-construction / pending-removal intent detectors,
  drone, dimensional) already has a `_ =>` catch-all, into which compile/decompile
  correctly fall: they are **server-authoritative, applied on broadcast — NOT
  locally predicted** (no ghost, no overlay projection, no reconfig lock). This
  realizes §5.1's "no accept-gate/conflict-matrix integration" for free.

**New public surface:** `SegmentOp::{CompileSegment, DecompileSegment}`;
`MutationError::CompileRejected`; `validation::CompileRejectionKind` +
`ValidationError::rejection_kind()`; `WorldRef::can_compile` +
`Universe::segment_can_compile`; `SegmentMutationBatch::{compile_segment,
decompile_segment}`; `SegmentMutationErrorKind::CompileRejected`.

**Tests:** T7 both arms —
`client_server_integration.rs::compiled_segment_wire_op_keeps_peers_in_lockstep`
(compile-eligible source→storage, prime over the lockstep loopback, compile via
the wire op, `assert_clients_converged` every tick INCLUDING an 8-tick
compiled stretch — the load-bearing byte-identity-while-compiled proof — then
decompile via the wire op with the client observing the pushed
`ClientOutput::SegmentDecompiled(UserRequested)`) +
`listen_mode.rs::listen_mode_compile_and_decompile_via_wire_op` (both flips
driven by client wire ops; `LocalClientEvent::SegmentDecompiled(UserRequested)`).
Plus the rejection/apply-last/facade paths T7's success path doesn't touch:
`compiled_mode.rs::compile_op_commit_path_rejects_ineligible_and_succeeds_primed`
(un-primed → `CompileRejected { first: ExecutedFactoryNotSteadyState }`, the
compact mirror's first kind asserted equal to the facade's first full-error kind)
+ `compile_op_applies_last_after_the_coarse_decompile_hook` +
`mutation.rs::compile_rejected_detail_conversion_and_roundtrip` (the wire
`detail` rkyv round-trip).

## 14. P4 as-built (landed 2026-07-06, SAVE 40→41 / PROTOCOL 47→48)

§5.5 in full: `compiled_state` un-`Skip`ped + rkyv-derived, in `PartialEq`/
`state_hash`, restore trusts-and-recomputes (horizon) + hard-fails corruption
under `sanity-check`; SAVE + PROTOCOL bumps; T8/T9 + all 25 parity goldens
regenerated. Full gate green (fmt / clippy no-features + all-features
`-D warnings` / `cargo doc` / `nextest --features sanity-check` 2731/2731 /
`--all-features` 2758/2758 incl. wake-trace parity / `-p factory-core
--no-default-features` 1470/1470 / doctests). **`wake_traj` byte-identical
across every regenerated golden** (`git diff …/goldens | grep '^[+-]wake '`
empty) — the un-Skip is behavior-neutral; only `state_traj`/`state_chain`
re-recorded (the archived-`Option<CompiledSegmentState>` fixed slot grows every
segment's `state_hash`, even non-compiled — the textbook layout-only signature:
all divergences at tick 0).

**Decisions & divergences (raised + confirmed during implementation):**

- **D-S — Restore-eligibility corruption check is a dedicated restore-only
  method, NOT folded into the per-tick `sanity_check`.** `Segment::
  debug_assert_restored_compiled_eligibility(registry)` (`sanity.rs`,
  `#[cfg(feature = "sanity-check")]` real / no-op otherwise) is called at the
  two restore sites *after* `rebuild_derived_state`. Chosen over adding the
  eligibility re-validation to `sanity_check`'s §11 compiled-coherence block
  (which runs **every tick** via `run()`): `validate_compilation_eligibility`
  builds a `FlowGraph`, so per-tick re-validation is wasteful and conceptually
  wrong — eligibility is a compile/restore-boundary invariant, not a per-tick
  one. Faithful to §5.5's "debug-assert eligibility … at restore". Uses
  `assert!` (not `debug_assert!`) inside the feature gate so it hard-fails even
  under release+`sanity-check`. Verified safe against readiness transients:
  compiled execution restarts completers to a full cycle, so every executed
  factory stays `remaining >= 1` between ticks — a saved compiled segment
  satisfies the readiness validator by construction (the very invariance §5.5
  relies on).

- **D-T — Horizon recompute moved *into* `rebuild_derived_state` (registry-
  free); the eligibility check stayed at the call sites (registry-bearing).**
  `rebuild_derived_state` replaced its `compiled_depletion_check_at =
  TICK_NEVER` reset with `recompute_compiled_depletion_horizon()` (which yields
  `TICK_NEVER` when interpreted), so both restore paths (`from_snapshot` +
  `apply_world_snapshot`) recompute the §5.3 horizon for free. The eligibility
  check could not follow it in — `validate_compilation_eligibility` needs the
  `SlotLimitConfigRegistry`, which `rebuild_derived_state` (a general derived-
  state rebuild, no registry) does not hold — so it is a separate call at each
  site (`from_snapshot` reads `snapshot.slot_limit_registry`; `apply_world_
  snapshot` reads the disjoint `self.slot_limit_registry` field while the
  `world` borrow is live). The horizon recompute is ordered *before*
  `recompute_execution_order` (no dependency — it reads factory phases +
  storage contents + `external_inputs` only).

- **D-U — R3 sweep-completeness confirmed: the resync bundle reuses `Segment`
  rkyv, no separate re-encode.** `WorldSnapshotBundle.segments:
  Vec<(SegmentId, Segment)>` carries `Segment` values directly, so un-Skipping
  `compiled_state` reaches the welcome/full-resync wire automatically — the
  PROTOCOL bump covers it. Grep confirmed nothing in `factory-protocol` /
  `factory-drone-protocol` / `SpatialSnapshot` projects a per-segment payload
  outside the full `Segment` archive; `SPATIAL_PROTOCOL_VERSION` stays 40
  (compiled state is core segment state, no spatial payload).

- **D-V — T8c corruption test lives crate-internal
  (`world::segment::restore_tests`, `#[cfg(all(test, feature =
  "sanity-check"))]`), not in the integration `tests/` tree.** Synthesizing a
  corrupt-but-compiled segment (an executed factory forced to `remaining == 0`)
  requires private/`pub(super)` field access — the corruption is *unreachable*
  through the public API, which is precisely the safety invariant. A child
  module of `world::segment` is the only home with that access (matches the
  test-visibility convention: private-access tests live in-crate). Two tests:
  the eligible segment passes (no false-positive), the forced-ineligible one
  `#[should_panic(expected = "ineligible")]`.

- **D-W — T9 parity scenario homed in a new `parity/compiled.rs`; compile via
  `commit_segment_batch_paired` (Direct, applied between ticks).** Kept the
  compiled-mode golden separate from `drone_seam.rs`. The compile op rides the
  real apply path (`commit_inner` → `categorize_operations` → trailing compile
  category → apply-last); the paired commit applies it synchronously between
  ticks rather than deferring by `min_apply_latency` — the scheduled-lane
  lockstep *timing* is already oracle-covered by P3's two-peer T7, and a
  single-universe golden only needs the compile to land at a deterministic
  tick. Scenario: unpowered balanced deep chain (T1 topology, frozen
  intermediates) → prime → **compile (wire op) → compiled-run → rkyv
  save/restore (stays compiled) → run-on → decompile (wire op) → interpreted**,
  100 ticks, seq + par4 variants (byte-identical state_traj — thread-count-
  invariant — and wake_traj). Note: `Universe::from_snapshot` yields a
  1-thread pool, so the par4 variant runs single-threaded *after* the tick-65
  restore; harmless (state_hash is thread-count-invariant, the golden is
  self-consistent).

**Persisted layout note (rkyv):** un-Skipping a `#[rkyv(with = Skip)]`
`Option<CompiledSegmentState>` grows the archived `Segment` by that `Option`'s
fixed slot **on every segment, even `None`** — so SAVE + PROTOCOL both bump and
every `state_hash`-based golden re-records (verified with the parity harness,
not predicted). `compiled_depletion_check_at` + `sync_decompile_events` stay
`Skip`ped + `PartialEq`-excluded (determinism-inert; the #219 precondition).

**New public surface:** `CompiledSegmentState` / `ExternalInput` /
`ExternalOutput` gain rkyv `Archive`/`Serialize`/`Deserialize` (+ `PartialEq`
on `CompiledSegmentState`); `Segment::compiled_state` un-`Skip`ped + in
`PartialEq`/`eq_diff`; `Segment::debug_assert_restored_compiled_eligibility`
(`pub(crate)`). `SAVE_VERSION` 40→41; `PROTOCOL_VERSION` 47→48.

**Tests:** T8 (save) `world/snapshot.rs::compiled_segment_survives_snapshot_
roundtrip` (compile via wire op → 8 compiled ticks → rkyv snapshot round-trip →
still compiled + horizon recomputed to the same finite value + byte-equal
`state_hash` to the live twin + `assert_worlds_eq` [now compares
`compiled_state`] + 150-tick lockstep including a mid-window `SourceInput
Depleted` decompile firing identically on both twins); T8 (resync)
`compiled_segment_mirrors_through_resync_bundle` (`universe_context_snapshot` +
`world_snapshot` + segment bundle → fresh client `apply_universe_context` +
`apply_world_snapshot` → mirrors compiled + horizon recomputed + byte-equal
per-world `state_hash`); T8 (corruption)
`world::segment::restore_tests::{restored_eligible_compiled_segment_passes,
restored_ineligible_compiled_segment_hard_fails}`. T9 (parity)
`parity/compiled.rs::compiled_deep_chain_{sequential,parallel4}` → new goldens
`compiled_deep_chain_{seq,par4}.txt`.
