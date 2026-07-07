# Compiled-mode fluid coverage (#222) — implementation plan

**Status: DESIGN-REVIEWED (2026-07-06)** — constrained-mandate paired review per
[design-review.md](../claude/design-review.md): external Codex + one internal
Claude pass, same mandate. Round 1: **one corroborated BLOCKING** (both
reviewers independently: the D2 baseline scrub as first drafted destroyed the
un-committed pre-compile delivery span → unbounded post-decompile consumer
stall) — **fixed in-doc** (D2 is now commit-then-rebase, with the resume-at-
nominal oracle); 3 SHOULDs folded (D2 read-story re-grounded on the `Skip`'d
per-tick cache; D3 static pool-capacity clause; D9 covers both client fluid
caches); 1 NIT folded (D3 basis-pinning note); 1 FUTURE filed-not-folded (§10
substrate minting quirk). §9 defaults were presented to both reviewers as
locked; neither challenged them. Round 2 (fresh Codex pass + internal
fix-verify on the amended D2/D3): **closed — GO from both reviewers**
(Codex: BLOCKING CLOSED, no new findings; internal: rebase arithmetic
re-verified on all four decompile/restore paths, no new fatal flaw; its two
executor-precision NITs — the over-strict no-phantom oracle wording and the
pool cache's per-tick non-dirty sync trigger — are folded into D2/D9/§5/§6).
**Ready for P1.**

**Status: P1 LANDED (2026-07-07).** The sound core — validator (D1/D3/D4/D5),
counter-freeze fix (D2), wire surface (D6) — is implemented and green through
the full gate (fmt + clippy no/all-features + doc + `nextest --features
sanity-check` (2786) + `nextest --all-features` (2813, all parity/wake goldens
byte-identical) + doctests). `PROTOCOL_VERSION` 50→51; SAVE 41 / SPATIAL 40
untouched. See **§11 P1 as-landed notes** for decisions + two grounding
divergences surfaced during implementation.

**Status: P2 LANDED (2026-07-07).** Invariance audit + backstops (D8 audit +
guards, compiled-coherence sanity extension, fluid-corrupt restore test, the
`FluidNetwork` tick-stamped-field review). Green through the full gate (fmt +
clippy no/all-features + doc + `nextest --features sanity-check` (2788) +
`nextest --all-features` (2815, all parity/wake goldens byte-identical) +
doctests). No version bumps (P2 is asserts + docs + tests only). See **§12 P2
as-landed notes** for the D8 grounding divergence (the hole is mostly closed)
and decisions.

**Status: P3 LANDED (2026-07-07).** Oracles + lockstep + parity + render. The
one code change is D9 (both client fluid render caches freeze while compiled);
everything else is tests. Green through the full gate (fmt + clippy
no/all-features + doc + `nextest --features sanity-check` (2794) +
`nextest --all-features` (2823, all existing parity/wake goldens byte-identical;
the two new `compiled_fluid_chain_{seq,par4}` goldens are additive and
seq≡par4) + doctests + the server-only off-feature path (`factory-core`
`--no-default-features` 1503 green, `factory-server --no-default-features`
checks)). No version bumps (D9 is client render only; `cache_tracking` is rkyv
`Skip`ped so the compile-time dirty mark is `state_hash`-inert). See **§13 P3
as-landed notes** for the two D9 placement decisions and the lockstep-fixture
choice. P4 (docs + close) remains.

Issue [#222](https://github.com/richkcho/factory-lib/issues/222) was rescoped
2026-07-06 to the fluid half only; the cross-segment half split to
[#228](https://github.com/richkcho/factory-lib/issues/228) (gated on the #210
coupling-law design). This plan makes fluid-touching segments compile-eligible.

Grounded in code as of `1324c38` (PROTOCOL 49 / SAVE 41 / SPATIAL 40; PROTOCOL
is **50 at HEAD** — #143 landed 2026-07-06 and took 50, so this plan's bump is
50→51). File:line
refs rot — re-verify anchors at session start with the greps in §8.

## 1. Problem

`validate_compilation_eligibility` rejects any factory with fluid I/O —
`crates/factory-core/src/world/validation.rs:1606-1622` pushes every factory
whose `FactoryConfig.fluid_inputs`/`.fluid_outputs` is non-empty into
`ValidationError::FluidFactoriesInCompiledSegment`. One water pipe anywhere in a
segment makes the whole segment permanently ineligible, executed or frozen,
balanced or not. Fluid-consuming production (boilers, chemical plants, refinery
chains) is exactly the steady-state "finished block" compiled mode exists for.

## 2. Why v1 is a validator relaxation, not a runtime extension

Fluid is not belts. A `FluidNetwork` is a segment-local **pool + satisfaction
rate model** (`fluid/network.rs`): factory producers drain buffers into a shared
pool, passive sources (wells) deposit at constant rate with priority, consumers
fill lazily at `satisfaction × vpc/tpc`, where satisfaction ≥ `FLUID_SCALE`
(1024) means consumers run at exactly nominal recipe rate (faster fill just hits
the cycle threshold sooner). Networks cannot span segments
(`SegmentMismatch` enforced at `fluid_api.rs:2012,2048,2468`).

The entire fluid tick lives inside the interpreted path: network `update()`,
wake scan, cache rebuild, factory fluid consume/deposit, and
`run_fluid_post_execution` all run under `Segment::run_batched`
(`segment/batch_exec.rs:56-236`). `run_compiled` (`segment.rs:1889-2213`) has
**zero fluid references** (its one fluid line clears the `fluid_reports`
scratch). So a compiled segment already freezes all fluid state — pools,
satisfaction, buffers, passive deposits — for free.

That freeze is *observationally sound* iff (a) every fluid-touching factory is
**intermediate** (frozen — its item flows are already virtualized by the item
balance law, so its fluid flows can be virtual too), and (b) each network's
rates are **sustainable**, i.e. interpreted execution would have run every
consumer at nominal forever (else compiled-at-nominal diverges from
interpreted's brownout/stall). (a) is a classification restriction; (b) is a
per-network balance law. Neither needs `run_compiled` to move fluid: there is
no external fluid boundary in v1 (no fluid analog of `ExternalInput`), so the
plan pass needs no fluid pre-check, the depletion horizon needs no fluid term,
`CompiledSegmentState` needs no new fields, and no new `DecompileReason` can
fire from fluid at runtime.

**Executed factories with fluid I/O stay rejected in v1** (narrowed variant,
§4 D1). That excludes steam-generator segments (a fluid-consuming
`PowerRole` producer is executed by the generator term) and storage-touching
fluid factories — the fluid analog of #221, filed as forward work at landing.

**One real runtime fix is required for the freeze to be sound** (§4 D2): the
fluid delivery counter is lazily committed and time-extrapolated, so the
compile/decompile boundaries must be handled — naively the decompile-boundary
flush either replays the frozen window as phantom fill or (the round-1
BLOCKING) swallows the legitimate un-committed pre-compile span and stalls
consumers. Live observation reads during the window are already frozen by the
cache architecture (D2 explains). Everything else is validation, invariance
plumbing, and render freeze.

## 3. Current-state code map

| What | Where |
|---|---|
| Fluid gate to relax | `world/validation.rs:1606-1622`; variant `:290`; wire kind `:420`, mapping `:437-474` |
| Eligibility entry / classification | `validate_compilation_eligibility` `world/validation.rs:1589`; executed-set build `:1624-1693`; `source_nodes`/`dest_nodes` `:855-873`; `storage_touching_factories` `:2080-2096` |
| Item balance to mirror | `validate_internal_flow_balance` `world/validation.rs:1334-1462` (rational cross-mult via `ThroughputRate::can_satisfy`, surplus AND deficit reject); components `:1467-1510` |
| Readiness chain | `validate_factory_readiness` `world/validation.rs:1995-2075` (incl. `FactoryOffline` power-online clause `:2015-2022`) |
| Compiled runtime (unchanged) | `Segment::run` dispatch `world/segment.rs:1841-1876`; `run_compiled` `:1889-2213`; `compile` `:1557`; `decompile` funnel `:1607-1666` |
| Coarse decompile hook + exemption | `world/mutation.rs:3100-3150` (all 14 fluid `SegmentOp`s are non-exempt → already decompile) |
| Fluid networks | `fluid/network.rs`: `FluidNetwork` `:89-174` (`current_satisfaction` `:125`, `fluid_delivered` counter `:132`, `last_delivery_tick`), `FLUID_SCALE=1024` `:67`, `update()` `:343-365`, `fluid_delivered(tick)` `:437-440` (**time-extrapolated — the D2 bug**) |
| Fluid buffers (SoA, per-factory) | `fluid/buffers.rs`: consumer arrays `:128-155` / producer `:648-671` (`volume_per_cycle`, `ticks_per_cycle`, `network_ids`, `owners`, `last_observed_delivery`); flush `:503-551`; `level_flushed` `:283-314` |
| Sources / tanks | `fluid/sources.rs:37-50` (constant `rate`, attach via node); `fluid/tanks.rs:36-49` (pool **capacity only** — tanks hold no fluid) |
| Node graph / segment fields | `fluid/node_graph.rs:223-240`; `Segment.fluid_networks` (DenseMap) `world/segment.rs:246` |
| Segment fluid helpers (read seams) | `world/segment/fluid.rs`: `flushed_consumer_level` `:24-27`, `targeted_fluid_wake` `:111-138`, `run_fluid_post_execution` `:207-278` |
| Direct fluid API (no compiled coupling) | `world/fluid_api.rs` — `connect_fluid_nodes` `:2006`, `add_tank` `:2131`, `attach_passive_fluid_source` `:2269`, `connect_fluid_input` `:2348`, … zero `is_compiled`/`decompile` refs today |
| Client fluid caches (both extrapolate) | `factory-client/src/fluid_buffer_cache.rs`: sync `:80-183`, query interpolation `:215-259` (`level + elapsed × fill_rate`); `factory-client/src/fluid_network_cache.rs:74` (`pool_level + elapsed × pool_rate_per_tick`) — unbounded elapsed in both |
| Tests / parity | `factory-core/tests/execution/compiled_mode.rs` (~48 tests, naming conventions inside); `factory-drone/tests/parity/compiled.rs` + `goldens/compiled_deep_chain_{seq,par4}.txt`; restore backstop `world/segment/restore_tests.rs` |

## 4. Design decisions

### D1 — Scope: fluid on intermediates only; executed-with-fluid rejects (narrowed variant)

Replace the blanket check with: **a factory with fluid I/O that classifies
executed** (storage-touch, graph source/dest, or power-generator term) rejects
with `FluidExecutedFactoriesInCompiledSegment { factories }` (renamed variant —
same struct shape, narrowed semantics). Intermediates with fluid I/O pass on to
the D3/D5 checks. Rationale: executed factories really step every tick; their
fluid I/O would need real drain/fill machinery (`ExternalFluid*` carriers,
fluid pre-checks, a fluid horizon term) — that whole apparatus is the v2
follow-up, not v1.

### D2 — The delivery-counter freeze (the one runtime fix)

The counter is **lazily committed**: `FluidNetwork::fluid_delivered(tick)`
returns `fluid_delivered + current_satisfaction × (tick − last_delivery_tick)`
(`network.rs:437-440`), and `last_delivery_tick` advances **only** inside
`recalculate_satisfaction`'s commit-at-old-rate step (`network.rs:714-720`) —
in exactly the steady state compiled mode targets, nothing sets `dirty`, so
the commit point lags the live tick unboundedly. Consumer cursors
(`last_observed_delivery`) advance to the **extrapolated** value at every
flush (`buffers.rs:536-538`). Two facts follow:

- **Live reads during the window are already frozen — do not chase them.**
  `Segment::flushed_consumer_level` does NOT call the network counter; it
  reads the `#[rkyv(with = Skip)]` per-tick cache `Segment::fluid_delivered`
  (`segment/fluid.rs:24-27`), rebuilt only inside interpreted `run_batched` —
  stale-but-frozen while compiled on a live peer. The only callers of
  `FluidNetwork::fluid_delivered` outside `run_batched` are the attach paths
  (`fluid_api.rs:1031`, `segment/fluid.rs:151`), and attach ops are non-exempt
  → the coarse hook decompiles first. One **narrow** clamp is still required:
  while `compiled_state.is_some()`, the observation helper must derive from
  the network counter evaluated at `compilation_tick` (not `current_tick`,
  and not the possibly-empty cache) so that **restore-while-compiled** — where
  the `Skip`'d cache rebuilds empty — reads freeze-correct levels. The clamp
  lives in `Segment` helpers; `FluidNetwork` stays compiled-agnostic.
- **The decompile-boundary rebase must COMMIT, then rebase** (the round-1
  corroborated BLOCKING was a commit-nothing rebase). In `Segment::decompile`
  (the single funnel, next to the wake loops), for every owned network call a
  new `FluidNetwork::rebase_across_freeze(compile_tick, now)`:
  1. `fluid_delivered += current_satisfaction × compile_tick.saturating_sub(last_delivery_tick)`
     — commit the legitimate un-committed **pre-compile** span;
  2. `last_delivery_tick = now` — the frozen window `[compile_tick, now]`
     contributes zero, which is the truth.
  `compile_tick` is `compilation_tick` off the `CompiledSegmentState` being
  `take()`n; both inputs are persisted, so save-while-compiled → restore →
  decompile-later works from archived fields alone. Skipping step 1 strands
  the counter **below** the consumer cursors (which can sit the entire
  pre-compile lag ahead), and post-decompile flushes compute
  `delivered.saturating_sub(last_observed)` (`buffers.rs:520`) = 0 — real
  fill silently swallowed until the destroyed span is repaid (compile at tick
  1000 after 1000 steady ticks ⇒ ~1000 ticks of stalled consumers). Step 1
  makes the post-rebase counter ≥ every cursor, and the first post-decompile
  flush delta is exactly `sat × elapsed-since-decompile`. Both decompile
  paths keep their semantics (`AbortBeforeApply`: same-tick interpreted
  re-run sees elapsed 0; `DecompileAfterApply`: resumes next tick at +1).
  Also review the remaining tick-stamped fields (`current_tick`,
  `regime_transition_tick`, drain-rate snapshots) — rebase any that would
  misbehave across a gap; they are stats/UX, but be deliberate.

**The P1 oracle must be two-sided** — the phantom-only oracle passes under the
broken commit-nothing rebase: (a) **no window-span contribution** — the first
post-decompile flush delta legitimately contains the owed pre-compile span
(for cursors whose last flush preceded the compile tick) plus any banked
sub-fill residue plus `sat × elapsed-since-decompile`, but nothing
attributable to the frozen window; pin the fixture (last flush exactly at the
compile tick, `tpc` dividing evenly) so the expected delta reduces to
`sat × elapsed-since-decompile` — an unpinned equality assert would fail a
CORRECT implementation; AND (b) no stall (fill resumes at nominal
immediately; this arm fails under commit-nothing). Neuter each half to prove
both.

No archived **shape** changes (the rebase mutates values of existing fields) —
SAVE stays 41. `state_hash` sees identical values on both peers because
decompile is deterministic sim-internal logic.

### D3 — The per-network sustainability law

For every fluid network `N` in the segment (all segment-local; each carries a
single `fluid_type`), over **live** attached rows:

- `C` = Σ consumer rates, `P` = Σ factory-producer rates — exact rationals
  `vpc/tpc` from the buffer SoA rows (cross-multiplication accumulation, the
  `ThroughputRate` pattern from item balance — **not** the ceiled fixed-point
  `fluid_rate_per_tick()` the live satisfaction model uses).
- `S` = Σ attached passive-source rates (`rate/1`, exact).
- **Law:** if `P > 0` → require `S + P == C` exactly; reject surplus and
  deficit (`FluidNetworkUnbalanced { networks }`). If `P == 0` → require
  `S ≥ C` (deficit rejects; source surplus is benign — the source stalls
  against pool capacity, consumers stay at nominal, no factory is affected).

Derivation (why producer surplus rejects but source surplus doesn't): pool
capacity is finite (tanks add capacity but hold no fluid). Net inflow > 0
eventually fills the pool; passive sources take deposit priority
(`passive_surplus_per_tick`), so surplus backs up into **factory producer
buffers** → those factories output-block and stall their whole item cycle →
interpreted throughput sinks below nominal while compiled would run at nominal
forever — a real conservation divergence, same class as item surplus. A pure
source surplus (`P == 0`) stalls only the infinite source (`passive_stalled`),
which nothing observes. Deficit (`S + P < C`) means interpreted brownouts
(satisfaction < 1024 scales consumer fill down) — compiled-at-nominal
overdraws. Tanks are ignored by the law (capacity, not contents); a tank
cannot fund a deficit forever, and with exact balance the pool is static so
capacity is irrelevant.

**Static pool-capacity clause** (review round 1, internal): rate balance is
not sufficient when `P > 0` — the pool is the transfer medium, and producer
deposits are space-capped by
`factory_space = pool_capacity − pool_level − passive_surplus`
(`segment/fluid.rs:238-242`). A tankless (`pool_capacity == 0`) `P > 0`
network can never drain a producer buffer: producers output-block permanently
in interpreted while compiled would run nominal. And D5's satisfaction check
does not reliably catch it (see D5). So: for every network with `P > 0`,
require `pool_capacity ≥ ceil(one tick of total inflow S + P)` — reject
`FluidPoolCapacityInsufficient { networks }`. The floor is a static
eligibility input (tank ops are non-exempt → coarse hook decompiles →
restore-assert safe). Marginal capacities above the floor self-regulate into
brownout, which D5 rejects at compile. The executor verifies the exact floor
constant against the deposit-before-withdraw phase order in
`run_fluid_post_execution` with a targeted interpreted test (tankless line
stalls; ~1× inflow capacity brownouts; 2× sustains).

**Basis-pinning** (review round 1, internal): the law reads rates from buffer
SoA rows while D1 classification reads `FactoryConfig.fluid_inputs/outputs` —
two bases that can disagree (a `deactivate()`d-but-attached row keeps its
network with `vpc = 0`, `buffers.rs:447-458`). Enumerate rows via factory
ownership (`FactoryArrays::fluid_consumer_ids`/`fluid_producer_ids`) and
`debug_assert!` config↔row coherence so the bases cannot silently diverge.

Fluid balance is **per-network, independent of the item flow components** —
fluid connectivity is the node graph, not `graph_edges`, and the two domains
compose because each is independently exact. Multiple fluid networks per
segment are fine (no fluid analog of `MultipleNetworksInCompiledSegment`:
that constraint exists because `run_compiled` reads ONE pinned power network's
satisfaction; compiled execution reads no fluid state at all).

### D4 — Classification refinement: pure-fluid factories

A factory whose recipe has fluid I/O but **zero item inputs and zero item
outputs** (fluid-to-fluid converter) has no belt edges, so `FlowGraph` sees an
isolated node → today that classifies graph-source ∪ graph-dest → executed →
D1 would reject it. But such a factory has nothing to externally attribute (no
item side at all): exclude **fluid-bearing, item-recipe-free** factories from
the source/dest executed terms so they classify intermediate (storage-touch
and generator terms still apply and still force D1 rejection). Scope the
exclusion to fluid-bearing factories only — degenerate no-item-no-fluid
factories keep today's behavior. Fallback if design review balks: reject
pure-fluid factories outright in v1 (`FluidExecutedFactoriesInCompiledSegment`)
and note the limitation; the law and D2 are unaffected.

### D5 — Readiness: full satisfaction + attached ports

- Every network with ≥ 1 attached consumer row requires
  `current_satisfaction ≥ FLUID_SCALE` at compile
  (`FluidNetworkUnsatisfied { networks }`) — the fluid mirror of
  `FactoryOffline`: satisfaction is exactly 1024 in the pool-covered regime and
  uncapped above it in surplus, so `≥` is "consumers currently sustained at
  nominal". This also catches the ceil-adverse edge (exact rational balance
  whose ceiled fixed-point rates read as deficit while the pool is empty).
  Satisfaction is frozen while compiled (only `update()`/rate reports mutate
  it), so this input is restore-assert invariant. **Necessary, not
  sufficient** (review round 1): the `total_cons == 0` arm returns a vacuous
  `FLUID_SCALE` whenever `total_prod > 0 || pool > 0` (`network.rs:726-732`),
  so an idle-consumers-at-compile network reads 1024 regardless of
  sustainability — the D3 law + capacity clause carry sustainability;
  readiness catches mid-brownout and marginal-capacity networks.
- Any live factory fluid buffer row (consumer or producer) with
  `network_ids[i] == FluidNetworkId::NONE` rejects
  (`FluidPortDetached { factories }`): a detached consumer never fills → the
  factory never cycles in interpreted; a detached producer eventually
  output-blocks. Both diverge from compiled-at-nominal.
- Power-side readiness is already covered: fluid factories are ordinary
  powered factories, so the existing `FactoryOffline` clause applies untouched
  (an idle fluid-starved consumer is power-offline → already rejects). Do not
  special-case.

### D6 — Wire surface

`ValidationError`: rename `FluidFactoriesInCompiledSegment` →
`FluidExecutedFactoriesInCompiledSegment`; add `FluidNetworkUnbalanced`,
`FluidNetworkUnsatisfied`, `FluidPoolCapacityInsufficient` (all three
`{ networks: Vec<FluidNetworkId> }`),
`FluidPortDetached { factories: Vec<FactoryId> }`. Mirror each in
`CompileRejectionKind` (the exhaustive `rejection_kind()` mapping makes the
compiler enforce this). Reshaping the kind enum is a wire change →
**PROTOCOL 50→51** (one bump in P1 — #143 took 50; breaking is fine — BuildCompat rejects
mixed builds). `WorldRef::can_compile` (`world/view.rs:219-227`) needs no
signature change — new variants flow through the `Vec<ValidationError>`.

### D7 — What does NOT change

`run_compiled` (no fluid pass, no new pre-checks), `CompiledOutcome`,
`DecompileReason` (no fluid variant — nothing fluid can fail at runtime while
frozen), `CompiledSegmentState` (no fluid fields → SAVE 41 stays), the
depletion horizon (item-only remains correct: v1 has no external fluid
inputs), the exemption set (no fluid op is content-only/attribution-invariant;
all 14 fluid ops keep decompiling via the coarse hook), the wave-head ordering,
SPATIAL 40.

### D8 — Eligibility invariance (maintenance clause 3), input by input

New validator inputs and why each is invariant-or-decompiles on a live
compiled segment:

| Input | Mutation path | Covered by |
|---|---|---|
| `FactoryConfig.fluid_inputs/outputs` | recipe/config ops (`Resize`/`ResizeFluid`), factory add/remove | coarse hook (`commit_inner`) |
| Buffer rows (vpc/tpc/type/liveness/`network_ids`) | the 14 fluid `SegmentOp`s, factory ops | coarse hook |
| Node graph connectivity (merge/split) | `ConnectFluidNodes`/`Disconnect…` etc. — segment-tier ops, applied inside `commit_inner` (fluid has **no** world-tier bypass like power's `remap_power_network`) | coarse hook |
| Passive source rate/attachment | fluid ops (no rate-mutating op exists beyond add/attach) | coarse hook |
| `pool_capacity` (the D3 floor input) | `AddTank`/`RemoveTank` | coarse hook |
| `current_satisfaction` | `update()`/rate reports (interpreted only) + merge/split `flush_satisfaction` (op-gated) | frozen while compiled |

**The hole: the direct imperative API.** `fluid_api.rs` public mutators
(`connect_fluid_nodes`, `add_tank`, `connect_fluid_input`, …) mutate without
`commit_inner`, so they bypass the coarse hook — a direct call on a compiled
segment would silently falsify eligibility and can fire the restore assert on
a legitimate save. P2 audits every such ingress and applies the chosen posture
(§9 Q2): default = `debug_assert!(!segment.is_compiled())` in each direct
fluid mutator + an api-guide note (the sanctioned wire/batch path already
decompiles; direct mutators are the legacy/test lane per repo policy). If the
audit finds the same hole for **item** topology mutators (pre-existing #217
exposure), report it to the user before folding any fix in — likely a separate
targeted commit.

### D9 — Client render freeze (BOTH fluid caches)

Two client caches extrapolate past their last sync with unbounded `elapsed`:

- `FluidBufferCacheEntry` — `level + elapsed × fill_rate` clamped only by
  capacity (`fluid_buffer_cache.rs:215-259`): machines would render phantom
  fill climbing to full.
- `FluidNetworkCacheEntry` (`fluid_network_cache.rs:74`, review round 1,
  Codex) — `pool_level + elapsed × pool_rate_per_tick`: tanks/pool gauges
  would drift the same way.

Fix both on the sync side, mirroring the frozen-render story
(`sync_executed_factories` bits), but note the two caches have **different
sync triggers** (review round 2):

- The **buffer cache** is factory-keyed and dirty-driven: sync writes
  `fill_rate = 0.0` / `drain_rate = 0.0` when the owning segment
  `is_compiled()`. Decompile side is free (the wake loops mark factories
  dirty via the wake=mark-dirty contract); the compile side needs a one-shot
  dirty-mark of fluid-bearing factories colocated with the compile apply
  (find the site next to where `compile()` returns in the commit path).
- The **network-pool cache** is NOT dirty-driven — `sync_fluid_network_pools`
  re-syncs every observed network every tick (`services.rs:664-707`). Its
  gate therefore lives in that per-tick sync (`is_compiled()` →
  `pool_rate_per_tick = 0.0`), which also self-heals at decompile on the
  first post-decompile sync. No one-shot network mark exists or is needed —
  do not hunt for a network dirty channel.

Levels come from the D2-frozen reads, so they are already freeze-correct.
The P3 bidirectional render test covers **both** caches (the `b441133`
lesson: render projections have their own disposition matrix).

## 5. Phase breakdown (one Opus session ≈ one commit, each green through the full pre-commit gate)

### P1 — the sound core: validator + counter fix

- D2 both halves: the narrow observation clamp (evaluate at
  `compilation_tick` while compiled — covers the restore-while-compiled
  empty-cache path; the live path is already cache-frozen, see D2) +
  `rebase_across_freeze` (commit-then-rebase) in the `decompile` funnel. The
  only out-of-`run_batched` counter callers are the op-gated attach paths —
  verify that claim with a grep, but do not add clamps there.
- D1/D3/D4/D5 in `validate_compilation_eligibility`: narrowed executed-fluid
  check, per-network law (exact rationals, factory-ownership row basis +
  coherence debug-assert), the static pool-capacity floor, satisfaction +
  detached-port readiness, pure-fluid classification refinement.
- D6 wire surface: variant rename + 4 new variants + `CompileRejectionKind`
  mirror + PROTOCOL 50→51 (changelog entries per house pattern; #143 took 50).
- Tests (in `tests/execution/compiled_mode.rs`, existing naming style):
  bidirectional eligibility (each new reject variant + its exoneration twin),
  law matrix (P==C accepts; P-surplus/deficit/source-deficit reject;
  `P==0 ∧ S>C` accepts; multi-network independence; tank-present balanced
  accepts; tankless `P>0` rejects on the capacity floor; ceil-adverse `tpc=3`
  case), the **two-sided** D2 regression (compile → N ticks →
  `flushed_consumer_level` static → decompile → first flush has zero
  window-span contribution AND fill resumes at nominal immediately — pin the
  fixture per D2 (last flush at the compile tick, evenly-dividing `tpc`);
  neuter each half: the phantom arm fails under no-rebase, the resume arm
  fails under commit-nothing), pure-fluid converter accept (or reject, per
  §9 Q1 outcome).
- Gate: full pre-commit + `cargo nextest run --all-features` — **all existing
  parity goldens byte-identical** (no interpreted-path behavior change;
  `compiled_deep_chain_*` unchanged since fluid-free segments never hit the
  new code).

### P2 — invariance audit + backstops

- D8 audit: enumerate every mutation ingress that can touch a fluid
  eligibility input outside `commit_inner`; apply the §9 Q2 posture; document
  the outcome in the plan file. Verify merge/split have no non-op callers.
- Extend the compiled-coherence sanity block (`segment/sanity.rs:167-252`):
  no executed factory has fluid I/O; every intermediate's fluid rows have
  attached networks. The restore-only eligibility assert
  (`debug_assert_restored_compiled_eligibility`) covers the rest by re-running
  the now-fluid-aware validator — add a crate-internal corrupt-archive test in
  `restore_tests.rs` (fluid-flavored corruption → hard-fail), mirroring the
  existing pair.
- Review `FluidNetwork` tick-stamped fields across a compiled gap
  (`regime_transition_tick`, drain snapshots) — rebase in D2's method or
  document why stale is harmless.

### P3 — oracles, lockstep, parity, render

- Conservation twins (the load-bearing oracle, pattern of
  `deep_chain_conservation_with_frozen_intermediates`): an item chain with a
  fluid-coupled intermediate stage (boiler-style: item in, fluid in from a
  source network, item out) — compiled-vs-interpreted exact net-inventory
  match, frozen pools/buffers asserted static during the window, equality
  holds through decompile + resumed interpreted run. A second twin with a
  factory-producer fluid loop (`P == C`, no source).
- Lockstep: fluid-segment compile via wire op in
  `factory-server/tests/client_server_integration.rs` (+ listen-host twin) —
  byte-identity while compiled and across decompile.
- Parity: new golden scenario `parity/compiled.rs` (fluid chain: compile →
  run → save/restore → decompile → interpreted; seq + par4) — additive
  goldens, existing goldens byte-identical.
- D9 render freeze for **both** client fluid caches + bidirectional test
  (projected buffer levels AND pool level static while compiled, resume after
  decompile; fails with either cache's rate-zeroing neutered).
- Save/restore-while-compiled round-trip with fluid state
  (`factory-drone/tests/world/snapshot.rs` pattern).

### P4 — docs + close

- `docs/claude/compiled-mode.md`: replace the "fluid I/O anywhere" reject
  bullet with the fluid contract (law, readiness, D2 freeze semantics, D9),
  update the forward-work map (#222 closed; #228; the executed-fluid
  follow-up), extend the maintenance clause if new seams warrant.
- `docs/claude/architecture.md` fluid section: one line on compiled
  interaction. CLAUDE.md pointer refresh; prune this plan per
  `docs/plans/README.md` lifecycle; close #222 with the workstream summary;
  file the executed-fluid follow-up issue (v2: `ExternalFluid*` carriers,
  fluid horizon term, steam-generator segments — the #221 sibling).

## 6. Test matrix (summary — P1/P3 sections carry the details)

| Class | Must cover |
|---|---|
| Eligibility accepts | balanced `P==C`; source-covered `P==0 ∧ S≥C`; multi-network; tanks present; pure-fluid converter (per Q1) |
| Eligibility rejects (each bidirectional) | executed-with-fluid (storage-touch AND generator arms); P-surplus; deficit; source-deficit; tankless `P>0` (capacity floor); detached port; satisfaction<1024 at compile |
| D2 freeze (two-sided) | flushed levels static during window; no window-span contribution at decompile flush AND nominal fill resumes immediately (no stall); save-while-compiled → restore → decompile |
| Conservation | compiled-vs-interpreted net-item equality with fluid intermediates (two topologies) |
| Lockstep / parity | wire-op compile byte-identity (networked + listen-host); new seq+par4 goldens; existing goldens byte-identical every phase |
| Render | BOTH fluid caches (buffer + network pool) frozen while compiled, resume on decompile (bidirectional) |
| Restore backstop | fluid-corrupt compiled archive hard-fails under sanity-check |

## 7. Versions / parity / gates

- **PROTOCOL 50→51** (P1: `CompileRejectionKind` reshape + additions; #143 took 50 — re-read the constant at session start).
  **SAVE 41 unchanged** (no archived shape changes — D2 mutates values only).
  **SPATIAL 40 untouched.**
- Existing parity goldens (incl. `compiled_deep_chain_*`) byte-identical at
  every phase; new fluid goldens additive in P3. `wake_traj` byte-identical
  (no interpreted wake-path changes; D2 schedules no wakes).
- Every commit: the full pre-commit gate, plus explicit
  `cargo nextest run --all-features` (the sanity-check gate **skips** the
  parity/wake goldens — they are `--features wake-trace`/`--all-features`
  gated).

## 8. Executor pitfalls

- Re-anchor before editing: `grep -n 'FluidFactoriesInCompiledSegment' crates/factory-core/src/world/validation.rs`,
  `grep -rn 'fn fluid_delivered' crates/factory-core/src/fluid/network.rs`,
  `grep -rn 'fluid_delivered(' crates/factory-core/src` (the D2 seam list).
- The delivery counter is **lazily committed** (commit only inside
  `recalculate_satisfaction`, unbounded lag in steady state). Any rebase must
  FIRST commit up to `compilation_tick` — a commit-nothing rebase strands the
  counter below consumer cursors and reintroduces the round-1 BLOCKING
  (post-decompile fill stall). Conversely, do not hunt "live phantom reads":
  the `Skip`'d per-tick cache already freezes them (D2); the narrow clamp
  exists for the restore-while-compiled empty-cache path only.
- The law uses **exact rationals** (`ThroughputRate`-style cross-mult over
  `vpc/tpc` and source `rate/1`). Never `fluid_rate_per_tick()` — its `ceil`
  breaks exactness (that's also why D5's satisfaction check exists).
- Satisfaction semantics: exactly 1024 in the pool-covered regime, uncapped
  above in surplus, `< 1024` only in brownout. Readiness is `≥ FLUID_SCALE`.
- Keep `FluidNetwork` compiled-agnostic: clamps live in `Segment`-level
  helpers; the scrub is a plain method taking a tick.
- The two decompile outcome paths must keep their tick semantics
  (`AbortBeforeApply` = same-tick interpreted re-run — the scrub makes
  elapsed 0, which is exactly right; `DecompileAfterApply` = tick consumed).
  All decompile work goes through the single `Segment::decompile` funnel.
- `FactoryOffline` already covers power-offline fluid factories — compose,
  don't duplicate.
- Test homes: integration in `tests/execution/compiled_mode.rs`; the
  corrupt-archive test is crate-internal (`src/world/segment/restore_tests.rs`,
  sanity-check-gated). Non-vacuous discipline: every reject test has an
  exoneration twin; the D2 and D9 regressions must fail when neutered.
- No `#222` stamps in new code comments (NOW + LATER rule); `.tmp/` for any
  reviewer payloads.

## 9. Locked defaults (presented to both review rounds as decided; unchallenged)

1. **D4**: accept the pure-fluid classification refinement, or fall back to
   rejecting item-recipe-free fluid factories in v1?
2. **D8 posture**: `debug_assert!(!is_compiled())` in direct fluid mutators
   (default), or full decompile-at-source hooks? And if the audit finds the
   same exposure for item-topology direct mutators, fix here or file?
3. **D6 naming**: rename-and-reshape (default; breaking OK) vs append-only
   variants?
4. **D5**: is `satisfaction ≥ FLUID_SCALE` at compile enough, or require a
   pool-level floor (e.g. one cycle's consumption) against exact-balance
   oscillation? Default: no floor — nominal-rate execution is already the
   contract (#224 class); document instead.
5. Timing of the executed-fluid follow-up issue: file at P4 landing (default,
   #217 precedent) or now?

## 10. Forward work (file at landing)

- **Executed-with-fluid factories** (the #221 sibling): `ExternalFluid*`
  attribution, runtime fluid drain/fill + pre-checks, a fluid depletion-horizon
  term, steam-generator segments.
- **#228** cross-segment compiled flow (already filed; #210-gated).
- **Core-fluid conservation quirk** (review round 1, internal — pre-existing
  substrate, NOT introduced or worsened by this plan): interpreted fluid can
  mint when the pool cannot cover accrued fills — the uncapped surplus
  satisfaction arm is not pool-gated (`network.rs:733-741`, contra the module
  doc) and the phase-2 withdrawal min-clamps to `pool_level` with no
  charge-back (`segment/fluid.rs:269-277`), so a `P==0, S≥C`, capacity-0
  network sustains consumers on minted fluid. v1 compiled-fluid is not made
  unsound by it (throughput matches interpreted); file as a core-fluid issue.
- Anything the D8 audit surfaces on the item side.

## 11. P1 as-landed notes (2026-07-07)

**What landed.** All of the §5 P1 scope: the D1/D3/D4/D5 fluid guards in
`validate_compilation_eligibility` (new `validate_fluid_networks` +
`is_pure_fluid_converter` helpers in `world/validation.rs`), the D2 counter
freeze (`FluidNetwork::rebase_across_freeze` + the `Segment::decompile`
rebase loop + the `flushed_consumer_level` compile-tick clamp + the
`FluidConsumerBufferArrays::level_flushed_with` single-value companion), and the
D6 wire surface (variant rename + 4 new `ValidationError` variants + their
`CompileRejectionKind` mirror + `rejection_kind`/`Display` arms; `PROTOCOL`
50→51). Tests: 13 new in `tests/execution/compiled_mode.rs` + the renamed
assertion in `tests/world/fluid.rs`.

**Locked-default outcomes (§9).** Q1/D4: **accepted** the pure-fluid
classification refinement (item-recipe-free fluid factories classify
intermediate). Q3/D6: **rename-and-reshape** taken (breaking OK). Q4/D5: **no
pool-level floor** — `satisfaction ≥ FLUID_SCALE` is the readiness bar. Q2/D8
(direct-mutator posture) and Q5 (executed-fluid follow-up issue) are **P2/P4
scope**, untouched here.

**Grounding divergence 1 — the D3 pool-capacity floor is unreachable via the
sanctioned attach path, but kept by decision.** Attaching a fluid producer adds
its `vpc` as pool capacity (`fluid_api.rs:1150`) and attaching a passive source
adds its `rate` (`fluid_api.rs:957`), so `pool_capacity = Σvpc_p + Σsource_rate
+ tanks ≥ P + S ≥ ceil(S+P)` — the floor `pool_capacity ≥ ceil(one tick of
inflow)` can never fail through the public API (the plan's and both reviewers'
"tankless `pool_capacity == 0`" premise is architecturally impossible; a
producer's own output buffer IS its one-cycle tank). **Decision (user, this
session): keep the floor + `FluidPoolCapacityInsufficient` variant as designed.**
Rationale: the floor validates the *stored* `pool_capacity` — the value the
compiled rebase/deposit math actually consumes — and it IS reachable via the
substrate-staleness class where in-place `vpc`-rewrite / ResizeFluid-shrink leave
the stored value stale (filed **#229**, which confirms the reachability with a
wire-API counterexample). The floor stays even once #229 is fixed (cheap
belt-and-suspenders in a fixed world). The P1 test forces the condition directly
with `remove_tank_capacity` to keep coverage substrate-bug-independent —
converting the variant from assumed-unreachable to **tested-reachable**.
Substrate bookkeeping is **not** fixed here (outside the #222 validator-relaxation
mandate); #229 carries the fix sketch.

**Grounding divergence 2 — the D2 "resume" arm is masked; exact counter
equality is the reliable two-sided oracle.** The plan's arm (b) ("no stall — fill
resumes at nominal") is not a reliable discriminator: when a fluid-starved
consumer goes offline, `sync_consumer_delivery` (`scalar_exec.rs:407`) re-syncs
its cursor down to the stranded counter, self-healing a visible multi-tick stall
— so a raw-buffer-level "resumes" observation passes even under the broken
commit-nothing rebase. The P1 D2 regression therefore centers on the **exact
counter equality** at decompile (`fluid_delivered(now) == counter_at_compile`),
which IS genuinely two-sided: verified to fail under *no-rebase* (counter too
high by the frozen-window span — phantom) AND under *commit-nothing* (counter too
low by the dropped pre-compile span — the conservation loss that the offline
resync cannot repair). Both neuters were run and confirmed to fail this
assertion.

**Implementation note — pure-fluid converters are inert at runtime.** An
item-recipe-free fluid factory never wakes (a pre-existing wake-scheduling gap,
NOT introduced by #222), so the converter-based eligibility fixtures exercise the
validator's reading of *static* config/network state only. The D2 counter test
therefore uses a real, item-driven boiler chain (source → intermediate-with-WATER
→ sink) so the consumer actively cycles and drains fluid. The realistic
compiled-fluid target (item + fluid production) is unaffected.

**Seams touched (P2 invariance-audit inputs).** `world/validation.rs`
(validator + 2 helpers + 4 variants), `fluid/network.rs`
(`rebase_across_freeze`), `fluid/buffers.rs` (`level_flushed_with` +
`consumer_level_flushed_with`), `world/segment.rs` (decompile rebase loop),
`world/segment/fluid.rs` (`flushed_consumer_level` clamp), `factory-protocol`
(version + changelog). No `CompiledSegmentState` field change; SAVE 41 unchanged.

## 12. P2 as-landed notes (2026-07-07)

**What landed.** All of the §5 P2 scope: the D8 invariance audit + direct-mutator
guards, the compiled-coherence sanity extension (§11e), the fluid-corrupt restore
test, and the `FluidNetwork` tick-stamped-field review. No version bumps — P2 is
`debug_assert!`s + docs + tests, no wire/save/hash change. Gate green (§ status
header).

**Grounding divergence — the D8 fluid hole is mostly closed already.** The plan
(grounded at `1324c38`) premised that the direct fluid mutators
(`connect_fluid_nodes`, `add_tank`, `connect_fluid_input`, node/source
add/remove/attach/detach — ~14 methods) mutate the segment in place, bypassing
`commit_inner`. **As of HEAD they do not:** each of those builds a
`SegmentMutationBatch` and commits via `commit_segment_batch` → `commit_inner` →
the coarse decompile hook, so they **already decompile** a compiled segment
(verified by reading each body — e.g. `Universe::connect_fluid_nodes`
`fluid_api.rs:2006` is a batch shim). An intervening refactor closed the bulk of
the D8 hole. The residual direct-mutation surface is:

- **2 facade-exposed** (`WorldMut` → `Universe::*`, lock-and-mutate, no batch):
  `connect_factory_fluid_ports` (node graph + buffer `network_ids`) and
  `flush_fluid_network` (pool/type/satisfaction).
- **9 crate-internal test-lane helpers** reachable via `world_mut().universe_mut()`
  and used by integration tests to build fluid setups directly:
  `attach_fluid_input_to_network` / `detach_fluid_input` /
  `attach_fluid_output_to_network` / `detach_fluid_output` (buffer `network_ids`
  + merge), `add_tank_capacity` / `remove_tank_capacity` (pool capacity),
  `add_passive_production_to_network` / `remove_passive_production_from_network`
  (online rates), `add_fluid_to_pool` (pool level).

All 11 got the §9 Q2 **default** posture: a shared
`debug_assert_fluid_direct_not_compiled(&segment, op)` helper called right after
the segment lock (`fluid_api.rs`). `Universe::set_fluid_type` is `#[cfg(test)]` →
skipped. `insert_fluid_network` / `add_fluid_network` / `remove_fluid_network`
(network CRUD) are **not** guarded — `insert_fluid_network` serves the
client-sync/restore path (a compiled segment's networks restore through it), and
minting/removing an *empty* network doesn't falsify eligibility. Api-guide note
added.

**Item + power topology have no direct hole (nothing to report).** The plan's
D8 asked to report any *item*-topology direct-mutator exposure before folding a
fix. There is none: item/storage topology has **no direct `Universe::*` shims** —
everything routes through `commit_segment_batch` (`view.rs` even documents the
deliberate absence of storage write shims). The adjacent **power** topology
mutators (`attach_to_power_node`, `detach_from_power`, `connect_power_nodes`,
`disconnect_power_nodes`) bypass `commit_inner` **but decompile at source** via
the shared `sync_factory_network` / `sync_network_merge` /
`reconcile_node_removal_split` helpers (the #217 `PowerTopologyChanged` hook,
already documented in `compiled-mode.md`'s decompile-reason table). Verified by
tracing each mutator into its helper — an initial "power looks exposed" read was
a false alarm from not following the call into `sync_factory_network`. So the
#217 direct-mutator coverage is complete on both the item (batch) and power
(decompile-at-source) sides; the fluid guards close the remaining lane.

**Merge/split callers verified (§5 P2 ask).** `connect_fluid_nodes_in_segment` /
`disconnect_fluid_nodes_in_segment` (the network merge/split choke points) are
reached only from (a) the batch apply path (`apply_fluid_node_{connect,
disconnect}` — behind the coarse hook) and (b) the now-guarded direct methods
(`connect_factory_fluid_ports`, the `attach_fluid_*` helpers). No unhooked,
unguarded caller.

**Sanity extension (§11e).** The compiled-coherence block (`segment/sanity.rs`)
now re-checks, on any compiled segment, that (D1) no *executed* factory carries
fluid I/O and (D5) every *intermediate* factory's fluid buffer rows are attached
— cheaper + more localized than the full re-validation the restore assert runs,
and it also covers the live post-compile window. Its passing path is exercised by
every compiled-fluid test; the identical D5 predicate's failing path is exercised
by the new restore test.

**Restore backstop.** Two crate-internal tests in `restore_tests.rs` mirror the
existing pair: `restored_eligible_fluid_compiled_segment_passes` (a source-funded
WATER converter, cloned out of a primed universe, passes) and
`restored_fluid_detached_port_compiled_segment_hard_fails` (detach the consumer
row → the restore assert hard-fails naming `FluidPortDetached`). The positive
twin proves the fixture is eligible pre-corruption, so the panic is caused by it.

**Tick-stamped field review (D2 §5 P2 ask).** `FluidNetwork::rebase_across_freeze`
already handles every tick-stamped field: `last_delivery_tick` and `current_tick`
are rebased to `now`; `regime_transition_tick` is cleared (recomputed fresh on
the first post-decompile `update()`). Confirmed the remaining fields are
static-or-self-healing across the gap and made the rebase doc comment deliberate
about it: `current_regime` is recomputed fresh by `update_regime` (reads only
pool/rates + the rebased `current_tick`, never the stale regime; runs
unconditionally, not `dirty`-gated); the drain-rate / satisfaction snapshots
self-heal on that same `update()` (current→previous copy); `pool_level` /
`pool_remainder` / the rate fields are correctly frozen (no fluid moved during
the window). No code change needed beyond the P1 method.

**Seams touched (P2).** `world/fluid_api.rs` (guard helper + 11 call sites),
`world/segment/sanity.rs` (§11e), `world/segment/restore_tests.rs` (fixture + 2
tests), `fluid/network.rs` (`rebase_across_freeze` doc), `docs/claude/api-guide.md`
(direct-mutator note). No production behavior change (all guards are
`debug_assert!`; the sanity/restore checks are `sanity-check`-gated).

## 13. P3 as-landed notes (2026-07-07)

**What landed.** All of the §5 P3 scope. The **one** code change is D9 — both
client fluid render caches freeze while a segment is compiled:

- **Buffer cache** (`factory-client/fluid_buffer_cache.rs`): `sync_from_segment`
  forces every consumer `fill_rate` and producer `drain_rate` to `0.0` when
  `segment.is_compiled()`. Levels come from the D2-frozen reads, so they were
  already correct; only the per-tick rates would drift.
- **Compile-side dirty poke** (`factory-core/world/segment.rs`, in
  `Segment::compile`): a one-shot `mark_factory_dirty` over every fluid-bearing
  factory (the collect-then-mark loop), so the dirty-driven buffer cache
  re-syncs at compile and picks up the zeroed rates. Symmetric with decompile's
  wake loop (`wake` folds in the dirty mark). `cache_tracking` is rkyv
  `Skip`ped, so this is `state_hash`-inert (existing + new parity goldens
  confirm byte-identity); it is a no-op on server-only builds.
- **Network-pool cache** (`factory-client/services.rs`,
  `sync_fluid_network_pools`): zeroes the pool rate when the network's segment
  `is_compiled()` (read via `universe.segment(net.segment).lock()`), inside the
  per-tick sync (this cache has no dirty channel), self-healing at decompile.

Tests added (all green, each bidirectionally verified where the plan asked):
conservation twins + the `tick_until_compiled` helper
(`compiled_mode.rs`: source-funded boiler `P==0,S==C` + producer-loop `P==C`),
the two-cache render-freeze test (`world_facade.rs`, both freeze gates
independently neuter-checked to fail), the two lockstep wire-op tests
(`client_server_integration.rs` + `listen_mode.rs`), the additive parity
goldens (`parity/compiled.rs` + `goldens/compiled_fluid_chain_{seq,par4}.txt`,
seq≡par4), and the save/restore-while-compiled roundtrip
(`world/snapshot.rs`).

**Decision 1 — the D9 compile-side dirty poke lives INSIDE `Segment::compile`,
not in the commit path.** The plan (§P3/D9) said "find the site next to where
`compile()` returns in the commit path." I put it inside `compile()` itself —
the single funnel every compile path routes through (wire op, direct
`.compile()`), exactly mirroring how `decompile()` marks dirty via its wake
loop. This is strictly more robust (one seam covers every caller) and does not
regress the commit path (the client's post-commit `apply_commit_cache_effects`
walks the same dirty bitmap the mark sets). Minor divergence, deliberate.

**Decision 2 — the network-pool `is_compiled` check is client-side, no core API
change.** The plan wanted the gate "in that per-tick sync." It reads
`is_compiled` by locking the network's segment through `universe.segment(...)`
— one extra short lock per observed network per tick (render-side, few tanks),
consistent with the two locks `fluid_network_stats`/`fluid_pool_rate_per_tick`
already take. No new `World`/`Universe` accessor; the render policy (rate→0)
stays entirely in the client.

**Decision 3 — lockstep fixtures use a pure-fluid converter; the active-fluid
byte-identity oracle is carried by parity + conservation + snapshot.** In the
powered client/server + listen-host harnesses, the compile applies
`min_apply_latency` ticks after submission, so an item-driven boiler's *executed*
factories (source/exit) would have to be mid-cycle at an apply tick I don't
directly control — fragile. A single source-funded pure-fluid WATER converter
has **no executed factories** (D4: an item-recipe-free fluid factory is an
isolated graph node → classifies intermediate), so it compiles on any satisfied,
attached instant — robust regardless of apply timing. Its runtime inertness (a
pre-existing wake gap, §11) is irrelevant to the lockstep ask: the fluid
networks/buffers/counter still replicate + freeze + rebase byte-identically
across peers, which is what the harness's per-tick `state_hash` +
per-world-checksum convergence asserts. The **active** WATER-consumption path
(delivery counter accumulating, `rebase_across_freeze` doing real work) is
exercised by the item-driven boiler in the conservation twins, the parity
golden, and the snapshot roundtrip, all of which have full tick control and can
compile at a `tick_until_compiled` mid-cycle instant.

**Test-crate reach.** The client/server integration harness's `build_harness`
gained an `after_add(&mut Universe, WorldId, SegmentId)` hook (existing callers
pass a no-op) so the fluid network can be wired on the authoritative universe
before clients resync-join. The listen-host twin uses the production fluid API
(`connect_fluid_input`, `add_tank`, `add_passive_fluid_source`) — no pool
pre-fill needed since a `total_cons == 0` (inert-consumer) network reads
`satisfaction == FLUID_SCALE` as soon as a passive source is attached.

**Seams touched (P3).** `factory-client/src/fluid_buffer_cache.rs` (freeze gate),
`factory-client/src/services.rs` (pool-cache freeze gate),
`factory-core/src/world/segment.rs` (`compile` dirty poke),
`factory-client/tests/world_facade.rs` (render test),
`factory-core/tests/execution/compiled_mode.rs` (2 conservation twins + 3
helpers), `factory-server/tests/client_server_integration.rs` (`after_add` hook
+ fluid harness + lockstep test), `factory-host/tests/listen_mode.rs` (lockstep
test), `factory-drone/tests/parity/compiled.rs` (+ 2 goldens),
`factory-drone/tests/world/snapshot.rs` (roundtrip). No version bumps; SAVE
41 / PROTOCOL 51 / SPATIAL 40 all unchanged.
