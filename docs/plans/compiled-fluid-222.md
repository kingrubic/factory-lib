# Compiled-mode fluid coverage (#222) — implementation plan

**Status: DRAFT — run the [design review](../claude/design-review.md) (constrained-mandate,
paired reviewers) on this plan before any implementation session.** §9 lists the
questions the review should settle.

Issue [#222](https://github.com/richkcho/factory-lib/issues/222) was rescoped
2026-07-06 to the fluid half only; the cross-segment half split to
[#228](https://github.com/richkcho/factory-lib/issues/228) (gated on the #210
coupling-law design). This plan makes fluid-touching segments compile-eligible.

Grounded in code as of `1324c38` (PROTOCOL 49 / SAVE 41 / SPATIAL 40). File:line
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

**One real runtime bug must be fixed for the freeze to be sound** (§4 D2): the
fluid delivery counter is time-extrapolated against the live tick, so a
compiled window would mint phantom consumer fill. Everything else is
validation, invariance plumbing, and render freeze.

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
| Client fluid cache (extrapolates) | `factory-client/src/fluid_buffer_cache.rs`: sync `:80-183`, query interpolation `:215-259` (`level + elapsed × fill_rate` — unbounded elapsed) |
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

`FluidNetwork::fluid_delivered(current_tick)` returns
`fluid_delivered + current_satisfaction × (current_tick − last_delivery_tick)`
(`network.rs:437-440`). While compiled, `update()` never runs, so
`last_delivery_tick` freezes at the compile tick — but `current_tick` keeps
advancing. Uncorrected, every read during the window (observation facades,
client sync via `flushed_consumer_level`) shows consumer buffers phantom-filling
at the frozen satisfaction rate, and the first interpreted flush after decompile
materializes the entire window's phantom delivery into buffer levels and then
withdraws it from the pool (`delivery_fill_totals`) — fluid the frozen producers
never made. Two-part fix, both deterministic on both peers:

- **Read-clamp at the segment seams**: while `compiled_state.is_some()`,
  segment-level readers evaluate the counter at
  `compiled_state.compilation_tick` instead of `current_tick`. Seams: the
  callers of `FluidNetwork::fluid_delivered` outside `run_batched` — enumerate
  by grep; known: `Segment::flushed_consumer_level` (`segment/fluid.rs:24-27`)
  and anything else feeding observation/client sync. Keep `FluidNetwork` itself
  compiled-agnostic — the clamp lives in `Segment` helpers, which can see
  `compiled_state`.
- **Baseline scrub at decompile**: in `Segment::decompile` (the single funnel,
  next to the wake loops), for every owned network call a new
  `FluidNetwork::rebase_delivery_baseline(current_tick)` — commit **nothing**,
  set `last_delivery_tick = tick` (and review the other tick-stamped fields:
  `current_tick`, `regime_transition_tick`, drain-rate snapshots — rebase any
  that would misbehave across a gap; they are stats/UX, but be deliberate).
  This makes the compiled window read as "no delivery occurred", which is the
  truth. Covers both decompile paths (`AbortBeforeApply` re-runs interpreted
  the same tick with elapsed=0; `DecompileAfterApply` resumes next tick), and
  the save-while-compiled → restore → decompile-later path for free.

No archived **shape** changes (the scrub mutates values of existing fields) —
SAVE stays 41. `state_hash` sees identical scrubbed values on both peers
because decompile is deterministic sim-internal logic.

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
  it), so this input is restore-assert invariant.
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
`FluidNetworkUnsatisfied` (both `{ networks: Vec<FluidNetworkId> }`),
`FluidPortDetached { factories: Vec<FactoryId> }`. Mirror each in
`CompileRejectionKind` (the exhaustive `rejection_kind()` mapping makes the
compiler enforce this). Reshaping the kind enum is a wire change →
**PROTOCOL 49→50** (one bump in P1; breaking is fine — BuildCompat rejects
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
| Passive source rate/attachment, tank capacity | fluid ops (no rate-mutating op exists beyond add/attach) | coarse hook |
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

### D9 — Client render freeze

`FluidBufferCacheEntry` queries extrapolate `level + elapsed × fill_rate`
clamped only by capacity (`fluid_buffer_cache.rs:215-259`), with `elapsed`
unbounded — a compiled segment's tanks/machines would render phantom fill
climbing to full. Fix on the sync side, mirroring the frozen-render story
(`sync_executed_factories` bits): when the owning segment `is_compiled()`,
`sync_from_segment` writes `fill_rate = 0.0` / `drain_rate = 0.0` (levels come
from the D2-clamped `flushed_consumer_level`, so they are already
freeze-correct), and both transitions force a resync — decompile side is free
(the wake loops mark factories dirty via the wake=mark-dirty contract);
compile side needs a one-shot dirty-mark of fluid-bearing factories colocated
with the compile apply (find the site next to where `compile()` returns in the
commit path). Bidirectional render test in P3 (the `b441133` lesson: render
projections have their own disposition matrix).

## 5. Phase breakdown (one Opus session ≈ one commit, each green through the full pre-commit gate)

### P1 — the sound core: validator + counter fix

- D2 both halves (read-clamp seams + `rebase_delivery_baseline` in the
  `decompile` funnel). Grep-enumerate every `fluid_delivered(` caller outside
  `run_batched` and clamp each.
- D1/D3/D4/D5 in `validate_compilation_eligibility`: narrowed executed-fluid
  check, per-network law (exact rationals), satisfaction + detached-port
  readiness, pure-fluid classification refinement.
- D6 wire surface: variant rename + 3 new variants + `CompileRejectionKind`
  mirror + PROTOCOL 49→50 (changelog entries per house pattern).
- Tests (in `tests/execution/compiled_mode.rs`, existing naming style):
  bidirectional eligibility (each new reject variant + its exoneration twin),
  law matrix (P==C accepts; P-surplus/deficit/source-deficit reject;
  `P==0 ∧ S>C` accepts; multi-network independence; tank-present balanced
  accepts; ceil-adverse `tpc=3` case), the D2 regression (compile → N ticks →
  `flushed_consumer_level` static → decompile → next flush adds **zero**
  phantom fill; must fail with the scrub neutered), pure-fluid converter
  accept (or reject, per §9 Q1 outcome).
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
- D9 render freeze + bidirectional test (projected fluid level static while
  compiled, resumes after decompile; fails with the rate-zeroing neutered).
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
| Eligibility rejects (each bidirectional) | executed-with-fluid (storage-touch AND generator arms); P-surplus; deficit; source-deficit; detached port; satisfaction<1024 at compile |
| D2 freeze | flushed levels static during window; zero phantom fill at decompile flush; save-while-compiled → restore → decompile |
| Conservation | compiled-vs-interpreted net-item equality with fluid intermediates (two topologies) |
| Lockstep / parity | wire-op compile byte-identity (networked + listen-host); new seq+par4 goldens; existing goldens byte-identical every phase |
| Render | fluid cache frozen while compiled, resumes on decompile (bidirectional) |
| Restore backstop | fluid-corrupt compiled archive hard-fails under sanity-check |

## 7. Versions / parity / gates

- **PROTOCOL 49→50** (P1: `CompileRejectionKind` reshape + additions).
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

## 9. Open questions for the design review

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
- Anything the D8 audit surfaces on the item side.
