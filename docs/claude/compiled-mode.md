# Compiled-mode segment execution

Compiled mode is a **user-initiated** optimisation (GH #217): a
segment whose flow is closed and balanced skips per-tick execution of its
entire intermediate layer — **both factories and belts** — and steps only its
boundary ("executed") factories. Net item production matches interpreted
execution; per-tick belt residency and frozen intermediate state deliberately
drift. The player compiles a segment they consider finished via a lockstep
wire op; the library validates eligibility (typed rejection) and decompiles
the moment any invariant fails at runtime. By default a decompile turns the
mode off until the player re-compiles (**one-shot**). A player may instead
compile **sticky** (`CompileSegment { sticky: true }`), which arms a persistent
"keep compiled" intent: the segment then deterministically re-attempts
compilation on a fixed cadence while decompiled and recompiles the tick it
passes, identically on every peer (GH #218 — see [Sticky-intent
compile](#sticky-intent-compile-deterministic-auto-recompile) below).

The implementation lives in:

- `crates/factory-core/src/world/compiled_state.rs` — `CompiledSegmentState`
  (rkyv-archived since P4), `DecompileReason`, `ExternalInput`,
  `ExternalOutput`.
- `crates/factory-core/src/world/segment.rs` — `Segment::{compile, decompile,
  can_compile, is_compiled}`, the `run()` dispatch, `run_compiled` (plan/apply
  passes + `CompiledOutcome`), the depletion-horizon sidecar, the
  decompile-event log.
- `crates/factory-core/src/world/validation.rs` — the eligibility validator
  chain under `validate_compilation_eligibility` (+ `CompileRejectionKind`,
  the compact wire mirror).
- `crates/factory-core/src/world/mutation.rs` — the coarse decompile hook +
  D5 exemption in `commit_inner`, the trailing compile-control category.
- `crates/factory-core/src/world/power_api.rs` — the power-topology decompile
  hooks (`sync_factory_network` + the two `remap_power_network` sites).
- `crates/factory-core/src/world/segment/sanity.rs` — compiled-coherence
  sanity block + the restore-only eligibility assert.

## Lifecycle

**Trigger = a replicated wire op OR the deterministic sticky attempt pass;
every decompile = deterministic sim-internal logic.** That split is what makes
the mode lockstep-safe: both peers compile at the same apply tick (the wire op)
or the same cadence tick (the sticky recompile — a pure function of replicated
state), and both peers hit every decompile trigger identically, so no compile
or decompile message exists on the wire.

- `SegmentOp::{CompileSegment, DecompileSegment}` ride the standard
  **Scheduled lane** (`segment_batch_floor`), landed PROTOCOL 47. They carry
  no entity refs: wire ingress/resolver passes are no-ops, and every other
  `SegmentOp` consumer (reconfig accept-gate, render overlay / pending-intent
  detectors, drone, dimensional) lets them fall through its `_ =>` arm —
  they are server-authoritative, applied on broadcast, **never locally
  predicted** (no ghost, no overlay projection, no reconfig lock, no
  accept-gate conflict row).
- **Compile applies strictly last in its batch** (a trailing
  `categorize_operations` category in `commit_inner`, before
  `finalize_commit`): a mutate-then-compile batch compiles against
  post-mutation topology. The eligibility validator builds its own
  `FlowGraph` from the arrays, so it is execution-order-independent;
  `finalize_commit`'s `recompute_execution_order` + `sanity_check` then run
  against the just-compiled segment.
- **Apply-time validation, typed per-op failure**: an ineligible
  `CompileSegment` fails per-op (#211 pattern) with
  `MutationError::CompileRejected { first, error_count }` carrying
  `CompileRejectionKind` — a compact wire mirror of `ValidationError`
  (`ValidationError::rejection_kind()` is the exhaustive mapping; a new
  validator error forces a new kind at compile time). The heavy
  `Vec<ValidationError>` never rides the wire; `WorldRef::can_compile` (a
  core facade method, reached by the client via `ClientWorldRef` deref — the
  `segment_entity_counts` pre-submit-validator pattern) returns the full
  error list for UI detail.
- **Both transitions are pushed events, both arms.** Every compiled→interpreted
  transition funnels through `Segment::decompile(reason)`, whose single
  event-push feeds a Skip'd `sync_decompile_events` log drained per tick into
  `ClientOutput::SegmentDecompiled { segment, reason }` (networked mirror)
  and `LocalClientEvent::SegmentDecompiled` (listen host) — **with one
  carve-out**: a *sticky-triggered* compile that aborts before apply on its
  **first tick** (a zero-lifetime window) suppresses its
  `SegmentCompiled`/`SegmentDecompiled` pair on both peers (both observe the
  same zero-lifetime deterministically; a pair for a compile that never
  survived a tick is pure noise). A `UserRequested` compile's pair is never
  suppressed. Symmetrically, every interpreted→compiled transition funnels
  through `Segment::compile(trigger)`'s push (past the already-compiled no-op
  guard) into a Skip'd `sync_compile_events` log →
  `ClientOutput::SegmentCompiled { segment, trigger }` /
  `LocalClientEvent::SegmentCompiled`, where `trigger` is `UserRequested`
  (a wire op) or `StickyRecompile` (the attempt pass).
  Both per-tick drains visit the `Universe::compiled_segments` index (#227) —
  populated at **two sanctioned compile sites** (the commit choke point AND the
  sticky attempt pass, each of which inserts on a successful compile; a raw
  `Segment::compile` on a universe-resident segment through neither site is
  unsupported for exactly this reason) plus the restore seams. The **compile
  drain runs first each tick** (it does not self-clean the index); the
  **decompile drain self-cleans** *after* taking a decompiled segment's events
  (never at decompile time, which would orphan the pending event) — so a
  segment that compiled AND decompiled the same tick surfaces both, and
  interpreted segments cost the drains nothing. The listen-host arms
  deliberately diverge from the networked-only ambient observational family
  (#223): a compile/decompile is the delayed lifecycle completion of a
  *user-initiated or sticky* op, so the feedback loop must reach the
  single-player embedder. Known cosmetic quirk: a mutate+compile batch on an
  already-compiled segment surfaces a decompile→recompile pair in one tick.

## Sticky-intent compile (deterministic auto-recompile)

GH #218. The one-shot model decays: any transient decompile leaves the segment
interpreted until a player re-issues `CompileSegment`. A **sticky** compile arms
a persistent intent so the segment self-heals — the sanctioned path back to
"auto" without a heuristic in core.

- **The intent flag** — `Segment.compile_intent: CompileIntent { OneShot,
  Sticky }`, a normal archived field (feeds `state_hash`; explicit
  `PartialEq`/`eq_diff` wiring) **NOT inside `compiled_state`** (it must survive
  decompile). Rides the welcome/full-resync `Segment` bundle wholesale —
  restore/late-join inherit it with no separate path. Semantics
  (`SegmentOp::CompileSegment { sticky: bool }` at the op arm): on a
  **successful** compile with `sticky: true` intent arms; on the
  **already-compiled no-op** path `sticky: true` **also** arms (upgrade-in-place
  — the no-op is a success); `sticky: false` **never disarms** (asymmetric — a
  plain re-compile someone else issues must not strip a player's intent); a
  **rejected** compile never arms (success-gated). `DecompileSegment` clears
  intent **unconditionally at the op arm, BEFORE** the possibly-no-op
  `Segment::decompile` — clearing inside `decompile` would skip the clear on an
  already-interpreted (mid-retry) sticky segment via the `take()` early return.
  Every *sim-internal* `DecompileReason` leaves intent set — that is the feature.
- **The candidate index + cadence** — `Universe.sticky_segments:
  BTreeSet<SegmentId>` (derived, non-hashed, `Skip`-class), maintained by a
  **post-commit reconcile-from-state** at the commit choke point
  (`commit_segment_locked` re-reads `compile_intent`: insert on `Sticky`, remove
  on `OneShot` — uniform across arm / disarm / partial-failure / no-op, and no
  `&mut Universe` reaches the segment-locked op arms) plus the same restore/
  install/teardown seams `compiled_segments` uses. The attempt fires only when
  `current_tick % STICKY_RECOMPILE_INTERVAL_TICKS == segment_id.idx() %
  STICKY_RECOMPILE_INTERVAL_TICKS` (`= 32`, 1 s at 32 TPS; the overflow-safe
  modular form — no `tick + stagger` sum; the per-segment stagger spreads
  validator work, both inputs replicated). Attempt timing is therefore a pure
  function of `(current_tick, segment_id, intent, is_compiled)` — restore/
  late-join land on the same next cadence tick as an uninterrupted peer.
- **The attempt gate (flap prevention)** — `Universe::attempt_sticky_recompiles`
  runs on both peers at a pinned position: **after every scheduled drain**
  (Segment / spatial-segment / ghost / power-topology) and **immediately before
  `CompositionDriver::run`** (server `execute_tick_impl`, client
  `tick_sim_inner`; the listen host reaches the server path). For each cadence-
  matching interpreted candidate it runs `Segment::attempt_sticky_compile`: full
  eligibility THEN **the same first-tick plan-pass pre-checks the runtime uses**
  (`Segment::compiled_plan_precheck`, shared verbatim with `run_compiled`).
  Eligibility alone under-gates — it excludes storage contents / power
  satisfaction / research caps, but `run_compiled`'s plan pass aborts on exactly
  those, and `compile()` itself only re-checks eligibility — so an
  eligibility-only attempt on a browned-out network would compile then
  `AbortBeforeApply`-decompile the same tick, forever. On success the pass
  compiles (`StickyRecompile`) **and inserts into `compiled_segments` itself**
  (the second sanctioned compile site — without it the self-healed segment's
  events strand). Candidates iterate in ascending `SegmentId`.
- **The irreducible residual** — the gate reads post-all-drains state, but three
  input classes mutate *inside* `CompositionDriver::run`, after the gate: the
  current tick's **power satisfaction** (computed at the wave head; the gate
  reads the previous tick's value), **wave-head effect deposits** (a drone
  deposit can shrink exit acceptance), and the segment-local **`research_blocked`
  mirror** (refreshed inside the core wave). A gate-passed attempt can therefore
  still abort the same tick; an input oscillation phase-locked to the cadence
  sustains it. Contained, all deterministic on both peers: the D3 post-all-drains
  position rules out anything *schedulable*; the **zero-lifetime suppression**
  (in `Segment::run`'s `AbortBeforeApply` arm — a sticky compile that aborts on
  its first tick retracts its still-undrained compile-event entry and skips the
  decompile push) makes the pair invisible; and the cost is one FlowGraph build +
  plan-pass abort per interval per phase-locked segment. The *steady* blocked
  cases (persistent brownout / empty source / full exit) are fully closed by the
  gate. Remedy for a permanently-dead sticky candidate = the opt-out.

## Eligibility (the validator chain)

`validate_compilation_eligibility` — conservative by design: **reject
anything the runtime cannot model**. Classification first, then the checks:

- **Executed** = graph-sources ∪ graph-dests ∪ power-generators ∪
  **factories with ≥1 storage edge**. The storage-touch term is load-bearing:
  external attribution and the drain/push machinery exist only for executed
  factories, so a storage-touching factory must *run* for its external I/O to
  happen (a `storage → factory → storage` pure converter is executed on both
  sides). Everything else is **intermediate** (frozen).
- **Per-item, per-flow-component exact balance over INTERNAL flow**: for
  every item type, each connected component of the intra-segment flow graph
  must have internal production == internal consumption (rational
  cross-multiplication; **surplus and deficit both reject**). A factory's
  externally-attributed I/O (declared `ExternalInput` drains /
  `ExternalOutput` pushes) is excluded from the equation — those flows are
  owned by the runtime drain/push + pre-checks + the depletion horizon.
  Storage-fed inputs are therefore legal: the storage is a finite reservoir,
  not a rate source.
- **Fan-out is demand-adaptive**: round-robin routers skip blocked outputs,
  so `produce 3 → consume 1 + consume 2` validates (component balance
  3 == 3).
- **Priority-bearing routers are admitted across a measured envelope (#220)**,
  not blanket-rejected. `validate_priority_router_eligibility` replaces the old
  `UnsupportedRouterMode` gate with three **starvation-shape** rules (all
  iteration anchored on edge/graph Vec order so the first wire-carried
  `CompileRejected` is peer-identical). Any priority port of *either* direction
  makes a router **priority-bearing**:
  - **R1** `PriorityOutputSinkStarvation` — an output edge of **any port
    kind** on a priority-bearing router targeting a storage while another
    output has demand: a priority output steals the sink branch in both buffer
    regimes, and a round-robin storage sibling absorbs real flow the model
    attributes as zero (the same 2× under-delivery its all-round-robin twin
    exhibits — but that twin is compilable *today*, whereas priority-bearing
    routers are newly admitted here, so the admitted class must reject the
    shape; round-robin-only routers keep the modeled baseline, tracked as the
    flow-model storage-share issue).
  - **R2** `PriorityOutputUnbackpressured` — a priority output to a factory
    whose per-item slot limit is unlimited for a *flowing* item
    (`SlotLimitConfig::get(item) == u16::MAX` — per-item, so an override is not
    false-accepted) with a demanded sibling: no back-pressure ⇒ the
    unlimited-buffer starvation regime.
  - **R3** — a priority output to a logistics `Port` with a demanded sibling
    reuses R2's variant (port back-pressure unmodeled; #221 owns the
    relaxation).

  Two former wake-cap rules (R4 `PriorityBranchThroughputExceeded`, a
  per-branch throughput cap of 1 item / 2 ticks, and R5
  `PriorityTargetContended`, a priority target with a second internal supplier)
  were **retired 2026-07-11** with the #62 router post-route self-wake fix (see
  the retirement note below). They gated a wake phase-lock that no longer
  exists: a single router branch used to phase-lock to a half-duty cycle on a
  one-item feed belt, and the self-wake (the router re-arms itself +1 after
  every routed tick) dissolves that cap. Routers now sustain full duty and
  interpreted matches the flow model's demand-adaptive attribution at steady
  state. Belt capacity remains bounded per edge by the #224 demand-attributed
  belt-flow check.

  The envelope is the measured-clean intersection — no priority sink-steal and
  finite back-pressure on priority targets:

  | Regime (per `router_priority_p0.rs`) | Priority behaviour |
  |---|---|
  | Finite buffers, back-pressured priority target | matches round-robin (admitted) |
  | Unlimited buffer on a priority target | priority steals the sibling (R2 rejects) |
  | Storage sink beside a demanded sibling on a priority-bearing router | priority-out steals it; an rr-out sibling silently absorbs half (R1, any output kind) |
  | Any single branch (including a full-duty ~1/t branch) | runs at full duty; interpreted == flow model (admitted; the retired R4 cap) |
  | Another internal supplier on a priority target | self-wake holds full duty; interpreted == flow model (admitted; the retired R5 rule) |

  The admitted-class equivalence is **steady-state**: a finite (or newly-raised)
  slot limit re-opens a buffer-fill transient during which interpreted branch
  rates dip; the R1/R2 rules bound the divergent *sustained* shapes and the
  config-raise hook (below) handles the raise case. Empirical grounding lives in
  `router_priority_p0.rs` (interpreted-only steady-state fixtures).
- **Per-edge demand-attributed belt capacity (#224)**: each belt must carry
  the rate that actually crosses it. `FlowGraph::assign_edge_flows` runs one
  flow model per item type — producing factories push their production onto
  internal outgoing edges, then each router splits its incoming flow
  **demand-adaptively** across its outputs (each takes `min(remaining, its
  downstream demand)` in `self.edges` Vec order; the round-robin
  back-pressure-and-spill semantics, not an even split) — and
  `validate_belt_throughput` checks the assigned flow against
  `throughput_capacity` (`BeltSpeedInsufficient`). Downstream demand is a
  **query-local**, cycle-safe reverse trace (`downstream_demand`, the exact
  discipline of `trace_upstream_production_inner`: a per-query never-removed
  visited set — counting each node once cuts cycles and dedups converging
  paths — a factory is a terminal sink at its `node_consumption`, a
  router/relay forwards the sum over its outgoing targets). Deliberately no
  cross-query memo: a demand computed under an active cycle cut is
  path-dependent, and caching it poisons sibling queries into under-assigned
  flow (false belt accepts); per-query tracing is poison-immune and stays
  polynomial on any graph. Factory→storage edges are external outputs (the
  storage absorbs the whole product, no per-item demand to attribute) so they
  carry the factory's total production. This closes the pre-#224 gap where router-output
  belts were assigned a bogus zero requirement, letting a belt-bottlenecked
  fan-out compile and run at nominal where interpreted would throttle. Rational
  `ThroughputRate` throughout; all output-producing iteration is anchored on
  the `self.edges` / `self.nodes` Vecs so the first (wire-carried) error is
  `HashMap`-order-independent. The coarse `validate_router_throughput`
  aggregate check is retained as a cheap pre-filter (subsumed by the per-edge
  model).
- **Readiness (steady state at compile)**: executed factories must be
  strictly mid-cycle (`remaining > 0`) with no `emission_pending` (else the
  completer predicate would phantom-emit on the first compiled tick);
  intermediates may be mid-cycle or cleanly startable; and **every
  power-consuming factory must be online** (`FactoryOffline` otherwise) —
  see the power contract below. A freshly-built, un-primed segment is not
  eligible; retry after it cycles.
- **Fluid (#222) — admitted on intermediates only, behind a per-network
  sustainability law** (`validate_fluid_networks`). Compiled execution
  freezes the whole fluid layer for free (`run_compiled` has zero fluid
  references), which is observationally sound iff every fluid-touching
  factory is a frozen *intermediate* and every network would have sustained
  its consumers at nominal forever:
  - An **executed** factory with fluid I/O rejects
    (`FluidExecutedFactoriesInCompiledSegment`) — real per-tick stepping
    would need `ExternalFluid*` attribution, fluid pre-checks, and a fluid
    horizon term (the v2 follow-up, #230; steam-generator segments live
    there). **Pure-fluid converters** (fluid I/O, zero item inputs AND
    outputs) are excluded from the graph-source/dest executed terms — an
    isolated `FlowGraph` node would otherwise force them executed; the
    storage-touch and generator terms still apply.
  - **The per-network law**, over exact `vpc/tpc` rationals (the
    `ThroughputRate` cross-mult pattern — never the ceiled
    `fluid_rate_per_tick`), rows enumerated by factory ownership with
    config↔row coherence debug-asserts: sources + producers must **exactly**
    equal consumers (`FluidNetworkUnbalanced`) for every network with any
    activity — with `P > 0` a surplus backs up into producer buffers and stalls
    their item cycles; with `P == 0` a surplus keeps filling the pool
    (`update_pool` fills from a passive source until it clamps at capacity)
    while compiled freezes `pool_level`, so the frozen pool diverges without
    bound; a deficit means interpreted brownouts that compiled-at-nominal would
    overdraw. So the law is uniformly `S + P == C` over **effective** demand
    (#233): an *inert* consumer — fluid input, no item I/O, no fluid outputs —
    never cycles at runtime (nothing drives its cycle), so its config demand
    counts as zero, and the activity gate (`S + P > 0 ∨ C > 0`) also rejects
    the degenerate source-only pool-fill network. Item-driven fluid
    intermediates and fluid-out converters cycle, so their demand is real.
    Tanks are capacity, not contents — they cannot fund a deficit.
  - **The stored pool-capacity floor** for producer-fed networks:
    `pool_capacity ≥ ceil(one tick of S + P)`
    (`FluidPoolCapacityInsufficient`) — the pool is the transfer medium, and
    the floor validates the **stored** value the decompile rebase consumes.
    Since the #229 fix the sanctioned mutation paths keep the stored value
    current (in-place vpc rewrites/deactivations ride
    `SetRecipeResult::attached_producer_vpc_deltas`; resize-shrinks shed the
    removed row's vpc; a `sanity-check` 6c audit asserts the tracked floor),
    so under-floor values arise only from raw
    `Universe::remove_tank_capacity` adjustments or corrupt bytes — the
    floor stays as the validator's independent soundness clause.
  - **Readiness**: every consumer-bearing network at full satisfaction at
    compile (`FluidNetworkUnsatisfied` below `FLUID_SCALE` — the fluid
    mirror of `FactoryOffline`, also catching the ceil-adverse edge where
    exact rational balance reads as fixed-point deficit), and every live
    fluid buffer row attached to a network (`FluidPortDetached`).
  - Multiple fluid networks per segment are fine — compiled execution reads
    no fluid state, so the single-power-network constraint has no fluid
    analog.
- **Rejected outright**: research-contributing
  *intermediates* (frozen research would silently stop accruing — executed
  factories accrue correctly); dangling graph edges (exactly one endpoint —
  the cross-segment / dead-end shape compiled mode cannot model,
  `CrossSegmentFlowInCompiledSegment`); mixed external+internal edges on one
  side of an executed factory (`MixedExternalInternalIO`) or two storages
  feeding one slot (`AmbiguousExternalIO`); an unwired recipe slot on an
  externally-attributed side (`InsufficientInput/OutputConnections`, #226:
  the slot has no edge, so it escapes both the mixed check and the balance
  domain — the runtime would silently drop the output / conjure the input;
  all-internal sides need no gate, an unwired slot there is a balance
  surplus/deficit); multiple power networks among the segment's powered
  factories.

## Runtime (`run_compiled`) and the conservation contract

The guarantee is on **net item inventory**, not tick-exact behaviour: after
`compile → tick* → decompile → tick*`, totals match interpreted execution
modulo frozen belt residency, frozen intermediate phases, and cycle-completion
timing.

Two passes per tick, split by `CompiledOutcome`:

- **Plan pass (pre-apply, atomic)**: check network satisfaction
  (`< 1024` → `NoPower` — full power is required; partial-power scaling does
  not exist), research caps (`ResearchCapped`), cumulative external-input
  availability (`SourceInputDepleted`) and external-output acceptance
  (`ExitOutputBlocked`). The output check is the whole tick's push set
  **replayed per storage in apply order** via `Storage::can_accept_all`: the
  scratch push sequence (`compiled_push_sequence`, one entry per completer
  output in completer × output order) is stable-sorted by `StorageId`, and each
  storage's contiguous run is replayed on a clone of that storage — sharing
  `push`'s exact fill logic so the verdict cannot drift from the executor, and
  replaying apply order so it is exact under slot filters (distinct item types
  contending for one shared slot fit in one order and overflow in another).
  This closes #225: a per-`(storage, item_type)` `can_accept` double-counts
  empty slots shared by two item types and admits a set that overflows in
  aggregate. Any failure → `AbortBeforeApply`: nothing has mutated, the segment
  decompiles and **interpreted execution runs this same tick**.
- **Apply pass**: advance the tick; executed factories decrement/restart
  (`remaining <= 1` restarts to `ticks_per_cycle`, so executed factories stay
  `remaining >= 1` between ticks — an invariant the restore assert relies
  on); completers drain `ExternalInput` storages and push `ExternalOutput`
  storages directly (buffers/belts are bypassed — internal flow is virtual),
  accrue research contributions, and set `sync_executed_factories` bits
  (belts/routers/intermediates are never marked — the client renders them
  frozen). The `can_accept_all` pre-check makes an apply-pass push overflow
  **unreachable**; the remainder-landing arm — push what fits, land the rest in
  the completer's own frozen output buffer, complete the tick, then →
  `DecompileAfterApply(StorageOverflow)` (decompile at end of run *without*
  re-running interpreted, since the tick was consumed) — is retained as a
  defence-in-depth backstop. If it is ever reached and even the buffer cannot
  hold the remainder, the loss is logged (`tracing::error!` with the lost
  quantity) rather than dropped silently, and a `debug_assert` fires in debug
  builds (#225).

**The fluid layer freezes wholesale (#222).** Pools, satisfaction, buffer
levels, and passive deposits do not move while compiled — `run_compiled`
touches no fluid state, and the eligibility chain above guarantees the freeze
is observationally equivalent to interpreted nominal running. Two boundary
mechanics make it sound, both values-only (SAVE unchanged) and deterministic
on both peers:

- **The delivery-counter rebase.** The counter is lazily committed (only
  `recalculate_satisfaction` advances the commit point, so in the steady
  state compiled mode targets it lags unboundedly). `Segment::decompile`
  calls `FluidNetwork::rebase_across_freeze(compile_tick, now)` per owned
  network: **commit** the un-committed *pre-compile* span at the frozen rate,
  then **rebase** the commit point to `now` (the frozen window delivered
  nothing). Skipping the commit strands the counter below consumer cursors
  and silently swallows post-decompile fill — the design review's round-1
  BLOCKING; the regression's oracle is exact counter equality at decompile,
  which fails under both broken variants. The method also rebases
  `current_tick` and clears `regime_transition_tick`; the remaining fields
  self-heal on the first post-decompile `update()`.
- **The observation clamp.** While compiled, `Segment::flushed_consumer_level`
  derives from the owning network's counter evaluated at `compilation_tick`
  (via `level_flushed_with`), not the `Skip`'d per-tick cache — which a
  restore-while-compiled rebuilds empty. `FluidNetwork` stays
  compiled-agnostic; the clamp lives in the `Segment` helper.

Client render mirrors the freeze (**both** fluid caches): the factory-keyed
buffer cache zeroes fill/drain rates when the owning segment `is_compiled()`,
re-synced at compile by a one-shot fluid-factory dirty mark inside
`Segment::compile` (symmetric with decompile's wake-folds-dirty loop,
`state_hash`-inert); the network-pool cache has no dirty channel, so its gate
lives in the per-tick `sync_fluid_network_pools` (rate → 0 while compiled),
self-healing at decompile.

**The depletion horizon** (`compiled_depletion_check_at`, a Skip'd
non-serialized sidecar): min over `ExternalInput`s of the drain boundary at
which contents run out — a scheduling/UX signal ("compiled, projected stable
until tick T"), recomputed at compile, at the apply-pass tail, at restore, and
from a `poke` colocated with `mark_storage_dirty` (guarded `is_compiled`, so
the interpreted hot path pays one branch). It is **determinism-inert**: the
runtime pre-checks remain the sole authoritative decompile trigger; the
horizon gates nothing (the #219 precondition — the moment it gates execution
it must become hashed/serialized state).

## Decompile triggers

All sites funnel through `Segment::decompile(reason)` — single event-push,
single `compiled_state`-clearing site, no missable path. Wake semantics:
decompile wakes every frozen factory/router/belt at `current_tick + 1`
(freeze-in-place; **there are no snapshots to restore**).

| Reason | Fires where |
|---|---|
| `SourceInputDepleted` / `ExitOutputBlocked` / `NoPower` / `ResearchCapped` | `run_compiled` plan pass (`AbortBeforeApply` — interpreted runs same tick) |
| `StorageOverflow` | `run_compiled` apply pass (`DecompileAfterApply` — tick consumed, interpreted resumes next tick). **Unreachable since #225** — the plan-pass `can_accept_all` pre-check aborts first; retained as a hardened backstop |
| `TopologyChanged` | the coarse `commit_inner` hook: any queued batch **not exclusively** in the exemption set (below) on a compiled segment, before the batch applies |
| `PowerTopologyChanged` | the power-wire apply path: any op changing network membership of an entity in the segment (`AttachToPowerNode` / `DetachFromPower` via `sync_factory_network`, merges/splits via the two `remap_power_network` sites) — these bypass `commit_inner`, hence the dedicated hooks |
| `SlotLimitConfigRaised` | the `SetSlotLimitConfig` apply arm's `wake_slot_limit_config_consumers` sweep (#220): a compiled segment with a priority output whose target factory cites the raised config. Like `PowerTopologyChanged`, the raise applies at the **universe tier** and bypasses `commit_inner`, so it needs its own hook — coarse (any priority-output citer, not a full re-validate) because raises are rare one-shot ops and a spurious decompile errs safe. Both peers run the same sweep, so it is deterministic by placement |
| `UserRequested` | `SegmentOp::DecompileSegment` (the trailing compile-control category) |

**The exemption set** — a batch consisting exclusively of
`{StoragePull, StoragePushStacks, DrainPowerBuffer}` (+ the compile-control
ops themselves) does **not** decompile. This is what keeps dimensional
storage, combat, and construction pickups from thrashing compiled segments.
Membership criterion: **content-only, attribution-invariant** ops —
`run_compiled` reads storages fresh each tick with runtime pre-checks, and
`DrainPowerBuffer` targets state compiled execution never reads. (The
criterion is load-bearing twice: a `[StoragePull, CompileSegment]` batch on
an already-compiled segment no-ops the compile and *keeps the prior
attribution*.) Compile-control ops are exempt for a different reason: the
trailing category owns the transition and its reason — without it, a bare
`DecompileSegment` would be clobbered to `TopologyChanged`.

**No fluid decompile reason exists** (#222): nothing fluid can fail at
runtime while frozen. All 14 fluid `SegmentOp`s are non-exempt (coarse hook
→ `TopologyChanged`), and the direct imperative fluid mutators — the
legacy/test lane that bypasses `commit_inner` — are guarded by
`debug_assert_fluid_direct_not_compiled` (`fluid_api.rs`; 11 sites: the two
facade-exposed methods + nine crate-internal test-lane helpers). Network CRUD
(`insert_fluid_network` et al.) stays unguarded: the restore/client-sync path
inserts a compiled segment's networks through it, and minting or removing an
*empty* network cannot falsify eligibility.

## Addon interaction contract

The wave head is compiled-agnostic: `prepare_and_run_segment` applies due
substrate effects (`PortWithdraw` / `PortDeposit` / `PowerBufferDrain`),
caches power state, and charges segment power buffers **before** the
compiled/interpreted dispatch inside `run()`. That is safe because
`run_compiled` and `CompiledSegmentState` **never read slot banks or power
buffers** (external I/O is `StorageId`-keyed; slot-bank-fed executed
factories are validator-rejected, → #221). Drone deposits/withdraws land
normally on a compiled segment; the drone scheduler's capacity broadcasts
read live substrate, never frozen intermediate state. Structural events are
mutation-only, so they are mode-identical. A construction drone completing a
build rides `SegmentOp::Add*` through `commit_inner` → decompiles
(`TopologyChanged`) — a real topology change, by design.

## Power contract

While compiled, the segment's factory power demand (and non-cyclic generator
production) stays **pinned at compile-instant accumulator values** —
`run_compiled` never calls `report_consumer_online/offline`. Segment power
buffers keep charging live at the wave head; cyclic/environmental generation
keeps modulating. Because eligibility requires every power-consuming factory
to be **online at compile** (`FactoryOffline` — restored post-review,
PROTOCOL 49), the pinned values equal the all-online steady-state draw, so
shared-network satisfaction matches interpreted steady state and diverges
only transiently around compile boundaries. Deterministic on both peers
(identical frozen values) — a compiled-vs-interpreted modelling contract, not
a lockstep concern.

## Lockstep + persistence contract

- `compiled_state` is **in** the rkyv archive, `PartialEq`, `eq_diff`, and
  `state_hash` (SAVE 41 / PROTOCOL 48): peers must agree on compile status,
  and the parity oracle says so. The welcome/full-resync
  `WorldSnapshotBundle.segments` carries `Segment` values directly, so
  compiled state reaches late-joiners with no separate encode path.
- The horizon sidecar and the decompile-event log stay `Skip` +
  `PartialEq`-excluded (determinism-inert render/UX state — never a hashed
  byte).
- **Restore/late-join trusts the serialized `compiled_state`** — no
  unilateral re-validate-and-decompile (a late-joiner decompiling alone would
  hash-diverge from the live server). Safety rests on **eligibility
  invariance under compiled execution**: every input the validator reads is
  either invariant while compiled (executed `remaining >= 1` by the restart
  rule; `emission_pending` untouched; topology/config changes decompile via
  the coarse hook; network membership changes decompile via the power hooks)
  or not a validator input at all (storage contents, research caps). Restore
  (`rebuild_derived_state`) recomputes the horizon and clears the event log;
  under `--features sanity-check`, `debug_assert_restored_compiled_eligibility`
  **hard-fails** (real `assert!`) a corrupt-but-compiled archive at both
  restore sites — corruption-only by construction.
- A compiled parity scenario (`parity/compiled.rs`: compile via wire op →
  compiled run → save/restore → decompile → interpreted, seq + par4) keeps
  the whole feature byte-identity-enforced in the golden matrix.

## Sanity invariants under `--features sanity-check`

`Segment::sanity_check`'s compiled block: all recorded factory ids in-bounds;
`executed ∩ intermediate == ∅` and the two sets partition the live factories;
`power_network_id` matches every powered factory; every `external_inputs` /
`external_outputs` storage in-bounds; and the fluid coherence pair (#222) —
no *executed* factory carries fluid I/O, every *intermediate*'s fluid buffer
rows are attached (the D1/D5 predicates as cheap live-window checks). Plus
the restore-only eligibility assert above (deliberately *not* per-tick —
eligibility is a compile/restore boundary invariant, and the check builds a
`FlowGraph`).

## Known limitations / forward work

- **#218 sticky-intent compile (deterministic auto-recompile) — landed.** See
  [Sticky-intent compile](#sticky-intent-compile-deterministic-auto-recompile).
  Recorded non-goals: arm-in-advance intent (sticky on a never-yet-eligible
  segment), backoff / adaptive cadence, auto-compile discovery (no heuristic in
  core), per-segment custom intervals, and suppressing the validator cost on a
  permanently-dead sticky candidate beyond the gate (the opt-out is the remedy).
- **#219** horizon v2 (output-fill symmetry, pre-check subsumption — hashed-
  state precondition recorded, incremental maintenance).
- **#221** slot-bank(`Port`)-fed executed factories (also relaxes #220's R3);
  **#230** executed factories with fluid I/O (`ExternalFluid*` attribution,
  fluid pre-checks + horizon term — steam-generator segments; the v2 follow-up
  to the landed #222 fluid coverage); **#228** cross-segment compiled flow
  (split from #222; #210-gated). #220 (priority routers) **landed** — the
  three starvation-shape rules above. The former R4/R5 wake-cap rules were
  **retired 2026-07-11** with the #62 router post-route self-wake fix +
  measurements (single-branch 1/t on all port/buffer combos, convergence at
  full duty, duty-cycled sinks at 100% of the model rate); belt capacity
  remains bounded by the #224 per-edge check (PROTOCOL 53).
- **#99** external-I/O SoA flatten (profile-gated).

## Tests

`crates/factory-core/tests/execution/compiled_mode.rs` — the load-bearing
conservation oracle is `deep_chain_conservation_with_frozen_intermediates`
(compiled-vs-interpreted twins, exact net-inventory match, frozen
intermediates asserted non-advancing); balance bidirectionality
(surplus / disjoint-component rejects, demand-adaptive split accepts); the
#224 per-edge belt-flow bidirectionals (`belt_rejects_undersized_router_output_branch`
asserting the branch carries exactly its demand `2/5`, not an even `1.5/5`;
the fan-in `belt_rejects_undersized_router_input_branch` per-producer
attribution; `belt_chain_through_router`; `belt_cycle_is_visited_set_safe`;
and `belt_demand_trace_immune_to_cycle_cut_poisoning` — the shared-relay-cycle
fixture proving one query's cycle cut never leaks into another's demand);
per-trigger, exemption + horizon, apply-last, rejection-mirror, and
`FactoryOffline` bidirectional tests. The #225 shared-slot admission is covered
by `Storage::can_accept_all` unit tests in `logistics::storage`
(push-replay-equivalence sweep, the shared-slot double-overflow, and the
order-exact-under-filters never-false-accept case) plus two integration tests —
`shared_slot_overflow_aborts_before_apply_and_conserves` (plan-pass
`ExitOutputBlocked`, not apply-pass `StorageOverflow`; conservation vs an
interpreted twin) and `shared_slot_overflow_never_reaches_buffer_landing_arm`
(a bounded, pre-filled output buffer whose neuter panics in the
would-be-lossy backstop arm). Fluid (#222, same file): the
accept/reject matrix with exoneration twins (balanced loop, source surplus,
multi-network, ceil-adverse exact balance vs source/producer deficit,
producer surplus, forced capacity floor, detached port, mid-brownout,
executed generator), the **two-sided delivery-counter regression** (exact
counter equality at decompile — fails under both the no-rebase and the
commit-nothing neuter), and the fluid conservation twins (source-funded
boiler + producer loop). Render: the two-cache freeze test
(`factory-client/tests/world_facade.rs`, both gates neuter-verified).
Lockstep:
`client_server_integration.rs::compiled_segment_wire_op_keeps_peers_in_lockstep`
(byte-identity while compiled) + the listen-host twin, plus the fluid
lockstep pair (pure-fluid converter fixture; the active-fluid axis is
carried by the conservation twins, the fluid parity golden, and the
snapshot roundtrip). Persistence:
`factory-drone/tests/world/snapshot.rs` round-trip/resync (incl.
save-while-compiled with fluid) + `world::segment::restore_tests`
(corruption hard-fail incl. the fluid-detached flavor + the #220
config-raise-decompiles-so-restore-holds pin, crate-internal by
necessity). Parity: `parity/compiled.rs` goldens (seq + par4) +
`compiled_fluid_chain_{seq,par4}`.
Priority routers (#220, same `compiled_mode.rs` file): per-rule-unique
rejection shapes (`priority_r1..r5_*`, each tripping exactly one rule with a
readiness co-error, all five neuter-verified), the R2 per-item-override
bidirectional, the admitted-class steady-state parity twin
(`priority_splitter_parity_compiled_interpreted_rr`), the `can_compile` +
`CompileSegment` gate-removal end-to-end, and the config-raise / reassign /
segment-config-id decompile pins. Empirical grounding: the interpreted-only
`router_priority_p0.rs` steady-state fixtures + the cap-bounded merger /
splitter extensions.

## Maintenance clause

Keep this doc current with the seams it names. In particular:

1. **Wave-head ordering** (`prepare_and_run_segment`: effects → power cache →
   buffer fill → `run()`) and the "compiled never reads slot banks / power
   buffers" pair must survive any orchestrator refactor — together they are
   why addon effects are safe on compiled segments.
2. **Exemption-set membership** stays *content-only and
   attribution-invariant*. A new exempt op that can re-type slots, change
   edges, or mutate any eligibility input breaks both the runtime soundness
   argument and the no-op re-compile path.
3. **Eligibility invariance**: any new mutation path that touches a validator
   input on a live segment must decompile at source (coarse hook, power
   hooks, or a new sibling) — otherwise the restore assert can fire on
   legitimate saves and resyncs. The direct imperative fluid mutators are the
   guarded exception (`debug_assert_fluid_direct_not_compiled` — the
   legacy/test lane; production fluid mutations ride batches). A new direct
   mutator on any eligibility input needs the same treatment. **Slot-limit
   configs are an *anti-monotone* eligibility input** since #220 (a raise
   toward unlimited falsifies R2 — the sole slot-limit-reading rule; R3/port is
   slot-limit-invariant, rejecting purely on the demanded-sibling predicate):
   the raise applies at the universe tier and bypasses `commit_inner`, so it
   decompiles via the `SlotLimitConfigRaised` hook (factory-target citers only)
   in `wake_slot_limit_config_consumers`. Any new registry mutator (or a
   future non-raise-only slot-limit op) must answer the same
   "does this falsify a priority segment's eligibility?" question.
4. **The two decompile paths' tick semantics** (`AbortBeforeApply` = same-tick
   interpreted re-run; `DecompileAfterApply` = tick consumed, no re-run) must
   not be merged; conflating them double-advances the tick.
5. The **horizon stays determinism-inert** unless it is first promoted to
   hashed/serialized state (#219's precondition).
6. A new `ValidationError` variant requires a `CompileRejectionKind` variant
   (compile-enforced) and a PROTOCOL bump; **removing** one (both `ValidationError`
   and its `CompileRejectionKind` mirror) is the same wire change and bumps too.
   Prefer appending, but `CompileRejectionKind` is a **never-persisted,
   `BuildCompat`-gated** wire type (transient `CompileRejected` error detail — it
   never enters a save), so a mid-enum insert or removal that renumbers trailing
   discriminants is safe under the bump (both connected peers share a version).
   #222 inserted its four variants before `FactoryNotReady`; the R4/R5 retirement
   removed `PriorityBranchThroughputExceeded`/`PriorityTargetContended` (PROTOCOL
   53); both are fine, unlike a *persisted* discriminant.
7. **The fluid freeze contract** (#222): `run_compiled` stays fluid-free and
   `FluidNetwork` stays compiled-agnostic (the rebase is a plain two-tick
   method; clamps live in `Segment` helpers). Any new lazily-committed or
   tick-stamped fluid field must be handled in `rebase_across_freeze`
   (commit-then-rebase — never commit-nothing), and both client fluid caches
   keep their freeze gates (buffer cache = compile-time dirty poke in
   `Segment::compile`; pool cache = per-tick sync gate).
8. **The sticky intent flag is hashed state** (#218): any new `DecompileReason`
   must decide "does it clear `compile_intent`" — the answer is **no** by
   default (a sim-internal decompile leaves intent set — that is the feature);
   only the user `DecompileSegment` op clears it (at the op arm, before the
   possibly-no-op `decompile`).
9. **`compiled_plan_precheck` is the single shared pre-check body** for
   `run_compiled` AND the sticky attempt gate — a divergent dry-run copy
   re-opens the compile/decompile flap loop (the gate would admit a compile the
   runtime immediately aborts). Keep them one function.
10. **The gate-to-wave residual inventory** (#218): the sticky gate reads
   post-all-drains state, but three input classes still mutate inside
   `CompositionDriver::run` after it — the current tick's **power satisfaction**,
   **wave-head effect deposits**, and the segment-local **`research_blocked`
   mirror**. Any NEW gate-to-wave mutable input that `run_compiled`'s plan pass
   reads must be added to this inventory (and either refreshed before the gate
   or accepted as a suppressed zero-lifetime residual). The zero-lifetime
   suppression in `Segment::run` is what keeps the residual invisible; it is
   sticky-only and first-tick-only — never widen it to any same-tick decompile
   (that would hide `DecompileAfterApply` / `UserRequested` pairs the embedder
   must see).
