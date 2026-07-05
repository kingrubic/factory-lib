# Spatial boundary — the `factory-core` ⊥ `factory-drone` crate cut

**Status: as-built. The extraction (Steps 0–6) landed at 6a-i (atop 5e
`51e917d`) and the Phase-7 substrate↔consumer follow-on (see the
Phase-7 section below) is complete; the addon seam collapsed
4 hooks → 2; the orchestrator split into its own
`factory-composition` crate (re-exported as
`factory_drone::composition`); and (1) the drone distance
metric switched to a deterministic fixed-point `Fixed` (the last lockstep-critical
`f32`, killed; see `factory_spatial::Fixed`) and (2) the crates were renamed so
the names match the substrate↔consumer split — the **driver**
`factory-spatial` → `factory-drone` (+ `factory-spatial-protocol` →
`factory-drone-protocol`), the drone wire enums (`FlightInfo`, `CancelOp`,
…) moved into `factory-drone`, and the **substrate leaf**
`factory-spatial-types` → `factory-spatial` (now holding coords +
`Fixed` + metric + `DroneModeConfig`, plus the
`TransportSeed` consumer seed + a `factory-types` dep for its
`DroneNetworkId`).** This is the canonical
crate-boundary / ownership reference for the factory-drone extraction.

**The generic addon framework** — the two-hook `Addon` trait, the
`CompositionDriver::run` tick skeleton, the `AddonSave` composite save, the
`factory-addon-types` leaf (`AddonTag` / `BuildCompat` / `AddonError`), and the
`ScheduledApplyHook` inbound-apply seam — is documented in
[addon-architecture.md](addon-architecture.md). This doc covers **`SpatialSim`**
(the sole production `Addon`) and *how it uses* that framework; read the
generic mechanics there and the drone-specific driver / phase / channel
contract here.

**Vocabulary.** Core's substrate container is a `SlotBank` of
`Slot`s (`factory-core/src/port/`); a **drone station** is *defined* as
the drone-side composition `SpatialSim` layers over one core slot bank
(coordinates, `network_id`, the drone reservoir, and the drone-count
config, all carried consumer-side on `factory_spatial::TransportSeed` /
`SegmentStationSpatialIndex`). *station* / *drone* are consumer
vocabulary — core itself speaks only `SlotBank` / `Slot` / `Port`.

**Maintenance clause:**
when the spatial/core boundary, the `SpatialSim` driver shape /
`CompositionDriver`+`Addon` composition seam, the dev-dep posture, or
the §7.4 segment-spatial lifecycle changes (the `cargo tree` CI
assertion landed 5e, a future second addon, or any later work), update
this file in the same commit. It must stay true to the as-built tree.

## Ownership / dependency diagram

```
                         factory-types  factory-spatial
                              │   ┌───────────┘  │  (leaf: spatial
                              │   │   ┌──────────┘   substrate — coords
                              │   │   │              + Fixed + metric
                              │   │   │              + TransportSeed)
                              ▼   ▼   ▼
   ┌──────────────────── factory-core ───────────────────────┐
   │  CLOSED DETERMINISTIC SIM (no drone/scheduler):          │
   │  Universe{worlds,segments,power,research}; the closed     │
   │  tick seams run_closed_tick_core_pre/_core_wave/          │
   │  advance_tick/prepare_sync_bitmaps_all (pub); Segment     │
   │  {port_state} + port_power_parts_mut (pub port seam);     │
   │  CoreEffect/EnqueuedEffect/StructuralEvent/PortObservable │
   │  (port/effect.rs — generic two-lane seam vocab; the       │
   │  cancel carriers CancelOp/CancelFlightRef live in         │
   │  factory_drone::messages, never read by core);            │
   │  structural_log + drain_structural_log (pub producer);    │
   │  UniverseSnapshot/UniverseContext + snapshot/from_snapshot │
   │  (drone-free). `Universe::run` is DELETED.                 │
   └───────▲───────────────────▲───────────────▲──────────────┘
           │                   │               │
           │ composition→core  │ spatial→core  │ spatial-protocol→
           │ (NORMAL)          │ (NORMAL)      │ core (NORMAL)
   ┌───────┴──────────────┐    │       ┌───────┴────────────────┐
   │ factory-composition  │    │       │ factory-drone-       │
   │ Addon +              │    │       │ protocol               │
   │ CompositionDriver —  │    │       │ Spatial* wire          │
   │ the generic, addon-  │    │       │ envelopes:             │
   │ agnostic orchestrator│    │       │ DroneSegmentOutputs/   │
   │ over core's pub seams│    │       │ SpatialTick. NO        │
   │ (deps: core+addon)   │    │       │ factory-protocol edge. │
   └───────▲──────────────┘    │       └──────────▲─────────────┘
           │ spatial→          │                  │
           │ composition       │                  │
           │ (NORMAL; re-      │      factory-server / factory-client
           │ exported as       │      / factory-host (compose core ⊕
           │ ::composition)    │      SpatialSim, PAIRED; SpatialSim
   ┌───────┴──────────────────┴──┐    drives the scheduler via core's
   │  factory-drone            │    PUBLIC seams; spatial()/
   │  SpatialSim driver — the    │    spatial_mut()/universe_and_
   │  production Addon (::tick = │    spatial_mut() accessors)
   │  CompositionDriver::        │
   │  run([self]) +              │
   │  take_outputs());           │
   │  DroneNetwork/FlightArrays/ │
   │  SupplierCache/DroneQueues/ │
   │  scheduler; segment_spatial │
   │  (+§7.4 lazy reconcile);    │
   │  active_flights;            │
   │  cancel-lane;               │
   │  consume_structural         │
   │  consumer; Spatial*/        │
   │  SaveBlob/state_hash/       │
   │  to_save_bytes              │
   └─────────────────────────────┘

   cargo tree -p factory-core  ⊅  {factory-drone, factory-composition}
       (the closed-core compile-time proof — no edge on ANY type,
        NORMAL or DEV; the #[test]/CI assertion is
        crates/factory-drone/tests/closed_core_boundary.rs)
```

## The dependency posture (as-built)

- **The NORMAL edges among these crates are `factory-composition → factory-core`,
  `factory-drone → factory-core`/`→ factory-composition`,
  `factory-drone-protocol → factory-drone`/`→ factory-core`, and each of
  the three additionally → the `factory-addon-types` leaf (which has no
  `factory-core` edge, so it doesn't bear on the closed-core proof).** No
  `factory-core` *library/build* code ever names `factory_drone::*`
  or `factory_composition::*`.
  The closed-core proof is **`cargo tree -p factory-core ⊅
  {factory-drone, factory-composition}`** — no `-e normal` qualifier
  needed (no dev-dep edge exists either).
- **`factory-core` has NO `factory-drone` edge** (NORMAL or DEV).
  The 2026-05-17 Option-A dev-dep was retired. Of the
  36 `tests/**` integration files that used to drive ticks via
  `factory_drone::SpatialSim`, the 7 truly-drone ones relocated to
  `crates/factory-drone/tests/` (joining the parity oracle + the
  Step-5e closed-core CI gate); the 29 drone-free ones refactored to
  drive ticks via core's pub closed-tick seams
  (`prepare_sync_bitmaps_all` / `run_closed_tick_core_pre` /
  `run_closed_tick_core_wave` / `advance_tick`) plus the per-segment
  `set_research_blocked` broadcast that the drone path once ran
  alongside its effect drain (the substrate half of that drain is
  core-owned at the wave head —
  `Segment::apply_due_port_effects`), all wrapped in a
  tiny `tick_core` helper in `crates/factory-core/tests/common/mod.rs`. The 3
  `factory-core/examples/` benchmarks (`factory_manifold_benchmark`,
  `priority_splitter_benchmark`, `modular_frame_benchmark`) — all
  drivers of `SpatialSim`, two drone-free + one drone-heavy —
  relocated to `crates/factory-drone/examples/` together. A crate's own
  **in-`src` `#[cfg(test)]`** modules likewise CANNOT (and
  need not) reach `factory_drone::*` — the cfg(test) self-build
  links a different `factory_core` instance ("multiple different
  versions of crate factory_core"); so
  the ~15 pure-core in-`src` sidecar modules round-trip
  via the drone-free CORE `Universe::snapshot()`/`from_snapshot()`
  (byte-faithful for the core-sidecar invariant they assert) and
  stay in-`src`, and only the ~4 genuinely-spatial in-`src` modules
  relocated to `factory-drone/tests/`.
- `factory-drone` deps: `factory-core` + `factory-composition` +
  `factory-addon-types` + `factory-types` + `factory-spatial` +
  rkyv/tracing/xxhash,
  plus a `[features]` table forwarding `sanity-check`/`wake-trace`/
  `client-cache-tracking` to
  `factory-core`. `factory-composition` deps: `factory-core` +
  `factory-addon-types` + rkyv/tracing/xxhash/flate2 (the `AddonSave`
  save/compress stack; no feature table — feature unification supplies
  core's features). **NO `factory-drone-protocol` dep** (it produces the
  in-core transient `NetworkOutputs`, never the wire envelopes ⇒ the
  edge is one-way `factory-drone-protocol → factory-drone`, no
  cycle).

## The `SpatialSim` driver

`factory_drone::SpatialSim` owns the moved runtime state
(drone_networks, network_config_ids, segment_spatial,
transport_cost_registry, drone_pipeline_delay,
pending_drone_demand_expirations, pending_demand_expired_applies,
active_flights, + the `is_client_mirror` mode). **As of Step 5d the
client-mirror mode lives SOLELY on `SpatialSim`** —
`Universe::is_client_mirror` (the field + accessor) is **deleted**;
`Universe::new_client*` are mode-agnostic thin aliases of `new*`
(retained only to document embedder pairing intent). The trust-mode /
cascade sites that read it (`apply_universe_op`'s
`UpdateResearchBlocked` revalidate + `RemoveWorld` cascade,
factory-server's Phase-2E detection) now read
`SpatialSim::is_client_mirror()` (byte-identical: every embedder pairs
`Universe`-mode with `SpatialSim`-mode by construction; the mode is
never serialized); `Universe::sync_research_blocked_bitmap`'s
client-mirror `assert!` is dropped (a documented contract; it had no
client call path).

`SpatialSim::tick(&mut self, core: &mut Universe)` calls core's pub
closed-tick seams (`run_closed_tick_core_pre`/`_core_wave`/
`advance_tick`/`prepare_sync_bitmaps_all`/`drain_structural_log`) and
runs the scheduler / cancel-lane / consume_structural / drone
pre-drain+post-gen on its own moved state. **Step 5d Reposition 1**
split the former post-core `sync_drone_queues` into two phases: the
**Phase-5 ENQUEUE** (`enqueue_outputs` — flight events + self-contained
`CancelOp`s + the cleanup-merge) runs **before** the closed core tick
(the single ordered spatial→core `apply_at_tick` handoff point); the
**Phase-8 CAPACITY-BOOKKEEPING + buffer swap**
(`sync_capacity_and_swap`) stays **unmoved** post-demand-gen (it
depends on this tick's demand-gen `get_outgoing_capacity()` and must
`swap_buffers()` after it). `core.advance_tick()` remains the **last**
step (Reposition 3 was **not** done — see below).
The embedders compose `core ⊕ SpatialSim` paired (`spatial()`/
`spatial_mut()`/`universe_and_spatial_mut()` accessors parallel to
`universe()`; `apply_universe_op` threads `&mut SpatialSim`);
`Universe::run` is gone; the ex-`Universe::run` client-mirror run-gate
is `SpatialSim`'s scheduler gate (mirrors never schedule).

`spatial()` / `spatial_mut()` are the **sim-half** handle. A **client
renderer** does not read flights through them (that would take the sim lock and
contend with `tick_sim`): `factory-client` publishes a services-resident
**render projection** of `active_flights` (plus construction flights and ghosts)
into `ClientServices::spatial_render`, read through `RenderView` under a
services-read guard — the client-addon render half (see
[addon-architecture.md § 9](addon-architecture.md) and
[drone-subsystem.md](drone-subsystem.md)). The `spatial()` accessors stay as the
escape hatch for non-render uses.

## The pipelined scheduler

The drone scheduler is **pipelined one tick deep** on a persistent
`SpatialSim`-owned worker thread, recovering the scheduler/wave overlap
the extraction serialized (+1 tick demand→dispatch latency, the
accepted tradeoff). The per-tick shape:

```
pre_core(N):  outputs := pending_outputs.take()        ← DECIDED during tick N-1
              merge cleanup-cancel buffer → bundle pre-pass →
              enqueue_outputs(N)                       ← same phase position as ever
              retire rejected flights' network rows (driver-owned window)
              stash last_outputs (the wire fan-out = the ACCEPTED set)
              collect(N) → HAND OFF {collected, Arc'd networks,
                enqueue_tick = N+1, decide_tick = N, delay, registry}
              cancel drain + SPATIAL scheduler-event drain
                (Dispatch/Return/DeliveryCleanup; the cancels→spatial
                 adjacency is load-bearing for same-tick Converted
                 re-queues. The SUBSTRATE drain left this hook)
[core_pre]                  ∥ worker computes scheduler(collected@N)
[wave]        per segment, pinned worker, one lock hold:
                apply_due_port_effects(N)  ← core-owned substrate apply
                  (EnergyWithdraw/Withdraw/Deposit; deposit wake →
                   port_observables)
                → power caching → charging wakes → segment.run()
post_core(N): PARALLEL SEGMENT VISIT (core owns the
              partition, same bins as the wave, via
              Universe::for_each_segment_parallel):
                per segment: rebuild_pickup_broadcasts(
                  take_applied_port_withdraws(), N) ← the wave's applied log
                → observable wakes → demand-gen / capacity → D2 sanity
              sync_capacity_and_swap: gather SEQUENTIAL in
                all_segments order (scheduler input order) →
                scatter = second PARALLEL SEGMENT VISIT (spatial-only;
                ignores the segment mutex)
              → BARRIER: recv worker result → pending_outputs := Some(...)
advance_tick (orchestrator)
```

Load-bearing facts:
- **The worker thread is persistent** — lazily spawned on the first
  server-mode hand-off, parked on channel `recv` between jobs, torn
  down only on `SpatialSim` drop (no per-tick thread start/stop). The
  `post_core`-tail "barrier" (`recv_scheduler_outputs`) is a channel
  recv, NOT a thread join. It is NOT a `SimulationPool` worker: the
  pool is broadcast-barrier (the wave needs every worker), so the
  scheduler cannot squat on one. Client mirrors never spawn it;
  network-free servers with nothing collected skip the hand-off
  entirely and never spawn it either (GH #150 review).
- **Thread budget**: while the wave runs, the pool's N broadcast
  workers AND the scheduler worker are all runnable — a pool sized to
  physical cores oversubscribes by one during the memory-bound wave.
  Drone-heavy servers that pin the pool to core count should consider
  `cores − 1` pool workers; compare the `world_tick` / `sync_phase`
  tracing spans before and after (unmeasured guidance, GH #150
  review).
- **Every enqueue/drain/reserve phase position is unchanged** — the
  fallible flight-commit energy reserve stays pre-wave (lockstep
  symmetry with the client wire-ingest); only the scheduler's *input*
  is one tick stale.
- **Split clocks** (`run_drone_networks_with_pending`): `set_tick`
  gets the **`enqueue_tick`** = spawn + 1 (the tick the outputs land
  at — all output stamps stay ≥ enqueue + 1); `advance_flights` gets
  the **`decide_tick`** = spawn ("now" on the worker), and stays LAST
  in the pass (boundary-tick disposition classification vs the
  mutation-ingress window is unchanged). Rule: `set_tick`-derived
  consumers ⇒ `enqueue_tick`; the `advance_flights` param ⇒
  `decide_tick`.
- **The bundle pre-pass** in `enqueue_outputs` (now
  `&mut NetworkOutputs`, returns the rejected set) re-validates the
  tick-stale batch before any reservation: (a) suppression — drop
  flights whose correlation matches a same-batch cancel flagged
  `CancelOp::target_never_enqueued` (stamped at the
  `cleanup_drone_network_for_removed_station` funnel via
  `pending_outputs` membership); (b) the validity pass; (c) the
  availability gate (`available > pending_dispatches +
  accepted_this_batch`, per `(owner, mode)`, widened u32). Every
  rejected (non-suppressed) flight composes an AgedOut-class rejection
  `CancelOp` (`flight: None`, flagged, `apply_at = enqueue + delay`) —
  the existing demander-release machinery on both peers; rejected rows
  are retired from the network immediately
  (`DroneNetwork::retire_rejected_flight`) so a later removal walks no
  phantom row. `outputs.flights` then retains only the accepted set —
  **the wire ships exactly what was enqueued** (clients keep per-flight
  checks as defense-in-depth only).
- **Save/hash**: the decided-but-not-yet-enqueued outputs persist as
  `SpatialSnapshot.pending_scheduler_outputs` (SAVE ≥ 18; an all-empty
  result normalizes to `None`, so the field is never the sole
  full-blob hash divergence in the no-network case — with networks
  present, serialized `DroneNetwork` state diverges server↔mirror
  regardless). The worker is always joined-by-recv before `tick()` returns,
  so saves never observe an in-flight job; `world_state_hash`
  (per-segment repr) never covers the field; resync contexts don't
  carry it (mirrors never schedule).
- **Ownership contract**: the worker owns `DroneNetwork` state from
  hand-off to barrier; an `Arc<Mutex<DroneNetwork>>` escaped via
  `drone_networks_iter` must not be accessed (reads included) for the
  full `tick()` duration — see that method's rustdoc.
- `drone_pipeline_delay` is clamped `1..=MAX_DRONE_PIPELINE_DELAY` (= 100 =
  `NETWORK_DEMAND_EXPIRY_TICKS`) at ALL ingresses (setter, snapshot
  restore, context restore) — never unbounded.

## §7.4 segment-spatial lifecycle (lazy reconcile)

`segment_spatial` must stay in lockstep with `core`'s live segment set
at every add/remove. Two mechanisms:
1. **Explicit paired hooks** — `SpatialSim::{add,insert,remove}_segment`
   + the embedder owner-level `seed_segment_spatial`/`drop_segment_spatial`
   (e.g. `ListenHost::{add,insert,remove}_segment`) keep the
   byte-faithful §7.3 construction-time-id seed for the explicit/oracle
   path.
2. **Lazy reconcile (safety net)** — `SpatialSim::reconcile_segment_spatial`
   (tick step 0) + the `&self` `segment_spatial_clone_or_seeded` used by
   the capture surfaces (`spatial_snapshot`/`segment_spatial_touching_world`)
   handle the *bare* embedder paths that cannot reach `SpatialSim`
   (`Universe::add_segment` before `DedicatedServer::new`;
   `ClientWorldMut`-direct on client mirrors). **Common-path cost is
   O(1)** — `segment_spatial.len() == core.segment_count()` ⇒ early
   return, zero per-segment work (the explicit perf constraint). The
   slow path seeds with the registered `seg_id`: lockstep-safe (server
   & client reconcile identically from their own `core`), and the
   determinism parity oracle is unaffected (it uses the explicit
   construction-id path so its entries pre-exist).

## Driver phase contract & op categories (Step 5d + Step-6 as-built)

**`apply_at_tick` ops vs. mechanical ops (stated principle).**
Spatial→core writes fall in two categories the single `CoreEffect` /
`effect_apply_queue` vocabulary blurs. **`apply_at_tick` (scheduled)
ops** — server-authoritative, must ride the tick-keyed queue and apply
at a deterministic future tick so the wire-fed client applies the
identical effect at the identical tick (flight
dispatch/pickup/delivery/return); the ≥1-tick latency is intrinsic
here. **Mechanical ops** — both-sides-deterministic, immediate, no
queue, no latency (the demand-gen `reserved_incoming` reserve). The
consistent rule: tick-stamp iff server-authoritative & wire-carried for
lockstep; apply in place via the generic pub port seam
(`port.apply_port_reserve`) iff both sides compute it identically and
locally.

**Reposition 2 (demand-gen reserve deferral) — CANCELLED at 5d
(verified).** The in-place reserve is *already* byte-identical AND
lockstep-correct (`generate_demand_requests` runs unconditionally on
both server and client — outside the `is_client_mirror` scheduler
gate), so deferring it has **no behavioral/lockstep consumer**, and an
empirical re-measurement reproduced the historical 4c-i capacity
overshoot (`belt_respects_reserved_incoming_during_drone_flight` tick
75, a permanent +1). The demand-gen reserve therefore **stays in place
via the pub port seam** — a mechanical op, not an `apply_at_tick` op.

**Reposition 3 (tick++ / explicit-phase) — DROPPED at 5d.**
`core.advance_tick()` is already the **last** `SpatialSim::tick` step,
which is the composition-friendly shape; moving it mid-tick would be
anti-composable. The genuine end-state — a single trailing
`core.advance_tick()` hoisted out of the addon into a generic
orchestrator — **landed at Step 6**: `CompositionDriver::run` owns it
(next section).

**Multi-addon composition (as-built, Step 6a-i; addon seam collapsed
4 hooks → 2).** The generic framework — the two-hook `Addon`
trait, the `CompositionDriver::run` seam skeleton, and that collapse —
is the subject of [addon-architecture.md](addon-architecture.md); this
subsection is how **`SpatialSim`** realizes it. The generic
orchestrator is realized:
`factory_composition::{Addon, CompositionDriver}` — its own crate
(`crates/factory-composition`; deps `factory-core` +
`factory-addon-types` + rkyv/tracing/xxhash/flate2, no spatial/drone
knowledge), re-exported as
`factory_drone::composition` so consumer imports are unchanged.
`CompositionDriver::run(core, &mut [&mut dyn Addon])` owns the
closed-core seam skeleton — `prepare_sync_bitmaps_all` →
(addons `pre_core`) → `run_closed_tick_core_pre` →
`run_closed_tick_core_wave` → (addons `post_core`) → **a single
trailing `core.advance_tick()` after ALL addons** — plus the per-tick
`world_tick` span. `Addon` is now a **2-hook** trait — `pre_core`
(just before the closed-core phases) + `post_core` (just after the
segment wave) — both taking `&Universe`; addons run in slice order at
every phase (deterministic registration order).

**The 4→2 collapse (byte-identical plan-fold).** Before the collapse the
trait had four hooks (`reconcile / plan / apply_due_effects / observe`;
earlier positional names `pre_core_structural /
decide / core_effect_phase / post_core`), one per core-seam boundary.
The dedicated middle hook (`apply_due_effects`) existed only because the
drone energy debit was once cache-based + silently fallible and had to
run *after* the power phase; the infallible substrate
`reserved_energy` reservation removed that pin. The collapse folds the
drone-effect **drain** into the tail of `pre_core` (it ran in
`apply_due_effects`, *between* the two core seams; it now runs *before*
`core_pre`). Byte-identical because `run_closed_tick_core_pre` is
**inert** w.r.t. every piece of state the drain touches (station item
slots, drone reservoir, station energy buffers + `reserved_energy`,
spatial queues, `active_flights`, the station-dirty bitmap): `core_pre`
only updates power networks + per-world active buffers, and its sole
read of the drone-debited per-segment `StationPowerBuffers` is
`is_charging_online` (`sanity_check_power`, `--features sanity-check`
only), which the debit (`consume_amount`) does not mutate.
`prepare_sync_bitmaps_all` was hoisted ahead of `pre_core` (it sat
between the old `reconcile` and `decide`) — byte-neutral (disjoint from
reconcile-work, still precedes `core_pre`, and the drain's
`mark_stations_dirty_batch` still lands after `prepare_sync_bitmaps_all`,
a resize that preserves set bits rather than a clear). The prior
narrowed mutability split (`reconcile` took `&mut Universe` for the
prior-tick `structural_log` drain) is gone: that drain moved per-commit,
so `pre_core` takes `&Universe` like `post_core` (consequently
no addon can drain the tick-level `structural_log` in-hook — compile-time
enforced). No `SAVE`/`PROTOCOL`/`SPATIAL_PROTOCOL` bump. (The historical
phase-7 narrative further below names the hook *current at that phase*;
map `reconcile`/`plan`/`apply_due_effects` → `pre_core` and `observe`
→ `post_core`.) **The SUBSTRATE half of that drain is core-owned**:
core applies `effect_apply_queue` at the
wave head (`Segment::apply_due_port_effects`, the first statement of
`prepare_and_run_segment`), the applied-withdraw log rides the
`Segment.applied_port_withdraws` channel into the addon's `post_core`
(`rebuild_pickup_broadcasts`), and only the cancel sweeps + the
agent-domain scheduler-event drain live in `pre_core` — the
inertness analysis above stays load-bearing for exactly those (see the
factory-composition module doc, "The in-wave apply contract").

`SpatialSim` is the sole
*production* `Addon`; `SpatialSim::tick` is now exactly
`CompositionDriver::run(core, &mut [self]); self.take_outputs()` — a
**verbatim statement partition** of the old `tick` body across the two
hooks (zero statement reordering: ex-`reconcile` + ex-`plan` +
ex-`apply_due_effects` concatenate into `pre_core`, ex-`observe` becomes
`post_core`), byte-identical (the `1a2b5f4` parity goldens HOLD;
§"Byte-identity contract"). Drone `NetworkOutputs` are
recovered via the new `pub SpatialSim::take_outputs()` — the public
output-recovery path when `SpatialSim` is composed under
`CompositionDriver` directly by an external embedder; `take_outputs`
drains the non-projected `last_outputs` scratch (excluded from
`spatial_snapshot`/`state_hash`/`to_save_bytes`/resync by construction —
`SpatialSim` is not `#[derive(Archive)]`; the save path is the
hand-written `spatial_snapshot(core)` projection, unchanged). The five
`pub` core sub-tick seams **stay `pub`** (consumed cross-crate by the
orchestrator): re-encapsulating them needs a *core-side* trait =
speculative API with no concrete consumer (combat is a settled separate
64 Hz subsystem feeding back via `SegmentMutationRequest`; construction
drones are an upper-layer `schedule_server_mutation` concern — neither
is a sub-tick phase-injection addon), so it is **deliberately deferred**
until a real second *spatial* sim is designed. `factory-core` gains
**no** `Addon`/`CompositionDriver` knowledge, **no** new public API,
**no** Cargo edge — the closed-core proof (`cargo tree -p
factory-core` ⊅ {`factory-drone`, `factory-composition`} on any
edge type, `tests/closed_core_boundary.rs`) is
untouched. **Channel-ownership contract:** five tick-time channels —
`drain_structural_log` (Universe-resident), `drain_effects_at` +
`take_port_observables` + `take_applied_port_withdraws` (per-segment,
core-resident), and
`drain_scheduler_events_at` (per-segment, addon-resident on
`SpatialSim.segment_spatial`) — each has exactly one consuming caller
per orchestrator tick, **all runtime
debug-asserted**: a second tick-time drain fires `debug_assert!`
instead of silently returning an empty `Vec`. The tick-level
`drain_structural_log` is **no longer addon-drainable** (hooks are
`&Universe`); production drains it per-commit (the `_per_commit` bypass
variant, which doesn't count) and the debug-assert now guards a direct
`&mut Universe` caller. `drain_effects_at` is
**core-owned** — the sole tick-time drainer is the wave-head
`Segment::apply_due_port_effects`, addons are pure producers, and a
counter guards any addon attempting a tick-time drain. The other
per-segment channels ARE drained by
addons: `drain_scheduler_events_at` in `pre_core`,
`take_port_observables` + `take_applied_port_withdraws` (the
applied-withdraw log feeding `rebuild_pickup_broadcasts`) in
`post_core`. Per-tick reset is
split: core-resident counters reset via
`Universe::reset_per_tick_{,segment_}drain_counters` from
`CompositionDriver::run`; the spatial-resident counter resets via
`SpatialSim::reset_segment_spatial_drain_counters` inside
`SpatialSim::pre_core` (addon owns the channel, addon owns the reset).
A generic fan-out to multiple consumers is out of scope until a second
channel-consuming addon exists; the runtime asserts are the backstop
for any future second drainer that lands without co-design. The
composition test
(`crates/factory-drone/tests/composition.rs`) is the executable
proof: phase order (`pre_core` before the core seams, `post_core` after
the wave) + single trailing advance, addon isolation + `take_outputs`
recovery equality, cross-addon ordering, negative control, plus
solitary-drain-reset and double-drain-panic regressions per channel.

## Byte-identity contract

5c-ii, 5d, 6a-i **and the 4→2 collapse** are byte-identical by construction: NO
`SAVE_VERSION`/`PROTOCOL_VERSION`/`SPATIAL_PROTOCOL_VERSION`
bump; BOTH `wake_traj` AND `state_traj` byte-identical to the `1a2b5f4`
goldens for all 5 parity scenarios — asserted, NOT re-recorded (5c-ii:
goldens `git mv`'d at git-`R100`; 5d: pure reorder of tick-stamped
effects + dead-flag removal, neither serialized; 6a-i: a verbatim
statement partition of `SpatialSim::tick` across the four `Addon`
hooks + a non-projected `last_outputs` scratch field; the 4→2 collapse:
that same partition re-grouped 4 hooks → 2 (`pre_core` + `post_core`), folding the
drone-effect drain ahead of the **inert** `core_pre` — the orchestrator
preserves the exact prior statement/seam interleave, and
`spatial_snapshot`/the save path are unchanged so nothing enters
rkyv/xxh3/resync). The relocated parity
oracle in `crates/factory-drone/tests/parity/` is the authoritative
byte-identity proof; `crates/factory-core/src/utils/wake_trace.rs`
stays `factory-core` (a pub API the relocated harness calls). The full
`cargo nextest --features sanity-check` gate (esp.
`drone::belt_station_integration`, the 4c-i backstop) is the mandatory
backstop the parity oracle is **not**.

## Phase 7 — the substrate↔consumer cut (landed)

Phase 7 ([`closed-core-boundary.md`](closed-core-boundary.md))
completed the cut behind the Step-5c-ii *"`pub` STAY-core seam"*
(`crates/factory-core/src/drone/segment_state.rs:66`). **Every
Phase-7 sub-phase has landed** — 7a-i/7a-ii/7a-iii (state relocation
foundation), 7b (substrate seam vocab), 7c (observable split), 7d
(carrier cleanup), 7e (wire-op relocation) + 7e-followup (envelope
integration) — plus the follow-on energy-reservation + ABA
hardening. The per-phase records:

- **Phase 7a-i**: the per-station `network_ids` /
  `coordinates` columns relocated out of `SegmentStationArrays` into
  the spatial-owned `SegmentStationSpatialIndex` — a column-mirror
  inside `SegmentSpatialState`, seeded in lockstep by the new
  `SpatialSim::commit_segment_batch_paired` (the paired commit that
  bookends core's `commit_segment_batch`); a transitional
  `NetworkIdResolver` keeps `apply_removal`'s `(PortRemoved,
  network_id)` carrier whole until retired (see the
  7d record below). `SAVE_VERSION` 6→7,
  `SPATIAL_PROTOCOL_VERSION` 2→3.
- **Phase 7a-ii**: the per-station `is_awake` /
  `wake_at_tick` SoA columns relocated out of `SegmentStationArrays`
  into the same `SegmentStationSpatialIndex` (4 columns: 2 mirrored +
  2 spatial-owned-mutable). Unlike 7a-i these are **mutable** —
  spatial demand-gen writes them every tick, and 5 core-site writers
  (3 commit-time mutation-apply helpers in `mutation.rs` + 2
  tick-time sites in `segment.rs`: `wake_station_slot_neighbors`
  upstream + `wake_station`) reach the spatial-owned state through
  two transitional write-channels: `CommitResult.stations_woken`
  (commit) and a per-`Segment` `pending_station_wakes: Vec<StationId>`
  `#[rkyv(with = Skip)]` scratch (tick, drained in
  `SpatialSim::post_core`). Both retired.
  `mark_station_dirty` stays 100% core-side (called explicitly at
  the unbundled sites). `generate_demand_requests` gains an explicit
  `is_valid` skip so removal stays a no-op. `SAVE_VERSION` 7→8,
  `SPATIAL_PROTOCOL_VERSION` 3→4, `PROTOCOL_VERSION` unchanged.
  Wake_traj BYTE-IDENTICAL.
- **Phase 7a-iii**: the per-station drone reservoir (4
  `available_*` / `in_flight_*` SoA columns) AND the `StationConfig`
  drone-count slice (`local_drones` / `global_drones`, both
  `DroneModeConfig`) relocated out of
  `SegmentStationArrays`/`StationConfig` into the same
  `SegmentStationSpatialIndex` (now 10 columns: 2 mirrored + 8
  spatial-owned-mutable). The conservation invariant
  `available + in_flight == drone_count` moves with the data to the
  spatial-side `SegmentStationSpatialIndex::sanity_check_against_is_alive`.
  `DroneModeConfig` relocates to `factory-spatial` (leaf — same
  precedent as `GlobalPosition`). `StationSpec` gains 2 new top-level
  fields (`local_drones` / `global_drones`) so the wire `AddStation`
  op carries the data; `StationConfig` shrinks to substrate-only;
  `StationInfoCoreFields` drops 4 drone count fields (joined
  spatial-side via `SpatialSim::station_info`). `Universe::station_drone_counts`
  / `WorldRef::station_drone_counts` delete; the joined accessor is
  `SpatialSim::station_drone_counts(core, station, mode)`.
  `apply_station_drone_count_op` was a single push to a transitional
  `CommitResult.pending_drone_count_ops` channel
  (no dirty/wake at apply time — matched the "no side effects on
  validation failure" behavior); the spatial drain in
  `SpatialSim::commit_segment_batch_paired` validated + applied + ON
  SUCCESS called `s.station_index_mut().wake(sid)` inline AND
  recorded the sid for a post-spatial-drop
  `segment.mark_stations_dirty_batch(...)` pass. Spatial-side
  failures merged into the returned `CommitFailures` (Ok→Err
  promotion or extend), sorted by op_index ascending after merge.
  `Segment::mark_stations_dirty_batch` was added as a transitional
  `pub` API so factory-drone could cross-crate mark dirty after the
  drain's on-success arm. **Phase 7e Commit B retired the
  channel + apply helper + drain + builders + bare-commit arm; the
  `mark_stations_dirty_batch` API stays pub (re-classified as
  permanent cross-cutting cache infra).** `SAVE_VERSION` 8→9,
  `SPATIAL_PROTOCOL_VERSION` 4→5, `PROTOCOL_VERSION` 26→27
  (`SegmentOp::AddStation` carries the widened `StationSpec`).
  Wake_traj BYTE-IDENTICAL.

- **Phase 7b** (Commit B): substrate seam agent-vocab
  cleanup. `CoreEffect::StationDrone` (with `StationDroneDir`, `mode:
  TransportMode`, `energy: CompactEnergy`) deleted; replaced by the
  substrate-only `CoreEffect::PortEnergyWithdraw { node, qty }` (the
  energy debit half) plus spatial-side
  `factory_drone::segment_spatial_state::SchedulerApplyEvent` on a
  new `SegmentSpatialState.scheduler_apply_queue: BTreeMap<Ticks,
  Vec<SchedulerApplyEvent>>` field (the agent-side reservoir
  bookkeeping + return-tick wake — kinds `Dispatch { owner, mode }` /
  `Return { owner, mode }`). `EffectKind` substrate kind tag
  renamed + reduced to `{EnergyWithdraw, Withdraw, Deposit}` (was
  `{Dispatch, Pickup, Delivery, Return}`). Cancel-lane uses a
  parallel `SchedulerEventKindTag`-keyed spatial sweep alongside the
  substrate `EffectKind`-keyed `sweep_effects`. Pre-phase drain
  drains both queues at the same tick (substrate first). wake_traj
  BYTE-IDENTICAL — return-wake fires from the spatial drain at the
  same ambient `wake_trace::current_tick` bucket the deleted
  `StationDrone In` arm used (the tick was set in the
  then-`pre_core_structural` hook — today the orchestrator sets it in
  `CompositionDriver::run` before any addon hook — and bumped by
  `advance_tick` at tick-end, unchanged mid-tick); state_traj re-records once at
  the bump. `SAVE_VERSION` 9→10, `SPATIAL_PROTOCOL_VERSION` 5→6,
  `PROTOCOL_VERSION` 27→28 (the changed `EnqueuedEffect` shape rides
  `WorldSnapshotBundle.segments`).

- **Phase 7c**: observable split + channel retirement.
  `PortSupplyObservable` (the pre-7c 8-field mixed substrate+consumer
  observable) deleted; replaced by the pure-core
  [`factory_core::drone::PortObservable`](../../crates/factory-core/src/drone/effect.rs)
  (7 fields: `{port, station_present, available, push_enabled,
  available_energy, became_non_full, became_non_empty}`) + the
  (then) consumer-side `factory_drone::PortSupplyJoined`
  (joined the core observable with per-segment
  `SegmentStationSpatialIndex`'s 4 spatial-domain fields:
  `coordinates`, `network_id`, `available_local_drones`,
  `available_global_drones`; **later removed** — see the
  supersession note at the end of this entry). The two pre-7c transitional wake
  channels (`CommitResult.stations_woken` + `Segment.pending_station_wakes`)
  are deleted and replaced by `Vec<PortObservable>` channels at the
  same two ownership sites (`CommitResult.port_observables` for
  commit-time, `Segment.port_observables` for tick-time —
  `#[rkyv(with = Skip)]`, `pub(super)` field + the `pub fn
  take_port_observables()` method accessor, retiring
  `pending_station_wakes`'s transitional widened `pub`).
  `apply_station_slot_{add,remove}_items` push to
  `CommitResult.port_observables`; `wake_station_slot_neighbors`
  upstream + `wake_station` push to `Segment.port_observables`.
  `SpatialSim::commit_segment_batch_paired` drains the commit-time
  Vec; `SpatialSim::post_core` drains the tick-time Vec; both call
  `station_index.wake(obs.port.port.station)` per event. `rebuild_pickup_broadcasts`
  reordered BEFORE `apply_scheduler_event` in the
  then-`apply_due_effects` hook
  so the join in `PortSupplyJoined::from_observable_and_index`
  reads `available_drones` BEFORE `Dispatch` decrements it (matches
  the pre-7c "snapshot-at-PortWithdraw-apply-time" timing exactly).
  **No version bumps** (`PortObservable`/`AppliedPortWithdraw`/the
  two channels are all in-memory or `#[rkyv(with = Skip)]`).
  **wake_traj BYTE-IDENTICAL** (same per-site emit cardinality, same
  ambient tick bucket — verified parity 5/5 NOT re-recorded);
  **state_traj BYTE-IDENTICAL** (the rebuild reorder restores pre-7c
  capture timing).
  **Superseded**: `PortSupplyJoined` and the per-pickup
  `AppliedPortWithdraw` payload are gone — the applied-withdraw log is now
  a thin `(StationId, StationGeneration)` record, and the pickup
  rebroadcast re-snapshots each touched station live (post-wave,
  post-Dispatch in `post_core`) via `broadcast_station_capacity`, the same
  per-station join the periodic and cancel-poke producers use.
  `PortObservable` remains, now serving only the wake channels.
  The `StationSlots.became_non_*: Vec<bool>`
  cleanup originally proposed here was deferred — analysis showed the
  bools are the per-slot per-tick dedup substrate for the intra-core
  belt-wake path; deleting them would either keep equivalent
  bookkeeping under a new name or change wake cardinality. This was
  closed **wontfix**: the bools stay — load-bearing dedup substrate,
  no consumer needs the un-deduped per-setter view.

- **Phase 7d**: `StructuralEvent` carrier cleanup.
  `Universe.structural_log: Vec<(StructuralEvent, DroneNetworkId)>`
  → `Vec<StructuralEvent>` (carrier-clean); `CommitResult.structural_removals`
  shrinks symmetrically. The transitional `NetworkIdResolver` type
  alias + the three spatial-aware commit entries (`SegmentMutation::commit_with_resolver`,
  `SegmentMutation::commit_default_with_resolver`,
  `Universe::commit_segment_batch_with_network_id_resolver`)
  introduced in Phase 7a-i retire. The `*_with_resolver` shape replaced by
  `commit_no_assert` / `commit_default_no_assert` + a new
  `Universe::commit_segment_batch_paired_internal` paired-only entry
  (the `_with_network_id_resolver` rename): same assertion-bypass
  contract, no resolver parameter. The 7 inline `#[cfg(test)]` sites
  in `crates/factory-core/src/world/mutation.rs` migrate
  `commit_default_with_resolver(&|_, _| None)` →
  `commit_default_no_assert()`. The bare-commit station-op assertion
  **stays in place** with the remove-side reason transmuted (from
  "resolver" to "spatial-side `station_index.network_id` lookup in
  `consume_structural`"); the add-side / SetStationDroneCount reasons
  unchanged.

  The slot-reuse hazard (between-tick commits can reuse a freed slot
  via `SegmentStationArrays::add::free_list.pop_first()`; the spatial
  column-mirror does NOT track per-slot generations, so a stale
  `station_index.network_id(sid)` read after slot reuse returns the
  NEW station's value) is mitigated by **relocating the consume from
  per-tick (`pre_core_structural`, now folded into `pre_core`) to
  per-commit (the tail of
  `SpatialSim::commit_segment_batch_paired`, immediately after the
  add-mirror loop)**. The spatial-side join hits the just-tombstoned
  slot's stale-but-correct value before any subsequent commit can
  reuse the slot — equivalent safety to the prior
  `NetworkIdResolver` eager capture. The (now-in-`pre_core`) drain
  loop becomes a `debug_assert!(core.structural_log_is_empty())` —
  bare commits cannot push (assertion-gated), every paired commit
  drains at its tail, so the log is always empty at tick start.

  Lock order: `consume_structural` acquires the spatial guard for
  `port.segment`, does `pending_requests.retain` + reads
  `station_index.network_id(sid)` inside the same guard, drops, then
  calls `cleanup_drone_network_for_removed_station(&mut self, ...)`.
  No nested locks; segment-then-spatial order preserved.

  **No version bumps** (`Universe.structural_log` and
  `CommitResult.structural_removals` are both in-memory only — no
  rkyv derive on either type). `apply_at_tick = current_tick +
  drone_pipeline_delay` is identical between per-tick and per-commit
  drains because `core.current_tick()` is constant across the
  between-tick mutation-ingress window (the trailing `advance_tick`
  addon hook ran at tick T's end; no between-tick code mutates
  `current_tick`). **wake_traj BYTE-IDENTICAL** (consume_structural
  fires no wakes — `pending_requests.retain` is wakeless,
  `cleanup_for_removed_station` produces `DemandExpired` entries
  without `wake()` calls); **state_traj BYTE-IDENTICAL** (identical
  `DemandExpired.apply_at_tick` and FIFO order at tick T+1
  `decide()` merge).

- **Phase 7e**: `SetStationDroneCount` wire-op relocation
  from `factory_core::world::wire_ops::SegmentOp` to
  `factory_drone_protocol::mutation::SpatialSegmentOp`. **Two
  commits, both landed:**
  - **Commit A** `af64cd4` — additive infrastructure: new
    `SpatialSegmentOp` enum + `StationWireRef` (External-only ref) +
    envelope types (`SpatialSegmentMutationRequest` /
    `Scheduled` / `Rejected` / `AppliedSpatialSegmentMutation`) +
    `SpatialOperationFailureInfo` / `SpatialMutationRejectionReason` /
    `SpatialWireApplyError` in factory-drone-protocol; new pub
    `apply_wire_spatial_segment_batch` apply pipeline; new pub
    `SpatialSim::apply_station_drone_count_change` seam (encapsulates
    private `station_index_mut` / `set_drone_count` / `wake` mutators
    + cross-crate `Segment::mark_stations_dirty_batch` cache-update
    call, with an internal `is_valid` guard); promoted
    `Universe::validate_station_ref` from `pub(super)` to `pub`;
    lifted `ClientId` + `ScheduledMutationOrigin` from
    `factory-protocol` to `factory-types` (leaf). 8 direct tests
    (success + stale-ref + DroneError + SegmentMissing + mixed
    ordering + tombstoned-station + direct-seam is_valid guard +
    Set(0)). `SPATIAL_PROTOCOL_VERSION` 6 → 7 (additive). All
    existing callers untouched (byte-additive).
  - **Commit B** — switch + retirement: delete
    `SegmentOp::SetStationDroneCount` variant + 5 reference sites in
    `factory_core::world::wire_ops`; delete 3 resolver pattern arms
    in `factory_protocol::resolver`; delete
    `PendingOperation::SetStationDroneCount` + 4 builder methods
    (`set_station_drone_count` / `add_station_drones` /
    `remove_station_drones` / `set_station_drone_count_change`) +
    `apply_station_drone_count_op` + `station_drone_ops` bin in
    `commit_inner` + `station_drone_count_ops_iter`; delete
    `CommitResult.pending_drone_count_ops` field; delete bare-commit
    assertion's `SetStationDroneCount` arm + message text; delete
    Channel-A drain in `SpatialSim::commit_segment_batch_paired`
    (the `successful_dirty_marks` / `spatial_failures` orchestration
    + post-drop `mark_stations_dirty_batch` pass tied to it).
    Migrate 5 in-process tests in
    `crates/factory-drone/tests/drone/station_mutation.rs` from the
    deleted `batch.{add,remove,set}_station_drone_count*` builders to
    the new pub `SpatialSim::apply_station_drone_count_change` seam.
    `Segment::mark_stations_dirty_batch` re-documented as **permanent
    cross-cutting cache infra** (was originally "transitional, retired
    once this landed" — the re-classification is the Phase 7e §(a) finding:
    cache_tracking is auxiliary client-cache infrastructure, not
    part of the substrate↔consumer state cut; both core-internal and
    spatial-internal mutations need to mark stations dirty for cache
    refresh). `PROTOCOL_VERSION` 28 → 29 (SegmentOp loses a variant
    — rkyv layout shifts); `SAVE_VERSION` + `SPATIAL_PROTOCOL_VERSION`
    unchanged (server/client wire-envelope integration deferred to
    a follow-up commit). **Wake_traj BYTE-IDENTICAL** (no wake-site
    moves; the spatial-side seam wakes at the same ambient
    `wake_trace::current_tick` as the prior Channel-A drain
    did); **state_traj BYTE-IDENTICAL** (no parity-golden test
    exercises SetStationDroneCount).

- **Phase 7e-followup**: server/client wire-envelope
    integration for the relocated
    `factory_drone::mutation::SpatialSegmentOp::SetStationDroneCount`
    (the deferred Commit B scope). Adds:
    `pending_spatial_segment_mutations: BTreeMap<Ticks, Vec<ScheduledSpatialMutation>>`
    on `ServerSubsystem` + the new `apply_pending_spatial_mutations_impl`
    slotted into `execute_tick_impl` between segment-family and
    power-topology-family applies (`Universe → Segment → SpatialSegment
    → PowerTopology`). `HandleFamily::SpatialSegment` +
    `AppliedMappings::SpatialSegment { segment_id }` (empty-payload
    variant — no `Add*` ops ⇒ no pending→real id mappings) carry the
    per-handle lifecycle. `ServerInput::ClientSpatialMutation` +
    `ServerOutput::{BroadcastSpatialSegmentMutationScheduled,
    RejectSpatialMutation}` are the server-side wire surface;
    `ClientInput::{Send,Receive}SpatialSegmentMutation*` +
    `ClientOutput::{SendSpatialSegmentMutationRequest,
    SpatialMutationAccepted, SpatialMutationRejected,
    SpatialMutationApplied}` mirror on the client side.
    `SpatialTick.spatial_segment_mutations_applied: Arc<[AppliedSpatialSegmentMutation]>`
    is the per-tick apply stream (per-world bucketed +
    per-client-filtered, same shape as
    `ServerTick.segment_mutations_applied`).
    `SpatialWorldBundle.pending_spatial_segment_mutations:
    Vec<SpatialSegmentMutationScheduled>` is the per-world resync
    rehydration set (mirrors `WorldSnapshotBundle.pending_segment_mutations`).
    Client-side: `scheduled_spatial: BTreeMap<Ticks, Vec<…>>` on
    `ClientRequestBookkeeping` + the matching
    `apply_scheduled_spatial_mutations_impl` calls the same
    `apply_wire_spatial_segment_batch` the server calls (lockstep
    determinism). `WorldMutator::request_spatial_segment` exposes
    the submission API. Factory-host integration:
    `LocalClientRequest::SpatialMutation` +
    `LocalClientEvent::SpatialMutation{Accepted,Rejected,Applied}`
    route the listen-host loopback (the spatial-tick drain emits
    `SpatialMutationApplied` for the local client; single-apply
    invariant verified by `listen_mode_spatial_mutation_roundtrip_fires_applied`).
    The wire-envelope `mutation` module relocated from
    `factory-drone-protocol` → `factory-drone` to avoid a
    `factory-drone → factory-drone-protocol` cycle introduced by
    the new `SpatialWorldBundle` field; re-exported via
    `factory_drone_protocol::mutation` so consumer imports are
    unchanged. `PROTOCOL_VERSION` 29 → 30
    (`AppliedMappings::SpatialSegment` variant added);
    `SPATIAL_PROTOCOL_VERSION` 7 → 8 (`SpatialTick` +
    `SpatialWorldBundle` fields added); `SAVE_VERSION` unchanged.
    **Wake_traj BYTE-IDENTICAL** (no wake-site moves; the apply
    pipeline delegates to the `apply_station_drone_count_change`
    seam at the same ambient `wake_trace::current_tick`).
    **state_traj BYTE-IDENTICAL** (no parity-golden exercises
    `SetStationDroneCount`).

- **Substrate-level energy reservation**: mirrors the
    item-side `reserved_incoming` pattern for energy.
    `StationPowerBuffers` gains a `reserved_energy: Vec<CompactEnergy>`
    SoA column; `PortEnergyReserve` joins the substrate seam
    vocabulary — applied in place at flight commit under the live
    segment lock
    ([`SegmentPortState::apply_port_energy_reserve`](../../crates/factory-core/src/drone/segment_state.rs)),
    never enqueued (`EffectKind` unchanged). (Shipped as a
    `CoreEffect` variant; the #150 review later dropped the two
    never-enqueued reservation variants, making `CoreEffect` exactly
    the queueable subset.) `consume_amount` becomes
    infallible bookkeeping; cancel-time release iterates the now-
    returned swept entries from
    [`SegmentPortState::sweep_effects`](../../crates/factory-core/src/drone/segment_state.rs).
    Both flight-commit ingress paths (`SpatialSim::enqueue_outputs`
    server batched + `SpatialSim::enqueue_flight_events` legacy
    per-flight) call the shared `reserve_flight_energy` helper inside
    the supplier-segment lock. Legacy `enqueue_flight_events` gains a
    past-tick guard for client wire-ingest defense-in-depth.
    `SAVE_VERSION` 11→12, `PROTOCOL_VERSION` 30→31 (the new
    `CoreEffect` variant changes the rkyv enum tag-space; `CoreEffect`
    rides the wire via `Segment.port_state.effect_apply_queue` →
    `UniverseSnapshot.segments` → `WorldSnapshotBundle.segments`).
    `SPATIAL_PROTOCOL_VERSION` unchanged (spatial wire never carries
    `CoreEffect`). **Wake_traj BYTE-IDENTICAL** (reserve/release are
    silent on the wake channel; existing post-`consume_amount` wakes
    via `fill_station_buffers`' `was_waiting && was_empty && buffer > 0`
    transition are preserved). **state_traj re-records** (the new
    column reshapes the `StationPowerBuffers` rkyv archive — empty Vec
    column still adds a length prefix, so every tick that has any
    station re-hashes). The station-slot-reuse ABA deferred here
    (cancel-release AND apply, energy + the pre-existing item side)
    **was subsequently closed**: the three queued substrate variants
    (`PortWithdraw` / `PortDeposit` / `PortEnergyWithdraw`) carry a
    `station_generation: StationGeneration` stamp captured at enqueue
    time, and apply / cancel-release gate on `is_valid` plus a
    matching stamp; the spatial-side
    `SchedulerEventKind::{Dispatch, Return}` events got the same
    stamp + gate in a follow-up.

The Phase-7f client replication path landed, closing the phase.
`SegmentPortState.station_arrays` stays `pub` (the cross-crate
disjoint-field-borrow seam — see its field rustdoc); like the five
`pub` core sub-tick seams above, re-encapsulating it is deliberately
deferred until a concrete second consumer exists (un-tracked).

Wake_traj byte-identity rests on `wake_trace::current_tick` being
set once per production tick (by
`CompositionDriver::run` right after the per-tick span enter, BEFORE
any addon hook — earlier it lived inside `SpatialSim`'s
then-`pre_core_structural` hook) plus the per-tick bucket
being sorted before hashing — relocating a `record_immediate` to a
later point within the same tick / same
`commit_segment_batch_paired` keeps the bucket value identical. Phase
7a-ii (wake state), 7a-iii (drone-count), and 7b (substrate seam
agent-vocab) all asserted wake_traj NOT re-recorded; verified by
git-diff — zero `wake` line changes across all 5 parity goldens;
`disposition_apply_matrix.txt` entirely unchanged as the negative
control.
