# Closed-core boundary — the `factory-core` ⊥ consumer cut (target design)

**Status (2026-05-20): design-of-target.** This doc specifies the
target seam between the closed `factory-core` deterministic substrate
and N consumer layers (today: `factory-spatial`; potential later
consumers in the same shape: combat per-tick port I/O, construction
fleets, manual-ferry tooling). The as-built Steps 0–6 boundary is
[`spatial-boundary.md`](spatial-boundary.md); this doc is the next
phase — completing the cut that Step 5c-ii deferred (`SegmentPortState`
is a *"`pub` STAY-core seam"* per `factory-core/src/drone/segment_state.rs:66`)
by folding the residual logistics-domain state out of `factory-core`
behind a substrate-only seam.

**Maintenance clause:** when the litmus, the seam vocabulary
(`CoreEffect`/observable projection/`StructuralEvent` carrier), the
two-ingress taxonomy, or the substrate↔consumer state partition
changes — including any future consumer added under the same model —
update this file in the same commit. The litmus is the rule future
contributors apply when classifying new state.

## 1. The litmus

A piece of state belongs in `factory-core` (the substrate) **iff**:

> **(1)** core's own per-tick simulation reads it to decide what to
> do, **or**
>
> **(2)** extracting it would require expanding the seam vocabulary
> with new substrate-level primitives.

State that fails both — read only by consumers (to decide what to push
to the substrate) **and** extractable behind the existing generic seam
— is consumer-domain.

The two parts catch different cases:

- **Part 1 (the read test, operational):** who reads it for what
  purpose. If only the consumer's logic depends on it, it's
  consumer-domain regardless of where it's currently stored. "Who
  reads" means whose deterministic tick is observably different
  without it; storing-but-never-reading-for-decisions does not
  count.
- **Part 2 (the seam-contraction test, consistency):** a genuine
  extraction makes the seam vocabulary *shrink* (consumer-specific
  terms disappear) or stay the same (only generic graph terms
  remain). If extraction would force the seam to *grow* with new
  substrate concepts, the thing itself is substrate.

### Validation (including the proxy-breaking case)

The naïve "manual-fallback" framing — *could a player ferrying items
by hand replace this?* — is a useful intuition but breaks on belts
(players could approximate continuous flow with constant
attention; that doesn't mean belts can be cleanly extracted). The
two-part test is the criterion the proxy was approximating.

| Item | Part 1: read by core's tick? | Part 2: extraction contracts the seam? | Verdict |
|---|---|---|---|
| Belts (item positions, motion, fullness) | **Yes** — belt-flow loop every tick | **No** — would expand seam with belt internals | **substrate** |
| Item slots (`StationSlotConfig`, `reserved_incoming`, fullness flags) | **Yes** — port/belt logic every tick | **No** — port concept itself would externalize | **substrate** |
| Power consumer slot (`power_consumer_id`) + buffer + charge math | **Yes** — power-network tick every step | **No** — power network would learn external-consumer concepts | **substrate** |
| `StationConfig.{energy_buffer_capacity, energy_charge_rate, slots, slot_limit_config_id}` | **Yes** — read by power tick / port logic | **No** | **substrate** |
| Drone reservoir (`available_*_drones`, `in_flight_*_drones`) | **No** — only spatial reads (dispatch decisions) | **Yes** — `CoreEffect::StationDrone` *disappears* | consumer |
| Station-level `is_awake` / `wake_at_tick` | **No** — only spatial reads (demand-gen wake) | **Yes** | consumer |
| `network_id` (drone-network membership) | **No** — only spatial reads | **Yes** | consumer |
| `coordinates` (per-station storage) | **No** — only spatial reads (distance match) | **Yes** | consumer |
| `StationConfig.{local_drones, global_drones}` (drone-count config) | **No** — only the conservation invariant reads it | **Yes** — invariant moves with reservoir | consumer |

Belts and item slots correctly classify as substrate; the rest is the
**target leave-set** (everything currently in `SegmentStationArrays`
that today fails the litmus by part 1 *and* extracts under part 2).

The litmus answers *correct placement*, not *priority*. Something can
classify as consumer-domain cleanly and still cost meaningful refactor
work to relocate; cost is tracked in the open-items list (§8), not
re-litigated against the litmus.

## 2. The seam vocabulary

The seam is **agent-agnostic**: it names only substrate concepts —
`{port, node, item, energy, qty}` — and never an agent (drone, bot,
hand). This is what makes N consumers structurally possible and what
the part-2 litmus enforces.

### 2.1 Outside → core (effects, exhaustive)

```
PortReserve        { port, qty }                                       — reserve incoming capacity.        No wake.   In-place at schedule-time.
PortDeposit        { port, station_generation, item, qty }             — add items.                        Wakes intrinsically.  Apply gen-gated (#119).
PortWithdraw       { port, station_generation, item, qty }             — remove items; record observable.  No wake.   Apply gen-gated (#119).
PortEnergyReserve  { node, qty }                                       — reserve outgoing energy budget.   No wake.   In-place at flight commit.  #118
PortEnergyWithdraw { node, station_generation, qty }                   — debit a node's power buffer.      No wake.   Apply + cancel-release gen-gated (#119). Infallible post-#118 (precondition = prior PortEnergyReserve).
StructuralEvent::{ PortAdded | PortRemoved | PortConfigChanged }(CorePort)
```

**In-place vs queued.** `PortReserve` and `PortEnergyReserve` are the two
in-place reservation variants: applied synchronously at schedule-time
(demand-gen for items via
[`SegmentPortState::apply_port_reserve`](../../crates/factory-core/src/drone/segment_state.rs);
flight commit for energy via
[`SegmentPortState::apply_port_energy_reserve`](../../crates/factory-core/src/drone/segment_state.rs)),
never enqueued onto `effect_apply_queue`. The `EffectKind` tag set
omits both — only the cancellable variants (`{EnergyWithdraw, Withdraw,
Deposit}`) need cancel-lane sweep discriminants. **The queued variants
apply core-side, at the wave head (GH #157)**:
[`Segment::apply_due_port_effects`](../../crates/factory-core/src/world/segment.rs)
drains `effect_apply_queue` as the first statement of
`Universe::prepare_and_run_segment`, per segment on its pinned wave
worker — a litmus upgrade (read-test, §1 part 1): the queue is read by
core's **own per-tick simulation**, consumers are pure producers on
the channel, and the per-withdraw observation rides the
`Segment.applied_port_withdraws` sibling channel back out (drained by
the consumer's `post_core`). **The post-#118
contract**: every `PortEnergyWithdraw` enqueued onto a segment's
`effect_apply_queue` has a matching, already-applied `PortEnergyReserve`
on the supplier's `StationPowerBuffers.reserved_energy[supplier]` column;
apply-time `consume_amount` is infallible bookkeeping that decrements
both columns. The cancel sweep returns swept entries so the cancel path
can release the reservation per unfired `PortEnergyWithdraw`.

**Station-slot ABA defense (#119).** Each of the three queued variants
carries a `station_generation: u16` captured at enqueue time from the
target station's `SegmentStationArrays.generations[idx]` sidecar.
Apply (`Segment::apply_due_port_effects` — core-owned at the wave head
as of GH #157) and energy cancel-release
(`SpatialSim::cancel`'s swept-Vec loop) validate `is_valid(target_station)
&& generation(target_station.idx()) == Some(stamp)` before any slot
mutation; a mismatch (slot reused or tombstoned since enqueue) silently
skips. The OLD occupant's reservation/buffer was zeroed at tombstone
(`StationPowerBuffers::remove_consumer` zeros `reserved_energy[idx]`;
`SegmentStationArrays::remove_station` resets `slot_states[idx] =
StationSlots::default()`), so the OLD-side leak is benign; the
generation gate is what keeps NEW's accounting untouched. Both
`is_valid` AND generation are required — a tombstoned-but-not-yet-
reused slot keeps its pre-tombstone generation (the bump happens on
REUSE, not on tombstone), so generation alone would falsely match.
Stamps are LOCAL captures by each peer in
`SpatialSim::enqueue_flight_events` / `collect_flight_events` (inside
the per-segment lock that owns the target station's `SegmentStationArrays`);
lockstep peers agree because they apply mutations in the same order
from the same authoritative wire. `PendingRequest` is unstamped — the
`SpatialSim::consume_structural` retain on station removal closes
the demander-side `pending_requests`-path ABA by construction.

`crates/factory-core/src/drone/effect.rs` (as of Phase 7b / #105):
`CoreEffect::StationDrone` (with `StationDroneDir` and `mode:
TransportMode`) is **deleted**. The Out-side energy debit became the
generic `PortEnergyWithdraw`; the Out-side reservoir decrement and
the In-side reservoir increment + scheduler wake are spatial-internal
events on
[`factory_spatial::SegmentSpatialState`](../../crates/factory-spatial/src/segment_spatial_state.rs)'s
new `scheduler_apply_queue: BTreeMap<Ticks, Vec<SchedulerApplyEvent>>`
field (kinds: `Dispatch { owner, mode }` / `Return { owner, mode }`).
A bare drone return moves nothing in the substrate (no items, no
energy — the deleted pre-#105 substrate-side `CoreEffect` Return
helper passed `energy: 0`), so its spatial-only event composition is
value-preserving by construction.

The substrate kind tag `EffectKind` similarly shrinks to substrate
vocabulary: `{EnergyWithdraw, Withdraw, Deposit}` (one per cancellable
substrate-effect variant). `PortReserve` is applied in-place by
demand-gen and never enqueued onto `effect_apply_queue`, so it has no
kind discriminant. Agent-side cancel-lane sweeps go through a parallel
spatial-side `SchedulerEventKindTag` (`{Dispatch, Return}`) on the
consumer's queue.

### 2.2 Core → outside (observability projection)

Core emits a **purely-core** port projection — no consumer
vocabulary:

```rust
pub struct PortObservable {
    pub port: CorePort,                           // (segment, station, slot)
    pub station_present: bool,
    pub available: u16,
    pub push_enabled: bool,
    pub available_energy: CompactEnergy,
    pub became_non_full: bool,
    pub became_non_empty: bool,
    // — no coordinates, no network_id, no drone counts —
}
```

Each consumer maintains its **own per-station agent index**
(`{coordinates, network_id, reservoir, ...}` for the drone consumer)
and **joins** core's projection with its index by port id to form
its scheduling input. Phase 7c (#106) landed this: core's
[`factory_core::drone::PortObservable`](../../crates/factory-core/src/drone/effect.rs)
is the pure-core projection;
[`factory_spatial::observable_join::PortSupplyJoined`](../../crates/factory-spatial/src/observable_join.rs)
is the consumer-side join (drone consumer's `{coordinates, network_id,
available_local_drones, available_global_drones}` composed from the
per-segment `SegmentStationSpatialIndex`). The pre-7c mixed
`PortSupplyObservable` was deleted along with the channel-rename
follow-on (`CommitResult.stations_woken` →
`CommitResult.port_observables: Vec<PortObservable>` and
`Segment.pending_station_wakes` → `Segment.port_observables:
Vec<PortObservable>`); the spatial `SpatialSim` drains both
post-7c channels and calls `station_index.wake(obs.port.port.station)`
per event (1:1 retitling, wake-cardinality preserved → wake_traj
BYTE-IDENTICAL, no version bumps).

### 2.3 Structural events

The `StructuralEvent` log is **carrier-clean** (Phase 7d / #107
landed):

```rust
// As-built (factory-core/src/world/orchestrator.rs):
structural_log: Vec<StructuralEvent>          // port-lifecycle ONLY
```

Spatial joins `port → network_id` from its own per-station index
before its cleanup runs.
[`factory_spatial::SpatialSim::consume_structural`](../../crates/factory-spatial/src/sim.rs)
acquires the spatial guard for the entry's `port.segment`, runs
the demander-side `pending_requests` clear AND reads
`station_index.network_id(sid)` inside the same guard, drops the
guard, then calls
`cleanup_drone_network_for_removed_station(network_id,
station_ref)`. The column-mirror's `on_removed` is a no-op, so the
just-tombstoned slot's stale-but-correct value sits at
`station_index[idx]` for the join.

The **per-commit ordering contract** — `pending_requests` clear
*then* drone-network cleanup — is preserved because the join
happens in spatial, on spatial's data, in spatial's order. The
**drain** lives at the tail of
[`SpatialSim::commit_segment_batch_paired`](../../crates/factory-spatial/src/sim.rs),
immediately after the add-mirror loop (where `station_index` is
freshly seeded for this commit's adds), so the spatial-side join
hits the just-added value AND no subsequent commit can reuse the
slot via `free_list.pop_first()` before the consume runs. Pre-7d
the consume ran tick-start (`pre_core_structural`, now folded into
`pre_core` — D5 had renamed it `reconcile`) and the carrier
shipped the eager-captured `network_id` via the transitional
`NetworkIdResolver`; #107 retired both — the per-commit drain is
the slot-reuse safety net.

### 2.4 Wake

**No raw "wake this entity" core primitive.** Every core wake is
intrinsic to a real graph mutation: `PortDeposit` wakes (items
arrived); item-buffer charging wakes via the power tick;
`PortWithdraw` does not wake (belt re-flow is core's internal
`became_non_full` flag, not a seam concern); `PortReserve` does
not wake (a reservation is a promise); `PortEnergyReserve` does
not wake (a substrate-level energy reservation is also a promise —
no `waiting_for_power` bit transitions on reserve, only on the
fire-time `consume_amount`); `PortEnergyWithdraw` does not wake
(an energy debit is not a graph mutation per se — the substrate
clamp / brownout updates a buffer level but doesn't schedule any
logistics work). Phase 7b (#105) confirmed this end state: the
drone-return wake left with the reservoir to the spatial scheduler
(it fires from
`factory_spatial::segment_spatial_state::apply_scheduler_event`'s
`SchedulerEventKind::Return` arm — agent-domain, not substrate).
#118 preserved this contract: the new in-place
`apply_port_energy_reserve` and the cancel-time
`release_energy_reservation` both mutate substrate without
touching the wake channel. After the cut, every remaining core
wake follows a substrate mutation.

## 3. State partition

The substrate↔consumer cut, made concrete:

```
   ┌─────────────────── factory-core (SUBSTRATE) ───────────────────┐
   │                                                                 │
   │   Belts, factories, routers, fluid networks, power networks     │
   │   Port item slots (StationSlotConfig, reserved_incoming,        │
   │     became_non_*, slot state SoA)                               │
   │   Power consumer node (power_consumer_id, energy buffer,        │
   │     energy_buffer_capacity, energy_charge_rate)                 │
   │   Item-graph & power-graph deterministic tick                   │
   │   global_ids (entity identity for replication)                  │
   │   StationConfig::{slots, slot_limit_config_id,                  │
   │                   energy_buffer_capacity, energy_charge_rate}   │
   │   PortObservable producer + StructuralEvent log                 │
   │                                                                 │
   └─────────────────────────────────────────────────────────────────┘
                              ↑↓  generic seam (§2)
   ┌───────────── consumer crate (e.g. factory-spatial) ─────────────┐
   │                                                                 │
   │   Per-station agent index, per-segment SoA:                     │
   │   • drone reservoir (available_*, in_flight_*)                  │
   │   • is_awake, wake_at_tick (logistics-scheduling wake state)    │
   │   • network_id, coordinates                                     │
   │   • DroneModeConfig (the moved StationConfig slice)             │
   │   Scheduler: DroneNetwork / FlightArrays / SupplierCache /      │
   │              DroneQueues (already here from Steps 0–6)          │
   │   pending_requests, demand-gen, capacity broadcast              │
   │   Cancel lane (CancelOp / CancelFlightRef)                      │
   │   Spatial wire: SpatialTick / DroneSegmentOutputs               │
   │     — gains a per-segment drone-count projection                │
   │   Player wire op: SetStationDroneCount                          │
   │     (moves from factory-protocol to factory-spatial-protocol)   │
   │                                                                 │
   └─────────────────────────────────────────────────────────────────┘
```

`StationConfig` is split: the slot/energy fields stay core
(factory-graph properties); the drone-count fields (`local_drones`,
`global_drones`) leave with the reservoir, because the conservation
invariant `available + in_flight == drone_count`
(`station.rs:1657-1672`) lives entirely on the moving side
post-cut.

## 4. Two-ingress taxonomy

The codebase has exactly two ingress classes into the substrate; new
work picks the one matching its shape, not a third:

| | **Mutation API** | **Effect seam (this doc)** |
|---|---|---|
| Surface | `SegmentMutationBatch` / `commit_segment_batch` / `schedule_server_mutation` | `CoreEffect` + per-segment apply queue |
| Cadence | Discrete, player-paced or upper-layer | High-frequency, per-tick |
| Failure | Can fail (validation, ABA refs) | Cannot fail (clamp / brownout) |
| Example consumers | Player ops; combat-as-`SegmentMutationRequest`; construction's `schedule_server_mutation` | Drone logistics; any future per-tick port I/O |
| Wire | `factory-protocol` (or `factory-spatial-protocol` for consumer-domain ops) | Spatial wire carriers per consumer |

A consumer that does **per-tick port I/O at existing ports** uses the
effect seam. A consumer that does **discrete validatable
structural/config edits** uses the mutation API. The drone subsystem
is the first effect-seam consumer; combat and construction sit on the
mutation API today and were verified (codex C8) not to need the
effect seam.

The effect seam's **apply point is core's own wave** (GH #157):
consumers enqueue, core drains at the head of each segment's wave slot
(`Segment::apply_due_port_effects`), and the seam stays
mailbox-in / observations-out — no callbacks. Any consumer's
`pre_core` enqueue (same-tick included) lands before the drain
regardless of composition slice order; `post_core` producers must
future-stamp.

## 5. Multi-consumer extensibility

Step 6 (`composition::{Addon, CompositionDriver}` in
`factory-composition/src/lib.rs`, its own crate since #153,
re-exported as `factory_spatial::composition`) makes ≥2 effect-seam consumers
*structurally* possible. The agent-agnostic seam vocabulary makes
that *semantically* sound: each consumer (a) owns its agent state,
(b) reads only the pure-core observable + its own join, (c) emits
only the §2.1 effects.

### The five composition surfaces (second-stateful-addon checklist)

The `Addon` trait covers only the **tick** surface. A *stateful*
addon composes with core on five surfaces; the other four are
single-consumer today — hard-wired to `SpatialSim` or left as
convention — with no generic slot:

| Surface | Today |
|---|---|
| 1. Tick | **Generic** — `Addon::{pre_core, post_core}` under `CompositionDriver::run` |
| 2. Commit | **Hard-wired** — `SpatialSim::commit_segment_batch_paired` bookends core's commit and owns the per-commit structural-log drain (single-owner) |
| 3. Save / hash | **Hard-wired** — `SaveBlob { universe, spatial }` ([`spatial_snapshot.rs`](../../crates/factory-spatial/src/spatial_snapshot.rs)); `SpatialSim::state_hash` / `to_save_bytes` |
| 4. Resync / wire | **Hard-wired** — the `Spatial*` sibling envelopes (`SpatialSnapshot` / `SpatialUniverseContext` / `SpatialWorldBundle`), per-world bundle pairing, `SpatialTick` checksums |
| 5. Segment lifecycle | **Convention** — paired `SpatialSim::{add,insert,remove}_segment` hooks + the lazy reconcile ([`spatial-boundary.md`](spatial-boundary.md) §7.4) each addon must reimplement |

A second stateful addon must co-design all five before it lands: it
has no snapshot slot (3), no paired-commit sequencing (2), no resync
envelope or per-world bundle pairing (4), and must hand-copy the
lifecycle/reconcile pattern (5). Generalizing surfaces 2–5 is
**deliberately deferred** until such a consumer is concrete — the
same logic as the #117 deferral below: each generic slot is only
load-bearing once a real second consumer states its requirements
(e.g. the snapshot slot's shape depends on whether the addon's state
is per-segment, universe-level, or both; the commit slot on whether
it needs the structural log per-commit). Tracked on GH #150
("Explicitly deferred"). The rest of this section covers the
tick-surface concerns the generic slot already raises: queue
ordering, drain ownership, correlation namespace, wake-trace
ownership.

### Ordering is the orchestrator's responsibility

Cross-consumer **queue ordering** is a property of the orchestrator,
not the queue. `CompositionDriver` runs Addons in a fixed slice order;
each Addon's `pre_core` hook (the decide/enqueue step — the ex-`plan` /
`decide` hook, folded into `pre_core` at the #128 4→2 collapse) pushes
its effects via standard
`Vec::push` into the per-segment apply queue
(`BTreeMap<Ticks, Vec<EnqueuedEffect>>`, `segment_state.rs:94-103`).
The resulting inner-`Vec` interleaves consumers in deterministic
order without any queue-level discriminator — the within-`Vec` push
order is sufficient because the orchestrator guarantees a
deterministic across-Addon push order. Two `tests/composition.rs`
proofs cover the chain end-to-end:

- `composition_cross_addon_ordering` — orchestrator hooks fire in
  addon-slice order (the upstream property).
- `composition_push_order_matches_addon_slice_order` — when two
  pushing addons share `(segment, tick)`, `drain_effects_at` returns
  them in addon-slice order, and the order **flips** when the slice
  flips (the queue half of the chain, ruling out same-order
  coincidence).

No factory-lib-side change is required to support N consumers **for
queue ordering**: the embedder/orchestrator owns enqueue timing, and
apply remains FIFO within each `(tick, segment)` bucket.

This claim is bounded to ordering. A future second effect-seam
consumer (none exists today) has two other shared-channel concerns
that ordering does not address, and that must be revisited before it
lands:

1. **Drain ownership.** The channel-ownership contract
   ([`factory-composition` "Channel-ownership contract"](../../crates/factory-composition/src/lib.rs))
   gives each tick-time channel **exactly one** consuming caller. For
   `effect_apply_queue` that caller is **core itself** (GH #157: the
   wave-head `Segment::apply_due_port_effects`) — every addon is a
   pure producer, may *push* freely, but must not *drain*; the
   multi-consumer drain-ownership question for this channel is
   dissolved, not deferred. For the observation channels the consuming
   caller is an addon, and a second consumer either picks a different
   channel, shares the existing drainer, or co-designs a fan-out.
   **Post-Phase-7 review D3 + post-#118 review #121 footgun-2 full
   enforcement:** all channels are **runtime debug-asserted**
   (a per-tick drain counter; a second tick-time call fires
   `debug_assert!`).
   * `Universe::drain_structural_log` — Universe-resident `AtomicU8`,
     reset by `CompositionDriver::run` via
     `Universe::reset_per_tick_drain_counters` (D3). Per-commit drains
     inside `SpatialSim::commit_segment_batch_paired` bypass via the
     `Universe::drain_structural_log_per_commit` variant. **Post-#128**
     the two `Addon` hooks take `&Universe`, so no addon can drain this
     tick-level channel in-hook (it needs `&mut Universe`) — the
     debug-assert now guards a direct `&mut Universe` caller; a future
     second consumer that needs the structural log reads it per-commit
     or via its own `&mut Universe` ingress.
   * `SegmentPortState::drain_effects_at` +
     `Segment::take_port_observables` +
     `Segment::take_applied_port_withdraws`
     — per-segment `u8`, reset by `CompositionDriver::run` via
     `Universe::reset_per_tick_segment_drain_counters` (iterates every
     segment, debug-only). `drain_effects_at` is drained by **core**
     (the GH #157 wave-head apply; an addon's tick-time drain trips
     the counter); the two observation channels are drained by the
     drone addon in `post_core`.
   * `SegmentSpatialState::drain_scheduler_events_at` — per-segment
     `u8`, reset inside the drone addon's first hook
     (`SpatialSim::pre_core` →
     `SpatialSim::reset_segment_spatial_drain_counters`) since
     `factory-core` doesn't see `SegmentSpatialState`.

   All three new counters are `#[cfg(debug_assertions)]`-gated
   (zero release cost) and `#[rkyv(with = Skip)]`-excluded from
   save / `state_hash` (transient runtime invariant). `PartialEq`
   on the parent structs is manual to keep snapshot round-trip
   equality from depending on counter state. A future second
   drainer that picks any of these channels MUST share the existing
   owner or co-design a fan-out wrapper — the regression is now
   caught at debug-time, not silently in production.
2. **Correlation-namespace collision (RESOLVED post-#118 review #121
   footgun-1).** Pre-fix the substrate `PortDeposit` arm called
   `spatial.pending_requests.remove(&ee.correlation)`
   unconditionally — a drone-`RequestId` namespace lookup at a
   substrate-named seam. A second composition addon emitting
   `CoreEffect::PortDeposit` with a colliding correlation would
   silently destroy the drone's pending and mis-decrement an
   unrelated slot's `reserved_incoming`. **Fix (option (c))**: the
   demander-side cleanup relocated to a new drone-private
   [`SchedulerEventKind::DeliveryCleanup { demander: PortId }`](../../crates/factory-spatial/src/segment_spatial_state.rs)
   variant on `SegmentSpatialState.scheduler_apply_queue`. The drone
   subsystem enqueues both halves at flight commit
   (`SpatialSim::enqueue_flight_events` / `collect_flight_events`)
   via the shared `compose_delivery_cleanup` helper; cancel-lane
   `cancel_sweep_kinds` sweeps `DeliveryCleanup` in lockstep with the
   substrate `Deposit` for `OwnerKilledOutbound` / `Converted`. The
   substrate `PortDeposit` arm (in `Segment::apply_due_port_effects`
   as of GH #157) is purely substrate
   (`add_items` + `wake`); the substrate seam is genuinely
   namespace-agnostic by construction (the enum lives in
   `factory-spatial`; only the drone subsystem can enqueue this
   variant). Regression test:
   `crates/factory-spatial/tests/composition.rs::substrate_port_deposit_does_not_touch_drone_pending_requests`.
   Bumps: `SAVE_VERSION 12 → 13` + `SPATIAL_PROTOCOL_VERSION 11 → 12`
   (new variant on the archived scheduler queue); `factory_protocol::PROTOCOL_VERSION`
   unchanged. State_traj re-recorded for 4/5 parity goldens
   (wake_traj BYTE-IDENTICAL; the re-record is the motivated
   cleanup-order shift from substrate-loop to spatial-loop within
   the same per-segment lock, lockstep-safe via the SPATIAL_PROTOCOL
   bump).
3. **Ambient wake-trace ownership.** `wake_trace::current_tick` is
   process-global ambient state (a `static Mutex<WakeTraceState>`) that
   the parity oracle hashes per-tick.
   It MUST be set exactly once per orchestrator tick.
   **Post-Phase-7 review D5:** `CompositionDriver::run` owns the
   `wake_trace::set_current_tick` call (right after the per-tick
   span enter, before any addon hook). Pre-D5 the call lived inside
   `SpatialSim::pre_core_structural` (D5 renamed it `reconcile`; #128
   folded it into `pre_core`). The function stays `pub` (cross-crate) but
   carries a strong doc-comment warning that addon hooks must NOT
   call it — the orchestrator alone owns it.

### Deferred contract-hardening (GH #117)

GH #117 investigated pushing the three contracts above into the **type
system** (so they fail at compile time instead of relying on
doc-comments or debug-asserts). Conclusion — corroborated by Codex
(gpt-5.5, high effort) and an internal review — **defer all three**
until a second channel-consuming addon is concrete: each is only
load-bearing once ≥2 effect-seam consumers exist, so landing them now
would be a speculative abstraction with no driver. The validated shapes,
recorded so the next implementer doesn't re-derive them:

- **#1 (drain ownership).** A `&mut Universe`-derived capability does
  **not** work: addons legitimately hold `&mut Segment` via
  `Arc<Mutex<Segment>>`, so drain access is gated on the `MutexGuard`,
  not on `Universe` exclusivity. The real type shape is per-channel
  drain **leases** handed to selected addons by the orchestrator — a
  larger API redesign. The #121 footgun-2 runtime counters are the
  proportionate enforcement until then.
- **#2 (correlation namespace).** The apply-path collision is already
  closed (item 2 above). The **residual** hazard is the cancel-lane
  sweep: `SegmentPortState::sweep_effects` and
  `SegmentSpatialState::sweep_scheduler_events` match on the raw
  `correlation` field, so a second producer's colliding `RequestId`
  could be swept by a drone cancel. Fixing it means putting the
  namespace discriminator *in the serialized field* (a typed
  `CoreCorrelationId` enum) — `EnqueuedEffect` and `CancelOp` are
  rkyv-serialized, so that is a `SAVE_VERSION` + core `PROTOCOL_VERSION`
  + `SPATIAL_PROTOCOL_VERSION` bump. A producer-side `enqueue_*` split
  does not help (both producers still store indistinguishable
  correlations in the same queue). The enum's second variant **cannot
  be designed** until a real second producer states its identifier
  requirements.
- **#3 (wake-trace ownership).** The validated compile-time fence is
  **not** a `TickStamp` token (a token minted from `&mut Universe` is
  hoardable — it can be moved into an addon and reused via `&TickStamp`
  inside a hook, so it is only an accidental-misuse barrier). The
  correct shape is: make `wake_trace::set_current_tick` `pub(crate)` and
  expose `Universe::stamp_wake_trace_current_tick(&mut self)`. The setter
  then requires `&mut Universe` *at the call site*, which addon hooks
  (holding only `&Universe`) structurally cannot satisfy — a real fence,
  no wire/save bump. Deferred only because `wake-trace` is a test-only
  feature (no-op in production), so the fence guards test instrumentation
  against a second addon that does not yet exist.

## 6. Data-layout constraints

To honor when the detailed design is written. None of these are
new — they preserve the existing per-segment-pinned-thread model:

- The consumer's per-station index/reservoir lives as **per-segment
  SoA inside the consumer's per-segment state** (e.g. spatial's
  `SegmentSpatialState` — already per-segment, already
  `BTreeMap<SegmentId, Mutex<…>>` from Step 5a-i). Dispatch/return
  bookkeeping is then a local op on the segment's own consumer state,
  co-located with where its effects apply on the segment's pinned
  thread.
- The non-local part (cross-segment / cross-network matching) stays
  at universe level (`DroneNetwork`) and **emits per-segment effect
  batches**. The local part (apply into the segment's slot SoA,
  consumed by that segment's machines) runs on the segment's pinned
  thread.
- **Batch effects by target segment before apply** — touch each
  segment's lock + cache lines once per tick, not once per flight.
  The per-flight-`BTreeMap`-lookup pattern is the explicit
  anti-pattern.

## 7. Current vs target (the gap)

Phases 7a-i (#102), 7a-ii (#103), and 7a-iii (#104) have landed: per-station
`network_ids` / `coordinates` (7a-i), `is_awake` / `wake_at_tick`
(7a-ii), AND the drone reservoir (4 `available_*` / `in_flight_*`
SoA columns) + `StationConfig` drone-count slice
(`local_drones` / `global_drones`, both `DroneModeConfig`) (7a-iii)
all relocated out of `SegmentStationArrays`/`StationConfig` to the
spatial-owned `factory_spatial::SegmentStationSpatialIndex` (now a
10-column per-station index inside `SegmentSpatialState` — 2 mirrored
coords/network_id, 8 spatial-owned-mutable: 2 wake + 4 reservoir + 2
drone-count config). The conservation invariant
`available + in_flight == drone_count` lives in the spatial-side
`SegmentStationSpatialIndex::sanity_check_against_is_alive`.
`DroneModeConfig` relocated to `factory-spatial-types` (leaf).
`StationSpec` gained 2 new top-level fields (`local_drones` /
`global_drones`) so the wire `AddStation` op carries the data;
`StationConfig` shrank to substrate-only (slots / energy buffer /
charge rate / slot-limit-config-id); `StationInfoCoreFields` dropped
4 drone count fields (joined spatial-side via
`SpatialSim::station_info`). The transitional core→spatial channels
introduced during 7a:
- `CommitResult.stations_woken` (7a-ii) and
  `Segment.pending_station_wakes` (7a-ii) — wake state, retired by #106.
- ~~`CommitResult.pending_drone_count_ops` (7a-iii) — drone-count ops,
  retired by #108.~~ **Retired by Phase 7e Commit B (#108).** The
  channel + `apply_station_drone_count_op` + the bare-commit
  assertion's `SetStationDroneCount` arm + the
  `PendingOperation::SetStationDroneCount` variant + the four legacy
  builder methods + the spatial-side Channel-A drain all deleted in
  Commit B. The post-#108 spatial wire op
  (`factory_spatial_protocol::SpatialSegmentOp::SetStationDroneCount`)
  applies directly via the pub
  `SpatialSim::apply_station_drone_count_change` seam — no core
  bridging required.
- `Segment::mark_stations_dirty_batch` (7a-iii) — **re-classified by
  Phase 7e Commit B (#108) as permanent cross-cutting cache infra**,
  NOT retired. **Phase 7f (#109) PROMOTED this seam to a load-bearing
  per-flight caller**: the per-flight Dispatch / Return cache-freshness
  fix (the MF1 codex-DESIGN-pressure-test caught) calls
  `mark_stations_dirty_batch` from `SpatialSim::pre_core`'s drain
  (ex-`apply_due_effects`, folded into `pre_core` at #128;
  collects affected station IDs from drained scheduler events AND from
  drained substrate `PortWithdraw` / `PortDeposit` effects per the
  post-Phase-7 C4-symmetric fix), so this marker is now the lockstep
  link between every spatial-side drone-count mutation path (post-#108
  player mutations via `apply_station_drone_count_change`; #109
  per-flight scheduler events via `pre_core`'s drain; cross-segment
  substrate effects via the C4-symmetric collection in the same hook)
  and the dirty-driven client cache. `cache_tracking` is auxiliary
  client-cache infrastructure (not part of the substrate↔consumer
  state cut), so the cross-crate marker is legitimate permanent
  surface (§(a) Phase 7e analysis).

### Failure ordering: **sequence order** (the new paradigm)

7a-iii promotes a side-effect of the Channel-A merge to an explicit
contract: **`CommitFailures.failures` is returned in sequence order**
(ascending `op_index` = the order operations were pushed to the
batch). `SpatialSim::commit_segment_batch_paired` sorts the merged
Vec by `op_index` after extending core's failures with the spatial
drain's failures, so `CommitFailures::first_direct()` returns the
smallest-`op_index` Direct failure and `Display` iteration walks
failures in send order.

This aligns the server-side merge contract with the client-side
overlay paradigm already documented in
[`overlay.md`](overlay.md) §"In-batch composition and apply order":
the overlay walks wire ops in send order and indexes predictions by
the original wire `op_index`. Pre-7a-iii, the server's
`commit_inner` produced failures in bin-major order (a side effect
of `categorize_operations`'s kind-bucketed processing), which
sometimes-but-not-always matched send order for cross-bin
mixed-failure batches. **7a-iii invoked the paradigm at the
paired-merge layer; Phase 7b (Commit A) closed the remaining gap by
sorting inside `commit_inner` itself** so every commit path (paired
AND bare) returns failures in sequence order uniformly.
`CommitFailures::first_direct()` therefore returns the
smallest-`op_index` `Direct` failure on every path, and `Display`
iteration walks failures in send order. **The Channel-A merge sort
in `SpatialSim::commit_segment_batch_paired` is gone post-#108** —
Commit B deleted the spatial-side drain that contributed
`spatial_failures` to the merge, so `commit_segment_batch_paired`
now returns `result` directly from
`core.commit_segment_batch_paired_internal(...)` without touching
`failures`. The sequence-order contract still holds because
`commit_inner`'s single sort is now the only sort point (every
paired AND bare commit path).

The residual entanglement is now:

- ~~`CoreEffect::StationDrone` + `StationDroneDir` in
  `factory-core/src/drone/effect.rs` — agent-vocab in the substrate
  seam.~~ **Closed by #105** (Phase 7b — substrate variant deleted;
  energy debit became the generic `CoreEffect::PortEnergyWithdraw`;
  reservoir + return-wake became spatial-side `SchedulerApplyEvent`
  on `factory_spatial::SegmentSpatialState.scheduler_apply_queue`).
- The transitional `CommitResult.stations_woken` field +
  `Segment.pending_station_wakes` `#[rkyv(with = Skip)]` scratch field
  (7a-ii) — retired by #106 (pure-core `PortObservable`
  `became_non_*` + `available_energy` projection lets spatial wake
  its own stations from observables). **#106 must additionally
  revert `Segment.pending_station_wakes`'s widened `pub` visibility** —
  it was made `pub` (vs the `pub(super)` convention of every other
  `#[rkyv(with = Skip)]` field on `Segment`) solely to expose the
  field to `factory_spatial::SpatialSim::post_core`'s cross-crate
  `mem::take` drain (D5 named it `observe`; #128 restored `post_core`);
  when the field
  is deleted, the visibility exception goes with it. The field
  doc-comment captures this contract.
- ~~The transitional `CommitResult.pending_drone_count_ops` field +
  `Segment::mark_stations_dirty_batch` `pub` API (7a-iii) — retired
  by #108~~ — **partially closed by #108 (Phase 7e Commit A `af64cd4`
  + Commit B):** the channel + the field-pushing core helper
  (`apply_station_drone_count_op`) + the bare-commit assertion's
  `SetStationDroneCount` arm + the `PendingOperation` variant +
  the four builder methods (`set_station_drone_count` /
  `add_station_drones` / `remove_station_drones` /
  `set_station_drone_count_change`) + `station_drone_ops` bin all
  **deleted by Commit B**. `Segment::mark_stations_dirty_batch`
  **re-classified as permanent cross-cutting cache infra** (Phase 7e
  §(a) analysis); the new pub
  `SpatialSim::apply_station_drone_count_change` seam is the
  canonical post-#108 caller. **Not closed: the server/client
  wire-envelope integration** (`pending_spatial_segment_mutations` /
  `HandleFamily::SpatialSegment` / `apply_pending_spatial_mutations_impl`
  / `ServerInput::ClientSpatialMutation` / client `scheduled_spatial`
  / `apply_scheduled_spatial_mutations_impl` / `SpatialTick.spatial_segment_mutations_applied`
  / `SpatialWorldBundle.pending_spatial_segment_mutations` /
  `AppliedMappings::SpatialSegment`). The wire op exists in
  `factory_spatial_protocol::mutation` and is directly testable via
  `apply_wire_spatial_segment_batch` but is not yet plumbed through
  `factory-server` / `factory-client` — follow-up commit will land
  the integration.
- ~~`PortSupplyObservable` (`effect.rs:142-151`) mixes substrate and
  consumer fields.~~ **Closed by #106** (Phase 7c — split into the
  pure-core `PortObservable` + the consumer-side `PortSupplyJoined`
  in `factory-spatial`).
- ~~`Universe.structural_log: Vec<(StructuralEvent, DroneNetworkId)>`
  (`orchestrator.rs:453`) is dual-vocab.~~ **Closed by #107**
  (Phase 7d — carrier-clean `Vec<StructuralEvent>`; `NetworkIdResolver`
  retired; consume relocated per-commit to the tail of
  `SpatialSim::commit_segment_batch_paired` so the spatial-side
  `port → network_id` join hits the just-tombstoned slot's value
  before any subsequent commit can reuse it — equivalent safety to
  the pre-#107 eager capture).
- ~~`SetStationDroneCount` is in `factory-protocol`'s mutation pipeline
  rather than `factory-spatial-protocol`.~~ **Closed by #108** (Phase
  7e Commit A `af64cd4` + Commit B): the wire op variant relocated to
  `factory_spatial_protocol::mutation::SpatialSegmentOp`; the apply
  pipeline (`apply_wire_spatial_segment_batch` + the new pub
  `SpatialSim::apply_station_drone_count_change` seam) replaces the
  factory-core/factory-protocol-side `SegmentOp::SetStationDroneCount`
  variant + Channel-A drain. Server/client wire-envelope integration
  is deferred to a follow-up commit (see §7 transitional accounting
  for the deferred surfaces).
- `factory-client/src/station_cache.rs` reads drone counts via core
  segment-sync (`StationInfo`, joined spatial-side) rather than the
  spatial wire.

The target is the §3 partition. Every gap item is independently
mechanical given the litmus + the §2 seam.

## 8. Open items (known work)

The cut is feasible by the litmus; the work below is the known cost:

1. ~~**`SetStationDroneCount` wire-op relocation** to
   `factory-spatial-protocol`, including its ABA-validated station
   reference (the existing validation surface reuses).~~ **Closed by
   #108** (Phase 7e Commit A `af64cd4` + Commit B). The new wire op
   `factory_spatial::mutation::SpatialSegmentOp::SetStationDroneCount`
   (re-exported via `factory_spatial_protocol::mutation`; the module
   relocated from `factory-spatial-protocol` → `factory-spatial` by
   Phase 7e-followup #115 to avoid a `factory-spatial →
   factory-spatial-protocol` cycle introduced by the new
   `SpatialWorldBundle.pending_spatial_segment_mutations` field)
   carries `StationWireRef` (External-only); validation uses pub
   `Universe::validate_station_ref`; apply uses pub
   `SpatialSim::apply_station_drone_count_change`. Cross-batch ref
   support dropped (Phase 7e — `StationSpec` already carries initial
   drone counts so the AddStation + same-batch SetStationDroneCount
   pattern has a workaround). ~~Server/client wire-envelope integration
   deferred to a follow-up commit.~~ **Server/client wire-envelope
   integration closed by Phase 7e-followup #115**:
   `factory-server` schedules + broadcasts +
   applies via `pending_spatial_segment_mutations` + the new
   `apply_pending_spatial_mutations_impl` (slotted Universe → Segment
   → SpatialSegment → PowerTopology per R2-M1); `factory-client` queues
   via `scheduled_spatial` + applies via the matching
   `apply_scheduled_spatial_mutations_impl` (calls the same
   `apply_wire_spatial_segment_batch` for lockstep determinism);
   `HandleFamily::SpatialSegment` + `AppliedMappings::SpatialSegment {
   segment_id }` carry the per-handle lifecycle; `SpatialTick.spatial_segment_mutations_applied`
   bundles the per-tick apply stream; `SpatialWorldBundle.pending_spatial_segment_mutations`
   carries the per-world resync rehydration set. Factory-host
   `LocalClientRequest::SpatialMutation` + `LocalClientEvent::SpatialMutation*`
   route the listen-host loopback. `PROTOCOL_VERSION` 29→30
   (`AppliedMappings::SpatialSegment` variant added);
   `SPATIAL_PROTOCOL_VERSION` 7→8 (`SpatialTick` + `SpatialWorldBundle`
   fields added). Parity 5/5 (wake_traj + state_traj BYTE-IDENTICAL,
   asserted NOT re-recorded — no wake-site moves, no parity-golden
   exercises `SetStationDroneCount`).
2. ~~**Client replication path** — counts source from a new per-segment
   drone-count projection on `SpatialTick`/`DroneSegmentOutputs`
   instead of `StationInfo` segment-sync. Same *kind* of work as
   Step 5a-ii. Largest single work item.~~ **Closed by #109 (Phase 7f).**
   The original "add a `station_counts` wire projection" framing was
   obsoleted by #104 (Phase 7a-iii) — the cache-source split it
   landed (`SyncFromSegmentAndSpatial`) already joins per-station
   drone counts from spatial side, and the existing per-flight
   `DroneSegmentOutputs.flights` carrier + #115's
   `SpatialTick.spatial_segment_mutations_applied` together keep the
   client's mirror `SegmentStationSpatialIndex` lockstep with the
   server. The actual residual gaps (caught by codex DESIGN pressure-
   testing the "obsolete" claim):
   * **MF1 — cache freshness on flight Dispatch / Return.**
     `apply_scheduler_event` mutated the spatial-side counts but had
     no `&mut Segment` handle, so the dirty-driven
     `StationCacheEntry::sync_from_segment_and_spatial` never re-synced
     until some unrelated mutation dirtied the segment. Fixed in
     `SpatialSim::pre_core`'s drain (ex-`apply_due_effects`, folded at
     #128; collects affected station IDs
     from drained scheduler events, calls `segment.mark_stations_dirty_batch`
     once per segment after the drain — same shape as
     `apply_station_drone_count_change`'s post-#108 site). The
     post-Phase-7 C4-symmetric follow-up extended the collection to
     also include the local station from every drained substrate
     `PortWithdraw` / `PortDeposit` effect, closing the cross-segment
     demander/supplier cache-staleness gap that the MF1 owner-only
     collection missed.
   * **SF1 — per-world checksum gap.** Production desync detection
     uses `Universe::world_state_hash` → `World::state_hash` which is
     core-only; spatial-side drone-count divergence between server
     and client would silently escape the per-world checksum loop.
     New `SpatialSim::world_state_hash(core, world_id)` (the spatial
     sibling, mirrors `World::state_hash`'s `WorldHashRepr` pattern:
     one rkyv serialize of the canonical per-world repr → xxh3),
     emitted via new `SpatialTick.spatial_world_checksums` field on
     the same `CHECKSUM_INTERVAL_TICKS` cadence as
     `ServerTick.world_checksums`, compared client-side in
     `handle_tick_post_sync_phase_inner`'s existing desync loop.
   `SPATIAL_PROTOCOL_VERSION` 9 → 10 (additive `SpatialTick` field);
   `PROTOCOL_VERSION` / `SAVE_VERSION` unchanged. wake_traj +
   state_traj BYTE-IDENTICAL (no wake-site or state changes —
   `mark_stations_dirty_batch` mutates a `#[rkyv(with = Skip)]`
   scratch field absent from snapshots/hashes; `world_state_hash`
   is read-only). 2 new tests in
   `crates/factory-client/tests/modes.rs`:
   `drone_count_cache_refresh_after_dispatch_and_return` (verified
   load-bearing during development — fails without MF1 with `left: 4
   stale-cache, right: 3 post-Dispatch`),
   `spatial_world_state_hash_detects_drone_count_divergence`
   (deterministic equality + divergence detection). Phase 7's main
   thread closes with #109. **`Segment::mark_stations_dirty_batch`
   was PROMOTED by #109, not retired** — its doc comment was updated
   to reflect that #109 depends on this surface for per-flight cache
   freshness.
3. **Per-segment SoA column layout** of the spatial-side station
   index — concrete column placement, alignment, and the
   conservation-invariant move.
4. ~~**`StructuralEvent` carrier cleanup** — `structural_log` becomes
   `Vec<StructuralEvent>` (port-only); spatial joins
   `port → network_id` from its index pre-cleanup. Per-commit
   ordering contract (`pending_requests` clear *then* drone-network
   cleanup) preserved on the spatial side.~~ **Closed by #107**
   (Phase 7d).

Note: an earlier draft listed an "inter-consumer ordering key" item
here (tracked as #110, closed wontfix). That was over-engineering —
see §5: cross-consumer **queue ordering** falls out of the
orchestrator's fixed Addon order + `Vec::push`, no queue-level
discriminator needed. The non-ordering shared-channel concerns a
future second effect-seam consumer would face (drain ownership +
correlation-namespace collision) are forward-noted in §5 so the next
consumer doesn't trip on them silently.

Save/protocol/spatial-protocol version bumps are expected and
acceptable — byte-identity is not the target for this cut (the
`spatial-boundary.md` posture: "byte-identity not mandatory but
divergence must be motivated ∧ lockstep-safe").

## See also

- [`spatial-boundary.md`](spatial-boundary.md) — as-built Steps 0–6
  boundary (authoritative for current placement).
- [`drone-subsystem.md`](drone-subsystem.md) — pre-extraction
  drone-network design-of-record; scheduler/wire rationale stands,
  per-station-state placement supersedes via this doc + spatial-boundary.
- [`scope-boundaries.md`](scope-boundaries.md) — what this library
  is and isn't (substrate ≠ renderer / engine).
