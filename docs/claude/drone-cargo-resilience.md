# Drone Cargo Resilience (bounce-and-react)

How the drone subsystem keeps in-flight cargo conserved when a flight's endpoint
slot is **reconfigured (re-typed) mid-flight**. Landed as GH #200 (P1 + P2 +
review follow-up). The #172 reconfiguration-lock that previously papered over the
supplier case is gone; its placement is in
[reconfiguration-lockout.md](reconfiguration-lockout.md).

## The model: the drone owns its cargo in transit

A flight's `PortWithdraw` (pickup) and `PortDeposit` (delivery) are **two
independently-scheduled core effects** sharing one `flight.quantity`. If an
endpoint slot is re-typed between scheduling and apply, the legs would diverge
and create/destroy items. The fix is **attempt-at-apply + react-to-failure**, not
predict-and-suppress: each effect is *attempted* at apply against live slot state
and **bounces** on a cross-item mismatch — it mutates nothing and reports the bare
`CoreCorrelationId` to a transient per-tick log (`Segment.deposit_bounces` /
`withdraw_bounces`, both `#[rkyv(with = Skip)]`, drained once per tick, empty at
every tick boundary). This is **timing-independent** (distance-proof, no horizon).

**Core stays flight-ignorant.** It only makes the effect fallible and reports the
correlation. The drone addon owns the correlation→flight map and all routing /
re-engagement. The closed-core boundary holds: the bounce logs name only the
substrate `correlation`.

**Invariant.** Every unit of cargo is owned by exactly one of `{supplier slot,
in-flight, demander slot, origin slot, an explicit drop-event}` — never
duplicated, never silently vanished. Mid-flight **re-type** (below) and
mid-flight station **removal** ([Station removal](#station-removal-gh-202)) both
uphold this.

## PUSH / PULL geometry

Owner = drone home, stored directly as `owner_station` (= `flight.src`;
the supplier for PUSH, the demander for PULL). This sets where each leg
fires and where a bounce redirects.

| | Home (owner) | Far endpoint | Withdraw (pickup) at | Deposit (delivery) at |
|---|---|---|---|---|
| **PUSH** | supplier (`src`) | demander (`dst`) | `dispatch_tick` (home) | `dst_arrival_tick` (far) |
| **PULL** | demander (`src`) | supplier (`dst`) | `dst_arrival_tick` (far) | `return_tick` (home) |

### Distance-based pickup (P2c) + minimum 1-tick leg
PULL picks up at the **far** supplier, so its `PortWithdraw` fires at
`dst_arrival_tick` (when the drone physically arrives), **not** `dispatch_tick`.
A **minimum 1-tick flight leg** (`travel = max(travel, 1)` in
`DroneNetwork::fulfill_demand`) guarantees `deposit_tick > withdraw_tick` for both
directions, so a bounced withdraw's paired deposit is always still pending (a
strictly-future tick) and therefore **sweepable** by the same-tick react.

> **Two-enqueue-path invariant.** The per-flight effect ticks are computed in
> **two** parallel paths that MUST agree byte-for-byte or server↔mirror lockstep
> breaks: `SpatialSim::enqueue_flight_events` (client/mirror wire-ingress) **and**
> `SpatialSim::collect_flight_events` (server scheduler-output). A one-sided
> change is caught by the `pipeline_wire_lockstep_pull_*` integration oracle, not
> by unit tests.

## React (server-authoritative, `post_core`)

Detection is in core on **both** peers (the cross-item guard prevents the
phantom wherever the segment is held). **Reaction is server-only** — the server
holds both endpoints *and* the scheduler-internal flight row, so it recovers the
flight and emits a self-contained wire op; the client applies the op (it lacks
the flight row, and a partial mirror may not even observe the bounce). All reacts
**sort their parallel-collected bounces by `correlation`** before touching the
hashed `effect_apply_queue` or emitting ordered ops — the determinism contract
(the sequential parity oracle is blind to an unsorted feed).

### Deposit bounce — demander re-typed (P1)
- **PUSH**: bounce at the far demander. **Carry the cargo home**: enqueue a
  redirect `PortDeposit` at the owner/origin slot on `return_tick` *and* emit a
  self-contained `BouncedRedeposit { origin_seg, station, slot, item, qty,
  at_tick }` op so peers in `origin_seg`'s world enqueue the identical deposit.
  Local enqueue + op share **one** future-stamped `at_tick = tick_later(
  return_tick, now+1)` (a same-tick redirect would diverge: server enqueues stale
  in `post_core`, client ingests before its wave). Overflow is allowed
  (unreserved; `add_items` saturates only at `u16::MAX`).
- **PULL**: the demander *is* the owner/home, so the bounce lands home →
  **drop** (an observational `CargoDropped`, a deliberate conservation exit).
- **Re-bounce** (the redirect's owner was *also* re-typed) → drop. Bounded
  one-hop recursion (the `bounce_port == owner_port` discriminator).

### Withdraw bounce — supplier re-typed (P2)
The supplier withdraw bounces at pickup (reachable once the #172 lock is gone).
The server sweeps the paired **still-pending, future-keyed** `PortDeposit` on
**both peers immediately at the bounce tick** via a new `WithdrawBounceSweep
{ correlation, demander_seg, demander_station, deliver_tick }` op — **not** a
deferred `CancelOp` (a deferred apply isn't byte-identical to an immediate local
sweep, and `current+D` can land after the deposit). Because the deposit is keyed
at `> T`, sweeping before vs after `T`'s wave yields an identical effect queue at
the `T` boundary, so there is no server-now / client-later gap. The flight
returns normally; `DeliveryCleanup` releases the demander's `reserved_incoming`;
energy is **not** refunded (the trip flew).

> **Demander re-wake (review fix).** Sweeping the deposit removes the wake the
> demander relied on (`PortDeposit` → `wake_station`). `DeliveryCleanup` is
> wakeless and `Return` wakes the *owner* (= supplier for PUSH), so a still-hungry
> **PUSH** demander would silently **stall** (parity-invisible). The sweep
> therefore `schedule_wake`s the demander at `deliver_tick` (when its reservation
> releases), *iff* a deposit was actually swept. `min`-wins (harmless no-op for
> PULL, which `Return` already re-wakes); the wake state (`is_awake` /
> `wake_at_tick`) is **hashed**, so it is scheduled identically on both peers from
> the op (demand-gen runs on both). Use `schedule_wake`, never `wake()` — `wake()`
> records a wake-trace and clears `wake_at_tick`, perturbing every golden.

### Lock demotion (P2b)
The #172 P2-b drone-scheduler suppression gate is **removed** — under
distance-based pickup its `[A−D, A]` horizon under-blocks, and the backstop is now
the correctness path. Only the **layer-2 reader** went; the `reconfig_locks` store
+ install/prune + the **#174 player accept-gate** + the **core `ApplyContext`
op-gate** stay. See [reconfiguration-lockout.md](reconfiguration-lockout.md).

### A second consumer: construction pickups (GH #192 P1b)
Construction material pickups ride the same effect seam and bounce machinery
(the seam's correlation-namespace contract at work — correlations come from
the same per-segment `RequestId` counter, so they never collide). The
`post_core` **withdraw-bounce log partitions by construction ownership
before the logistics `active_flights` lookup** (a live-flight
`material_lines` scan, `ConstructionSubsystem::find_material_flight`);
misses fall through to logistics unchanged, so its unknown-withdraw
`debug_assert` now means unknown-to-**both** consumers. Construction's
bounce react is its own (`react_to_construction_pickup_bounces` → the
replicated `DispatchAborted` abort — see
[construction-subsystem.md](construction-subsystem.md)); its **deposit**
bounces need no partition: a construction deposit-back's routing lines are
cleared at compose, so a re-bounce deliberately misses the scan and takes
this doc's logistics **unknown-flight drop arm** — the identical one-hop
observational `CargoDropped`, keyed on the same (material-station) bounce
site. Step order within `post_core` is lockstep-load-bearing: logistics
reacts → the construction dispatch-material step → the construction abort
react (shared `(segment, tick)` effect buckets must fill in the same order
every mirror's pre-run/post-run ingest split produces).

## Save / restore — free
Both halves of in-flight cargo survive a save/restore with no orphan-release: the
pending (or already-redirected) `PortDeposit` rides the **core**
`effect_apply_queue` save; the flight row rides the **spatial** save. The
bounce→react is same-tick (bounce at the wave head, react at `post_core`; saves
are at the tick boundary), so a save captures either the original pending deposit
or the re-issued redirect — never a torn in-between.

## Wire / versions
- `DroneSegmentOutputs` carries `bounced_redeposits: Vec<BouncedRedeposit>`
  (bucketed by `origin_seg`'s world) and `withdraw_sweeps: Vec<WithdrawBounceSweep>`
  (bucketed by `demander_seg`'s world) — each op targets one segment, so one
  bucket, no dedup. `SpatialTick` carries the observational `cargo_dropped`.
- `SPATIAL_PROTOCOL_VERSION` = 35 + core `SAVE_VERSION` = 32 (GH #202: the
  `direction: FlightDirection` field on `CancelFlightRef`, which is both
  broadcast on `CancelOp` and saved in `SpatialSnapshot.pending_demand_expired_applies`
  under the single core `SAVE_VERSION`). Core `factory_protocol::PROTOCOL_VERSION`
  unchanged (no core wire change; the carry-home reuses `BouncedRedeposit`, the
  drop reuses `SpatialTick.cargo_dropped`).

## Station removal (GH #202)
Mid-flight station **removal** (not re-type) is resolved by the same
"drone owns its cargo in transit" rule, split by the matrix invariant —
**pickup + owner-alive → recover; pickup + owner-gone → notify; no pickup →
no-op**:

- **Recover** — a `Converted` PUSH flight (the far demander removed, the
  owner/supplier alive) **carries the cargo home** and re-deposits it at the
  supplier slot, reusing the #200 `BouncedRedeposit`. The "will be aboard"
  decision is a **prediction at the cleanup**: the withdraw fires at its
  enqueued `dispatch_tick`; the `Converted` cancel sweeps `[Withdraw]` at
  `apply_at_tick = now + drone_pipeline_delay`. Aboard iff the withdraw has
  already fired (**B**) or fires strictly before the sweep (**B″**, the
  pickup-boundary); swept-first is **B′** (no pickup). The redirect is
  **composed at the removal cleanup** (`compose_carry_home` — the gate +
  owner-generation ABA stamp read live state there) but **enqueued + broadcast
  in `react_to_deposit_bounces` (post_core)**, in the final correlation-sorted
  order shared with the wire — so its local enqueue matches the wire and it
  sits in the exact post-flights lockstep position of a #200 retype redirect
  (staged meanwhile in `pending_carry_home`).
- **Notify** — an `OwnerKilled*` flight (the home itself removed) cannot carry
  home, so the deterministic drop (the deposit ABA-skips at the removed owner,
  or the delivery deposit is cancel-swept) rides an observational `CargoDropped`
  (no hashed effect; embedder-visible). All three cases notify at the **removal
  cleanup**, gated on the cargo being **genuinely aboard** — the withdraw
  fired-**and-debited**, observable there as *no pending withdraw on the
  flight's supplier segment* (PUSH `src` / PULL `dst`). This gate is
  load-bearing: at the *later* cancel apply a fired-and-debited withdraw is
  indistinguishable from a fired-and-**ABA-skipped** one (a withdraw pending on
  a removed PUSH supplier fires later and ABA-skips with no debit), so a
  cancel-sweep-based notify would false-fire on an empty flight. **A** =
  OwnerKilledOutbound PUSH — the delivery deposit at the *alive* demander (read
  by correlation via `SegmentPortState::peek_deposit_qty`, since its station id
  isn't carried) is cancel-swept. **C** = OwnerKilledReturning PULL and **G** =
  a PUSH carry-home/retype redirect whose owner is removed — the deposit
  targeting the removed owner (`peek_deposit_to_station`) ABA-skips, or a
  same-window staged `pending_carry_home` entry (which is consumed either way so
  react can't broadcast a doomed redirect, but notified only when aboard). Empty
  / pre-pickup / delivered flights (D/E/F) are not aboard ⇒ emit nothing.
  **Best-effort:** the aboard determination assumes the flight's *other*
  endpoint isn't concurrently reconfigured. A second same-window reconfiguration
  of it — a supplier *re-type* that bounces the pickup (the carry-home redirect
  then re-bounces), or a *double-removal* of both a PULL flight's endpoints that
  makes its pending withdraw ABA-skip — can falsify it and surface a spurious
  (or, at the PULL double-removal boundary, missed) drop. Conservation is always
  intact (the cross-item bounce / ABA-skip prevents duplication); `CargoDropped`
  is advisory. The single-removal matrix (the reachable case) is exact.

### Disposition matrix (single removal)

Every mid-flight removal resolves by two facts — **is cargo aboard** (the
withdraw fired *and* debited and isn't yet delivered) and **is the owner/home
alive** — into exactly one of recover / drop / no-op. Letters match the
`cargo_removal.rs` case docs.

| Case | Dir | Disposition — trigger | Aboard? | Outcome |
|---|---|---|---|---|
| **B** | PUSH | `Converted` — far demander removed, withdraw already fired | yes | **carry home** (recover) |
| **B″** | PUSH | `Converted` — pickup-boundary, withdraw fires before the sweep | yes | **carry home** (recover) |
| **A** | PUSH | `OwnerKilledOutbound` — supplier (= owner) removed with cargo up | yes | **drop** |
| **G** | PUSH | `OwnerKilledReturning` — carry-home / retype redirect owner removed | yes (on the redirect) | **drop** |
| **C** | PULL | `OwnerKilledReturning` — home (= demander) removed while returning | yes | **drop** |
| **D-loss** | PULL | `OwnerKilledOutbound` — pickup-boundary, far withdraw debits before the sweep | yes | **drop** |
| **A′** | PUSH | `OwnerKilledOutbound` — removed pre-pickup; the pending withdraw ABA-skips on the removed owner | no | **no-op** |
| **B′** | PUSH | `Converted` — the withdraw is swept before it fires | no | **no-op** |
| **E** | PUSH | `OwnerKilledReturning` — cargo already delivered, homing empty | no | **no-op** |
| **D** | PULL | `OwnerKilledOutbound` — removed pre-pickup, far withdraw not yet due | no | **no-op** |
| **F** | PULL | `Converted` — pre-pickup, carries nothing | no | **no-op** |

The PUSH-observed / PULL-predictive split lives entirely in the `Aboard?` column:
a still-pending **PUSH** withdraw sits on the *removed* owner, so it ABA-skips and
is not aboard (**A′**); a still-pending **PULL** withdraw sits on the *alive* far
supplier, so it debits and is aboard iff it fires before the sweep (**D-loss**).

The two server-only staging buffers — `pending_carry_home` (carry-homes) and
`pending_cargo_dropped` (A/C/G drops) — are written OUTSIDE `post_core` (the
between-tick cleanup, the pre_core cancel apply) and **drained + merged +
sorted-by-`correlation`** by `react_to_deposit_bounces` each server tick into
`last_bounced_redeposits` / `last_cargo_dropped`, so all producers accumulate
deterministically into one sorted wire vector and share react's assign-resets-
each-tick invariant. The direction-keyed `Converted` sweep (PUSH `[Withdraw]`,
PULL `[Withdraw, Deposit]`) is the load-bearing enabler: PUSH omits `[Deposit]`
so the same-`correlation` carry-home redirect survives the cancel (the demander
deposit ABA-skips on its own); PULL keeps it (its home deposit targets an alive
station — phantom prevention).

## `CargoDropped` emission timing

`CargoDropped` is observational (advisory — off the state hash / save, see
[Wire / versions](#wire--versions)); the embedder treats it as a notification
hook, never as accounting. It is emitted **eagerly at the reconfiguration for a
removal, but lazily at the bounce for a re-type**, because the two carry the
decisive information at different ticks. A successful carry-home *recover* emits
nothing.

| Trigger | Case | Emitted at | Why that tick |
|---|---|---|---|
| Re-type of the home | PULL deposit bounce at the demander | **delivery** (`return_tick`) | bounce-and-react — the conservation exit happens when the deposit lands |
| Re-type of the redirect owner | PUSH re-bounce (a carry-home whose owner slot was re-typed) | **redirect delivery** (`return_tick`) | the redirect is itself a `PortDeposit` that bounces on arrival |
| Station removal, home gone | A / C / G (`OwnerKilled*`) | **removal apply** (cleanup + same-tick `react`) | eager — at the drone's *later* arrival a fired-and-debited withdraw is indistinguishable from a fired-and-ABA-skipped one, so the aboard test is only readable at the removal |
| Best-effort caveat (double-reconfig) | `Converted` PUSH carry-home whose supplier is *also* re-typed | **redirect apply** (≈ removal + `drone_pipeline_delay`) | the composed carry-home re-bounces a few ticks later — a spurious drop for cargo never aboard; conservation still intact |

The removal case (eager) is the reason the notify lives in
`cleanup_drone_network_for_removed_station` and not at the cancel-sweep apply:
the aboard determination (withdraw fired **and debited**) is only observable
while the flight's full live state is still readable at the removal.

## Maintenance clause
This doc is the enduring architecture for the drone bounce-and-react cargo model
(re-type, #200) and station-removal recover/notify (#202). Keep it current with
`Segment::apply_due_port_effects` (the two cross-item guards),
`SpatialSim::{react_to_deposit_bounces, react_to_withdraw_bounces,
apply_bounced_redeposit, apply_withdraw_bounce_sweep, compose_carry_home,
cleanup_drone_network_for_removed_station, cancel, cancel_sweep_kinds,
enqueue_flight_events, collect_flight_events}`, the `SegmentPortState::{has_pending_effect,
pending_effect_tick, peek_deposit_to_station, peek_deposit_qty}` read peeks, and the
`BouncedRedeposit` / `WithdrawBounceSweep` / `CargoDropped` / `CancelFlightRef`
wire shapes — plus the construction partition of the withdraw-bounce log
(`ConstructionSubsystem::find_material_flight` + the `post_core` step order;
the consumer side lives in
[construction-subsystem.md](construction-subsystem.md)'s clause).
Cross-check [reconfiguration-lockout.md](reconfiguration-lockout.md)
on any change to the lock layers and [out-of-band-consumers.md](out-of-band-consumers.md)
on the apply-latency lanes.
