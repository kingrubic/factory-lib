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
duplicated, never silently vanished (modulo the deferred station-*removal* loss
below, GH #202).

## PUSH / PULL geometry

Owner = drone home (`from_station` for PUSH, `to_station` for PULL =
`flight.src`). This sets where each leg fires and where a bounce redirects.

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
- `SPATIAL_PROTOCOL_VERSION` = 34. **No** core `SAVE_VERSION` / `PROTOCOL_VERSION`
  bump (the bounce logs are transient; `PortDeposit` only newly binds its existing
  `item` field).

## Known limitation (deferred → GH #202)
Mid-flight station **removal** (not re-type) still silently loses in-flight cargo
with no `CargoDropped`: the `FlightDisposition::{OwnerKilled, Converted}` paths,
and the redirect's apply-time ABA-skip if the owner is removed in
`(react_tick, at_tick]`. #200 handles re-type, not removal; **#202** tracks
unifying these into the `CargoDropped` notification model.

## Maintenance clause
This doc is the enduring architecture for the drone bounce-and-react cargo model.
Keep it current with `Segment::apply_due_port_effects` (the two cross-item
guards), `SpatialSim::{react_to_deposit_bounces, react_to_withdraw_bounces,
apply_bounced_redeposit, apply_withdraw_bounce_sweep, enqueue_flight_events,
collect_flight_events}`, and the `BouncedRedeposit` / `WithdrawBounceSweep` /
`CargoDropped` wire shapes. Cross-check [reconfiguration-lockout.md](reconfiguration-lockout.md)
on any change to the lock layers and [out-of-band-consumers.md](out-of-band-consumers.md)
on the apply-latency lanes.
