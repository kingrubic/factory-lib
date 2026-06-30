# Drone cargo resilience to mid-flight reconfiguration (#200)

**Status:** design **GO** — codex constrained-mandate design-review passed over 3
rounds (R1: α "no-wire" model refuted → server-authoritative β; R2: `at_tick`
0-tick future-stamp; R3: caught the fix was un-transcribed in §4.2(a), now
corrected; final sweep clean). Ready to implement P1. See
`docs/claude/design-review.md`.

Implementation-plan doc (prune-on-wrap; the enduring architecture distils into
`docs/claude/` on completion). Tracking issue:
https://github.com/richkcho/factory-lib/issues/200

---

## 1. Problem

A drone flight's `PortWithdraw` and `PortDeposit` are **two independently
scheduled core effects** that share one `flight.quantity`. The deposit applies
its full `qty` regardless of what the withdraw actually removed
(`apply_due_port_effects`, `factory-core/src/world/segment.rs:2075-2199`). Any
divergence between the legs creates or destroys items:

- **Supplier retyped mid-flight** — the #170 phantom. The withdraw skips (the
  cross-item guard at `segment.rs:2110-2146`), the deposit still fires its `qty`
  → phantom items at the demander. Closed by #172's server-only reconfiguration
  lock — **but only because the withdraw is stamped at a fixed
  `enqueue + drone_pipeline_delay`** (`network.rs:851`), which makes the
  `[A-D, A]` suppression horizon (`snapshot_active_locks`, `sim.rs:3587-3606`)
  exact.
- **Demander retyped / removed mid-flight** — the deposit has **no** cross-item
  guard. After the ABA gate it does a type-blind `add_items`
  (`segment.rs:2183`). Retyped demander → wrong-type deposit (item-mix); ABA'd
  demander → silent skip (destruction). **This is a today-gap**, independent of
  any future work.

### Why suppress-by-timing is a crutch

Today *delivery* is already distance-based (`travel_ticks =
cost_for_distance(distance)`, `network.rs:842`) but *pickup* is the fixed
`enqueue + drone_pipeline_delay` (`network.rs:851`). The #172 supplier guarantee
rides entirely on that fixed-D pickup. The moment a drone must physically
**travel to the supplier before withdrawing** (distance-based pickup — #192),
the withdraw stamp is no longer `enqueue + D`:

- the safe horizon becomes `[A - max_pickup_travel, A]`, so the lead-time floor
  becomes `min_apply_latency >= max_pickup_travel + 2` — unbounded for distant
  suppliers;
- if pickup time is dynamic (congestion / pathing), it isn't even computable at
  enqueue, so suppression-by-timing is unimplementable.

So the fixed-D crutch collapses under #192, and the demander side is unprotected
regardless. We want correctness that doesn't depend on *when* an effect lands
relative to a retype.

---

## 2. Model: the drone owns its cargo in transit

**Invariant.** Every unit of cargo is owned by exactly one of
`{supplier slot, in-flight cargo, demander slot, origin slot, an explicit
drop-event}` — never duplicated, never silently vanished.

**Correctness moves from predict-and-suppress to attempt-at-apply +
react-to-failure.** The deposit (and symmetrically the withdraw) is *attempted*
at apply against live in-sim slot state; on failure it **bounces** — reports,
does not mutate. The drone addon reacts on the same tick. Because the failure is
*detected at apply* (not *predicted at schedule*), it is **timing-independent**
— distance-proof, no horizon, no lead-time-floor dependence. The #172 lock
demotes to a pure liveness optimization (don't dispatch a flight you can already
see is doomed), with the bounce path as the correctness backstop — exactly the
role the cross-item guard plays today (`sim.rs:6` confirms the lock is
runtime-only, never serialized/hashed; a client mirror reproduces identical
state with no lock at all).

**Core stays ignorant of flights/pairs/origin.** It only makes the effect
fallible and reports a bounce keyed by `CoreCorrelationId`
(`effect.rs:84` — already core's opaque per-flight tag; one flight = one
`request_id` shared by all its effects). The drone addon owns the
correlation→flight map and all routing.

---

## 3. PUSH / PULL geometry

The owner (drone home) is derived, not stored: `owner_station_at` returns
`from_station` for PUSH, `to_station` for PULL (`flight.rs:383-388`). This sets
where each leg fires and where a bounce redirects.

| | Home (owner) | Far endpoint | Withdraw fires at | Deposit fires at | Cargo carried on |
|---|---|---|---|---|---|
| **PUSH** | supplier (`from`) | demander (`to`) | supplier/home @ dispatch | demander/far @ `dst_arrival` | outbound leg |
| **PULL** | demander (`to`) | supplier (`from`) | supplier/far @ pickup | demander/home @ `return` | return leg |

Consequences for the bounces:

- **Demander retyped (deposit bounce).**
  - PUSH: bounce at the far demander on outbound arrival; the flight is already
    flipping to `Returning`. **Redirect = enqueue a deposit back at the
    origin/owner (the source slot) on return arrival**; overflow OK. Cargo rides
    home on a leg the drone was flying anyway.
  - PULL: bounce at home on return arrival; the drone is already home.
    **Drop** (lost-cargo event) is the P1 behavior — the user accepts loss here;
    return-to-supplier (a *new* flight) is a deferred option (§10).
- **Supplier retyped (withdraw bounce — P2, only reachable under distance-based
  pickup or with the lock removed).**
  - Already picked up → nothing to do; cargo legitimately owned, deliver
    normally.
  - Not yet picked up → **cancel both legs**: sweep the paired pending deposit,
    drone returns home empty, demander re-requests.

---

## 4. Mechanism

### 4.1 Core — fallible effects + a bounce report

Mirror the existing `applied_port_withdraws` feedback channel (`segment.rs:284`
field, `:2157` push, `:2302-2318` `take_*` drain with the once-per-tick
channel-ownership guard, consumed in `post_core` at `sim.rs:6584`).

- **`PortDeposit` arm** (`segment.rs:2164-2199`): keep the existing ABA gate
  **as-is** — an ABA-stale demander (station **removed**/reused) stays a silent
  skip (the existing removal-triggered loss; left as-is per #200 scope, §9).
  **After** the ABA gate, add a cross-item guard mirroring the withdraw's: if the
  demander slot is still valid but `slot_item_type != Some(item)` (a **retype**),
  **do not** `add_items`; instead push to a new transient `deposit_bounces` log
  and skip the wake. The report is
  self-contained (mirroring the self-contained `CancelOp` philosophy):
  `{ correlation, item, qty, station, slot }`. (The addon could re-derive
  `item`/`qty` from the flight row, but self-containment avoids a flight-row
  read ordering dependency.) The `correlation` is the **existing**
  `EnqueuedEffect.correlation` (`= RequestId`, but named generically because the
  core seam is namespace-agnostic — effect.rs:63-79; the addon binds it to a
  local `request_id`), propagated — not a new field. It lets the addon recover
  the flight (hence the origin) for the PUSH redirect; core never learns the
  flight. The drop path needs no correlation.
- **`PortWithdraw` arm** (`segment.rs:2110-2163`): the cross-item guard already
  releases the outgoing reservation and skips. Additionally push `{ correlation
  }` to a new transient `withdraw_bounces` log so the addon can sweep the paired
  deposit (P2).
- The new logs are **transient** — recomputed deterministically each tick, drained
  once per tick, **not archived** (exactly like `applied_port_withdraws`; add to
  the `reset_per_tick_drain_counters` set at `segment.rs:2338-2345`). They feed the
  **server's** react (§4.2); the client drains-and-discards them (it reacts to the
  wire `BouncedRedeposit`, not the log).

Core learns no flight/pair/origin concept — it reports "the effect with
correlation X could not land" and nothing more.

### 4.2 Addon — react in `post_core` (server-authoritative)

In the existing `for_each_segment_parallel` `post_core` visit (`sim.rs:6571-6651`,
alongside the `applied_port_withdraws` drain), the **server** (`!is_client_mirror`)
drains the new logs and reacts. The client does **not** react from its own log —
it applies the server's broadcast (§5):

- **deposit bounce** → the server looks up the flight by `correlation` (it holds
  the scheduler-internal `request_ids` / `pending_dispatches`); branch on
  `direction`:
  - PUSH → compute `at_tick = max(return_arrival, current_tick + 1)` **once**
    (future-stamped against the 0-tick same-tick divergence, §5), then use that
    **same** `at_tick` for BOTH legs: (a) `enqueue_effect(at_tick, PortDeposit
    { owner station, source_slot, gen, item, qty })` locally on the owner segment,
    as an **unreserved overflow** deposit (skips the incoming-capacity reservation;
    `add_items` saturates only at `u16::MAX`, not the soft cap — §10.5); **and**
    (b) emit a self-contained `BouncedRedeposit { origin_seg, station, slot, item,
    qty, at_tick }` op on the existing per-world drone-outputs lane, so peers in
    `origin_seg`'s world enqueue the identical deposit (§5). A *re-bounce* of this
    redirect (owner also retyped) → **drop** (§4.3).
  - PULL → **drop** (§4.3).
- **withdraw bounce** (P2) → the server `sweep_effects(correlation,
  &[EffectKind::Deposit])` (`segment_state.rs:281-303`) on the demander segment to
  cancel the unfired deposit, and broadcasts the equivalent cancel on the existing
  `CancelOp` lane; the flight returns home empty (already/forced `Returning`);
  release the demander reservation so it re-requests. Energy is **not** refunded —
  the round trip physically happened.

Client ingest applies `BouncedRedeposit` (enqueue the redirect deposit on
`origin_seg` if held) and the cancel / `CargoDropped` it receives; it never reacts
to its own `deposit_bounces` log — the core cross-item guard already prevented the
phantom inline.

### 4.3 Drop

"Drop" is **deterministic by omission**: neither peer re-issues, so the cargo
simply leaves the sim identically on both — `state_hash` stays in lockstep. The
only thing that must reach the embedder is the **notification** (§6), which rides
the observational (non-hashed) channel.

### 4.4 Lock demotion

Keep the #172 lock as-is in P1 (harmless liveness optimization — it just avoids
scheduling flights that would bounce). In P2, with the bounce path proven the
backstop, narrow or drop `is_supplier_locked` (`network.rs:640`, `:839`) and
revisit the `min_apply_latency >= drone_pipeline_delay + 2` floor — but note the
floor bundles four guarantees (`docs/claude/out-of-band-consumers.md`); only the
**reconfig-drain** leg is retired here, the lockstep / cancel / reservation legs
keep it.

---

## 5. Determinism / lockstep — server-authoritative redirect over the wire

Codex round 1 (NO-GO) refuted an earlier "both peers re-issue with no new wire"
model on two counts, both confirmed against source:

- **Partial mirrors never observe the bounce.** `enqueue_flight_events` enqueues
  an effect only for segments the peer holds (`if let Some(seg_arc) =
  core.segment_arc(seg_id)`, `sim.rs:2188`). A PUSH client subscribed to the
  supplier (origin) but **not** the demander enqueues the withdraw and **skips
  the deposit** — so it never sees the bounce, yet it owns the redirect *target*.
- **The client lacks the flight row.** `FlightArrays` / `pending_dispatches` are
  scheduler-internal (no accessors, `network.rs:196-203`); the client mirror
  skips the scheduler and holds only render-only `active_flights`. It cannot
  recover the origin to re-issue.

So the **react is server-authoritative**, and the redirect rides the wire — the
same shape as the existing mid-flight `CancelOp` (demand-expiry) lane:

- **Detection stays on both peers, in core.** The deposit cross-item guard
  prevents the phantom wherever the demander segment is held (no mutation on
  bounce). No wire — it is the existing closed-core apply.
- **Reaction is server-only.** The server has both endpoints **and** the
  scheduler-internal flight row, so it recovers the origin and decides redirect
  (PUSH) / drop (PULL). It (a) enqueues the redirect `PortDeposit` locally and
  (b) emits a **self-contained** `BouncedRedeposit { origin_seg, station, slot,
  item, qty, at_tick }` op on the existing per-world drone-outputs lane (the
  `CancelOp` precedent — `DroneSegmentOutputs`).
- **Client applies the op**, not its own computation: per-world filtering delivers
  `BouncedRedeposit` to subscribers of `origin_seg`'s world — equivalent to holding
  `origin_seg`, since a world subscription materializes every segment in the world
  (`factory-server/src/lib.rs:3041-3050`). They enqueue the *same* redirect
  `PortDeposit`; the op carries station/slot/item/qty, so the client needs no
  flight row (closing BLOCKING 2).
- **`at_tick` is strictly future-stamped:** `at_tick = max(return_arrival,
  current_tick + 1)`, never the current tick. A 0-tick return leg is legal
  (`travel_ticks` can be 0 for co-located stations, `transport_cost.rs:100-118`),
  and a same-tick redirect would diverge — the server enqueues in `post_core`
  *after* the wave drained this tick (stale, never fires; `segment_state.rs:202-244`)
  while the client ingests the `SpatialTick` op *before* its paired wave and would
  fire it this tick. Future-stamping makes both peers enqueue for the same future
  tick. Server enqueues locally + emits the op in the *same* `post_core`, so the two
  never diverge. (Codex round 2.)

**Drop needs no conserved-state wire.** "Drop" = the deposit simply doesn't
happen, which is already true on every peer (it bounces where the demander is
held; it was never scheduled where it isn't). Only the *observational*
`CargoDropped` notification rides the wire (§7), never perturbing `state_hash`.

Net cost vs the rejected no-wire model: exactly one new wire op
(`BouncedRedeposit`) on an existing lane — the deliberate price of correct
partial-mirror carry-home (#200 owner decision).

---

## 6. Save / restore — free

Both halves of the in-flight cargo survive a save/restore:

- the pending `PortDeposit` rides the **core** save via
  `Segment.port_state.effect_apply_queue` (`snapshot.rs:550`);
- the flight row (`FlightArrays`, including `states`/`arrival_ticks`) rides the
  **spatial** save via `SpatialSnapshot.drone_networks` (`spatial_snapshot.rs:56`).

And the bounce→react is **same-tick** (bounce at the wave head, react at
`post_core`; saves are taken at the tick boundary after `post_core`). So a save
either captures the original pending deposit (fires + bounces + reacts after
restore) or the already-re-issued redirect — never a torn in-between. (β: the
server's redirect rides this effect-queue save; a client that misses the
`BouncedRedeposit` op across a save reconverges via the existing mirror resync,
like a missed `CancelOp`.) **No orphan-release is required**, in deliberate
contrast to #198 dimensional-storage
(`factory-dimensional-storage/src/save.rs:117`), whose pending ops are *not*
serialized and so *must* release on restore. The new transient feedback logs are
excluded from the save by construction (mirroring `applied_port_withdraws`).

---

## 7. Embedder event — `CargoDropped`

Mirror `ConstructionEvent::GhostBuildFailed` exactly — an **observational** event
that carries **no hashed effect** (`construction/mod.rs:435-448`):

1. a new observational drone event (new variant on a drone event channel, or a
   field on `DroneSegmentOutputs`);
2. server emits it per-world (like `collect_construction_events_by_world`,
   `factory-server/src/lib.rs:4779`);
3. rides `SpatialTick` per-world-filtered + replay-gated by tick
   (`factory-drone-protocol/src/lib.rs:173`);
4. client surfaces a new `ClientOutput::CargoDropped { … }`
   (`factory-client/src/lib.rs:486` is the `GhostBuildFailed` template).

The notification rides this channel; the **drop itself** (omission of re-issue)
is on the deterministic path, so the notification never perturbs `state_hash`.
The embedder decides drop-vs-disappear (e.g. spawn a ground pickup) from the
event.

---

## 8. Conservation argument

Walk the invariant through each transition:

- Normal flight: supplier slot → (withdraw) → in-flight pending deposit →
  (deposit) → demander slot. Unchanged.
- Deposit bounce, PUSH redirect: in-flight pending deposit → (bounce) → re-issued
  pending deposit at owner → (deposit) → origin slot. One owner per unit
  throughout.
- Deposit bounce, drop: in-flight pending deposit → (bounce) → drop-event. A
  deliberate, embedder-visible conservation **exit** (not a leak) — symmetric on
  both peers.
- Withdraw bounce (P2): nothing is withdrawn (guard skips + releases the
  reservation), the paired deposit is swept → no in-flight cargo ever existed.
- Re-bounce (redirect's owner also invalid): terminates in drop. Bounded
  one-hop recursion.

No path leaves cargo owned by zero parties, and none by two.

---

## 9. Phasing

- **P1 — deposit-bounce (closes the today-gap).** Core deposit cross-item guard +
  report; addon PUSH-redirect (server `BouncedRedeposit` wire op, §5) / PULL-drop;
  `CargoDropped` event. Lock unchanged.
  **Triggers on demander RETYPE only** — station-removal losses (home-destroyed
  `OwnerKilled`, far-destroyed `Converted`) are left as-is (deferred, §10.5). This
  is the demander-side fix and is independently valuable today.
- **P2 — withdraw-bounce + lock demotion + distance-based pickup (standalone).**
  Core withdraw report; addon sweep-and-return; demote `is_supplier_locked`;
  revisit the lead-time floor's reconfig-drain leg. **Reframed (kickoff, §13):**
  distance-based pickup is the *correct* model (the fixed-`D` pickup was a bug,
  not a #192 feature), so P2 is a standalone workstream that *includes*
  implementing distance-based pickup — see §13 for the agreed 3-phase scope, which
  supersedes the "(for #192)" framing here.

---

## 10. Open questions for design-review

1. **Lockstep model — RESOLVED (β, server-authoritative).** Codex round 1 killed
   the no-wire "both peers re-issue" model (partial mirrors don't observe the
   bounce, `sim.rs:2188`; the client lacks the scheduler-internal flight row,
   `network.rs:196-203`). The server reacts and broadcasts `BouncedRedeposit`; the
   client applies it. See §5. Round 2 confirmed B1+B2 closed and surfaced the
   `at_tick` 0-tick same-tick hazard, fixed by future-stamping (§5). Round 3
   caught that the future-stamp was applied to the op (b) but not the server-local
   enqueue (a) — both legs now compute and share one `at_tick`; final sweep found
   no other fatal flaw → GO.
2. **Report self-containment vs flight-row read (§4.1).** Carry `item`/`qty` in
   the report, or re-derive from the flight row at react time?
3. **Lock in P1.** Keep the #172 lock untouched in P1 (recommended — lowest blast
   radius) vs demote immediately.
4. **PULL return-to-supplier** as a non-drop option — deferred (needs a new
   server-scheduled flight = wire). Worth a follow-up issue, or fold into #28
   backhaul?
5. **Overflow semantics — RESOLVED (allow overflow, #200 owner).** The
   redirect/return deposit is **unreserved** and overflows the soft cap. Verified
   safe: `StationSlots::sanity_check` (`station.rs:515-557`) has **no**
   `item_count <= capacity` invariant — the only per-slot value invariant is
   `reserved_outgoing <= item_count`, which adding items only helps; the cap is a
   query-time value (`available_to_receive` clamps). The sole loss is at the
   `u16::MAX` ceiling (65 535 in one slot), unreachable for realistic drone
   cargo. **Deferred (per #200 owner):** the existing station-removal losses
   (home-destroyed `OwnerKilled`, far-destroyed `Converted`, `flight.rs:548`)
   stay as-is for now; unifying them with the carry-home redirect is a follow-up.
6. **`correlation` naming — RESOLVED.** Keep `correlation`/`CoreCorrelationId`
   (`= RequestId`) at the core seam (namespace-agnostic, effect.rs:63-79); the
   drone addon binds it to a local `request_id`. Not renamed in core (would
   re-couple the closed seam to drone vocabulary). Confirmed it is the
   correlation mechanism — no separate op-result channel reaches drone effects.

## 11. Version / parity (tentative)

- **No core SAVE bump** — the new feedback logs are transient/unarchived; no new
  archived core field.
- **Behavior change** — the deposit now bounces instead of type-blind-adding on a
  retyped demander → parity `state_traj` (and `wake_traj`, since the wake moves
  from demander to owner) **re-record** under `--features wake-trace` (see
  `reference_parity_oracle_wake_trace_gated`).
- **SPATIAL_PROTOCOL bump** carries the new `BouncedRedeposit` op (conserved-state,
  on the existing per-world drone-outputs lane — the `CancelOp` precedent)
  **and** the `CargoDropped` observational event. `factory-protocol::PROTOCOL_VERSION`
  unchanged (drone/spatial-tier).

## 12. Test plan

- Conservation integration tests, one per row of §3: retype the demander
  mid-flight (PUSH → cargo lands at origin, total conserved; PULL → cargo
  dropped + `CargoDropped` emitted, total = pre − dropped). Retype/ABA the
  demander; remove the demander station.
- P2: distance-based pickup with a supplier retype in the pickup window →
  withdraw bounce → deposit swept, demander re-requests, total conserved.
- Save-in-window: save between bounce-tick−1 and react, restore, assert the
  redirect still completes (conservation across restore).
- Parity goldens re-recorded; the negative-control goldens (no retype) stay
  byte-identical.

---

## 13. P2 kickoff — standalone "correct distance-based pickup" workstream

**Status:** P1 landed (`ac06720`). P2 kicked off 2026-06-29 as a **standalone**
workstream (NOT folded into #192). Owner reframe: **distance-based pickup is the
correct logistics model — the fixed-`D` pickup was a bug, not a #192-specific
feature.** This pulls the actual pickup-model fix *into* P2 (it is no longer a
downstream consumer). Next gate: a design pass + codex constrained design-review
on P2c/P2b before implementation; P2a is settled and codeable now.

### Why standalone (the coupling that forces it)
Demoting the #172 lock is only a *win together with* distance-based pickup. Under
fixed-`D` pickup the lock suppresses doomed flights at schedule time — efficient
*and* correct — so removing it there is a pure regression (drones dispatch,
bounce, return empty, for no benefit). The lock becomes impossible-to-keep only
once pickup is distance-based (its `[A−D, A]` horizon over a now-variable
withdraw stamp stops being computable). So distance-based pickup is the *reason*
P2 exists, and it belongs in this workstream.

### Current model (grounded)
`network.rs:842-853`: `dispatch_tick = current + drone_pipeline_delay` (fixed
`D`); `dst_arrival_tick = dispatch + travel`; `return_tick = dispatch + 2·travel`;
`energy_cost` = **round-trip**, reserved/consumed once at dispatch. The
**withdraw fires at `dispatch_tick`** regardless of direction
(`enqueue_flight_events`, "pickup tick is always dispatch_tick").
- **PUSH** (owner = supplier = `src`): the drone *is* at the supplier, so
  pickup-at-dispatch is correct; delivery at the far demander is already
  distance-based. No bug.
- **PULL** (owner = demander = `src`, supplier = far `dst`): the withdraw fires at
  `dispatch` — **before the drone has flown to the supplier**. This is the bug:
  cargo leaves the far supplier `travel` ticks early, and the #172 lock's exact
  `[A−D, A]` horizon is what papers over it.

### Scope — three phases, landed in order
- **P2a — withdraw-bounce backstop** (the correctness foundation; mechanical,
  symmetric with P1, **codeable now**, testable via direct-enqueue like `x2`).
  Core: the existing `PortWithdraw` cross-item guard (`segment.rs:2144`, which
  today silently skips + releases the reservation) gains a transient
  `withdraw_bounces` report — same `rkyv`-Skip log + once-per-tick drain +
  sort-before-react scaffolding P1 built for `deposit_bounces`. Addon: react in
  `post_core` (server-only) by **reusing the existing cancel lane** —
  `sweep_effects(correlation, &[EffectKind::Deposit])` (`segment_state.rs:281`)
  kills the unfired paired deposit, a `Converted`-style `CancelOp`
  (`cleanup_for_removed_station` → `FlightDisposition::Converted`,
  `network.rs:302/343`) broadcasts it, the drone returns home empty, the demander
  reservation releases so it re-requests. Energy **not** refunded (the trip
  physically happened). A withdraw bounce always means *not yet picked up* (a
  successful pickup yields no bounce), so the §3 "already picked up → deliver
  normally" branch needs no special handling.
- **P2c — distance-based pickup (full multi-leg + energy)** — the real model fix,
  the design centerpiece. Move the PULL withdraw from `dispatch_tick` to
  supplier-arrival (the drone flies home→supplier, *then* withdraws, then
  home→demander deposit), and give the **pickup leg its own travel + energy/range
  cost** (today only the round trip is costed against a single endpoint pair).
  Wants the codex constrained design-review.
- **P2b — #172 lock demotion** (lands with P2c). Remove the `is_supplier_locked`
  scheduling checks (`network.rs:640/839`) + the lock machinery
  (`install_reconfig_lock`/`snapshot_active_locks`, `sim.rs:3709/3796`); the
  backstop is now the correctness path.

### Open questions for the P2c/P2b design pass
1. **Floor decomposition (gates P2b).** Does retiring the reconfig-drain leg
   relax `min_apply_latency_floor` (= `drone_pipeline_delay + 2`)? The const's own
   doc says the `+2` *is* the #172 lock-install lead-time
   (`factory-server/src/lib.rs:1301-1311`), which contradicts P1's §4.4 "four
   guarantees keep the floor." Reconcile: if reconfig-drain is the sole
   justification, the floor can drop; if lockstep/cancel/reservation hold it
   independently, demotion is just machinery removal.
2. **Dispatch-origin generalization.** Today owner == dispatcher (PUSH ⇒
   supplier, PULL ⇒ demander), so pickup-travel is a PULL-only concern. Does P2c's
   timing/energy model anticipate a *separate* dispatch origin (a depot — the
   #192 "per-dispatch origin" shape, where even PUSH needs depot→supplier travel),
   or stay owner=dispatcher and let #192 generalize later? Affects how the leg
   model is structured.
3. **Per-leg energy reservation timing.** Energy is reserved/consumed once at
   dispatch today. Multi-leg with a real pickup-leg cost: keep the up-front
   round-trip reservation (simplest, lockstep-proven), or reserve/consume per leg?
   The withdraw-bounce already says "energy not refunded," so up-front reservation
   stays consistent — confirm.
4. **Lock-horizon math under variable pickup.** With the lock retained only as a
   liveness optimization (don't dispatch a visibly-doomed flight), is there a
   *cheap, distance-aware* suppression worth keeping, or is the backstop the whole
   story? (Recommended: drop the lock entirely; the backstop is the correctness
   path and a doomed-flight pre-check is a separate optimization.)

### Reuse from P1
The transient-log + react-in-`post_core` pattern, the **sort-before-react
determinism** lesson (parallel-collected bounces must be sorted by `correlation`
before feeding the hashed `effect_apply_queue` — the sequential parity oracle is
blind to it), and the per-world wire bucketing all transfer. P2a's react is
*smaller* than P1's — it reuses the `CancelOp`/`Converted`/`sweep_effects` lane
rather than inventing a new wire op.

### Test plan (extends §12)
- P2a standalone: direct-enqueue a flight, retype the supplier so the withdraw
  bounces (no lock), assert the paired deposit is swept, the drone returns, the
  demander reservation releases, total conserved (the `x2` harness already sets
  this up — it currently asserts the silent skip; extend to assert the react).
- P2c: distance-based PULL pickup — assert the withdraw fires at supplier-arrival
  (not dispatch), the per-leg energy is charged, and a supplier retype in the
  now-distance-based pickup window bounces → swept → re-requested, conserved.
- P2b: with the lock removed, a supplier retype that today is suppressed now
  dispatches + bounces + returns; parity sequential==parallel holds (re-record).

---

## 14. P2 design (grounded) — the decided design for review

This section is the **locked design** the constrained design-review (`docs/claude/design-review.md`) validates. It supersedes §13's "full multi-leg + energy" framing where the two differ — the model investigation corrected the premise (see §14.0).

### 14.0 What the investigation corrected
- **Energy is already correct under owner=dispatcher.** `energy_cost` is the full
  **round-trip** (`network.rs:842`), reserved once at commit (in-place, owner =
  `src`) and consumed once at `dispatch_tick` (owner = `src`). For PULL the round
  trip *is* demander→supplier→demander, so the pickup leg's travel is already
  paid; energy has no dependence on *when* the withdraw fires. ⇒ **There is no
  energy bug under the current owner=dispatcher model.** "Full multi-leg + energy"
  only becomes real work under a **separate dispatch origin (depot)**, which is the
  #192 per-dispatch-origin shape — **deferred** (§14.4), not part of P2.
- **The bug is timing-only.** For PULL the supplier is the far endpoint
  (`FlightInfo.dst`), yet `PortWithdraw` is stamped at `dispatch_tick`
  (`sim.rs:2138,2215-2219`) — *before* the drone reaches the supplier at
  `dst_arrival_tick`. The supplier inventory decrements early; only the
  `reserved_outgoing` reservation masks it. (The method doc even narrates the
  pickup as "materialised at `dst_arrival_tick`" — the code disagrees with itself.)
- **The floor's `D+2` is purely the #172 leg.** `min_apply_latency_floor = D+2`
  (`factory-server/src/lib.rs:1312`) is, per its own doc + `out-of-band-consumers.md`
  §3, **purely** reconfig-drain (G3). Lockstep (G1) needs `1`; cancel (G2) is
  satisfied at `1` (the cancel clamps to `apply−1`); reservation (G4) runs on the
  drone `drone_pipeline_delay` cadence, not `min_apply_latency`. ⇒ retiring the
  #172 lock relaxes the floor toward **1**, not `D+2`. **This corrects P1 §4.4's
  "lockstep/cancel/reservation legs keep it" — they do not.**

### 14.1 P2c — distance-based pickup (timing) + minimum 1-tick leg
**Change:** make the pickup tick direction-aware in BOTH per-flight enqueue
paths: PUSH keeps `dispatch_tick` (owner *is* the supplier — picks up at home),
**PULL stamps `PortWithdraw` at `dst_arrival_tick`** (the drone reaches the far
supplier). Energy stays reserved-at-commit / consumed-at-`dispatch_tick`; the
deposit stays at `return_tick` (PULL); the demander `DeliveryCleanup` stays at
delivery. The supplier `reserved_outgoing` (taken at commit) now spans
commit→`dst_arrival_tick` (held until the physical pickup — strictly more
correct).

> **Implementation note (as-built):** the pickup tick is computed in **two**
> parallel substrate-enqueue paths that MUST agree byte-for-byte or
> server↔mirror lockstep breaks — `SpatialSim::enqueue_flight_events` (the
> client/mirror wire-ingress) **and** `SpatialSim::collect_flight_events` (the
> server's own scheduler-output enqueue, which "mirrors `enqueue_flight_events`").
> The direction-aware `pickup_tick` match must be applied in both; a per-tick
> lockstep oracle (`pipeline_wire_lockstep_pull_*`) catches a one-sided change.

**Minimum 1-tick flight leg (resolves round-1 BLOCKING 1).** Enforce
`travel_ticks = max(travel_ticks, 1)` in `fulfill_demand` (`network.rs:844`).
Without it, a `travel_ticks == 0` flight (co-located stations — the cost config
allows it, `transport_cost.rs:100,318`) collapses
`dst_arrival_tick == return_tick == dispatch_tick`, so the (moved) withdraw and
the paired deposit fall in the **same wave**; a withdraw bounce there cannot be
swept before the same-wave deposit fires (the react is `post_core`). The floor
guarantees `deposit_tick ≥ withdraw_tick + 1` for **both** directions
(PUSH: `dst_arrival = dispatch + travel ≥ dispatch+1`; PULL:
`return − dst_arrival = travel ≥ 1`), so the paired deposit is always still
pending when the bounce is detected. Affects only the degenerate `travel==0`
flights (→ `travel==1`); a flight leg taking ≥1 tick is physically sensible.
- **Determinism:** the withdraw tick is derived at commit from the wire
  `FlightInfo.{dispatch_tick,dst_arrival_tick}` (and `travel_ticks` is on the wire
  flight too), identical on server and every client mirror (both run
  `enqueue_flight_events` from the same `FlightInfo`). No new wire field;
  byte-neutral for save/hash.
- **Consequence:** a PULL withdraw can now land *after* a scheduled supplier
  retype → the #170 cross-item-withdrawal race becomes reachable → which is exactly
  why P2a (backstop) + P2b (lock removal) must land together with this.

### 14.2 P2a — withdraw-bounce backstop (the correctness path)
Symmetric with P1's deposit-bounce. **Core:** the existing `PortWithdraw`
cross-item guard (`segment.rs:2144`, which today silently skips + releases the
`reserved_outgoing`) additionally pushes `{ correlation }` to a new transient
`withdraw_bounces` log — same `rkyv`-Skip field + once-per-tick drain + counter +
empty-at-boundary sanity check as P1's `deposit_bounces`. Core stays
flight-ignorant (the log names only the substrate `correlation`).

**Addon react (`post_core`, server-only, after the scheduler barrier; sort the
collected bounces by `correlation` first — the P1 determinism lesson).** For each
bounce, look up the flight by `correlation` in `active_flights`, then **sweep the
still-pending paired deposit on BOTH peers, immediately, at the bounce tick**
(resolves round-1 BLOCKING 2):
- **New wire op `WithdrawBounceSweep { correlation, demander_seg }`** on the
  per-world drone-outputs lane — emitted same-tick exactly like P1's
  `BouncedRedeposit` (a `last_*` scratch buffer drained by the server after the
  tick, bucketed by `demander_seg`'s world). **Not** the deferred `CancelOp` lane.
- **Server** post_core react: `sweep_effects(correlation, &[EffectKind::Deposit])`
  (`segment_state.rs:281`) on `demander_seg` **immediately**, AND emit the op.
- **Client** ingest: the same `sweep_effects(correlation, [Deposit])` on
  `demander_seg`, **immediately**.
- **Why immediate-on-both-peers is lockstep-correct (unlike §14's first draft):**
  the swept deposit is keyed at a **future** tick (`deposit_tick ≥ bounce_tick+1`,
  guaranteed by §14.1's min-leg). Removing a future-keyed entry at the bounce tick
  `T` on both peers (server in `post_core(T)` after T's wave; client in
  `ingest(T)` before T's wave) yields an identical effect queue at the `T` tick
  boundary — the deposit (at `> T`) is untouched by T's wave either way. So there
  is **no** server-sweeps-now / client-sweeps-later gap. (This is P1's
  "both peers act at T on a future-keyed effect" discipline, applied to a *removal*
  instead of an *insert*.)
- **The flight returns normally** (it physically flew; `Dispatch`/`Return` events
  stand). The existing demander `DeliveryCleanup` fires at the delivery tick and
  releases `reserved_incoming` → the demander re-requests. **Energy is not
  refunded** (the leg flew). A withdraw bounce always means *not yet picked up* (a
  successful pickup yields no bounce), so there is no "already picked up" branch.
- **`SPATIAL_PROTOCOL` bumps** for the new `WithdrawBounceSweep` op (this corrects
  §14's earlier "no new op / reuse `CancelOp`" — the `CancelOp` lane's
  `current+D` apply stamp can land *after* the deposit when remaining travel `< D`,
  and its deferred apply is not byte-identical to an immediate local sweep; the
  immediate-both-peers sweep on a future-keyed effect is the correct mechanism).
- **Client** drains-and-discards its own `withdraw_bounces` log (like P1) and
  applies the broadcast op; it never reacts to its own log.

### 14.3 P2b — #172 lock removal + floor decision
**Remove** the drone-scheduler reconfiguration lock: the `is_supplier_locked`
checks (`network.rs:640,839`) and the machinery (`install_reconfig_lock` /
`snapshot_active_locks` / the `reconfig_locks` field / `ReconfigLock`,
`sim.rs:429,455,3709,3796`) and the server's `install_reconfig_locks_for_batch`
call (`factory-server/src/lib.rs:3850`). Under distance-based pickup the lock's
`[A−D, A]` horizon can't express the per-supplier `[A−D−travel, A]` window
(`travel` is unknown at snapshot time, `sim.rs:3802`), so it **under-blocks** —
keeping it is a false-safety partial liveness opt, not correctness. The P2a
backstop is the correctness path. The lock is runtime-only (never
serialized/hashed; mirrors never had one), so removal is byte-neutral.

**Scope guard:** P2b removes ONLY the drone-scheduler lock (#172 P2-b). It does
**not** touch the core 0-lead apply-time op-gate (`ApplyContext`, #172 P2-a — keeps
retypes scheduled-only) nor the #174 player-mutation accept-gate. Those stay.

**Floor decision (DECIDED — keep `D+2`, defer the relax):** retire the lock but
**keep `min_apply_latency_floor = D+2`** as a conservative generic scheduled-op
lead, and **correct its doc** (it no longer serves the #172 lock). Rationale:
`min_apply_latency` is a *single scalar for all `Scheduled` ops*; relaxing it to
`1` is safe for every *current* op (G1/G2 = 1, G4 off-`min_apply_latency`) but
would expose any *future* reconfiguration op that needs drain lead, and the
backstop only covers the supplier withdraw/retype race. So the relax-to-`1` is a
separable optimization, **deferred** (§14.4), and P1 §4.4 is corrected here (the
floor is retained by choice, not because other guarantees require it).

### 14.4 Out of scope / deferred (the review's no-flag list)
- **Depot / per-dispatch-origin multi-leg energy** — a third dispatch origin
  distinct from supplier/demander (the #192 shape). Owner=dispatcher stays; energy
  is a single round-trip. → #192 / a follow-up, NOT P2.
- **Relaxing `min_apply_latency_floor` from `D+2` to `1`** — supported by the
  as-built (G3 was the only binding leg) but a single-scalar change with a
  future-op blast radius; kept at `D+2` in P2. → **filed as #201** (investigate
  blanket-relax vs per-op-class floor, blocked on P2 landing).
- **PULL return-to-supplier** as a non-drop deposit-bounce option (§10.4). → #28
  backhaul / a follow-up.
- **A distance-aware doomed-flight liveness pre-check** to replace the removed
  lock — the backstop is the whole correctness story; a liveness opt is separate
  and unmotivated now.

### 14.5 Hard constraints (for the review's BLOCKING bar)
- Deterministic lockstep / byte-identity: P2c's withdraw-tick + min-leg are
  wire-derived identically on both peers; P2a's `WithdrawBounceSweep` is applied
  immediately on both peers against the future-keyed deposit (P1's
  act-at-T-on-a-future-effect discipline, a removal); P2b removes runtime-only
  state. Parity `state_traj`/`wake_traj` re-record (the PULL pickup tick moves,
  `travel==0`→`1`, and lock removal changes which flights dispatch).
- No core `SAVE`/`PROTOCOL` bump (transient log; no archived field).
  **`SPATIAL_PROTOCOL` DOES bump** for the new `WithdrawBounceSweep` op (round-1
  BLOCKING 2 — `CancelOp` reuse doesn't fit; see §14.2 / §14.6).
- factory-core stays closed/flight-ignorant (the `withdraw_bounces` log names only
  the substrate `correlation`).

### 14.6 Design-review history
- **Round 1 (codex constrained design-review) — 2 BLOCKING, both real, both
  folded:**
  - *BLOCKING 1 — zero-travel collapse.* `travel_ticks==0` collapsed
    withdraw+deposit into one wave, so the `post_core` bounce-react couldn't sweep
    the same-wave deposit. **Fix:** §14.1 minimum 1-tick flight leg
    (`travel = max(travel, 1)`) ⇒ `deposit_tick ≥ withdraw_tick + 1` always.
  - *BLOCKING 2 — non-lockstep sweep.* "server `sweep_effects` locally + broadcast
    a deferred `CancelOp`" diverged (server-now vs client-at-`apply_at_tick`), and
    the `CancelOp` `current+D` stamp can land after the deposit. **Fix:** §14.2 a
    new same-tick `WithdrawBounceSweep` op; both peers sweep the *future-keyed*
    deposit immediately at the bounce tick (P1's act-at-T discipline). `CancelOp`
    reuse abandoned; `SPATIAL_PROTOCOL` bumps.
- **Round 2 (fresh pass) — GO.** Both round-1 BLOCKINGs confirmed closed
  (min-leg guarantees `deposit_tick > withdraw_tick`; `WithdrawBounceSweep`
  immediate-on-both-peers against a future-keyed deposit has no checksum-visible
  gap — client ingest runs before its wave; `sweep_effects` removes by exact
  correlation+kind under the one-flight/one-correlation contract). No new fatal
  flaw: `DeliveryCleanup` independently releases `reserved_incoming`; per-world
  bucketing matches the held-segment enqueue; the combined P2c+P2a+P2b path
  preserves lockstep / conservation / no-core-bump / core flight-ignorance.

### 14.7 Test plan (P2)
- **P2c min-leg:** a `travel==0` (co-located) flight now has `travel==1`; pickup at
  `dispatch+1` (PULL) / delivery at `dispatch+1` (PUSH); withdraw strictly before
  deposit. Assert the timing + that a co-located flight still delivers normally.
- **P2c PULL pickup:** assert the PULL `PortWithdraw` fires at `dst_arrival_tick`
  (not `dispatch_tick`); the supplier `reserved_outgoing` is held until pickup.
- **P2a withdraw-bounce (PUSH + PULL):** retype the supplier so the withdraw
  bounces; assert the paired deposit is swept on both peers (no phantom at the
  demander), the drone returns, the demander reservation releases (re-request),
  energy not refunded, total conserved. (The `x2` harness seeds this; extend it
  from "asserts the silent skip" to "asserts the swept deposit + conserved total".)
- **P2a partial mirror:** a demander-world-only mirror receives `WithdrawBounceSweep`
  and sweeps its held deposit; a supplier-world-only mirror (no deposit enqueued)
  no-ops.
- **P2b lock removed:** a far-supplier (`travel ≥ 2`) retype that today slips the
  lock now bounces → swept → re-requested; parity sequential==parallel holds.
- Parity goldens re-recorded (timing shift + lock removal); negative-control (no
  retype) flights stay conserved.

---

## 15. Holistic-review follow-up (as-built additions, P1+P2 combined)

The deferred `/factory-lib-review` pass (6 Claude domain agents + Codex, 2 rounds)
on the combined `ac06720^..HEAD` diff found the design sound but surfaced one
**confirmed critical correctness bug** (corroborated by the sleep/wake reviewer +
Codex) plus a byte-neutral cleanup and a residual note. Landed as a follow-up
commit.

### 15.1 CRITICAL — PUSH withdraw-bounce demander re-wake (fixed)
A withdraw bounce **sweeps** the demander's paired `PortDeposit`, which removes
the wake the demander relied on (`PortDeposit` → `wake_station`). The
per-delivery `DeliveryCleanup` releases the demander's `reserved_incoming` but is
**wakeless**, and the `Return` event wakes the OWNER — which for **PUSH** is the
supplier, not the demander; a successfully-`generated` requester schedules no
retry wake. ⇒ a still-hungry **PUSH** demander silently **stalls** (it never
re-requests). **PULL is unaffected** (owner == demander, so `Return` re-engages
it). The stall is parity-**invisible** (symmetric on both peers) and was newly
reachable once P2b removed the routing-suppression lock.

**Fix:** `WithdrawBounceSweep` carries `{demander_station, deliver_tick}` and
`apply_withdraw_bounce_sweep` — the shared server-react / client-ingest path —
**schedules** a demander wake at `deliver_tick` (the per-delivery cleanup tick,
when its reservation releases) *iff a deposit was actually swept*. `min`-wins
`schedule_wake`, so it's a harmless no-op for PULL / when an earlier wake is
pending. The wake state (`is_awake`/`wake_at_tick`) is hashed, so scheduling it
on the shared path keeps both peers in lockstep (demand-gen runs on both).
`SPATIAL_PROTOCOL` 33 → 34. Byte-neutral on every existing parity golden (none
trigger a real withdraw-bounce-with-sweep); covered by a mirror-side
wake-schedule assertion.

### 15.2 Byte-neutral cleanup — PULL single-best supplier finder
P2b removed the #178 reconfiguration-lock fallback (the only reason the PULL
scheduler enumerated *all* suppliers sorted), so `schedule_pull_trips` reverts to
the cheaper, allocation-free `find_supplier_any_global_position` (single-best
min-scan). Pinned byte-identical to `find_suppliers_..._sorted()[0]` by an
existing cache test; byte-neutral (no parity re-record).

### 15.3 Residual note (deferred, not a regression)
The PUSH carry-home **redirect** (P1 §4.2) can silently lose cargo with **no**
`CargoDropped` if the owner station is removed in the window
`(react_tick, at_tick]`: at react the owner is `is_valid` so the redirect
enqueues, but a later removal makes it hit the apply-time ABA gate → silent skip
(no re-bounce, no notification). This is the same class as the deliberately
deferred station-removal loss (§4.1 / §9 / §10.5), newly reachable via the
redirect; unifying it with the carry-home model (a `CargoDropped` on the ABA-skip
of a redirect) is a follow-up, not part of #200. The pre-#200 behavior on this
path was a *worse* cross-item phantom, so it is not a regression.
