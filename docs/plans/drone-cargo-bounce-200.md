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
- **P2 — withdraw-bounce + lock demotion (for #192).** Core withdraw report;
  addon sweep-and-return; demote `is_supplier_locked`; revisit the lead-time
  floor's reconfig-drain leg. Mostly exercised once pickup is distance-based.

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
