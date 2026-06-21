# Out-of-band substrate-consumer seam + per-op apply-latency tiers (combat support)

**Status:** locked + design-reviewed (codex, 2 rounds — all findings resolved), implementation in progress. Tracking: **[#186](https://github.com/richkcho/factory-lib/issues/186)** (under umbrella #150). Implementation plan — distills to `docs/claude/` on completion, then pruned per `docs/plans/README.md`.

**Relation to #182.** #182's functional goal (server/client/protocol don't name `SpatialSim`) is delivered by P0–P3. This is a *different* goal — supporting an **out-of-band substrate-consumer** (the combat addon) — and the heavy in-band addon framework (the original "P4") is **deferred with no consumer** (see §7).

---

## 1. Problem & concrete consumer

The combat subsystem (`factory-lib-private/crates/factory-combat`, ~4900 lines, standalone — deps `factory-mapgen`/`rand`/`serde`, **no** factory-lib edge) is the driver. Its *entire* factory coupling, verified against the source, is:

- **Reads** (factory → combat), built by the **game binary** each factory tick as a snapshot: per-building ammo-available (bool), per-building battery charge (0..=1024), per-network power satisfaction (0..=1024, currently unused). All **already exposed** by factory-core (`factory_satisfaction`, station/storage item counts, `StationPowerBuffers::buffer_level`).
- **Writes** (combat → factory), emitted as `CombatMutation` the binary applies: `TurretConsumedAmmo` (remove 1 ammo from the building's storage) and `TurretDrainedEnergy { amount }` (debit the battery).
- **Cadence**: 64 TPS, runs *beside* the core loop (2 sub-ticks per core tick), **not** inside `CompositionDriver`. Determinism (seeded RNG + `Fx` fixed-point) is self-contained.

**Concrete consumer of this design:** the game binary that bridges combat ↔ factory. Validated in-tree by a **test-only mock** (no combat migration). Combat is out-of-band and binary-bridged, so it needs **none** of the in-band `AddonWire` framework, the multi-cursor journal, `SegmentAddonView`, or `AddonCtx` (§7).

## 2. Locked decisions (user-confirmed)

1. **Turret = storage (ammo) + battery (energy)**, correlated by an opaque `building_id`. Ammo lives in a storage container; the battery is an energy-buffer-bearing building.
2. **Writeback rides the mutation API**, not the addon-internal effect seam — combat consumption must be authoritative + replicated, and the mutation API is the existing replicated/generation-gated ingress players use. (The effect seam is station-slot-only, reservation-coupled, and spatial-addon-replicated — the wrong tool for a binary-bridged out-of-band consumer.)
3. **Ammo removal reuses existing ops** (`StoragePull`/`StorageTakeSlot` for storage, `StationSlotRemoveItems` for a station slot). **No new "ports on storage containers" are needed** — item removal from storage is already in the mutation API.
4. **Energy needs a new op**: `WithdrawEnergy` (the missing symmetric counterpart to `StationSlotRemoveItems`) — there is no one-shot energy-debit mutation today.
5. **Per-op apply-latency tiers**: consumption applies at a low (lockstep) latency, decoupled from the drone-driven reconfiguration floor. Two lanes, `{Immediate, Scheduled}` (§5).
6. **In-band addon framework deferred** with no consumer (§7).

## 3. The out-of-band substrate-consumer contract

The pattern (documented as the enduring architecture; the mock demonstrates it):

> An out-of-band consumer runs **beside** the core loop at its own cadence. Each core tick it reads a **consistent snapshot** of the substrate state it needs (item counts, energy, satisfaction — the existing read API, captured at the post-`run()` boundary). It feeds its effects back through factory-lib's **mutation API** as `Immediate`-class ops (replicated, deterministic, generation-gated). It never runs inside `CompositionDriver` and registers no in-band wire facet; factory-lib emits nothing for it.

- **Read half** — already served. The binary projects `factory_satisfaction`, station/storage item counts, and `StationPowerBuffers::buffer_level` into its per-tick snapshot. (One small gap to confirm during build: a public energy-*capacity* reader for the 0..=1024 scaling — today only `buffer_level` is public; the binary may need capacity. Track as a build-time item, not a framework change.)
- **Write half** — item removal (existing) + `WithdrawEnergy` (new), both `Immediate`-class.

## 4. The `WithdrawEnergy` op

A new mutation op debiting a building's energy buffer. Mirrors `StationSlotRemoveItems`:

- Shape: `WithdrawEnergy { /* target building/node */, qty }`. Best-effort, **debits only the UNRESERVED portion**: `withdrawn = min(qty, available_energy)` where `available_energy = buffer_level − reserved_energy`, then `buffer_level −= withdrawn`, leaving `reserved_energy` untouched. Never fails, never cascades.
- **[codex B1 fix — load-bearing] Why unreserved-only, not a raw `buffer_level` debit:** the energy buffer holds the invariant `reserved_energy[i] <= energy_buffers[i]` for every live consumer (`power/buffers.rs:63`, asserted under `sanity-check`). A raw `buffer_level −= qty` would break it (buffer 100, drone-reserved 80, withdraw 50 → buffer 50 < reserved 80), and a later drone `consume_amount` would underflow the buffer. Clamping against `available_energy` takes only what no flight has claimed — the exact energy analog of `StationSlotRemoveItems`'s `remove_unreserved_items` (which clamps against `available_to_supply = item_count − reserved_outgoing`, `mutation.rs:6686`). So a turret battery that *also* carries drone energy reservations can't be drained below what a flight already committed.
- ABA-defended: carries the target's `station_generation` (the #119 pattern); apply silently skips on a generation mismatch (target tombstoned/reused between accept and apply).
- Distinct from the effect-seam `PortEnergyWithdraw`: no prior reserve (that seam is for *reserved* drone transactions, whose `consume_amount` debits the reserved column). This is a standalone best-effort debit on the *unreserved* energy of an existing buffer — a different code path that never touches `reserved_energy`.
- Result: `OpResult::WithdrawEnergy(qty_actually_withdrawn)`.

Exact target identity (a station's `power_consumer_id` vs a generic power-node) is pinned during build against whatever primitive backs the battery; the op is generation-gated either way.

## 5. Per-op apply-latency tiers — the load-bearing model

**This section is the foundation for choosing the floors and for adding any future tier. It must stay correct.**

### 5.1 What the lead time actually buys (decompose the single floor)

Today `min_apply_latency` (a single immutable server-wide value, `factory-server/src/lib.rs:827`) is added to every scheduled mutation: `apply_at_tick = accepted_at_tick + min_apply_latency`. That single number bundles **four independent guarantees**:

| # | Guarantee | Needed by an op iff… | Cost |
|---|-----------|----------------------|------|
| G1 | **Lockstep delivery** — apply at a common future tick every peer has received first | *every* replicated mutation | irreducible floor (≥1) |
| G2 | **Cancellation window** `[accepted, apply-1]` | the op may be cancelled post-accept | ≥ cancel-delivery latency |
| G3 | **Reconfiguration drain horizon (#172)** — in-flight effects settle/abort before the op lands | the op *invalidates* in-flight effects (retype/remove/restructure) | `drone_pipeline_delay + 1` |
| G4 | **Reservation/exclusivity** — concurrent ops don't double-claim | the op is *transactional* (reserves resources, e.g. drone flights) | ≥ the transaction's settle window |

G1 is unavoidable. G2/G3/G4 are extra lead an op pays **only if it needs them**. An op needing none of G2/G3/G4 can apply at the **G1 floor** — that's the `Immediate` lane.

### 5.2 Per-op latency requirement — the load-bearing table

For every mutation family, **which guarantees it requires and why** (this is the "well-founded" record the floor derives from):

| Op family | G2 cancel? | G3 reconfig-settle? | G4 reserve? | **Lane** | Load-bearing justification |
|-----------|:---:|:---:|:---:|:---:|----|
| **Item consumption** (`StoragePull`/`StationSlotRemoveItems` for ammo) | no | no | no | **Immediate** | A clamped decrement on an existing buffer. Not cancellable (a fired shot is committed). Itself doesn't retype/remove → can't *cause* the #170 phantom. Unreserved-clamped (`remove_unreserved_items`) → two concurrent withdraws both clamp, no double-spend, and a drone's reserved cargo is untouched. A racing **removal/reuse** of the target is caught by the #119 generation gate; a racing **retype** is caught by the normal per-op #174 conflict gate, which Immediate ops still pass through (§5.6) — the lane changes only *latency*, not the conflict check. |
| **Energy consumption** (`WithdrawEnergy`) | no | no | no | **Immediate** | Same as above for the battery buffer, debiting only `available_energy` (§4). Distinct from the *reserved* drone `PortEnergyWithdraw` (G4). |
| **Drone flights** (spatial scheduled effects) | **yes** | **yes** | **yes** | **Scheduled** | Reserve items/energy (G4) so two flights don't both claim them; cancellable via the cancel-lane (G2); their withdraws must settle in schedule order or items are "arbitrarily lost depending on scheduling order" (G4). This is the family that **sets today's Scheduled floor**. |
| **Structural reconfig** (build/remove/retype/connect/set-recipe/slot-limit) | often | **yes** | no | **Scheduled** | Invalidates in-flight effects (G3): a mid-flight supply-slot **retype** reopens the #170 cross-item-withdrawal phantom unless a reconfig-lock installs before the drain window — see §5.4. |
| **Research config** (`UpdateResearchBlocked`) | no | no | no | **Scheduled** (constrained) | Could *look* Immediate by G2/G3/G4, **but** see §5.3 — it relies on a within-family schedule-order=apply-order guard, so it stays in the fixed-floor lane. |

### 5.3 The schedule-order = apply-order constraint (why a second lane is non-trivial)

`min_apply_latency` is **immutable** today for a documented reason (`:818-827`): the `UpdateResearchBlocked` correctness guard uses a **single-slot** `pending_research_bitmap_target`, which is only correct because **"schedule order = apply order under a fixed floor."** Two latency lanes are a form of *variable* floor — an `Immediate` op accepted later can apply *before* an earlier-accepted `Scheduled` op — so the global "schedule order = apply order" invariant **breaks**.

**Resolution (the load-bearing rule): a family that depends on schedule-order = apply-order must live entirely within one lane.** Then within-family order is preserved (one fixed floor per lane), and only *cross-family, cross-lane* order changes — which is safe **iff** no correctness depends on global cross-family ordering. Audit:

- **Research** ↔ research: same lane (Scheduled, fixed floor) → its single-slot guard holds. ✓
- **Immediate consumption** ↔ **Scheduled** ops on the *same resource*: order may differ, but consumption is best-effort/clamped/unreserved and #119-gated — the outcome is order-independent (a removal that lands first just makes the later consumption skip via the generation gate; a consumption that lands first just decrements a buffer that's then removed). No corruption. ✓
- **Immediate** ↔ **Immediate**: clamped decrements commute. ✓
- Same-`apply_tick` cross-family ties are already ordered deterministically by the #175 `ScheduledMutationHandle` tiebreak. ✓

So the second lane is sound **provided** every order-sensitive family stays single-lane. This is a permanent invariant the classification checklist enforces (§5.4).

### 5.4 Classification checklist (the rule for this and future ops/tiers)

An op is **Immediate** (G1 floor only) iff **all** of:
1. **Not cancellable** after accept (no G2).
2. **Does not invalidate in-flight effects** — no retype/remove/restructure of a resource pending effects target (no G3).
3. **Reserves nothing** exclusively — not transactional (no G4).
4. **Best-effort / infallible-at-apply** — applies a clamped adjustment to whatever's present; bounded over/under-application is acceptable; no failure-cascade.
5. **Participates in no within-family schedule-order=apply-order guard** (§5.3) — or its whole family is already in the Immediate lane.

Any "no" on 1–4, or a "yes" on a §5.3 guard → **Scheduled**. Adding a *new* tier in future means identifying a guarantee (a new G) an op needs that neither existing lane provides, justifying its floor from that guarantee, and re-running this audit.

### 5.5 The two floors and their values

- **Immediate floor = G1 = `1`** (`apply_at_tick = current + 1`). Justification: the apply pipeline already enforces `apply_at_tick >= current_tick + 1` (`:817`), and under tick-ack lockstep the scheduled op is broadcast in the accepting tick's stream and applied by every peer at `current+1` before they advance. 1 is the irreducible lockstep floor. *(Build-time confirm: that the broadcast is delivered within the one-tick window for the target deployments; if a deployment runs a deeper tick buffer, the Immediate floor is that buffer depth, still ≪ the Scheduled floor.)*
- **Scheduled floor = `drone_pipeline_delay + 2`** (unchanged; `min_apply_latency_floor`, `:1113`). Justification (verbatim from the code): a reconfiguration lock must install strictly before its drain window opens; with `drain_horizon = drone_pipeline_delay + 1`, `lock_start = apply_at_tick - drain_horizon` must exceed the accept tick, so `min_apply_latency > drain_horizon` → `drone_pipeline_delay + 2`. This is the **max over the Scheduled lane's G2/G3/G4 requirements**, set today by the drone family (G3/G4). If a future Scheduled op needed *more*, the floor would rise to its requirement; the lane floor is always the max requirement in it.

### 5.6 Safety net + determinism

- **#119 generation gate** makes Immediate ops safe against a racing Scheduled **removal/reuse** of the target (skip on generation mismatch). Load-bearing for cross-lane correctness. **Note its limit:** it detects tombstone/reuse, **not** a slot **retype** (`set_slot_item_type` doesn't bump generation, `station.rs:1109`) — the retype race is covered by the conflict gate below, not the stamp.
- **[codex B2 fix] Immediate ops still pass the per-op #174 conflict gate — the lane changes latency, not the gate.** Earlier drafts had Immediate consumption *bypass* the reconfig accept-gate; that is **unsound**, because #174 explicitly lists `StationSlotRemoveItems`/`StationSlotAddItems` as reconfig-conflicting slot-content mutations (`server/src/lib.rs:3422`) precisely so an ammo removal can't land on a slot mid-**retype** (which the generation stamp misses). So: an Immediate consumption whose **own target** is mid-reconfiguration is `reconfig_rejected` (→ combat simply skips that shot — best-effort, overkill-tolerant); a consumption targeting a non-reconfiguring building passes and gets the Immediate (fast) latency. Because #174 is **per-op**, a turret only skips firing when *its own* building is mid-retool, never for unrelated retools — so the low-latency goal holds. The Immediate/Scheduled split is purely a `apply_at_tick` decision applied to *accepted* ops; it does not touch the conflict gate.
- **Determinism**: each lane has a deterministic, replicated `apply_at_tick`; applies run in tick order; same-tick cross-family ties use the #175 tiebreak. Parity goldens unaffected (the sim is untouched; this is connect/ingress timing). Lockstep holds because every peer derives the same lane → same `apply_at_tick`.

## 6. Test mock (the proof)

A **test-only** out-of-band turret-consumer (in `factory-server` or `factory-host` tests; not shipped):

1. Build a `Universe` with a turret building = storage (ammo items) + an energy buffer, plus a second building to reconfigure.
2. Each core tick, *beside* the driver: read the snapshot (ammo count, energy); if ammo & energy present, "fire" → submit an `Immediate` consumption batch (item-remove + `WithdrawEnergy`).
3. Assert: (a) ammo/energy decrement **deterministically** over N ticks; (b) the consumption applies at `accepted + 1` while a concurrently-submitted **reconfiguration** applies at `accepted + drone_floor` (demonstrating the two lanes); (c) a consumption racing a removal of its target **skips** cleanly (the #119 gate); (d) state_hash is identical across a sequential vs parallel run (determinism).

This proves the substrate is genuinely **agent-agnostic** (a combat-shaped consumer, not just drones) and the latency split is correct — without migrating combat.

## 7. Out of scope / deferred (deferral list — do NOT flag as gaps in review)

- **The in-band addon framework** — typed `AddonWire` (Delta/Snapshot/Command/`MsgKind`), `compose_addons!`, generic `DedicatedServer<A: AddonSet>`, the multi-cursor structural journal (W2), `SegmentAddonView` (#159/W1), `AddonCtx`/`SubstrateQueries` (W3). **No consumer**: combat is out-of-band and needs none of it (verified §1). Deferred until a real *in-band* 2nd addon exists.
- **Migrating combat in-tree** — orthogonal packaging choice; combat stays standalone + binary-bridged regardless.
- **A per-guarantee latency *matrix* / >2 tiers** — deliberately not built. Two lanes cover the need; new tiers come only via §5.4 when a genuinely new guarantee appears.
- **Combat's own determinism / replication / save** — combat-internal (seeded RNG + `Fx`); not a factory-lib concern. Combat save is prospective (no combat save code exists).
- **RTT-observed / per-batch variable floors** (multiplayer.md open #2) — the lanes are *fixed* per class, not RTT-adaptive. Within-lane order stays fixed-floor (§5.3).
- **Reworking the `UpdateResearchBlocked` single-slot guard** — avoided by keeping research single-lane (§5.3), not redesigned.

## 8. Open questions (to resolve in review / build)

- **Q1** Exact Immediate floor for the target deployments (1 vs tick-buffer depth) — §5.5.
- **Q2** What primitive backs the battery (station `power_consumer_id` vs a generic power-node), and the public energy-*capacity* reader the binary needs for 0..=1024 scaling — §3.
- **Q3** Is `WithdrawEnergy` a `SegmentOp` (segment-scoped, like `StationSlotRemoveItems`) — yes, pending the battery primitive — and does it need a wire/protocol bump (yes; `PROTOCOL_VERSION`, `SAVE_VERSION` unchanged — transient).
- **Q4** Does any Immediate op besides consumption exist today (e.g. best-effort `StationSlotAddItems` / storage moves) that should also move lanes, or do we keep the Immediate lane to combat-consumption only for now? (Lean: keep narrow; widen via §5.4 when needed.)

## 9. Phasing (build, after lock + codex GO)

1. **`WithdrawEnergy` op** + best-effort/generation-gated apply + `OpResult` (core mutation; wire bump). Unit-tested.
2. **Latency lanes**: per-op `LatencyClass` derivation + per-class `apply_at_tick` in the server accept path; **Immediate ops keep the normal per-op #174 conflict gate** (no bypass — §5.6); preserve research single-lane. The `min_apply_latency` immutability rationale (§5.3) updated in-code.
3. **The out-of-band consumer doc** (`docs/claude/`) + the **test mock** proving the loop + the two lanes + determinism.
4. Distill: promote this doc's enduring parts to `docs/claude/`, close out the #182 in-band-framework deferral on #150.
