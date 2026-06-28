# Dimensional storage — design (in-flight)

> **Status:** design-reviewed, implementing. Tracker: [#198](https://github.com/richkcho/factory-lib/issues/198).
> Grounded in an architecture audit (2026-06-28, §10) + the clarifying decisions
> of 2026-06-28 (§1). Passed the constrained design-review (Codex, 2 rounds — GO
> after the §4.1 settle-at-apply fix). **D0–D3 landed** (per-slot filter; the
> `StoragePushStacks` Immediate lane; the crate + `DimensionalPool` ledger +
> server reconcile; persistence + the folded advisory wire + a thin client
> mirror) — §2.3/§3.3/§5 reflect the locked 2026-06-28 D3 decisions:
> **registry server-only** (embedder owns endpoint identity), a thin
> **`DimensionalPoolMirror`** (not `is_client_mirror`), and the advisory wire
> **folded into the main crate** (no `-protocol` crate). §8.3 (cadence + resync
> shape) is **resolved**. **D4 next** (docs: taxonomy + crate graph + distill +
> prune this plan).

## 1. Problem, scope & decisions

**Dimensional storage** is a player-facing, **universe-wide shared item
repository**: a cross-world pool that players and in-sim machines deposit into
and withdraw from, augmenting normal logistics with a global stash.

Settled design parameters:

- **Interaction:** both in-sim entities *and* players. Belts/inserters feed it
  through dedicated endpoint machines; players push/pull via UI.
- **Conservation:** finite, **per-item-type soft caps** (bounded overshoot ok,
  §4). Items are real and conserved within the boundary the library owns.
- **Sharing:** **one** universe-wide pool.
- **Structure:** a **dynamically allocated, per-item-type bucket ledger** — first
  deposit of item `T` allocates a bucket for `T`; each bucket holds one item
  type, capped per-item by config (tech-upgradable).
- **No bucket-count cap** (decided): the number of distinct item types is
  *unbounded*; there is no "dimensional slots" mechanic.
- **Item-type lock** (decided): endpoints lock to one item type via **per-slot
  filters** on `Storage` (§3.3) — a general primitive (DSP/Terraria item-locked
  slots, Factorio reserved slots), *not* a whole-container filter (which would
  duplicate the belt-endpoint `BufferFilter`). The substrate rejects wrong-item
  inserts at the slot.
- **Replication + persistence** (decided): the *pool* (buckets + caps) is
  replicated + persisted by the `factory-dimensional-storage` crate (§5), not the
  embedder. **Endpoint *identity*, however, is embedder-owned client-side**
  (decided 2026-06-28): the registry stays server-only — persisted, but *not*
  replicated (§3.3) — and the embedder maps its own machines to storage refs.
- **Tier** (decided): the pool and its player-facing APIs are **universe-scoped
  and server-origin** — realized in `factory-dimensional-storage`, *not* on core
  `Universe` (which keeps the closed core free of a dimensional concept; see
  §3.2).

**Out of scope (upper layer), and fine to leave there:** the player's *hand*
inventory, the deposit/withdraw UI, authorization. The library never models
player inventory ([`scope-boundaries.md`](../claude/scope-boundaries.md)). The cut
is clean: the pool is conserved within our boundary; the hand is the embedder's
ledger across it.

## 2. Architectural placement

### 2.1 Not `factory-core`

Closed-core litmus
([`closed-core-boundary.md`](../claude/closed-core-boundary.md) §1): state belongs
in core iff core's per-tick sim reads it to decide what to do, *or* extracting it
would grow the seam vocabulary. The sim reads only the **local endpoint
machines** (segment-local storages); it never reads the global pool inline, and
item movement reuses existing deposit/withdraw ops (the seam does not grow).
**⇒ consumer-domain, not core.**

### 2.2 The in-band / out-of-band addon taxonomy

| | **In-band addon** | **Out-of-band addon** |
|---|---|---|
| Example | `composition::Addon` → `SpatialSim` (drones) | combat (embedder); **dimensional storage** (this doc — first lib-resident one) |
| Integration | sequenced *inside* the tick by `CompositionDriver` over core's `pub` sub-tick seams | runs *beside* the tick; reads a post-tick snapshot; writes via the **public mutation API** |
| Write primitive | core effect seam (`CoreEffect::Port*`, addon-internal) | server-origin `Immediate`-lane mutation ops |
| Framework cost | the full deferred #188 fold (multi-addon save/hash/resync/commit-pairing) | **none** — not a tick participant |
| Cadence | locked to the tick | its own (combat 64 TPS; dimensional every-tick) |

The axis is *how it touches the sim*, not cadence. Dimensional storage runs every
tick but integrates out-of-band → **out-of-band addon**. An in-band 2nd addon
would force completion of the deferred #188 framework
(`factory-composition/src/save.rs:109,196`; `AddonSave` is not object-safe) —
real work, worth doing only when the *framework itself* is the goal. Dimensional
storage needs none of it.

A shared out-of-band *trait/harness* is **[DEFERRED]** until a 2nd lib-resident
out-of-band addon exists — abstracting from N=1 is the mistake #188 cautions
against. The category + naming + docs are the durable part now.

### 2.3 Long-term home: a `factory-dimensional-storage` crate (+ thin client mirror)

A dedicated crate parallel to `factory-drone` but at the out-of-band layer.
Depends on `factory-core` (Storage, the mutation API) on the server side; D3 adds
`rkyv` for the save format and the (tiny) advisory messages. Composed by
`factory-server` (`core ⊕ SpatialSim ⊕ DimensionalStorage`, authoritative) and by
`factory-client` (a thin **`DimensionalPoolMirror`** — just the replicated
`{buckets, caps}` + reads; **not** the shared server type and **not** an
`is_client_mirror` flag, because the server-only reconcile / registry / reservation
state has no place on the client). It does **not** depend on
`factory-composition`/`factory-drone` (it is not an in-band addon).

**No separate `-protocol` crate** (decided 2026-06-28): the advisory wire is just
changed `{buckets, caps}` + a resync snapshot — too small to warrant a sibling
crate, so the messages fold into the main crate next to the pool they serialize
(the crate gains `rkyv` for persistence regardless). The "no `factory-protocol`
edge" one-way property holds either way. The determinism-critical item movement
stays the existing `StoragePull`/`StoragePushStacks` ops on the lockstep wire;
only the advisory `{buckets, caps}` ride this folded channel.

## 3. Data model

### 3.1 Pool ledger (subsystem-owned, server-authoritative, advisory)

```
DimensionalPool {
    buckets: BTreeMap<ItemType, u64>,   // count per item type, allocated on first deposit
    caps:    BTreeMap<ItemType, u64>,   // per-item soft cap (tech-upgradable); absent ⇒ default/unlimited
}
```

- `BTreeMap` (deterministic iteration), keyed by `ItemType`. **Not** `DenseMap`:
  `ItemType` is a bare `u16` alias with no `DenseId`
  (`factory-types/src/lib.rs:251`); a dense u16 map is 64K-wide/sparse.
- Buckets allocated lazily on first deposit; allocation is unbounded over the
  item space (no bucket-count cap).
- **High-churn server-authoritative *advisory* state**, off the lockstep wire —
  the research-accumulator precedent
  ([`universe-mutation-audit.md`](../claude/universe-mutation-audit.md): high-churn
  universe state is not propagated on the wire; only derived/applied
  determinism-critical values ride a channel). Determinism never depends on it
  (§6).

### 3.2 Caps — crate-owned advisory, *not* a `UniverseOp`

Caps are runtime-mutable (tech unlocks raise them), but **they only gate the
server's reconcile** (§4) — clients never enforce caps because clients never run
reconcile. So caps do **not** need the lockstep universe-mutation lifecycle:

- They live in `DimensionalPool.caps` (server-authoritative), raised via a
  server-side API (`DimensionalStorage::set_cap(item, cap)`) the embedder's
  tech-tree logic calls.
- Replicated to clients as **advisory** UI data with the pool balances (§5).
- Persisted with the ledger by the crate (§5).

This keeps the closed core free of a dimensional concept (no `dimensional_caps`
on core `Universe`, no dimensional variant in `factory-protocol`'s `UniverseOp`).
**[Alternative, if auditability is wanted]** the caps *could* ride
`UniverseOp::SetDimensionalCap` (mirroring `SetResearchCap`,
`factory-protocol/src/mutation.rs:641`) to land on the universe-mutation audit
trail — at the cost of core↔dimensional coupling. Default here is crate-owned;
revisit if the audit-trail property is valued.

### 3.3 Endpoints: pushers & pullers (capacity-1 `Storage` + per-slot filter + registry)

- A **pusher** = a capacity-1 core `Storage` with `slot_filters[0] = Typed(T)`;
  belts feed it; the subsystem withdraws from it → credits bucket `T`.
- A **puller** = a capacity-1 core `Storage` with `slot_filters[0] = Typed(T)`;
  the subsystem fills it from bucket `T`; belts draw out of it.
- **One core change — per-slot filters (general primitive, not a whole-container
  filter):** `Storage.slots` is a bare `Vec<Option<Stack>>` today
  (`logistics/storage.rs:84`) with no per-slot config. Add a **sparse**
  `slot_filters: BTreeMap<u32, SlotFilter>` (keyed by slot index; only non-`Any`
  slots have an entry, empty = all unfiltered — storage never compacts, so a slot
  index is a stable position the filter binds to), where
  `SlotFilter { Any /*default*/, Typed(ItemType), RejectAll }` — naming aligned
  with the connection-level `BufferFilter` (`logistics/buffer.rs:45`).
  `can_accept`/`set_slot`/`push` (and `push_stacks` via `push`)
  (`storage.rs:743,681,830`) consult it (item lands in slot `i` only if its
  filter is `Any` or `Typed(item)`); orthogonal to `slot_limit_config_id` (stack
  *size* vs. *which item*). New `set_slot_filter` setter (sets `Any` ⇒ removes the
  entry); one `SAVE_VERSION` bump + `state_hash`/rkyv change. This is *not* a
  duplicate of the belt-endpoint `BufferFilter`: it makes the lock **intrinsic to
  the storage slot** rather than per-connection. Belt attach already works via
  `BufferRef::Storage` (`logistics/buffer.rs:1200`). **[Scoping]** Only `Typed` is
  load-bearing here; `RejectAll` (Factorio reserved-slot mechanic) is a cheap
  natural variant —
  include now or defer.
- **Endpoint identity** — "this storage is a dimensional endpoint for item `T`,
  role push/pull" — is dimensional-specific registry state in
  `factory-dimensional-storage` (`storage_id → {item_type, role}`). It is
  **server-only** (decided 2026-06-28): the reconcile reads it and it is
  *persisted* server-side, but it is **not replicated**. The **embedder owns
  endpoint identity client-side** — it placed the machine, so it already knows
  which storage refs are dimensional endpoints and their role, and joins that
  against the replicated `{buckets, caps}` for rendering. The per-slot filter
  still gives clients the item-lock for free (core storage state); a locked chest
  and a dimensional endpoint are identical at the slot level, and the lib does not
  try to disambiguate them on the wire.

## 4. Mechanism (per tick, server-only)

Reconcile runs **server-authoritative only**; clients mirror via the broadcast
`Immediate` deltas (the drone model; the world-tier `Immediate` lane is
server-origin only). Each tick, on the post-`run()` snapshot:

1. **Pushers (deposit):** for each pusher *whose bucket is under cap*
   (`bucket[T] < cap[T]`, snapshot-admitted — soft cap), schedule best-effort
   `SegmentOp::StoragePull` (already `Immediate`, `wire_ops.rs:253,383`) to pull
   up to a chunk. **Credit the bucket at apply, from the `OpResult`'s actual
   pulled amount — never at schedule** (§4.1): the bucket gains exactly what left
   the pusher. **Soft cap:** admission is snapshot-tested, so multiple pushers for
   `T` may each pass and overshoot; overshoot is bounded by (active pushers for
   `T` × chunk). Deposits never fail on "almost full."
2. **Pullers (withdraw):** for each puller with free space `S` and bucket
   *available* balance `B`, in a fixed deterministic order, **tentatively
   reserve** `r = min(S, B, chunk)` (decrement the *available* balance so a later
   puller or player intent in the same pass can't re-spend it — never below
   zero), and schedule best-effort `SegmentOp::StoragePushStacks(puller, r)`
   (currently `Scheduled`, `wire_ops.rs:297,384` — **needs `Immediate`-lane
   vetting** per the out-of-band §3.1 checklist; reserves nothing core-side,
   restructures nothing → should qualify). **Settle at apply** (§4.1): the
   `OpResult`'s `leftover` (what didn't fit) is *released back* to the bucket; the
   committed debit is `r − leftover` = what actually entered the puller.
3. **Player intents (universe-scoped, server-side):** the embedder validates the
   player's hand, then calls `DimensionalStorage::{deposit,withdraw}(item, qty)`.
   The server clamps to cap (deposit) / availability (withdraw), mutates the
   bucket, and returns the accepted amount so the embedder can settle the hand.
   **No segment op and no sim involvement** — hand↔pool is a pure ledger move;
   only the advisory broadcast (§5) follows.

Asymmetry: deposits are soft (snapshot-admitted, overshoot ok); withdraws are
hard-floored at zero. Only withdraws need ordered resolution under contention.

### 4.1 Settle-at-apply & conservation invariant (closes the schedule→apply gap)

The ledger only ever reflects **committed (applied)** item movement — it is
mutated from the apply-time `OpResult`, **never** from schedule-time intent.
Because `StoragePull`/`StoragePushStacks` are best-effort and apply at `T+1`,
crediting/debiting at schedule (`T`) would diverge from the storage whenever an
op under-applies, is skipped, or a save lands in the `T→T+1` window — duplicating
or losing items (the determinism-review BLOCKING). Settling at apply removes the
gap:

- **Deposit:** no ledger change until the `StoragePull` applies; the credit
  equals the actual pulled amount. Items enter the pool exactly when, and only as
  much as, they leave the pusher.
- **Withdraw:** the only in-flight ledger state is a **tentative reservation**
  (the schedule-time `r`), settled at apply (`debit = r − leftover`; release the
  rest). The *committed* balance is always storage-consistent.

**Settlement is total.** Every reservation resolves exactly once: settled against
the op's `OpResult` at apply (`debit = r − leftover`), or — if the op fails, is
skipped, or yields no `OpResult` — **fully released** back to the bucket. No
reservation is ever left dangling; no `OpResult` is applied twice.

**Save/restore & resync.** The committed buckets + caps + endpoint registry
**and** any outstanding withdraw reservations are part of the subsystem's saved
state (§5). Two cases for a `T→T+1`-window interruption:
- **Resync / late-join.** Pending scheduled mutations *are* resynced
  (`WorldSnapshotBundle.pending_segment_mutations`), so the pending
  `StoragePull`/`StoragePushStacks` reaches the joiner and settles against the
  resynced reservation — path (a).
- **Save → restore from disk.** Pending scheduled mutations are **not** in the
  save blob (`SaveBlob` = `UniverseSnapshot` + addon sections only,
  `factory-composition/src/save.rs:60,102`), so a pending op in the window is
  dropped on restore. Conservation still holds via path (b): a dropped pending
  **deposit** has no in-flight ledger state → items stay in the pusher, pool was
  never credited; a dropped pending **withdraw** leaves only the saved
  reservation → **released as an orphan** on restore → items stay in the pool,
  never delivered.

Either way the pool never gains items the pusher kept, nor loses items the puller
never received. (Persisting the server pending-queue to *complete* in-flight
transfers across a disk save is an optional refinement — **not** required for
conservation. This makes the per-tick deltas genuinely transient in §6 — the
*ledger* is the durable record, settled only against applied results.)

Cadence/chunk rate: **[default]** run every tick, chunk = the endpoint's
single-stack capacity. Tunable; the overshoot budget (§4.1) ties to it and to
player count — pick against a real bound, not a magic number
([`align-retention-with-existing-thresholds`] discipline). Caller doesn't care
about the exact value (decided); default documented, left tunable.

## 5. Replication, persistence & the client mirror

`factory-dimensional-storage` owns **all** of this; nothing rides the lockstep
wire. The endpoint *storages* are core sim state already replicated + cached on
every client — the mirror core applies the same lockstep segment mutations,
**including the reconcile's own server-origin `StoragePull`/`StoragePushStacks`** —
so the client already has endpoint contents, fullness, and the per-slot item-lock
(D0) for free. The advisory layer carries only the **global aggregates that live
nowhere else**.

- **Authoritative (server):** the `DimensionalPool` (buckets + caps), the endpoint
  registry, and the outstanding withdraw reservations.
- **Replication (advisory):** a broadcast of **changed `{buckets, caps}`** — folded
  into the main crate, **no `-protocol` crate** — on change / low-rate; full
  snapshot on client resync / late-join. **No registry on the wire** (embedder-owned,
  §3.3). The aggregate is irreducible: the two off-segment-wire balance sources —
  player deposit/withdraw and cap changes — can't be derived client-side from the
  replicated ops, so they must be broadcast. Advisory because no peer's sim reads
  it (§6).
- **Client mirror:** a thin **`DimensionalPoolMirror`** (the replicated
  `{buckets, caps}` + `balance`/`cap` reads) — **not** the shared `DimensionalStorage`
  type and **not** an `is_client_mirror` flag; the client never reconciles,
  reserves, or holds a registry. Composed by `factory-client`; the embedder joins
  its own machine → item mapping against the mirror's balances for the UI.
- **Persistence (server-side):** the crate provides `to_save_bytes`/`from_save_bytes`
  for its server state — committed buckets + caps + endpoint registry + **outstanding
  withdraw reservations** (§4.1) — saved alongside the core save (a parallel
  artifact, not part of the core `SaveBlob`). The registry is **saved here even
  though it is not replicated** ("server-only" ≠ "not persisted"). On reload the
  server restores this state and **reconciles reservations** (§4.1: a pending op
  dropped across a disk save leaves an orphan reservation → released, items stay in
  the pool); clients re-receive the advisory `{buckets, caps}` snapshot.

### 5.1 Client-side display layers (answers "do we want factory-client helpers?")

| What the client shows | Source | New work? |
|---|---|---|
| Endpoint *fullness* (pusher/puller contents) | core `Storage` → existing `factory-client` cache + `OverlayService` projection | **none** — reuse |
| Endpoint *item-lock* (which item) | core `SlotFilter::Typed` (D0) → lockstep storage state | **none** — reuse |
| Endpoint *identity / role* (which are dimensional, push/pull) | **embedder-owned** (it placed the machine → storage ref) | **none in the lib** |
| Pool *balances* + *caps* (aggregate numbers) | the thin `DimensionalPoolMirror` (advisory `{buckets, caps}`) | the mirror + its folded wire |
| Optimistic deposit/withdraw ("decrement before ack") | **player path only** — decrement a number, reconcile on broadcast | **deferred** — not D3 |

In-sim endpoint deltas are server-driven (the client receives, never submits),
so there is nothing to predict there. Optimistic display is only meaningful for
*player-initiated* pool moves, and it's just numbers — **deferred out of D3** as a
trivial follow-up if UX ever asks.

## 6. Determinism (why none of this is lockstep)

| State | Tier | On lockstep wire? | Persisted by |
|---|---|---|---|
| Endpoint storages (incl. per-slot filters) | core, segment-local | yes (core sim state, `World::state_hash`) | core save |
| Per-tick deposit/withdraw deltas | `Immediate` ops | yes (server-origin; all clients apply identically) | n/a (transient; ledger settles against their `OpResult`, §4.1) |
| Pool ledger + caps + registry + withdraw reservations | `factory-dimensional-storage`, advisory | **no** (server-authoritative; clients don't simulate it) | the crate (§5; settle-at-apply §4.1) |

Clients never run reconcile; they apply the server's broadcast `Immediate` deltas
to their lockstep-identical endpoint storages. Since server and clients hold the
same endpoint contents at the read tick, the deltas are consistent; both apply at
`current_tick + 1` before the next wave (`IMMEDIATE_APPLY_LATENCY = 1`,
`factory-server/src/lib.rs:5231`). Soft-cap overshoot is computed once by the
single server authority — no cross-peer divergence. The *ledger* settles only
against applied `OpResult`s (§4.1), so it never diverges from the storages the
deltas mutate. **Dimensional storage adds zero new lockstep-critical state**, and
the closed core gains only the generic per-slot `SlotFilter`.

## 7. Reuse vs new (from the audit)

**Reuse (already built):**
- `SegmentOp::StoragePull` / `StoragePushStacks` — the out-of-band consumer seam
  (`crates/factory-server/tests/out_of_band_consumer.rs` is the template).
- Single-capacity `Storage` + `BufferRef::Storage` belt attach — endpoints.
- `factory-client` storage cache + `OverlayService` projection — endpoint display
  (contents + the D0 item-lock come free; the client mirror core already applies
  the reconcile's `StoragePull`/`StoragePushStacks` deltas).
- The `Immediate` apply-latency tier (#186) — next-wave-head deltas.

**Genuinely new (confirmed *not* a degenerate drone network — drones are paired,
conserved-per-flight, distance-costed point-to-point; this is a decoupled,
soft-capped, per-item shared *balance ledger* with no transport/vehicle/distance;
the nearest cousin, the fluid pool, is single-type + rate-based + segment-local):**
- The per-item-type bucket ledger + soft-cap admission + decoupled deposit/
  withdraw.
- Per-slot `SlotFilter` on `Storage` (core, generic — DSP/Terraria/Factorio slot
  semantics; dimensional endpoints use `Typed`).
- The `factory-dimensional-storage` crate: registry + reconcile loop +
  settle-at-apply ledger (server); the **folded** advisory `{buckets, caps}` wire +
  a thin `DimensionalPoolMirror` (client); and persistence. No `-protocol` crate.

## 8. Open questions (consolidated)

1. **§3.2** Caps as crate-owned advisory (default) vs. `UniverseOp` for the audit
   trail — confirm crate-owned is acceptable. *(Implemented crate-owned, D2/D3.)*
2. **§4** Chunk rate / overshoot budget — a sensible default exists; confirm
   nobody needs a specific value. *(Default: chunk = single-stack capacity.)*
3. **§5** Advisory replication cadence + resync snapshot shape. **RESOLVED**
   (2026-06-28, D3b): **periodic delta** (dirty-set, flushed every
   `DIMENSIONAL_BROADCAST_INTERVAL = 10` ticks = `CAPACITY_BROADCAST_INTERVAL`,
   ~0.3 s) via a universe-wide `BroadcastDimensional`, plus a **per-client full
   snapshot** (`SendDimensional`) emitted after `SendUniverseContext` at welcome
   / full-resync (universe-tier — the pool is universe-wide, not per-world).
   Delta bucket values are absolute, so the snapshot-then-deltas stream is
   idempotent and converges; subscribe-driven resync skips the snapshot.

## 9. Phased implementation outline (sketch)

- **D0 — per-slot `SlotFilter`:** add `slot_filters` + the `SlotFilter` enum +
  `can_accept`/`set_slot`/`push_stacks` enforcement + `set_slot_filter` setter +
  `SAVE_VERSION`/`state_hash` bump. Self-contained, generically useful, lands
  first.
- **D1 — `Immediate` push:** vet/promote `StoragePushStacks` to the `Immediate`
  lane (§4 out-of-band checklist). Tiny.
- **D2 — crate + ledger:** `factory-dimensional-storage` crate; `DimensionalPool`
  (buckets + caps); endpoint registry; server-only reconcile with **settle-at-
  apply ledger + withdraw reservations (§4.1)**; compose into `factory-server`.
  Tests: deterministic-delta (server→clients apply; `state_hash` parity on
  endpoints; non-vacuity with active endpoints) **and conservation** — total
  items (storages + pool) invariant across under-application and a save dropped
  in the `T→T+1` window (§4.1).
- **D3 — persistence + advisory replication + thin client mirror:** **LANDED.**
  - **D3a** (`e649a66`) — crate `to_save_bytes`/`from_save_bytes` (own
    `FLIBDIMS` magic + `DIMENSIONAL_SAVE_VERSION = 1` + gzip-rkyv; buckets + caps
    + registry + reservations), a parallel artifact persisted by `factory-server`
    (`DedicatedServer::restore_dimensional`) alongside the core save —
    **not** in the core `SaveBlob`. `from_save_bytes` performs the §4.1
    **orphan-release** (a disk save never carries the pending op, so every saved
    reservation is released → items stay in the pool). The deferred
    save-in-window conservation round-trip lands here.
  - **D3b** (`7d8d29d`) — the **folded** advisory wire (no `-protocol` crate):
    `DimensionalMessage::{Snapshot, Delta}` + `DIMENSIONAL_WIRE_VERSION = 1`,
    `DimensionalPool` dirty-tracking, the §8.3 broadcast/snapshot cadence, and a
    thin **`DimensionalPoolMirror`** on `factory-client`'s `ClientServices`
    (registry stays **server-only — not replicated**; the embedder owns endpoint
    identity). `factory-host` exposes the **authoritative** pool to its
    shared-memory local client (no mirror). `predict_*` dropped (deferred). No
    core `SAVE_VERSION` / `PROTOCOL_VERSION` bump; #185 `BuildCompat` N/A
    (out-of-band ⇒ embedder owns the dimensional version check).
- **D4 — docs:** formalize the in-band/out-of-band taxonomy in
  `docs/claude/out-of-band-consumers.md`; add `factory-dimensional-storage` to the
  CLAUDE.md crate graph; distill enduring architecture out of this plan and prune
  it (per `docs/plans/README.md`).

## 10. References (audit, 2026-06-28)

- Litmus: `docs/claude/closed-core-boundary.md` §1.
- Out-of-band seam + apply-latency tiers (combat precedent):
  `docs/claude/out-of-band-consumers.md`; `crates/factory-server/tests/out_of_band_consumer.rs`.
- Addon framework N=1 reality: `crates/factory-composition/src/save.rs:109,196`;
  `crates/factory-composition/src/lib.rs:352` (tick is N-generic); #188 / #150 / #117 / #159.
- `UniverseOp` precedent (for the §3.2 alternative): `crates/factory-protocol/src/mutation.rs:641`;
  `docs/claude/universe-mutation-audit.md`.
- Storage ops + entity: `crates/factory-core/src/world/wire_ops.rs:253,297,383,384`;
  `crates/factory-core/src/logistics/storage.rs:84` (`slots`), `:743` (`can_accept`),
  `:681` (`set_slot`), `:830` (`push_stacks`).
- Existing filter levels: `crates/factory-core/src/logistics/buffer.rs:45`
  (`BufferFilter`, connection-level); per-slot filter is new; belt attach
  `crates/factory-core/src/logistics/buffer.rs:1200`.
- `Immediate` apply timing: `crates/factory-server/src/lib.rs:5231`.
- Client display layers: `docs/claude/overlay.md`; `docs/claude/client-facades.md`.
- Not-a-drone-network: `crates/factory-drone/src/network.rs:863`; fluid cousin
  `crates/factory-core/src/fluid/network.rs:99`.
