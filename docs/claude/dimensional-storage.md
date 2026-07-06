# Dimensional storage — universe-wide shared item pool

A player-facing, **universe-wide shared item repository**: a cross-world pool
that players and in-sim machines deposit into and withdraw from, augmenting
normal logistics with a global stash. Built as the **first lib-resident out-of-band addon** — it runs *beside* the core tick
and writes through the public mutation API, **not** as an in-band
`composition::Addon`. Lives in the `factory-dimensional-storage` crate, layered
strictly on top of the closed core.

> **Section numbering** matches the design sections the crate's doc-comments cite
> (`§3.x` data model, `§4.1` settle-at-apply, `§5` replication/persistence/mirror,
> `§6` determinism) — keep them aligned when editing.

Companion docs: [out-of-band-consumers.md](out-of-band-consumers.md) (the
out-of-band seam + the in-band/out-of-band taxonomy this is the first lib-resident
example of), [closed-core-boundary.md](closed-core-boundary.md) (the substrate
litmus that keeps the pool out of core), [storage-strategies.md](storage-strategies.md)
(the per-slot `SlotFilter` the endpoints use).

## 1. Why it is not in `factory-core`

Closed-core litmus ([closed-core-boundary.md](closed-core-boundary.md) §1): state
belongs in core iff core's per-tick sim reads it to decide what to do, *or*
extracting it would grow the seam vocabulary. The sim reads only the **local
endpoint machines** (segment-local storages); it never reads the global pool
inline, and item movement reuses the existing deposit/withdraw ops (the seam does
not grow). **⇒ consumer-domain, not core.** The single core change in the whole
workstream is the generic per-slot `SlotFilter` (§3.3) — useful far beyond
dimensional storage.

## 2. Crate layout

`factory-dimensional-storage` (deps: `factory-types`, `factory-core`, `rkyv`,
`flate2` — **no** `factory-composition` / `factory-drone` edge; it is not an
in-band addon):

| Module | Owns |
|---|---|
| `pool` | `DimensionalPool` — the per-item bucket ledger: balances, soft caps, tentative withdraw reservations, and the advisory-broadcast dirty sets |
| `reconcile` | the per-tick `plan` / `settle` (the out-of-band write path; settle-at-apply) |
| `save` | `to_save_bytes` / `from_save_bytes` — the server-only **parallel** save artifact (§5.3) |
| `wire` | the **folded** advisory wire: `DimensionalMessage::{Snapshot, Delta}` + encode/decode (§5.1) |
| `mirror` | `DimensionalPoolMirror` — the thin client-side `{buckets, caps}` view (§5.2) |

The server type `DimensionalStorage` (pool + endpoint registry + the
pending-settle handle map) is owned by `factory-server::ServerSubsystem` and
driven once per tick by the in-tick bridge (§4.4). The client type
`DimensionalPoolMirror` is owned by `factory-client::ClientServices`. A
default-constructed `DimensionalStorage` with no registered endpoints is inert —
the reconcile is a no-op — so composing it into a server that doesn't use
dimensional storage costs nothing.

## 3. Data model

### 3.1 The pool ledger (`DimensionalPool`)

```
buckets:       BTreeMap<ItemType, u64>   // committed balance per item, lazy-allocated on first credit
caps:          BTreeMap<ItemType, u64>   // per-item soft cap (tech-upgradable); absent ⇒ unlimited
reservations:  BTreeMap<ItemType, u64>   // outstanding tentative withdraw reservations
dirty_buckets / dirty_caps: BTreeSet<ItemType>   // changed-since-last-broadcast (advisory; §5.1)
```

`BTreeMap` (deterministic iteration), keyed by the bare `u16` `ItemType` — **not**
`DenseMap` (a dense u16 map would be 64K-wide and sparse). Buckets are unbounded
over the item space (no "dimensional slots" mechanic). The ledger is
**server-authoritative advisory** state: it rides no lockstep wire (§6).

Invariant: `available(item) = balance − reserved ≥ 0`. A reservation is only ever
taken against `available` and released in full at settle, so `available` never
underflows.

### 3.2 Caps — crate-owned advisory, *not* a `UniverseOp`

Caps are runtime-mutable (tech unlocks raise them) but only gate the **server's**
reconcile + the player-deposit path; clients never enforce caps (they never run
reconcile). So caps need no lockstep universe-mutation lifecycle: they live in
`DimensionalPool.caps`, raised via `DimensionalStorage::set_cap` (the embedder's
tech-tree logic calls it), replicated to clients as advisory UI data (§5.1), and
persisted with the ledger (§5.3). This keeps the closed core free of a dimensional
concept (no `dimensional_caps` on core `Universe`, no `UniverseOp` variant).

### 3.3 Endpoints (pushers & pullers)

An endpoint = a **capacity-1 core `Storage`** locked to one item type via the
per-slot `SlotFilter::Typed(T)` (`storage-strategies.md` — the one core change),
plus a registry entry:

- A **pusher** — belts feed it; the reconcile withdraws from it (`StoragePull`) →
  credits bucket `T`.
- A **puller** — the reconcile fills it from bucket `T` (`StoragePushStacks`);
  belts draw out of it.

The registry (`storage_id → {item, role, generation}`) is dimensional-specific
state in the crate. It is **server-only**: the reconcile reads it and it is
*persisted* (§5.3), but it is **not replicated**. The embedder owns endpoint
identity client-side — it placed the machine, so it already knows which storage
refs are dimensional endpoints and joins that against the replicated
`{buckets, caps}` for rendering. The per-slot filter still gives clients the
item-lock for free (core storage state); a locked chest and a dimensional
endpoint are identical at the slot level, and the lib does not disambiguate them
on the wire.

**Slot-reuse ABA defense.** `register_endpoint` stamps the storage's current
`generation` (from `Universe::storage_generation`). Each tick `plan()` validates
the **live** generation against the stamp; on a mismatch — the storage was
removed (gone), or its `StorageId` slot was reused by a new storage, since
registration — it **drops the stale registration and skips** rather than
operating on the reused slot's new occupant. The embedder still owns identity and
should unregister on removal, but this closes the ABA window for an embedder that
doesn't (and bounds the registry against stale-entry accumulation), consistent
with the codebase's generation-gate culture. A wrong stamp simply makes the
endpoint inert — fail-safe.

## 4. Mechanism — the per-tick reconcile (server only)

Each tick, on the post-`run()` snapshot, in deterministic `StorageRef` order:

1. **Pushers (deposit):** for each pusher whose bucket is under cap
   (`balance < cap`, snapshot-admitted — soft cap), schedule a best-effort
   `SegmentOp::StoragePull` of up to one stack. **Credit the bucket at apply,
   from the `OpResult`'s actual pulled amount — never at schedule** (§4.1).
   *Soft cap:* admission is snapshot-tested, so multiple pushers for `T` may each
   pass and overshoot; overshoot is bounded by (active pushers × chunk) and a
   deposit never fails on "almost full".
2. **Pullers (withdraw):** for each puller with free space and available balance,
   **tentatively reserve** `r = min(headroom, available, one stack)` of the
   bucket (§4.2) and schedule a best-effort `SegmentOp::StoragePushStacks` of `r`.
   **Settle at apply** (§4.1): the `OpResult`'s `leftover` (what didn't fit) is
   released back; the committed debit is `r − leftover`.
3. **Player intents (§4.3):** the embedder validates the player's hand, then calls
   `DimensionalStorage::{deposit, withdraw}`. **No segment op, no sim involvement.**

Asymmetry: deposits are soft (snapshot-admitted, overshoot ok); withdraws are
hard-floored at zero, so only withdraws need ordered resolution under contention.

Item movement uses the **`Immediate`-lane** `StoragePull` / `StoragePushStacks`
ops — the out-of-band consumer seam ([out-of-band-consumers.md](out-of-band-consumers.md)
§3.1; both ops are vetted `Immediate`). Chunk = the endpoint's single-stack
capacity; cadence = every tick (tunable; the overshoot budget ties to it).

### 4.1 Settle-at-apply (the determinism-critical contract)

The ledger only ever reflects **committed (applied)** item movement — it is
mutated from the apply-time `OpResult`, **never** from schedule-time intent.
Because `StoragePull` / `StoragePushStacks` are best-effort and apply at `T+1`,
crediting/debiting at schedule (`T`) would diverge from the storage whenever an
op under-applies, is skipped, or a save lands in the `T→T+1` window — duplicating
or losing items. Settling at apply removes the gap:

- **Deposit:** no ledger change until the `StoragePull` applies; the credit equals
  the actual pulled amount.
- **Withdraw:** the only in-flight ledger state is the **tentative reservation**
  (§4.2), settled at apply (`debit = r − leftover`; release the rest).

**Settlement is total.** Every reservation resolves exactly once — settled against
its `OpResult` at apply, or, if the op fails / is skipped / yields no result,
fully released. No reservation dangles; no `OpResult` is applied twice. (This was
the design-review BLOCKING fix — the ledger was originally credited at schedule.)

### 4.2 Withdraw reservations

A puller's `reserve(item, r)` decrements the bucket's *available* balance (not the
committed balance) so a later puller — or a player withdraw — in the **same** pass
can't re-spend it; `reserve` clamps `r` to `available` so two pullers can't
double-spend. The reservation is the only in-flight ledger state for a withdraw; it
settles to a committed debit of `r − leftover` at apply (§4.1) or is released in
full if the op never applies / is dropped (§5.3 orphan reconcile). Reservations are
**server-only** and never ride the wire.

### 4.3 Player intents

`deposit(item, qty)` is clamped to the cap headroom; `withdraw(item, qty)` to the
**available** balance (so it can't re-spend a pending puller's reservation). Both
return the accepted amount so the embedder can settle the player's hand — a pure
ledger move (hand↔pool), with **no** segment op and no sim involvement (the
library never models player inventory). Only the advisory broadcast (§5.1) follows.

### 4.4 The in-tick server bridge

`run_dimensional_bridge(universe, server, spatial, &applied)` runs inside
`factory-server::execute_tick_impl`, after the construction bridge, mirroring its
shape:

1. **Settle** every reconcile op that applied this tick — by handle, against the
   authoritative `applied: &[AppliedSegmentMutation]` built in `execute_tick_impl`
   (client-independent; a per-client `SendTick` would miss results with no client
   subscribed).
2. **Broadcast** the advisory `{buckets, caps}` delta on the
   `DIMENSIONAL_BROADCAST_INTERVAL` cadence (§5.1).
3. **Plan + schedule** next tick's `Immediate` item moves **server-origin** (so
   they ride the segment `Immediate` lane and broadcast to all clients), recording
   each `handle → intent` for next tick's settle; a scheduling failure releases the
   intent so a withdraw reservation never leaks.

`DimensionalStorage` lives on `ServerSubsystem` (not `ServerView` — that would
ripple to `factory-host`, which builds a bare `ServerSubsystem`). The crate stays
`factory-core` + `factory-types` only: `settle` takes `&OpResult` and does the
count extraction itself; the bridge round-trips an opaque `ReconcileIntent`.

## 5. Replication, persistence & the client mirror

The pool aggregates (`{buckets, caps}`) are the **only** thing replicated; nothing
rides the lockstep wire. The endpoint *storages* are core sim state already
replicated + cached on every client — the mirror core applies the same lockstep
segment mutations, **including the reconcile's own server-origin
`StoragePull` / `StoragePushStacks`** — so the client already has endpoint
contents, fullness, and the per-slot item-lock for free. The advisory layer carries
only the global aggregates that live nowhere else: **player deposit/withdraw and
cap changes can't be derived client-side** from the replicated segment ops.

### 5.1 The folded advisory wire

**No `-protocol` crate** (decided): the messages fold into the main crate (which
gains `rkyv` for the save regardless). The wire is opaque to `factory-server` /
`factory-protocol` — carried as a `Vec<u8>` payload on two `ServerOutput`
variants the embedder routes:

- `BroadcastDimensional { recipients, payload }` — a `DimensionalMessage::Delta`
  of the **changed** `{buckets, caps}` since the last flush, broadcast to **every**
  connected client (the pool is universe-scoped → no per-world filter). Flushed by
  the bridge every `DIMENSIONAL_BROADCAST_INTERVAL = 10` ticks (= the drone
  `CAPACITY_BROADCAST_INTERVAL`, ~0.3 s) when the dirty set is non-empty. Bucket
  values are **absolute**, so re-delivery is idempotent on the mirror. The
  advisory channel is assumed **ordered + reliable** (it rides the tick
  transport); a dropped or reordered delta is not self-healing (it leaves a stale
  value until that item next changes or a full resync), but that does not arise on
  the lockstep tick wire. Equivalently, the embedder may route this family on its
  **own parallel ordered stream** — it needs ordering only relative to itself,
  never relative to the lockstep stream (see
  [`networking.md`](networking.md) §Transport contract).
- `SendDimensional { client, payload }` — a `DimensionalMessage::Snapshot` of the
  **full** `{buckets, caps}`, emitted per-client immediately after
  `SendUniverseContext` at welcome / full-resync (universe-tier; subscribe-driven
  resync skips it). The registry is **not** on the wire (§3.3).

**Dirty-tracking:** `DimensionalPool` keeps separate `dirty_buckets` /
`dirty_caps` sets (so a bucket-only change doesn't drag a `None` cap entry along).
`credit` / `debit` mark buckets; `set_cap` / `clear_cap` mark caps (only on a real
change). Reservations **never** mark dirty — they are server-only and never
replicated. The bridge drains the sets on the interval; the dirty sets are
transient (not serialized) — a reconnecting client gets a full snapshot.

Wire framing: a little-endian `DIMENSIONAL_WIRE_VERSION` (`u16`) prefix, then the
rkyv-encoded `DimensionalMessage` (re-aligned into an `AlignedVec<16>` on decode,
like `factory_addon_types::decode_addon_frame`). No gzip (tiny payloads), no magic
(the embedder routes them).

### 5.2 The client mirror

`DimensionalPoolMirror` is a thin `{buckets, caps}` + `balance` / `cap` /
iteration read view, fed by `apply_advisory(&[u8])` (Snapshot → REPLACE; Delta →
merge). It is deliberately **not** the server `DimensionalStorage` and **not** an
`is_client_mirror` flag — the client never reconciles, reserves, or holds a
registry. It lives on `ClientServices` (the render-readable cache bag — so the
concurrent `RwLock<ClientServices>` already covers it, with no `into_parts` /
`from_parts` ripple); `NetworkedClient::{dimensional, apply_dimensional_advisory}`
delegate to it. The embedder joins its own machine → item mapping against the
mirror's balances for the UI.

**Listen-host symmetry:** a listen-host shares one universe, so its local client
reads the **authoritative** pool directly (`ListenHost::dimensional()`), not a
replicated mirror. The advisory broadcast / snapshot are boundary-invisible in
`translate_server_outputs`. (Remote clients of a listen-host receive them via the
raw `ServerOutput` stream the embedder forwards.)

### 5.3 Persistence — a parallel save artifact

`DimensionalStorage::to_save_bytes` / `from_save_bytes` serialize the server state
(committed buckets + caps + endpoint registry + outstanding withdraw reservations)
with their own framing — an 8-byte `FLIBDIMS` magic, a little-endian
`DIMENSIONAL_SAVE_VERSION`, then gzip-rkyv (mirrors `factory-composition::save`).
This is a **parallel artifact** the embedder persists *alongside* the core save
(`SpatialSim::to_save_bytes`), **not** part of the core `SaveBlob` — the advisory
pool has no place in core's `UniverseSnapshot`. `factory-server` restores it via
`DedicatedServer::restore_dimensional(bytes)`. The registry is saved here even
though it is never replicated ("server-only" ≠ "not persisted").

**Orphan reconcile on restore (the conservation guarantee).** A from-disk restore
*always* releases every saved withdraw reservation. Pending scheduled mutations are
**not** in any save blob, so the `StoragePushStacks` that would settle a saved
reservation never survives a disk save — each saved reservation is an orphan.
`from_save_bytes` releases them all in full: the items stay in the pool (the puller
never received them), so total item count (storages + pool) is conserved across a
save dropped in the `T→T+1` window. (Persisting the server pending-queue to
*complete* in-flight transfers across a disk save is an optional refinement — not
required for conservation.)

## 6. Determinism

| State | Tier | On lockstep wire? | Persisted by |
|---|---|---|---|
| Endpoint storages (incl. per-slot filters) | core, segment-local | yes (`World::state_hash`) | core save |
| Per-tick deposit/withdraw deltas | `Immediate` ops | yes (server-origin; all clients apply identically) | n/a (transient; ledger settles against their `OpResult`) |
| Pool ledger + caps + registry + reservations | the crate, advisory | **no** (server-authoritative; clients don't simulate it) | the parallel artifact (§5.3) |

Dimensional storage adds **zero** new lockstep-critical state; the closed core
gains only the generic per-slot `SlotFilter`. Clients never run the reconcile —
they apply the server's broadcast `Immediate` deltas to their lockstep-identical
endpoint storages (both apply at `current + IMMEDIATE_APPLY_LATENCY = 1` before the
next wave). Soft-cap overshoot is computed once by the single server authority — no
cross-peer divergence. The ledger settles only against applied `OpResult`s, so it
never diverges from the storages the deltas mutate.

`DIMENSIONAL_SAVE_VERSION` and `DIMENSIONAL_WIRE_VERSION` are crate-local and
**independent** of the core `SAVE_VERSION` / `factory_protocol::PROTOCOL_VERSION`
(separate artifacts; the advisory messages are opaque crate-encoded payloads, not
`factory-protocol` types). The out-of-band subsystem is not an in-band `AddonTag`
participant, so the `BuildCompat` handshake does not apply — the embedder owns
the dimensional version check.

## Maintenance

Keep §5's wire/save shapes in sync with the code: the `DimensionalMessage`
variants + `encode` / `decode`, `DIMENSIONAL_WIRE_VERSION`,
`DIMENSIONAL_BROADCAST_INTERVAL`, the `ServerOutput::{BroadcastDimensional,
SendDimensional}` emit sites (the bridge + the welcome / full-resync path), and
`DIMENSIONAL_SAVE_VERSION` + the `{buckets, caps, registry, reservations}` save
set. The §-numbering here matches the crate doc-comments' design refs (`§3.x`,
`§4.1`, `§5`, `§6`) — keep them aligned. If the ledger ever gains lockstep-critical
state, §6's "zero lockstep-critical state" claim and the off-wire decision must be
revisited. The settle-at-apply contract (§4.1) is the determinism invariant — never
credit/debit at schedule. The in-band / out-of-band taxonomy this subsystem
instantiates lives in [out-of-band-consumers.md](out-of-band-consumers.md); keep
the two consistent.
