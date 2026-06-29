# Reconfiguration Lockout

Concurrent-actor gating around a **scheduled station-slot reconfiguration** — a slot
retype (`SetStationSlotItemType`) or mode change (`SetStationSlotMode`). Landed
across the #172 family and #174 around **one server-only lock structure**
(`SpatialSim.reconfig_locks`). Today **two** gates read or write it: the
`factory-core` op-gate (layer 1) and the `factory-server` player accept-gate
(layer 3). A third — the `factory-drone` drone-scheduler suppression gate
(layer 2, #172 P2-b) — was **removed in #200 P2b**; a mid-flight supplier retype
is now caught by the drone subsystem's withdraw-bounce backstop (the correctness
path) rather than suppressed ahead of time, so the store survives only to serve
the accept-gate (plus its own normal-apply prune). The layer numbering is kept
for continuity with the issue history.

**This doc is the authoritative cross-crate placement map.** The mechanism spans
`factory-core` ⊥ `factory-drone` ⊥ `factory-server` ⊥ `factory-protocol`, so a
refactor that moves code between crates must keep the [placement table](#cross-crate-placement-authoritative)
current (maintenance clause at the end). For the substrate-vs-consumer rationale
behind *why* a given piece lives where it does, see the litmus in
[closed-core-boundary.md](closed-core-boundary.md) and the spatial-state
classification in [spatial-boundary.md](spatial-boundary.md).

## Why a lockout exists

A slot retype invalidates assumptions a concurrent actor is mid-commit on. The
sharpest case (#170): a drone withdraws OLD cargo, the slot retypes, the drone
deposits the now-wrong item → a phantom. The general class (#172 §0): any actor —
drone **or** player — touching a unit while it reconfigures.

Today the **server is the sole serializer**: every mutation is scheduled with a
`min_apply_latency` lead and applied deterministically in handle order, so there is
no *determinism* race. The lockout is therefore two different things for the two
actors:

- **Correctness, for drones.** The #170 phantom is a real conservation bug. It was
  originally closed by the drone-scheduler lock (layer 2); **since #200 P2b** it is
  closed by the drone subsystem's **withdraw-bounce backstop** instead — a
  cross-item supplier withdraw bounces at apply, the addon sweeps the paired
  pending deposit (`WithdrawBounceSweep`), and no phantom can land. (See the #200
  cargo-resilience workstream.) The lock no longer gates drone routing.
- **Exclusivity policy, for players.** A conflicting player op otherwise resolves as
  a *defined, deterministic* `item_loss` (the retype rebuilds the slot's buffer
  filter at apply time; incompatible items land in `CommitResult::item_loss`). The
  accept-gate (layer 3) makes "a unit mid-reconfiguration is exclusive" a rule
  rather than letting the late op apply — it is **not** an `item_loss` eliminator
  (see [exclusivity semantics](#exclusivity-semantics)).

A *decentralized* decider (client-authoritative routing, #173) would turn the player
case into a real determinism race too; that needs the lock promoted to
hashed/replicated state (#173) plus a same-tick handle tiebreak (#175). Neither is
built — **everything here is server-side and server-only.**

## The three layers

### 1. Zero-lead op-gate (#172 P2-a) — `factory-core`

`commit_inner` (the universal commit choke point every batch funnels through)
carries an `ApplyContext`:

- **`Direct`** (every public/test/builder seam's default) — a batch containing
  `SetStationSlotItemType` / `SetStationSlotMode` is **rejected**
  (`MutationError::ReconfigRequiresScheduling`). Retypes MUST be scheduled, so they
  always get a lock + lead time.
- **`Scheduled`** (set only by the wire executor
  `factory_protocol::apply_wire_segment_batch`) — accepts retypes; they apply at
  `apply_at_tick`, after the lock has drained.

The raw setters `StationConfigArrays::set_slot_{item_type,mode}` are `pub(crate)`.
`ApplyContext` itself is `pub(crate)` (unnameable outside core). See **#177** for
the accepted forgeable residual on the remaining `Scheduled` seam (sealing it is
architecturally infeasible without relocating `apply_wire_segment_batch` into
`factory-drone`).

### 2. Drone-scheduler lock (#172 P2-b) — `factory-drone` — **REMOVED in #200 P2b**

The store itself lives here and **stays** (it backs the layer-3 accept-gate):

```rust
// SpatialSim — server-only, NOT serialized, NOT hashed (mirrors never hold one).
reconfig_locks: BTreeMap<(StationRef, StationSlotId, ScheduledMutationHandle), ReconfigLock>
struct ReconfigLock { apply_at_tick: Ticks }
```

**What was removed (#200 P2b):** the drone scheduler's supplier-suppression gate.
It used to skip a **supplier** slot whose lock was open in the pickup horizon
`[A − D, A]` (read via `ReconfigLockSnapshot::is_supplier_locked` over the frozen
per-tick `SchedulerJob`). Under distance-based pickup (#200 P2c) the withdraw can
fire at the far supplier's arrival rather than a fixed `enqueue + D`, so the
`[A − D, A]` horizon no longer bounds it — the gate would **under-block**. The
**withdraw-bounce backstop** is the correctness path instead: a cross-item
supplier withdraw bounces at apply, the addon sweeps the paired pending deposit
on both peers (`WithdrawBounceSweep`), and no phantom lands — timing-independent,
distance-proof. `ReconfigLockSnapshot` / `is_supplier_locked` /
`snapshot_active_locks` / the `SchedulerJob` lock-snapshot / the `network.rs`
`fulfill_demand` gate are all gone.

**What stays:** the `reconfig_locks` store, `install_reconfig_lock` /
`remove_reconfig_locks_for_handle` / `reconfig_lock_count`, the station-removal
scrub (ABA defense), and the **normal-apply lazy-prune** (relocated to
`SpatialSim::prune_closed_reconfig_locks`, still run every tick at the `pre_core`
hand-off) — all now in service of the layer-3 accept-gate only.

Install (`install_reconfig_locks_for_batch`, `factory-server`) still happens at
schedule-accept on **both** schedule paths (server- and client-origin); cleanup is
lazy-prune (normal apply), immediate on cancel/disconnect/apply-fail, and
all-locks-for-station on station removal (the ABA defense).

The `min_apply_latency_floor = drone_pipeline_delay + 2` is **kept by choice** as a
conservative generic scheduled-op lead (it no longer serves this lock); relaxing it
toward `1` is deferred to **#201**.

### 3. Player-mutation accept-gate (#174) — `factory-server` + `factory-drone`

When the server accepts a client mutation (`handle_client_mutation_impl`), it
**flags** each op that **conflicts** with an open reconfig lock on the targeted
unit. The batch is **still scheduled** — the flagged ops ride the wire on
`SegmentMutationScheduled.reconfig_rejected: Vec<(op_index, retry_after_tick)>`,
are **skipped at apply** (best-effort), and surface as per-op
`AppliedSegmentMutation::operation_failures`; the rest of the batch applies. It
reads the server-only `reconfig_locks` via a new spatial predicate
(`SpatialSim::station_slot_reconfig_pending`); the conflict matrix (a `SegmentOp`
classification) lives in `factory-server`, extending the existing
`install_reconfig_locks_for_batch` op-classification pattern.

**Best-effort, per-op (not whole-batch).** The apply path is inherently
best-effort — there is no all-or-nothing rollback; `AppliedSegmentMutation`
reports per-op `operation_failures` (see `factory-protocol/src/mutation.rs`'s
"no all-or-nothing" contract). #174 rides that channel: only the conflicting
ops are skipped, the survivors apply. The skip-set is the server's **accept-time**
decision (the reconfig lock is server-only and gone by apply), so it is carried
on the wire (`reconfig_rejected`) and every peer skips the **same** ops — the
determinism contract for the shared executor
`factory_protocol::apply_wire_segment_batch`. A retype the accept-gate flags
installs **no** lock (it won't apply). Best-effort is the shipped (and only)
default, matching the codebase's best-effort apply (#174 decision). A whole-batch
*atomic* reject-at-accept mode was considered and **declined** (#181): the apply
layer has no all-or-nothing rollback (see `factory-protocol/src/mutation.rs`'s
"no all-or-nothing" contract), and the originating use case — preview /
"will this batch fail?" highlighting — is a client-side concern, served by the
read-only pre-submit validators (`Universe::validate_wire_ops` /
`collect_wire_validation_failures`; see the "Speculative / pre-submit validation"
section of `docs/claude/api-guide.md`). The client validation is a *prediction*
(stale refs / cross-world / pending-bounds / structural double-moves), not a
guarantee — it cannot see the server-only reconfig lock, so it will not flag a
reconfiguration conflict until #173 replicates the lock.

**Conflict matrix** (op targeting a unit with an open reconfig lock → flagged + skipped):

| `SegmentOp` | Conflicts | Granularity |
|---|---|---|
| `SetStationSlotItemType` | yes | slot — same `(station, slot)` (config) |
| `SetStationSlotMode` | yes | slot (config) |
| `StationSlotAddItems` | yes | slot (content) — *the issue's "insert while retooling" case* |
| `StationSlotRemoveItems` | yes | slot (content) |
| `SetStationSlotLimitConfigId` | yes | station — any locked slot on the station |
| `RemoveStation` | **no** | terminal; #172 cleans up the lock on removal anyway |
| `AddStation` + all storage / factory / belt / fluid / router ops | no | different entity |

**Window.** A lock is "in progress" for the accept-gate while `apply_at_tick >
current_tick` (scheduled, not yet applied). (This was **distinct** from the
now-removed drone gate's `[A − D, A]` pickup horizon — a narrower, earlier
window.) Once the reconfig applies (and the normal-apply prune drops the lock),
the unit is free again.

#### Exclusivity semantics

The gate catches **reconfig-then-op**: a conflicting op accepted *after* the reconfig
is flagged + skipped at apply (reported as `operation_failures`) until the reconfig
applies. It does **not** retroactively stop an op accepted *before* the reconfig from
applying first — that **op-then-reconfig** interleaving still yields the existing
deterministic `item_loss` (unchanged baseline; the op was already accepted and
scheduled before the lock existed). #174 is "a unit mid-reconfiguration is exclusive,"
not "all `item_loss` is prevented." Fully closing op-then-reconfig would require gating
the *reconfig*'s acceptance against pending non-reconfig ops too — deliberately out of
scope.

**Replica-safety / determinism.** The surviving ops DO enter replicated sim, so peers
must skip the **same** flagged ops — which is why the skip-set (`reconfig_rejected`)
rides the wire rather than being re-derived (the lock is server-only and gone by apply).
The flag *winner* is server-arrival-ordered; a future *decentralized* accept-gate would
need the hashed lock (#173) + the same-tick handle tiebreak (#175).

## Cross-crate placement (authoritative)

| Concern | Crate | Symbol |
|---|---|---|
| op-gate (`Direct` rejects retype) | `factory-core` | `commit_inner` + `ApplyContext` (`pub(crate)`) |
| raw slot setters (gated `pub(crate)`) | `factory-core` | `StationConfigArrays::set_slot_{item_type,mode}` |
| reconfig lock **state** | `factory-drone` | `SpatialSim.reconfig_locks` (server-only, non-serialized) |
| normal-apply prune (store hygiene) | `factory-drone` | `SpatialSim::prune_closed_reconfig_locks` (every-tick hand-off) |
| ~~drone-scheduler reader (`[A−D, A]`)~~ | — | **removed #200 P2b** (was `ReconfigLockSnapshot::is_supplier_locked`; backstop replaces it) |
| **accept-gate reader** (`apply_at_tick > now`) | `factory-drone` | `SpatialSim::station_slot_reconfig_pending` (#174) |
| lock **install** + cleanup | `factory-server` | `install_reconfig_locks_for_batch`, cancel/disconnect/removal hooks |
| **accept-gate decision + conflict matrix** | `factory-server` | `reconfig_conflict_in_batch` + `handle_client_mutation_impl` (#174) |
| skip-set wire field (rides to apply) | `factory-protocol` | `SegmentMutationScheduled.reconfig_rejected: Vec<(op_index, retry)>` (#174) |
| apply-time skip + per-op failure | `factory-protocol` | `apply_wire_segment_batch` (`is_dropped` + `operation_failures`) (#174) |

Rule of thumb: **state and its readers live in `factory-drone`** (the lock is
scheduler-only consumer state per the closed-core litmus); **`SegmentOp`
classification and the accept/reject decision live in `factory-server`** (it already
classifies ops to decide what to lock); the **op-gate is pure `factory-core`** (no
spatial dependency).

## Forward-compat (designed, not built)

- **#173** — inter/intra-world routing split (client-authoritative): promotes the
  lock from server-only to **hashed/replicated** `SegmentSpatialState` so each
  client scheduler reads the identical window. The lockout *algorithm* is unchanged;
  the authority transfer is the work.
- **#174 decentralized accept-gate** — the accept-gate generalizes to a replicated
  decision once #173 + #175 land (this doc covers only the server-side gate).
- **#175** — deterministic same-tick `ScheduledMutationHandle` tiebreak across the
  four order-sensitive mutation families (no-op under ordered transports; required
  for unordered transports / a decentralized accept-gate).
- **#176** — eager *visual* apply for reconfig UX (render overlay; no sim/wire
  change).

## Maintenance clause

This table and the layer descriptions are the source of truth for **where** the
reconfiguration-lockout pieces live and **why**. If a refactor moves any symbol
between crates, update the [placement table](#cross-crate-placement-authoritative)
in the same change — and if the substrate/consumer split itself shifts, reconcile
the litmus in [closed-core-boundary.md](closed-core-boundary.md) /
[spatial-boundary.md](spatial-boundary.md). Cross-check on any change to
`ApplyContext`, `reconfig_locks`, `prune_closed_reconfig_locks`,
`install_reconfig_locks_for_batch`, or `handle_client_mutation_impl`.
