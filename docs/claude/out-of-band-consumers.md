# Out-of-band substrate consumers + per-op apply-latency tiers

**Authoritative for** the seam an out-of-band subsystem (e.g. a combat layer) uses to consume factory resources, and the two-lane apply-latency model that lets best-effort consumption apply fast while reconfiguration keeps its lead time. Landed under [#186](https://github.com/richkcho/factory-lib/issues/186) (under the #150 addon umbrella). Companion to [closed-core-boundary.md](closed-core-boundary.md) (the substrate seam vocabulary) and [reconfiguration-lockout.md](reconfiguration-lockout.md) (the #172/#174 lead-time floor this splits).

## 1. What an out-of-band consumer is

Two ways a subsystem composes on top of `factory-core`:

- **In-band addon** — a sub-tick `factory_spatial::composition::Addon` (e.g. `SpatialSim`, the drone subsystem) the `CompositionDriver` runs *inside* each core tick (`pre_core` → core wave → `post_core`). Core-tick-paced; its wire rides factory-lib's per-tick fan-out. See [spatial-boundary.md](spatial-boundary.md).
- **Out-of-band consumer** — a subsystem that runs **beside** the core loop at its *own* cadence, bridged by the embedder. It is **not** an `Addon` and is never inside `CompositionDriver`. Each core tick it reads a snapshot of factory state, decides, and feeds effects back through the **public mutation API**. Its own private state + wire are the embedder's concern; factory-lib emits nothing for it.

The motivating consumer is **combat** (a downstream, closed-source layer). Combat is out-of-band *by force*: it ticks at 2× the core rate (64 vs 32 TPS), so its sub-tick messages have no factory-lib tick to ride. Its entire factory coupling is tiny and binary-bridged: **two reads + two writes**, with the game binary translating between combat's opaque `building_id`s and factory IDs. It needs **none** of the in-band addon framework (typed `AddonWire` / `compose_addons!` / the multi-cursor journal / `SegmentAddonView` / `AddonCtx`) — that framework is deferred with no consumer.

## 2. The consumer contract

> An out-of-band consumer runs beside the core loop. Each core tick it reads a **consistent snapshot** (captured at the post-`run()` boundary) of the substrate state it needs, decides, and feeds its effects back as **`Immediate`-lane mutation batches** through the same replicated, deterministic, generation-gated ingress players use. It never runs inside `CompositionDriver` and registers no in-band wire facet.

**Read half — already served by the observation API.** The embedder projects existing core reads into its per-tick snapshot. For a combat turret (modelled as a *storage container* = ammo magazine + a *station energy buffer* = battery):

| Consumer needs | Core read |
|---|---|
| ammo available | `Universe::storage_item_count(StorageRef)` |
| battery charge | `Universe::station_energy_level(StationRef)` |
| power-network satisfaction | `Segment::factory_satisfaction(FactoryId)` |

**Write half — the mutation API, not the effect seam.** Consumption rides `SegmentMutationBatch` → `schedule_server_mutation` (server-origin) or the client-mutation path — the *same* scheduled → broadcast → generation-gated apply pipeline player mutations use, so it replicates to all peers deterministically. The addon-internal substrate effect seam (`CoreEffect::Port*`, [closed-core-boundary.md](closed-core-boundary.md)) is **not** the embedder ingress: it is station-slot-only, reservation-coupled, and replicated through the spatial addon's own wire.

| Consumption | Op | Notes |
|---|---|---|
| spend 1 ammo | `SegmentOp::StoragePull` | best-effort pull from a storage container |
| drain N energy | `SegmentOp::WithdrawEnergy` | **debits only *unreserved* energy** (`StationPowerBuffers::withdraw_unreserved`, `min(qty, buffer_level − reserved_energy)`) — the energy analog of `remove_unreserved_items`. Preserves `reserved_energy ≤ energy_buffers`, so a drone flight's reserved energy is never drained out from under it. |

Item consumption needs no new op (`StoragePull`/`StorageTakeSlot`/`StationSlotRemoveItems` already remove items from storage and station slots). The one genuinely new op is `WithdrawEnergy` — the missing symmetric energy debit.

## 3. Per-op apply-latency tiers

A scheduled mutation's apply latency is **not** one global number. The single `min_apply_latency` floor bundles **four guarantees**, and an op pays only for the ones it needs:

| | Guarantee | Needed iff… | Cost |
|---|---|---|---|
| G1 | **lockstep delivery** — apply at a common future tick every peer has first | *every* replicated mutation | irreducible (`IMMEDIATE_APPLY_LATENCY = 1`) |
| G2 | **cancel window** `[accepted, apply−1]` | the op may be cancelled post-accept | ≥ cancel-delivery |
| G3 | **reconfig drain horizon** (#172) — in-flight effects settle before retype/remove | the op *invalidates* in-flight effects | `drone_pipeline_delay + 1` |
| G4 | **reservation/exclusivity** | the op is transactional (drone flights) | ≥ settle window |

Two lanes, picked per **atomic batch** (`factory_server::segment_batch_floor`):

- **`Immediate`** (`LatencyClass::Immediate`, `factory_core::world::SegmentOp::latency_class`) — needs none of G2/G3/G4, so it applies at `IMMEDIATE_APPLY_LATENCY = 1`. This is the *pre-#172* lockstep-proven floor: the #172 raise to `drone_pipeline_delay + 2` was **purely** reconfiguration-drain safety, which best-effort consumption needs none of.
- **`Scheduled`** — anything that can cancel, invalidate in-flight effects, or reserve. Keeps the reconfiguration floor (`ServerSubsystem::min_apply_latency`, ≥ `drone_pipeline_delay + 2`). A batch is `Immediate` **iff non-empty and every op is `Immediate`** (one `Scheduled` op pulls the whole atomic batch onto the floor).

Only the **segment** tier is split; world / universe / spatial tiers keep the single floor.

### 3.1 Classification checklist (the rule for new ops / tiers)

An op is `Immediate` iff **all** hold (conservative default `Scheduled`):

1. **not cancellable** after accept,
2. **does not invalidate in-flight effects** (no retype/remove/restructure),
3. **reserves nothing** exclusively,
4. **best-effort / infallible-at-apply** — a clamped adjustment; bounded over/under-application is acceptable,
5. **participates in no schedule-order = apply-order guard** (§3.2).

The vetted `Immediate` set is deliberately narrow: **`WithdrawEnergy` + `StoragePull`**. Neither targets a station-slot item *type*, so neither can race a slot retype, and both are absent from the #174 conflict matrix. Adding an op means re-running this checklist. A *new* tier means identifying a guarantee neither lane provides and justifying its floor from that guarantee.

### 3.2 Why a second fixed lane is lockstep-safe

The two safety properties, both already in the tree:

- **#119 station-generation gate** defends an `Immediate` consumption racing a `Scheduled` removal/reuse of its target (skip on generation mismatch). Its limit: it catches tombstone/reuse, **not** a slot *retype* — which is why the `Immediate` set excludes station-slot item ops, and why `Immediate` ops still pass the per-op #174 conflict gate (the lane changes only `apply_at_tick`, never the conflict check).
- **schedule-order = apply-order** is preserved because `min_apply_latency` stays *immutable per lane*: the only guard relying on it (`UpdateResearchBlocked`'s single-slot `pending_research_bitmap_target`) is **universe-tier** — untouched by the segment split — and the segment tier has no equivalent global cross-family order guard. `Immediate` ops are best-effort/clamped/reserve-free and allocate no cross-batch handles, so cross-lane reorder can't corrupt. The second lane is a *fixed* lane, not a variable/RTT floor (that deeper redesign stays deferred).

## 4. The proof (test mock)

`crates/factory-server/tests/out_of_band_consumer.rs` is a **test-only** combat-turret-shaped consumer (there is no shipped `ConstructionSubsystem`). A `MockTurret` runs beside a `DedicatedServer` loop, reads ammo + energy, and fires an `Immediate` `{StoragePull, WithdrawEnergy}` batch via `schedule_server_mutation`. It proves: (a) the read→decide→writeback loop drives deterministic decrement (exact shot/ammo/energy deltas, stops at its limiter); (b) the `Immediate` batch applies at `current + 1` while a `Scheduled` batch applies at `current + effective_floor` (a real split); (c) byte-identical `state_hash` across sequential vs 4-thread parallel runs. The #119-racing-removal case is covered by the existing #119 station-slot ABA tests.

## Maintenance

Keep §2's read/write tables and §3.1's vetted `Immediate` set in sync with the code: the readers (`storage_item_count` / `station_energy_level` / `factory_satisfaction`), `SegmentOp::latency_class` (the `Immediate` arm), `segment_batch_floor`, and `IMMEDIATE_APPLY_LATENCY`. If the `Immediate` set grows, the new op must pass §3.1's checklist and the reasoning recorded. If combat (or another out-of-band consumer) lands a second read/write, add it to §2. The in-band addon framework remains deferred until a real *in-band* second addon exists — if one appears, that is a separate seam (see [spatial-boundary.md](spatial-boundary.md)), not this one.
