# Out-of-band substrate consumers + per-op apply-latency tiers

**Authoritative for** the **in-band / out-of-band addon taxonomy** (§1), the seam an out-of-band subsystem uses to consume factory resources, and the two-lane apply-latency model that lets best-effort consumption apply fast while reconfiguration keeps its lead time. Landed under [#186](https://github.com/richkcho/factory-lib/issues/186) (combat seam) and [#198](https://github.com/richkcho/factory-lib/issues/198) (dimensional storage — the first lib-resident out-of-band addon), under the #150 addon umbrella. Companion to [closed-core-boundary.md](closed-core-boundary.md) (the substrate seam vocabulary), [reconfiguration-lockout.md](reconfiguration-lockout.md) (the #172/#174 lead-time floor this splits), and [dimensional-storage.md](dimensional-storage.md) (the dimensional subsystem this taxonomy's first lib-resident example).

## 1. The in-band / out-of-band addon taxonomy

A subsystem composes on top of `factory-core` in one of two ways. The axis is
**how it touches the sim**, not its cadence:

- **In-band addon** — a sub-tick `factory_drone::composition::Addon` (e.g. `SpatialSim`, the drone subsystem) the `CompositionDriver` runs *inside* each core tick (`pre_core` → core wave → `post_core`). Core-tick-paced; writes via the core effect seam (`CoreEffect::Port*`, addon-internal); its wire rides factory-lib's per-tick fan-out. See [spatial-boundary.md](spatial-boundary.md).
- **Out-of-band addon** — a subsystem that runs **beside** the core loop at its *own* cadence. It is **not** an `Addon` and is never inside `CompositionDriver`. Each core tick it reads a post-tick snapshot, decides, and feeds effects back through the **public mutation API** (server-origin `Immediate`-lane ops), not the addon-internal effect seam.

| | **In-band addon** | **Out-of-band addon** |
|---|---|---|
| Example | `SpatialSim` (drones) | dimensional storage (lib-resident); combat (embedder-side) |
| Integration | sequenced *inside* the tick by `CompositionDriver` over core's `pub` sub-tick seams | runs *beside* the tick; reads a snapshot; writes via the mutation API |
| Write primitive | core effect seam (`CoreEffect::Port*`) | server-origin `Immediate`-lane mutation ops (§2–§3) |
| Framework cost | the full deferred #188 fold (multi-addon save/hash/resync/commit-pairing) | **none** — not a tick participant |
| Cadence | locked to the tick | its own (combat 64 TPS; dimensional every-tick) |

An in-band 2nd addon would force completion of the deferred #188 framework
(`factory-composition`'s `AddonSave` is not object-safe) — real work, worth doing
only when the *framework itself* is the goal. Both out-of-band consumers here need
none of it.

**Two flavours of out-of-band**, by who owns the subsystem's state + wire:

- **Lib-resident** — factory-lib owns the subsystem in its own crate and *does*
  emit (advisory, off-lockstep) wire for it. **Dimensional storage** (a universe-wide
  shared item pool) is the first: the `factory-dimensional-storage` crate owns the
  ledger + reconcile + a folded advisory `{buckets, caps}` broadcast + a thin client
  mirror. It runs every tick but integrates out-of-band (reads a snapshot, writes via
  `Immediate`-lane `StoragePull` / `StoragePushStacks`). See [dimensional-storage.md](dimensional-storage.md).
- **Embedder-side** — the subsystem lives entirely in the embedder; its private
  state + wire are the embedder's concern and **factory-lib emits nothing for it**.
  **Combat** (a downstream, closed-source layer) is the motivating example (§2–§4).

A shared out-of-band *trait/harness* stays **deferred** until a 2nd lib-resident
out-of-band addon exists — abstracting from N=1 is the mistake #188 cautions
against. The category + naming are the durable part now.

The motivating embedder-side consumer is **combat** (a downstream, closed-source layer). Combat is out-of-band *by force*: it ticks at 2× the core rate (64 vs 32 TPS), so its sub-tick messages have no factory-lib tick to ride. Its entire factory coupling is tiny and binary-bridged: **two reads + two writes**, with the game binary translating between combat's opaque `building_id`s and factory IDs. It needs **none** of the in-band addon framework (typed `AddonWire` / `compose_addons!` / the multi-cursor journal / `SegmentAddonView` / `AddonCtx`) — that framework is deferred with no consumer.

**A turret is a storage + an active power buffer — *not* a drone station.** The combat seam consumes from two existing substrate primitives, both first-class and neither drone-coupled:

- **ammo magazine** = a `Storage` container, and
- **battery** = an **active power buffer** (`ActivePowerBufferId`). Active power buffers charge from network satisfaction each tick at the **same priority as factories** (`World::fill_active_power_buffers` → `report_consumer_online`), own their charge locally, and are drained by external code via the API. This is the correct battery primitive for a turret. It is distinct from two siblings it must *not* be confused with: **accumulators / energy buffers** (`EnergyBufferId`) only soak up production *surplus* into `PowerNetwork.pool_level` (backup power, never the consumer-priority draw a turret needs), and **station power buffers** (`StationPowerBuffers`, keyed by `PowerConsumerType::Station`) are the **drone-station**-specific, reservation-coupled per-trip battery — binding a turret to one made no sense.

## 2. The consumer contract

> An out-of-band consumer runs beside the core loop. Each core tick it reads a **consistent snapshot** (captured at the post-`run()` boundary) of the substrate state it needs, decides, and feeds its effects back as **`Immediate`-lane mutation batches** through the same replicated, deterministic, generation-gated ingress players use. It never runs inside `CompositionDriver` and registers no in-band wire facet.

**Read half — already served by the observation API.** The embedder projects existing core reads into its per-tick snapshot. For a combat turret (a *storage container* = ammo magazine + an *active power buffer* = battery):

| Consumer needs | Core read |
|---|---|
| ammo available | `Universe::storage_item_count(StorageRef)` |
| battery charge | `World::active_power_buffer_charge(ActivePowerBufferId)` |
| power-network satisfaction | `Segment::factory_satisfaction(FactoryId)` |

**Write half — the mutation API, not the effect seam.** Consumption rides the *same* scheduled → broadcast → generation-gated apply pipeline player mutations use, so it replicates to all peers deterministically. The addon-internal substrate effect seam (`CoreEffect::Port*`, [closed-core-boundary.md](closed-core-boundary.md)) is **not** the embedder ingress. Ammo is a **segment** op (`SegmentMutationBatch` → `schedule_server_mutation`); the battery drain is a **world** op (`PowerTopologyOp` → `schedule_server_power_topology`) because active power buffers are world-scoped (attached to a power node).

| Consumption | Op (tier) | Notes |
|---|---|---|
| spend 1 ammo | `SegmentOp::StoragePull` (segment) | best-effort pull from a storage container |
| drain N energy | `PowerTopologyOp::DrainActivePowerBuffer` (world) | the **already-existing** active-power-buffer drain, made **best-effort/clamped** at the wire apply (`World::drain_active_power_buffer_best_effort`, `min(amount, charge)`) so it is infallible-at-apply and qualifies for the `Immediate` lane. (The strict `drain_active_power_buffer` → `Result` stays for the client/host prediction path.) |

Both ops already existed — combat needed **no new op**, only to stop reaching for the drone-station `StationPowerBuffers` and use the active-power-buffer drain that was there all along. The lone code addition is the best-effort drain variant.

## 3. Per-op apply-latency tiers

A scheduled mutation's apply latency is **not** one global number. The single `min_apply_latency` floor bundles **four guarantees**, and an op pays only for the ones it needs:

| | Guarantee | Needed iff… | Cost |
|---|---|---|---|
| G1 | **lockstep delivery** — apply at a common future tick every peer has first | *every* replicated mutation | irreducible (`IMMEDIATE_APPLY_LATENCY = 1`) |
| G2 | **cancel window** `[accepted, apply−1]` | the op may be cancelled post-accept | ≥ cancel-delivery |
| G3 | **reconfig drain horizon** (#172) — in-flight effects settle before retype/remove | the op *invalidates* in-flight effects | `drone_pipeline_delay + 1` |
| G4 | **reservation/exclusivity** | the op is transactional (drone flights) | ≥ settle window |

Two lanes, picked per **atomic batch** — on the segment tier by `factory_server::segment_batch_floor` (`SegmentOp::latency_class`) and on the world-power-topology tier by `factory_server::world_batch_floor` (`PowerTopologyOp::latency_class`):

- **`Immediate`** (`LatencyClass::Immediate`) — needs none of G2/G3/G4, so it applies at `IMMEDIATE_APPLY_LATENCY = 1`. This is the *pre-#172* lockstep-proven floor: the #172 raise to `drone_pipeline_delay + 2` was **purely** reconfiguration-drain safety, which best-effort consumption needs none of.
- **`Scheduled`** — anything that can cancel, invalidate in-flight effects, or reserve. Keeps the reconfiguration floor (`ServerSubsystem::min_apply_latency`, ≥ `drone_pipeline_delay + 2`). A batch is `Immediate` **iff non-empty and every op is `Immediate`** (one `Scheduled` op pulls the whole atomic batch onto the floor).

The **segment** and **world-power-topology** tiers are split (each gets the same *fixed* second lane); the universe / spatial tiers keep the single floor.

### 3.1 Classification checklist (the rule for new ops / tiers)

An op is `Immediate` iff **all** hold (conservative default `Scheduled`):

1. **not cancellable** after accept,
2. **does not invalidate in-flight effects** (no retype/remove/restructure),
3. **reserves nothing** exclusively,
4. **best-effort / infallible-at-apply** — a clamped adjustment; bounded over/under-application is acceptable,
5. **participates in no schedule-order = apply-order guard** (§3.2).

The vetted `Immediate` set is deliberately narrow: **`StoragePull`** + **`StoragePushStacks`** (segment) + **`DrainActivePowerBuffer`** (world). The two segment ops are best-effort storage moves — `StoragePull` (the combat ammo pull, #186) removes items; `StoragePushStacks` (the #198 dimensional-storage puller writeback) adds them and returns the leftover stacks via `OpResult::StoragePushStacks`. Neither targets a station-slot item *type*, so neither can race a slot retype; both are absent from the #174 conflict matrix, share the exact apply-time gate (`resolve` → `is_valid` → silent-skip on a removed/reused storage slot), reserve nothing, and restructure nothing. `DrainActivePowerBuffer` is a clamped charge subtract that restructures nothing; a stale-but-reused buffer slot is caught **at apply** by `drain_active_power_buffer_checked`'s generation gate (the world-tier analog of the #119 station-generation gate — needed because `resolve_apb` resolves by index alone), so the drain skips rather than debiting a new occupant. Adding an op means re-running this checklist. A *new* tier means identifying a guarantee neither lane provides and justifying its floor from that guarantee.

### 3.2 Why a second fixed lane is lockstep-safe

The safety properties, all already in the tree:

- **Apply-time generation gate against slot reuse.** A segment storage item op (`StoragePull` / `StoragePushStacks`) racing a `Scheduled` removal/reuse of its storage is caught by the generation gating storage ops already use. A world `DrainActivePowerBuffer` is caught by `drain_active_power_buffer_checked`: it compares the ref's generation against the live slot generation **at apply** and skips on mismatch, so a stale drain never debits a buffer that reused the slot. (This is needed because the `validate_power_topology_ops` ingress validator is the embedder's pre-submit tool — it is **not** on the server accept/apply pipeline — and `resolve_apb` resolves by index alone.) Best-effort clamping is a second line of defense: a freshly-`Add`ed buffer starts at `charge = 0` (filled only later, in the core tick's `fill_active_power_buffers`, after the pre-tick apply), so even an ungated same-tick reuse debits 0. None of these `Immediate` ops targets a station-slot item *type*, so none can race a slot retype, and the lane changes only `apply_at_tick`, never any conflict check.
- **schedule-order = apply-order** is preserved because the floor stays *immutable per lane*: the only guard relying on it (`UpdateResearchBlocked`'s single-slot `pending_research_bitmap_target`) is **universe-tier** — untouched by the segment/world splits — and neither the segment nor the world-power-topology tier has an equivalent global cross-family order guard. `Immediate` ops are best-effort/clamped/reserve-free and allocate no cross-batch handles, so cross-lane reorder can't corrupt. Each second lane is a *fixed* lane, not a variable/RTT floor (that deeper redesign stays deferred). The world `Immediate` lane is **server-origin only** (`schedule_server_power_topology`); client/player-origin world mutations keep the full floor.

## 4. The proof (test mock)

`crates/factory-server/tests/out_of_band_consumer.rs` is a **test-only** combat-turret-shaped consumer (there is no shipped `ConstructionSubsystem`). A `MockTurret` (a `Storage` magazine + a **segment power buffer** battery, GH #191 P2a — **no station**) runs beside a `DedicatedServer` loop, reads ammo (`storage_item_count`) + battery charge (`WorldRef::power_buffer_charge`), and fires **one** `Immediate` segment batch carrying both writes — `StoragePull` + `SegmentOp::DrainPowerBuffer` via `schedule_server_mutation` (the battery being segment-resident collapses the old two-tier two-batch shape). It proves: (a) the read→decide→writeback loop drives deterministic decrement (exact shot/ammo/energy deltas, stops at its limiter); (b) the one-batch fire applies at `current + 1` while a structural world op (`AddPowerNode`) applies at `current + effective_floor` (a real lane split); (c) byte-identical `state_hash` across sequential vs 4-thread parallel runs (the per-world core hash folds the segment buffer charge the drain mutates). The client render surface for the battery is the per-segment `PowerBufferCacheEntry` row (`RenderView::power_buffer_cache`). §§1–3 still describe the world-tier `ActivePowerBuffer` battery + its world-`Immediate` lane: that machinery exists until GH #191 P2b retires the world-tier entity (and decides the world-`Immediate` lane's disposition), at which point this doc's tables re-target to the segment primitive.

## Maintenance

Keep §2's read/write tables and §3.1's vetted `Immediate` set in sync with the code: the readers (`storage_item_count` / `active_power_buffer_charge` / `factory_satisfaction`), `SegmentOp::latency_class` + `PowerTopologyOp::latency_class` (the `Immediate` arms), `segment_batch_floor` + `world_batch_floor`, `drain_active_power_buffer_best_effort`, and `IMMEDIATE_APPLY_LATENCY`. If the `Immediate` set grows, the new op must pass §3.1's checklist and the reasoning recorded. If combat (or another out-of-band consumer) lands a second read/write, add it to §2. Keep §1's taxonomy current: a new lib-resident out-of-band addon joins the table's "Example" cell and gets its own subsystem doc (the dimensional one is [dimensional-storage.md](dimensional-storage.md)); a 2nd lib-resident addon is the trigger to reconsider the deferred shared out-of-band harness. The in-band addon framework remains deferred until a real *in-band* second addon exists — if one appears, that is a separate seam (see [spatial-boundary.md](spatial-boundary.md)), not this one.
