# Out-of-band substrate consumers + per-op apply-latency tiers

**Authoritative for** the seam an out-of-band subsystem uses to consume factory resources, and the two-lane apply-latency model that lets best-effort consumption apply fast while reconfiguration keeps its lead time. The **in-band / out-of-band addon taxonomy** is owned by [addon-architecture.md §1](addon-architecture.md) (the composition-framework home); §1 below recaps only what the out-of-band seam needs. Landed for the combat seam and dimensional storage (the first lib-resident out-of-band addon), under the #150 addon umbrella; a later pass retiered the combat battery onto the segment power buffer (and retired the world-tier `ActivePowerBuffer` entity + its world-`Immediate` lane). Companion to [addon-architecture.md](addon-architecture.md) (the addon framework + taxonomy), [closed-core-boundary.md](closed-core-boundary.md) (the substrate seam vocabulary), [reconfiguration-lockout.md](reconfiguration-lockout.md) (the lead-time floor this splits), and [dimensional-storage.md](dimensional-storage.md) (the dimensional subsystem this taxonomy's first lib-resident example).

## 1. The in-band / out-of-band addon taxonomy (recap)

> **The taxonomy is owned by [addon-architecture.md §1](addon-architecture.md)** —
> the full in-band vs out-of-band comparison table, the two out-of-band flavours
> (lib-resident vs embedder-side), and the deferred-#188 rule. This section
> recaps only what the rest of *this* doc (the out-of-band **seam** + the
> apply-latency **tiers**) builds on.

An **out-of-band addon** runs **beside** the core loop at its *own* cadence: it
is **not** a `factory_drone::composition::Addon` and never runs inside
`CompositionDriver`. Each core tick it reads a post-tick snapshot, decides, and
feeds effects back through the **public mutation API** (server-origin
`Immediate`-lane ops), **not** the addon-internal core effect seam
(`CoreEffect::Port*`) that an *in-band* addon (`SpatialSim`, the drones) uses.
So it needs **none** of the deferred #188 in-band framework fold. Two flavours,
by who owns the subsystem's state + wire:

- **Lib-resident** — factory-lib owns the subsystem in its own crate and *does*
  emit (advisory, off-lockstep) wire for it. **Dimensional storage** (a
  universe-wide shared item pool) is the first: the `factory-dimensional-storage`
  crate owns the ledger + reconcile + a folded advisory `{buckets, caps}`
  broadcast + a thin client mirror. It runs every tick but integrates
  out-of-band (reads a snapshot, writes via `Immediate`-lane `StoragePull` /
  `StoragePushStacks`). See [dimensional-storage.md](dimensional-storage.md).
- **Embedder-side** — the subsystem lives entirely in the embedder; its private
  state + wire are the embedder's concern and **factory-lib emits nothing for
  it**. **Combat** (a downstream, closed-source layer) is the motivating example
  (§2–§4).

A shared out-of-band *trait/harness* stays **deferred** until a 2nd lib-resident
out-of-band addon exists — abstracting from N=1 is the mistake #188 cautions
against. The category + naming are the durable part now.

The motivating embedder-side consumer is **combat** (a downstream, closed-source layer). Combat is out-of-band *by force*: it ticks at 2× the core rate (64 vs 32 TPS), so its sub-tick messages have no factory-lib tick to ride. Its entire factory coupling is tiny and binary-bridged: **two reads + two writes**, with the game binary translating between combat's opaque `building_id`s and factory IDs. It needs **none** of the in-band addon framework (typed `AddonWire` / `compose_addons!` / the multi-cursor journal / `SegmentAddonView` / `AddonCtx`) — that framework is deferred with no consumer.

**A turret is a storage + a segment power buffer — *not* a drone station.** The combat seam consumes from two existing substrate primitives, both first-class, segment-resident, and consumer-agnostic:

- **ammo magazine** = a `Storage` container, and
- **battery** = a **segment power buffer** (`PowerBufferRef` into a segment's `PowerBufferArrays`). Segment power buffers attach to a world power node, charge from network satisfaction each tick at the **same priority as factories** (the wave-head fill in `prepare_and_run_segment`), own their charge locally, and are drained by external code via the API. This is the correct battery primitive for a turret — the same primitive that backs drone-station trip energy and the construction depot's power foot. It is distinct from **accumulators / energy buffers** (`EnergyBufferId`), which only soak up production *surplus* into `PowerNetwork.pool_level` (backup power, never the consumer-priority draw a turret needs). (History: the battery used to be the world-tier `ActivePowerBufferId` — that entity family retired at P2b once every consumer had lowered onto the segment primitive.)

## 2. The consumer contract

> An out-of-band consumer runs beside the core loop. Each core tick it reads a **consistent snapshot** (captured at the post-`run()` boundary) of the substrate state it needs, decides, and feeds its effects back as **`Immediate`-lane mutation batches** through the same replicated, deterministic, generation-gated ingress players use. It never runs inside `CompositionDriver` and registers no in-band wire facet.

**Read half — already served by the observation API.** The embedder projects existing core reads into its per-tick snapshot. For a combat turret (a *storage container* = ammo magazine + a *segment power buffer* = battery):

| Consumer needs | Core read |
|---|---|
| ammo available | `Universe::storage_item_count(StorageRef)` |
| battery charge | `WorldRef::power_buffer_charge(PowerBufferRef)` (segment-membership validated) |
| power-network satisfaction | `Segment::factory_satisfaction(FactoryId)` |

**Write half — the mutation API, not the effect seam.** Consumption rides the *same* scheduled → broadcast → generation-gated apply pipeline player mutations use, so it replicates to all peers deterministically. The addon-internal substrate effect seam (`CoreEffect::Port*`, [closed-core-boundary.md](closed-core-boundary.md)) is **not** the embedder ingress. Both writes are **segment** ops (the battery is segment-resident), so a turret's shot is **one** `SegmentMutationBatch` → `schedule_server_mutation` carrying both:

| Consumption | Op (tier) | Notes |
|---|---|---|
| spend 1 ammo | `SegmentOp::StoragePull` (segment) | best-effort pull from a storage container |
| drain N energy | `SegmentOp::DrainPowerBuffer` (segment) | best-effort/clamped charge subtract, generation-gated at apply (`PowerBufferArrays::drain_checked`) — infallible-at-apply, so it qualifies for the `Immediate` lane |

Combat needed **no new op class** — both writes are best-effort segment consumption ops sharing one lane, one batch, one apply tick.

**Placement — two lanes (add → attach, then drain).** Before the read/write
loop above runs, the battery has to exist and be attached to a power node.
That placement rides **either** of two lanes, matching the direct-vs-wire split
the facades draw everywhere (a `ListenHost` direct forwarder is the *setup-time
fixture lane*; the scheduled wire op is the *gameplay lane*):

| Lane | Add the buffer | Attach it | When |
|---|---|---|---|
| **setup-time (direct)** | `commit_segment_batch` with `SegmentMutationBatch::add_power_buffer` — mint echoed synchronously in `CommitResult::added_power_buffers` | `ListenHost::attach_power_buffer(buffer, generation, node)` / `detach_power_buffer(world, buffer, generation)` — synchronous `Result`, no charge delay | one-shot fixture building **before** networked clients are live |
| **mid-session (wire)** | `SegmentOp::AddPowerBuffer` on the scheduled segment lane — mint returned in `SegmentIdMappings.power_buffers` on the applied broadcast (`AppliedSegmentMutation`), **not** `CommitResult` | `PowerTopologyOp::AttachPowerBuffer` / `DetachPowerBuffer` via `schedule_server_power_topology` — applies at the scheduled floor, a bad ref surfaces as an apply-time failure event | any live-session attach/detach; the direct forwarder would desync networked clients |

Both lanes stamp the attach's `SegmentPowerBufferWireRef` / `claimed_generation`
from the buffer's live generation: the **add's mint** at placement time — echoed
synchronously in `CommitResult::added_power_buffers` on the direct lane, or
carried in `SegmentIdMappings.power_buffers` on the applied broadcast
(`AppliedSegmentMutation`) on the wire lane — or, for a ref stamped later, the
`Universe::power_buffer_generation(PowerBufferRef)` snapshot read (the
liveness-blind `storage_generation` sibling; a tombstoned-not-reused slot still
reports its retained generation, so the apply-time gate, not this read, decides
liveness). The direct forwarders issue **no** render-cache sync call:
`PowerBufferCacheEntry` is sync-every-tick, so the next tick observes a new
attach (charging) or detach (`network == NONE`, fill rate 0) on its own.

## 3. Per-op apply-latency tiers

A scheduled mutation's apply latency is **not** one global number. The single `min_apply_latency` floor bundles **four guarantees**, and an op pays only for the ones it needs:

| | Guarantee | Needed iff… | Cost |
|---|---|---|---|
| G1 | **lockstep delivery** — apply at a common future tick every peer has first | *every* replicated mutation | irreducible (`IMMEDIATE_APPLY_LATENCY = 1`) |
| G2 | **cancel window** `[accepted, apply−1]` | the op may be cancelled post-accept | ≥ cancel-delivery |
| G3 | **reconfig drain horizon** — in-flight effects settle before retype/remove | the op *invalidates* in-flight effects | `drone_pipeline_delay + 1` |
| G4 | **reservation/exclusivity** | the op is transactional (drone flights) | ≥ settle window |

Two lanes, picked per **atomic batch** on the segment tier by `factory_server::segment_batch_floor` (`SegmentOp::latency_class`):

- **`Immediate`** (`LatencyClass::Immediate`) — needs none of G2/G3/G4, so it applies at `IMMEDIATE_APPLY_LATENCY = 1`. This is the original lockstep-proven floor: the later raise to `drone_pipeline_delay + 2` was **purely** reconfiguration-drain safety, which best-effort consumption needs none of.
- **`Scheduled`** — anything that can cancel, invalidate in-flight effects, or reserve. Keeps the reconfiguration floor (`ServerSubsystem::min_apply_latency`, ≥ `drone_pipeline_delay + 2`). A batch is `Immediate` **iff non-empty and every op is `Immediate`** (one `Scheduled` op pulls the whole atomic batch onto the floor).

Only the **segment** tier is split; the world-power-topology / universe / spatial tiers keep the single scheduled floor. (The world tier briefly had its own `Immediate` lane for the former world-tier battery drain — P2b retired the lane with its only op: every surviving `PowerTopologyOp` restructures the network and is `Scheduled`, so `PowerTopologyOp` has no `latency_class` and world batches take `effective_floor()` unconditionally. A future world-tier `Immediate` op re-derives its lane from §3.1.)

### 3.1 Classification checklist (the rule for new ops / tiers)

An op is `Immediate` iff **all** hold (conservative default `Scheduled`):

1. **not cancellable** after accept,
2. **does not invalidate in-flight effects** (no retype/remove/restructure),
3. **reserves nothing** exclusively,
4. **best-effort / infallible-at-apply** — a clamped adjustment; bounded over/under-application is acceptable,
5. **participates in no schedule-order = apply-order guard** (§3.2).

The vetted `Immediate` set is deliberately narrow — three best-effort segment consumption ops: **`StoragePull`** + **`StoragePushStacks`** + **`DrainPowerBuffer`**. The two storage ops are best-effort item moves — `StoragePull` (the combat ammo pull) removes items; `StoragePushStacks` (the dimensional-storage puller writeback) adds them and returns the leftover stacks via `OpResult::StoragePushStacks`. Neither targets a station-slot item *type*, so neither can race a slot retype; both are absent from the conflict matrix, share the exact apply-time gate (`resolve` → `is_valid` → silent-skip on a removed/reused storage slot), reserve nothing, and restructure nothing. `DrainPowerBuffer` (the combat battery drain) is a clamped charge subtract that restructures nothing; a stale-but-reused buffer slot is caught **at apply** by `PowerBufferArrays::drain_checked`'s generation gate (the station-generation discipline), so the drain skips rather than debiting a new occupant. Adding an op means re-running this checklist. A *new* tier means identifying a guarantee neither lane provides and justifying its floor from that guarantee.

### 3.2 Why a second fixed lane is lockstep-safe

The safety properties, all already in the tree:

- **Apply-time generation gate against slot reuse.** A segment storage item op (`StoragePull` / `StoragePushStacks`) racing a `Scheduled` removal/reuse of its storage is caught by the generation gating storage ops already use. A `DrainPowerBuffer` is caught by `PowerBufferArrays::drain_checked`: it compares the ref's generation claim against the live slot sidecar **at apply** and skips on mismatch, so a stale drain never debits a buffer that reused the slot. Best-effort clamping is a second line of defense: a freshly-`Add`ed buffer starts at `charge = 0` (filled only later, at the segment wave head, after the pre-tick apply), so even an ungated same-tick reuse debits 0. None of these `Immediate` ops targets a station-slot item *type*, so none can race a slot retype, and the lane changes only `apply_at_tick`, never any conflict check.
- **schedule-order = apply-order** is preserved because the floor stays *immutable per lane*: the only guard relying on it (`UpdateResearchBlocked`'s single-slot `pending_research_bitmap_target`) is **universe-tier** — untouched by the segment split — and the segment tier has no equivalent global cross-family order guard. `Immediate` ops are best-effort/clamped/reserve-free and allocate no cross-batch handles, so cross-lane reorder can't corrupt. The second lane is a *fixed* lane, not a variable/RTT floor (that deeper redesign stays deferred).

## 4. The proof (test mock)

`crates/factory-server/tests/out_of_band_consumer.rs` is a **test-only** combat-turret-shaped consumer (there is no shipped `ConstructionSubsystem`). A `MockTurret` (a `Storage` magazine + a **segment power buffer** battery — **no station**) runs beside a `DedicatedServer` loop, reads ammo (`storage_item_count`) + battery charge (`WorldRef::power_buffer_charge`), and fires **one** `Immediate` segment batch carrying both writes — `StoragePull` + `SegmentOp::DrainPowerBuffer` via `schedule_server_mutation`. It proves: (a) the read→decide→writeback loop drives deterministic decrement (exact shot/ammo/energy deltas, stops at its limiter); (b) the one-batch fire applies at `current + 1` while a structural world op (`AddPowerNode`) applies at `current + effective_floor` (a real lane split); (c) byte-identical `state_hash` across sequential vs 4-thread parallel runs (the per-world core hash folds the segment buffer charge the drain mutates). The client render surface for the battery is the per-segment `PowerBufferCacheEntry` row (`RenderView::power_buffer_cache`).

## 5. Aligning an embedder subsystem at the resync barrier

An out-of-band consumer that **replicates its own state** (the lib-resident dimensional pool, or an embedder-side combat layer that ships its own turret/health snapshots) must re-align its client mirror at the **same barrier** the factory resync lands on — otherwise a resyncing client reads factory state from `at_tick` and subsystem state from some other tick. The barrier is exposed on both boundaries:

**Server side — capture at the bundle-build point.** The resync target tick surfaces as `ServerOutput::ResyncComplete { at_tick, .. }` on the **per-client** output stream (there is no separate accessor; the embedder routes this stream anyway). A subsystem with replicated state captures its snapshot *at the same point the factory bundles were built* — inside the single input-processing step that produced the resync stream (the bundle build and the `at_tick` both read `current_tick()` synchronously there, before the next `force_tick`) — and ships it **adjacent to** the factory stream. The in-tree precedent is dimensional storage's `SendDimensional` full-snapshot injection in `handle_client_request_resync_impl` (it stays hard-wired; the generic addon-resync fold is deferred under the #188 multi-addon work). There is deliberately **no** server accessor for the per-client resync targets / `materializing_worlds` — the output stream *is* the signal.

**Client side — install on `ClientOutput::ResyncCompleted`.** `factory-client` emits `ClientOutput::ResyncCompleted { at_tick, kind }` **at the moment the resync's factory state is fully installed locally**, which differs by kind — the embedder does not need to track this, only to react to the event:

- **`Full`** (checksum-mismatch recovery): emitted as the **first** output of the `ReceiveResyncComplete` batch, ahead of the buffered-input replay (`apply_universe_context` already installed the universe and jumped the cursor to `at_tick`; stale buffered inputs `≤ at_tick` are discarded, so every replayed output that follows is post-barrier). Install action: **replace the mirror wholesale**.
- **`SubscribeDriven`** (world materialization — including the initial subscribe → snapshot path, i.e. the "world fully loaded" signal): the new world's bundle is **deferred** until the universe cursor reaches its `at_tick`, so the event fires **anchored to the install, never before it** — usually the **later tick batch** that installs the bundle, but landing at the **tail of the `ReceiveResyncComplete` batch** when the cursor is already at `at_tick` (an in-batch install) or when the stream shipped no bundle at `at_tick` (a zero-bundle fallback). Install action: **per-world merge** the affected worlds.

After installing the barrier snapshot, apply subsequently received subsystem deltas as normal. The contract is "the affected worlds' factory state has been installed through `at_tick`" — in the ordinary case a subsystem can assume every affected world is present; degenerate stream edge cases (a bundle warn-dropped for an unknown world, or one that fails to apply) still fire the event at the same barrier point, so tolerate a missing world rather than treating the event as a guarantee every bundle materialized. `assigned_worlds` is not carried on the event — it is reconciled before the event fires and is queryable via `NetworkedClient::assigned_worlds()`.

**ListenHost — no barrier, no event.** The listen-host local client shares the server's authoritative universe, so it **structurally never resyncs**: its `ClientRequestResync` short-circuits server-side (`handle_client_request_resync_impl` returns empty for `LISTEN_HOST_LOCAL_CLIENT` — shared memory means its checksum always matches), it never enters `AwaitingResync`, and the translator's swallow of `ResyncComplete { .. }` covers a stream that can never target it. There is therefore **no** `LocalClientEvent` resync arm — a never-firing arm would be misleading, not parity (the ambient-event parity contract covers events that *occur* on both deployments; this one cannot occur locally). Remote clients of a listen host are served by the raw `ServerOutput` stream the embedder already routes, so they get the server-side barrier above.

## Maintenance

Keep §2's read/write tables and §3.1's vetted `Immediate` set in sync with the code: the readers (`storage_item_count` / `WorldRef::power_buffer_charge` / `factory_satisfaction`), `SegmentOp::latency_class` (the `Immediate` arm), `segment_batch_floor`, `PowerBufferArrays::drain_checked`, and `IMMEDIATE_APPLY_LATENCY`. If the `Immediate` set grows, the new op must pass §3.1's checklist and the reasoning recorded. If combat (or another out-of-band consumer) lands a second read/write, add it to §2. Keep §5's barrier contract current with the emission points: the `ClientOutput::ResyncCompleted` per-kind timing in the shared `handle_resync_complete_pre_drain_inner` / `handle_resync_complete_post_drain_inner` (the bare `NetworkedClient::handle_resync_complete` and the `ConcurrentNetworkedClient` wrapper's `ReceiveResyncComplete` arm both call these) / `apply_deferred_world_bundles_inner` (factory-client), the server-side capture precedent (`SendDimensional` in `handle_client_request_resync_impl`), and the listen-host short-circuit — if a generic addon-resync fold lands under #188 it supersedes the hard-wired precedent named here. Keep §1's taxonomy current: a new lib-resident out-of-band addon joins the table's "Example" cell and gets its own subsystem doc (the dimensional one is [dimensional-storage.md](dimensional-storage.md)); a 2nd lib-resident addon is the trigger to reconsider the deferred shared out-of-band harness. The in-band addon framework remains deferred until a real *in-band* second addon exists — if one appears, that is a separate seam (see [spatial-boundary.md](spatial-boundary.md)), not this one.
