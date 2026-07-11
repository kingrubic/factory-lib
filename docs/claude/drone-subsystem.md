# Drone subsystem

> **⚠️ Status (factory-drone extraction, Steps 0–6 landed).** The drone
> subsystem described here was **extracted out of `factory-core` into the
> `factory-drone` crate**. [`spatial-boundary.md`](spatial-boundary.md)
> is **authoritative** for the as-built crate boundary, the `SpatialSim`
> driver, and the generic `composition::{Addon, CompositionDriver}`
> orchestrator (`SpatialSim` is the production `Addon`; the embedder runs
> `CompositionDriver` / `SpatialSim::tick`, never an in-core run loop).
> This document remains the **design-of-record for the scheduler /
> replication / wire model** — that rationale is still accurate — but its
> *driver and mode mechanics* are pre-extraction: wherever it says
> `Universe::run`, read `SpatialSim::tick` (under `CompositionDriver`);
> `Universe::is_client_mirror` (the field/accessor/assert) was deleted in
> Step 5d and the client-mirror mode now lives solely on
> `SpatialSim::is_client_mirror()`; `Universe::active_flights` is now
> `SpatialSim::active_flights`; and the scheduler/`DroneNetwork`/
> `FlightArrays`/`pending_requests`/cancel-lane all live in
> `factory-drone`. `factory-core` is the closed, drone-free sim.
>
> **Next phase (per-station state):** the residual per-station drone
> state (reservoir `available_*`/`in_flight_*`, station-level
> `is_awake`/`wake_at_tick`, `network_id`, `coordinates`, the
> `StationConfig` drone-count slice) still lives in
> `factory-core/src/drone/station.rs` as the Step-5c-ii *"`pub`
> STAY-core seam"*. Its planned move to `factory-drone`'s per-segment
> state, the deletion of `CoreEffect::StationDrone` in favor of a generic
> `PortEnergyWithdraw`, the pure-core observable projection, and the
> carrier-clean `StructuralEvent` log are specified in
> [`closed-core-boundary.md`](closed-core-boundary.md).

Design-of-record for the cross-segment / cross-world drone scheduler and its server / client responsibility split. Companion to [`server-roadmap.md`](server-roadmap.md) (the wire-protocol and phasing context) and [`networking.md`](networking.md) (the per-tick wire envelope inventory).

**Date drafted:** 2026-05-08. Phase 1.5 (drone server-authority) is the implementation phase that brings the code into line with this design; until Phase 1.5 lands the implementation differs (see §"Implementation status" at the bottom). **The factory-drone extraction (Steps 0–6, see the status banner above + [`spatial-boundary.md`](spatial-boundary.md)) subsequently relocated this subsystem to its own crate; the design below is unchanged in intent.**

## 1. Purpose

Drones move items between stations. A station is part of exactly one segment; segments belong to worlds; drone networks span segments and (potentially) span worlds. A drone flight is therefore a cross-segment (and possibly cross-world) coordination event: the source station and the destination station can be in different segments, and the owner station (the one whose drone makes the trip — always one of the two endpoints, selected by `FlightDirection`) introduces a third per-tick segment dependency for the dispatch/return events.

The simulation has to keep all three sides — source's outbound, destination's inbound, owner's drone count — coherent across server and clients regardless of which worlds each client subscribes to. This is the only sub-system that *cannot* be expressed as same-world-only state, which is why drones get a dedicated treatment.

## 2. Replication model

**Drone-network state is server-authoritative.** Clients are mirrors. Specifically:

- The **scheduler** (`DroneNetwork::schedule_trips`, `expire_old_demands`, `advance_flights`, `handle_dispatch_failures`, `ingest_capacity_updates`, `ingest_demand_requests`) runs **only on the server**. Clients never advance drone-network state via local simulation.
- **Per-tick segment-targeted outputs** (cargo deliveries, drone returns, dispatch notifications, supplier pickups, demand expirations) flow on the wire as `ServerTick.drone_outputs`, filtered to each client's owned segments.
- The client **applies** received outputs to its segment queues (`DroneQueues`) before the segment-tick phase consumes them.
- **Snapshot policy:** drone networks ship in the universe-level snapshot for state continuity (so a client can survive resync without re-bootstrapping the network catalog), but the client's `Universe::run` does not advance them.

The model matches the existing companion-doc statements — `multiplayer.md:12` ("payload a client cannot derive locally"), `networking.md:11` ("the only traffic the server streams per-tick is the payload a client cannot compute locally"), `networking.md:221` ("drone state is Universe-level and excluded from per-World checksums; server broadcasts drone arrivals explicitly"). This doc names the architecture those statements implied but the implementation never fully expressed.

## 3. Why server-authoritative (not deterministic-shared)

Three structural reasons rule out the alternative — all clients independently running the same scheduler.

1. **Inputs aren't local.** The scheduler consumes `pending_demands` and `supplier_cache` updates produced by every station in the network. A partial-world client doesn't have the full station set, so its scheduler inputs diverge from the server's.
2. **Outputs cross subscription boundaries.** A scheduling decision can produce a `DispatchNotification` for a station the client doesn't own, or a `CargoDelivery` for a destination it does. Either way the locally-computed answer needs cross-subscription information to be correct.
3. **Listen-host historically masked the issue.** When server and client share one in-process `Universe`, the scheduler runs once and "the client" sees its outputs trivially. That's the configuration the implementation was originally tested against; multi-client deploy revealed the shared-`Universe` had been hiding a divergence the deterministic-shared model can't escape.

## 4. State inventory

### Server-only (canonical scheduler state)

`Universe::drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` — universe-scoped (cross-world by design). Each `DroneNetwork` owns:

- `pending_demands: BTreeMap<RequestId, DemandRequest>` — open requests awaiting dispatch.
- `pending_dispatches: BTreeMap<RequestId, DispatchInfo>` — dispatched but not-yet-delivered.
- `supplier_cache: SupplierCache` — capacity tracking for routing decisions.
- `flight_arrays: FlightArrays` — SoA storage of in-flight drones (outbound + returning).
- `transport_cost_config_id: TransportCostConfigId` — routing parameters.

The scheduler reads / writes all of these every tick.

### Per-segment (mirrored on both server and client)

`SegmentDroneState` lives on each `Segment`. The mirrored sub-state is:

- `station_arrays: StationArrays` — per-station: drone counts (`available_drones_*`, `in_flight_*_drones`), pending-request reservations, network membership (`network_id`).
- `drone_queues: DroneQueues` — per-segment inbox/outbox: `incoming_cargo_{read,write}`, `incoming_returns`, `incoming_dispatches`, `incoming_pickups`, `incoming_demand_expirations`, `outgoing_capacity`.

Server's local sim populates the inbox via `sync_drone_queues` after the scheduler runs. Client's wire-output ingest populates the same inbox from `ServerTick.drone_outputs`. Either path produces the same byte-level state for the same input — that's the determinism guarantee.

### Server-only handoff structures

`NetworkOutputs` (the type returned by `run_drone_networks_with_pending`) is a transient container holding the segment-targeted vectors before `sync_drone_queues` distributes them. After Phase 1.5, server filters per-client copies of these vectors into `DroneSegmentOutputs` for each `ServerTick`.

## 5. Wire envelope (`DroneSegmentOutputs`)

> **Historical (Phase 1.5).** Sections 5 / 5a / 6 describe the
> Phase 1.5 wire shape (five segment-routed kinds + per-segment
> incoming queues). Phase 1.6 (this document's bottom section)
> superseded that shape with two kinds (`FlightInfo` broadcast +
> `DemandExpired` segment-routed) and a tick-keyed apply queue.
> Phase 1.5's per-message routing, double-buffered incoming queues,
> and `drain_incoming_*` siblings no longer exist. Read sections 5
> / 5a / 6 only for the design history; the current shape is
> "Phase 1.6 (Path B) — drone subsystem refactor" below.

Replaces the legacy `ServerTick.incoming_drone_flights: Vec<DroneFlightSchedule>`.

```rust
// factory-protocol
pub struct DroneSegmentOutputs {
    pub pickups:            Vec<(SegmentId, CargoPickup)>,
    pub cargo:              Vec<(SegmentId, CargoDelivery)>,
    pub returns:            Vec<(SegmentId, DroneReturn)>,
    pub dispatches:         Vec<(SegmentId, DispatchNotification)>,
    pub demand_expirations: Vec<(SegmentId, DemandExpired)>,
}

// ServerTick
pub struct ServerTick {
    pub tick: Ticks,                  // doubles as drone-bundle replay cursor (§6)
    pub drone_outputs: DroneSegmentOutputs,
    // ...
}
```

**Per-client filter:** each `(SegmentId, payload)` tuple survives iff `SegmentId ∈ client.assigned_segments`. Symmetric to §6.2's per-client filter for applied mutations.

**Why the segment-targeted bundle, not a higher-level event.** Segment-targeted is the natural shape of `NetworkOutputs` already (the scheduler buckets by `SegmentId` for `sync_drone_queues`). Filtering by segment id is one predicate and one set membership; reusing the already-bucketed Vecs avoids re-deriving anything. No semantic narrowing — every message that the server's local `sync_drone_queues` would push to `segment.drone_queues` is exactly what the wire delivers to the client owning that segment.

**`RequestId` carried for traceability.** `RequestId = { segment_index: u16, segment_generation: u16, sequence: u32 }` — see [`id-generation.md`](id-generation.md). The demand identifier rides on every wire message tied to that demand (DispatchNotification → CargoPickup → CargoDelivery → DroneReturn, or DispatchNotification → DemandExpired), even kinds whose action isn't keyed off it (CargoPickup, DroneReturn). Used for log correlation today; future cleanup paths can key off it without a schema bump.

**No per-message wire sequence.** Earlier iterations stamped each envelope with a per-universe monotonic `wire_seq` for replay rejection. With reliable in-order transport (TCP/QUIC) and one `ServerTick` per simulation tick, `ServerTick.tick` already covers replay-of-bundle and snapshot-stale rejection — see §6 for the cursor design and the bug class a per-message sequence catches but the tick check doesn't (a server-side object-reuse bug obvious in review).

**Mutation-driven cleanup rides `demand_expirations`.** When a station-removal mutation kills or converts an in-flight drone, the network layer emits `DemandExpired` entries (narrow-routed to demanders whose reservations need releasing) into the same `demand_expirations` channel the scheduler uses for age-based expiries. There is no separate cancellation wire channel — the demander segment's `drain_incoming_demand_expirations` handles state cleanup symmetrically on server and client (§6).

## 5a. Tick math: when wire outputs apply

Drone wire messages traverse the same double-buffer the server has used for in-process drone delivery since day one (`DroneQueues::incoming_*_write` ↔ `incoming_*_read`, swapped at end-of-tick by `swap_buffers`). That gives a built-in **1-tick delay between emit and apply** — the design absorbs cross-segment scheduler latency by separating "this tick's writes" from "this tick's reads".

**Server tick N (in-process flow, unchanged):**

1. Pre-phase drains `incoming_*_read` (← previous tick's writes via the end-of-N-1 swap), applies items to inventory **at tick N**.
2. Parallel segment ticks.
3. `run_drone_networks_with_pending` produces tick N's `NetworkOutputs`.
4. `sync_drone_queues(outputs)` pushes new messages into `incoming_*_write`.
5. End-of-tick `swap_buffers`: write → read for tick N+1.

So a `CargoDelivery` produced by the network at tick N **applies at tick N+1's** segment pre-phase. Same for the other 4 message kinds. This is the standard double-buffer; it predates Phase 1.5.

**Client tick N under server-authoritative drones:**

1. Receive `ServerTick { tick: N, drone_outputs }`.
2. Apply drone outputs **before** `Universe::run`: bundle-level replay check drops the whole bundle if `tick <= last_drone_apply_tick` (§6); otherwise iterate each per-kind Vec and push via `Universe::ingest_drone_message` into `incoming_*_write`.
3. `Universe::run`: scheduler is no-op (client mode), `sync_drone_queues(empty)` is a no-op append, `swap_buffers` runs as normal — the wire-pushed messages move write → read.
4. End of client's tick N. `incoming_*_read` matches server's `incoming_*_read`.
5. Client tick N+1 pre-phase drains and applies. State hash matches server's at tick N+1's checksum boundary.

**Lockstep, not "later".** "Tick N" is a logical step. Both sides advance through it; the wire envelope from server's tick N is the input to client's tick N. Wall-clock latency is the embedder's transport concern — at the logical-tick level both sides converge at the same moment. There is no client-side delay buffer beyond the existing 1-tick double-buffer that *both sides already have*.

**Latency floors apply elsewhere.** Mutation requests have a construction-only `min_apply_latency` floor (Phase 2O — default `drone_pipeline_delay + 2` = 3, the lead-time floor, baked at `with_min_apply_latency`); drone outputs do not — they ride the existing double-buffer. The two latency mechanisms are independent and both load-bearing.

## 6. Defense in depth at wire ingest

The drone wire path relies on the embedder's transport (TCP/QUIC) to provide reliable in-order delivery and the server's "one `ServerTick` per simulation tick" emission discipline. Given those, **bundle-level tick replay rejection** is the only client-side check needed.

### Tick-based replay rejection

```rust
// SimState
pub(crate) last_drone_apply_tick: Ticks,
```

On each `ServerTick` arriving via `apply_drone_outputs`: drop the entire `DroneSegmentOutputs` bundle if `server_tick <= last_drone_apply_tick`. Otherwise apply each per-kind Vec via `Universe::ingest_drone_message` and advance the cursor.

**Single cursor, bundle-level granularity.** One simulation tick produces at most one `ServerTick` for any given client; that tick number is the cursor. No per-message sequence is needed.

**Scope: replay rejection only.** The cursor is *not* a message identifier (the existing `RequestId` is the demand identifier), *not* a routing key (`SegmentId` is), *not* a reordering buffer (the embedder's transport must provide in-order delivery).

**ABA on segment slots is a separate concern.** A stale message targeting a tombstoned-then-reused (`segment_index`, `generation`) is caught by the routing layer at `Universe::ingest_drone_message` time — when the (index, generation) doesn't match a live segment, ingest returns `false` and the message is dropped without advancing the cursor. The two checks are independent.

**On snapshot rehydrate** the cursor reseeds from `snapshot.current_tick`. Any wire bundle with `tick <= snapshot.current_tick` is rejected — catches stale post-snapshot bundles even if they slip through transport ordering.

### Mutation-driven cleanup uses the existing `DemandExpired` channel

When a station-removal mutation causes the network to kill or convert in-flight drones, the demander's `pending_requests` reservation must be released. Cleanup emits `(SegmentId, DemandExpired)` entries (narrow-routed to demanders whose reservations are still live) into the same `NetworkOutputs.demand_expirations` channel the scheduler uses for age-based expiries. From there:

- Server-side: `sync_drone_queues` pushes them into the demander's `incoming_demand_expirations` queue. Next-tick `drain_incoming_demand_expirations` clears `pending_requests` and releases the reservation.
- Client-side: the wire envelope arrives in `DroneSegmentOutputs.demand_expirations`, gets ingested by `Universe::ingest_drone_message`, and follows the same drain path.

There is no separate `RequestCancelled` wire channel. The narrow-routing matrix (in `DroneNetwork::cleanup_for_removed_station` doc):

| Case | DemandExpired routed to |
|---|---|
| Pre-dispatch demand (demander==removed) | (none — `apply_removal` clears demander pending_requests synchronously) |
| Owner-removed Outbound flight | demander.segment (cargo will not arrive) |
| Owner-removed Returning flight | (none — cargo already delivered, reservation already cleared) |
| Outbound flight converted (far endpoint removed) | demander.segment (cargo will not arrive) |

For the converted case, the legitimate `DroneReturn` at the new `arrival_tick` still fires — owner accounting stays consistent because no cancellation channel suppresses it. (Earlier iterations had a `RequestCancelled` set keyed by `request_id` that incorrectly dropped this return; the bug was the motivating reason for the narrow-routing rewrite.)

### World-removal cascade (Phase 3D)

Server-driven world destruction via `UniverseOp::RemoveWorld { world_id }` fans the per-station cascade described above across every station in every segment of the removed world. `Universe::cascade_drone_state_for_removed_world(world_id)`:

1. Snapshots the `(StationRef, DroneNetworkId)` pair for every alive station in every segment of the world.
2. Calls `cleanup_drone_network_for_removed_station` for each pair — emits one `DemandExpired` per affected flight via the same `pending_drone_demand_expirations` queue station removal uses.

All emissions flow through the normal drain/broadcast/apply pipeline, including entries whose `demander_segment` is in the world being destroyed. The downstream guards (`segment_arc(...)?` in `apply_demand_expired`, `world_for_segment` lookup in `bucket_drone_outputs_by_world`) make intra-W entries graceful no-ops; cross-world entries route to the surviving endpoint's world through the per-flight broadcast filter and apply normally. There is no separate filter step — earlier iterations of this cascade tried to suppress intra-W entries pre-emptively and that filter incorrectly dropped cross-world `Converted` / `OwnerKilled*` cleanup signals whose `demander_segment` happened to be in the removed world; removed 2026-05-15.

Cross-world flight disposition matrix (where ★ = the removed world):

| Flight | src ∈ ★ | dst ∈ ★ | Disposition | Demander reservation released? |
|---|---|---|---|---|
| Intra-W | ✅ | ✅ | OwnerKilledOutbound (any in-flight) | n/a (demander gone) |
| Cross-world (src in ★) | ✅ | — | OwnerKilledOutbound | yes (demander in alive world) |
| Cross-world (dst in ★) | — | ✅ | Converted (drone returns home empty; `DroneReturn` fires at new `return_tick`) | yes (demander in alive world) |
| Untouched | — | — | (no cascade) | n/a |

`apply_universe_op(RemoveWorld)` is `is_client_mirror`-gated: the cascade runs server-only, consistent with Phase 1.5's server-authoritative drone subsystem. Clients receive cross-world `DemandExpired` events via the normal wire path (broadcast per affected flight, filtered to recipients whose `demander_segment` is in `assigned_worlds`). The client's `apply_universe_op(RemoveWorld)` arm just calls `remove_world_cache`; cleanup of client-side `scheduled_mutations` / `handle_mappings` / overlay / pending-construction / services entries flows from the paired `SendWorldUnsubscribed { reason: WorldRemoved }` via `on_world_removed_inner`.

Known limitation: the client's `drone_networks` retains stale `pending_demands` / `pending_dispatches` / `supplier_cache` entries for stations in the removed world. Harmless (client never runs the scheduler) and rebuilt fresh on the next full resync via `UniverseContext`. Tracked under the "client-drone-network-scrub-on-remove-world" outstanding item.

### Cross-world flight `active_flights` handling on client unsubscribe

When a client unsubscribes from world W via `UnsubscribeWorld` (user-initiated, not destructive), in-flight cross-world drones may have one endpoint in W and one in a still-subscribed world. `Universe::remove_world_cache` does **not** evict matching `active_flights` entries — readers iterate the registry (correlation-keyed `CoreCorrelationId → ActiveFlight` since #145's re-key) and must no-op gracefully on missing `world_for_segment` lookups for either endpoint. Option (iii) in the Phase-3 design notes; this is the cheapest correct option because flights aren't part of any world's `state_hash` and server is still authoritatively ticking the flight for clients that remain subscribed to both endpoints.

### Threat / coverage table

| Threat | Tick cursor | DemandExpired channel |
|---|---|---|
| Bundle replay (transport / server resends already-delivered tick) | catches | n/a |
| Snapshot+wire duplicate (stale bundle arrives after snapshot rehydrate) | catches (cursor reseeds to snapshot.current_tick) | n/a |
| Stale demand reservation after station removal (cargo won't arrive) | n/a | catches (drains `pending_requests`) |
| ABA on segment slot (message targets tombstoned-then-reused index) | n/a | n/a — routing layer handles via generation mismatch |
| Legitimate late delivery (the request really did happen) | clean | clean |

What the tick cursor does *not* catch: a server-side bug that emits the same logical content under a fresh tick header (the cursor advances, the bogus content is processed). A per-message wire sequence wouldn't catch this either — both rely on the server's emission being correct. Such bugs surface in review or in the existing per-world checksum (§8).

## 7. Snapshot policy

After Phase 2, drone-network state ships on two distinct wire channels (and `UniverseSnapshot` is retained as a server-side save/load type — not emitted on the wire anymore):

- **`UniverseContext.drone_networks` / `.drone_network_generations` / `.active_flights_projection`** — the universe-tier boot/replace payload (Phase 2B/2J). One per recipient; `active_flights_projection` filtered to the recipient's `assigned_worlds`. Applied via `Universe::apply_universe_context` (REPLACE). The cached `Universe.network_config_ids` map is *not* on the wire — `apply_universe_context` rebuilds it locally from `DroneNetwork::transport_cost_config_id`.
- **`WorldSnapshotBundle.active_flights_touching_world`** — per-world resync top-up so a newly-subscribed world's render registry rehydrates before the next `FlightInfo` arrives.

On rehydrate:

- **Server**: `Universe::from_snapshot` constructs a server-mode universe (save/load and listen-host paths); `Universe::run` advances networks normally.
- **Client**: `Universe::new_client()` constructs an empty client-mirror universe; `apply_universe_context` then `apply_world_snapshot` populate it incrementally. `Universe::run` skips `run_drone_networks_with_pending` because `is_client_mirror` is set. Drone-network state is present (for station→network grouping in UI, for resync continuity) but not advanced.

**Why uniform, not per-client filtered.** Per-client snapshot filtering was attempted in Phase 1 close-out v2 and produced a flawed plan — the right boundary turned out to be "who runs the scheduler", not "what's in the snapshot." Uniform snapshot is simpler at the wire layer, and the client-mode `Universe::run` is the load-bearing flag.

**Mode flag placement.** A single `Universe::is_client_mirror: bool` set at construction and never mutated. `Universe::new()` defaults to false (server). `Universe::new_client()` constructs with the flag set. `run_drone_networks_with_pending` early-returns when the flag is set; `from_snapshot` preserves the construction-time mode.

**Client-side opacity contract.** Once a client rehydrates a `DroneNetwork` from snapshot, the network's internal scheduler state immediately drifts from server (server keeps running the scheduler; client doesn't). The client may read **only** `network_id` (for station→network grouping in UI). Internal fields — `pending_demands`, `pending_dispatches`, `supplier_cache`, `flight_arrays` — are post-snapshot stale on the client and reading them is a desync footgun.

Enforced by demoting the relevant `pub` fields on `DroneNetwork` to `pub(crate)` (or `pub(in factory_drone::network)`) so factory-client code physically can't reach them. Network-level UI features that need internal state ("total demand on network X", "active flight count across network") become explicit wire emissions in a later phase, out of scope for the per-tick `DroneSegmentOutputs` envelope.

**Replay cursor on snapshot.** `SimState::last_drone_apply_tick` reseeds from `UniverseContext.last_drone_apply_tick` on full resync (and `WorldSnapshotBundle.at_tick` for subscribe-driven). Future bundles must have `tick > cursor` to apply. See §6.

## 8. Determinism contract

- `Universe::state_hash()` per-world is computed against the canonical `Universe`, never against a filtered projection.
- Drone-network state is **not** hashed into per-world checksums (it's universe-level; including it would couple per-world drift detection to cross-world events). Server drift detection for drone-network state, if needed, lands as a separate universe-level checksum.
- Server's local sim and client's wire-applied sim must produce **byte-identical `SegmentDroneState`** at every checksum boundary. The `DroneSegmentOutputs` filter must be lossless: every `(SegmentId, msg)` the server pushes to `segment.drone_queues` via local `sync_drone_queues` must reach the corresponding client (where the segment is owned) via the wire envelope. Any predicate divergence between the local-push filter (server-side: always push everything to local segments) and the wire-emit filter (server-side: emit per-client) is a determinism bug.

## 9. Supplier-capacity cache and advertisement model

The scheduler matches open demands against a cached, slightly-stale view of network capacity rather than live segment state — that deliberate staleness is what lets segments tick in parallel while the network schedules (§4). The cache does two jobs: it gives the scheduler a **normalized, freshness-stamped** view to match against, and it is **partitioned and replicated** so a client that holds only some worlds stays lockstep-correct. The whole model is **server-authoritative** — clients never run the scheduler; they only ingest the replicated carriers below.

### Normalized cache shape

`SupplierCache` (owned by each `DroneNetwork`, one per network — `crates/factory-drone/src/cache.rs`) is normalized to its real scopes rather than one flat row per supplier:

- **`SlotCapacity` rows** — keyed `(ItemType, StationRef, SlotId)`: the *per-slot* cargo datum (`available`, `push_enabled`) plus one freshness stamp.
- **`StationMeta` sidecar** — keyed `StationRef`: the *per-station* freshness data (local/global drone counts, linked-buffer energy), each field on its own stamp.
- **Coordinates registry** — a per-network `StationRef → GlobalPosition` map; coordinates are construction-static, so they sit outside the freshness state entirely and are joined in at match time.

The `find_*` lookups walk the (deterministically-ordered `BTreeMap`) rows, join each match with its station meta and coord entry, and return an owned, `Copy` `SupplierCandidate` — a borrow into the two maps can't survive the mutable decrement `fulfill_demand` performs right after matching, and a two-map join has no single referent.

**Why the split.** Cargo availability is per-slot; drones and energy are per-station. A single per-row stamp of *any one* grouping is therefore wrong: a sibling slot's fresh snapshot would overwrite anticipated per-station state (e.g. a just-reserved drone count) with a stale-positive value. Denormalizing station data into every row and stamping the row was a scope mismatch masquerading as a stamp-granularity choice; two scopes with independent stamps is the fix.

### Per-scope stamps + the merge rule

Each scope's stamp is an *anticipation clock* — the earliest tick whose segment truth the value reflects (snapshot ingest) or anticipates (a scheduler decrement). `apply_updates` merges each broadcast update into the row scope and the meta scope **independently**, accepting a write to a scope iff the update is not older than that scope's stamp (`!tick_is_after(stamp, update.tick)` — **equal-tick accept, stale-ignore below, wrapping-aware** via `tick_is_after` / `tick_later`). Scheduler decrements raise the relevant stamp: cargo to the flight's enqueue tick, drones/energy to its dispatch/apply tick. A matched slot is decremented to zero but **kept as a stamped tombstone** — a removed row would lose its stamp and re-admit the very value it was suppressing; the find path skips zero rows, and a later fresh snapshot refreshes or removes the tombstone.

**What the stamps are actually for.** They are **server-side scheduler hygiene**, not a throughput mechanism. The server broadcasts its own capacity one decision-batch behind the scheduler (a decision at tick N reserves at N+1 under the one-tick pipeline), so without a stamp a stale self-broadcast would *resurrect* pre-reservation availability and the scheduler would phantom-match against items it already committed. Correctness never depended on this: commit-time reservation (`reserve_flight_outgoing`) plus the availability gate already prevent over-dispatch, so the stamps only suppress wasted scheduler cycles. An early premise that they recover a throughput regression was **refuted by benchmark** — the real throughput lever turned out to be an unrelated PULL/PUSH routing-stranding fix. Within a single gathered batch every update shares a tick, so the merge degrades to positional last-write-wins per scope on the common path.

### Three-surface invalidation rule

Capacity lives in three replicated surfaces, and every event that can strand an advertisement must scrub **all three**, or the scheduler keeps matching a ghost supplier:

| Surface | Slot-config change (`SetItemType` / `SetMode`-off-Supply) | Station removal | Segment / world removal | Station re-homes (`SetStationNetwork`, #237) |
|---|---|---|---|---|
| Per-network scheduler cache (`DroneNetwork::supplier_cache`) | `drop_supplier_slot` | `cleanup_for_removed_station` | `scrub_for_removed_segments` | `drop_supplier_cache_entries` (departure network, **server-only**) |
| Per-segment demand-gen caches (the replicated `has_supplier` view) | `drop_supplier_slot_entries` | `drop_supplier_entries` | `scrub_for_removed_segments` | `drop_supplier_entries` (**both peers**) |
| Capacity-carrier buffers (parked broadcasts on `DroneQueues`) | `scrub_capacity_carriers_for_slot` | `scrub_capacity_carriers_for_station` | (die with the segment) | `scrub_capacity_carriers_for_station` (**both peers**) |

**Station re-homes** (`SpatialSegmentOp::SetStationNetwork`) is the station-removal column narrowed — the station *survives*, so its stale advertisements are evicted from the **departure** network's three surfaces and it re-advertises into the **arrival** network at the next periodic broadcast (via `member_networks()`). The both-peer / server-only split matches removal's replicated-vs-scheduler-only classification: the demand-gen caches + carriers are replicated (the `world_state_hash` covers `segment_spatial`) so they scrub in the both-peer apply body (`scrub_supplier_station_advertisements`), while the per-network scheduler cache is server-only (a mirror never runs the scheduler) so it drops in the server-only tail alongside the `evicted_suppliers` carrier push that converges unheld-world mirrors. Unlike network *removal* — which relies on the structural drop + demand-gen liveness gate and does **no** supplier scrub — a re-home leaves the departure network alive, so the eviction machinery is mandatory. See [`universe-mutation-audit.md`](universe-mutation-audit.md) for the full per-op recipe (coord-registry transfer + the three demand-expiry classes + the station-removal complement-sweep hardening).

Two subtleties are load-bearing. A slot re-type must scrub by `(station, slot)` (the old *item*-keyed row can no longer be found once the item type changed). And the **config-change scrub rides an in-process commit-result channel** — `CommitResult.slot_config_changes`, read from the normalized `Ok | Err.partial_result` in `commit_segment_batch_paired`, **not** the structural log: bare slot-config commits are legal and emit no structural event, so the log would miss them (see [`reconfiguration-lockout.md`](reconfiguration-lockout.md), [`closed-core-boundary.md`](closed-core-boundary.md)). This matrix is a correctness contract: any new capacity surface, or any new event that retires a supplier, must extend it.

### Per-world lockstep for partial-world clients

The per-segment demand-gen caches are **partitioned by `DroneNetworkId`** (`BTreeMap<DroneNetworkId, SupplierCache>` on `DroneQueues`): a shared, network-blind cache gave no isolation, because rows carry no network and the demand-gen lookup passes none. The post-core `sync_capacity_and_swap` scatter recomputes each segment's live member networks, prunes memberless sub-caches, and routes each update into its network's sub-cache — an identical scatter on both peers, byte-exact with the end-of-tick per-world spatial hash.

Because a demander can be in a different world than its supplier, a demander-world-only subscriber cannot regenerate the supplier's advertisement locally. The server ships the **complement** on `SpatialTick.capacity_updates`: capacity whose supplier world the client does *not* fully hold — unheld, or still materializing during a subscribe-driven resync (the `materializing_worlds` gate ships while `update.tick ≤ at_tick`, since a world is *assigned* before it is *materialized*) — and whose network reaches one of the client's held segments. The mirror appends this wire capacity to its own local gather (`local ⧺ wire`) before the scatter, so its sub-cache — hence its demand-gen and its per-world spatial hash — converges with the server's. A dual `evicted_suppliers` carrier handles removals a zero-capacity update *cannot* express (a fresh zero clears the slot row but leaves the per-station meta): the client runs the same `drop_supplier_entries(station)` the server's removal path does, so the eviction is byte-identical by construction. Both carriers are filtered per client like `drone_outputs` and gated by the same replay cursor. See [`drone-cargo-resilience.md`](drone-cargo-resilience.md) for the sibling bounce-and-react cargo path over the same wire.

**Maintenance clause.** Keep this section current with `crates/factory-drone/src/cache.rs` (cache shape / merge / decrements), the `sync_capacity_and_swap` scatter and the `scrub_*` orchestration in `sim.rs`, and the `capacity_updates` / `evicted_suppliers` carriers in `factory-drone-protocol`. The three-surface × three-trigger matrix is the invariant: a new capacity surface or a new supplier-retiring event must scrub every column.

## 10. Lifecycle ops

Network **create / destroy / config-swap** landed with the #145 spatial-tier universe ops: `SpatialUniverseOp::{AddTransportCostConfig, SetTransportCostConfig, AddDroneNetwork, SetDroneNetworkTransportCostConfig, RemoveDroneNetwork}` give the family full server-origin wire coverage (retained queue, 2N replay, deterministic read-after-apply mints, the remove-side demand-expiry sweep). The per-op design and landed rows live in [`universe-mutation-audit.md`](universe-mutation-audit.md)'s spatial-tier section — as anticipated here, lifecycle is per-mutation and rides the scheduled mutation lane, not the per-tick `DroneSegmentOutputs` envelope.

**Membership changes** (re-homing a placed station to a different network) landed with **#237**: `SpatialSegmentOp::SetStationNetwork { station, network_id, network_generation }` rides the existing spatial-segment lockstep lane and rewrites the placement-baked network membership (the spatial `SegmentStationSpatialIndex.network_ids` entry, seeded from `TransportSeed.network_id` at `AddSlotBank`) in one field, preserving the bank's identity/handles/slots. Apply is the station-removal template narrowed (the station survives): both peers scrub the departure network's replicated supplier surfaces + parked demands + transfer the coord-registry entry to the arrival network, then rewrite membership + wake; the server-only tail sweeps the departure network's demand-expiry across three disjoint classes (network-side pending demands via the new combined retain+emit `DroneNetwork::expire_pending_demands_for_station`, parked queued demands, and this tick's decided-but-unenqueued `pending_outputs` flights) and drops the scheduler `supplier_cache` + pushes the `evicted_suppliers` carrier. In-flight flights complete untouched (they bake `network_id` at schedule time). The per-op design + recipe live in [`universe-mutation-audit.md`](universe-mutation-audit.md); spatial-tier only — no version bump (`SPATIAL_PROTOCOL_VERSION` stays a placeholder until a downstream consumer needs it; PROTOCOL/SAVE untouched).

**Station-removal hardening (a re-home consequence).** A re-home is the first state where a station's straddling flights live in a network *other* than its current one. Station-removal cleanup reads the station's *current* network's flights, so `cleanup_drone_network_for_removed_station` gained a **complement sweep** (`compose_cleanup_from_flight_registry(FlightRegistryScope::AllExcept(current))`) that composes disposition cancels from `active_flights` rows in every other network — else a pre-pickup PUSH the removed station owned fabricates cargo (its paired deposit fires unswept). **Best-effort caveat:** the complement sweep is *compose-only* (it reads `active_flights` but does not mutate the stale network's live flight rows), so a *second* straddling removal of the same flight's other endpoint can emit a stale-classified duplicate cancel — deterministic on both peers and conservation-safe (the later cancel finds nothing to sweep), the same documented best-effort class as the [`drone-cargo-resilience.md`](drone-cargo-resilience.md) double-reconfiguration caveats. A sibling edge in the same class: a straddling A-flight re-parked by a dispatch failure re-enters network A's `pending_demands` with its coords already transferred to B — unschedulable on A until the `DEMAND_REQUEST_TIMEOUT` `AgedOut` net releases it (deterministic + conservation-safe).

## 11. Related docs

- [`server-roadmap.md`](server-roadmap.md) §2, §6.5, §6.6 — drone subsystem references.
- [`networking.md`](networking.md) — `ServerTick.drone_outputs` row in the protocol-message table.
- [`multiplayer.md`](multiplayer.md) §"Replication model recap" — the "payload a client cannot derive locally" framing.
- [`id-generation.md`](id-generation.md) — `RequestId` structure.
- [`wire-aba-validation.md`](wire-aba-validation.md) — apply-time validation pipeline; same-tier dedupe pattern.
- [`universe-mutation-audit.md`](universe-mutation-audit.md) — drone-network lifecycle ops (landed spatial-tier rows + the deferred membership op).

## Implementation status

Phase 1.5 (drone server-authority) landed across sub-steps 1.5A–1.5H
(2026-05-08); a follow-up correctness pass simplified the wire shape
and rebuilt the cleanup channel (2026-05-09). The implementation
matches the design:

- `Universe::is_client_mirror` gates `run_drone_networks_with_pending`
  off on the client. Server runs the scheduler authoritatively.
- `ServerTick.drone_outputs: DroneSegmentOutputs` carries the five
  per-tick segment-targeted output kinds as `(SegmentId, payload)`
  tuples. Legacy wire shape (`incoming_drone_flights` /
  `DroneFlightSchedule`) and the intermediate `EnvelopedMessage<T>` /
  per-message `wire_seq` are both gone; `PROTOCOL_VERSION` was bumped to
  5 at this step (and has advanced further across later workstreams — the
  live value lives on the constant in `factory-protocol/src/lib.rs`).
- `CargoPickup` and `DroneReturn` carry `request_id` for log
  correlation. `Universe::ingest_drone_message<M: DroneIngestMessage>`
  handles the five wire-applied kinds via a single generic.
- `SimState::last_drone_apply_tick` cursor + bundle-level
  `server_tick <= cursor` replay rejection live in
  `apply_drone_outputs`.
- Mutation-driven cleanup
  (`DroneNetwork::cleanup_for_removed_station`) emits narrow-routed
  `(SegmentId, DemandExpired)` entries into the same
  `NetworkOutputs.demand_expirations` channel the scheduler uses for
  age-based expiries — server- and client-side cleanup both flow
  through `drain_incoming_demand_expirations`.
- Client universe is built incrementally (Phase 2 + post-Phase-2
  dead-code sweep): empty `Universe::new_client()` → `apply_universe_context`
  (welcome) → `apply_world_snapshot(W)` (per subscribe).
  `last_drone_apply_tick` reseeds from `UniverseContext.last_drone_apply_tick`
  (full resync) or `WorldSnapshotBundle.at_tick` (subscribe-driven).
  The legacy `Universe::from_snapshot_client` was deleted in the
  post-Phase-2 dead-code sweep along with `from_snapshot_with_mode`.
  Network opacity contract enforced by removing the public
  `flight_arrays` / `supplier_cache` accessors; internal fields stay
  private.
- Phase 1 close-out 0A's partial-world rejection guard is removed;
  partial-world subscriptions work end-to-end.

## Phase 1.6 (Path B) — drone subsystem refactor ✅ landed

Phase 1.5 landed the **server-authority** half. Phase 1.6 landed in
five staged commits (1.6A foundation → 1.6E wire break) and is the
**current** drone-wire shape — sections 5 / 5a / 6 above describe
the pre-1.6 historical state that this refactor replaced.
`PROTOCOL_VERSION` bumped 6 → 7 (1.6A additive schema) → 8 (1.6E
deletion).

### Wire surface

Two wire kinds:

- **`FlightInfo`** — broadcast per flight to every client whose
  `assigned_worlds` contains the source or destination world. Carries
  `flight_id`, `request_id`, `network_id`, `src` and `dst`
  (`SlotBankRef`), `direction: FlightDirection` (Push | Pull),
  `transport_mode` (Local | Global energy-cost axis), `item_type`,
  `quantity`, `src_slot`, `dst_slot`, `src_pos` and `dst_pos`
  (`GlobalPosition`), `energy_cost`, and three tick fields:
  `dispatch_tick`, `dst_arrival_tick`, `return_tick`. Defined in
  `factory_drone::messages`.
- **`DemandExpired`** — broadcast-per-flight (same routing filter as
  `FlightInfo`). Carries `flight_id` (or `FlightId::NONE` for
  `AgedOut`), `network_id`, `demander_segment: SegmentId`,
  `disposition: FlightDisposition`, and `apply_at_tick: Ticks`. The
  Converted re-queue tick lives inside `FlightDisposition::Converted
  { new_return_tick }` so the "Converted requires a tick" invariant
  is type-enforced. Wire field on `DroneSegmentOutputs` is
  `Vec<DemandExpired>` (no segment tuple); the server's bucketing
  layer fans each entry out to both endpoint worlds via
  `Universe::active_flights` lookup, with `AgedOut` falling back to
  `demander_segment.world`.

The previous `CargoPickup`, `DispatchNotification`, `CargoDelivery`,
and `DroneReturn` wire kinds are removed entirely. Their effects are
derived per-segment per-tick from the unified `FlightInfo` via
`Universe::enqueue_flight_events`.

**Substrate-level energy reservation:** at flight commit (both
the server batched `SpatialSim::enqueue_outputs` and the legacy
per-flight `enqueue_flight_events`), the supplier's
`StationPowerBuffers.reserved_energy[supplier]` is incremented in-place
by `flight.energy_cost` via the new
[`SegmentPortState::apply_port_energy_reserve`](../../crates/factory-core/src/drone/segment_state.rs)
seam. The corresponding `PortEnergyWithdraw` enqueue contract becomes
"infallible bookkeeping" — apply-time `consume_amount` decrements both
`energy_buffers` and `reserved_energy` without an all-or-nothing fall-
back. Cancel-time release iterates the swept entries (sweep_effects
now returns `Vec<EnqueuedEffect>`) and decrements `reserved_energy`
for each unfired `PortEnergyWithdraw`. The
station-slot-reuse ABA hazard on cancel-release AND substrate apply
is closed by stamping `station_generation: u16` on `PortDeposit` /
`PortWithdraw` / `PortEnergyWithdraw` at enqueue time; apply and
energy cancel-release validate `is_valid(station) && generation == stamp`
before mutating, silently skipping the OLD-station's effect on a
reused slot. See `docs/claude/closed-core-boundary.md` §2.1 for the
full contract.

### Owner-relative naming

Owner is **always `src`** — the drone lives at `src` and returns
there. `direction` carries the cargo direction:

- **Push**: cargo flows src → dst. Drone leaves src with cargo,
  delivers at dst, returns empty.
- **Pull**: cargo flows dst → src. Drone leaves src empty, picks up
  at dst, returns with cargo to src.

Drone path is `src → dst → src` in both modes; only cargo direction
differs. Note: `FlightDirection` (Push / Pull) is the cargo-flow
axis and is distinct from `TransportMode` (Local / Global), which
parameterises energy cost and range — both fields ride on
`FlightInfo`.

**Wire ↔ storage vocabulary (unified).** The wire `FlightInfo` and
the server-side SoA `FlightArrays` now share one owner-relative
vocabulary: `src` / `owner_stations` = the owner (drone home) and `dst`
/ `far_stations` = the far endpoint, regardless of direction. Storage
keeps `directions: Vec<FlightDirection>` to recover which cargo *role*
each endpoint plays (`Push` → owner supplies, far demands; `Pull` →
owner demands, far supplies). The owner is stored directly — no
derivation — so the flight row → `FlightInfo` build is a 1:1 copy
(`src = owner_station`, `dst = far_station`), and cancel-ref composition
and observe-state rendering just read the stored endpoints. The one
role that must be derived is the *demander* (for routing a
station-removal `DemandExpired`): `FlightArrays::demander_segment_at` —
`Push` → far, `Pull` → owner. The owner-side cargo slot is stored
(`owner_slots`, for the carry-home redirect); the far slot rides only on
the wire (`FlightInfo.dst_slot`).

### Four event kinds + per-segment processor

Each flight produces timed events at three distinct ticks:

* **Pickup** always fires on the supplier side at `dispatch_tick`.
  This is the *supply commitment*: the moment the scheduler picks
  this supplier for this demand, the slot decrements so subsequent
  capacity broadcasts (and the network's supplier cache) reflect
  the reduced inventory and the scheduler can't over-match against
  the same items. For Push the drone physically leaves the supplier
  loaded at this tick; for Pull the drone hasn't reached the
  supplier yet — `dispatch_tick` functions as a reservation tick
  rather than a physical pickup tick.
* **Delivery** fires on the demander side at the tick the drone
  *physically arrives at the demander with cargo*: `dst_arrival_tick`
  for Push (drone reaches dst loaded), `return_tick` for Pull (drone
  reaches src loaded after the return leg). This is the bug-fix
  half of the post-1.6 split: legacy code fired Delivery at
  outbound arrival regardless of direction, materialising cargo at
  the demander before the drone had returned home on Pull flights.
* **Dispatch / Return** always fire on the owner (`src`).

| Tick | Segment | Push (src=supplier) | Pull (src=demander) |
|---|---|---|---|
| `dispatch_tick` | `src.segment` | Dispatch + Pickup | Dispatch |
| `dispatch_tick` | `dst.segment` | — | Pickup |
| `dst_arrival_tick` | `dst.segment` | Delivery | — |
| `return_tick` | `src.segment` | Return | Return + Delivery |

`SegmentDroneState::process_drone_event(kind, &flight)` dispatches
each event to its effect (direction-aware slot selection):
- **Dispatch**: drone count -- on `src` station; energy consume.
- **Pickup**: cargo slot decrement on the supplier side.
- **Delivery**: cargo slot increment on the demander side + clear
  matching `pending_request` reservation.
- **Return**: drone count ++ on `src` station.

### Apply-at-tick discipline

`Universe::drone_pipeline_delay` is a separate knob (default 1,
clamped `1..=MAX_DRONE_PIPELINE_DELAY` = 100 at every ingress). The scheduler stamps
`dispatch_tick = T_decide + drone_pipeline_delay` on every `FlightInfo`,
and `expire_old_demands` / `cleanup_for_removed_station` stamp
`apply_at_tick = current_tick + drone_pipeline_delay` on every
`DemandExpired`. Listen-host runs at the default 1 (shared universe,
no wire propagation); multi-client dedicated servers should set it
to ≥ worst-case one-way network latency in ticks.

Floor of 1: a 0-tick budget would target the same tick the scheduler
ran on, but the segment pre-phase drains the apply queue earlier in
that very tick — the event would be stranded.

`TransportCostConfig.{local,global}_static_ticks > drone_pipeline_delay`
(strictly greater — equality means flight is entirely in the
no-rescind window) is required for **mid-flight cancellation** to
be possible. `Universe::add_transport_cost_config` /
`Universe::set_transport_cost_config` soft-validate this and emit a
`tracing::warn!` when violated; flights using a below-floor config
cannot be cancelled mid-flight (cleanup must wait for return).

### Render registry on `Universe`

`Universe::active_flights: BTreeMap<(DroneNetworkId, FlightId),
ActiveFlight>` is the render-only registry. Composite key because
`FlightId` is network-local. Out of every per-world `state_hash` —
render-only state stays outside the determinism oracle. After Phase 2,
ships on the wire via `UniverseContext.active_flights_projection`
(filtered to the recipient's `assigned_worlds`) at full resync and
via `WorldSnapshotBundle.active_flights_touching_world` for
subscribe-driven resync, so the registry has the right entries
before the next `FlightInfo` broadcast lands.

Public read API:

```rust
pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight>;
pub fn flight(&self, network_id: DroneNetworkId, flight_id: FlightId)
    -> Option<&ActiveFlight>;
```

`ActiveFlight { flight: FlightInfo, status: FlightStatus }` carries
the original broadcast plus a lifecycle status —
`FlightStatus::{Active, ConvertedReturning { new_return_tick },
Cancelled, DeliveryComplete}`. Auto-cleanup past `return_tick + 4`
ticks (margin gives renderers grace for the trail to fade).

This accessor is the sim-half **source** of truth (server-side, and the
client's escape hatch for non-render uses — tests, tooling, mutation-side
passthroughs). A **client renderer** does **not** read it directly under the
sim lock: it reads the services-resident **render projection**
(`factory-client`'s `RenderView::active_flights()` / `active_flight()`, a
verbatim copy published in Phase 2 and read under a services-read guard) and
interpolates with the client-side `flight_position_at(&ActiveFlight, RenderTick)`
helper along the `src_pos → dst_pos → src_pos` round trip (incl. the
`ConvertedReturning` one-full-leg-home turn-around). The `return_tick + 4`
margin exists for exactly this — the projection keeps a completed flight a few
ticks so a fade has state to draw. See [addon-architecture.md § 9](addon-architecture.md)
(the client-addon render half) and [client-integration.md](client-integration.md).

### Cancellation

`DemandExpired` is emitted for **every** in-flight cancellation so
destination-only / source-only clients update `active_flights` and
segment-side queues consistently. Server queues each emission into
`Universe::pending_demand_expired_applies` at `apply_at_tick`;
clients route incoming wire entries through the same
`Universe::queue_demand_expired_apply`. The segment pre-phase calls
`Universe::apply_due_demand_expirations(current_tick)` before
draining per-flight events, so cancellations sweep stale queued
events ahead of any state mutation.

Disposition matrix (`Universe::apply_demand_expired`):

- **`OwnerKilledOutbound`** (unit variant): drop all queued events
  for `flight_id`; clear demander's `pending_request`; mark
  `active_flights` Cancelled.
- **`OwnerKilledReturning`** (unit variant): cargo already delivered,
  no demander reservation to release. Drop queued Return event;
  mark `active_flights` DeliveryComplete.
- **`Converted { new_return_tick }`** (payload variant): drop queued
  Pickup/Delivery/Return; clear demander's `pending_request`;
  re-queue Return at `new_return_tick` on `src.segment`; mark
  `active_flights` ConvertedReturning. The tick is part of the
  enum variant so it's structurally impossible to construct a
  Converted without it.
- **`AgedOut`** (`flight_id == FlightId::NONE`): pre-dispatch demand
  expired without ever being matched. Clear demander's
  `pending_request` reservation; no flight to look up.

For `OwnerKilledReturning` specifically: a destination-only client
(subscribed to dst world but not src) doesn't see the
station-removal mutation that triggered the cleanup, so it would
otherwise leak the `active_flights` entry. The `DemandExpired`
broadcast over the per-flight filter (any client whose
`assigned_worlds` contains src.world OR dst.world) closes this gap.

## Test coverage (multi-world / multi-client)

The cross-world drone wire path is exercised by the
`scheduler_pipeline_wire_lockstep` + `world_removal_cascade_wire_routing`
modules (`crates/factory-server/tests/client_server_integration.rs`), which
drive cross-world PUSH and PULL flights through the real protocol path
(server `SpatialSim::take_outputs()` → `SpatialTick` → rkyv encode/decode →
client ingest) and assert **per-tick** per-world `world_state_hash`
convergence across a server, a fully-subscribed client, and partial
(supplier-only / demander-only) subscribers. These subsume the four
regression cases originally deferred with Phase 1.5 (which had no
multi-world harness):

- *no double-deliver* → `pipeline_wire_lockstep_with_mid_stream_station_swap`
  replays a duplicate `(SpatialTick, ServerTick)` pair — a double-apply
  diverges the per-tick hash.
- *per-flight partial-subscriber filter* → the supplier-only subscriber in
  that test + `cross_world_push_removal_routes_converted_to_supplier_only_client`,
  which inspects the partial subscriber's `SendAddonTick` payload directly.
- *sustained cross-world traffic hash lockstep* → the ~150-tick PUSH and
  ~120-tick PULL convergence runs (per-tick — stronger than per-checksum).
- *PULL owner in-flight counter via the wire* →
  `pull_owner_in_flight_spatial_hash_converges_via_wire` asserts the
  **spatial** hash (`SpatialSim::world_state_hash`, which folds the
  per-station `in_flight_*_drones` counters + reservoir the **core**
  `Universe::world_state_hash` omits) converges client↔server across a
  flight's dispatch → deliver → return lifecycle.

A demander-world-only subscriber — formerly a known divergence — converges
via the M1 capacity-carrier + M2 held-deposit fixes
(`pipeline_wire_lockstep_demander_only_converges`).
