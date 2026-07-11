# API Usage Best Practices

**Prefer high-level APIs over direct internal access.** The library has a four-layer hierarchy:

```
SimState (factory-client)  ← Game engine integration, rendering caches
       │
       ▼
    Universe (factory-core)       ← Global state: research, registries, current_tick,
       │                             ThreadPool, worlds: DenseMap<WorldId, World>
       │                             (drone networks live on factory-drone's SpatialSim)
       ▼
    World (factory-core)          ← Power-closed segment group: segments + power networks
       │                             + power SoA arrays + power_cycles + WorldCoords
       ▼
   Segment (factory-core)         ← Self-contained simulation unit (factories, belts, fluid, ...)
```

**Universe owns Worlds.** A `World` is a power-closed segment group. Cross-World power connections are a type error. There is no implicit "default" world — every world is created explicitly via `Universe::add_world(coords)`. Per-world state (power graphs, segment membership, fluid topology) is reached through the [`WorldRef`/`WorldMut` facade](#layer-selection-guide) returned from `Universe::world(id)` / `Universe::world_mut(id)`. Networked clients learn their assigned worlds via `ClientInput::ReceiveWelcome` and read them back from `client.assigned_worlds()` (a `&[WorldId]`); single-process fixtures (`NetworkedClient::new_standalone()` / `ListenHost::new()`) auto-allocate `WorldId(0)` and pre-populate `assigned_worlds`, so single-world code can use `client.assigned_worlds()[0]` (or the literal `WorldId(0)`).

## Layer Selection Guide

**Game clients should only depend on `factory-client`.** It re-exports `factory_core` and `factory_types` so game crates never need those as direct dependencies. Use `NetworkedClient` (or its single-process wrapper `ListenHost`) for all mutations — both keep render caches in sync. World-scoped operations route through `client.world(w)` / `client.world_mut(w)` (a `ClientWorldRef` / `ClientWorldMut`); observation lives on its own facade reached via `client.observation(w)` / `client.observation_mut(w)`; wire mutation submission goes through `client.world_mut(w)?.mutations()` (a `WorldMutator` covering both segment and power-topology families — see [`client-facades.md`](client-facades.md) for the full facade map). Use `client.universe()` only for read-only queries that don't have a per-world facade method.

| Goal | Use This Layer | Example Method |
|------|----------------|----------------|
| Single-process / game engine integration | `factory-host` | `ListenHost::new()`, `tick(inputs)`, `render_view().belt_cache(seg)` |
| All mutations (game client) | `NetworkedClient` | `client.world_mut(w)?.commit_segment_batch(seg, batch)`, `client.world_mut(w)?.mutations().request_power_topology(ops)`, `client.world_mut(w)?.add_segment(seg)` |
| Add/remove segments | `NetworkedClient` | `client.world_mut(w)?.add_segment(seg)`, `client.world_mut(w)?.insert_segment(id, seg)`, `client.world_mut(w)?.remove_segment(id)` |
| Power infrastructure (wire) | `NetworkedClient` | `client.world_mut(w)?.mutations().request_power_topology(vec![PowerTopologyOp::AddPowerNode, PowerTopologyOp::AddPassiveGenerator { .. }, PowerTopologyOp::AttachPassiveGenerator { .. }])` |
| Power infrastructure (listen-host setup) | `ListenHost` | `client.add_power_node(w)`, `client.add_passive_generator(w, ...)`, `client.attach_passive_generator(id, node)` |
| Fluid networks | `NetworkedClient` | `client.world_mut(w)?.add_fluid_node(seg, ...)`, `client.world_mut(w)?.connect_fluid_nodes(a, b)`, `client.world_mut(w)?.add_tank(node, cap)` |
| Drone networks | `NetworkedClient` | `client.add_drone_network()` (session-scoped), `client.world_mut(w)?.set_station_coords(...)` |
| Energy buffers | `NetworkedClient` | `client.world_mut(w)?.mutations().request_power_topology(vec![PowerTopologyOp::AddEnergyBuffer { capacity }, PowerTopologyOp::AttachEnergyBuffer { id, node }])` |
| Research accumulation | `NetworkedClient` | `client.drain_research()`, `client.research_points(rt)` (session-scoped, flat) |
| Research caps | `NetworkedClient` | `client.set_research_cap(rt, n)`, `client.remove_research_cap(rt)`, `client.is_research_capped(rt)` (session-scoped, flat) |
| Query entity counts | `NetworkedClient` | `client.world(w)?.factory_count(seg)`, `client.world(w)?.belt_count(seg)`, `client.world(w)?.storage_count(seg)` |
| Query segment headroom (entity cap) | `NetworkedClient` | `client.world(w)?.segment_entity_counts(seg)` → `SegmentEntityCounts` (live counts + `cap` + `get`/`headroom` by `EntityKind`) |
| Query via universe (read-only) | `client.universe()` | `segment_count()`, raw `Universe` accessors not on the facade |
| Observation (renderer culling targets) | `NetworkedClient` | `client.observation_mut(w)?.set_observed_factories(seg, &ids)` |
| Drive sim+render concurrently across threads | `factory-host` | `Arc::new(ConcurrentListenHost::from_inner(host))`, `host.tick(inputs)` from sim thread, `host.render_view().view().*` from render thread |
| Build test segments | `SegmentBuilder` | `factory()`, `storage()`, `connect_factories()`, `build_for_world(&universe, world)` |

## Do NOT Access Internal Arrays Directly

Avoid reaching into `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, etc. directly unless:
- You're implementing a new execution feature in factory-core
- You need access that no high-level API provides (consider adding one)

**Bad:**
```rust
// Reaching into internals
let segment = universe.segment(id).unwrap().lock().unwrap();
let progress = segment.factory_arrays.remaining_ticks_in_cycle[factory_id.0 as usize];
```

**Good:**
```rust
// Use the WorldRef query API (world-scoped facade returned by `Universe::world`).
let stats = universe.world(world).unwrap()
    .factory_network_stats(FactoryRef::new(segment_id, factory_id))?;
```

## ListenHost Usage (Single-Player / Game Engines)

`ListenHost` is the single-process deployment that hosts both the authoritative server and an in-process local client against a shared `Universe`. It exercises the same server pipeline that networked play uses, so single-player and multiplayer behave identically.

```rust
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};

// Create a listen-host game. `ListenHost::new()` auto-allocates
// `WorldId(0)` and registers it in the inner client's `assigned_worlds`.
let mut client = ListenHost::new();
let world = client.client().assigned_worlds()[0];

// Setup-time: build the initial shared universe (segments, power, fluid, …).
// These are direct forwarders — they mutate the shared `Universe` before any
// gameplay starts. For gameplay mutations (the player placing a factory),
// use `LocalClientRequest::Mutation` via `tick` instead.
let segment_id = client.add_segment(world, segment)?;
let power_node = client.add_power_node(world);                    // PowerNodeRef carries world
let generator = client.add_passive_generator(world, 10_000);
client.attach_passive_generator(generator, power_node)?;          // world inferred from node

// Game loop
loop {
    // Collect any per-tick requests (mutations the player is submitting
    // this frame, resync requests, etc.). Empty vec is the common case.
    let inputs = drain_player_actions_this_frame();

    // Run one tick (32 TPS). Routes the inputs through the authoritative
    // server pipeline, runs the sim tick, routes commits into the client
    // cache layer, and returns the events addressed to the local client.
    let events: Vec<LocalClientEvent> = client.tick(inputs);

    for event in events {
        match event {
            LocalClientEvent::SegmentMutationAccepted { request_id, apply_at_tick } => {
                // Optionally show a pending-placement ghost until apply_at_tick.
            }
            LocalClientEvent::SegmentMutationApplied(applied) => {
                // Rebind any pending IDs from `applied.id_mappings`.
            }
            LocalClientEvent::SegmentMutationRejected { request_id, error } => {
                // Show placement failure feedback.
            }
            LocalClientEvent::Cancelled { handle, reason } => {
                // A scheduled mutation was withdrawn before its apply tick
                // (server-side `cancel_scheduled` for an upper-layer game
                // event, or a `CancellationReason::ApplyFailed` desync
                // breadcrumb). Tear down any pre-apply animation tied to
                // `handle`.
            }
            LocalClientEvent::WorldMutationAccepted { .. }
            | LocalClientEvent::WorldMutationApplied(_)
            | LocalClientEvent::WorldMutationRejected { .. } => {
                // Power-topology family mirrors the segment-mutation flow.
            }
            LocalClientEvent::TickCompleted { tick } => {
                // Per-tick hook (render, audio, …).
            }
        }
    }

    // Render with interpolation. `render_view()` is `&self`-clean —
    // disjoint from `tick_sim`/`sync_render_caches`, so the borrow checker
    // statically prevents rendering from racing with sim advance.
    let render = RenderTick::new(client.current_tick(), frame_fraction);
    let mut scratch: Vec<u32> = Vec::new();
    let view = client.render_view();
    if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
        let distances = entry.distances_into(render, &mut scratch);
        // Use `distances` for smooth item animation.
    }
}
```

### Setup-time vs gameplay mutations

`ListenHost` exposes two families of mutators, and the distinction matters:

- **Setup-time direct forwarders** (`add_segment`, `add_slot_limit_config`, `add_power_node`, `add_passive_generator`, `add_fluid_node`, …): mutate the shared `Universe` directly. Use these when building the initial universe before gameplay starts.
- **Gameplay mutations** via `LocalClientRequest::Mutation(SegmentMutationRequest { ... })` through `tick`: route through the authoritative server pipeline under the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, produce `SegmentMutationAccepted` / `SegmentMutationApplied` / `SegmentMutationRejected` / `Cancelled` events, and exercise the exact code path a networked client would. Use this for anything the player does during play.
- **Server-origin scheduled mutations** via `ListenHost::schedule_server_mutation(world_id, segment, ops, delay)` (and the power-topology / cancel siblings): inject a scheduled mutation that no client requested — useful when an upper-layer game rule (construction-drone arrival, NPC action, timed unlock) needs to apply a sim mutation at a chosen future tick. Returns a `ScheduledMutationHandle` so the caller can cancel before the apply tick fires.

Mixing the two is allowed but intentional: setup-time mutators are for "build the starting universe," not for "the player placed a factory."

**Direct fluid mutators vs compiled segments.** The sanctioned fluid mutation
path is a `SegmentMutationBatch` (`connect_fluid_nodes`, `add_tank`,
`connect_fluid_input`, node/source add/remove, …) committed via
`commit_segment_batch` — every non-exempt op fires the coarse `commit_inner`
decompile hook, so mutating a compiled segment's fluid topology decompiles it
first. A handful of legacy/test-lane **direct** mutators on `Universe`
(`connect_factory_fluid_ports`, `flush_fluid_network`, and the low-level
`attach_fluid_input_to_network` / `add_tank_capacity` / `add_fluid_to_pool`
family reachable via `world_mut().universe_mut()`) lock the segment and mutate in
place, bypassing that hook. Calling one on a **compiled** segment would silently
falsify its frozen eligibility snapshot; each is guarded by a
`debug_assert!(!segment.is_compiled())` (#222 D8). Decompile first, or route the
mutation through a batch.

## Rendering Caches

The client provides caches for smooth rendering with sub-tick interpolation:

**Belt Cache** - For animating items on belts. Belt sync is **gated on per-belt observation**: only observed belts populate the cache, bounding memory in sessions with many loaded segments. To opt into the "all belts in a loaded segment stay cached for free" default, call `observe_segment_belts(seg)` once at segment-load time:
```rust
// Opt in at segment-load time — enumerates alive belts via
// Segment::alive_belts() so tombstoned slots are skipped correctly.
client.observation_mut(world).unwrap().observe_segment_belts(segment_id);

let render = RenderTick::new(client.current_tick(), frame_fraction);
let mut scratch: Vec<u32> = Vec::new();
let view = client.render_view();

if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
    // Get interpolated item distances along belt; renderer owns the scratch buffer.
    let distances = entry.distances_into(render, &mut scratch);
    let item_types = entry.item_types();
    for (i, &distance) in distances.iter().enumerate() {
        let item_type = item_types[i];
        // Render item at `distance` along belt path.
    }
}
```
For finer control (view-frustum culling), use `observe_belt(seg, id)` / `unobserve_belt(seg, id)` or pass a `Vec<BeltRef>` via `ObservationSet::belts`. Unobserved belts drop their cache entries immediately; unsegment segments skip the belt sync path entirely.

**Factory Cache** - For animating factory progress bars:
```rust
// Register which factories to observe (culling). Observation lives on its
// own facade — distinct from world(w) / world_mut(w) — so renderer code
// signals "what's on screen" without a path into mutation.
client.observation_mut(world).unwrap().set_observed_factories(segment_id, &visible_factory_ids);

// Query factory state for rendering
let services = client.services();
if let Some(cache) = services.factory_cache(segment_id) {
    if let Some(entry) = cache.get(factory_id) {
        let status = entry.status();                    // FactoryStatus enum
        let progress = entry.progress(render_tick);     // f32, 0.0 to 1.0
        let power_sat = entry.power_satisfaction();     // u64, 0-1024 scale
        let is_producing = entry.is_producing();        // bool
    }
}
```

**Fluid Buffer Cache** - For animating fluid buffer fill bars:
```rust
// Fluid buffer caches share the factory observation set
client.observation_mut(world).unwrap().set_observed_factories(segment_id, &visible_factory_ids);

let services = client.services();
if let Some(cache) = services.fluid_buffer_cache(segment_id) {
    if let Some(entry) = cache.get(factory_id) {
        // Consumer buffers interpolate fill based on network satisfaction
        let fill = entry.consumer_fill_ratio(0, render_tick);  // Option<f32>, 0.0-1.0
        let level = entry.consumer_level(0, render_tick);      // Option<f32>, mB

        // Producer buffers interpolate drain based on pool drain rate
        let fill = entry.producer_fill_ratio(0, render_tick);  // Option<f32>, 0.0-1.0
    }
}
```

**Note on fluid fill rate pulsing:** In surplus networks (production > consumption), consumer fill rates oscillate with producer activity. When a producer factory is actively cycling, satisfaction exceeds 100% and consumers fill faster than their nominal rate. When the producer goes idle (between cycles or output-blocked), satisfaction drops to ~100% and consumers fill at their nominal rate. This "pulsing" is expected — consumers are never starved, but the surplus delivery concentrates during active periods. If rendering fluid gauges, consider smoothing the displayed fill rate to avoid visible jitter.

**Power Buffer Cache** - For animating charge bars on turrets, station power feet, and similar entities (the segment-resident consumer-agnostic buffer). Observation is segment-scoped:
```rust
// Register which power buffers to observe (after frustum culling)
client.observation_mut(world).unwrap()
      .set_observed_power_buffers(seg, &[buffer_id]);

// Query interpolated charge for rendering; power_buffer_cache(seg) is
// None for a segment with no observations yet (lazy creation).
if let Some(cache) = client.render_view().power_buffer_cache(seg)
    && let Some(entry) = cache.get(buffer_id)
{
    let fill = entry.fill_ratio(render_tick);     // Option<f32>, 0.0-1.0
    let charge = entry.charge(render_tick);       // f32, Joules
    let capacity = entry.capacity();              // CompactEnergy
}
```

**Fluid Network Pool Cache** - For animating tank fill levels. Observation is keyed by **tank refs** (what renderers hold), but the cache is keyed by the **network** each tank resolves to — sibling tanks on the same network share one entry. The tank→network lookup happens on every sync tick, so pipe splits/merges that reassign a tank's network don't strand observation:
```rust
// Register which tanks the camera is looking at (after frustum culling)
client.observation_mut(world).unwrap()
      .set_observed_fluid_tanks(&[tank_a, tank_b]);

// Query interpolated tank fill. Resolve tank → network, then look up the
// cache entry and scale by this tank's capacity.
let network = client.world(world).unwrap().fluid_tank_network(tank_a).unwrap();
let obs = client.observation(world).unwrap();
if let Some(cache) = obs.fluid_network_pool_cache()
    && let Some(entry) = cache.get(network)
{
    let tank_capacity = 10_000;                            // FluidVolume
    let fill_mb = entry.tank_fill(render_tick, tank_capacity);  // f32 mB
    let satisfaction = entry.satisfaction();               // 1.0 = 100%
}
```
The pool rate is signed (positive = filling, negative = draining), sourced from `FluidNetwork::pool_rate_per_tick`, so passive-fill and consumer-drain both interpolate smoothly without freezing in the opposite regime.

**Declarative observation.** Instead of per-segment `set_observed_factories(seg, ids)` calls, you can hand the library a full [`ObservationSet`](../../crates/factory-client/src/world.rs) every frame and it diffs against the current state:
```rust
use factory_client::ObservationSet;

let mut set = ObservationSet::new();
set.factories.extend(visible_factories);          // Vec<FactoryRef>
set.belts.extend(visible_belts);                  // Vec<BeltRef>
set.power_buffers.extend(visible_buffers);        // Vec<PowerBufferRef>
set.fluid_tanks.extend(visible_tanks);            // Vec<FluidTankRef>
client.observation_mut(world).unwrap().set_observation(&set);

// Add-only update (keeps previously observed entries):
client.observation_mut(world).unwrap().extend_observation(&delta_set);

// Drop every observation in this world:
client.observation_mut(world).unwrap().clear_observation();
```
`ObservationSet` is `#[non_exhaustive]`; construct via `new()` / `with_factories()` / `with_belts()` / `with_power_buffers()` / `with_fluid_tanks()` / field updates. Cross-world refs are silently skipped (matches the segment→world validation convention applied throughout the per-world facades).

**Important:** Caches are synced automatically during `tick()` via [dirty-driven sync](#cache-sync--dirty-tracking) — only entries that actually changed this tick are touched. Belt caches sync for the intersection of executed belts and observed belts; factory caches sync for executed/dirty factories and those with power/fluid satisfaction changes (observed only); fluid buffer caches piggyback on factory dirty marks. Router, storage, and station caches sync only for ids set in their respective `dirty_*_bitmap`. Power-buffer caches and fluid network pool caches stay on iterate-all (their state changes every tick).

**Per-kind observation cache table** — factories, belts, fluid tanks (via network), routers, storages, stations, and power buffers all have per-entity observation caches. Add per-kind observation only when a concrete consumer needs it; existing kinds are listed below.

| Kind | Cache | Observation API | Sync model |
|---|---|---|---|
| Belt | `belt_cache` | `observe_belt`, `observe_segment_belts`, `set_observation` | dirty (executed bitmap × observed) |
| Factory | `factory_cache` | `observe_factory`, `set_observed_factories`, `set_observation` | dirty (`executed ∪ dirty_factories`, satisfaction-only fast path) |
| Fluid buffer | `fluid_buffer_cache` | (piggybacks on `observe_factory`) | dirty (factory dirty signal) |
| Router | `router_cache` | `observe_router`, `set_observed_routers`, `set_observation` | dirty (`dirty_routers_bitmap`) |
| Storage | `storage_cache` | `observe_storage`, `set_observed_storages`, `set_observation` | dirty (`dirty_storages_bitmap`) |
| Station | `station_cache` | `observe_station`, `set_observed_stations`, `set_observation` | dirty (`dirty_stations_bitmap`) |
| Power buffer | `power_buffer_cache` | `observe_power_buffer`, `set_observed_power_buffers`, `set_observation` | iterate-all (charges every tick) |
| Fluid network pool | `fluid_network_pool_cache` | `set_observed_fluid_tanks` | iterate-all (always-dirty) |

### Cache sync + dirty tracking

Render caches use **dirty-only sync**: per tick, only entries whose underlying segment state actually changed are re-synced. Per-tick dirty / removed / buffer-ids-changed signals are bundled into a [`CacheTracking`](../../crates/factory-core/src/utils/cache_tracking.rs) substruct on `Segment`. Two sync points fire:

1. **Tick-aligned sync** in `sync_entities` (called once per segment per `tick()` after the sim tick returns): reads the segment's per-kind dirty bitmaps via accessors (`dirty_factories_bitmap`, `dirty_routers_bitmap`, `dirty_storages_bitmap`, `dirty_stations_bitmap`, `dirty_belts_bitmap`) plus `executed_factories_bitmap`, `executed_belts_bitmap`, `satisfaction_changed_bitmap`. Propagates dirty marks into each `EntityCache::dirty` set, drains the set via `sync_dirty_from_segment`, then clears the segment-side bitmaps via `clear_dirty_bitmaps`.
2. **Same-frame sync** in `apply_commit_cache_effects_impl` (fires after every `commit_segment_batch` commit) and in the direct `factory_buffer_push` / `factory_buffer_pull` wrappers: walks every cache-tracking bitmap immediately so mutations (recipe changes, buffer pushes/pulls, player drag-and-drop, fluid attach/detach, power topology changes) are visible to the renderer **without waiting for the next tick**.

Mutation paths in `factory-core` call `Segment::mark_<kind>_dirty(id)` (which delegates to the corresponding `CacheTracking` helper). Arena `wake()` / `remove()` methods take `Option<&mut CacheTracking>` and fold the dirty mark into the operation — so most mutation paths get the dirty mark for free without an explicit `mark_*` call. Sim execution sets dirty too where appropriate (e.g. `wake_storage_neighbors` marks dirty on transition; `execute_router_batch` marks dirty when routing actually moves items). The bitmaps survive `prepare_sync_bitmaps` (resize-not-clear) so mutation-time bits persist through the tick until consumed by `sync_entities`.

**Why a separate `dirty_factories_bitmap` from `executed_factories_bitmap`?** The latter is the execution dispatch table — `batch_exec.rs` takes ownership of it as `due_factory_set` to gate which factories actually run. Setting it from mutation paths would spuriously trigger factory execution. The two bitmaps are read together by `sync_entities` (full sync = `executed ∪ dirty_factories`) but populated by disjoint code paths.

**Server-only builds** (binaries depending only on `factory-server`, not `factory-client`) compile every `CacheTracking` mutator to a no-op via the `client-cache-tracking` feature gate. The 12 `PackedBitmap` headers stay on the struct unconditionally (~288 bytes/segment) but no per-tick / per-mutation work runs.

## Universe Usage (Direct Simulation)

The closed core has no self-driving tick — the per-tick driver is `factory_drone::SpatialSim` (or the multi-addon `CompositionDriver`), paired with the core `Universe`:

```rust
let mut universe = Universe::new_sequential();
let mut spatial = SpatialSim::new();   // factory_drone — drives the tick
let world = universe.add_world(WorldCoords::default());

// Power setup — power lives per-world; route through WorldMut.
let power_node_local = universe.world_mut(world).unwrap().add_power_node();
let power_node = PowerNodeRef::new(world, power_node_local);
let network = universe.world(world).unwrap().network_for_node(power_node).unwrap();
let pg = universe.world_mut(world).unwrap().add_passive_generator(1000);
universe.world_mut(world).unwrap().attach_passive_generator(pg, power_node)?;

// Add segment — segments are owned by a world.
let segment_id = universe.add_segment(world, segment)?;

// Run simulation
for _ in 0..100 {
    spatial.tick(&mut universe);  // One tick
}

// Query state via the WorldRef facade.
let items = universe.world(world).unwrap()
    .storage_item_count(StorageRef::new(segment_id, storage_id))?;
let satisfaction = universe.world(world).unwrap()
    .power_satisfaction(network);   // u64, 0-1024 (1024 = 100%)
```

## Segment Mutation (Runtime Changes)

**Preferred for gameplay mutations (listen-host):** submit a `LocalClientRequest::Mutation(SegmentMutationRequest { ... })` through `ListenHost::tick`. Routes the mutation through the authoritative server pipeline, produces `SegmentMutationAccepted`/`SegmentMutationApplied`/`SegmentMutationRejected`/`Cancelled` events at the local-client boundary, and exercises the same code path networked clients use. See [networking.md](networking.md) for the full listen-host loopback semantics.

**Preferred for setup-time fixture construction:** build a `SegmentMutationBatch` outside the segment lock and submit it via `ListenHost::commit_segment_batch(segment, batch)` (host-side, infers world) or `NetworkedClient::world_mut(world).unwrap().commit_segment_batch(segment, batch)` (raw client-side). Both forms mutate the shared universe directly and prune render caches for removed entities. Appropriate for building the initial universe before gameplay starts or for tests that need a specific starting state. Using `Universe::commit_segment_batch()` directly (via a raw `&mut Universe`) bypasses cache invalidation and should only appear in factory-core internals.

Build the batch imperatively, then submit it as one transaction. `?` propagation works across construction, helper functions can take `&mut SegmentMutationBatch`, and the segment `Mutex` is never held during user code:

```rust
// Build outside any segment lock.
let mut batch = SegmentMutationBatch::new();
let factory = batch.add_factory(FactorySpec {
    ticks_per_cycle: 60,
    inputs: vec![(ItemType(1), 1)],
    outputs: vec![(ItemType(2), 1)],
    power_role: PowerRole::consumer(100),
    power_node_id: Some(power_node),
});
let storage = batch.add_storage(StorageSpec {
    capacity: 1000,
    ..Default::default()
});
batch.add_edge(PendingEdgeSpec {
    from: BeltEndpointRef::pending_factory(factory, 0),
    to:   BeltEndpointRef::pending_storage(storage),
    belt_length: 512,
    belt_speed: 64,
});

// Submit as one transaction. Returns Option<Result<CommitResult, CommitFailures>>;
// None means the segment isn't in this universe/world.
let commit = host.commit_segment_batch(segment_id, batch).unwrap()?;
let real_factory: FactoryId = commit.factory(factory).unwrap();
```

Immediate ops that need a segment borrow (`storage_set_slot`, `factory_buffer_push/pull`, `wake_belt`, etc.) live on `SegmentMutation` and are reached via `Segment::begin_mutation()` from inside `factory-core` tests/builders. Game code should not need them; submit equivalent queued ops on `SegmentMutationBatch` instead.

### Router Mutation

Routers can be created, connected, and disconnected at runtime:

```rust
let mut batch = SegmentMutationBatch::new();
let router = batch.add_router(RouterSpec {
    priority_input_count: 1,
    rr_input_count: 0,
    priority_output_count: 0,
    rr_output_count: 1,
});

batch.add_edge(PendingEdgeSpec {
    from: BeltEndpointRef::Connected(ConnectionTarget::storage(storage_id)),
    to: BeltEndpointRef::pending_router_priority(router),
    belt_length: 1280, belt_speed: 128,
});
batch.add_edge(PendingEdgeSpec {
    from: BeltEndpointRef::pending_router_rr(router),
    to: BeltEndpointRef::Connected(ConnectionTarget::storage(dest_id)),
    belt_length: 1280, belt_speed: 128,
});
universe.commit_segment_batch(segment_id, batch).unwrap()?;

// Connect an existing dangling belt to an existing router at runtime
let mut mutation = segment.begin_mutation();
mutation.connect_belt_to_router(belt_id, BeltEnd::Front, router_id, RouterPortSlot::append(RouterPortKind::RoundRobin));
let result = mutation.commit(&registry).unwrap();

// Disconnect reports any items lost from the connection buffer
let mut mutation = segment.begin_mutation();
mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
let result = mutation.commit(&registry).unwrap();
if result.item_loss.has_losses() {
    // result.item_loss.router_buffers contains (RouterId, Stack) pairs
}
```

### Commit Semantics

`SegmentMutation::commit(&registry)` returns `Result<CommitResult, CommitFailures>`. Every op in the batch runs independently: ops that succeed apply to the segment, ops that fail directly land in `failures` with `FailureKind::Direct`, and ops whose pending ref depends on an earlier failed add cascade as `FailureKind::DependencyFailed`. The segment always ends in a valid state — partial on `Err`, fully-committed on `Ok`.

- `Ok(CommitResult)` — every op committed; the result carries id-mappings, affected factories, item-loss, etc.
- `Err(CommitFailures)` — at least one op failed. `CommitFailures::failures` lists every per-op failure; `CommitFailures::partial_result` is the `CommitResult` for the ops that *did* commit (used by clients to construct inverse-op batches or to sync caches).

`?` propagates `CommitFailures` directly; `.unwrap()` panics with a `Display`-formatted summary of every direct failure. Tests that want the root cause can use `cf.expect_direct() -> &MutationError`, which panics if the batch had only dependency cascades (shouldn't happen in well-formed test fixtures).

**Entity-cap failures.** A segment-local id space holds 65,535 entities per family (`factory_types::SEGMENT_LOCAL_ID_CAP`; `u16::MAX` is the `NONE` sentinel). An add that would exceed it fails *per-op* with `MutationError::EntityCapExceeded { kind: EntityKind }` (`FailureKind::Direct`) — the batch continues, the segment stays valid, nothing partial is minted. On the wire this rides `AppliedSegmentMutation::operation_failures` with a structured `OperationFailureInfo.detail: Some(SegmentMutationErrorKind::EntityCapExceeded { kind })` (assert on `detail`, not the `reason` string). Gate placement client-side by reading `segment_entity_counts(seg)` before submitting — see [Segment-local entity cap](architecture.md#segment-local-entity-cap) for the full contract.

The **wire protocol** layer (server `apply_single_mutation`) wraps the result into `AppliedSegmentMutation::operation_failures`, also typed with `FailureKind::Direct` vs `FailureKind::DependencyFailed`. Clients that want all-or-nothing submission pre-validate locally (see [Speculative / pre-submit validation](#speculative--pre-submit-validation) below) and treat any non-empty `operation_failures` on the response as a full-batch failure themselves.

```rust
let mut mutation = segment.begin_mutation();
let f1 = mutation.add_factory(spec_a);
let f2 = mutation.add_factory(spec_b); // might fail (e.g., bad config)
let belt = mutation.add_edge(PendingEdgeSpec {
    from: BeltEndpointRef::pending_factory(f2, 0),
    to: BeltEndpointRef::Dangling,
    belt_length: 1000, belt_speed: 10,
});
match mutation.commit(&registry) {
    Ok(result) => { /* every op committed; use result.id_mappings, etc. */ }
    Err(cf) => {
        // If f2 failed, the belt referencing it is automatically skipped
        // with FailureKind::DependencyFailed.
        for (op_index, failure) in &cf.failures {
            match failure.kind {
                FailureKind::Direct => { /* this op itself failed */ }
                FailureKind::DependencyFailed => { /* a dependency failed */ }
            }
        }
        // cf.partial_result is the CommitResult for ops that did commit.
    }
}
```

### Speculative / pre-submit validation

Consumers that want to check whether a batch *would* apply — e.g. to gate ghost placement, drive a "valid / invalid" highlight, or catch obvious authoring errors before hitting the wire — should use the ref validators, not a dry-run of the apply pipeline. The library does not ship a dedicated `dry_run`; the apply pipeline runs exactly once, on the server, and clients lockstep-mirror it locally. The validators below are the blessed speculative-check path:

| Family | Entry point | Return |
|---|---|---|
| Segment mutations | `Universe::validate_wire_ops(segment, &ops)` | `Result<(), WireValidationError>` (first failure) |
| Segment mutations, all failures | `Universe::collect_wire_validation_failures(segment, &ops)` | `Vec<WireValidationError>` |
| Power topology | `validate_power_topology_ops(&world_ref, &ops)` | `Result<(), (op_index, WorldMutationErrorKind)>` |

Reach them from a `ClientWorldRef` via `client.world(id)?.universe().validate_wire_ops(...)` or the free `validate_power_topology_ops(&world_ref, ...)`. Both are read-only, allocation-free in the happy path, and share their checks with the server's ingress — whatever they accept on the client's mirror of `Universe` will also pass server ingress, modulo races.

**`WorldMutator::request_power_topology` already runs `validate_power_topology_ops` for you** and returns `WorldMutationError::InvalidPowerTopology` on failure — you only need to call the validator manually for pre-submit / ghost-time checks. `request_segment` does **not** pre-validate the mutation-family ops today (other than the cross-world segment check); ghost-time callers must invoke `Universe::validate_wire_ops` explicitly.

**What they catch:**
- Stale `*IdRef::External { id, generation }` (ABA via per-array generation sidecars).
- Cross-world refs (segment not in the request's world; entities not in the world the request targets).
- Pending-ref bounds (a `Pending(N)` that outruns the batch's `Add{Kind}` count).
- Structural double-moves within one batch (double-Connect / double-Attach / double-Detach on the same endpoint, via the in-batch attach-map projection).
- Monotonic existence for `PowerNodeId`.

**What they do NOT catch:**
- `PendingInScheduled { handle, op_index }` cross-batch refs. Both validators deliberately skip these the same way they skip intra-batch `Pending(N)` — ref validity is a resolver concern, not an ingress concern. Cross-batch unresolvability surfaces at apply time (see *Cross-batch refs* below).
- Apply-time cascade failures (a dependency op fails, so its dependent op reports `DependencyFailed`). These surface at apply time in `AppliedSegmentMutation::operation_failures`, not at validation.
- Races from concurrently-applied batches that invalidate a ref between your validator call and server ingress. The server re-runs the same validators pre-schedule and pre-apply, so these surface as a `SegmentMutationRejected` or as per-op `operation_failures`.
- Anything positional, spatial, or visual. The library has no factory positions; collision, road-clearance, blueprint-footprint etc. are consumer-layer concerns.

#### Cross-batch refs: wait for the server ack

Two separate timing constraints kick in as soon as batch 2 references entities allocated by batch 1 via `PendingInScheduled { handle, op_index }`:

1. **Construction.** The client does not pick the handle — the server does, at batch 1's ingress. The client learns the value only when the `SegmentMutationScheduled` broadcast for batch 1 arrives as `ClientOutput::SegmentMutationScheduled { handle: h, .. }` matched by `request_id`. Batch 2 literally cannot be built until that event lands.
2. **Local resolution.** The handle-to-`AppliedMappings` lookup used to rewrite `PendingInScheduled` → `Existing { id, generation }` lives in the client's `handle_mappings` mirror, which is only populated when batch 1 *applies locally* (at its `apply_at_tick`), not when it's scheduled. `validate_wire_ops` / `validate_world_ops` skip `PendingInScheduled` refs, so they will not error even if `h` is still unknown — but a consumer that wants full pre-submit coverage can run the resolver itself via `factory_protocol::resolver::resolve_cross_batch_refs(&mut ops_copy, &handle_mappings, segment_id)` against the mirror; that pass returns `UnresolvedHandle` failures for refs whose handle isn't known yet, plus `CrossSegmentRef` / `CrossScopeRef` for refs that resolve into a different segment or non-segment scope (§6.3).

Correct ordering for a two-batch submission:

1. Client submits batch 1 via `WorldMutator::request_segment` (or `request_power_topology`).
2. Client waits for `ClientOutput::SegmentMutationScheduled { handle: h, .. }` for batch 1's `request_id`. This is the earliest point at which batch 2's `PendingInScheduled { handle: h, .. }` ref can be constructed.
3. Client constructs and submits batch 2 referencing `h`. Submission is safe now — `validate_wire_ops` passes (skips the ref), and the server's own resolver + `handle_index` will resolve `h` at batch 2's apply tick regardless of whether batch 1 has applied on the client yet.
4. If the client wants *local* pre-submit confirmation that `h` is resolvable, it additionally waits for `ClientOutput::SegmentMutationApplied` for batch 1 before running `resolve_cross_batch_refs` against its mirror. This is an extra RTT vs. step 3 and is only worthwhile for rare workloads that want to avoid a post-apply `UnresolvedHandle` surface.

Intra-batch refs (`PendingInBatch(N)`) have no such constraint — they resolve against the batch itself, so a single submission can freely self-reference without waiting for anything.

## Test Setup with Builders

```rust
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_types::WorldCoords;

#[test]
fn production_chain() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());

    // Power — power lives per-world, route through the WorldMut facade.
    let power_node = {
        let mut w = universe.world_mut(world).unwrap();
        let local = w.add_power_node();
        let pg = w.add_passive_generator(1000);
        w.attach_passive_generator(pg, PowerNodeRef::new(world, local)).unwrap();
        PowerNodeRef::new(world, local)
    };

    // Slot limit config for storages (session-scoped, still flat).
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segment with builder pattern. `build_for_world` snapshots
    // the world's coordinate space so cross-world drone routing works.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 60)
            .with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            60,
        ).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factories(0, 0, 1, 0)  // factory 0 output 0 → factory 1 input 0
        .connect_factory_to_storage(1, 0)  // factory 1 → storage 0
        .build_for_world(&universe, world);

    let segment_id = universe.add_segment(world, segment).unwrap();

    // Run and verify
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let count = universe.world(world).unwrap()
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(count > 0);
}
```

## Builder Convenience Methods

`SegmentBuilder` has helpers for common patterns:

```rust
SegmentBuilder::new()
    // Linear chain: 0 → 1 → 2 → 3
    .connect_chain(&[0, 1, 2, 3])

    // Fan-out: factory 0 output 0 → factories 1, 2, 3
    .connect_one_to_many(0, 0, &[1, 2, 3])

    // Fan-in: factories 0, 1 → factory 2
    .connect_many_to_one(&[0, 1], 2)

    // Splitter: source → router → destinations
    .splitter(source_factory, router_id, &[dest1, dest2])

    // Merger: sources → router → destination
    .merger(&[src1, src2], router_id, dest_factory)

    // Balancer: sources ↔ router ↔ destinations
    .balancer(&[src1, src2], router_id, &[dest1, dest2])
```

## Quick Reference: Common Operations

Game clients use `NetworkedClient` (or its single-process wrapper `ListenHost`) for all mutations. On a raw `NetworkedClient` every world-scoped operation routes through one of three per-world facades reached from the top-level entry points:

- `client.world(w).unwrap().foo(...)` — read-only world-scoped queries (`ClientWorldRef`, derefs to core `WorldRef`).
- `client.world_mut(w).unwrap().foo(...)` — world-scoped mutations with automatic render-cache invalidation (`ClientWorldMut`).
- `client.observation(w).unwrap().foo(...)` / `client.observation_mut(w).unwrap().foo(...)` — observation reads/writes (`ObservationRef` / `ObservationMut`); deliberately decoupled from mutation.

The handful of session-scoped APIs that are not world-scoped (research, drone-network registry, slot-limit / stack-size configs, APB cache + observation) stay flat on `NetworkedClient`. APB observation is a known follow-up to fold into per-world observation.

`ListenHost` exposes flat forwarders that take `world: WorldId` as the first argument (or infer it from a `*Ref` parameter); internally each forwarder routes through `client.world_mut(world)`. Use the listen-host form in single-process / single-player code; use the raw-`NetworkedClient` form in tests and in networked-client code.

| Operation | Crate | API |
|-----------|-------|-----|
| Create listen-host game | factory-host | `ListenHost::new()` |
| Run one tick | factory-host | `client.tick(vec![])` (or with `LocalClientRequest`s) |
| Run one tick (direct) | factory-drone | `spatial.tick(&mut universe)` (`SpatialSim` paired with the core `Universe`; the core has no self-driving tick) |
| Get current tick | both | `client.current_tick()` / `universe.current_tick()` |
| Assigned worlds (post-welcome) | factory-client | `client.assigned_worlds()` → `&[WorldId]`; single-world fixtures use `client.assigned_worlds()[0]` (standalone clients / `ListenHost::new()` pre-populate `WorldId(0)`) |
| Add segment (auto-ID) | factory-client | `client.world_mut(world).unwrap().add_segment(seg)` |
| Insert segment (fixed ID) | factory-client | `client.world_mut(world).unwrap().insert_segment(id, seg)` |
| Remove segment | factory-client | `client.world_mut(world).unwrap().remove_segment(id)` |
| **Power topology (wire)** — game clients | factory-client | `client.world_mut(world).unwrap().mutations().request_power_topology(vec![PowerTopologyOp::...])` (see `PowerTopologyOp` variants: `AddPowerNode`, `RemovePowerNode`, `ConnectPowerNodes`, `DisconnectPowerNodes`, `AttachToPowerNode`, `DetachFromPower`, `AddPassiveGenerator`, `RemovePassiveGenerator`, `AttachPassiveGenerator`, `DetachPassiveGenerator`, `AddEnergyBuffer`, `RemoveEnergyBuffer`, `AttachEnergyBuffer`, `DetachEnergyBuffer`, `AddPassiveConsumer`, `RemovePassiveConsumer`, `AttachPassiveConsumer`, `DetachPassiveConsumer`, `SetPassiveConsumerPower`, `AttachPowerBuffer`, `DetachPowerBuffer`) |
| **Power topology (listen-host setup)** — single-process | factory-host | `client.add_power_node(w)`, `client.remove_passive_generator(w, id)`, `client.add_passive_generator(w, out)`, `client.attach_passive_generator(id, node)`, `client.attach_to_power_node(entity, node)`, `client.detach_from_power(w, entity)`, `client.attach_power_buffer(buffer, gen, node)`, `client.detach_power_buffer(w, buffer, gen)`, `client.connect_power_nodes(a, b)`, `client.disconnect_power_nodes(a, b)` |
| Add power cycle | factory-core | `universe.add_power_cycle(cycle)` |
| Mutate segment | factory-client | `client.world_mut(world).unwrap().commit_segment_batch(id, batch)` |
| Query power satisfaction | factory-client | `client.world(world).unwrap().power_satisfaction(network)` |
| Query network stats | factory-client | `client.world(world).unwrap().network_stats(network)` |
| Query node stats | factory-client | `client.world(node.world).unwrap().power_node_stats(node)` |
| Find network for node | factory-client | `client.world(node.world).unwrap().network_for_node(node)` |
| Find network for entity | factory-client | `client.world(world).unwrap().network_for_entity(entity)` |
| List nodes in network | factory-client | `client.world(network.world).unwrap().nodes_in_network(network)` |
| List entities on node | factory-client | `client.world(node.world).unwrap().entities_on_node(node)` |
| Query factory status | factory-client | `client.world(world).unwrap().factory_status(f)` |
| Query factory power | factory-client | `client.world(world).unwrap().factory_satisfaction(f)` |
| Query factory network stats | factory-client | `client.world(world).unwrap().factory_network_stats(f)` |
| Query factory power delivered | factory-client | `client.world(world).unwrap().factory_power_delivered(f)` |
| Query factory count | factory-client | `client.world(world).unwrap().factory_count(SegmentId)` |
| Query belt count | factory-client | `client.world(world).unwrap().belt_count(SegmentId)` |
| Query storage count (entities) | factory-client | `client.world(world).unwrap().storage_count(SegmentId)` |
| Query router count | factory-client | `client.world(world).unwrap().router_count(SegmentId)` |
| Query storage items | factory-client | `client.world(world).unwrap().storage_item_count(s)` |
| Query storage info | factory-client | `client.world(world).unwrap().storage_info(s)` |
| Set storage slot | factory-client | `client.world_mut(world).unwrap().storage_set_slot(s, index, Stack)` |
| Take storage slot | factory-client | `client.world_mut(world).unwrap().storage_take_slot(s, index)` |
| Push stacks to storage | factory-client | `client.world_mut(world).unwrap().storage_push_stacks(s, &[Stack])` |
| Pull from storage | factory-client | `client.world_mut(world).unwrap().storage_pull(s, max_stacks, stack_size)` |
| Query factory buffers | factory-client | `client.world(world).unwrap().factory_buffer_info(f)` |
| Query fluid buffers (cached) | factory-client | `FluidBufferCacheEntry` via `client.world(world).unwrap().fluid_buffer_cache(segment)` |
| Push to factory buffer | factory-client | `client.world_mut(world).unwrap().factory_buffer_push(f, ConnectionBufferId, Stack)` |
| Pull from factory buffer | factory-client | `client.world_mut(world).unwrap().factory_buffer_pull(f, ConnectionBufferId, count)` |
| Set storage mode | factory-client | `client.world_mut(world).unwrap().set_storage_mode(s, mode)` |
| Get slot limit config ID | factory-client | `client.world(world).unwrap().storage_slot_limit_config_id(s)` |
| Set slot limit config ID | factory-client | `client.world_mut(world).unwrap().set_storage_slot_limit_config_id(s, cfg)` |
| Add slot limit config | factory-client | `client.add_slot_limit_config(SlotLimitConfig)` (session-scoped, stays flat) |
| Get stack size config | factory-client | `client.stack_size_config()` / `client.stack_size_config_mut()` (session-scoped) |
| Query router topology | factory-client | `client.world(world).unwrap().router_info(r)` |
| **Research** (session-scoped — flat) | | |
| Drain research | factory-client | `client.drain_research()` |
| Query research | factory-client | `client.research_points(ResearchTypeId)` |
| Set research cap | factory-client | `client.set_research_cap(ResearchTypeId, u64)` |
| Remove research cap | factory-client | `client.remove_research_cap(ResearchTypeId)` |
| Query research cap | factory-client | `client.research_cap(ResearchTypeId)` |
| Query all research caps | factory-client | `client.research_caps()` |
| Check if capped | factory-client | `client.is_research_capped(ResearchTypeId)` |
| **Fluid Networks** | | |
| List fluid networks | factory-client | `client.world(world).unwrap().fluid_network_ids()` → `Vec<FluidNetworkRef>` |
| Fluid satisfaction | factory-client | `client.world(world).unwrap().fluid_satisfaction(network)` |
| Fluid pool level | factory-client | `client.world(world).unwrap().fluid_pool_level(network)` |
| Fluid network stats | factory-client | `client.world(world).unwrap().fluid_network_stats(network)` |
| Flush fluid network | factory-client | `client.world_mut(world).unwrap().flush_fluid_network(network)` |
| **Fluid Nodes** | | |
| Add fluid node | factory-client | `client.world_mut(world).unwrap().add_fluid_node(segment_id)` → `(FluidNodeRef, FluidNetworkRef)` |
| Remove fluid node | factory-client | `client.world_mut(world).unwrap().remove_fluid_node(node)` |
| Connect fluid nodes | factory-client | `client.world_mut(world).unwrap().connect_fluid_nodes(a, b)` |
| Disconnect fluid nodes | factory-client | `client.world_mut(world).unwrap().disconnect_fluid_nodes(a, b)` |
| List nodes in network | factory-client | `client.world(world).unwrap().fluid_nodes_in_network(network)` |
| List entities on node | factory-client | `client.world(world).unwrap().entities_on_fluid_node(node)` |
| List entities in network | factory-client | `client.world(world).unwrap().entities_in_fluid_network(network)` |
| **Fluid Tanks** | | |
| Add tank | factory-client | `client.world_mut(world).unwrap().add_tank(node, capacity)` |
| Remove tank | factory-client | `client.world_mut(world).unwrap().remove_tank(segment_id, tank_id)` |
| **Fluid Sources** | | |
| Add passive source | factory-client | `client.world_mut(world).unwrap().add_passive_fluid_source(segment_id, rate)` |
| Attach passive source | factory-client | `client.world_mut(world).unwrap().attach_passive_fluid_source(segment_id, source_id, node)` |
| Detach passive source | factory-client | `client.world_mut(world).unwrap().detach_passive_fluid_source(segment_id, source_id)` |
| Remove passive source | factory-client | `client.world_mut(world).unwrap().remove_passive_fluid_source(segment_id, source_id)` |
| **Fluid Factory Ports** | | |
| Connect fluid input | factory-client | `client.world_mut(world).unwrap().connect_fluid_input(factory, port, source)` |
| Connect fluid output | factory-client | `client.world_mut(world).unwrap().connect_fluid_output(factory, port, tank)` |
| Connect factory fluid ports | factory-client | `client.world_mut(world).unwrap().connect_factory_fluid_ports(factory, tank, port_map)` |
| Disconnect fluid input | factory-client | `client.world_mut(world).unwrap().disconnect_fluid_input(factory, port)` |
| Disconnect fluid output | factory-client | `client.world_mut(world).unwrap().disconnect_fluid_output(factory, port)` |
| Query fluid buffers (cached) | factory-client | `FluidBufferCacheEntry` via `client.world(world).unwrap().fluid_buffer_cache(segment)` |
| **Drone Networks** (session-scoped — flat) | | |
| Add drone network | factory-client | `client.add_drone_network()` |
| Add drone network (with config) | factory-client | `client.add_drone_network_with_config(config_id)` |
| Drone network count | factory-client | `client.drone_network_count()` |
| Add transport cost config | factory-client | `client.add_transport_cost_config(config)` |
| Set transport cost config | factory-client | `client.set_transport_cost_config(id, config)` |
| Set network transport config | factory-client | `client.set_drone_network_transport_cost_config(net, cfg)` |
| **Stations** (world-scoped) | | |
| Set station coords | factory-client | `client.world_mut(world).unwrap().set_station_coords(station, coords)` |
| Get station coords | factory-client | `client.world(world).unwrap().station_coords(station)` |
| Set drone count (wire op) | factory-client | `client.world_mut(world).unwrap().mutations().request_spatial_segment(segment_id, vec![SpatialSegmentOp::SetStationDroneCount { station: StationWireRef { id, generation }, mode, change: DroneCountChange::Set(count) }])` — the wire op lives at `factory_drone::mutation::SpatialSegmentOp::SetStationDroneCount` (re-exported from `factory_drone_protocol::mutation` for API parity). The client convenience wrapper mirrors `request_segment` / `request_power_topology`; the server side runs the schedule/broadcast/apply pipeline, and the listen-host loopback is `LocalClientRequest::SpatialMutation` → `LocalClientEvent::SpatialMutation{Accepted,Rejected,Applied}`. Direct in-process callers (tests, single-process embedders) use the pub `SpatialSim::apply_station_drone_count_change` seam. |
| **Energy Buffers** | | |
| Energy buffer lifecycle (wire) | factory-client | `client.world_mut(world).unwrap().mutations().request_power_topology(vec![PowerTopologyOp::AddEnergyBuffer { capacity }, PowerTopologyOp::RemoveEnergyBuffer { id }, PowerTopologyOp::AttachEnergyBuffer { id, node }, PowerTopologyOp::DetachEnergyBuffer { id }])` |
| Query buffer info | factory-client | `client.world(world).unwrap().energy_buffer_info(id)` |
| Query buffer charge | factory-client | `client.world(world).unwrap().energy_buffer_charge(id)` |
| **Rendering** | | |
| Render belt items | factory-client | `client.render_view().belt_cache(seg)` |
| Render factories | factory-client | `client.render_view().factory_cache(seg)` |
| Render fluid buffers | factory-client | `client.services().fluid_buffer_cache(seg)` |
| Observe factories (per world) | factory-client | `client.observation_mut(world).unwrap().set_observed_factories(seg, &ids)` |
| Observe belts (per segment) | factory-client | `client.observation_mut(world).unwrap().observe_segment_belts(seg)` (all) or `.observe_belt(seg, id)` |
| Observe by declarative set | factory-client | `client.observation_mut(world).unwrap().set_observation(&set)` where `set: ObservationSet` |
| Observe power buffers (per segment) | factory-client | `client.observation_mut(world).unwrap().set_observed_power_buffers(seg, &[id])` |
| Observe fluid tanks (per world, cached per network) | factory-client | `client.observation_mut(world).unwrap().observe_fluid_tank(tank_ref)` |
| Render power buffers (per segment) | factory-client | `client.render_view().power_buffer_cache(seg)?.get(id)` |
| **Testing** | | |
| Build test segment | factory-core | `SegmentBuilder::new()...build_for_world(&universe, world)` |
