# API Usage Best Practices

**Prefer high-level APIs over direct internal access.** The library has a four-layer hierarchy:

```
ClientSubsystem (factory-client)  ← Game engine integration, rendering caches
       │
       ▼
    Universe (factory-core)       ← Global state: research, registries, drone networks,
       │                             current_tick, ThreadPool, worlds: DenseMap<WorldId, World>
       ▼
    World (factory-core)          ← Power-closed segment group: segments + power networks
       │                             + power SoA arrays + power_cycles + WorldCoords
       ▼
   Segment (factory-core)         ← Self-contained simulation unit (factories, belts, fluid, ...)
```

**Universe owns Worlds.** A `World` is a power-closed segment group. Cross-World power connections are a type error. Each `Universe::new()` creates a default world at `WorldId(0)`; additional worlds come from `Universe::add_world(coords)`. Most public APIs on Universe forward to the default world for backward-compatible single-World code.

## Layer Selection Guide

**Game clients should only depend on `factory-client`.** It re-exports `factory_core` and `factory_types` so game crates never need those as direct dependencies. All mutations should go through `ClientSubsystem`, which keeps render caches in sync. Use `client.universe()` for read-only queries only.

| Goal | Use This Layer | Example Method |
|------|----------------|----------------|
| Single-process / game engine integration | `factory-host` | `ListenHost::new()`, `tick(inputs)`, `belt_cache_mut()` |
| All mutations (game client) | `ClientSubsystem` | `mutate_segment()`, `add_power_node()`, `add_segment()` |
| Add/remove segments | `ClientSubsystem` | `add_segment()`, `insert_segment()`, `remove_segment()` |
| Power infrastructure | `ClientSubsystem` | `add_power_node()`, `add_passive_generator()`, `attach_passive_generator()` |
| Fluid networks | `ClientSubsystem` | `add_fluid_node(segment_id)`, `connect_fluid_nodes(a, b)`, `add_tank(node, capacity)` |
| Drone networks | `ClientSubsystem` | `add_drone_network()`, `set_station_coords()` |
| Energy buffers | `ClientSubsystem` | `add_energy_buffer()`, `attach_energy_buffer()` |
| Research accumulation | `ClientSubsystem` | `drain_research()`, `research_points()` |
| Research caps | `ClientSubsystem` | `set_research_cap()`, `remove_research_cap()`, `is_research_capped()` |
| Query entity counts | `ClientSubsystem` | `factory_count()`, `belt_count()`, `storage_count()` |
| Query via universe (read-only) | `client.universe()` | `segment_count()`, `segment_ids()` |
| Add entities at runtime | `ClientSubsystem` | `mutate_segment()` → `SegmentMutation` |
| Build test segments | `SegmentBuilder` | `factory()`, `storage()`, `connect_factories()` |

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
// Use Universe query API
let stats = universe.factory_network_stats(FactoryRef::new(segment_id, factory_id))?;
```

## ListenHost Usage (Single-Player / Game Engines)

`ListenHost` is the single-process deployment that hosts both the authoritative server and an in-process local client against a shared `Universe`. It replaces the old "offline" `ClientSubsystem::new_offline()` shortcut and exercises the same server pipeline that networked play uses, so single-player and multiplayer behave identically.

```rust
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};

// Create a listen-host game.
let mut client = ListenHost::new();

// Setup-time: build the initial shared universe (segments, power, fluid, …).
// These are direct forwarders — they mutate the shared `Universe` before any
// gameplay starts. For gameplay mutations (the player placing a factory),
// use `LocalClientRequest::Mutation` via `tick` instead.
let segment_id = client.add_segment(segment)?;
let power_node = client.add_power_node();
let generator = client.add_passive_generator(10_000);
client.attach_passive_generator(generator, power_node)?;

// Game loop
loop {
    // Collect any per-tick requests (mutations the player is submitting
    // this frame, resync requests, etc.). Empty vec is the common case.
    let inputs = drain_player_actions_this_frame();

    // Run one tick (32 TPS). Routes the inputs through the authoritative
    // server pipeline, runs `Universe::run`, routes commits into the client
    // cache layer, and returns the events addressed to the local client.
    let events: Vec<LocalClientEvent> = client.tick(inputs);

    for event in events {
        match event {
            LocalClientEvent::MutationAccepted { request_id, apply_at_tick } => {
                // Optionally show a pending-placement ghost until apply_at_tick.
            }
            LocalClientEvent::MutationApplied(applied) => {
                // Rebind any pending IDs from `applied.id_mappings`.
            }
            LocalClientEvent::MutationRejected { request_id, error } => {
                // Show placement failure feedback.
            }
            LocalClientEvent::TickCompleted { tick } => {
                // Per-tick hook (render, audio, …).
            }
        }
    }

    // Render with interpolation
    let render_tick = RenderTick::new(client.current_tick(), frame_fraction);
    if let Some(cache) = client.services_mut().belt_cache_mut(segment_id) {
        let distances = cache.get_mut(belt_id).distances(render_tick);
        // Use distances for smooth item animation
    }
}
```

### Setup-time vs gameplay mutations

`ListenHost` exposes two families of mutators, and the distinction matters:

- **Setup-time direct forwarders** (`add_segment`, `add_slot_limit_config`, `add_power_node`, `add_passive_generator`, `add_fluid_node`, …): mutate the shared `Universe` directly. Use these when building the initial universe before gameplay starts.
- **Gameplay mutations** via `LocalClientRequest::Mutation(MutationRequest { ... })` through `tick`: route through the authoritative server pipeline under the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, produce `MutationScheduled` / `MutationApplied` / `MutationRejected` events, and exercise the exact code path a networked client would. Use this for anything the player does during play.

Mixing the two is allowed but intentional: setup-time mutators are for "build the starting universe," not for "the player placed a factory."

## Rendering Caches

The client provides caches for smooth rendering with sub-tick interpolation:

**Belt Cache** - For animating items on belts:
```rust
let render_tick = RenderTick::new(client.current_tick(), frame_fraction);
let services = client.services_mut();

if let Some(cache) = services.belt_cache_mut(segment_id) {
    // Get interpolated item distances along belt
    let distances = cache.get_mut(belt_id).distances(render_tick);
    for (distance, item_type) in distances {
        // Render item at `distance` along belt path
    }
}
```

**Factory Cache** - For animating factory progress bars:
```rust
// Register which factories to observe (culling)
services.set_observed_factories(segment_id, &visible_factory_ids);

// Query factory state for rendering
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
services.set_observed_factories(segment_id, &visible_factory_ids);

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

**Active Power Buffer Cache** - For animating charge bars on turrets and similar entities:
```rust
// Register which active power buffers to observe (after frustum culling)
client.set_observed_active_power_buffers(&[buffer_id]);

// Query interpolated charge for rendering
if let Some(entry) = client.active_power_buffer_cache().get(buffer_id) {
    let fill = entry.fill_ratio(render_tick);     // Option<f32>, 0.0-1.0
    let charge = entry.charge(render_tick);       // f32, Joules
    let capacity = entry.capacity();              // Energy
}
```

**Important:** Caches are synced automatically during `tick()`. Belt caches sync for executed belts; factory caches sync for executed factories and those with power/fluid satisfaction changes. Fluid buffer caches sync alongside factory caches for the same set of observed factories. Active power buffer caches sync for all observed buffers every tick.

## Universe Usage (Direct Simulation)

```rust
let mut universe = Universe::new_sequential();

// Power setup
let power_node = universe.add_power_node();
let network_id = universe.network_for_node(power_node).unwrap();
let pg = universe.add_passive_generator(1000);
universe.attach_passive_generator(pg, power_node)?;

// Add segment
let segment_id = universe.add_segment(segment)?;

// Run simulation
for _ in 0..100 {
    let woken = universe.run();  // One tick
}

// Query state via Universe APIs
let items = universe.storage_item_count(StorageRef::new(segment_id, storage_id))?;
let satisfaction = universe.power_satisfaction(network_id)?;  // 0-1024 (1024 = 100%)
```

## Segment Mutation (Runtime Changes)

**Preferred for gameplay mutations (listen-host):** submit a `LocalClientRequest::Mutation(MutationRequest { ... })` through `ListenHost::tick`. Routes the mutation through the authoritative server pipeline, produces `MutationAccepted`/`MutationApplied`/`MutationRejected` events at the local-client boundary, and exercises the same code path networked clients use. See [networking.md](networking.md) for the full listen-host loopback semantics.

**Preferred for setup-time fixture construction:** `ListenHost::mutate_segment()` / `NetworkedClient::mutate_segment()` closure form. Mutates the shared universe directly and prunes render caches for removed entities. Appropriate for building the initial universe before gameplay starts or for tests that need a specific starting state. Using `Universe::mutate_segment()` directly (via a raw `&mut Universe`) bypasses cache invalidation and should only appear in factory-core internals.

```rust
// Setup-time / test fixture: direct closure form (keeps caches in sync).
// For gameplay, prefer LocalClientRequest::Mutation via ListenHost::tick.
client.mutate_segment(segment_id, |mutation| {
    // Add factory
    let factory = mutation.add_factory(FactorySpec {
        ticks_per_cycle: 60,
        inputs: vec![(ItemType(1), 1)],
        outputs: vec![(ItemType(2), 1)],
        power_role: PowerRole::consumer(100),
        power_node_id: Some(power_node),
    });

    // Add storage
    let storage = mutation.add_storage(StorageSpec {
        capacity: 1000,
        ..Default::default()
    });

    // Connect them
    mutation.add_edge(PendingEdgeSpec {
        from: PendingNode::Factory { id: factory, port: 0 },
        to: PendingNode::Storage { id: storage },
        belt_length: 512,
    });
    // commit() is called automatically by mutate_segment
});
```

### Router Mutation

Routers can be created, connected, and disconnected at runtime:

```rust
universe.mutate_segment(segment_id, |mutation| {
    // Create router with port counts (buffers pre-allocated)
    let router = mutation.add_router(RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 0,
        rr_output_count: 1,
    });

    // Create belts referencing the router's ports
    mutation.add_edge(PendingEdgeSpec {
        from: BeltEndpointRef::Connected(ConnectionTarget::storage(storage_id)),
        to: BeltEndpointRef::pending_router_priority(router),
        belt_length: 1280, belt_speed: 128,
    });
    mutation.add_edge(PendingEdgeSpec {
        from: BeltEndpointRef::pending_router_rr(router),
        to: BeltEndpointRef::Connected(ConnectionTarget::storage(dest_id)),
        belt_length: 1280, belt_speed: 128,
    });
});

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

### Best-Effort Commit (Blueprint Placement)

Mutations support two commit modes:

- **Atomic** (`commit()` / `mutate_segment()`): All operations succeed or all fail. Default mode.
- **Best-effort** (`commit_best_effort()` / `mutate_segment_best_effort()`): Apply as many operations as possible, skip failures, and report which operations failed.

Best-effort mode is designed for blueprint placement where the player places a batch of buildings and belts, and the game should place what it can rather than rejecting the entire blueprint.

```rust
// Best-effort commit — applies what it can
let mut mutation = segment.begin_mutation();
let f1 = mutation.add_factory(spec_a);
let f2 = mutation.add_factory(spec_b); // might fail (e.g., bad config)
let belt = mutation.add_edge(PendingEdgeSpec {
    from: BeltEndpointRef::pending_factory(f2, 0),
    to: BeltEndpointRef::Dangling,
    belt_length: 1000, belt_speed: 10,
});
let result = mutation.commit_best_effort(&registry);

// result.failures contains (op_index, OperationFailure) pairs
// If f2 failed, the belt referencing it is automatically skipped
// with FailureKind::DependencyFailed
for (op_index, failure) in &result.failures {
    match failure.kind {
        FailureKind::Direct => { /* this op itself failed */ }
        FailureKind::DependencyFailed => { /* a dependency failed */ }
    }
}
// result.result contains CommitResult for successful ops only
```

On the wire protocol, `MutationRequest` has a `commit_mode: CommitMode` field (`Atomic` or `BestEffort`). The server's `AppliedMutation` response includes `operation_failures: Vec<(u32, OperationFailureInfo)>` for best-effort commits.

## Test Setup with Builders

```rust
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

#[test]
fn production_chain() {
    let mut universe = Universe::new_sequential();

    // Power
    let power_node = universe.add_power_node();
    let pg = universe.add_passive_generator(1000);
    universe.attach_passive_generator(pg, power_node).unwrap();

    // Slot limit config for storages
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segment with builder pattern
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
        .build_with_world(&universe);

    let segment_id = universe.add_segment(segment).unwrap();

    // Run and verify
    for _ in 0..200 {
        universe.run();
    }

    assert!(universe.storage_item_count(StorageRef::new(segment_id, StorageId::new(0))).unwrap() > 0);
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

Game clients should use `ClientSubsystem` for all mutations. Use `client.universe()` for read-only queries.

| Operation | Crate | API |
|-----------|-------|-----|
| Create listen-host game | factory-host | `ListenHost::new()` |
| Run one tick | factory-host | `client.tick(vec![])` (or with `LocalClientRequest`s) |
| Run one tick (direct) | factory-core | `universe.run()` |
| Get current tick | both | `client.current_tick()` / `universe.current_tick()` |
| Add segment (auto-ID) | factory-client | `client.add_segment(seg)` |
| Insert segment (fixed ID) | factory-client | `client.insert_segment(id, seg)` |
| Remove segment | factory-client | `client.remove_segment(id)` |
| Add power node | factory-client | `client.add_power_node()` |
| Remove power node | factory-client | `client.remove_power_node(id)` |
| Add generator | factory-client | `client.add_passive_generator(output_per_tick)` |
| Attach generator | factory-client | `client.attach_passive_generator(id, node)` |
| Detach generator | factory-client | `client.detach_passive_generator(id)` |
| Remove generator | factory-client | `client.remove_passive_generator(id)` |
| Add power cycle | factory-core | `universe.add_power_cycle(cycle)` |
| Add cyclic generator | factory-core | `universe.add_cyclic_generator(node, cycle_id, peak_power)` |
| Remove cyclic generator | factory-core | `universe.remove_cyclic_generator(id)` |
| Add consumer | factory-client | `client.add_passive_consumer(power)` |
| Remove consumer | factory-client | `client.remove_passive_consumer(id)` |
| Mutate segment | factory-client | `client.mutate_segment(id, \|m\| { ... })` |
| Attach to power | factory-client | `client.attach_to_power_node(entity, node)` |
| Connect power nodes | factory-client | `client.connect_power_nodes(a, b)` |
| Query power satisfaction | factory-client | `client.power_satisfaction(network_id)` |
| Query network stats | factory-client | `client.network_stats(network_id)` |
| Query node stats | factory-client | `client.power_node_stats(node_id)` |
| Find network for node | factory-client | `client.network_for_node(node_id)` |
| Find network for entity | factory-client | `client.network_for_entity(entity)` |
| List nodes in network | factory-client | `client.nodes_in_network(network_id)` |
| List entities on node | factory-client | `client.entities_on_node(node_id)` |
| Query factory status | factory-client | `client.factory_status(FactoryRef)` |
| Query factory power | factory-client | `client.factory_satisfaction(FactoryRef)` |
| Query factory network stats | factory-client | `client.factory_network_stats(FactoryRef)` |
| Query factory power delivered | factory-client | `client.factory_power_delivered(FactoryRef)` |
| Query factory count | factory-client | `client.factory_count(SegmentId)` |
| Query belt count | factory-client | `client.belt_count(SegmentId)` |
| Query storage count (entities) | factory-client | `client.storage_count(SegmentId)` |
| Query router count | factory-client | `client.router_count(SegmentId)` |
| Query storage items | factory-client | `client.storage_item_count(StorageRef)` |
| Query storage info | factory-client | `client.storage_info(StorageRef)` |
| Set storage slot | factory-client | `client.storage_set_slot(StorageRef, index, Stack)` |
| Take storage slot | factory-client | `client.storage_take_slot(StorageRef, index)` |
| Push stacks to storage | factory-client | `client.storage_push_stacks(StorageRef, &[Stack])` |
| Pull from storage | factory-client | `client.storage_pull(StorageRef, max_stacks, stack_size)` |
| Query factory buffers | factory-client | `client.factory_buffer_info(FactoryRef)` |
| Query fluid buffers (cached) | factory-client | `FluidBufferCacheEntry` via `client.fluid_buffer_cache(segment)` |
| Push to factory buffer | factory-client | `client.factory_buffer_push(FactoryRef, ConnectionBufferId, Stack)` |
| Pull from factory buffer | factory-client | `client.factory_buffer_pull(FactoryRef, ConnectionBufferId, count)` |
| Set storage mode | factory-client | `client.set_storage_mode(StorageRef, mode)` |
| Get slot limit config ID | factory-client | `client.storage_slot_limit_config_id(StorageRef)` |
| Set slot limit config ID | factory-client | `client.set_storage_slot_limit_config_id(StorageRef, SlotLimitConfigId)` |
| Add slot limit config | factory-client | `client.add_slot_limit_config(SlotLimitConfig)` |
| Get stack size config | factory-client | `client.stack_size_config()` / `client.stack_size_config_mut()` |
| Query router topology | factory-client | `client.router_info(RouterRef)` |
| **Research** | | |
| Drain research | factory-client | `client.drain_research()` |
| Query research | factory-client | `client.research_points(ResearchTypeId)` |
| Set research cap | factory-client | `client.set_research_cap(ResearchTypeId, u64)` |
| Remove research cap | factory-client | `client.remove_research_cap(ResearchTypeId)` |
| Query research cap | factory-client | `client.research_cap(ResearchTypeId)` |
| Query all research caps | factory-client | `client.research_caps()` |
| Check if capped | factory-client | `client.is_research_capped(ResearchTypeId)` |
| **Fluid Networks** | | |
| List fluid networks | factory-client | `client.fluid_network_ids()` → `Vec<FluidNetworkRef>` |
| Fluid satisfaction | factory-client | `client.fluid_satisfaction(network: FluidNetworkRef)` |
| Fluid pool level | factory-client | `client.fluid_pool_level(network: FluidNetworkRef)` |
| Fluid network stats | factory-client | `client.fluid_network_stats(network: FluidNetworkRef)` |
| Flush fluid network | factory-client | `client.flush_fluid_network(network: FluidNetworkRef)` |
| **Fluid Nodes** | | |
| Add fluid node | factory-client | `client.add_fluid_node(segment_id)` → `(FluidNodeRef, FluidNetworkRef)` |
| Remove fluid node | factory-client | `client.remove_fluid_node(node: FluidNodeRef)` |
| Connect fluid nodes | factory-client | `client.connect_fluid_nodes(a: FluidNodeRef, b: FluidNodeRef)` |
| Disconnect fluid nodes | factory-client | `client.disconnect_fluid_nodes(a: FluidNodeRef, b: FluidNodeRef)` |
| Find network for node | factory-client | `client.network_for_fluid_node(node: FluidNodeRef)` → `Option<FluidNetworkRef>` |
| List nodes in network | factory-client | `client.fluid_nodes_in_network(network: FluidNetworkRef)` |
| List entities on node | factory-client | `client.entities_on_fluid_node(node: FluidNodeRef)` |
| List entities in network | factory-client | `client.entities_in_fluid_network(network: FluidNetworkRef)` |
| **Fluid Tanks** | | |
| Add tank | factory-client | `client.add_tank(node: FluidNodeRef, capacity)` |
| Remove tank | factory-client | `client.remove_tank(segment_id, tank_id)` |
| Query tank capacity | factory-client | `client.tank_capacity(segment_id, tank_id)` |
| Query tank node | factory-client | `client.tank_node(segment_id, tank_id)` |
| **Fluid Sources** | | |
| Add passive source | factory-client | `client.add_passive_fluid_source(segment_id, rate)` |
| Attach passive source | factory-client | `client.attach_passive_fluid_source(segment_id, source_id, node)` |
| Detach passive source | factory-client | `client.detach_passive_fluid_source(segment_id, source_id)` |
| Remove passive source | factory-client | `client.remove_passive_fluid_source(segment_id, source_id)` |
| Query source rate | factory-client | `client.passive_source_rate(segment_id, source_id)` |
| **Fluid Factory Ports** | | |
| Connect fluid input to junction | factory-client | `client.connect_fluid_input(factory, idx, junction)` |
| Connect fluid output to junction | factory-client | `client.connect_fluid_output(factory, idx, junction)` |
| Connect factory port to factory port | factory-client | `client.connect_factory_fluid_ports(port_a, port_b)` |
| Disconnect fluid input | factory-client | `client.disconnect_fluid_input(factory, idx)` |
| Disconnect fluid output | factory-client | `client.disconnect_fluid_output(factory, idx)` |
| Query fluid buffers (cached) | factory-client | `FluidBufferCacheEntry` via `client.fluid_buffer_cache(segment)` |
| **Drone Networks** | | |
| Add drone network | factory-client | `client.add_drone_network()` |
| Add drone network (with config) | factory-client | `client.add_drone_network_with_config(config_id)` |
| Drone network count | factory-client | `client.drone_network_count()` |
| Add transport cost config | factory-client | `client.add_transport_cost_config(config)` |
| Set transport cost config | factory-client | `client.set_transport_cost_config(id, config)` |
| Set network transport config | factory-client | `client.set_drone_network_transport_cost_config(net, cfg)` |
| Set station coords | factory-client | `client.set_station_coords(station, coords)` |
| Get station coords | factory-client | `client.station_coords(station)` |
| Set drone count | factory-client | `client.set_station_drone_count(station, mode, count)` |
| **Energy Buffers** | | |
| Add energy buffer | factory-client | `client.add_energy_buffer(capacity)` |
| Remove energy buffer | factory-client | `client.remove_energy_buffer(id)` |
| Attach energy buffer | factory-client | `client.attach_energy_buffer(id, node)` |
| Detach energy buffer | factory-client | `client.detach_energy_buffer(id)` |
| Query buffer info | factory-client | `client.energy_buffer_info(id)` |
| Query buffer charge | factory-client | `client.energy_buffer_charge(id)` |
| **Rendering** | | |
| Render belt items | factory-client | `client.belt_cache_mut(seg)` |
| Render factories | factory-client | `client.factory_cache_mut(seg)` |
| Render fluid buffers | factory-client | `client.fluid_buffer_cache(seg)` |
| Observe active buffers | factory-client | `client.set_observed_active_power_buffers(&[id])` |
| Render active buffers | factory-client | `client.active_power_buffer_cache().get(id)` |
| **Testing** | | |
| Build test segment | factory-core | `SegmentBuilder::new()...build_with_world(&universe)` |
