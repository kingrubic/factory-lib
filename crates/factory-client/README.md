# factory-client

Client library for integrating factory-lib simulations into game engines like Godot, Bevy, or custom engines.

## Quick Start

```rust
use factory_client::ClientSubsystem;
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

// Create an offline client (single-player, no networking)
let mut client = ClientSubsystem::new_offline();

// Register slot limit config in the client's world
let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

// Build and add a segment
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 2, 60))  // Produce item type 1 every 60 ticks
    .storage(1000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_with_world(client.world());
let segment_id = client.add_segment(segment)?;

// Game loop
loop {
    // Run simulation tick (60 TPS)
    client.tick();

    // Render with sub-tick interpolation
    let render = RenderTick::new(client.current_tick(), frame_fraction);

    if let Some(cache) = client.services_mut().belt_cache_mut(segment_id) {
        let distances = cache.get_mut(belt_id).distances(render);
        // Use distances for smooth item animation
    }
}
```

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Your Game Engine                        │
│  (Godot, Bevy, custom)                                      │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     factory-client                          │
│  - ClientSubsystem (owns World + services)                  │
│  - RenderTick (sub-tick interpolation)                      │
│  - BeltCacheEntry / LocalBeltCache                          │
│  - FactoryCacheEntry / EntityCache                          │
│  - ClientServices (unified cache management)                │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     factory-core                            │
│  - World (multi-segment orchestration, queries)             │
│  - Segment (belts, factories, routers, storage)             │
│  - Builders (SegmentBuilder, FactoryBuilder)                │
└─────────────────────────────────────────────────────────────┘
```

## Core Concepts

### ClientSubsystem

The `ClientSubsystem` is the main entry point for game engines. It owns:
- A `World` containing simulation state (segments, power networks)
- `ClientServices` for rendering caches with sub-tick interpolation

```rust
// Offline mode (single-player, no networking)
let mut client = ClientSubsystem::new_offline();

// Add segments and power networks
let segment_id = client.add_segment(segment)?;
let network_id = client.add_power_network(network)?;

// Run simulation
let outputs = client.tick();

// Access world for queries
let items = client.world().storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))?;
let satisfaction = client.world().power_satisfaction(network_id)?;
```

### RenderTick

For smooth rendering between simulation ticks, use `RenderTick`:

```rust
use factory_client::RenderTick;

// In your render loop
let current_tick = client.current_tick();
let frame_fraction = elapsed_since_last_tick / tick_duration;
let render = RenderTick::new(current_tick, frame_fraction);

// Query caches with interpolation
let services = client.services_mut();
if let Some(cache) = services.belt_cache_mut(segment_id) {
    let entry = cache.get_mut(belt_id);
    let distances = entry.distances(render);  // Interpolated positions
    for (distance, item_type) in distances {
        render_item_at(distance, item_type);
    }
}
```

### Belt Cache

Belts are cached automatically via sync-on-wake during `tick()`. Query with `RenderTick` for interpolated positions:

```rust
let services = client.services_mut();
if let Some(cache) = services.belt_cache_mut(segment_id) {
    let entry = cache.get_mut(belt_id);
    // Get interpolated distances from front of belt
    let distances = entry.distances(render);

    // Render each item
    for (distance, item_type) in distances {
        let world_pos = belt_front_position + distance as f32;
        spawn_item_sprite(world_pos, item_type);
    }
}
```

### Factory Cache

Factories require explicit observation registration (for frustum culling):

```rust
let services = client.services_mut();

// Register factories to observe
services.set_observed_factories(segment_id, &visible_factory_ids);

// Query cached state for rendering
if let Some(cache) = services.factory_cache(segment_id) {
    if let Some(entry) = cache.get(factory_id) {
        let status = entry.status();                    // FactoryStatus enum
        let progress = entry.progress(render);          // f32, 0.0 to 1.0
        let power_sat = entry.power_satisfaction();     // u64, 0-1024 scale
        let is_producing = entry.is_producing();        // bool
        update_progress_bar(progress);
    }
}
```

## Querying State via World

For non-rendering queries, use `World` methods (preferred over direct segment access):

```rust
// Query via World (recommended)
let items = client.world().storage_item_count(StorageRef::new(segment_id, storage_id))?;
let items_by_type = client.world().storage_item_count_by_type(storage_ref, item_type)?;
let satisfaction = client.world().power_satisfaction(network_id)?;
let factory_power = client.world().factory_satisfaction(FactoryRef::new(segment_id, factory_id))?;
```

## Segment Access (When Needed)

For functionality not exposed through high-level APIs:

```rust
// Get the segment (wrapped in Arc<Mutex<>>)
let segment_arc = client.world().segment(segment_id).unwrap();
let segment = segment_arc.lock().unwrap();

// Query counts
let factory_count = segment.factory_count();
let belt_count = segment.belt_count();

// Runtime mutation
let mut mutation = segment.begin_mutation();
mutation.add_factory(FactorySpec { ... })?;
mutation.commit()?;
```

**Note:** Avoid accessing internal SoA arrays (`factory_arrays`, `router_arrays`, etc.) directly unless implementing new execution features.

## Game Engine Integration

### Godot Integration Example

```rust
// In your Godot extension (gdext)
#[godot_api]
impl FactoryWorld {
    #[func]
    fn tick(&mut self) {
        self.client.tick();
    }

    #[func]
    fn get_belt_items(&mut self, segment_id: i64, belt_id: i64) -> PackedFloat32Array {
        let render = RenderTick::new(self.client.current_tick(), self.frame_fraction);

        let services = self.client.services_mut();
        if let Some(cache) = services.belt_cache_mut(segment_id) {
            let entry = cache.get_mut(belt_id);
            let distances = entry.distances(render);
            return distances.iter().map(|(d, _)| d as f32).collect();
        }
        PackedFloat32Array::new()
    }
}
```

### Bevy Integration Example

```rust
// Resource holding the client
#[derive(Resource)]
struct FactorySimulation {
    client: ClientSubsystem,
}

// Fixed timestep system for simulation
fn run_simulation(mut sim: ResMut<FactorySimulation>) {
    sim.client.tick();
}

// Render system (runs every frame)
fn render_belts(
    mut sim: ResMut<FactorySimulation>,
    time: Res<Time>,
    mut query: Query<(&BeltRenderer, &mut Transform)>,
) {
    let tick = sim.client.current_tick();
    let fraction = /* compute frame fraction */;
    let render = RenderTick::new(tick, fraction);

    let services = sim.client.services_mut();
    // Update belt item positions using services.belt_cache_mut()...
}
```

## API Reference

### ClientSubsystem Methods

All mutations should go through `ClientSubsystem` which keeps render caches in sync. Use `client.world()` for read-only queries only.

| Method | Description |
|--------|-------------|
| `new_offline()` | Create client for single-player (no networking) |
| `add_segment(segment)` | Add a segment with auto-generated ID |
| `insert_segment(id, segment)` | Insert a segment with a specific ID |
| `remove_segment(id)` | Remove segment and clear its caches |
| `add_power_network(network)` | Add power network, returns `PowerNetworkId` |
| `add_power_node()` | Add power node, returns `PowerNodeId` |
| `remove_power_node(id)` | Remove power node |
| `add_passive_generator(network, watts)` | Add passive generator to network |
| `remove_passive_generator(network, watts)` | Remove passive generator |
| `tick()` | Run one simulation tick |
| `current_tick()` | Get current simulation tick |
| `world()` | Access underlying World for read-only queries |
| `services()` / `services_mut()` | Access ClientServices for rendering caches |
| `mutate_segment(id, closure)` | Mutate segment (auto-prunes caches) |
| `attach_to_power_node(entity, node)` | Attach entity to power node (syncs cache) |
| `detach_from_power(entity)` | Detach entity from power (syncs cache) |
| `connect_power_nodes(a, b)` | Connect two power nodes (syncs caches) |
| `disconnect_power_nodes(a, b)` | Disconnect two power nodes (syncs caches) |
| `factory_status(FactoryRef)` | Factory status (producing, stalled, idle, etc.) |
| `factory_satisfaction(FactoryRef)` | Power satisfaction ratio (0-1024) |
| `factory_power_network(FactoryRef)` | Which power network a factory is on |
| `factory_network_stats(FactoryRef)` | Full network stats for factory's network |
| `factory_power_delivered(FactoryRef)` | Actual joules delivered per tick |
| `factory_count(SegmentId)` | Number of factories in segment |
| `belt_count(SegmentId)` | Number of alive belts in segment |
| `storage_count(SegmentId)` | Number of storages in segment |
| `router_count(SegmentId)` | Number of alive routers in segment |
| `power_satisfaction(PowerNetworkId)` | Power satisfaction ratio (0-1024) |
| `network_stats(PowerNetworkId)` | Full network stats (production, consumption, etc.) |
| `power_node_stats(PowerNodeId)` | Network stats for a node's network |
| `network_for_node(PowerNodeId)` | Find which network contains a node |
| `network_for_entity(PoweredEntityId)` | Find which network an entity is on |
| `nodes_in_network(PowerNetworkId)` | List all nodes in a network |
| `entities_on_node(PowerNodeId)` | List all entities on a node |
| `power_network_count()` | Number of power networks |
| `storage_info(StorageRef)` | Full storage state including slot contents |
| `storage_set_slot(ref, idx, stack)` | Place stack at slot (merge or swap) |
| `storage_take_slot(ref, idx)` | Remove and return stack at slot |
| `storage_move_stack(ref, from, to)` | Move stack between slots |
| `storage_split_stack(ref, from, n, to)` | Split n items from one slot to another |
| `set_storage_mode(ref, mode)` | Set extraction mode (FIFO/LIFO) |
| `set_buffer_filters(segment, ids, filters)` | Set item filters on buffers by ID |
| `factory_buffer_push(ref, buf, stack)` | Push stack into factory buffer |
| `factory_buffer_pull(ref, buf, count)` | Pull items from factory buffer |
| `add_drone_network()` | Add drone network |
| `connect_segments(...)` | Connect segments via cross-segment edge |
| `disconnect_segments(edge_id)` | Disconnect cross-segment edge |

### ClientServices Methods

| Method | Description |
|--------|-------------|
| `belt_cache_mut(segment_id)` | Get belt cache for segment |
| `factory_cache_mut(segment_id)` | Get factory cache for segment |
| `set_observed_factories(segment_id, &[ids])` | Register factories for observation |

### RenderTick Methods

| Method | Description |
|--------|-------------|
| `new(tick, fraction)` | Create with tick + frame fraction (0.0-1.0) |
| `at_tick(tick)` | Create at exact tick (fraction = 0) |

### World Query Methods (via `client.world()`)

Read-only queries not yet wrapped on `ClientSubsystem`:

| Method | Description |
|--------|-------------|
| `segment_count()` | Number of segments in world |
| `has_segment(SegmentId)` | Check if a segment exists |
| `segment_ids()` | Iterate over all segment IDs |

## License

See repository root for license information.
