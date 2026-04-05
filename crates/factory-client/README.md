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
    .factory(FactoryBuilder::source(1, 2, 32))  // Produce item type 1 every 32 ticks
    .storage(1000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_with_world(client.world());
let segment_id = client.add_segment(segment)?;

// Game loop
loop {
    // Run simulation tick (32 TPS)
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

### Fluid Buffer Cache

Fluid buffers share the factory observation set. Consumer buffers interpolate fill level based on network satisfaction; producer buffers interpolate drain based on the network's pool drain rate:

```rust
let services = client.services_mut();

// Fluid buffer caches use the same observation set as factories
services.set_observed_factories(segment_id, &visible_factory_ids);

if let Some(cache) = services.fluid_buffer_cache(segment_id) {
    if let Some(entry) = cache.get(factory_id) {
        // Consumer buffers interpolate fill based on satisfaction
        let fill = entry.consumer_fill_ratio(0, render);  // Option<f32>, 0.0-1.0
        let level = entry.consumer_level(0, render);       // Option<f32>, in mB

        // Producer buffers interpolate drain based on pool drain rate
        let fill = entry.producer_fill_ratio(0, render);   // Option<f32>, 0.0-1.0
    }
}
```

## Querying State

Most query methods are available directly on `ClientSubsystem` (preferred) or via `client.world()`:

```rust
// Query directly on ClientSubsystem
let items = client.storage_item_count(StorageRef::new(segment_id, storage_id))?;
let items_by_type = client.storage_item_count_by_type(storage_ref, item_type)?;
let satisfaction = client.power_satisfaction(network_id)?;
let factory_power = client.factory_satisfaction(FactoryRef::new(segment_id, factory_id))?;
```

## Research Accumulation

Factories can contribute research points on each completed cycle. Research accumulates across all segments and is drained by the game client:

```rust
// Each tick, factories with ResearchContribution configs accumulate points
client.tick();

// Drain accumulated research (resets counters)
let research = client.drain_research();
for (research_type, points) in &research {
    update_research_ui(*research_type, *points);
}

// Or query without draining
let total = client.research_points(my_research_type);
```

## Fluid Networks

Fluid networks distribute fluids (water, oil, etc.) to factory inputs/outputs with satisfaction-based scaling:

```rust
// Create a fluid network for a specific fluid type
let fluid_net = client.add_fluid_network(WATER);

// Add passive source (infinite production at a fixed rate)
client.add_passive_production_to_network(fluid_net, 100)?;  // 100 mB/tick

// Add tank storage capacity to the network pool
client.add_tank_capacity(fluid_net, 10_000)?;  // 10,000 mB capacity

// Attach factory fluid inputs/outputs to the network
client.attach_fluid_input_to_network(factory_ref, 0, fluid_net)?;
client.attach_fluid_output_to_network(factory_ref, 0, fluid_net)?;

// Query fluid state
let satisfaction = client.fluid_satisfaction(fluid_net);       // 0-1024 scale
let (level, capacity) = client.fluid_pool_level(fluid_net)?;   // mB values
let stats = client.fluid_network_stats(fluid_net)?;
```

## Drone Networks

Drone networks provide point-to-point item transport between stations. Stations are segment-local; the network coordinates supply/demand matching across segments:

```rust
// Create a drone network (optionally with transport cost config)
let drone_net = client.add_drone_network();

// Configure transport costs
let cost_config = client.add_transport_cost_config(TransportCostConfig { ... });
client.set_drone_network_transport_cost_config(drone_net, cost_config);

// Set station coordinates (for distance-based matching)
client.set_station_coords(station_ref, Coordinates { ... });

// Set drone count per transport mode
client.set_station_drone_count(station_ref, TransportMode::Local, 10);
client.set_station_drone_count(station_ref, TransportMode::Global, 5);

// Query station state
let coords = client.station_coords(station_ref);
let network_count = client.drone_network_count();
```

**Note:** Station creation is currently done at segment build time (via `Segment::add_station()`), not through the `ClientSubsystem` mutation API. This is a known gap.

## Energy Buffers

Energy buffers store power for station drone launches. They charge from a power network and are consumed per-trip:

```rust
// Create and attach an energy buffer
let buffer_id = client.add_energy_buffer(10_000);  // 10,000 J capacity
client.attach_energy_buffer(buffer_id, power_node)?;

// Query buffer state
let info = client.energy_buffer_info(buffer_id)?;   // EnergyBufferInfo
let charge = client.energy_buffer_charge(buffer_id)?; // current J

// Detach or remove
let remaining = client.detach_energy_buffer(buffer_id)?;  // returns remaining J
client.remove_energy_buffer(buffer_id)?;
```

## Segment Mutation

**Always use `client.mutate_segment()`** which automatically prunes render caches for removed entities. Using `World::mutate_segment()` directly bypasses cache invalidation.

```rust
client.mutate_segment(segment_id, |mutation| {
    let factory = mutation.add_factory(FactorySpec { ... });
    let storage = mutation.add_storage(StorageSpec { ... });
    mutation.add_edge(PendingEdgeSpec { ... });
});
```

Direct segment access via `client.world().segment(id)` is available for advanced use cases but should be avoided when a `ClientSubsystem` method exists.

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
struct Sim {
    client: ClientSubsystem,
}

// Fixed timestep system for simulation
fn run_simulation(mut sim: ResMut<Sim>) {
    sim.client.tick();
}

// Render system (runs every frame)
fn render_belts(
    mut sim: ResMut<Sim>,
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
| `add_power_network(id, network)` | Insert power network with a specific ID |
| `add_power_node()` | Add power node, returns `PowerNodeId` |
| `remove_power_node(id)` | Remove power node |
| `add_passive_generator(output_per_tick)` | Create passive generator (returns `PassiveGeneratorId`) |
| `attach_passive_generator(id, node)` | Attach generator to power node |
| `detach_passive_generator(id)` | Detach generator from power node |
| `remove_passive_generator(id)` | Remove passive generator (auto-detaches) |
| `tick()` | Run one simulation tick |
| `current_tick()` | Get current simulation tick |
| `world()` | Access underlying World for read-only queries |
| `services()` / `services_mut()` | Access ClientServices for rendering caches |
| `stack_size_config()` / `set_stack_size_config()` | Get/set stack size configuration |
| `add_slot_limit_config(config)` | Register a slot limit config, returns `SlotLimitConfigId` |
| `slot_limit_config(id)` / `set_slot_limit_config(id, config)` | Get/set slot limit config by ID |
| `mutate_segment(id, closure)` | Mutate segment (auto-prunes caches) |
| `segment(id)` | Get segment `Arc<Mutex<Segment>>` |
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
| `storage_item_count(StorageRef)` | Total item count in storage |
| `storage_item_count_by_type(StorageRef, ItemType)` | Item count for a specific type |
| `storage_set_slot(ref, idx, stack)` | Place stack at slot (merge or swap) |
| `storage_take_slot(ref, idx)` | Remove and return stack at slot |
| `storage_move_stack(ref, from, to)` | Move stack between slots |
| `storage_split_stack(ref, from, n, to)` | Split n items from one slot to another |
| `storage_push_stacks(ref, &[Stack])` | Push multiple stacks into storage |
| `storage_pull(ref, max_stacks, stack_size)` | Pull stacks from storage |
| `set_storage_mode(ref, mode)` | Set extraction mode (FIFO/LIFO) |
| `storage_slot_limit_config_id(ref)` | Get slot limit config ID for storage |
| `set_storage_slot_limit_config_id(ref, id)` | Set slot limit config ID for storage |
| `set_factory_buffer_filters(ref, ids, filters)` | Set item filters on factory buffers |
| `factory_buffer_info(FactoryRef)` | Get factory buffer layout (inputs/outputs) |
| `factory_buffer_port_count(FactoryRef)` | Get (input_count, output_count) for buffers |
| `factory_buffer_slot_info(FactoryRef, port)` | Get buffer slot info for a specific port |
| `factory_buffer_push(ref, buf, stack)` | Push stack into factory buffer |
| `factory_buffer_pull(ref, buf, count)` | Pull items from factory buffer |
| `observe_factory(segment, id)` | Add factory to observation set (syncs cache) |
| `unobserve_factory(segment, id)` | Remove factory from observation set |
| `observed_factories(segment)` | Get observed factory IDs |
| `set_observed_factories(segment, &[ids])` | Replace observation set (syncs caches) |
| `cleanup_factory_cache(segment)` | Free stale factory cache entries |
| `belt_cache(segment)` | Get belt cache (read-only) |
| `belt_cache_mut(segment)` | Get belt cache (mutable) |
| `factory_cache(segment)` | Get factory cache (read-only) |
| `factory_cache_mut(segment)` | Get factory cache (mutable) |
| **Research** | |
| `drain_research()` | Drain accumulated research (resets counters) |
| `research_accumulated()` | Get accumulated research without draining |
| `research_points(ResearchTypeId)` | Get points for a specific research type |
| **Fluid Networks** | |
| `add_fluid_network(FluidType)` | Create fluid network for a fluid type |
| `remove_fluid_network(FluidNetworkId)` | Remove a fluid network |
| `fluid_network_count()` | Number of fluid networks |
| `fluid_satisfaction(FluidNetworkId)` | Fluid satisfaction ratio (0-1024) |
| `fluid_pool_level(FluidNetworkId)` | Pool (level, capacity) in mB |
| `fluid_network_stats(FluidNetworkId)` | Full fluid network stats |
| `add_passive_fluid_source(rate)` | Create passive fluid source (returns `PassiveFluidSourceId`) |
| `attach_passive_fluid_source(source_id, node)` | Attach fluid source to node |
| `detach_passive_fluid_source(source_id)` | Detach fluid source from node |
| `remove_passive_fluid_source(source_id)` | Remove passive fluid source (auto-detaches) |
| `add_passive_production_to_network(network, rate)` | Add passive fluid production directly to network (mB/tick) |
| `add_tank_capacity(network, capacity)` | Add tank storage capacity (mB) |
| `remove_tank_capacity(network, capacity)` | Remove tank storage capacity |
| `add_fluid_to_pool(network, amount)` | Add fluid to network pool |
| `attach_fluid_input_to_network(factory, idx, net)` | Attach factory fluid input to network |
| `detach_fluid_input(factory, idx)` | Detach factory fluid input |
| `attach_fluid_output_to_network(factory, idx, net)` | Attach factory fluid output to network |
| `detach_fluid_output(factory, idx)` | Detach factory fluid output |
| `fluid_buffer_cache(segment)` | Get cached fluid buffer state (use `FluidBufferCacheEntry` methods) |
| **Drone Networks** | |
| `add_drone_network()` | Add drone network |
| `add_drone_network_with_config(config_id)` | Add drone network with transport cost config |
| `drone_network_count()` | Number of drone networks |
| `add_transport_cost_config(config)` | Register transport cost config |
| `set_transport_cost_config(id, config)` | Update transport cost config |
| `set_drone_network_transport_cost_config(net, cfg)` | Set config for a drone network |
| `set_station_coords(station, coords)` | Set station coordinates |
| `station_coords(station)` | Get station coordinates |
| `set_station_drone_count(station, mode, count)` | Set drone count per transport mode |
| **Energy Buffers** | |
| `add_energy_buffer(capacity)` | Create energy buffer with capacity (J) |
| `remove_energy_buffer(id)` | Remove energy buffer |
| `attach_energy_buffer(id, node)` | Attach buffer to power node |
| `detach_energy_buffer(id)` | Detach buffer, returns remaining J |
| `energy_buffer_info(id)` | Get buffer info (capacity, charge, etc.) |
| `energy_buffer_charge(id)` | Get current charge (J) |
| **Rendering Caches** | |
| `belt_cache(segment)` / `belt_cache_mut(segment)` | Belt item position cache |
| `factory_cache(segment)` / `factory_cache_mut(segment)` | Factory progress cache |
| `fluid_buffer_cache(segment)` / `fluid_buffer_cache_mut(segment)` | Fluid buffer fill cache |
| `observe_factory(segment, id)` | Add factory to observation set (syncs cache) |
| `unobserve_factory(segment, id)` | Remove factory from observation set |
| `observed_factories(segment)` | Get observed factory IDs |
| `set_observed_factories(segment, &[ids])` | Replace observation set (syncs caches) |
| `cleanup_factory_cache(segment)` | Free stale factory cache entries |

### RenderTick Methods

| Method | Description |
|--------|-------------|
| `new(tick, fraction)` | Create with tick + frame fraction (0.0-1.0) |
| `at_tick(tick)` | Create at exact tick (fraction = 0) |

### World Query Methods (via `client.world()`)

Most query methods are now wrapped directly on `ClientSubsystem`. These remain accessible only via `client.world()`:

| Method | Description |
|--------|-------------|
| `segment_count()` | Number of segments in world |
| `has_segment(SegmentId)` | Check if a segment exists |
| `segment_ids()` | Iterate over all segment IDs |
| `segment(SegmentId)` | Get segment `Arc<Mutex<Segment>>` for direct access |

## License

See repository root for license information.
