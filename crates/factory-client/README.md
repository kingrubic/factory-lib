# factory-client

Client library for integrating factory-lib simulations into game engines like Godot, Bevy, or custom engines.

## Status: Work in Progress

**This library is under active development.** While `factory-client` is the intended API layer for game engine integration, the current implementation is incomplete. You may need to access `factory-core` internals directly for functionality not yet exposed through the client API.

Key limitations:
- **Belt observation** is fully implemented with sub-tick interpolation
- **Factory observation** is implemented but may need direct `FactoryArrays` access for some queries
- **Router, storage, and power observation** require direct `factory-core` access
- **Networking** (QUIC-based server sync) is stubbed but not production-ready

## Quick Start

```rust
use factory_client::{Client, RenderTick};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_types::SegmentId;

// Build a segment using factory-core builders
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 1, 60)) // Produce item type 1 every 60 ticks
    .storage(1)
    .edge(EdgeSpec::factory_to_storage(0, 0))
    .build();

// Create an offline client (no networking)
let mut client = Client::new_offline();
client.add_segment(SegmentId(0), segment);

// Game loop
loop {
    // Run simulation tick (typically at fixed rate, e.g., 60 Hz)
    client.tick();

    // Query caches for rendering (can run at any frame rate)
    let render = RenderTick::new(client.current_tick(), frame_fraction);
    // ... use caches for interpolated rendering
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
│  - Client (owns World + services)                           │
│  - RenderTick (sub-tick interpolation)                      │
│  - BeltCacheEntry / LocalBeltCache                          │
│  - FactoryCacheEntry / EntityCache                          │
│  - ClientServices (unified cache management)                │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     factory-core                            │
│  - Segment (belts, factories, routers, storage)             │
│  - World (multi-segment orchestration)                      │
│  - Builders (SegmentBuilder, FactoryBuilder)                │
│  - Direct access when client API is insufficient            │
└─────────────────────────────────────────────────────────────┘
```

## Core Concepts

### Client

The `Client` is the main entry point. It owns:
- A `World` containing simulation state (segments, power networks)
- `ClientServices` for rendering caches

```rust
// Offline mode (single-player, no networking)
let mut client = Client::new_offline();

// Add segments
client.add_segment(SegmentId(0), segment);

// Run simulation
let woken = client.tick(); // Returns HashMap<SegmentId, WokenEntities>

// Access world directly when needed
let segment = client.segment(SegmentId(0)).unwrap();
let guard = segment.lock().unwrap();
// ... access segment internals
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
if let Some(entry) = client.belt_cache_mut(segment_id)?.get_mut(belt_id) {
    let distances = entry.distances(render); // Interpolated positions
    let item_types = entry.item_types();

    for i in 0..entry.len() {
        render_item_at(distances[i], item_types[i]);
    }
}
```

### Belt Observation

Belts are cached automatically on wake events. Query with `RenderTick` for interpolated positions:

```rust
// Get belt cache for a segment
if let Some(cache) = client.belt_cache_mut(segment_id) {
    if let Some(entry) = cache.get_mut(belt_id) {
        // Get interpolated distances from front of belt
        let distances: &[u32] = entry.distances(render);
        let item_types: &[ItemType] = entry.item_types();
        let item_counts: &[u16] = entry.item_counts();

        // Render each item
        for i in 0..entry.len() {
            let world_pos = belt_front_position + distances[i] as f32;
            spawn_item_sprite(world_pos, item_types[i]);
        }
    }
}
```

### Factory Observation

Factories require explicit observation registration (for future frustum culling):

```rust
// Register factories to observe
client.set_observed_factories(segment_id, &[factory_id]);

// After ticks, query cached state
if let Some(cache) = client.factory_cache(segment_id) {
    if let Some(entry) = cache.get(factory_id) {
        let progress = entry.progress(render); // 0.0 to 1.0
        let is_online = entry.is_online();

        update_progress_bar(progress);
        update_status_indicator(is_online);
    }
}
```

## Accessing factory-core Directly

When the client API doesn't expose what you need, access `factory-core` directly:

```rust
// Get the segment (wrapped in Arc<Mutex<>>)
let segment_arc = client.segment(segment_id).unwrap();
let segment = segment_arc.lock().unwrap();

// Access internal state
let belts = segment.belts();
let storages = segment.storages();
let factory_arrays = segment.factory_arrays();
let routers = segment.router_arrays();

// Example: Query storage contents
let storage = &storages[0];
let iron_count = storage.item_count(ITEM_IRON);
let total_items = storage.total_item_count();

// Example: Query factory config
let config = factory_arrays.config(factory_id);
let inputs = &config.inputs;   // Vec<(ItemType, u32)>
let outputs = &config.outputs; // Vec<(ItemType, u32)>

// Example: Check router state
let router_id = RouterId::new(0, 0);
let round_robin_idx = routers.round_robin_out(router_id);
```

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
        let sid = SegmentId(segment_id as usize);
        let bid = BeltId::new(belt_id as u32, 0);

        let render = RenderTick::new(self.client.current_tick(), self.frame_fraction);

        if let Some(cache) = self.client.belt_cache_mut(sid) {
            if let Some(entry) = cache.get_mut(bid) {
                let distances = entry.distances(render);
                return distances.iter().map(|&d| d as f32).collect();
            }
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
    client: Client,
}

// Fixed timestep system for simulation
fn run_simulation(mut sim: ResMut<FactorySimulation>) {
    sim.client.tick();
}

// Render system (runs every frame)
fn render_belts(
    sim: Res<FactorySimulation>,
    time: Res<Time>,
    mut query: Query<(&BeltRenderer, &mut Transform)>,
) {
    let tick = sim.client.current_tick();
    let fraction = /* compute frame fraction */;
    let render = RenderTick::new(tick, fraction);

    // Update belt item positions...
}
```

## Example

See [`examples/simple_pipeline.rs`](examples/simple_pipeline.rs) for a complete working example that demonstrates:

- Building a segment with source, transformers, and sink
- Running the simulation at 60 Hz
- Using `RenderTick` for sub-tick interpolation
- Querying segment state for statistics

Run it with:
```bash
cargo run --example simple_pipeline -p factory-client
```

## API Reference

### Client Methods

| Method | Description |
|--------|-------------|
| `new_offline()` | Create client for single-player (no networking) |
| `add_segment(id, segment)` | Add a segment to the simulation |
| `tick()` | Run one simulation tick |
| `current_tick()` | Get current simulation tick |
| `segment(id)` | Get Arc<Mutex<Segment>> for direct access |
| `world()` / `world_mut()` | Access underlying World |
| `services()` / `services_mut()` | Access ClientServices |
| `belt_cache(id)` / `belt_cache_mut(id)` | Get belt cache for segment |
| `factory_cache(id)` / `factory_cache_mut(id)` | Get factory cache for segment |
| `set_observed_factories(id, &[ids])` | Register factories for observation |

### RenderTick Methods

| Method | Description |
|--------|-------------|
| `new(tick, fraction)` | Create with tick + frame fraction (0.0-1.0) |
| `at_tick(tick)` | Create at exact tick (fraction = 0) |
| `elapsed_from(sync_tick)` | Compute elapsed time from a sync point |

### BeltCacheEntry Methods

| Method | Description |
|--------|-------------|
| `distances(render)` | Get interpolated distances from belt front |
| `item_types()` | Get item type for each cached item |
| `item_counts()` | Get stack count for each cached item |
| `len()` | Number of cached items |
| `sync_tick()` | Tick when cache was last synced |

### FactoryCacheEntry Methods

| Method | Description |
|--------|-------------|
| `progress(render)` | Get production progress (0.0-1.0) |
| `is_online()` | Whether factory is producing |
| `remaining_ticks(render)` | Ticks until cycle completes |
| `ticks_per_cycle()` | Total ticks per production cycle |

## License

See repository root for license information.
