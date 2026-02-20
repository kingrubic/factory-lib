# factory-lib

Rust libraries for simulating factory game components. Built for scale with lazy evaluation, batch scheduling, and segment-based parallelism.

## Quick Start

```rust
use factory_client::ClientSubsystem;
use factory_core::{World, utils::builders::{FactoryBuilder, SegmentBuilder}};
use factory_core::logistics::SlotLimitConfig;

// Build a segment
let mut world = World::new_sequential();
let power_node = world.add_power_node();
let network = world.network_for_node(power_node).unwrap();
world.add_passive_generator(network, 1000).unwrap();

let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 1, 60)
        .with_power_consumer(power_node, 100))
    .storage(1000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_with_world(&world);

let segment_id = world.add_segment(segment).unwrap();

// Run simulation
for _ in 0..100 {
    world.run();
}

// Query state
use factory_core::{StorageRef, StorageId};
let items = world.storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0))).unwrap();
```

## API Layers

The library has a three-layer hierarchy. **Prefer higher layers when possible:**

```
ClientSubsystem (factory-client)  ← Game engine integration, rendering caches
       │
       ▼
    World (factory-core)          ← Orchestration, power networks, queries
       │
       ▼
   Segment (factory-core)         ← Self-contained simulation unit
```

| Use Case | Layer | Key Methods |
|----------|-------|-------------|
| Game engine integration | `ClientSubsystem` | `new_offline()`, `tick()`, `belt_cache_mut()` |
| Run simulation, query state | `World` | `run()`, `storage_item_count()`, `power_satisfaction()` |
| Add entities at runtime | `Segment` | `begin_mutation()` |
| Build test segments | `SegmentBuilder` | `factory()`, `storage()`, `connect_factories()` |

## Crates

| Crate | Description |
|-------|-------------|
| [factory-types](crates/factory-types/) | Shared ID types and primitives (wire format) |
| [factory-core](crates/factory-core/) | Deterministic simulation: segments, factories, belts, power, drones |
| [factory-protocol](crates/factory-protocol/) | Network messages (rkyv serialization) |
| [factory-server](crates/factory-server/) | Authoritative QUIC server |
| [factory-client](crates/factory-client/) | Client library for game engine integration (Bevy/Godot) |

See individual crate READMEs for detailed documentation.

## Design Philosophy

**Satisfactory-style logistics**: Splitters and mergers instead of inserters (Factorio). Belt networks branch and merge; items flow automatically.

**Lazy evaluation**: Components sleep when idle and wake on events. Most factories aren't doing meaningful work 60 times per second—they sleep until inputs arrive or cycles complete.

**Batch scheduling**: Operations are batched for cache efficiency. SoA (Structure-of-Arrays) layout for hot execution data.

**Segment parallelism**: All mutable state lives in segments. Segments can execute independently (future parallel execution).

**Pay upfront, run cheap**: Accept higher costs during player building interactions to optimize steady-state tick performance.

## License

This project is licensed under GPL-3.0-only. See [LICENSE](LICENSE).

# Contributions

By opening a Pull Request, you agree to the CLA ([CLA.md](CLA.md)).
Commercial licensing may be available from the project owner; see [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) (informational only).
