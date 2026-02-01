# factory-core

Deterministic simulation engine for factory game logistics. This crate contains the core simulation logic for segments, factories, belts, power systems, and drone logistics.

## Usage: Prefer High-Level APIs

**Use `World` and `Segment` methods rather than accessing internal SoA arrays directly.**

For game engine integration, use [`factory-client`](../factory-client/README.md) which provides rendering caches and sub-tick interpolation on top of this crate.

### World API (Recommended)

```rust
use factory_core::{World, utils::builders::{FactoryBuilder, SegmentBuilder}};

let mut world = World::new_sequential();

// Power setup
let power_node = world.add_power_node();
let network = world.network_for_node(power_node).unwrap();
world.add_constant_generator(network, 1000).unwrap();

// Add segment
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 2, 60)
        .with_power_consumer(power_node, 100))
    .storage(1000)
    .connect_factory_to_storage(0, 0)
    .build();
let segment_id = world.add_segment(segment).unwrap();

// Run simulation
for _ in 0..100 {
    world.run();
}

// Query via World methods (preferred)
let items = world.storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0))).unwrap();
let satisfaction = world.power_satisfaction(network).unwrap();  // 0-1024
let factory_power = world.factory_satisfaction(FactoryRef::new(segment_id, FactoryId::new(0, 0))).unwrap();
```

### Segment Mutation (Runtime Changes)

```rust
world.mutate_segment(segment_id, |mutation| {
    let factory = mutation.add_factory(FactorySpec { ... })?;
    let storage = mutation.add_storage(StorageSpec { ... })?;
    mutation.add_edge(PendingEdgeSpec { ... })?;
    mutation.commit()
})?;
```

### When to Access Internals

Only access `FactoryArrays`, `RouterArrays`, etc. directly when:
- Implementing new execution features in factory-core
- You need access that no high-level API provides (consider adding one)

## Module Structure

```
src/
├── logistics/     # Item transport: belts, buffers, routers, storage
├── production/    # Factory systems with SoA layout
├── power/         # Power networks and distribution
├── drone/         # Point-to-point drone logistics
├── execution/     # Lazy eval, batch scheduling
├── world/         # Segment orchestration
└── utils/         # Builders and test helpers
```

### logistics

Item transport primitives for conveyor belt systems:

| Type | Description |
|------|-------------|
| `Stack` | Batch of homogeneous items with `multiplicity` for efficient repeated stacks |
| `Belt` | FIFO conveyor tracking items with gaps; merges adjacent identical stacks |
| `BeltSleepArrays` | SoA storage for belt sleep/wake state |
| `ConnectionBufferArrays` | Unified SoA storage for all connection buffers |
| `Router` | Routes items from priority inputs to priority outputs, then round-robin |
| `RouterArrays` | SoA storage for router configuration and state |
| `Storage` | Item storage containers with configurable capacity |

### production

Factory systems using Structure-of-Arrays (SoA) layout:

| Type | Description |
|------|-------------|
| `FactoryArrays` | SoA storage for all factory data (hot/warm/cold paths) |
| `FactoryConfig` | Recipe definition: inputs, outputs, cycle time, power |
| `FactoryPowerParams` | Power requirements for powered factories |

**Factory execution**: Consumes inputs per cycle, produces outputs after `ticks_per_cycle`, emits to connection buffers. Stalls when inputs insufficient, outputs full, or power unavailable.

### power

Power generation and distribution:

| Type | Description |
|------|-------------|
| `PowerNetwork` | Generates energy and tracks satisfaction ratios |
| `StationPowerBuffers` | Segment-local SoA storage for station energy buffers |

**Three-phase execution** in `World::run`:
1. Generate energy on each network
2. Distribute energy from networks into segment-local station buffers
3. Run segments independently using satisfaction ratios and local power buffers

### drone

Point-to-point drone logistics (inspired by Dyson Sphere Program):

| Type | Description |
|------|-------------|
| `StationArrays` | World-level station storage |
| `SegmentStationArrays` | Segment-local station state |
| `FlightArrays` | Active drone flight tracking |
| `DroneQueues` | Pending drone requests |

### execution

Lazy evaluation and batch scheduling:

| Type | Description |
|------|-------------|
| `BatchSchedule` | Pre-computed batch groups for layer-based execution |
| `ExecutionStep` | Individual execution step in topological order |

### world

Segment orchestration and graph structure:

| Type | Description |
|------|-------------|
| `World` | Contains segments, power networks, drone networks |
| `Segment` | Self-contained execution unit (see below) |
| `GraphEdge` | Unified edge type connecting belts between endpoints |

## Key Types

### Segment

The `Segment` is the core execution unit containing:

```rust
pub struct Segment {
    // Components
    belts: Vec<Belt>,
    storages: Vec<Storage>,

    // SoA arrays
    factory_arrays: FactoryArrays,
    router_arrays: RouterArrays,
    belt_sleep_arrays: BeltSleepArrays,
    connection_buffers: ConnectionBufferArrays,
    power_buffers: StationPowerBuffers,
    station_arrays: SegmentStationArrays,
    drone_queues: DroneQueues,

    // Graph and scheduling
    graph_edges: Vec<GraphEdge>,
    execution_order: Vec<ExecutionStep>,
    batch_schedule: BatchSchedule,

    // O(1) lookup indices
    factory_to_upstream_belts: ...,
    factory_to_downstream_belts: ...,

    current_tick: Ticks,
}
```

### Type Aliases

```rust
pub type ItemType = u16;   // Item identifier
pub type Energy = u64;     // Joules
pub type Power = u64;      // Watts (Joules per tick)
pub type Ticks = u64;      // Simulation time
pub const ITEM_SIZE: u32 = 128;  // Size of one item slot on a belt
```

### Node IDs

```rust
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    StationSlot(StationRef, StationSlotId),
    Router(RouterId),
}
```

## Design Principles

### SoA over AoS

Hot execution data uses Structure-of-Arrays for cache efficiency:

```
FactoryArrays:
  Hot path:  is_awake[], wake_at_tick[], remaining_ticks_in_cycle[]
  Warm path: ticks_per_cycle[], input/output connections
  Cold path: FactoryConfig[] (recipes, power params)
```

### Lazy Evaluation

Components skip execution when idle via sleep/wake:

- **Sleep state fields**: Each SoA type tracks `wake_at_tick` (timed wake) and `last_computed_tick`
- **Wake events**: Items arriving, space available, power availability
- **Deferred wakes**: All wakes deferred to next tick for consistency

Sleep conditions:
- **Factories**: Sleep mid-cycle until completion; sleep when waiting for inputs/outputs/power
- **Belts**: Sleep when empty with no input; sleep when items blocked at front
- **Routers**: Sleep when inputs empty or outputs full

### Segment-Local Data

All mutable state lives in segments for future parallelism. Power buffers are segment-local to preserve parallel execution opportunities.

### Safe Borrowing

Never use `unsafe` for multiple mutable borrows. Use `split_at_mut` or dedicated methods like `connection_pair_mut`.

## SoA Type Placement

SoA types belong in their domain module, not in `world/segment.rs`:

| Entity | SoA Type | Location |
|--------|----------|----------|
| Factory | `FactoryArrays` | `production/factory.rs` |
| Router | `RouterArrays` | `logistics/router.rs` |
| Belt | `BeltSleepArrays` | `logistics/belt.rs` |
| Connection Buffers | `ConnectionBufferArrays` | `logistics/buffer.rs` |
| Station Power | `StationPowerBuffers` | `power/buffers.rs` |
| Station (world) | `StationArrays` | `drone/station.rs` |
| Station (segment) | `SegmentStationArrays` | `drone/station.rs` |
| Flight | `FlightArrays` | `drone/flight.rs` |
| Drone Queues | `DroneQueues` | `drone/queues.rs` |

## Buffer Design

Buffers are per-belt-connection, not per-recipe-slot:

- `ConnectionBufferId` allocated only when a belt connects to a factory slot
- Factory `input_buffer_ids` / `output_buffer_ids` are ordered lists matching recipe slots
- Item type matching happens at runtime via iteration
- Belt connection = buffer allocation; recipe change = filter update only

**Buffer filters** control which item types a buffer accepts:
- `None` = unfiltered (accepts any item type)
- `Some(vec![ItemType])` = whitelist (accepts only listed types)
- `Some(vec![])` = reject-all (accepts nothing)

New buffers default to reject-all. `set_recipe()` opens used buffers to their recipe types and locks unused buffers to reject-all. Use `world.set_buffer_filters()` for manual overrides.

## Test Organization

```
tests/
├── common/       # Shared test utilities
├── drone/        # Drone logistics tests
├── execution/    # Batch scheduling, determinism tests
├── logistics/    # Belt + buffer interaction tests
├── power/        # Power systems tests
├── production/   # Factory + buffer chain tests
└── world/        # World orchestration tests
```

**Integration tests** (in `tests/`): Test 2+ components interacting, multi-tick simulations, world orchestration.

**Unit tests** (inline `#[cfg(test)]`): Test single struct/function in isolation, require private field access.

## Building Segments

Use the builders in `utils` for constructing segments:

```rust
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

let segment = SegmentBuilder::new()
    // Source: produces item type 1, qty 2, every 60 ticks
    .factory(FactoryBuilder::source(1, 2, 60)
        .with_power_consumer(power_node, 100))
    // Processor: consumes item 1, produces item 2
    .factory(FactoryBuilder::processor(
        vec![(ItemType(1), 1)],  // inputs
        vec![(ItemType(2), 1)],  // outputs
        120,                      // ticks per cycle
    ).with_power_consumer(power_node, 100))
    .storage(1000)
    .connect_factories(0, 0, 1, 0)  // factory 0 output 0 → factory 1 input 0
    .connect_factory_to_storage(1, 0)  // factory 1 → storage 0
    .build();
```

### Builder Convenience Methods

```rust
SegmentBuilder::new()
    .connect_chain(&[0, 1, 2, 3])           // Linear chain: 0 → 1 → 2 → 3
    .connect_one_to_many(0, 0, &[1, 2, 3])  // Fan-out
    .connect_many_to_one(&[0, 1], 2)        // Fan-in
    .splitter(src, router, &[d1, d2])       // Source → router → destinations
    .merger(&[s1, s2], router, dest)        // Sources → router → destination
    .balancer(&[s1, s2], router, &[d1, d2]) // Load balancing
```

## License

See repository root for license information.
