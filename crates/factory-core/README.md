# factory-core

Deterministic simulation engine for factory game logistics. This crate contains the core simulation logic for segments, factories, belts, power systems, and drone logistics.

## Status: Internal Library

This crate is primarily internal to the factory-lib workspace. For game engine integration, use [`factory-client`](../factory-client/README.md) which provides a higher-level API with rendering caches and sub-tick interpolation.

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
- Factory `input_buffer_ids` / `output_buffer_ids` are unordered lists
- Item type matching happens at runtime via iteration
- Belt connection = buffer allocation; recipe change = filter update only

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
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder, EdgeSpec};

let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 1, 60))  // Item type 1, qty 1, 60 ticks
    .factory(FactoryBuilder::transformer(1, 2, 1, 1, 120))  // 1->2, 120 ticks
    .storage(2)  // Accept item type 2
    .edge(EdgeSpec::factory_to_factory(0, 1))
    .edge(EdgeSpec::factory_to_storage(1, 0))
    .build();
```

## License

See repository root for license information.
