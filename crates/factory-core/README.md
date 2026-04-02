# factory-core

Deterministic simulation engine for factory game logistics. This crate contains the core simulation logic for segments, factories, belts, power systems, and drone logistics.

## Usage: Prefer High-Level APIs

**Use `World` and `Segment` methods rather than accessing internal SoA arrays directly.**

For game engine integration, use [`factory-client`](../factory-client/README.md) which provides rendering caches and sub-tick interpolation on top of this crate.

### World API (Recommended)

```rust
use factory_core::{World, utils::builders::{FactoryBuilder, SegmentBuilder}};
use factory_core::logistics::SlotLimitConfig;

let mut world = World::new_sequential();

// Power setup
let power_node = world.add_power_node();
let network = world.network_for_node(power_node).unwrap();
let pg = world.add_passive_generator(1000);
world.attach_passive_generator(pg, power_node).unwrap();

// Slot limit config (registered in World so segments can reference it)
let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

// Add segment
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 2, 60)
        .with_power_consumer(power_node, 100))
    .storage(1000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_with_world(&world);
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
    let factory = mutation.add_factory(FactorySpec { ... });
    let storage = mutation.add_storage(StorageSpec { ... });
    mutation.add_edge(PendingEdgeSpec { ... });
});
```

### When to Access Internals

Only access `FactoryArrays`, `RouterArrays`, etc. directly when:
- Implementing new execution features in factory-core
- You need access that no high-level API provides (consider adding one)

## Module Structure

```
src/
├── logistics/          # Item transport: belts, buffers, routers, storage
│   ├── belt.rs              # Belt implementation (FIFO conveyor)
│   ├── belt_endpoints.rs    # BeltEndpoints (pub(crate), testing-only export)
│   ├── belt_sleep.rs        # BeltSleepArrays SoA
│   ├── buffer.rs            # ConnectionBufferArrays pool
│   ├── config.rs            # SlotLimitConfig, StackSizeConfig, registries
│   ├── router.rs            # RouterArrays, Router, port types
│   ├── stack.rs             # Stack, MultiStack
│   └── storage.rs           # Storage struct
├── production/         # Factory systems with SoA layout
├── power/              # Power networks and distribution
├── drone/              # Point-to-point drone logistics
│   ├── config.rs            # StationConfig, TransportCostConfig, SlotMode
│   ├── flight.rs            # FlightArrays (in-flight drone tracking)
│   ├── network.rs           # DroneNetwork (supply/demand matching)
│   ├── queues.rs            # DroneQueues (double-buffered IPC)
│   └── station.rs           # SegmentStationArrays (segment-local stations)
├── execution/          # Lazy eval, batch scheduling
├── world/              # Segment orchestration
│   ├── segment.rs           # Segment struct, topology caches
│   ├── segment/             # Execution submodules
│   │   ├── batch_exec.rs         # Batch execution core
│   │   ├── scalar_exec.rs        # Scalar component execution
│   │   ├── topology.rs           # Graph building, node indices
│   │   └── graph_algorithms.rs   # SCC, Tarjan's algorithm
│   ├── compiled_state.rs   # Compiled (mega-factory) execution mode
│   ├── graph.rs             # GraphNode, GraphEdge, GraphEndpoint
│   ├── mutation.rs          # SegmentMutation, RouterSpec
│   ├── orchestrator.rs      # World orchestrator
│   └── ...
└── utils/              # Builders, metrics, and test helpers
    ├── builders.rs          # SegmentBuilder, FactoryBuilder
    ├── metrics.rs           # Batch execution metrics printing
    ├── packed_bitmap.rs     # PackedBitmap
    ├── simd.rs              # SIMD helpers
    └── soa_lifecycle.rs     # TombstonedArrays, WakeableArrays traits
```

### logistics

Item transport primitives for conveyor belt systems:

| Type | Description |
|------|-------------|
| `Stack` | Batch of homogeneous items with `multiplicity` for efficient repeated stacks |
| `Belt` | FIFO conveyor tracking items with gaps; merges adjacent identical stacks |
| `BeltSleepArrays` | SoA storage for belt sleep/wake state (in `belt_sleep.rs`) |
| `ConnectionBufferArrays` | Unified SoA storage for all connection buffers |
| `Router` | Routes items from priority inputs to priority outputs, then round-robin |
| `RouterArrays` | SoA storage for router configuration and state |
| `RouterPortKind` | Priority or RoundRobin port classification |
| `PortDirection` | Input or Output direction |
| `Storage` | Item storage containers with configurable capacity |
| `SlotLimitConfig` | Per-item-type slot limits for storage (in `config.rs`) |
| `StackSizeConfig` | Global stack size configuration (in `config.rs`) |
| `SlotLimitConfigRegistry` | Registry of shared `SlotLimitConfig` entries (in `config.rs`) |

### production

Factory systems using Structure-of-Arrays (SoA) layout:

| Type | Description |
|------|-------------|
| `FactoryArrays` | SoA storage for all factory data (hot/warm/cold paths) |
| `FactoryConfig` | Recipe definition: inputs, outputs, cycle time, power, research |
| `FactoryPowerParams` | Power requirements for powered factories |
| `ResearchContribution` | Research points accumulated per completed cycle |

**Factory execution**: Consumes inputs per cycle, produces outputs after `ticks_per_cycle`, emits to connection buffers. Stalls when inputs insufficient, outputs full, or power unavailable. Factories with `ResearchContribution` accumulate research points on each cycle completion (segment-local counters merged by World each tick).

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

Point-to-point drone logistics between stations (inspired by Dyson Sphere Program). Uses queue-based IPC with three-phase execution:

1. **Network phase** (sequential): Ingest capacity/demand, schedule trips, advance flights, route notifications
2. **Segment phase** (parallel): Process dispatches, pickups, deliveries, returns; generate capacity/demand broadcasts
3. **Prepare next tick**

| Type | Description |
|------|-------------|
| `SegmentStationArrays` | Segment-local station state (SoA) |
| `SlotStateArrays` | Flat SoA for slot state (item counts, reservations, connections) |
| `FlightArrays` | Active drone flight tracking and cargo |
| `DroneNetwork` | Network-scoped supply/demand matching |
| `DroneQueues` | Double-buffered IPC between segments and networks |
| `StationConfig` | Station configuration (in `config.rs`) |
| `TransportCostConfig` | Distance-based transport cost config (in `config.rs`) |

**Transport modes**: `Local` (same-position stations) and `Global` (cross-position, coordinate-based distance matching). Closest supplier is preferred; dispatch failures are re-scheduled.

### execution

Lazy evaluation and batch scheduling:

| Type | Description |
|------|-------------|
| `BatchSchedule` | Pre-computed batch groups for layer-based execution |
| `ExecutionStep` | Individual execution step in topological order |
| `CompiledSegmentState` | Compiled (mega-factory) mode for balanced steady-state segments |

### world

Segment orchestration and graph structure:

| Type | Description |
|------|-------------|
| `World` | Contains segments, power networks, drone networks |
| `Segment` | Self-contained execution unit (see below) |
| `GraphEdge` | Unified edge type: belt + optional `GraphEndpoint` (handle + buffer) at each end |
| `GraphEndpoint` | Pairs `GraphConnectionHandle` with `BufferRef` (enforces invariant) |

## Key Types

### Segment

The `Segment` is the core execution unit containing:

```rust
pub struct Segment {
    id: SegmentId,

    // Components (all fields are pub(super), not externally accessible)
    belts: Vec<Belt>,
    storages: Vec<Storage>,

    // SoA arrays
    factory_arrays: FactoryArrays,
    router_arrays: RouterArrays,
    belt_sleep_arrays: BeltSleepArrays,
    connection_buffers: ConnectionBufferArrays,
    power_buffers: StationPowerBuffers,
    current_tick: Ticks,

    // Execution order and scheduling
    execution_order: Vec<ExecutionStep>,
    batch_schedule: BatchSchedule,

    // Segment-local drone logistics
    drone_state: SegmentDroneState,

    // Pre-computed neighbor indices (O(1) adjacency lookups)
    factory_to_upstream_belts: Vec<Vec<BeltId>>,
    factory_to_downstream_belts: Vec<Vec<BeltId>>,
    storage_to_upstream_belts: Vec<Vec<BeltId>>,
    storage_to_downstream_belts: Vec<Vec<BeltId>>,
    router_to_upstream_belts: Vec<Vec<BeltId>>,
    router_to_downstream_belts: Vec<Vec<BeltId>>,

    // Reusable scratch buffers (zero per-tick allocation)
    ff_completed_scratch: FixedBitSet,
    belt_classification: BeltClassificationResult,
    belt_io_results: Vec<(BeltId, BeltRunResult)>,
    factory_completing_scratch: Vec<FactoryId>,
    factory_idle_scratch: Vec<FactoryId>,
    factory_mid_cycle_scratch: Vec<FactoryId>,
    // ... additional factory partition scratch vectors

    // Power satisfaction (updated by World before each run())
    network_satisfactions: Vec<u64>,
    network_power_delivered: Vec<u64>,

    // Unified graph representation
    graph_edges: Vec<GraphEdge>,
    belt_to_graph_edge: Vec<usize>,       // O(1) dense index (NO_EDGE sentinel)

    // Topology-time caches (rebuilt on mutation)
    belt_has_input_cache: PackedBitmap,
    belt_has_output_cache: PackedBitmap,
    belt_io_topology_cache: Vec<BeltIoTopologyCacheEntry>,

    // Compiled execution
    compiled_state: Option<CompiledSegmentState>,
}
```

### Type Aliases

```rust
pub type ItemType = u16;   // Item identifier
pub type Energy = u64;     // Joules
pub type Power = u64;      // Joules per tick (J/tick)
pub type Ticks = u32;      // Simulation time
pub const ITEM_SIZE: u16 = 128;  // Size of one item slot on a belt
```

### Node IDs

```rust
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    StationSlot(SegmentLocalStationId, StationSlotId),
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

Never use `unsafe` for multiple mutable borrows. Use `split_at_mut` or dedicated methods like `get_pair_mut`.

## SoA Type Placement

SoA types belong in their domain module, not in `world/segment.rs`:

| Entity | SoA Type | Location |
|--------|----------|----------|
| Factory | `FactoryArrays` | `production/factory.rs` |
| Router | `RouterArrays` | `logistics/router.rs` |
| Belt | `BeltSleepArrays` | `logistics/belt_sleep.rs` |
| Connection Buffers | `ConnectionBufferArrays` | `logistics/buffer.rs` |
| Station Power | `StationPowerBuffers` | `power/buffers.rs` |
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
- `BufferFilter::Typed(ItemType)` = accepts only this item type
- `BufferFilter::RejectAll` = accepts nothing

New buffers default to reject-all. `set_recipe()` opens used buffers to their recipe types and locks unused buffers to reject-all. `clear_recipe()` sets all buffers back to reject-all.

## Test Organization

### External tests (`tests/`)

Tests compiled as a separate crate using only the public API:

```
tests/
├── common/           # Shared test utilities (assertions, segment helpers)
├── drone/            # Drone logistics (inter-segment, coordinates)
├── execution/        # Batch scheduling, compiled mode, determinism
├── logistics/        # Belt + buffer interactions (backpressure, routers, dangling belts)
├── power/            # Power systems (fuel bootstrap, partial satisfaction)
├── production/       # Factory + buffer chains (recipe change, stress test)
├── world/            # World orchestration (orchestrator)
├── mutation_coverage.rs
├── validation_coverage.rs
└── full_factory_manifold.rs
```

### Internal tests (`src/tests/`)

Tests needing `pub(crate)` access:

```
src/tests/
├── belt/             # Belt connection I/O, shrink group tests
└── factory/          # Brownout, batch execution, recipe change
```

### Inline tests

Simple, focused tests of a single struct or function stay inline in their source file.

## Building Segments

Use the builders in `utils` for constructing segments:

```rust
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());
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
    .storage(1000, cfg)
    .connect_factories(0, 0, 1, 0)  // factory 0 output 0 → factory 1 input 0
    .connect_factory_to_storage(1, 0)  // factory 1 → storage 0
    .build_with_world(&world);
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
