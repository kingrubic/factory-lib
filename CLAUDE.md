# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build and Test Commands

```bash
# Run all tests (nextest for unit/integration, cargo test for doctests)
# Uses --features sanity-check for fast per-commit runs (~seconds for stress tests)
cargo nextest run --features sanity-check
cargo test --doc

# Run all tests including full stress tests (~45s extra)
# Use --all-features to enable stress-tests feature (larger entity counts, more ticks)
cargo nextest run --all-features

# Run a specific test
cargo nextest run --features sanity-check <test_name>

# Build
cargo build

# Check (faster than build, no codegen)
cargo check

# Format code (auto-runs on commit)
cargo fmt --all

# Lint (runs on commit, must pass with no warnings)
cargo clippy --all-targets --all-features -- -D warnings
```

### Sanity-Check Feature

The `sanity-check` feature flag enables runtime invariant checking (`debug_assert!`) inside `sanity_check()` methods on `Segment`, `ConnectionBufferArrays`, `RouterArrays`, `FactoryArrays`, etc. These checks catch bugs like tombstone bookkeeping errors that are invisible without the flag.

**Always run tests with `--features sanity-check`** (or `--all-features` for full stress tests). Test failures are almost never transient — if a test fails, it's a real bug. The sanity-check feature is the most common reason a test passes without flags but fails with them.

### Stress-Tests Feature

The `stress-tests` feature flag scales up stress test constants (more entities, more ticks). Without it, stress tests run with smaller configurations (~10 producers, ~200 ticks) that still exercise the same code paths. With it, tests use the full scale (~50 producers, ~2500-5000 ticks). Use `--all-features` to include stress tests, or `--features sanity-check` for fast per-commit runs.

## Pre-commit Hooks

The repository has a pre-commit hook that:
1. Runs `cargo fmt --all` and stages changes
2. Runs `cargo clippy` with `-D warnings` (treats warnings as errors)

Both must pass before commits succeed.

## Test Organization

Tests are organized by API access level:

### External tests (`crates/factory-core/tests/`)

Tests in `tests/` are compiled as a separate crate and can only use the **public API**. Both unit-style and integration-style tests belong here as long as they only need `pub` items.

```
tests/
├── common/              # Shared test utilities (assertions, segment helpers)
├── drone/               # Drone logistics (inter-segment, coordinates)
├── execution/           # Segment execution (batch scheduling, compiled mode, determinism)
├── logistics/           # Belt + buffer interactions (backpressure, travel times, routers)
├── power/               # Power systems (fuel bootstrap, partial satisfaction)
├── production/          # Factory + buffer chains (factory_arrays, simple_chain, recipe_change)
├── world/               # World orchestration (orchestrator)
└── *.rs                 # Entry point files declaring submodules
```

### Internal tests (`crates/factory-core/src/tests/`)

Integration-style tests that need `pub(crate)` methods or internal helpers to set up specific scenarios live in `src/tests/`. These are compiled as part of the crate and have full access to `pub(crate)` items, but are kept separate from source files to avoid bloating them.

```
src/tests/
├── mod.rs               # Declares submodules
└── factory/             # Factory integration tests needing pub(crate) access
    ├── brownout.rs      # Power brownout scenarios (factory + power network interaction)
    ├── batch_execution.rs # Batch scheduling (classify, emit, consume-start)
    └── recipe_change.rs # Mid-cycle recipe change behavior
```

### Inline tests (inline `#[cfg(test)]`)

Simple, focused tests of a single struct or function stay inline in their source file. Keep inline tests limited to the type they're colocated with — if a test exercises multiple components or grows into a multi-scenario suite, move it to `src/tests/`.

### Section Comments

Large test modules use section comments for organization:

```rust
// =========================================================================
// Wake Scheduling Tests
// =========================================================================

#[test]
fn wake_at_tick_schedules_correctly() { ... }
```

Common section groupings:
- **Panic/Validation Tests** - Input validation, bounds checking
- **Single Item Tests** - Basic operations with one item
- **Multi-Item Tests** - Batch operations, grouping behavior
- **Backpressure/Stall Tests** - Flow control, blocking conditions
- **State Query Tests** - Getters, inspection methods

## Workspace Structure

This is a Cargo workspace for factory game simulation with QUIC-based networking:

```
factory-lib/
├── Cargo.toml                    # Workspace root
├── crates/
│   ├── factory-types/           # Shared primitives + IDs (wire format)
│   ├── factory-core/            # Deterministic segment simulation
│   ├── factory-protocol/        # Network messages (rkyv serialization)
│   ├── factory-server/          # Authoritative QUIC server
│   └── factory-client/          # Game engine integration library
```

### Crate Dependency Graph

```
              factory-types
                    │
          ┌─────────┼─────────┐
          │         │         │
          ▼         ▼         ▼
     factory-core  factory-protocol
          │         │         │
          ├─────────┼─────────┤
          │         │         │
          ▼         ▼         ▼
     factory-server      factory-client
```

### Crate Descriptions

| Crate | Description |
|-------|-------------|
| **factory-types** | Shared ID types and primitives with rkyv derives for wire format |
| **factory-core** | Deterministic simulation: segments, factories, belts, power, drones |
| **factory-protocol** | Network messages: `ServerTick`, `ClientHello`, `ServerWelcome`, etc. |
| **factory-server** | Authoritative server running full `World` simulation via QUIC |
| **factory-client** | Client library for Bevy/Godot with local simulation + server sync |

## API Usage Best Practices

**Prefer high-level APIs over direct internal access.** The library has a three-layer hierarchy:

```
ClientSubsystem (factory-client)  ← Game engine integration, rendering caches
       │
       ▼
    World (factory-core)          ← Orchestration, power networks, queries
       │
       ▼
   Segment (factory-core)         ← Self-contained simulation unit
```

### Layer Selection Guide

**Game clients should only depend on `factory-client`.** It re-exports `factory_core` and `factory_types` so game crates never need those as direct dependencies. All mutations should go through `ClientSubsystem`, which keeps render caches in sync. Use `client.world()` for read-only queries only.

| Goal | Use This Layer | Example Method |
|------|----------------|----------------|
| Game engine integration | `ClientSubsystem` | `new_offline()`, `tick()`, `belt_cache_mut()` |
| All mutations (game client) | `ClientSubsystem` | `mutate_segment()`, `add_power_node()`, `add_segment()` |
| Add/remove segments | `ClientSubsystem` | `add_segment()`, `insert_segment()`, `remove_segment()` |
| Power infrastructure | `ClientSubsystem` | `add_power_node()`, `add_passive_generator()` |
| Fluid networks | `ClientSubsystem` | `add_fluid_network()`, `attach_fluid_input_to_network()` |
| Drone networks | `ClientSubsystem` | `add_drone_network()`, `set_station_coords()` |
| Energy buffers | `ClientSubsystem` | `add_energy_buffer()`, `attach_energy_buffer()` |
| Research accumulation | `ClientSubsystem` | `drain_research()`, `research_points()` |
| Research caps | `ClientSubsystem` | `set_research_cap()`, `remove_research_cap()`, `is_research_capped()` |
| Query entity counts | `ClientSubsystem` | `factory_count()`, `belt_count()`, `storage_count()` |
| Query via world (read-only) | `client.world()` | `segment_count()`, `segment_ids()` |
| Add entities at runtime | `ClientSubsystem` | `mutate_segment()` → `SegmentMutation` |
| Build test segments | `SegmentBuilder` | `factory()`, `storage()`, `connect_factories()` |

### Do NOT Access Internal Arrays Directly

Avoid reaching into `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, etc. directly unless:
- You're implementing a new execution feature in factory-core
- You need access that no high-level API provides (consider adding one)

**Bad:**
```rust
// Reaching into internals
let segment = world.segment(id).unwrap().lock().unwrap();
let progress = segment.factory_arrays.remaining_ticks_in_cycle[factory_id.0 as usize];
```

**Good:**
```rust
// Use World query API
let stats = world.factory_network_stats(FactoryRef::new(segment_id, factory_id))?;
```

### ClientSubsystem Usage (Game Engines)

```rust
// Create offline client for single-player
let mut client = ClientSubsystem::new_offline();

// Add segments and power networks
let segment_id = client.add_segment(segment)?;
let network_id = client.add_power_network(network)?;

// Game loop
loop {
    // Run one tick (32 TPS)
    let outputs = client.tick();

    // Render with interpolation
    let render_tick = RenderTick::new(client.current_tick(), frame_fraction);
    if let Some(cache) = client.services_mut().belt_cache_mut(segment_id) {
        let distances = cache.get_mut(belt_id).distances(render_tick);
        // Use distances for smooth item animation
    }
}
```

### Rendering Caches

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

        // Producer buffers are static snapshots (no interpolation)
        let fill = entry.producer_fill_ratio(0);               // Option<f32>, 0.0-1.0
    }
}
```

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

### World Usage (Direct Simulation)

```rust
let mut world = World::new_sequential();

// Power setup
let power_node = world.add_power_node();
let network_id = world.network_for_node(power_node).unwrap();
world.add_passive_generator(network_id, 1000)?;

// Add segment
let segment_id = world.add_segment(segment)?;

// Run simulation
for _ in 0..100 {
    let woken = world.run();  // One tick
}

// Query state via World APIs
let items = world.storage_item_count(StorageRef::new(segment_id, storage_id))?;
let satisfaction = world.power_satisfaction(network_id)?;  // 0-1024 (1024 = 100%)
```

### Segment Mutation (Runtime Changes)

**Game clients must use `ClientSubsystem::mutate_segment()`** which automatically prunes render caches for removed entities. Using `World::mutate_segment()` directly bypasses cache invalidation.

```rust
// Preferred: through ClientSubsystem (keeps caches in sync)
client.mutate_segment(segment_id, |mutation| {
    // Add factory
    let factory = mutation.add_factory(FactorySpec {
        ticks_per_cycle: 60,
        inputs: vec![(ItemType(1), 1)],
        outputs: vec![(ItemType(2), 1)],
        power_role: PowerRole::consumer(100),
        power_node_id: Some(power_node),
    })?;

    // Add storage
    let storage = mutation.add_storage(StorageSpec {
        capacity: 1000,
        ..Default::default()
    })?;

    // Connect them
    mutation.add_edge(PendingEdgeSpec {
        from: PendingNode::Factory { id: factory, port: 0 },
        to: PendingNode::Storage { id: storage },
        belt_length: 512,
    })?;

    mutation.commit()
})?;
```

#### Router Mutation

Routers can be created, connected, and disconnected at runtime:

```rust
world.mutate_segment(segment_id, |mutation| {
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
mutation.connect_belt_to_router(belt_id, BeltEnd::Front, router_id, RouterPortKind::RoundRobin);
let result = mutation.commit().unwrap();

// Disconnect reports any items lost from the connection buffer
let mut mutation = segment.begin_mutation();
mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
let result = mutation.commit().unwrap();
if result.item_loss.has_losses() {
    // result.item_loss.router_buffers contains (RouterId, Stack) pairs
}
```

### Test Setup with Builders

```rust
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

#[test]
fn production_chain() {
    let mut world = World::new_sequential();

    // Power
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    // Slot limit config for storages
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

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
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run and verify
    for _ in 0..200 {
        world.run();
    }

    assert!(world.storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0))).unwrap() > 0);
}
```

### Builder Convenience Methods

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

## Code Architecture

This models factory game logistics inspired by Satisfactory's splitter-based item transport (as opposed to Factorio's inserter model).

### Modules (in factory-core)

- **`logistics`**: Item transport primitives (belts, connections, routers, storage)
- **`production`**: Factory/production systems with SoA (Structure-of-Arrays) layout
- **`power`**: Power generation and distribution between networks and segments
- **`execution`**: Lazy evaluation (sleep/wake), parallel execution, batch scheduling
- **`drone`**: Point-to-point drone logistics between stations (inspired by Dyson Sphere Program). Config types in `drone/config.rs`, stations in `drone/station.rs`, flights in `drone/flight.rs`, queues in `drone/queues.rs`
- **`world`**: Segment orchestration and high-level simulation scheduling
- **`utils`**: Utility builders and test helpers

### Logistics System

The logistics module models conveyor belt systems:

- **`Stack`**: A batch of homogeneous items with a `multiplicity` field for representing repeated identical stacks efficiently
- **`Belt`**: FIFO conveyor belt that tracks items with gaps between them. Items can merge when adjacent identical stacks collide. Uses `BeltItem` internally to track `next_item_dist` and `group_size` for efficient batch operations. Belts stall items at the front when there's no output endpoint.
- **`ConnectionBufferArrays`**: Unified SoA storage for all connection buffers between belts and other components. Contains `InputItemBuffer`/`OutputItemBuffer` (for factories/stations) and `InputStackBuffer`/`OutputStackBuffer` (single-stack for routers).
- **`Router`**: Operates on belt references, routing items from priority inputs to priority outputs first, then round-robin distribution. Borrows belts temporarily during execution.
- **`RouterArrays`**: SoA storage for router configuration and state (belt indices, round-robin indices, wake state). Provides `router_info()` for querying connection topology (`RouterInfo`), and `append_port()`/`remove_port()` for runtime modification. `RouterPortKind` enum distinguishes priority vs round-robin; `PortDirection` distinguishes input vs output.
- **`Storage`**: Item storage containers with configurable capacity and per-item slot limits via `SlotLimitConfigId` (referencing a shared config in the World's `SlotLimitConfigRegistry`)

### Production System

- **`FactoryArrays`**: SoA (Structure-of-Arrays) storage for all factory data:
  - Hot path: `is_awake`, `wake_at_tick`, `remaining_ticks_in_cycle`, `last_computed_tick`
  - Warm path: `ticks_per_cycle`, input/output connections
  - Cold path: `FactoryConfig` (input requirements, output products, power config, research contribution)
- **Factory execution**: Consumes input items per cycle, produces outputs after `ticks_per_cycle`, emits to output connections. Stalls when inputs are insufficient, outputs are full, or power is unavailable.
- **Research accumulation**: Factories with `ResearchContribution` config accumulate research points on each completed cycle. Counters are segment-local and merged by World each tick. Game clients drain via `client.drain_research()`. Research caps (`set_research_cap()`) output-block factories when accumulated points reach the cap; factories resume when the cap is raised or points are drained.
- **Powered factories**: Declared via `FactoryPowerParams` with energy requirements (no buffers - uses network satisfaction ratios directly).

### Scheduling System (Lazy Evaluation)

Components skip execution when idle using a sleep/wake system:

- **Sleep state fields**: Each SoA type (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`) tracks `wake_at_tick` (timed wake) and `last_computed_tick` (for lazy observation)
- **Wake events**: Components wake on events like items arriving, space becoming available, or power availability
- **Deferred wakes**: All wakes are deferred to the next tick for consistent item propagation

Sleep conditions:
- **Factories**: Sleep mid-cycle until completion tick; sleep when waiting for inputs/outputs/power
- **Belts**: Sleep when empty with no input; sleep when items blocked at front with no output
- **Routers**: Sleep when inputs empty or outputs full

### Power System

- **Power networks** generate energy and distribute it to segments via satisfaction ratios.
- **`StationPowerBuffers`** (in `power/buffers.rs`): Segment-local SoA storage for station energy buffers. Stations accumulate energy based on network satisfaction and consume it per-trip.
- **Factory power**: Factories use network satisfaction ratios directly (no per-factory buffers). Production speed scales with satisfaction.
- **Execution model** is explicitly three-phase in `World::run`:
  1. Generate energy on each network.
  2. Distribute energy from networks into segment-local station buffers.
  3. Run segments independently using satisfaction ratios and local power buffers.
- **Parallelism preservation**: Keeping power buffers local to segments preserves future opportunities to run segments in parallel without shared mutable state.

### World and Segment Structure

- **`World`**: Contains segments, power networks, and drone networks. Orchestrates three-phase execution.
  - **Key methods**: `run()`, `add_segment()`, `add_power_node()`, `add_passive_generator()`, `power_satisfaction()`, `storage_item_count()`, `mutate_segment()`
  - **Segment access**: `world.segment(id)` returns `Option<Arc<Mutex<Segment>>>` - lock immediately and release quickly

- **`Segment`**: Self-contained execution unit with internal SoA storage.
  - **Key methods**: `factory_count()`, `belt_count()`, `storage_count()`, `alive_belts()`, `begin_mutation()`
  - **Internal storage** (prefer high-level APIs over direct access):
    - `belts: Vec<Belt>`, `storages: Vec<Storage>`
    - `factory_arrays: FactoryArrays` (SoA factory state)
    - `router_arrays: RouterArrays` (SoA router state)
    - `belt_sleep_arrays: BeltSleepArrays` (SoA belt sleep/wake state)
    - `connection_buffers: ConnectionBufferArrays` (unified buffer pool)
    - `graph_edges: Vec<GraphEdge>` (unified graph representation)

- **`NodeId`**: `Factory(FactoryId)`, `Storage(StorageId)`, `StationSlot(StationRef, StationSlotId)`, or `Router(RouterId)`
- **`GraphEdge`**: Unified edge type connecting a belt between two `GraphConnectionHandle` endpoints

## Key Type Aliases

```rust
// Simulation primitives
pub type Ticks = u32;              // Simulation time (~4.29B ticks, ~2.27 years at 60 TPS)
pub type Energy = u64;             // Joules
pub type Power = u64;              // Watts (Joules per tick)
pub const ITEM_SIZE: u32 = 128;    // Size of one item slot on a belt
pub const TICK_NEVER: Ticks = Ticks::MAX;  // Sentinel: no wake scheduled

// Item types
pub type ItemType = u16;           // Item identifier

// Belt types
pub type BeltSpeed = u8;           // Distance units per tick (1..=ITEM_SIZE)
pub type BeltDistance = u16;       // Belt distance in world units (max ~511 items)

// Fluid types
pub type FluidType = u16;          // Fluid identifier (parallel to ItemType)
pub type FluidVolume = u32;        // Volume in millibuckets (mB); 1000 mB = 1 bucket
pub type CompactFluidVolume = u16; // Narrow FluidVolume for per-factory SoA buffers (max ~65 buckets)
pub type FluidRate = u32;          // Fluid flow rate in mB/tick
```

All ID types (`PowerNetworkId`, `FluidNetworkId`, `StationId`, etc.) use `u32` internally and provide `NONE`/`is_none()`/`to_option()` sentinel methods for Option-free SoA storage.

## Design Philosophy

- **Memory bandwidth over compute**: Factory simulations are bottlenecked by memory bandwidth and cache pressure, not ALU throughput. Thousands of entities are ticked per frame, so the hot loop is "load state, do trivial math, store state" repeated across large arrays. Optimise for fewer cache misses and smaller working sets — not fewer instructions. This principle motivates SoA layout, sleep/wake skipping, and keeping hot fields narrow.
- **SoA over AoS**: Hot execution data uses Structure-of-Arrays for cache efficiency (e.g., `FactoryArrays`, `RouterArrays`, `StationPowerBuffers`)
- **Lazy evaluation**: Components sleep when idle and wake on events or scheduled ticks
- **Segment-local data**: All mutable state lives in segments for future parallelism
- **Compile-time checking**: Prefer compile-time over runtime checks (avoid `RefCell`)
- **Safe borrowing**: Use `split_at_mut` for multiple mutable references, or use disjoint field borrows, never `unsafe`
- **Data-oriented design**: Keep systems modular; `World` orchestrates phases but doesn't absorb all storage
- **Sentinel values over `Option` in SoA arrays**: Never use `Vec<Option<T>>` in SoA types — `Option<T>` doubles the width of small types (e.g., `Option<usize>` = 16 bytes vs 8 bytes), wasting cache lines across thousands of entities. Use sentinel constants instead (e.g., `PowerNetworkId::NONE`). All ID types provide `NONE`, `is_none()`, and `to_option()`. Public API methods may still accept/return `Option<T>` — the sentinel is an internal storage detail. `Option` is fine for cold-path SoA fields and non-SoA fields where there's no multiplicative cache pressure.

## Buffer Design

**Factories own internal buffers based on recipe requirements:**
- Buffer count = `max(num_inputs/num_outputs, recipe slot count)`
- Buffers are allocated when factories are created via `add_with_buffers()` or mutation API
- Buffer management and recipe setting are independent operations:
  - `resize_buffers()` allocates/deallocates buffers, returns `BufferResizeResult`
  - `set_recipe()` validates sufficient buffers exist, updates filters, displaces incompatible items, returns `SetRecipeResult`
  - `clear_recipe()` clears the recipe and sets all factory buffers to reject-all, returning displaced items
- Belt connections reference existing factory buffers (at the specified port index)
- Factory `input_buffer_ids` / `output_buffer_ids` are ordered lists matching recipe slots
- Each buffer is typed to exactly one item type (typed ports). Buffer N maps 1:1 to recipe slot N
- Hot-path methods (`can_start_cycle`, `consume_inputs`, `emit_outputs`) use direct indexed access

**Buffer filter semantics (typed ports):**
- `BufferFilter::Typed(ItemType)` = accepts only this item type
- `BufferFilter::RejectAll` = accepts nothing

**Buffer allocation lifecycle:**
- **Factory creation**: Allocates buffers with recipe-based filters (or reject-all if no recipe)
- **Belt connection**: References existing factory buffer at `from_index`/`to_index`
- **Buffer resize**: `resize_buffers()` grows/shrinks buffer count; new buffers default to reject-all filter. Displaces items from removed buffers, disconnects graph edges referencing removed buffers
- **Recipe set**: `set_recipe()` validates buffer counts, updates filters on used buffers to match recipe types, sets unused buffers to reject-all, displaces type-incompatible items
- **Recipe clear**: `clear_recipe()` removes recipe, sets all buffers to reject-all, returns displaced items

## Breaking Changes Policy

**Breaking changes are acceptable.** This library is in active development and API stability is not a priority. When refactoring:
- Remove deprecated APIs rather than maintaining backward compatibility
- Update serialization formats as needed (saved state compatibility is not required)
- Simplify code by removing legacy code paths
- Update all call sites when changing APIs

## SoA Type Placement Guidelines

SoA (Structure-of-Arrays) types belong in their domain module, not in `world/segment.rs`:

| Entity | SoA Type | Location |
|--------|----------|----------|
| Factory | `FactoryArrays` | `production/factory.rs` |
| Router | `RouterArrays` | `logistics/router.rs` |
| Belt | `BeltSleepArrays` | `logistics/belt.rs` |
| Connection Buffers | `ConnectionBufferArrays` | `logistics/buffer.rs` |
| Station Power | `StationPowerBuffers` | `power/buffers.rs` |
| Station (segment) | `SegmentStationArrays` | `drone/station.rs` |
| Slot State | `SlotStateArrays` | `drone/station.rs` |
| Flight | `FlightArrays` | `drone/flight.rs` |
| Drone Queues | `DroneQueues` | `drone/queues.rs` |
| Storage | `StorageId` | `logistics/storage.rs` |

**`segment.rs` should only contain:** `Segment` struct and execution methods. (`NodeId` is in `factory-types`, graph types in `world/graph.rs`.)

When adding new SoA types, place them alongside their primary entity type (e.g., `FooArrays` goes in the same file as `Foo`).

## Rust Edition

Uses Rust edition 2024.

## Safe Borrowing Patterns

**Never use `unsafe` for multiple mutable borrows.** Use these safe patterns:

### Multiple indices from a Vec/slice
Use `split_at_mut` iteratively:
```rust
let mut indices = [(2, Tag::A), (5, Tag::B), (7, Tag::C)];
indices.sort_by_key(|(idx, _)| *idx);

let mut remaining = slice;
let mut offset = 0;
for (idx, tag) in indices {
    let local_idx = idx - offset;
    let (left, right) = remaining.split_at_mut(local_idx + 1);
    let item_ref = &mut left[local_idx];
    // use item_ref...
    remaining = right;
    offset = idx + 1;
}
```

### Connection pairs from FactoryArrays
Use the dedicated `connection_pair_mut` method:
```rust
let (output_conn, input_conn) = factory_arrays.connection_pair_mut(
    from_id, from_index,
    to_id, to_index,
);
```

### Destructure before closure for disjoint field borrows
Rust's borrow checker doesn't do field-level tracking through `self` inside closures. Destructure fields into separate references before the closure:
```rust
// BAD: borrow checker sees &mut self captured by closure
self.map.retain(|_, v| {
    self.other_field.do_something(v); // ERROR: cannot borrow self
    true
});

// GOOD: destructure first, closure captures disjoint fields
let other_field = &mut self.other_field;
self.map.retain(|_, v| {
    other_field.do_something(v); // OK: disjoint borrow
    true
});
```

## MCP Tools Available

### Memory (Knowledge Graph)
Use the memory tools to maintain persistent notes about this codebase:
- **Store** architectural decisions, patterns, conventions, and gotchas as entities
- **Retrieve** relevant memories before major work to inform your approach
- Entity types to use: `Module`, `Convention`, `Decision`, `Gotcha`, `Pattern`, `Dependency`
- Create relations between entities (e.g., `AuthModule DEPENDS_ON DatabaseModule`)

When you discover something important about this codebase that would be useful to remember across sessions, store it. Keep it up to date and timestamp learnings so we can review old knowledge and either prune it or mark it as still valid. 

### rust-analyzer
Use rust-analyzer tools for accurate Rust code intelligence:
- `get_hover` - Get type info and docs for symbols
- `find_definition` - Jump to where something is defined
- `find_references` - Find all usages of a symbol
- `get_diagnostics` - Get compiler errors/warnings for a file

Prefer this over guessing at types or searching manually.

Use for refactoring tasks that need to understand code structure across multiple files.

## Quick Reference: Common Operations

Game clients should use `ClientSubsystem` for all mutations. Use `client.world()` for read-only queries.

| Operation | Crate | API |
|-----------|-------|-----|
| Create offline game | factory-client | `ClientSubsystem::new_offline()` |
| Run one tick | factory-client | `client.tick()` |
| Run one tick (direct) | factory-core | `world.run()` |
| Get current tick | both | `client.current_tick()` / `world.current_tick()` |
| Add segment (auto-ID) | factory-client | `client.add_segment(seg)` |
| Insert segment (fixed ID) | factory-client | `client.insert_segment(id, seg)` |
| Remove segment | factory-client | `client.remove_segment(id)` |
| Add power node | factory-client | `client.add_power_node()` |
| Remove power node | factory-client | `client.remove_power_node(id)` |
| Add generator | factory-client | `client.add_passive_generator(network, watts)` |
| Remove generator | factory-client | `client.remove_passive_generator(network, watts)` |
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
| Query fluid buffers | factory-client | `client.factory_fluid_buffer_info(FactoryRef)` |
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
| Add fluid network | factory-client | `client.add_fluid_network(FluidType)` |
| Remove fluid network | factory-client | `client.remove_fluid_network(id)` |
| Fluid satisfaction | factory-client | `client.fluid_satisfaction(network_id)` |
| Fluid pool level | factory-client | `client.fluid_pool_level(network_id)` |
| Fluid network stats | factory-client | `client.fluid_network_stats(network_id)` |
| Add fluid source | factory-client | `client.add_passive_fluid_source(network, rate)` |
| Add tank capacity | factory-client | `client.add_tank_capacity(network, capacity)` |
| Add fluid to pool | factory-client | `client.add_fluid_to_pool(network, amount)` |
| Attach fluid input | factory-client | `client.attach_fluid_input_to_network(factory, idx, net)` |
| Attach fluid output | factory-client | `client.attach_fluid_output_to_network(factory, idx, net)` |
| Detach fluid input | factory-client | `client.detach_fluid_input(factory, idx)` |
| Detach fluid output | factory-client | `client.detach_fluid_output(factory, idx)` |
| Query fluid buffers | factory-client | `client.factory_fluid_buffer_info(FactoryRef)` |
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
| Build test segment | factory-core | `SegmentBuilder::new()...build_with_world(&world)` |

## Future Work Notes

### Serialization (Serde)

When adding serde support for segments, consider introducing a unified `SleepState` DTO struct for clean serialization of component wake state. The struct would contain:
- `wake_at_tick: Option<Ticks>` - scheduled wake tick
- `last_computed_tick: Ticks` - for lazy fast-forward

Currently wake state is stored in SoA arrays (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`). For serialization, a unified DTO would simplify the serialize/deserialize paths.