# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build and Test Commands

```bash
# Run all tests (nextest for unit/integration, cargo test for doctests)
cargo nextest run
cargo test --doc

# Run a specific test
cargo nextest run <test_name>

# Build
cargo build

# Check (faster than build, no codegen)
cargo check

# Format code (auto-runs on commit)
cargo fmt --all

# Lint (runs on commit, must pass with no warnings)
cargo clippy --all-targets --all-features -- -D warnings
```

## Pre-commit Hooks

The repository has a pre-commit hook that:
1. Runs `cargo fmt --all` and stages changes
2. Runs `cargo clippy` with `-D warnings` (treats warnings as errors)

Both must pass before commits succeed.

## Test Organization

Tests are organized by scope:

### Integration Tests (`crates/factory-core/tests/`)

Integration tests exercise multiple components together and live in the `tests/` directory:

```
tests/
├── common/              # Shared test utilities (assertions, segment helpers)
├── drone/               # Drone logistics (inter-segment, coordinates)
├── execution/           # Segment execution (batch scheduling, compiled mode, determinism)
├── logistics/           # Belt + buffer interactions (backpressure, travel times, routers)
├── power/               # Power systems (brownout, fuel bootstrap, partial satisfaction)
├── production/          # Factory + buffer chains (factory_arrays, simple_chain, recipe_change)
├── world/               # World orchestration (cross_segment, orchestrator)
└── *.rs                 # Entry point files declaring submodules
```

**Move a test to `tests/` if it:**
- Tests 2+ components interacting (e.g., Factory + Buffer, Belt + Router)
- Simulates multiple ticks across component boundaries
- Tests World or Segment orchestration

### Unit Tests (inline `#[cfg(test)]`)

Unit tests stay inline in their source files:

**Keep a test inline if it:**
- Tests a single struct or function in isolation
- Uses only the public API of one component
- Requires access to private fields or helper functions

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

## Code Architecture

This models factory game logistics inspired by Satisfactory's splitter-based item transport (as opposed to Factorio's inserter model).

### Modules (in factory-core)

- **`logistics`**: Item transport primitives (belts, connections, routers, storage)
- **`production`**: Factory/production systems with SoA (Structure-of-Arrays) layout
- **`power`**: Power generation and distribution between networks and segments
- **`execution`**: Lazy evaluation (sleep/wake), wave-based parallel execution, batch scheduling
- **`drone`**: Point-to-point drone logistics between stations (inspired by Dyson Sphere Program)
- **`world`**: Segment orchestration and high-level simulation scheduling
- **`utils`**: Utility builders and test helpers

### Logistics System

The logistics module models conveyor belt systems:

- **`Stack`**: A batch of homogeneous items with a `multiplicity` field for representing repeated identical stacks efficiently
- **`Belt`**: FIFO conveyor belt that tracks items with gaps between them. Items can merge when adjacent identical stacks collide. Uses `BeltItem` internally to track `next_item_dist` and `group_size` for efficient batch operations. Belts stall items at the front when there's no output endpoint.
- **`ConnectionBufferArrays`**: Unified SoA storage for all connection buffers between belts and other components. Contains `InputItemBuffer`/`OutputItemBuffer` (for factories/stations) and `InputStackBuffer`/`OutputStackBuffer` (single-stack for routers).
- **`Router`**: Operates on belt references, routing items from priority inputs to priority outputs first, then round-robin distribution. Borrows belts temporarily during execution.
- **`RouterArrays`**: SoA storage for router configuration and state (belt indices, round-robin indices, wake state).
- **`Storage`**: Item storage containers with configurable capacity and stack limits

### Production System

- **`FactoryArrays`**: SoA (Structure-of-Arrays) storage for all factory data:
  - Hot path: `is_awake`, `wake_at_tick`, `remaining_ticks_in_cycle`, `last_computed_tick`
  - Warm path: `ticks_per_cycle`, input/output connections
  - Cold path: `FactoryConfig` (input requirements, output products, power config)
- **Factory execution**: Consumes input items per cycle, produces outputs after `ticks_per_cycle`, emits to output connections. Stalls when inputs are insufficient, outputs are full, or power is unavailable.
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
- **`Segment`**: Self-contained execution unit with:
  - `belts: Vec<Belt>`, `storages: Vec<Storage>`
  - `factory_arrays: FactoryArrays` (SoA factory state)
  - `router_arrays: RouterArrays` (SoA router state)
  - `belt_sleep_arrays: BeltSleepArrays` (SoA belt sleep/wake state)
  - `connection_buffers: ConnectionBufferArrays` (unified buffer pool)
  - `graph_edges: Vec<GraphEdge>` (unified graph representation)
  - `power_buffers: StationPowerBuffers` (station energy buffers)
  - `station_arrays: SegmentStationArrays`, `drone_queues: DroneQueues`
  - `current_tick: Ticks`, `execution_order: Vec<ExecutionStep>`
  - `batch_schedule: BatchSchedule` (pre-computed batch groups for layer-based execution)
  - Factory-to-belt indices for O(1) lookup: `factory_to_upstream_belts`, `factory_to_downstream_belts`

- **`NodeId`**: `Factory(FactoryId)`, `Storage(StorageId)`, `StationSlot(StationRef, StationSlotId)`, or `Router(RouterId)`
- **`GraphEdge`**: Unified edge type connecting a belt between two `GraphConnectionHandle` endpoints

## Key Type Aliases

```rust
pub type ItemType = u16;   // Item identifier
pub type Energy = u64;     // Joules
pub type Power = u64;      // Watts (Joules per tick)
pub type Ticks = u64;      // Simulation time
pub const ITEM_SIZE: u32 = 128;  // Size of one item slot on a belt
```

## Design Philosophy

- **SoA over AoS**: Hot execution data uses Structure-of-Arrays for cache efficiency (e.g., `FactoryArrays`, `RouterArrays`, `StationPowerBuffers`)
- **Lazy evaluation**: Components sleep when idle and wake on events or scheduled ticks
- **Segment-local data**: All mutable state lives in segments for future parallelism
- **Compile-time checking**: Prefer compile-time over runtime checks (avoid `RefCell`)
- **Safe borrowing**: Use `split_at_mut` for multiple mutable references, never `unsafe`
- **Data-oriented design**: Keep systems modular; `World` orchestrates phases but doesn't absorb all storage

## Buffer Design

**Factories own internal buffers based on recipe requirements:**
- Buffer count = `max(num_inputs/num_outputs, recipe slot count)`
- Buffers are allocated when factories are created via `add_with_buffers()` or mutation API
- `change_recipe()` allocates new buffers on expansion, removes buffers on contraction
- Belt connections reference existing factory buffers (at the specified port index)
- Factory `input_buffer_ids` / `output_buffer_ids` are ordered lists matching recipe slots
- Item type matching happens at runtime via iteration (see `can_start_cycle`, `emit_outputs`)
- Position matters: buffer at index N corresponds to recipe requirement N

**Buffer allocation lifecycle:**
- **Factory creation**: Allocates input/output buffers based on recipe
- **Belt connection**: References existing factory buffer at `from_index`/`to_index`
- **Recipe expansion**: Allocates additional buffers, returns new IDs in `RecipeChangeResult`
- **Recipe contraction**: Removes excess buffers, displaces items, returns removed IDs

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
| Station (world) | `StationArrays` | `drone/station.rs` |
| Station (segment) | `SegmentStationArrays` | `drone/station.rs` |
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

Prefer these over guessing at types or searching manually.

### tree-sitter
Use tree-sitter for structural code analysis:
- Register this project before use: `register_project`
- `get_file_symbols` - List all functions, structs, etc in a file
- `run_query` - Find patterns across the codebase
- `search_project` - Text search with structural context

Use for refactoring tasks that need to understand code structure across multiple files.

## Future Work Notes

### Serialization (Serde)

When adding serde support for segments, consider introducing a unified `SleepState` DTO struct for clean serialization of component wake state. The struct would contain:
- `wake_at_tick: Option<Ticks>` - scheduled wake tick
- `last_computed_tick: Ticks` - for lazy fast-forward

Currently wake state is stored in SoA arrays (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`). For serialization, a unified DTO would simplify the serialize/deserialize paths.