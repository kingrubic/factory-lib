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
- **`execution`**: Lazy evaluation (sleep/wake), wave-based parallel execution, compiled segment execution
- **`drone`**: Point-to-point drone logistics between stations (inspired by Dyson Sphere Program)
- **`world`**: Segment orchestration and high-level simulation scheduling
- **`utils`**: Utility builders and test helpers

### Logistics System

The logistics module models conveyor belt systems:

- **`Stack`**: A batch of homogeneous items with a `multiplicity` field for representing repeated identical stacks efficiently
- **`Belt`**: FIFO conveyor belt that tracks items with gaps between them. Items can merge when adjacent identical stacks collide. Uses `BeltItem` internally to track `next_item_dist` and `group_size` for efficient batch operations. Belts stall items at the front when there's no output endpoint.
- **`BufferedInputConnection` / `BufferedOutputConnection`**: Buffered connection points between belts and other components. Output connections emit `Stack`s at a configured `output_stack_size`
- **`Router`**: Operates on belt references, routing items from priority inputs to priority outputs first, then round-robin distribution. Borrows belts temporarily during execution.
- **`RouterArrays`**: SoA storage for router configuration and state (belt indices, round-robin indices, wake state). Routers only wake on events (no timed wakes).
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

- **`SleepState`**: Tracks `is_awake` (event-woken), `wake_at_tick` (timed wake), `last_computed_tick` (for lazy observation)
- **`WakeEvent`**: Events that wake sleeping components (`ItemsArrived`, `SpaceAvailable`, `ItemAtFront`, `SpaceAtBack`, `PowerAvailable`)
- **`WakeQueue`**: Segment-local queue for pending and deferred wake events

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

- **`World`**: Contains segments and power networks. Orchestrates three-phase execution.
- **`Segment`**: Self-contained execution unit with:
  - `belts: Vec<Belt>`, `storages: Vec<Storage>`
  - `factory_arrays: FactoryArrays` (SoA factory state)
  - `router_arrays: RouterArrays` (SoA router state)
  - `belt_sleep_arrays: BeltSleepArrays` (SoA belt sleep/wake state)
  - `edges: Vec<Edge>` (belt connections between nodes)
  - `power_buffers: StationPowerBuffers` (station energy buffers)
  - `wake_queue: WakeQueue`, `current_tick: Ticks`
  - `execution_order: Vec<ExecutionStep>`, `wake_bitmap: PackedBitmap` (batched execution scheduling)
  - `batch_schedule: BatchSchedule` (pre-computed batch groups for layer-based execution)

- **`NodeId`**: Either `Factory(FactoryId)` or `Storage(StorageId)`
- **`Edge`**: Connects a belt between two node connections, with pre-computed wake targets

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
| Generator | `GeneratorArrays` | `power/generator.rs` |
| Station Power | `StationPowerBuffers` | `power/buffers.rs` |
| Station (world) | `StationArrays` | `drone/station.rs` |
| Station (segment) | `SegmentStationArrays` | `drone/station.rs` |
| Flight | `FlightArrays` | `drone/flight.rs` |
| Drone Queues | `DroneQueues` | `drone/queues.rs` |
| Storage | `StorageId` | `logistics/storage.rs` |

**`segment.rs` should only contain:** `Segment` struct, `NodeId`, `Edge`, `ConnectionHandle`, and interpreted execution methods.

When adding new SoA types, place them alongside their primary entity type (e.g., `FooArrays` goes in the same file as `Foo`).

## Segment Compilation Module Layout

Compilation-related code is split by purpose:

| Module | Purpose |
|--------|---------|
| `execution/compiled.rs` | Pure state types (`CompiledSegmentState`, `InterruptionReason`, `CompilationMode`) |
| `world/compiled_segment.rs` | Compilation orchestration (`impl Segment` methods: `validate`, `compile`, `decompile`, `run_compiled`) |
| `world/segment.rs` | Core Segment struct, interpreted execution, general accessors |
| `world/validation.rs` | Flow graph analysis, throughput validation |

When adding compilation features:
- **New interruption types or state**: Add to `execution/compiled.rs`
- **New validation rules**: Add to `world/validation.rs`
- **New `impl Segment` methods for compiled mode**: Add to `world/compiled_segment.rs`
- **General segment methods (not compilation-specific)**: Add to `world/segment.rs`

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

When adding serde support for segments, consider reintroducing a `SleepState` DTO struct for clean serialization of component wake state. The struct would contain:
- `wake_at_tick: Option<Ticks>` - scheduled wake tick
- `last_computed_tick: Ticks` - for lazy fast-forward

Currently, Belt stores these as raw fields (`wake_at_tick`, `last_computed_tick`) and FactoryArrays/BeltSleepArrays store them in SoA arrays. For serialization, a unified DTO would simplify the serialize/deserialize paths.