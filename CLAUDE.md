# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build and Test Commands

```bash
# Run all tests
cargo test

# Run a specific test
cargo test <test_name>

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

## Code Architecture

This is a Rust library for modeling factory game logistics, inspired by Satisfactory's splitter-based item transport (as opposed to Factorio's inserter model).

### Core Modules

- **`types`**: Primitive types (`ItemType`, `ItemBatch`, `ITEM_WIDTH` constant)
- **`logistics`**: Item transport primitives
- **`production`**: Factory/production systems
- **`power`**: Power generation and distribution between networks and segments
- **`world`**: Segment orchestration and high-level simulation scheduling

### Logistics System

The logistics module models conveyor belt systems:

- **`Stack`**: A batch of homogeneous items with a `multiplicity` field for representing repeated identical stacks efficiently
- **`Belt`**: FIFO conveyor belt that tracks items with gaps between them. Items can merge when adjacent identical stacks collide. Uses `BeltItem` internally to track `next_item_dist` and `group_size` for efficient batch operations
- **`BeltInputConnection` / `BeltOutputConnection`**: Buffered connection points between belts and other components. Output connections emit `Stack`s at a configured `output_stack_size`
- **`Splitter`**: Directly operates on belt references, routing items from priority inputs to priority outputs first, then round-robin distribution
- **`BufferedSplitter`**: Owns connection buffers instead of belt references; uses a "fast-forward" round-robin algorithm for bulk distribution

### Production System

- **`Factory`**: Consumes input items per cycle via `BeltInputConnection`s, produces outputs after `ticks_per_cycle`, and emits to `BeltOutputConnection`s. Stalls when inputs are insufficient or outputs are full.
- **Powered factories**: `Factory::with_power` declares energy requirements and buffer capacity, while segment creation auto-registers power consumers so factories remain data-driven and don't need direct network wiring.

### Power System

- **Power networks** generate energy and distribute it to segments, but do not own per-factory buffers.
- **Segment-local power buffers** store per-factory energy buffers, capacities, per-tick demand, and network bindings. This keeps the data layout SIMD-friendly (parallel arrays) and avoids cross-system borrowing during execution.
- **Execution model** is explicitly three-phase in `World::run`:
  1. Generate energy on each network.
  2. Distribute energy from networks into segment-local buffers.
  3. Run segments independently using only their local power buffers and factories.
- **Parallelism preservation**: keeping power capacity buffers local to segments (instead of coalescing all systems into `World`) preserves future opportunities to run segments in parallel without shared mutable state.

## Design Philosophy

- Prefer compile-time checking over runtime checks (avoid `RefCell`, `RefMut` unless necessary)
- Structure code so the compiler can optimize (e.g., keep `ITEM_WIDTH` as power of two for bit masking)
- Batch processing is preferred where buffers exist
- Satisfactory-style splitters/mergers instead of inserters
- Keep systems data-oriented and modular; `World` orchestrates phases but does not absorb all storage, so segments retain local, cache-friendly buffers and parallelism remains viable.
- Where possible, try to structure the data so that multiple ticks can be batched in one update. This allows efficient scaling in the update dimension. (We can have 1 update = 4 ticks, for example)

## Rust Edition

Uses Rust edition 2024.

## Safe Borrowing Patterns

**Never use `unsafe` for multiple mutable borrows from the same collection.** Use these safe patterns instead:

### Multiple indices from a Vec/slice
Use `split_at_mut` iteratively:
```rust
// To get &mut references to indices [2, 5, 7] from a slice:
let mut indices = [(2, Tag::A), (5, Tag::B), (7, Tag::C)];
indices.sort_by_key(|(idx, _)| *idx);

let mut remaining = slice;
let mut offset = 0;
for (idx, tag) in indices {
    let local_idx = idx - offset;
    let (left, right) = remaining.split_at_mut(local_idx + 1);
    let item_ref = &mut left[local_idx];
    // use item_ref based on tag...
    remaining = right;
    offset = idx + 1;
}
```

### Multiple fields from a struct
Destructure the struct to borrow fields independently:
```rust
impl MyStruct {
    fn borrow_two_fields(&mut self) -> (&mut FieldA, &mut FieldB) {
        let Self { field_a, field_b, .. } = self;
        (field_a, field_b)
    }
}
```
