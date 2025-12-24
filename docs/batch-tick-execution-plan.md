# Batch Tick Execution Plan

## Overview

This document describes the plan to refactor the world simulation executor to support
batch tick execution. Running `ticks(n)` should be equivalent to running `ticks(1)` n times,
which holds when buffers have sufficient headroom since addition/subtraction are commutative
and associative.

## Key Insight: Safe Horizon

For any node, compute the **maximum number of ticks** that can safely execute in a batch
before any buffer boundary is hit. Cycles in the graph topology don't break batch determinism—
only buffer underflow/overflow does.

### What Breaks Batching (Boundary Events)

1. **Buffer underflow**: A consumer tries to pull from an empty buffer
   - Behavior change: consumer stalls instead of processing

2. **Buffer overflow**: A producer tries to push to a full buffer
   - Behavior change: producer backs up / stalls

3. **Type transition**: A buffer empties and refills with different type
   - Behavior change: downstream consumers may accept/reject differently

### Rate Sources

Rates aren't intrinsic to buffers—they emerge from:

| Component | Rate Determinant |
|-----------|-----------------|
| Factory input | `input_requirement.quantity / ticks_per_cycle` |
| Factory output | `output_product.quantity / ticks_per_cycle` |
| Belt endpoint | `belt_speed / ITEM_WIDTH` |
| Splitter connection | `connected_belt_speed / ITEM_WIDTH` |

## Implementation Phases

### Phase 1: Connection Rate Tracking

Each connection needs to know its maximum throughput rate, derived from the attached belt.

Add `max_rate: u16` field to `ConnectionState` with helper methods:
- `ticks_until_empty()`: For drain constraints
- `ticks_until_full()`: For fill constraints

Files modified:
- `src/logistics/buffered_connection.rs`

### Phase 2: Belt Rate Configuration

Belts expose their speed so connections can be configured with appropriate rates.

Files modified:
- `src/logistics/belt.rs`

### Phase 3: Safe Horizon Computation

Add `safe_horizon()` method to each component:

#### Factory
- Input constraint: ticks until any required input empties
- Output constraint: ticks until any output fills
- Cycle boundary: account for mid-cycle state

#### Splitter
- Input buffers: check for underflow
- Output buffers: check for overflow
- Type consistency: detect pending type transitions

#### Belt
- Time for front item to reach output end

#### Power Buffers
- Energy buffer / energy_per_tick for each consumer

Files modified:
- `src/production/factory.rs`
- `src/logistics/buffered_splitter.rs`
- `src/logistics/belt.rs`
- `src/world/segment.rs`

### Phase 4: Segment Batch Execution

Add to `Segment`:
- `compute_safe_horizon()`: Minimum across all nodes
- `run_batched()`: Execute with automatic batching

Files modified:
- `src/world/segment.rs`

### Phase 5: World Batch Execution

Add to `World`:
- `run_batched()`: Global batching across all segments

Files modified:
- `src/world/mod.rs`

### Phase 6: Data-Oriented Layout for SIMD

Create `BufferHorizonData` structure with parallel arrays:
- `levels: Vec<u32>` - Current fill level
- `capacities: Vec<u32>` - Buffer capacity
- `rates: Vec<u32>` - Max rate per tick
- `filling: Vec<bool>` - Direction flag

This enables future SIMD optimization with vectorized min-reduction.

Files modified:
- `src/world/segment.rs` (new struct)

### Phase 7: Batch Run Optimization

Optimize `Factory::run_internal()` with fast path:
- `compute_completable_cycles()`: Full cycles possible given constraints
- `consume_inputs_batch()`: Batch input consumption
- `emit_outputs_batch()`: Batch output emission

Files modified:
- `src/production/factory.rs`

## Testing Strategy

1. **Property-based tests**: `run_batched(n)` == `run(1)` repeated n times
2. **Edge cases**: buffers at exact capacity, zero-rate components
3. **Benchmark**: measure speedup from batching on large segments

## Notes

- Cycles don't impede acceleration as long as buffers don't run empty
- Splitter throughput = `belt_speed / ITEM_WIDTH`
- Type switching requires falling back to tick-by-tick execution
