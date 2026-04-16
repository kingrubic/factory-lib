# Review Checklists

Single source of truth for code review standards. Used by the `/factory-lib-review` skill and referenced from CLAUDE.md.

## Rust Quality Checklist

### Ownership & Borrowing
- No unnecessary `.clone()` — prefer borrowing or moving
- No unnecessary `Arc`/`Rc` — prefer owned data or references with clear lifetimes
- No `RefCell` — prefer compile-time borrow checking via struct field disjointness or `split_at_mut`
- No `unsafe` — use safe borrowing patterns (see `docs/claude/patterns.md`)
- Minimize lifetime annotations — restructure to avoid complex lifetime relationships

### Error Handling
- Use `Result` for fallible operations, not panics
- Avoid `.unwrap()` in library code (test code is fine)
- Error types should be descriptive enums, not stringly-typed
- Propagate errors with `?` — don't swallow them silently

### Type System & Invariants
- Prefer encoding invariants in the type system over runtime checks
- Use newtype wrappers to prevent type confusion (e.g., `FactoryId` vs `BeltId` vs `StorageId`)
- Generational IDs must check generation on access (ABA protection)
- Segment-local IDs (e.g., `FactoryId`) require `*Ref` types (e.g., `FactoryRef`) for cross-segment use

### Code Organization
- DRY: extract shared logic, but don't over-abstract for single-use cases
- SoA types belong in their domain module, not in `segment.rs`
- Keep `Segment` focused on execution; domain logic stays in domain modules
- Use section comments in large test files for organization

## Domain Checklists

### Belt System (High Complexity)
- **Space invariant**: `empty_space_front + items_space + empty_space_back == belt_length` for non-empty belts
- **Empty belt invariant**: Both `empty_space_front` and `empty_space_back` equal `belt_length`
- **Hopper model**: Items drop onto the back when `empty_space_back >= ITEM_SIZE`. First item on empty belt is free; subsequent placements require belt advancement to create space
- **FIFO consumption**: Items must exit the front in the order they were added at the back
- **Stack merging**: Adjacent identical stacks merge on collision — verify merge logic preserves total item count
- **Output drain**: Item at front position 0 exits immediately (`.max(1)` prevents zero-drain). Multi-stack removal creates `empty_space_front` gap

Watch for: incorrect space accounting after add/remove, merge bugs that lose items, off-by-one in distance calculations.

### Sleep/Wake Lazy Evaluation (High Complexity)
- **Deferred wakes only**: No same-tick cascading. Work set is fixed at tick start via `drain_due()`
- **`TICK_NEVER` vs `DRAIN_CLEARED`**: `TICK_NEVER` = genuine sleep (component idle). `DRAIN_CLEARED` = sentinel set during drain (component will execute this tick). These are NOT interchangeable
- **`last_computed_tick` reset**: When event-waking from `TICK_NEVER`, must reset `last_computed_tick` to `tick - 1`. Without this, fast-forward computes elapsed ticks including sleep duration, advancing items incorrectly
- **Fast-forward correctness**: `elapsed = current_tick - last_computed_tick`. This must never include accumulated sleep time
- **Wake direction**: Downstream components wake on item arrival; upstream components wake on space becoming available

Watch for: missing `last_computed_tick` resets, using `TICK_NEVER` where `DRAIN_CLEARED` should be used, same-tick wake dispatch, stale `last_computed_tick` values.

### Buffer System
- **ItemBuffers** (factories): Batching accumulators, capacity-limited, type-filtered
- **StackBuffers** (routers): Single-stack passthrough, always capacity 1
- **Buffer filters**: `BufferFilter::Typed(ItemType)` = accepts exactly one item type, `BufferFilter::RejectAll` = accepts nothing
- **Buffer lifecycle**: Tied to factory recipe. `resize_buffers()` and `set_recipe()` are independent operations. Buffer count must match recipe slots before `set_recipe()`
- **Generational IDs**: `ConnectionBufferId` uses index + generation. Verify generation checks on access

Watch for: capacity overflow, filter bypass, stale generational IDs after buffer deallocation.

### SoA / Cache Efficiency (Performance Critical)
- **Hot/warm/cold separation**: Hot-path arrays (wake_at_tick, remaining_ticks) iterated every tick. Cold arrays (configs) accessed rarely. Don't mix them
- **Parallel array consistency**: All arrays in an SoA type must use the same index mapping. Adding/removing entries must update ALL parallel arrays
- **Tombstone tracking**: Dead entries marked via `PackedBitmap`; verify iteration skips tombstoned slots
- **Index consistency**: `FactoryId.idx()` maps to array index. Generation mismatch = stale reference

Watch for: new SoA fields missing from add/remove methods, tombstone leaks into execution, hot-path pollution with cold data access.

### Batch Execution
- **SCC linearization**: Cycles detected via Tarjan's, linearized by minimum vertex ID for determinism
- **Belt classification**: Each belt classified per-tick (EmptyNoInput, CanAdvanceInternal, NeedsEndpointRun, etc.). Classification must match actual belt state
- **Router contention**: Routers create implicit conflicts between belts sharing a router. Conflict graph must be rebuilt on topology changes
- **Determinism**: Same inputs must produce same outputs regardless of execution order within a batch

Watch for: non-deterministic batch ordering, stale classification after state changes, missing conflict edges for shared routers.

### Mutation System
- **Atomic commits**: Additions, reconnections, removals, and recipe changes applied in phases
- **Pending IDs**: Forward references within a mutation batch resolve after commit via `CommitResult`
- **Two removal modes**: `remove_X()` cascades to connected belts (removes them, items are lost). `remove_X_only()` leaves belts alive with dangling endpoints (items stall at front)
- **Item displacement**: Removing buffers or changing recipes may displace items. These must be reported, not silently lost
- **Topology invalidation**: Mutations invalidate batch schedules, topology caches, and belt I/O caches. Verify all caches are rebuilt

Watch for: using pending IDs before commit resolves them, missing cascade cleanup, silent item loss, stale caches after mutation.

### Power System
- **Three-phase execution**: Generate energy, distribute to segments, then execute segments
- **Station buffers are segment-local**: Preserves future parallel execution
- **Factory power**: Uses network satisfaction directly (no per-factory buffer). Production speed scales with satisfaction (0-1024 scale where 1024 = 100%)
- **Power accounting**: `last_observed_power` tracks cumulative delivery. Must be updated after every computation to prevent stale fast-forward

Watch for: satisfaction outside [0, 1024], stale `last_observed_power`, station buffers crossing segment boundaries.

### Fluid System
- **Fully segment-local**: Fluid networks, node graph, tanks, and sources are all segment-local. No Universe-level fluid state exists. All fluid APIs take `segment_id`. Node/network IDs are segment-scoped; cross-segment refs use `FluidNodeRef`/`FluidNetworkRef`
- **Network topology**: `FluidNodeGraph` is segment-local. Topology changes (merge/split) only affect the owning segment
- **Volume conservation**: Total fluid volume across a network must be conserved during flow steps (producer drain + surplus distribution in `run_fluid_post_execution`). Conservation is approximate during pool draining: 100% satisfaction is granted for the full tick even if pool depletes mid-tick. This is intentional — exact intra-tick rationing would cause backpressure cascades in closed-loop factory systems. Steady-state (pool full or empty) is exact
- **Tank buffers**: Tanks have capacity limits; overflow must be handled (reject or back-pressure). Tanks are segment-local (`FluidTankArrays` on Segment)
- **Producer VPC tracking**: Producer volume-per-cycle (VPC) contributes implicit pool capacity. Detaching a producer must remove its VPC from the network
- **Factory-to-factory connections**: `connect_factory_fluid_ports` creates implicit nodes with rollback on failure. Disconnecting one side removes that side's implicit node; the other survives

Watch for: volume loss/gain during flow, capacity overflow, leaked implicit nodes on rollback failure, borrow-splitting issues when reading graph while mutating networks within the same segment lock.

### Drone System
- **Station pairing**: Drones fly between paired stations; pairing must be symmetric
- **Flight lifecycle**: Queue → launch → in-flight → arrive → unload. Each phase has timing constraints
- **Item transfer**: Items transfer atomically at arrival; partial transfers are not supported
- **Station capacity**: Stations have limited drone slots; excess drones queue

Watch for: asymmetric pairing, items lost during transfer, drone count exceeding station capacity.
