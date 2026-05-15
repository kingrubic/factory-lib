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
- **Front blocked ≠ belt idle. The right concept is "fully compressed".** A front-stalled belt (`output_blocked && has_front_item`) is only genuinely idle when it is *fully compressed* — all items in one continuous group at the front, no internal gaps. Compressed means `!needs_compaction()` (head group's tail has `next_item_dist = None`), which directly says "no internal motion is still pending". Until a belt is compressed, items in trailing groups are still advancing forward to close gaps; back space grows from that motion, and a self-scheduled timed wake must stay live to keep pulling. Once compressed, items can't advance further (already at the front, output blocked), back space won't grow on its own, and the only meaningful next wake is event-driven (upstream emit, sink unblock). Implementation: the override at `BeltStateSnapshot::into_run_result` checks `output_blocked && has_front_item && !belt.needs_compaction()`.
- **Why "back room" and "did we pull?" are wrong proxies.** *"Back room available"* is too loose — if the source has nothing to give, waking on `ticks_until_back_space_available` busy-waits. *"Pulled this tick"* (`last_run_back_added > 0`) is closer but has a hole: the **pull-to-fill** case where `empty_space_back == ITEM_SIZE` exactly, the new item drops at the back boundary and merges adjacent into the head group with no gap. That is `pulled_this_tick=true && needs_compaction=false` — and the belt is now stable and full, so we want TICK_NEVER. Checking compaction directly is strictly tighter than checking pulls: pulled-and-not-merged always creates a gap (so `needs_compaction=true` keeps us live), and the rare "did pull but compressed" case is exactly the pull-to-fill case where TICK_NEVER is correct.
- **Why the override exists at all (deadlock prevention).** Without an override, `compute_next_wake` returns `current_tick + 1` whenever items are at the front (the `(0, _)` branches), which busy-waits every tick. With too-aggressive `TICK_NEVER`, the chain deadlocks against an upstream that is itself `output_blocked`: the upstream's only wake is its threshold-on-drain, which only fires when WE drain, but we don't drain unless we wake. (The user-visible symptom of the original bug was a belt that saturates a few stacks short, with items loosely packed.) The override threads the needle: stay live during compaction so back-pulls keep firing, sleep TICK_NEVER once compressed.
- **Tightly-packed delivery rate**: When a belt is fully saturated against a blocked sink, items merge into a single multistack with adjacent items (gap=0). At `speed < ITEM_SIZE`, drain rate after the sink reopens is **1 item/tick** (head always drains, gap=0 means next item is immediately ready), not "1 item every `ITEM_SIZE/speed` ticks" (the loose-packing rate). Tests that assert specific delivery cadences must reflect tight packing as the steady state, not a transient loose-packing artifact.

Watch for: incorrect space accounting after add/remove, merge bugs that lose items, off-by-one in distance calculations, `TICK_NEVER` overrides framed around "back room" or "pulled this tick" instead of "fully compressed" (each has a known failure mode — busy-wait or pull-to-fill respectively), missing `needs_compaction()` check on a sleep predicate, hardcoded delivery cadences that assume loose packing.

### Sleep/Wake Lazy Evaluation (High Complexity)
- **Deferred wakes only**: No same-tick cascading. Work set is fixed at tick start via `drain_due()`
- **`TICK_NEVER` vs `DRAIN_CLEARED`**: `TICK_NEVER` = genuine sleep (component idle). `DRAIN_CLEARED` = sentinel set during drain (component will execute this tick). These are NOT interchangeable
- **`last_computed_tick` reset**: When event-waking from `TICK_NEVER`, must reset `last_computed_tick` to `tick - 1`. Without this, fast-forward computes elapsed ticks including sleep duration, advancing items incorrectly
- **Fast-forward correctness**: `elapsed = current_tick - last_computed_tick`. This must never include accumulated sleep time
- **Wake direction**: Downstream components wake on item arrival; upstream components wake on space becoming available
- **`TICK_NEVER` overrides must dominate the timed-wake path**: If a code path forces `wake_at_tick = TICK_NEVER` based on a partial state predicate (e.g. "output is blocked"), verify there is genuinely no other useful wake to schedule. A component may be blocked on one side AND still have productive work to do on the other (back-pull while front-stalled, input-starved while output-draining, etc.); in those cases the timed wake from `compute_next_wake` is the only thing keeping that side alive between event-driven wakes from neighbors. The override should typically be of the form `if A && B && nothing_else_to_do() { TICK_NEVER } else { compute_next_wake(...) }` — never just `if A { TICK_NEVER }`. The failure mode is silent: the component eventually progresses (some neighbor's event-wake nudges it), but at a sharply reduced rate.
- **Event-wake from neighbor is not a substitute for self-scheduled wake**: If your design relies on "the upstream producer will wake me on every emission", verify that the producer actually emits unconditionally. Producers gated on output-buffer-not-full (`has_output_space`) stop emitting — and stop waking downstream — once their buffer fills. If your downstream component is also asleep at that point, the chain deadlocks until an unrelated event breaks it.

Watch for: missing `last_computed_tick` resets, using `TICK_NEVER` where `DRAIN_CLEARED` should be used, same-tick wake dispatch, stale `last_computed_tick` values, `TICK_NEVER` overrides that don't fully dominate `compute_next_wake`, wake chains that assume a neighbor will always re-engage.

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
- **Network membership, not pairing**: Drones don't fly between paired stations — they fly within a `DroneNetwork`. Stations carry a `network_id`; routing happens via `supplier_cache` + `pending_demands` matching inside `DroneNetwork::schedule_trips`
- **Server-authoritative scheduling**: The scheduler (`schedule_trips`, `expire_old_demands`, `advance_flights`, `handle_dispatch_failures`, `ingest_*`) runs only on the server. Client `Universe::run` skips it when `is_client_mirror` is set; clients ingest the per-tick `FlightInfo` + `DemandExpired` broadcast instead
- **Direction encoding**: `FlightDirection::Push` (supplier dispatches; owner == `from_station`) or `Pull` (demander dispatches; owner == `to_station`). Storage uses cargo-relative names (`from` = supplier, `to` = demander); wire uses owner-relative names (`src` = owner, `dst` = far endpoint). Owner is derived, never stored — see `FlightArrays::owner_station_at`
- **Flight lifecycle**: scheduler picks supplier → `start_flight` creates `FlightInfo` → broadcast filtered to clients whose `assigned_worlds` covers either endpoint world → per-segment `drone_apply_queue` fires events at `dispatch_tick` / `dst_arrival_tick` / `return_tick` → state machine `Outbound` → `Returning` → slot freed. Per-station `available_local_drones` / `in_flight_local_drones` (and `Global` counterparts) in `SegmentStationArrays` are incremented on Return, decremented on Dispatch
- **Apply-delay discipline**: `Universe::drone_apply_delay` (default 1, floor 1) stamps `dispatch_tick = T_decide + drone_apply_delay` on every `FlightInfo` and `apply_at_tick` on every `DemandExpired`. Multi-client servers should set it to ≥ worst-case one-way latency in ticks
- **Replay rejection**: per-bundle via `server_tick <= sim_state.last_drone_apply_tick` in `apply_drone_outputs`. The cursor advances even on empty bundles so a later stale `ServerTick` is still dropped
- **Cleanup on station removal**: `cleanup_for_removed_station` derives owner via direction. Removing the owner endpoint kills the flight (`OwnerKilledOutbound` / `OwnerKilledReturning`); removing the non-owner endpoint while `Outbound` converts to `Returning` (drone goes home empty, demander reservation released via `DemandExpired`)
- **Checksum exclusion**: drone state is Universe-level and excluded from per-World checksums — coherence rides on the `FlightInfo` / `DemandExpired` wire path, not on the per-World `state_hash`

Watch for: scheduling running on the client (`is_client_mirror` not honored); confusing wire `src`/`dst` with storage `from`/`to` (they invert under PULL); forgetting to release the demander reservation when a flight is killed mid-Outbound; missing `last_drone_apply_tick` advance on empty bundles; assuming owner-removal converts to Returning (it kills) or supplier-removal in PUSH converts (it kills, because PUSH supplier == owner).
