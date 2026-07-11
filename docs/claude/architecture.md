# Code Architecture

This models factory game logistics inspired by Satisfactory's splitter-based item transport (as opposed to Factorio's inserter model).

## Modules (in factory-core)

- **`logistics`**: Item transport primitives (belts, connections, routers, storage)
- **`production`**: Factory/production systems with SoA (Structure-of-Arrays) layout
- **`power`**: Power generation and distribution between networks and segments
- **`fluid`**: Fluid networks, node topology, buffers, tanks, and passive sources
- **`execution`**: Lazy evaluation (sleep/wake), parallel execution, batch scheduling
- **`port`**: The **substrate half** of the logistics subsystem that stays in core — slot-bank port/slot state (`port/slot_bank.rs`), config types (`port/config.rs`), the deferred effect seam (`port/effect.rs`), per-segment port state (`port/state.rs`). The drone scheduler, flights (`flight.rs`), and queues (`queues.rs`) live in `factory-drone` (see [`spatial-boundary.md`](spatial-boundary.md))
- **`world`**: `Universe`/`World`/`Segment` orchestration and high-level simulation scheduling
- **`utils`**: Utility builders and test helpers

## Logistics System

The logistics module models conveyor belt systems:

- **`Stack`**: A batch of homogeneous items with a `multiplicity` field for representing repeated identical stacks efficiently
- **`Belt`**: FIFO conveyor belt that tracks items with gaps between them. Items can merge when adjacent identical stacks collide. Uses `BeltItem` internally to track `next_item_dist` and `group_size` for efficient batch operations. Belts stall items at the front when there's no output endpoint.
- **`ConnectionBufferArrays`**: Unified SoA storage for all connection buffers between belts and other components. Contains `InputItemBuffer`/`OutputItemBuffer` (for factories/stations) and `InputStackBuffer`/`OutputStackBuffer` (single-stack for routers).
- **`Router`**: Operates on belt references, routing items from priority inputs to priority outputs first, then round-robin distribution. Borrows belts temporarily during execution.
- **`RouterArrays`**: SoA storage for router configuration and state (belt indices, round-robin indices, wake state). Provides `router_info()` for querying connection topology (`RouterInfo`), and `append_port()`/`remove_port()` for runtime modification. `RouterPortKind` enum distinguishes priority vs round-robin; `PortDirection` distinguishes input vs output.
- **`Storage`**: Item storage containers with configurable capacity and per-item slot limits via `SlotLimitConfigId` (referencing a shared config in the Universe's `SlotLimitConfigRegistry`)

## Production System

- **`FactoryArrays`**: SoA (Structure-of-Arrays) storage for all factory data:
  - Hot path: `is_awake`, `wake_at_tick`, `remaining_ticks_in_cycle`, `last_computed_tick`
  - Warm path: `ticks_per_cycle`, input/output connections
  - Cold path: `FactoryConfig` (input requirements, output products, power config, research contribution)
- **Factory execution**: Consumes input items per cycle, produces outputs after `ticks_per_cycle`, emits to output connections. Stalls when inputs are insufficient, outputs are full, or power is unavailable.
- **Research accumulation**: Factories with `ResearchContribution` config accumulate research points on each completed cycle. Counters are segment-local and merged by Universe each tick. Game clients drain via `client.drain_research()`. Research caps (`set_research_cap()`) output-block factories when accumulated points reach the cap; factories resume when the cap is raised or points are drained.
- **Powered factories**: Declared via `FactoryConfig.power_role` (`PowerRole::Consumer { power }`) with energy requirements (no buffers - uses network satisfaction ratios directly).

## Scheduling System (Lazy Evaluation)

Components skip execution when idle using a sleep/wake system:

- **Sleep state fields**: Each SoA type (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`) tracks `wake_at_tick` (timed wake) and `last_computed_tick` (for lazy observation)
- **Wake events**: Components wake on events like items arriving, space becoming available, or power availability
- **Deferred wakes**: All wakes are deferred to the next tick for consistent item propagation. Routers additionally re-arm *themselves* (+1, min-wins) after every routed tick, so a router's duty cycle never depends solely on its feed belt's push cadence — a one-item feed belt would otherwise phase-lock the router to a half-duty cycle

Sleep conditions:
- **Factories**: Sleep mid-cycle until completion tick; sleep when waiting for inputs/outputs/power
- **Belts**: Sleep when empty with no input; sleep when front-stalled (`output_blocked && has_front_item`) AND fully compressed (`!needs_compaction()` — all items packed into one continuous group at the front, no internal gaps still being closed). While not yet compressed, the belt must keep a timed wake live so back-pulls and gap-closing advances keep firing — see [review-checklists.md](review-checklists.md#belt-system-high-complexity) "Front blocked ≠ belt idle" for why "back room" and "pulled this tick" are misleading proxies for this
- **Routers**: Sleep when inputs empty or outputs full

## Cache Sync (Sim ↔ Client Coupling)

Render caches in `factory-client` use a **dirty-only sync** model: per tick, only entries whose underlying segment state actually changed are re-synced. The sim publishes per-tick dirty signals as `PackedBitmap` fields on `Segment`; the client consumes them in `ClientServices::sync_entities` and `ClientServices::apply_dirty_caches`.

Two families of bitmaps live on `Segment`:

| Bitmap | Role | Lifecycle |
|---|---|---|
| `sync_executed_factories` / `_belts` / `_routers` | **Execution dispatch table.** Populated by `process_*_timed_wakes` (drained from `wake_at_tick`) and during run() when components actually fire. `batch_exec.rs` takes ownership as `due_*_set` to gate which entities run. **Also a cache-sync signal for factories + belts** (`sync_entities` reads `executed_factories ∪ dirty_factories` as the factory full-sync set; `belt_cache.sync_executed_bitmap_observed` reads `executed_belts`). Routers/storages/stations sync from `cache_tracking.*_dirty` only. | Cleared at the start of each tick via `prepare_sync_bitmaps` (`Universe::prepare_sync_bitmaps_all`, invoked by the tick driver). |
| `sync_satisfaction_changed` | Factories whose power/fluid satisfaction changed this tick. Drives the satisfaction-only fast path in factory cache sync. | Same lifecycle as `executed_*`. |
| `cache_tracking: CacheTracking` (substruct) | **Cache-sync only.** Bundles every per-tick dirty / removed / buffer-ids-changed bitmap into one struct (see [`crate::utils::CacheTracking`](../../crates/factory-core/src/utils/cache_tracking.rs)). Populated by mutation paths (e.g. `factory_buffer_push`, `set_storage_mode`, recipe ops) and by arena `wake` / `remove` methods that fold the dirty mark into the operation via `WakeableArrays::mark_dirty_in_tracking`. Setting these from mutation paths does NOT cause spurious execution. | Resized (not cleared) in `prepare_sync_bitmaps` via `cache_tracking.prepare(ArenaLens { .. })` so mutation-time bits set in `apply_pending_mutations` survive across the tick; cleared explicitly via `cache_tracking.clear()` in `Segment::clear_dirty_bitmaps` at the end of `sync_entities`. Server-only builds (no `client-cache-tracking` feature) compile every mutator on `CacheTracking` to a no-op. |

`CacheTracking` carries:
- **Dirty bitmaps** — `factory_dirty` / `router_dirty` / `storage_dirty` / `station_dirty` / `belt_dirty`. Set by mutation and event-driven wake paths.
- **Removed bitmaps** — `factory_removed` / `router_removed` / `storage_removed` / `station_removed` / `belt_removed` / `tank_removed`. Set atomically by arena `remove()` methods so client cache pruning runs before the dirty-walk re-syncs reused slots.
- **Buffer-ids-changed bitmap** — `factory_buffer_ids_changed`. Set ONLY at recipe-resize sites (`apply_recipe_op::Resize` / `ResizeFluid`). Disjoint from `factory_dirty` so the client's buffer-ID cache layer skips invalidation on the hot push/pull path.

**Why a separate dirty bitmap for factories?** `sync_executed_factories` is overloaded — it's both the execution due-set and a cache-sync signal. Routing mutation-time marks through it would cause factories to spuriously execute. `cache_tracking.factory_dirty` carries pure cache-sync semantics; `sync_entities` reads `executed ∪ dirty_factories` as the full-sync set and `satisfaction_changed \ (executed ∪ dirty)` as the satisfaction-only fast path.

**Two consumption points.** Mutation-time dirty signals must be visible to renderers in two flows:

1. **Tick-aligned** — `sync_entities` runs once per segment after the sim tick (`SpatialSim::tick`) returns. Reads all bitmaps, propagates marks into per-cache `EntityCache::dirty` sets, drains via `sync_dirty_from_segment`, then clears the bitmaps via `Segment::clear_dirty_bitmaps`. `sync_entities` takes `&mut Segment` (not `&Segment`) so it can clear.
2. **Same-frame** — `apply_commit_cache_effects_impl` (after every commit) and the direct `factory_buffer_push` / `_pull` wrappers call `apply_dirty_segment_effects`, which walks every cache-tracking bitmap immediately and syncs factory + fluid-buffer + router + storage + station + belt + tank caches plus prunes tombstoned observations. Bits are intentionally NOT cleared here — `sync_entities` clears later. This is the path that lets a player buffer push update the UI without waiting for the next tick.

**`wake = mark dirty` contract.** Arena `wake()` / `remove()` methods on `FactoryArrays` / `RouterArrays` / `BeltSleepArrays` / `StorageArrays` / `FluidTankArrays` / `SlotBankArrays` take `Option<&mut CacheTracking>` and fold the dirty mark into the operation when the schedule actually advances (or unconditionally for slot banks on `wake`, since their `is_awake` flag is opaque to the caller's intent). Each arena's impl picks the right field via the `WakeableArrays::mark_dirty_in_tracking` trait method (for shared `wake` defaults) or directly inside inherent methods. Adding a new wakeable arena requires only one impl of `mark_dirty_in_tracking`. Pass `None` for server-only builds, test code, or internal idempotent re-wakes that genuinely have no observable effect.

**Pattern for new dirty signals.** When adding a new cache kind that needs dirty tracking:
- Add a new `PackedBitmap` field to `CacheTracking` in `utils/cache_tracking.rs`.
- Add `mark_<kind>_*(arena_len, id)` helper(s) on `CacheTracking` (cfg-gated body so server builds compile to a no-op).
- Add the field to `CacheTracking::prepare(ArenaLens { .. })` and `CacheTracking::clear()`.
- If 1:1 with a wake/remove on a new arena: implement `WakeableArrays::mark_dirty_in_tracking` for that arena. Otherwise call the `mark_*` helper directly at each state-mutation site.
- Add a `Segment` accessor (e.g. `dirty_<kind>_bitmap()`) returning `&PackedBitmap`.
- Consume in `apply_dirty_caches` (same-frame) and/or `sync_entities` (tick-aligned).

## Power System

- **Power networks** generate energy and distribute it to segments via satisfaction ratios.
- **`PowerBufferArrays`** (in `power/power_buffer.rs`): Segment-local SoA for **consumer-agnostic power buffers** — the one battery primitive backing drone-station trip energy, the construction depot's power foot, and combat batteries. Node-attached membership (a cached `network_ids` column rewritten at merge/split, the factory model), charge-from-satisfaction fill at the segment wave head, generational slot reuse + apply-time `drain_checked` gate for ABA protection. Reservations are consumer-side (server-only ledgers + flight stamps); core carries zero reservation state.
- **Factory power**: Factories use network satisfaction ratios directly (no per-factory buffers). Production speed scales with satisfaction.
- **Passive generators**: Constant-rate power sources (e.g., baseline generators). Created via `add_passive_generator(output_per_tick)` then attached to a power node via `attach_passive_generator(id, node)`. Removal via `remove_passive_generator(id)` auto-detaches.
- **Cyclic generators**: Variable-output power sources (solar panels, wind turbines, tides) that modulate output based on a `PowerCycle` — a repeating piecewise-linear curve. Created via `add_power_cycle()` and `add_cyclic_generator(node, cycle_id, peak_power)`. Stored in `CyclicGeneratorArrays`.
- **Passive consumers**: Always-on power drains. Created via `add_passive_consumer(power)`, attached to nodes. Stored in `PassiveConsumerArrays`.
- **Energy buffers**: Battery-like charge storage attached to power nodes. Created via `add_energy_buffer(capacity)`. Stored in `EnergyBufferArrays`.
- **Execution model** per tick (the closed-tick seams, sequenced by the external driver — `SpatialSim::tick` / `CompositionDriver`):
  1. Generate energy on each network (passive generators, cyclic generators modulated by power cycles) and compute satisfaction ratios.
  2. Run segments independently (each segment handles factories, belts, routers, fluid execution, and drone port/queue work; the wave head fills the segment's power buffers from satisfaction before `run()`). Fluid execution (`run_fluid_post_execution`) is integrated into segment batched execution — there is no separate Universe-level fluid phase.
  3. Sync barrier for drone queues (drained into the spatial scheduler's frozen snapshot — see Threading below).
- **Parallelism preservation**: Keeping power buffers and fluid networks local to segments preserves future opportunities to run segments in parallel without shared mutable state.

## Fluid System

The fluid system uses segment-local networks and node topology with pool-based distribution:

- **`FluidNetwork`** (in `fluid/network.rs`): Core simulation unit owned by a `Segment`. Maintains a shared pool of fluid that fills/drains based on production vs consumption. Uses fixed-point arithmetic (`FLUID_SCALE = 1024`) for cross-platform determinism. Uses plain (non-atomic) fields since segment-local ownership provides safe mutable access. Each network tracks its `segment_id: Option<SegmentId>`.
- **Three satisfaction regimes**:
  1. **Pool draining** (pool > 0, consumption > production): 100% satisfaction — consumers draw freely while pool lasts
  2. **Pool empty** (pool = 0, consumption > production): satisfaction = production/consumption — rationed supply
  3. **Pool filling** (production ≥ consumption): satisfaction is **uncapped** at `production/consumption` (may exceed 100%) — consumers fill faster than their nominal rate in proportion to surplus
- **Satisfaction oscillation in surplus networks**: When production exceeds consumption, the consumer fill rate varies with producer activity. Active producers contribute to `online_production`, increasing satisfaction above 100%. When a producer goes idle (output-blocked, input-starved, or between cycles), its rate is removed and satisfaction drops — typically to 100% (pool covers the deficit) or lower. This creates a "pulsing" fill rate at the producer's cycle frequency. Consumers are never starved, but surplus delivery is concentrated during active periods. This is expected behavior — the accounting is exact (delivery is flushed at the old rate before satisfaction changes). See `fluid/network.rs` module docs for details.
- **Conservation note**: Volume conservation is approximate during pool draining (regime 1). Satisfaction is set to 100% for the full tick even if the pool depletes mid-tick, so consumers may draw slightly more than `pool + production` in a single tick. The over-delivery is bounded to at most one tick's worth of pool contents and self-corrects the next tick when the pool reaches zero (regime 2). This is intentional: exact intra-tick rationing would choke factories in closed-loop systems where transient pool dips cause backpressure cascades. Steady-state conservation (pool full or empty) is exact.
- **Passive fluid priority and stall tracking**: Passive sources (wells, springs) get priority when depositing into network pools. `FluidNetwork` tracks whether passive sources are stalled (`passive_stalled()`) when pool capacity is full. Passive surplus reserves pool space, causing factory output buffers to fill instead.
- **`FluidNodeGraph`** (in `fluid/node_graph.rs`): Segment-local topology layer, owned by `Segment`. Generated by the `define_node_graph!` macro (in `utils/node_graph.rs`) which is shared with `PowerNodeGraph`. Nodes are connection points; networks are computed as connected components. Supports merge (connecting two nodes in different networks) and split (disconnecting bridge nodes). Uses a reverse index (`network_to_nodes`) for O(1) network lookups. Node and network IDs are segment-scoped; cross-segment references use `FluidNodeRef` and `FluidNetworkRef`.
- **`FluidBufferArrays`** (in `fluid/buffers.rs`): Segment-local SoA storage for factory fluid I/O. Consumer buffers lazily fill via cumulative delivery counters (like power). Producer buffers drain into the network pool. Uses `CompactFluidVolume` (u16) for per-factory fields to minimize cache pressure. Uses generational slot reuse for ABA protection.
- **`FluidTankArrays`** (in `fluid/tanks.rs`): Segment-local SoA storage for tanks that provide pool capacity. Tanks attach to fluid nodes (not directly to networks).
- **`PassiveFluidSourceArrays`** (in `fluid/sources.rs`): Segment-local SoA storage for constant-rate fluid production. Sources attach to fluid nodes.
- **Compiled-mode interaction (#222)**: a compiled segment freezes its entire fluid layer (`run_compiled` touches no fluid state); eligibility admits fluid on frozen intermediates only, behind a per-network sustainability law, and `Segment::decompile` rebases each network's lazily-committed delivery counter across the frozen window (`FluidNetwork::rebase_across_freeze`). Contract + boundary mechanics in [compiled-mode.md](compiled-mode.md).
- **Factory integration**: Factories declare fluid inputs/outputs via `FactoryFluidParams`. Ports attach to fluid nodes; network membership is derived from node topology. Buffer network IDs and online rates are synced automatically on merge/split. Direct factory-to-factory connections are supported via `connect_factory_fluid_ports`, which creates implicit nodes and connects them atomically.
- **Segment-local execution**: Fluid networks execute within their owning segment's `run_batched()` call via `run_fluid_post_execution()`. This replaces the old Universe-level fluid phases. The execution has two phases: (1) producer drain — sum producer buffer levels, deposit to pools; (2) surplus distribution — distribute excess production to consumer buffers proportionally. Satisfaction ratios are rebuilt from owned networks at the start of each tick.
- **Universe routing**: Universe-level fluid APIs take `segment_id` as a parameter and route to the correct segment directly. No reverse index is needed since the graph is segment-local. Fluid networks cannot span segments — cross-segment connections are rejected with `SegmentMismatch` at the `connect_factory_fluid_ports` level.

## Universe, World, and Segment Hierarchy

The simulation is organized in a three-level hierarchy:

```
Universe            ← global SUBSTRATE state: research, registries, power cycles, tick
  └── World         ← power-closed segment group: segments, power networks, power SoA arrays
       └── Segment  ← execution unit: factories, belts, routers, storages, fluid networks
```

Drone/logistics consumer state lives in the `factory-drone` crate (see [`spatial-boundary.md`](spatial-boundary.md) for the as-built diagram and [`closed-core-boundary.md`](closed-core-boundary.md) for the substrate↔consumer litmus). The `Universe` struct described below is the **closed core**.

- **`Universe`**: Top-level container holding worlds + global substrate state.
  - **Owns:** `worlds: DenseMap<WorldId, World>`, `segment_to_world: BTreeMap<SegmentId, WorldId>` reverse index, research state (`research_blocked_bitmap`, research caps, drained counters), config registries (slot_limit, stack_size; the transport-cost registry lives on `SpatialSim`), `current_tick`, `pool: Arc<dyn SimulationPool>` (default `ThreadPool`, caller-injectable via `new_with_pool`), and `structural_log: Vec<StructuralEvent>` (carrier-clean port-lifecycle log; drained **per-commit** by the spatial consumer in `commit_segment_batch_paired` via `drain_structural_log_per_commit` — the `Addon` hooks take `&Universe` and cannot drain the tick-level channel; the counted `drain_structural_log` + its debug-assert guard direct `&mut Universe` callers). **Universe owns no drone state** — `drone_networks`, `drone_pipeline_delay`, `pending_demand_expired_applies`, `active_flights`, per-station reservoir/wake/network_id/coordinates all live on `factory_drone::SpatialSim` (see [`spatial-boundary.md`](spatial-boundary.md)).
  - **Key methods**: `add_world(coords)`, `world(id)`, `world_mut(id)`, `add_segment(world_id, segment)`, `segment(id)` (transparent lookup via reverse index), `commit_segment_batch()`, `world_state_hash(id)`, `snapshot()`, plus the closed-tick seam: `run_closed_tick_core_pre()` / `run_closed_tick_core_wave()` / `advance_tick()` / `prepare_sync_bitmaps_all()` / `drain_structural_log()`. **`Universe::run` is deleted** — embedders drive the tick via `factory_drone::SpatialSim::tick(&mut core)` or via the multi-addon `factory_composition::CompositionDriver` (re-exported as `factory_drone::composition`).
  - **Power API forwarding**: `add_power_node()`, `connect_power_nodes()`, `add_passive_generator()`, `power_satisfaction()`, etc. are forwarded to the default world for backward-compatible single-world code. Forwarding lives inline in `world/orchestrator.rs`.
  - **Fluid routing**: All fluid APIs take `segment_id` and route directly to the owning segment. No Universe-level fluid state exists.

- **`World`**: Power-closed segment group. Cross-World power connections are a type error.
  - **Owns:** `segments: BTreeMap<SegmentId, Arc<Mutex<Segment>>>`, all power state (power_networks, power_node_graph, energy_buffer_arrays, passive_consumer_arrays, passive_generator_arrays, cyclic_generator_arrays + reverse indexes, incl. `node_segment_power_buffers` for the segment-resident buffers), `power_cycles`, `coords: WorldCoords`.
  - **Key methods**: `id()`, `coords()`, `segments()`, `segment(id)` (within-world lookup), plus all the power API methods moved here from Universe (see `world/power_api.rs`).
  - **Construction**: A freshly-constructed Universe has **no worlds**; callers allocate them explicitly via `Universe::add_world(coords)`.

- **`Segment`**: Self-contained execution unit with internal SoA storage.
  - **Key methods**: `factory_count()`, `belt_count()`, `storage_count()`, `alive_belts()`, `begin_mutation()`
  - **Mutation form**: build a `SegmentMutationBatch` outside the lock, then submit via `Universe::commit_segment_batch(seg, batch)`. This is the single entry point for queued ops; the segment `Mutex` is never held during user code. Immediate ops that need a segment borrow (`storage_set_slot`, `factory_buffer_push`, `wake_belt`, etc.) live on `SegmentMutation`, reached via `Segment::begin_mutation()` from inside `factory-core` for low-level test/builder use.
  - **Mutation commit**: `SegmentMutation::commit(&registry)` returns `Result<CommitResult, CommitFailures>`. Every op runs independently; direct failures and dependency-cascade failures land in `CommitFailures::failures` while `CommitFailures::partial_result` carries the ops that did commit. The segment is always left in a valid state.
  - **CommitResult shape**: per-kind `added_*: Vec<Option<(Id, u16)>>` indexed by `PendingFooId.position()`. Use the typed accessors (`commit.factory(p)`, `commit.storage(p)`, etc.) — pending IDs are opaque and constructable only via builder return values (`m.add_factory(spec) -> PendingFactoryId`).
  - **Internal storage** (prefer high-level APIs over direct access):
    - `belts: Vec<Belt>`, `storages: Vec<Storage>`
    - `factory_arrays: FactoryArrays` (SoA factory state)
    - `router_arrays: RouterArrays` (SoA router state)
    - `belt_sleep_arrays: BeltSleepArrays` (SoA belt sleep/wake state)
    - `connection_buffers: ConnectionBufferArrays` (unified buffer pool)
    - `graph_edges: Vec<GraphEdge>` (unified graph representation)
    - `fluid_networks: DenseMap<FluidNetworkId, FluidNetwork>` (segment-owned fluid networks)
    - `fluid_buffers: FluidBufferArrays` (factory fluid I/O buffers)
    - `fluid_tanks: FluidTankArrays` (tanks providing pool capacity)
    - `fluid_sources: PassiveFluidSourceArrays` (constant-rate fluid production)
    - `fluid_node_graph: FluidNodeGraph` (segment-local node topology + entity attachments)

- **`NodeId`**: `Factory(FactoryId)`, `Storage(StorageId)`, `Port(PortId)` (a slot-bank slot; `PortId { bank, slot }`), or `Router(RouterId)`
- **`GraphEdge`**: Unified edge type connecting a belt between two `GraphConnectionHandle` endpoints

### Segment-local entity cap

Every segment-local id is a `u16` newtype with `u16::MAX` reserved as the `NONE`
sentinel, so each entity family holds **65,535 usable slots per segment**
(`factory_types::SEGMENT_LOCAL_ID_CAP`; indices `0..=65_534`). Minting the
65,536th concurrent entity of a family would collide with `NONE` and wrap in
release, so every **sanctioned mutation ingress** pre-checks headroom and fails
with a typed `MutationError::EntityCapExceeded { kind: EntityKind }` — *per-op*
(the batch continues; the segment stays valid) — rather than corrupting the id
space. This is a **gameplay-visible typed-error contract**, not avoidance
machinery: no id widening, no auto-spillover, no cap raise; a loud typed error
*is* the contract. Free-list reuse is never gated — available headroom is exactly
`cap − alive_count`, so an entity added after a same-batch remove of another
still fits (and the batch runs adds before removes, so a same-batch remove frees
nothing for that batch — load-bearing for the station-slot ABA tests). Headroom is
queryable via `Segment::entity_counts() -> SegmentEntityCounts` (live counts +
`cap` + `get(EntityKind)` / `headroom(EntityKind)`; the raw `*_count()` accessors
include tombstones) and mirrored to clients through `segment_entity_counts`. The
contract covers the sanctioned ingresses — the `commit_inner` op arms, the direct
fluid APIs, the insert/attach lanes, and the detached-`Segment` constructors
(release `assert!` + a typed attach-time check); the one raw addon seam
(`Segment::port_state_mut`, used by `factory-drone`) stays behind a debug-only
`debug_assert!` backstop until #159 narrows it. See
[`id-generation.md`](id-generation.md) (§ *Segment-local entity cap*) for why the
sentinel sets the cap.

## Threading and Parallelism

The simulation runs segments in parallel with **sticky segment→thread affinity**: segment X is dispatched to the same OS thread every tick so its cache-hot SoA state stays warm. Because the hot loop is memory-bandwidth-bound (load SoA, trivial math, store SoA, repeated across thousands of entities), affinity is a correctness-of-performance concern, not just a nice-to-have.

- **`SimulationPool` trait** ([`factory_core::execution::SimulationPool`](../../crates/factory-core/src/execution/thread_pool.rs)). Narrow contract: `worker_count()` and `run_per_worker(f)`, where `f(i)` is invoked concurrently on each worker `i` and the call blocks until every invocation returns. Blocking is what makes the scoped-dispatch contract sound: callers can borrow non-`'static` data in `f` without `Arc` plumbing (same pattern as `std::thread::scope` / `rayon::ThreadPool::broadcast`).
- **Default backend**: `ThreadPool`, a persistent-worker pool with per-worker dispatch slots (no shared MPMC queue, no work-stealing). Worker index → OS thread is stable for the pool's lifetime.
- **Caller injection**: `Universe::new_with_pool(Arc<dyn SimulationPool>)`. Any pool that can broadcast one closure per worker works — notably `rayon::ThreadPool::broadcast`. Pools that only expose work-stealing `spawn` cannot preserve affinity and should use the default.
- **Partitioning**: The orchestrator bins segments by `segment_id % worker_count` (deterministic, stable across ticks unless segments are added/removed). Bins are rebuilt per tick; the stable modulo guarantees the same segment→worker mapping.
- **Drone phase**: The drone scheduler is **pipelined one tick deep** on a persistent `SpatialSim`-owned worker thread: `pre_core` enqueues the outputs the worker decided during the previous tick, then hands the worker a fresh frozen snapshot; the worker computes during the core wave; the `post_core` tail blocks on the result (a channel recv — the worker thread parks between jobs, no per-tick thread start/stop; it is deliberately NOT a `SimulationPool` worker, since the pool is broadcast-barrier and the wave needs every worker). The scheduler reads only the frozen `collect_pending_from_segments` snapshot + `DroneNetwork` state, neither of which the closed tick mutates — its output is a pure function of the hand-off job. `collect_pending_from_segments` drains segment outgoing queues into that snapshot *before* the per-segment pool dispatch, so drones reading the snapshot and segments refilling the queues do not observe each other. Drone scheduling, like every part of the spatial sim, is a `factory-drone` consumer of the closed `factory-core` substrate (see the pipelined-scheduler section of [`spatial-boundary.md`](spatial-boundary.md)).
- **Power network update**: Same pattern — networks are binned by `network_id % worker_count` and updated through `run_per_worker`.
- **Determinism**: Data structure ordering (BTreeMap/BTreeSet) and index-based network lookup preserve determinism. Thread scheduling does not affect simulation state. Bin partitioning is a deterministic function of the current topology.

### The single `unsafe`

`factory-core` has `#![deny(unsafe_code)]` at the crate root with **exactly one** `#[allow(unsafe_code)]` opt-out: the lifetime transmute in [`ThreadPool::run_per_worker`](../../crates/factory-core/src/execution/thread_pool.rs). It hands a non-`'static` closure to persistent worker threads; soundness follows from the blocking contract — the function does not return until every worker has finished calling the closure, so the reference remains live for the whole use. See the SAFETY comment at the call site. Any new `unsafe` needs review-level justification.

Invariant checks backing the `unsafe`:
- Always-on: `in_flight` counter must be zero on return (`debug_assert!`); `catch_unwind` around every worker's `f` call so the barrier always signals, even on panic; drop-time check that no dispatch is in flight.
- `sanity-check`-gated: per-worker `last_completed_generation` slot, compared against the expected generation on return. Catches cases where a worker is skipped or runs a stale generation.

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

## SoA Type Placement Guidelines

SoA (Structure-of-Arrays) types belong in their domain module, not in `world/segment.rs`:

| Entity | SoA Type | Location |
|--------|----------|----------|
| Factory | `FactoryArrays` | `production/factory.rs` |
| Router | `RouterArrays` | `logistics/router.rs` |
| Belt | `BeltSleepArrays` | `logistics/belt.rs` |
| Connection Buffers | `ConnectionBufferArrays` | `logistics/buffer.rs` |
| Power Buffers | `PowerBufferArrays` | `power/power_buffer.rs` (segment-owned) |
| Energy Buffers | `EnergyBufferArrays` | `world/power_api.rs` |
| Passive Consumers | `PassiveConsumerArrays` | `world/power_api.rs` |
| Passive Generators | `PassiveGeneratorArrays` | `world/power_api.rs` |
| Cyclic Generators | `CyclicGeneratorArrays` | `world/power_api.rs` |
| Fluid Buffers | `FluidBufferArrays` | `fluid/buffers.rs` |
| Fluid Node Graph | `FluidNodeGraph` | `fluid/node_graph.rs` (segment-owned) |
| Fluid Networks | `DenseMap<FluidNetworkId, FluidNetwork>` | `world/segment.rs` (segment-owned) |
| Fluid Tanks | `FluidTankArrays` | `fluid/tanks.rs` (segment-owned) |
| Passive Fluid Sources | `PassiveFluidSourceArrays` | `fluid/sources.rs` (segment-owned) |
| Slot-bank port state (segment) | `SlotBankArrays` (slot config / `reserved_incoming` / `became_non_*` / power-consumer slot — *substrate*) | `factory-core/src/port/slot_bank.rs` |
| Slot state (per-bank SoA) | `SlotBank` (inner SoA of `SlotBankArrays`) | `factory-core/src/port/slot_bank.rs` |
| Station spatial state (segment) | `SegmentStationSpatialIndex` (10 columns: coords / network_id / 2 wake / 4 reservoir / 2 drone-count config — *consumer*) | `factory-drone/src/segment_station_spatial_index.rs` |
| Segment spatial state (per segment) | `SegmentSpatialState` (port state for spatial sim + `scheduler_apply_queue` + station spatial index) | `factory-drone/src/segment_spatial_state.rs` |
| Flight (server-side, per network) | `FlightArrays` | `factory-drone/src/flight.rs` |
| Drone Queues (segment-side outgoing IPC) | `DroneQueues` | `factory-drone/src/queues.rs` |
| Per-segment apply queue (substrate effects) | `effect_apply_queue: BTreeMap<Ticks, Vec<EnqueuedEffect>>` | `factory-core/src/port/state.rs` (`SegmentPortState`) |
| Per-segment apply queue (spatial scheduler events) | `scheduler_apply_queue: BTreeMap<Ticks, Vec<SchedulerApplyEvent>>` (Dispatch / Return) | `factory-drone/src/segment_spatial_state.rs` |
| Active Flight Registry (universe-scoped, render-only) | `active_flights: BTreeMap<(DroneNetworkId, FlightId), ActiveFlight>` | `factory-drone/src/sim.rs` (`SpatialSim`) |
| Storage | `StorageArrays` | `factory-core/src/logistics/storage.rs` |

**`segment.rs` should only contain:** `Segment` struct and execution methods. (`NodeId` is in `factory-types`, graph types in `world/graph.rs`.)

When adding new SoA types, place them alongside their primary entity type (e.g., `FooArrays` goes in the same file as `Foo`).

## Container Choice: DenseMap vs BTreeMap vs SoA

Three storage shapes show up repeatedly. The choice between them is driven by workload, not preference. This rubric captures what we've learned through the container migrations.

### Decision axes

1. **Hot-path iteration?** If per-tick execution walks the full container, DenseMap (Vec-backed, cache-friendly) or a bespoke SoA wins. BTreeMap's pointer-chasing hurts.
2. **Who allocates?** If the container owns allocation, DenseMap's `allocate()` gives you freelist reuse for free. If you're a reverse index keyed by ids minted somewhere else, you don't control reuse — either container works.
3. **Slot reuse / ABA?** Only matters if keys get reused. Monotonic counter (BTreeMap or DenseMap-via-`insert`) = no reuse = no ABA. `DenseMap::allocate` freelist reuse = needs a per-slot generation sidecar (see [id-generation.md](id-generation.md)).
4. **SoA vs AoS?** SoA (parallel Vecs per field) fundamentally can't be a BTreeMap — you need Vec indexing for cache locality. If you want SoA, you're picking between a bespoke tombstoned SoA container and DenseMap, not BTreeMap.

### Shapes we use

**Bespoke tombstoned SoA** (`FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, `FluidTankArrays`, `PassiveFluidSourceArrays`, `SlotBankArrays`, the five universe-level power arrays): per-tick iteration, u16 keys, `PackedBitmap` liveness, `Vec<u16> generations` sidecar for wire-ABA, per-type `remove`/`add` that touch all lifecycle fields atomically. This is the right pick when you iterate the whole container on the hot path and you want narrow ids for cache pressure.

**DenseMap with freelist reuse** (`power_networks`, `fluid_networks`, and `factory-drone`'s `drone_networks`): per-tick iteration keyed by id, AoS values (often `Arc<RwLock<_>>`), u32 keys, allocation goes through a `FluidNetAlloc` / `PowerNetAlloc` / `DroneNetAlloc` wrapper that pops from the free list and bumps the owner's `Vec<u16>` generation sidecar on reuse. Right when you want the Vec-backed iteration speed but the entity can't fit a flat SoA layout (networks own Arcs/locks/sub-graphs).

**DenseMap with externally-allocated freelist keys** (`network_config_ids`): a reverse index keyed by `DroneNetworkId`, which is itself reused by `DroneNetAlloc::allocate`. Insert/remove follow the source allocator's reuse pattern, so the backing `Vec<Option<V>>` stays bounded.

**BTreeMap** (`World.segments`, `PowerNodeGraph::nodes`, `FluidNodeGraph::nodes`, `network_to_nodes`, `entity_to_node`, plus the five power-node reverse indexes — `node_buffers`, `node_passive_consumers`, `node_active_buffers`, `node_passive_generators`, `node_cyclic_generators`): deterministic iteration order (important for lockstep), mutation-path-only access, and the O(log n) lookup is fine at this container's scale. `PowerNodeGraph::nodes` ids come from a monotonic counter (no reuse ⇒ no ABA); `FluidNodeGraph::nodes` ids are reused lowest-first with a generation sidecar — still `BTreeMap` (the reuse is an allocation-discipline change, not a container change). Also the right pick inside a macro like `define_node_graph!` that is shared between fluid and power and can't assume DenseMap's freelist reuse is desired. **Required** when keys are monotonic-and-externally-minted: see [storage-strategies.md](storage-strategies.md#anti-pattern-densemap--monotonic-external-keys) for why DenseMap leaks in that configuration.

### ABA hazard: only where slot reuse happens

A monotonic counter plus any container (BTreeMap or DenseMap-via-`insert`) has no reuse, and a stale id resolves to `None` at lookup time → wire validation returns `StaleRefError::NotFound`. No sidecar needed. The sidecar earns its keep only where slot reuse actually happens: `DenseMap::allocate`-driven reuse, the merge-releases-absorbed-slot path in power networks, and the `FluidNodeGraph` node free-list (a `BTreeMap` graph that *does* reuse, hence its `node_generations` sidecar). Whether a purely monotonic id is worth hardening is resolved by this rubric: only if/when reuse lands for that id type.

### What not to do

- Don't pick DenseMap for a mutation-path-only reverse index "for consistency" — and especially never with monotonic externally-minted keys. The hot-path argument doesn't apply, and `DenseMap::insert` with monotonic keys leaks dead capacity (the free list is only consulted by `allocate()`, so removed slots stay as `None` forever and `compact_tail` can't reclaim interior holes). Use BTreeMap. See [storage-strategies.md](storage-strategies.md#anti-pattern-densemap--monotonic-external-keys).
- Don't pick BTreeMap for a hot-iterated container "because deterministic." DenseMap iteration is already deterministic (Vec index order); determinism is a BTreeMap property relative to HashMap, not relative to DenseMap.
- Don't migrate node-id storage from BTreeMap to DenseMap unless you actually want per-node freelist reuse. For nodes, reuse saves no memory (nodes don't churn like merge-absorbed networks do) and costs a reverse-index ABA audit across every container keyed by the node id. Both the fluid and power node graphs made this call (fluid later adopted free-list reuse *within* `BTreeMap` when u16 exhaustion became a real concern — see [storage-strategies.md](storage-strategies.md)).
