# factory-core

Deterministic simulation engine for factory game logistics: segments, factories, belts, routers, power networks, fluid networks, drone logistics. Pure simulation — no networking, no rendering.

**If you're integrating a game, do not depend on `factory-core` directly.** Use [`factory-client`](../factory-client/) (multiplayer) or [`factory-host`](../factory-host/) (single-player / listen host); both re-export the core types you need and keep render caches in sync with mutations.

Depend on `factory-core` directly only when:
- Writing tests that need to exercise `Universe` without any client layer
- Implementing new execution features inside factory-core itself

## Layer Hierarchy

```
Universe              ← Session-level state: research, slot-limit registry,
  │                     current_tick, thread pool, DenseMap<WorldId, World>
  │                     (drone networks live above core, on factory-drone's SpatialSim)
  ▼
  World               ← Power-closed segment group: power graphs, fluid topology,
  │                     DenseMap<SegmentId, Arc<Mutex<Segment>>>, WorldCoords
  ▼
  Segment             ← Self-contained execution unit: belts, factories, routers,
                        storage, fluid nodes, stations, per-tick execution order
```

`SimHost` owns the single `Universe` per process. `ClientView` / `ServerView` hand out `&mut Universe` transiently — only one subsystem mutates at a time, enforced at compile time.

Cross-world power connections are a type error (the `WorldId` mismatches `PowerNodeRef`/`PowerNetworkRef`). Cross-world segment references are rejected at the facade boundary (`ClientWorldMut::request_segment` returns `WorldMutationError::CrossWorldSegment`).

## Usage (Direct)

```rust
use factory_core::world::Universe;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::logistics::SlotLimitConfig;
// `WorldCoords` lives in the `factory-spatial` substrate leaf; core
// re-exports it (`factory_core::factory_spatial`), so no extra dep.
use factory_core::factory_spatial::WorldCoords;
use factory_types::{PowerNodeRef, StorageRef, StorageId};

let mut universe = Universe::new_sequential();
let w = universe.add_world(WorldCoords::default());

// Power: per-world, route through the WorldMut facade.
let node = {
    let mut wm = universe.world_mut(w).unwrap();
    let local = wm.add_power_node();
    let pg    = wm.add_passive_generator(1_000);
    wm.attach_passive_generator(pg, PowerNodeRef::new(w, local)).unwrap();
    PowerNodeRef::new(w, local)
};

// Slot limit config: session-scoped (stays flat on Universe).
let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

// Build and register a segment. `build_for_world` snapshots the world's
// coordinate space so cross-world drone routing works.
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 2, 60).with_power_consumer(node, 100))
    .storage(1_000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_for_world(&universe, w);
let segment_id = universe.add_segment(w, segment).unwrap();

// Tick. factory-core is a CLOSED sim — there is no `Universe::run`.
// Production embedders drive the tick through
// `factory_drone::SpatialSim::tick(&mut universe)` (or the multi-addon
// `factory_composition::CompositionDriver::run`), which composes core's
// `pub` closed-tick seams with the drone subsystem. A drone-free,
// core-only loop drives those seams directly (the per-tick counter
// resets are the driver's bookkeeping, load-bearing for repeated ticks):
for _ in 0..100 {
    universe.reset_per_tick_drain_counters();
    universe.reset_per_tick_segment_drain_counters();
    universe.prepare_sync_bitmaps_all();
    universe.run_closed_tick_core_pre();
    universe.run_closed_tick_core_wave();
    universe.advance_tick();
}

// Query via WorldRef.
let items = universe.world(w).unwrap()
    .storage_item_count(StorageRef::new(segment_id, StorageId::new(0))).unwrap();
let satisfaction = universe.world(w).unwrap()
    .power_satisfaction(universe.world(w).unwrap().network_for_node(node).unwrap());
```

### Per-world vs session-scoped APIs

| Scope | Reached from | Examples |
|---|---|---|
| Session | `Universe` directly | `add_world`, `add_slot_limit_config`, `current_tick`, the closed-tick seams (`run_closed_tick_core_pre`/`_core_wave`/`advance_tick`) |
| Per-world | `universe.world(w)` / `universe.world_mut(w)` | `add_power_node`, `add_passive_generator`, `add_segment`, `storage_item_count`, `power_satisfaction`, `fluid_network_stats` |
| Segment | `universe.commit_segment_batch(id, batch)` (build a `SegmentMutationBatch` outside the lock) | `add_factory`, `add_edge`, `add_router`, `add_storage`, `add_station` |

Segment-scoped mutation via `Universe::commit_segment_batch` bypasses render cache invalidation, which is fine for core tests but wrong for game code — integrate via `factory-client` instead.

Drone networks and the production per-tick driver live **above** the closed core, on `factory_drone::SpatialSim` (`add_drone_network`, `tick`) — the closed core exposes only the `pub` closed-tick seams the driver composes (there is no `Universe::run`).

## Module Structure

```
src/
├── logistics/      belt, buffer, router, storage, stack, slot/stack config
├── production/     factory (FactoryArrays SoA), recipes, power params, research
├── power/          PowerNetwork, StationPowerBuffers, active power buffers
├── fluid/          FluidNetwork, FluidNodeArrays, tanks, passive sources, factory fluid ports
├── drone/          station (SegmentStationArrays), config, effect, segment_state
                    (substrate-side port endpoint + the generic effect seam; the
                     drone scheduler / flights / networks live in factory-drone)
├── execution/      BatchSchedule, ExecutionStep, ThreadPool
                    (compiled / "mega-factory" mode lives in world/compiled_state.rs;
                     see docs/claude/compiled-mode.md)
├── world/          Universe, World, Segment, SimHost, mutation, snapshot, wire ops
└── utils/          builders (SegmentBuilder, FactoryBuilder), metrics, SoA lifecycle helpers
```

See [`docs/claude/architecture.md`](../../docs/claude/architecture.md) for the system-level walkthrough.

## Key Types

| Type | Purpose |
|---|---|
| `Universe` | Session-level owner. Holds `DenseMap<WorldId, World>`, research accumulator, drone-network registry, slot-limit configs, thread pool, `current_tick`. |
| `World` | Power-closed segment group. Owns `DenseMap<SegmentId, Arc<Mutex<Segment>>>`, power SoA arrays, power cycles, fluid topology, `WorldCoords`. Reached through `Universe::world(id)` / `world_mut(id)`. |
| `Segment` | Execution unit. Owns belts, storages, factories (SoA), routers (SoA), connection buffers (SoA), stations (SoA), topology caches, compiled state. |
| `SimHost` | Sole `Universe` owner. Hands out `&mut Universe` via `universe_mut()`. |
| `WorldRef` / `WorldMut` | Per-world facades the client tier extends. |
| `SegmentMutation` | In-progress mutation buffer. `commit(&registry)` returns `Result<CommitResult, CommitFailures>` with best-effort per-op semantics. |

## Type Aliases

```rust
pub type Ticks = u32;              // ~4.29B ticks, ~4.25 years at 32 TPS
pub type Energy = u64;             // Joules
pub type Power = u64;              // Joules per tick (watts = power * TPS)
pub type ItemType = u16;
pub type FluidType = u16;
pub type FluidVolume = u32;        // millibuckets
pub const ITEM_SIZE: u16 = 128;
```

ID types provide `NONE` / `is_none()` / `to_option()` sentinels to avoid `Option<T>` in SoA arrays (halves cache width on small IDs). See [`docs/claude/id-generation.md`](../../docs/claude/id-generation.md) for the narrow-ID + generation-sidecar pattern.

## Design Principles

- **SoA over AoS** for hot execution data. Partitioned by access pattern: hot (`is_awake[]`, `wake_at_tick[]`), warm (static per-entity config), cold (recipe / power params).
- **Lazy evaluation via sleep/wake.** Components don't tick unless they have work. Sleep triggers: factories waiting on inputs/outputs/power; belts empty with no input or blocked at the front; routers with no input or all outputs full.
- **Segment-local mutable state.** Every segment runs on the same worker every tick (bin by `segment_id % worker_count`) for L1/L2 residency. Power buffers stay segment-local so the per-segment tick doesn't touch world-scoped state.
- **Safe borrowing.** `#![deny(unsafe_code)]` crate-wide with exactly one `#[allow(unsafe_code)]` opt-out on `ThreadPool::run_per_worker` (a lifetime transmute for persistent workers, same pattern as `std::thread::scope`). Any new `unsafe` requires explicit review.
- **Sentinel over `Option` in SoA arrays.** `PowerNetworkId::NONE`, `FactoryId::NONE`, etc. — `Option<FactoryId>` would double the struct width and halve cache efficiency.
- **Data-oriented design.** `World` orchestrates phases but doesn't absorb storage; each domain (`logistics`, `power`, `fluid`, `drone`) owns its SoA.

## Testing

```
tests/                         # external tests (public API only)
├── common/                    # shared helpers, assertions
├── drone/ execution/          # domain-specific integration tests
├── fluid/ logistics/ power/
├── production/ world/
├── mutation_coverage.rs
├── validation_coverage.rs
└── full_factory_manifold.rs

src/tests/                     # internal tests (need pub(crate) access)
```

Inline `#[cfg(test)]` modules live alongside the code they test. See [`docs/claude/test-organization.md`](../../docs/claude/test-organization.md).

### Build and Test Commands

```bash
cargo nextest run --features sanity-check                  # fast per-commit
cargo nextest run --profile stress --features sanity-check # full stress-test scale (profile-selected)
cargo test --doc
cargo clippy --all-targets --all-features -- -D warnings
```

The `sanity-check` feature enables runtime invariant checks (`debug_assert!` inside `sanity_check()` methods on SoA types) — **always run tests with it**.

## License

See repository root.
