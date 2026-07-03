# Storage Strategies

This doc inventories the storage containers used for factory entities and explains the choice at each site. It is the catalog companion to the **decision rubric** in [architecture.md → "Container Choice"](architecture.md#container-choice-densemap-vs-btreemap-vs-soa) — read that first for the *why*; come here for the *where*.

Related:
- [id-generation.md](id-generation.md) — narrow IDs + per-array generation sidecars + wire-ingress validation
- [patterns.md](patterns.md) — safe borrowing patterns over SoA storage

## Inventory by entity

Primary storage for each entity kind, with the ID width that indexes it. "Hot" means iterated every tick; "Cold" means mutation-path-only.

| Entity | Primary storage | ID | Hot/Cold | Defined in |
|---|---|---|---|---|
| Factory | `FactoryArrays` (SoA) | `FactoryId` u16 | Hot | `production/factory.rs` |
| Belt | `Vec<Belt>` + `BeltSleepArrays` (SoA) | `BeltId` u16 | Hot | `world/segment.rs` (Vec) + `logistics/belt_sleep.rs` (sleep) |
| Router | `RouterArrays` (SoA) | `RouterId` u16 | Hot | `logistics/router.rs` |
| Storage | `Vec<Storage>` | `StorageId` u16 | Cold | `world/segment.rs` |
| Connection buffer | `ConnectionBufferArrays` (SoA) | `ConnectionBufferId` u16 | Hot | `logistics/buffer.rs` |
| Fluid consumer buffer (per-factory input) | `FluidConsumerBufferArrays` (SoA) | indexed by `FactoryId` | Hot (lazy-fill) | `fluid/buffers.rs` |
| Fluid producer buffer (per-factory output) | `FluidProducerBufferArrays` (SoA) | indexed by `FactoryId` | Hot | `fluid/buffers.rs` |
| Fluid tank | `FluidTankArrays` (SoA) | u16 | Hot | `fluid/tanks.rs` |
| Passive fluid source | `PassiveFluidSourceArrays` (SoA) | u16 | Hot | `fluid/sources.rs` |
| Fluid network | `DenseMap<FluidNetworkId, FluidNetwork>` | `FluidNetworkId` u16 | Hot | `world/segment.rs` |
| Fluid node graph | `BTreeMap`-backed `FluidNodeGraph` | `FluidNodeId` u16 (free-list reuse + `node_generations` sidecar) | Cold | `fluid/node_graph.rs` (via `define_node_graph!`) |
| Station (segment-side) | `SegmentStationArrays` (SoA) | `StationId` u32 | Hot | `drone/station.rs` |
| Power buffer (segment-side) | `PowerBufferArrays` (SoA) | `PowerBufferId` u16 (tombstone + generation sidecar) | Hot | `power/power_buffer.rs` |
| Power network | `DenseMap<PowerNetworkId, PowerNetwork>` | `PowerNetworkId` u32 | Hot | `world/orchestrator.rs` |
| Power node graph | `BTreeMap`-backed `PowerNodeGraph` | `PowerNodeId` u32 (monotonic, no reuse) | Cold | `power/node_graph.rs` (via `define_node_graph!`) |
| Power-node reverse indexes (5×) | `BTreeMap<PowerNodeId, Vec<X>>` | `PowerNodeId` u32 | Cold | `world/orchestrator.rs` (on `World`) |
| Energy buffer / passive consumer / passive generator / cyclic generator | `*Arrays` (SoA, universe-level) | u32 | Hot | `world/power_api.rs` |
| Drone network | `DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` | `DroneNetworkId` u32 | Hot | `factory-drone/src/sim.rs` (`SpatialSim`) |
| Research counter / cap | `DenseMap<ResearchTypeId, u64>` | `ResearchTypeId` u8 (≤256) | Cold | `world/orchestrator.rs`, `world/segment.rs` |
| World | `DenseMap<WorldId, World>` | `WorldId` u32 | Hot | `world/orchestrator.rs` |

## Storage-type catalog

### Bespoke tombstoned SoA

Parallel `Vec<T>` columns with a shared `PackedBitmap` liveness bitmap and a `Vec<u16>` generation sidecar (per [id-generation.md](id-generation.md)). Lifecycle mutators are constrained by `TombstonedArrays` / `WakeableArrays` (`utils/soa_lifecycle.rs`) so every `add` / `remove` / `allocate` touches `is_alive`, `generations`, `free_list`, and `dead_count` atomically.

- **When**: per-tick iteration over the full container, narrow IDs (u16) for cache pressure, fields naturally split into hot/warm/cold.
- **Examples**: `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, `ConnectionBufferArrays`, `PowerBufferArrays`, `FluidTankArrays`, `PassiveFluidSourceArrays`, `SegmentStationArrays`, the universe-level power arrays.
- **Reclamation**: `compact_tail()` on each array trims trailing dead slots; min-first slot reuse (via the `allocate` path) keeps live entries packed at low indices so this is effective.

### `DenseMap<K, V>` with `allocate` (freelist reuse)

Vec-backed dense map with a `BTreeSet<usize>` free list. Allocation pops the lowest free index; `remove` returns the slot to the list. Defined at `utils/dense_map.rs`.

- **When**: hot-path iteration keyed by ID, but values are AoS (often `Arc<RwLock<_>>` or sub-graphs) and don't fit a flat SoA layout. Reuse is desired and the caller routes allocation through a wrapper that bumps a per-slot generation sidecar.
- **Examples**: `Universe.worlds`, `World.power_networks` (via `PowerNetAlloc`), `SpatialSim.drone_networks` (via `DroneNetAlloc`, in `factory-drone`), `Segment.fluid_networks` (via `FluidNetAlloc`).
- **Reclamation**: `compact_tail()` trims trailing `None` slots; min-first `allocate()` keeps live entries low.

### `DenseMap<K, V>` mirrored to a freelist source

Same container, populated with `insert` from externally-allocated keys whose source allocator already has freelist semantics. The `Vec<Option<V>>` stays bounded because the source ID space is bounded.

- **Example**: `SpatialSim.network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>` — sibling to `drone_networks`, mutated in lockstep with `DroneNetAlloc::allocate`.

### `DenseMap<K, V>` over a bounded enum-like ID

Where the ID type is bounded by definition (`u8`, ≤256 entries), the DenseMap is effectively a flat lookup array. Holes are bounded by the ID space.

- **Examples**: `research_accumulator`, `research_caps`, `Segment.research_counters` — all keyed by `ResearchTypeId` (u8).

### `BTreeMap` for determinism + monotonic keys

Ordered iteration is bytewise-stable across rebuilds (required by `World::state_hash` / `SpatialSim::state_hash`); ABA-free because monotonic keys never collide; `O(log n)` lookup is fine on cold paths.

- **Examples**: `Universe.segment_to_world`, `World.segments`, the `nodes` / `entity_to_node` / `network_to_nodes` maps inside `define_node_graph!` (shared by power and fluid), and the **five power-node reverse indexes** (`node_buffers`, `node_passive_consumers`, `node_segment_power_buffers`, `node_passive_generators`, `node_cyclic_generators`) defined on `World` in `world/orchestrator.rs`.

### Node graphs: node-ID allocation (asymmetric — fluid reuses, power monotonic)

`FluidNodeGraph` and `PowerNodeGraph` are both generated by `define_node_graph!`, but they mint node IDs differently — the cut is by ID width, because exhaustion risk is what drives the choice. Neither is a SoA candidate:

- **Not a SoA candidate.** Node graphs are cold (topology-only; the per-tick hot loop iterates `fluid_networks` / `power_networks` and the consumer/producer membership `Vec`s, never the graph) and their payload is a variable-width vertex (`connections` / `attached_entities` `BTreeSet`s). The "prefer SoA" principle (per-tick fixed-width iteration) does not apply; `BTreeMap` is the right container for both.
- **No leak either way.** The backing `BTreeMap` truly removes entries on node deletion, so memory tracks live count, not high-water mark.

`FluidNodeGraph` (`FluidNodeId` u16) — **free-list reuse + generation sidecar.** Because u16 exhaustion (~65 k cumulative alloc/free cycles in one segment) is reachable, the graph carries (emitted only when the macro is given `node_generation:`):
- `node_free_list: BTreeSet<FluidNodeId>` — freed slots, reclaimed deterministically lowest-first (`pop_first`). With lowest-first reuse the high-water `next_node_id` equals **peak concurrent live count**, so the sidecar `Vec` is bounded by concurrency, not cumulative adds.
- `node_generations: Vec<FluidNodeGeneration>` — per-slot generation, parallel to the node-ID space, sized to `next_node_id`. A fresh slot starts at `ZERO`; reuse `bumped()`s it. `Universe::validate_fluid_node_ref` checks a wire claim against it at ingress (`Mismatch` on a reused slot, `NotFound` on a missing one), and `add_fluid_node_to_segment` stamps it onto the egress mapping. Reuse + generations + ingress are one coupled unit: reuse creates the ABA hazard the sidecar + ingress check defend.
- `Segment::sanity_check` invokes `fluid_node_graph.sanity_check()`, which asserts the exact partition `nodes.len() + free_list.len() == next_node_id` (the "no leak / bounded" guarantee).

`PowerNodeGraph` (`PowerNodeId` u32) — **monotonic, no reuse (no action planned).** ~4.3 B IDs → exhaustion is effectively impossible, so the hardening would buy nothing; the macro is invoked *without* the `node_generation:` param, so power keeps the bare monotonic `next_node_id` (byte-identical struct/archive). Its wire ingress stays existence-only. If power ever needs uniformity it's a trivial mirror of the fluid work. See [id-generation.md](id-generation.md).

By contrast, the **network** IDs that pair with these graphs are already fully hardened — `DenseMap` + `allocate()` reuse + generation sidecar (`FluidNetAlloc` / `PowerNetAlloc`), justified by per-tick iteration (see the `DenseMap`-with-`allocate` section above). The `insert` paths on those maps (snapshot/bundle restore, and the heir re-key in `reconcile_node_removal_split`) are all bounded — IDs come from `allocate` or a mirrored server layout, never a monotonic external counter — and `DenseMap::insert` is free-list-safe by construction (it pushes skipped holes onto the free list and removes a reused ID from it).

### `HashMap` for derived non-serialized lookups

Non-deterministic but never serialized; built once per mutation; consulted on the dispatch setup path. Determinism doesn't matter because nothing downstream depends on iteration order.

- **Examples** (all on `Segment`): `station_slot_to_order_index`, `station_slot_input_belts`, `station_slot_output_belts`. All marked `#[rkyv(with = Skip)]` and rebuilt from authoritative state.

### Plain `Vec<T>`

Primary AoS storage for entities not yet (or never) split into SoA, plus per-tick scratch buffers.

- **Examples**: `Segment.belts`, `Segment.storages`, `Segment.graph_edges`, plus the many `*_scratch` fields in `Segment` reused across ticks.

### `PackedBitmap`

Fast cache-line-aligned dense bitmap. Used for liveness inside SoA arrays, for execution dispatch tables, and for cache-sync signals. See [architecture.md → Cache Sync](architecture.md#cache-sync-sim--client-coupling) for the dirty-bitmap protocol.

## Anti-pattern: DenseMap + monotonic external keys

**Don't put a `DenseMap<K, V>` behind an externally-allocated monotonic ID.** Use BTreeMap.

The leak: `DenseMap` only consults its free list inside `allocate()`. Reverse indexes populated via `entry(k).or_default()` or `insert(k, v)` use *insert* semantics — the slot is added at index `k.idx()`. When the entry is later `remove`d, the slot goes to `None` and the index is added to the free list, but nothing pops it (because `allocate` is never called on this map). Subsequent inserts for higher monotonic keys grow `entries: Vec<Option<V>>` past those holes; `compact_tail` only trims trailing tombstones, so interior `None`s stay forever.

Memory cost grows with the **high-water mark** of the externally-minted ID, not the live count. For `Vec<X>` values, that's ~24 bytes per dead slot (`Option` discriminant + `Vec` triple) × number of dead slots × number of mirrored maps. In a long-running world with constant churn this is unbounded.

The fix is either:
1. Switch to `BTreeMap`. Removed entries are truly removed.
2. Switch to `DenseMap::allocate` so reuse pops freed slots — but this only works if you can also redesign the ID's source allocator.

Example in the codebase: the five power-node reverse indexes on `World` in `world/orchestrator.rs` (`node_buffers`, `node_passive_consumers`, `node_segment_power_buffers`, `node_passive_generators`, `node_cyclic_generators`) are `BTreeMap<PowerNodeId, Vec<X>>`, not `DenseMap`. `PowerNodeId` is minted by a monotonic counter that never reuses, so a `DenseMap` here would leak exactly as described above. The choice is enforced by the rubric in [architecture.md → "What not to do"](architecture.md#what-not-to-do).

## Verification

When auditing a candidate storage choice, walk this checklist:

1. Will it be iterated every tick? → SoA or DenseMap-with-`allocate`. Not BTreeMap.
2. Are the keys minted *here* (the container owns allocation) or *elsewhere*? → Externally-minted means use BTreeMap or rely on the source allocator's reuse.
3. Are the keys monotonic? → Pair with BTreeMap. *Never* pair monotonic external keys with `DenseMap::insert`.
4. Does iteration order need to be bytewise-stable across rebuilds (snapshot hashing, lockstep)? → BTreeMap (or any deterministic Vec-indexed container).
5. Does the field need to participate in rkyv serialization? → Avoid `HashMap`. All other containers in this catalog serialize cleanly.
