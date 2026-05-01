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
| Fluid node graph | `BTreeMap`-backed `FluidNodeGraph` | `FluidNodeId` u16 (monotonic) | Cold | `fluid/node_graph.rs` (via `define_node_graph!`) |
| Station (segment-side) | `SegmentStationArrays` (SoA) | `StationId` u32 | Hot | `drone/station.rs` |
| Station power buffer | `StationPowerBuffers` (SoA) | `PowerConsumerId` u16 | Hot | `power/buffers.rs` |
| Power network | `DenseMap<PowerNetworkId, PowerNetwork>` | `PowerNetworkId` u32 | Hot | `world/orchestrator.rs` |
| Power node graph | `BTreeMap`-backed `PowerNodeGraph` | `PowerNodeId` u32 (monotonic) | Cold | `power/node_graph.rs` (via `define_node_graph!`) |
| Power-node reverse indexes (5×) | `BTreeMap<PowerNodeId, Vec<X>>` | `PowerNodeId` u32 | Cold | `world/orchestrator.rs:148-156` |
| Energy buffer / passive consumer / passive generator / cyclic generator / active power buffer | `*Arrays` (SoA, universe-level) | u32 | Hot | `world/power_api.rs` |
| Drone network | `DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` | `DroneNetworkId` u32 | Hot | `world/orchestrator.rs` |
| Research counter / cap | `DenseMap<ResearchTypeId, u64>` | `ResearchTypeId` u8 (≤256) | Cold | `world/orchestrator.rs`, `world/segment.rs` |
| World | `DenseMap<WorldId, World>` | `WorldId` u32 | Hot | `world/orchestrator.rs` |

## Storage-type catalog

### Bespoke tombstoned SoA

Parallel `Vec<T>` columns with a shared `PackedBitmap` liveness bitmap and a `Vec<u16>` generation sidecar (per [id-generation.md](id-generation.md)). Lifecycle mutators are constrained by `TombstonedArrays` / `WakeableArrays` (`utils/soa_lifecycle.rs`) so every `add` / `remove` / `allocate` touches `is_alive`, `generations`, `free_list`, and `dead_count` atomically.

- **When**: per-tick iteration over the full container, narrow IDs (u16) for cache pressure, fields naturally split into hot/warm/cold.
- **Examples**: `FactoryArrays`, `RouterArrays`, `BeltSleepArrays`, `ConnectionBufferArrays`, `StationPowerBuffers`, `FluidTankArrays`, `PassiveFluidSourceArrays`, `SegmentStationArrays`, the universe-level power arrays.
- **Reclamation**: `compact_tail()` on each array trims trailing dead slots; min-first slot reuse (via the `allocate` path) keeps live entries packed at low indices so this is effective.

### `DenseMap<K, V>` with `allocate` (freelist reuse)

Vec-backed dense map with a `BTreeSet<usize>` free list. Allocation pops the lowest free index; `remove` returns the slot to the list. Defined at `utils/dense_map.rs`.

- **When**: hot-path iteration keyed by ID, but values are AoS (often `Arc<RwLock<_>>` or sub-graphs) and don't fit a flat SoA layout. Reuse is desired and the caller routes allocation through a wrapper that bumps a per-slot generation sidecar.
- **Examples**: `Universe.worlds`, `World.power_networks` (via `PowerNetAlloc`), `Universe.drone_networks` (via `DroneNetAlloc`), `Segment.fluid_networks` (via `FluidNetAlloc`).
- **Reclamation**: `compact_tail()` trims trailing `None` slots; min-first `allocate()` keeps live entries low.

### `DenseMap<K, V>` mirrored to a freelist source

Same container, populated with `insert` from externally-allocated keys whose source allocator already has freelist semantics. The `Vec<Option<V>>` stays bounded because the source ID space is bounded.

- **Example**: `Universe.network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>` — sibling to `drone_networks`, mutated in lockstep with `DroneNetAlloc::allocate`.

### `DenseMap<K, V>` over a bounded enum-like ID

Where the ID type is bounded by definition (`u8`, ≤256 entries), the DenseMap is effectively a flat lookup array. Holes are bounded by the ID space.

- **Examples**: `research_accumulator`, `research_caps`, `Segment.research_counters` — all keyed by `ResearchTypeId` (u8).

### `BTreeMap` for determinism + monotonic keys

Ordered iteration is bytewise-stable across rebuilds (required by `Universe::state_hash`, gh #67); ABA-free because monotonic keys never collide; `O(log n)` lookup is fine on cold paths.

- **Examples**: `Universe.segment_to_world`, `World.segments`, the `nodes` / `entity_to_node` / `network_to_nodes` maps inside `define_node_graph!` (shared by power and fluid), and the **five power-node reverse indexes** (`node_buffers`, `node_passive_consumers`, `node_active_buffers`, `node_passive_generators`, `node_cyclic_generators`) defined at `world/orchestrator.rs:148-156`.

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

Historical reference: `world/orchestrator.rs:148-156` previously held five `DenseMap<PowerNodeId, Vec<X>>` reverse indexes. `PowerNodeId` is allocated by a monotonic counter (`power/node_graph.rs:185-186`) that never reuses — exactly the leaky configuration. They are now `BTreeMap`. The decision is enforced by the rubric in [architecture.md → "What not to do"](architecture.md#what-not-to-do).

## Verification

When auditing a candidate storage choice, walk this checklist:

1. Will it be iterated every tick? → SoA or DenseMap-with-`allocate`. Not BTreeMap.
2. Are the keys minted *here* (the container owns allocation) or *elsewhere*? → Externally-minted means use BTreeMap or rely on the source allocator's reuse.
3. Are the keys monotonic? → Pair with BTreeMap. *Never* pair monotonic external keys with `DenseMap::insert`.
4. Does iteration order need to be bytewise-stable across rebuilds (snapshot hashing, lockstep)? → BTreeMap (or any deterministic Vec-indexed container).
5. Does the field need to participate in rkyv serialization? → Avoid `HashMap`. All other containers in this catalog serialize cleanly.
