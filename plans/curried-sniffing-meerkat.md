# Plan: Refactor N² Match Explosion in endpoints_for_graph_edge_both

## Problem

The `endpoints_for_graph_edge_both` function in [segment.rs:3398-3712](crates/factory-core/src/world/segment.rs#L3398-L3712) has 16 match arms for all combinations of:
- 4 source types: Factory, Storage, StationSlot, RouterOutput
- 4 sink types: Factory, Storage, StationSlot, RouterInput

This is O(N²) code growth that's hard to maintain and prone to bugs when adding new node types.

## Solution

Use the **indexed borrowing pattern**:
1. Assign each entity type a numeric index (0=Factory, 1=Storage, 2=Station, 3=Router)
2. Pack mutable refs into a fixed-size array using enum wrappers
3. Use `split_at_mut` to get non-overlapping borrows to different indices
4. For same-index: delegate to specialized `_pair_mut` method (4 cases)
5. For cross-index: match on source index + sink index independently (4+4 cases)

This reduces O(N²) match arms to O(N) structured groups.

## Trade-off Analysis

| Approach | Match Arms | Overhead | Scope of Change |
|----------|------------|----------|-----------------|
| Current (N² match) | 16 (grows to 25 for 5 types) | None | N/A |
| Runtime array construction | 12 structured | 4 ptr copies + split_at_mut | Localized (~3 functions) |
| Persistent `Vec<NodeArrays>` | 12 structured | Vec indirection on all access | Pervasive (~100+ sites) |

**Recommendation**: Runtime array construction. The overhead is negligible (a few pointer copies per belt per tick), and the refactor is localized to the endpoint resolution code.

---

## Step 1: Create StorageArrays wrapper

**File:** [crates/factory-core/src/logistics/storage.rs](crates/factory-core/src/logistics/storage.rs)

Create a `StorageArrays` struct following the existing SoA pattern:

```rust
/// SoA wrapper for Storage, enabling indexed borrowing pattern.
///
/// Unlike other SoA types, Storage itself holds the actual items (slots).
/// StorageArrays wraps Vec<Storage> and provides the _pair_mut method
/// for consistent API with FactoryArrays/RouterArrays/StationArrays.
///
/// Note: We keep Storage items in a Vec (AoS) since items need to be
/// together for push/pull operations. The SoA wrapper is mainly for
/// the consistent indexed borrowing pattern.
pub struct StorageArrays {
    storages: Vec<Storage>,
    // Optional: add tombstone tracking if deletion support is needed later
    // is_alive: PackedBitmap,
    // generations: Vec<u32>,
    // dead_count: usize,
    // free_list: Vec<u32>,
}

impl StorageArrays {
    pub fn new() -> Self { ... }
    pub fn add(&mut self, storage: Storage) -> StorageId { ... }
    pub fn is_valid(&self, id: StorageId) -> bool { ... }
    pub fn get(&self, id: StorageId) -> Option<&Storage> { ... }
    pub fn get_mut(&mut self, id: StorageId) -> Option<&mut Storage> { ... }

    /// Get mutable references to two different storages simultaneously.
    /// Returns (source_storage, sink_storage) for edge endpoints.
    pub fn storage_pair_mut(
        &mut self,
        from_id: StorageId,
        to_id: StorageId,
    ) -> (Option<&mut Storage>, Option<&mut Storage>) {
        // Use split_at_mut pattern like storage_pair_endpoints
    }

    pub fn len(&self) -> usize { ... }
    pub fn iter(&self) -> impl Iterator<Item = (StorageId, &Storage)> { ... }
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (StorageId, &mut Storage)> { ... }

    /// Backward-compatible accessor for existing code.
    pub fn as_slice(&self) -> &[Storage] { &self.storages }
    pub fn as_mut_slice(&mut self) -> &mut [Storage] { &mut self.storages }
}
```

---

## Step 2: Define node indices and enum wrapper

**File:** [crates/factory-core/src/world/segment.rs](crates/factory-core/src/world/segment.rs)

Add index constants and wrapper enum near the endpoint resolution code:

```rust
/// Node array indices for the indexed borrowing pattern.
/// Used with split_at_mut to get non-overlapping borrows.
const NODE_IDX_FACTORY: usize = 0;
const NODE_IDX_STORAGE: usize = 1;
const NODE_IDX_STATION: usize = 2;
const NODE_IDX_ROUTER: usize = 3;

/// Enum wrapper for heterogeneous node array refs.
enum NodeArrayMut<'a> {
    Factory(&'a mut FactoryArrays),
    Storage(&'a mut StorageArrays),
    Station(&'a mut SegmentStationArrays),
    Router(&'a mut RouterArrays),
}

impl GraphSourceKind {
    fn node_index(&self) -> usize {
        match self {
            GraphSourceKind::Factory(..) => NODE_IDX_FACTORY,
            GraphSourceKind::Storage(..) => NODE_IDX_STORAGE,
            GraphSourceKind::StationSlot(..) => NODE_IDX_STATION,
            GraphSourceKind::RouterOutput { .. } => NODE_IDX_ROUTER,
        }
    }
}

impl GraphSinkKind {
    fn node_index(&self) -> usize {
        match self {
            GraphSinkKind::Factory(..) => NODE_IDX_FACTORY,
            GraphSinkKind::Storage(..) => NODE_IDX_STORAGE,
            GraphSinkKind::StationSlot(..) => NODE_IDX_STATION,
            GraphSinkKind::RouterInput { .. } => NODE_IDX_ROUTER,
        }
    }
}
```

---

## Step 3: Refactor endpoints_for_graph_edge_both

**File:** [crates/factory-core/src/world/segment.rs](crates/factory-core/src/world/segment.rs)

Replace the 16-arm match with structured indexed logic:

```rust
fn endpoints_for_graph_edge_both<'a>(
    source: GraphSourceKind,
    sink: GraphSinkKind,
    factory_arrays: &'a mut FactoryArrays,
    storage_arrays: &'a mut StorageArrays,
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> BeltEndpoints<'a> {
    let source_idx = source.node_index();
    let sink_idx = sink.node_index();

    if source_idx == sink_idx {
        // Same node type: use specialized pair method (4 cases)
        return same_node_endpoints(source_idx, source, sink,
            factory_arrays, storage_arrays, station_arrays, router_arrays);
    }

    // Cross-node: split to get non-overlapping borrows
    let mut nodes: [NodeArrayMut<'a>; 4] = [
        NodeArrayMut::Factory(factory_arrays),
        NodeArrayMut::Storage(storage_arrays),
        NodeArrayMut::Station(station_arrays),
        NodeArrayMut::Router(router_arrays),
    ];

    let (lo, hi) = if source_idx < sink_idx {
        (source_idx, sink_idx)
    } else {
        (sink_idx, source_idx)
    };

    let (left, right) = nodes.split_at_mut(hi);
    let lo_node = &mut left[lo];
    let hi_node = &mut right[0];

    let (source_node, sink_node) = if source_idx < sink_idx {
        (lo_node, hi_node)
    } else {
        (hi_node, lo_node)
    };

    // Extract source (4 match arms)
    let input = extract_source(source_node, &source);
    // Extract sink (4 match arms)
    let output = extract_sink(sink_node, &sink);

    BeltEndpoints { input, output }
}

fn same_node_endpoints<'a>(
    node_idx: usize,
    source: GraphSourceKind,
    sink: GraphSinkKind,
    factory_arrays: &'a mut FactoryArrays,
    storage_arrays: &'a mut StorageArrays,
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> BeltEndpoints<'a> {
    match node_idx {
        NODE_IDX_FACTORY => { /* use factory_arrays.connection_pair_mut() */ }
        NODE_IDX_STORAGE => { /* use storage_arrays.storage_pair_mut() */ }
        NODE_IDX_STATION => { /* use station_arrays.connection_pair_mut() */ }
        NODE_IDX_ROUTER => { /* use router_arrays.connection_pair_mut() */ }
        _ => unreachable!(),
    }
}

fn extract_source<'a>(node: &'a mut NodeArrayMut<'a>, source: &GraphSourceKind) -> Option<&'a mut dyn BeltSource> {
    match (node, source) {
        (NodeArrayMut::Factory(fa), GraphSourceKind::Factory(id, idx)) => { ... }
        (NodeArrayMut::Storage(sa), GraphSourceKind::Storage(id)) => { ... }
        (NodeArrayMut::Station(sta), GraphSourceKind::StationSlot(station, slot)) => { ... }
        (NodeArrayMut::Router(ra), GraphSourceKind::RouterOutput { id, port_kind, index }) => { ... }
        _ => unreachable!(),
    }
}

fn extract_sink<'a>(node: &'a mut NodeArrayMut<'a>, sink: &GraphSinkKind) -> Option<&'a mut dyn BeltSink> {
    match (node, sink) {
        (NodeArrayMut::Factory(fa), GraphSinkKind::Factory(id, idx)) => { ... }
        (NodeArrayMut::Storage(sa), GraphSinkKind::Storage(id)) => { ... }
        (NodeArrayMut::Station(sta), GraphSinkKind::StationSlot(station, slot)) => { ... }
        (NodeArrayMut::Router(ra), GraphSinkKind::RouterInput { id, port_kind, index }) => { ... }
        _ => unreachable!(),
    }
}
```

**Complexity reduction:**
- Before: 16 match arms (4×4 combinations)
- After: 4 (same-node) + 4 (extract_source) + 4 (extract_sink) = 12 structured match arms

---

## Step 4: Update Segment to use StorageArrays

**File:** [crates/factory-core/src/world/segment.rs](crates/factory-core/src/world/segment.rs)

Replace `storages: Vec<Storage>` with `storage_arrays: StorageArrays`:

1. Update Segment struct field (line 33)
2. Update Segment::new() and Segment::with_id() constructors
3. Update add_storage() to use storage_arrays.add() (lines 264-265)
4. Update storages() accessor to return `storage_arrays.as_slice()` (line 256) - backward compatible
5. Update node count calculation (line 2098: `self.storages.len()`)
6. Update iteration over storages (line 2025: `for i in 0..self.storages.len()`)
7. Update direct storage access (lines 2889, 2925: `self.storages.get_mut(sid.idx())`)
8. Update endpoints_for_graph_edge call (line 1535: `&mut self.storages`)

**Note:** The `storages()` accessor returns `&[Storage]` via `storage_arrays.as_slice()`, so the many external usages in tests and examples (60+ call sites) require NO changes.

---

## Step 5: Update callers of endpoints_for_graph_edge

**Files to update:**
- [segment.rs](crates/factory-core/src/world/segment.rs) - Internal calls
- Any other files using the old `storages` field

Search for usages and update to pass `&mut storage_arrays` instead of `&mut self.storages[..]`.

---

## Step 6: Remove storage_pair_endpoints standalone function

**File:** [crates/factory-core/src/world/segment.rs](crates/factory-core/src/world/segment.rs)

Delete the `storage_pair_endpoints` function (lines 3230-3257) since its logic is now in `StorageArrays::storage_pair_mut`.

---

## Step 7: Add hint to CLAUDE.md

**File:** [CLAUDE.md](CLAUDE.md)

Add a section about avoiding N² combinatorial match explosion:

```markdown
## Avoiding N² Match Explosion

When working with multiple mutable borrows across different entity types, use the **indexed borrowing pattern** instead of matching on all (source, sink) combinations:

1. Assign each entity type a numeric index (e.g., Factory=0, Storage=1, Station=2, Router=3)
2. Pack mutable refs into a fixed-size array using enum wrappers (e.g., `NodeArrayMut`)
3. Use `split_at_mut` to get non-overlapping borrows to different indices
4. For same-index access: delegate to specialized `_pair_mut` method (O(N) cases)
5. For cross-index access: match on source and sink independently (O(N) + O(N) cases)

This reduces O(N²) match arms to O(N) structured groups.

See `endpoints_for_graph_edge_both` in `world/segment.rs` for the canonical example.
```

---

## Files Modified

| File | Changes |
|------|---------|
| `crates/factory-core/src/logistics/storage.rs` | Add `StorageArrays` struct with `storage_pair_mut` method |
| `crates/factory-core/src/world/segment.rs` | Refactor `endpoints_for_graph_edge_both`, update Segment struct |
| `CLAUDE.md` | Add borrowing pattern documentation |

---

## Testing

1. Run `cargo check` after each step to catch compile errors early
2. Run `cargo test` to verify all existing tests pass
3. The refactoring is purely structural - no behavioral changes expected
