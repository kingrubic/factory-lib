# Plan: Explicit Cross-Segment References

## Problem Statement

Entity IDs (FactoryId, RouterId, etc.) are currently segment-local, using `index` for array indexing and `generation` for stale detection. This causes issues when looking up entities across segments:

- `sync_factory_network` iterates ALL segments checking `is_valid(factory_id)`
- Two segments can have factories at the same index with the same generation
- HashMap iteration order is non-deterministic, causing the wrong segment to match

The original plan embedded segment ID in the upper 16 bits of the index field. However, this makes **dynamic segment merge/split impossible** because:

1. Entity IDs encode their location (segment + local index)
2. Moving entities between segments invalidates all external references
3. All holders of entity IDs would need to be updated

## Revised Solution: Explicit Cross-Segment References

Instead of making cross-segment access transparent via embedded segment IDs, make boundary-crossing **explicit**:

- **Segment-local IDs**: Simple `(index, generation)` for O(1) access within a segment
- **Cross-segment refs**: Explicit `(SegmentId, LocalId)` tuple stored by world-level systems

This enables dynamic merge/split because:
1. Cross-segment references are enumerable (owned by world-level systems)
2. On merge/split, update only those explicit references
3. Segment-local IDs remain stable

## Key Insight: What Actually Crosses Segments?

| System | Cross-Segment? | Reference Type |
|--------|----------------|----------------|
| Power Network | Yes | Network → Factories it powers |
| Drone Network | Yes | Routes between stations |
| Belts/Routers | No | Always segment-local |
| Client Cache | Maybe | Could be per-segment |
| Protocol Messages | Maybe | Could be segment-scoped |

Cross-segment references are **rare and enumerable**. Only world-level orchestration systems need them.

## New Type Design

### Segment-Local IDs (unchanged from current)

```rust
/// Segment-local factory identifier. Stable across merge/split.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct FactoryId {
    index: u32,      // Index into segment's FactoryArrays
    generation: u32, // Stale detection within segment
}

impl FactoryId {
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    pub const fn idx(&self) -> usize {
        self.index as usize
    }

    pub const fn generation(&self) -> u32 {
        self.generation
    }
}
```

Same pattern for `BeltId`, `RouterId`, `StorageId`, `StationId`.

### Segment ID with Generation

```rust
/// Segment identifier with generation for stale segment detection.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct SegmentId {
    index: u16,      // Index/slot for segment
    generation: u16, // Detects deleted/recreated segments
}

impl SegmentId {
    pub const fn new(index: u16, generation: u16) -> Self {
        Self { index, generation }
    }

    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}
```

This allows 65K segment slots with 65K generations per slot before wrap.

### Cross-Segment Reference Types

```rust
/// Reference to a factory in a specific segment. Used by world-level systems.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct FactoryRef {
    pub segment: SegmentId,
    pub local: FactoryId,
}

/// Reference to a station in a specific segment.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct StationRef {
    pub segment: SegmentId,
    pub local: StationId,
}

// etc. for other entity types that need cross-segment refs
```

## Implementation Steps

### Phase 1: Revert Embedded Segment ID Changes

1. Save current commits to backup branch
2. Reset to commit `4aad898` (before segment ID embedding)
3. Entity IDs return to simple `(index, generation)`

### Phase 2: Add SegmentId Generation

1. Update `SegmentId` to include generation field
2. Update `World` to track segment generations:
   ```rust
   struct World {
       segments: HashMap<u16, Arc<Mutex<Segment>>>,  // Key is index only
       segment_generations: Vec<u16>,                 // Generation per slot
       next_segment_index: u16,                       // Monotonic counter
   }
   ```
3. `remove_segment` increments generation for that slot
4. Lookup validates generation matches

### Phase 3: Introduce Cross-Segment Reference Types

1. Add `FactoryRef`, `StationRef`, etc. to `factory-types`
2. These are only used by world-level systems, not segment-internal code

### Phase 4: Update Power Network

1. Change `PowerNetwork` to store `FactoryRef` instead of `FactoryId`:
   ```rust
   struct PowerNetwork {
       factories: Vec<FactoryRef>,  // Was Vec<FactoryId>
       // ...
   }
   ```
2. Update `sync_factory_network` - no iteration needed:
   ```rust
   fn sync_factory_network(&mut self, factory_ref: FactoryRef, network: Option<PowerNetworkId>) {
       if let Some(segment) = self.get_segment(factory_ref.segment) {
           segment.factory_arrays_mut().set_factory_network(factory_ref.local, network);
       }
   }
   ```
3. Update `attach_to_power_node`, `detach_from_power` to take `FactoryRef`

### Phase 5: Update Drone Network

**Already Complete**: `GlobalStationId` already has the `(SegmentId, LocalId)` structure that
`StationRef` would have. The drone network already uses explicit cross-segment references.
No changes needed - renaming would be pure cosmetic churn.

### Phase 6: Update World Mutation APIs

1. `World::create_factory()` returns `FactoryRef`
2. `World::get_factory()` takes `FactoryRef`
3. Segment-internal APIs continue using local IDs

### Phase 7: Update Client/Protocol

1. Protocol messages use `FactoryRef` for cross-segment references
2. Client caches could be per-segment or use `FactoryRef`

## Future: Dynamic Merge/Split

With explicit cross-segment refs, merge/split becomes tractable:

### Split Segment (5 → 5 + 6)

```rust
fn split_segment(&mut self, segment_id: SegmentId, predicate: impl Fn(&Factory) -> bool)
    -> (SegmentId, SegmentId, IdMapping)
{
    // 1. Create new segment 6
    // 2. Move entities matching predicate from 5 to 6
    // 3. Return mapping: old (5, local_idx) → new (5 or 6, new_local_idx)
    // 4. Caller updates PowerNetwork, DroneNetwork refs using mapping
}
```

### Merge Segments (5 + 6 → 5)

```rust
fn merge_segments(&mut self, seg_a: SegmentId, seg_b: SegmentId)
    -> (SegmentId, IdMapping)
{
    // 1. Move all entities from seg_b into seg_a
    // 2. Delete seg_b
    // 3. Return mapping for relocated entities
    // 4. Caller updates cross-segment refs
}
```

The key is that **only world-level systems hold cross-segment refs**, so they're enumerable and updatable.

## Trade-offs

| Aspect | Embedded Segment ID | Explicit Cross-Segment Refs |
|--------|--------------------|-----------------------------|
| Cross-segment lookup | O(1) transparent | O(1) but explicit |
| Merge/split support | Impossible | Tractable |
| API ergonomics | Single ID type | Two types (local vs ref) |
| Segment-local code | Must mask off segment bits | Simple direct index |
| Memory per ID | Same (64 bits) | Local: 64 bits, Ref: 96 bits |

## Files to Modify

| Crate | Files |
|-------|-------|
| factory-types | `src/lib.rs` - Add `SegmentId` generation, add `*Ref` types |
| factory-core | `src/world/orchestrator.rs` - Segment generation tracking |
| factory-core | `src/power/*.rs` - Use `FactoryRef` |
| factory-core | `src/drone/*.rs` - Use `StationRef`, replace `GlobalStationId` |
| factory-core | `src/world/mutation.rs` - Return `*Ref` from creation APIs |
| factory-client | TBD - May need per-segment caches or use `*Ref` |
| factory-protocol | TBD - Wire format for `*Ref` types |

## Testing

1. Existing tests should pass (local IDs unchanged)
2. Add test: `sync_factory_network` uses correct segment via `FactoryRef`
3. Add test: Deleted segment's generation prevents stale ref access
4. Add test: Cross-segment power network operations work correctly
