# Plan: Embed Segment ID in Entity IDs

## Problem Statement

Entity IDs (FactoryId, RouterId, etc.) are currently segment-local, using `index` for array indexing and `generation` for stale detection. This causes issues when looking up entities across segments:

- `sync_factory_network` iterates ALL segments checking `is_valid(factory_id)`
- `is_valid` only checks if `generations[idx] == factory_id.generation`
- Two segments can have factories at the same index with the same generation
- HashMap iteration order is non-deterministic, causing the wrong segment to match

This was worked around in `insert_segment_internal` by setting `network_id` directly before insertion, but `attach_to_power_node()` and `detach_from_power()` still call `sync_factory_network` and remain vulnerable.

## Solution: Pack Segment ID into Entity IDs

Embed segment ID in the upper 16 bits of the `index` field, making entity IDs globally unique by construction.

### Current Structure

```rust
struct FactoryId {
    index: u32,      // Slot index into SoA arrays
    generation: u32, // Generation counter for stale ID detection
}
```

### New Structure

```rust
struct FactoryId {
    /// Upper 16 bits: segment ID, Lower 16 bits: local index
    index: u32,
    generation: u32,
}

impl FactoryId {
    pub const fn new(local_index: u16, segment_id: u16, generation: u32) -> Self {
        Self {
            index: ((segment_id as u32) << 16) | (local_index as u32),
            generation,
        }
    }

    pub const fn segment_id(&self) -> SegmentId {
        SegmentId((self.index >> 16) as usize)
    }

    pub const fn local_idx(&self) -> usize {
        (self.index & 0xFFFF) as usize
    }

    // Deprecated, returns local_idx for compatibility during migration
    #[deprecated(note = "Use local_idx() for segment-local indexing")]
    pub const fn idx(&self) -> usize {
        self.local_idx()
    }
}
```

### Capacity

- **16 bits for segment ID** → 65,536 segments max
- **16 bits for local index** → 65,536 entities per segment max
- **32 bits for generation** → unchanged

This should be sufficient - 65K factories per segment is plenty.

## Implementation Steps

### Phase 1: Update factory-types

1. **Update FactoryId**
   - Change `new()` signature to `new(local_index: u16, segment_id: u16, generation: u32)`
   - Add `segment_id()` method returning `SegmentId`
   - Rename `idx()` to `local_idx()`, keep `idx()` as deprecated alias
   - Update Display impl to show segment ID

2. **Update other entity IDs** (same pattern)
   - `RouterId`
   - `StorageId`
   - `BeltId`
   - `ConnectionBufferId`

3. **Update SegmentId**
   - Change inner type from `usize` to `u16` (or add `as_u16()` method)

### Phase 2: Update factory-core

1. **Update Segment**
   - `set_id()` should update all entity IDs within the segment
   - Or: entities get segment ID at construction time via builder

2. **Update SegmentBuilder**
   - Track segment ID (or use placeholder 0, fix on `set_id`)
   - Pass segment ID when constructing entity IDs

3. **Update FactoryArrays, RouterArrays, etc.**
   - `is_valid()` should check segment ID matches
   - Or: just use `local_idx()` for indexing, segment already known

4. **Fix sync_factory_network**
   ```rust
   fn sync_factory_network(&mut self, factory_id: FactoryId, network: Option<PowerNetworkId>) {
       let segment_id = factory_id.segment_id();
       if let Some(segment_arc) = self.segments.get(&segment_id) {
           let mut seg = segment_arc.lock().unwrap();
           seg.factory_arrays_mut().set_factory_network(factory_id, network);
       }
   }
   ```

5. **Update insert_segment_internal**
   - Remove workaround (setting network_id before insertion)
   - Can now rely on `attach_to_power_node` → `sync_factory_network`

### Phase 3: Update call sites

1. **Search for `FactoryId::new(`** - update all call sites
2. **Search for `.idx()`** - change to `.local_idx()` where appropriate
3. **Update tests** - many construct IDs manually

### Phase 4: Update other crates

1. **factory-client** - uses entity IDs for caching
2. **factory-server** - uses entity IDs in protocol messages
3. **factory-protocol** - wire format (should be compatible if we don't change struct layout)

## Wire Format Compatibility

The struct layout is unchanged (two u32s), so existing serialized data should deserialize correctly. However, the semantic meaning of `index` changes:

- **Old**: `index` = local array index
- **New**: `index` = (segment_id << 16) | local_index

This means old saves are **not compatible** - old IDs would have segment_id=0 for all entities.

Options:
1. Accept incompatibility (saves are already not stable per CLAUDE.md)
2. Add migration: if segment_id=0, infer from context
3. Version the format

Recommend option 1 - breaking changes are acceptable per project policy.

## Testing

1. Existing tests should pass after migration
2. Add test: `sync_factory_network` finds correct segment
3. Add test: `attach_to_power_node` on multi-segment world works correctly
4. Add test: entity ID round-trips through serialization

## Files to Modify

| Crate | Files |
|-------|-------|
| factory-types | `src/lib.rs` (FactoryId, RouterId, StorageId, BeltId, etc.) |
| factory-core | `src/production/factory.rs`, `src/logistics/*.rs`, `src/world/orchestrator.rs`, `src/world/segment.rs`, `src/utils/builders.rs` |
| factory-core | All test files that construct entity IDs |
| factory-client | `src/factory_cache.rs`, `src/belt_cache.rs` |
| factory-server | TBD based on usage |

## Risks

1. **Large refactor** - touches many files
2. **Subtle bugs** - mixing up local_idx vs old idx
3. **Performance** - bit operations are cheap, should be fine

## Alternatives Considered

1. **Separate GlobalFactoryId type** - more type safety but more conversion boilerplate
2. **Change sync_factory_network signature** - doesn't fix the root cause
3. **Store segment ID in SoA arrays** - redundant storage, still need lookup

Packing into existing field is cleanest - same memory footprint, globally unique by construction.
