//! Factory buffer ID caching for efficient buffer access.
//!
//! Caches the mapping from [`FactoryBufferPort`] to [`ConnectionBufferId`] for
//! observed factories, avoiding repeated lookups through the segment lock.
//!
//! The cache is populated lazily on first access and invalidated when the factory
//! is mutated (e.g., buffers resized, factory removed).

use std::collections::HashMap;

use factory_core::logistics::buffer::ConnectionBufferId;
use factory_core::utils::TombstonedArrays;
use factory_core::world::segment::Segment;
use factory_types::FactoryId;

/// Cached buffer ID mapping for a single factory.
#[derive(Debug, Clone)]
pub(crate) struct CachedFactoryBufferIds {
    /// Input buffer IDs, ordered by port index.
    pub inputs: Vec<ConnectionBufferId>,
    /// Output buffer IDs, ordered by port index.
    pub outputs: Vec<ConnectionBufferId>,
}

/// Per-segment cache of factory buffer ID mappings.
///
/// Stores the [`ConnectionBufferId`] lists for observed factories, enabling
/// efficient buffer access without looking up the mapping from `FactoryArrays`
/// each time.
#[derive(Debug, Default, Clone)]
pub(crate) struct SegmentBufferCache {
    entries: HashMap<FactoryId, CachedFactoryBufferIds>,
}

impl SegmentBufferCache {
    /// Returns the cached buffer IDs for a factory, or `None` if not cached.
    pub fn get(&self, factory_id: FactoryId) -> Option<&CachedFactoryBufferIds> {
        self.entries.get(&factory_id)
    }

    /// Populates the cache entry for a factory from segment data.
    pub fn populate(&mut self, factory_id: FactoryId, segment: &Segment) {
        let fa = segment.factory_arrays();
        if !fa.is_valid(factory_id) {
            return;
        }
        let inputs = fa.input_buffer_ids(factory_id).to_vec();
        let outputs = fa.output_buffer_ids(factory_id).to_vec();
        self.entries
            .insert(factory_id, CachedFactoryBufferIds { inputs, outputs });
    }

    /// Removes a single factory's cache entry.
    pub fn invalidate(&mut self, factory_id: FactoryId) {
        self.entries.remove(&factory_id);
    }

    /// Clears all cached entries (e.g., after a segment mutation).
    pub fn invalidate_all(&mut self) {
        self.entries.clear();
    }
}
