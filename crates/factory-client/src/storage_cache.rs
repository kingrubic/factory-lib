//! Storage observation caching for efficient rendering.
//!
//! Mirrors the [`ObservedStorageState`](factory_core::logistics::ObservedStorageState)
//! read surface exposed by `Segment::storage_info` so renderers can read
//! storage slot contents through `RenderView` without holding `&Universe`.
//! Discrete state — no sub-tick interpolation; each entry is a snapshot at
//! its `sync_tick`.
//!
//! Populated via [`SyncFromSegment`] dispatch from
//! [`crate::EntityCache::sync_from_segment`], called by
//! [`crate::ClientServices::sync_storages`] during Phase 2 (`apply_commits`)
//! for every observed storage. Observation gates sync — unobserved storages
//! incur zero memory and zero per-tick cost.

use factory_core::logistics::{ObservedStorageState, Stack, StorageMode};
use factory_core::world::segment::Segment;
use factory_types::{StorageId, Ticks};

use crate::entity_cache::SyncFromSegment;

/// Cached storage state for efficient rendering.
///
/// Wraps the canonical [`ObservedStorageState`] read surface as the entry's
/// payload — every accessor delegates to `self.info`. The `slots` Vec is
/// reused across syncs (the current sync still moves the freshly-allocated
/// Vec from `Segment::storage_info`; an allocation-free `_into` getter is
/// deferred until profiling demands it after dirty tracking lands).
#[derive(Debug, Clone, Default)]
pub struct StorageCacheEntry {
    info: ObservedStorageState,
    sync_tick: Ticks,
}

impl StorageCacheEntry {
    /// Returns the wrapped [`ObservedStorageState`] payload.
    pub fn info(&self) -> &ObservedStorageState {
        &self.info
    }

    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    pub fn capacity(&self) -> u32 {
        self.info.capacity
    }

    pub fn mode(&self) -> StorageMode {
        self.info.mode
    }

    pub fn occupied_count(&self) -> u32 {
        self.info.occupied_count
    }

    pub fn slots(&self) -> &[Option<Stack>] {
        &self.info.slots
    }

    pub fn next_drain(&self) -> Option<u32> {
        self.info.next_drain
    }

    pub fn next_fill(&self) -> Option<u32> {
        self.info.next_fill
    }
}

impl SyncFromSegment for StorageCacheEntry {
    type Id = StorageId;

    fn sync_from_segment(&mut self, id: StorageId, segment: &Segment, tick: Ticks) -> bool {
        let Some(info) = segment.storage_info(id) else {
            return false;
        };
        self.info = info;
        self.sync_tick = tick;
        true
    }
}
