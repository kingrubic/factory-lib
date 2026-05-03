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
//! [`crate::ClientServices::sync_storages`] during Phase 2 (`sync_render_caches`)
//! for every observed storage. Observation gates sync — unobserved storages
//! incur zero memory and zero per-tick cost.

use factory_core::logistics::{ObservedStorageState, SlotLimitConfigRegistry, Stack, StorageMode};
use factory_core::world::segment::Segment;
use factory_types::{SlotLimitConfigId, StorageId, Ticks};

use crate::entity_cache::SyncFromSegment;

/// Cached storage state for efficient rendering.
///
/// Wraps the canonical [`ObservedStorageState`] read surface as the entry's
/// payload — every accessor delegates to `self.info`. Each sync overwrites
/// `self.info` with a freshly-allocated [`ObservedStorageState`] from
/// `Segment::storage_info`, so the `slots` Vec is reallocated every sync
/// rather than reused. An allocation-free `observe_into(&mut self.info)`
/// shape is deferred to the dirty-tracking follow-up (see
/// `.tmp/followup-dirty-tracking.md`) — combined with dirty-only sync,
/// the per-tick observed-storage count drops to the dirty set size, so
/// the wasted reallocation only matters for entries that are actually
/// changing.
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

    /// The storage's slot-limit config id at sync time. Resolves
    /// against `Universe::slot_limit_registry()` for per-item-type
    /// stack limits — needed by render-overlay prediction
    /// (planned, see `.tmp/plan_render_overlay_prediction.md`) so
    /// overlay arithmetic for `storage_set_slot` / `move` / `split` /
    /// `push_stacks` can compute overflow without locking the
    /// segment.
    pub fn slot_limit_config_id(&self) -> SlotLimitConfigId {
        self.info.slot_limit_config_id
    }
}

impl SyncFromSegment for StorageCacheEntry {
    type Id = StorageId;

    fn sync_from_segment(
        &mut self,
        id: StorageId,
        segment: &Segment,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        let Some(info) = segment.storage_info(id) else {
            return false;
        };
        self.info = info;
        self.sync_tick = tick;
        true
    }
}
