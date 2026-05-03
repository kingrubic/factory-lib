//! Factory item-buffer state caching for efficient rendering and
//! render-overlay prediction.
//!
//! Mirrors the [`FactoryBufferInfo`](factory_core::production::FactoryBufferInfo)
//! read surface exposed by `Segment::factory_buffer_info` so renderers
//! and the planned overlay layer
//! (`.tmp/plan_render_overlay_prediction.md`) can read per-port buffer
//! state through the client cache without holding `&Universe`.
//!
//! Sibling to [`crate::buffer_cache::SegmentBufferCache`] (which holds
//! only the `ConnectionBufferId` → port mapping). This cache holds the
//! full per-port [`BufferSlotInfo`] (item count, filter, capacity,
//! slot_limit_config_id) so consumers can compute predicted overflow
//! for `factory_buffer_push` against cached state alone.
//!
//! Populated via [`SyncFromSegment`] dispatch from
//! [`crate::EntityCache::sync_from_segment`], called by
//! [`crate::ClientServices::apply_dirty_caches`] for every observed
//! factory whose `dirty_factories_bitmap` bit is set. Observation
//! mirrors the factory observation set (see
//! [`ClientServices::observe_factory`] / `set_observed_factories`).

use factory_core::logistics::{BufferSlotInfo, SlotLimitConfigRegistry};
use factory_core::production::FactoryBufferInfo;
use factory_core::utils::TombstonedArrays;
use factory_core::world::segment::Segment;
use factory_types::{FactoryId, Ticks};

use crate::entity_cache::SyncFromSegment;

/// Cached per-port buffer state for a single factory.
///
/// Wraps the canonical [`FactoryBufferInfo`] payload — every accessor
/// delegates to `self.info`. Each sync overwrites `self.info` with a
/// freshly-allocated [`FactoryBufferInfo`] from
/// `Segment::factory_buffer_info`. An allocation-free `observe_into`
/// shape is deferred (matches the rationale on
/// [`crate::storage_cache::StorageCacheEntry`]).
#[derive(Debug, Clone, Default)]
pub struct FactoryBufferStateCacheEntry {
    info: FactoryBufferInfo,
    sync_tick: Ticks,
}

impl FactoryBufferStateCacheEntry {
    /// Returns the wrapped [`FactoryBufferInfo`] payload.
    pub fn info(&self) -> &FactoryBufferInfo {
        &self.info
    }

    /// Tick this entry was last synced.
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    /// Per-port input-buffer slot info, ordered by recipe slot index.
    pub fn inputs(&self) -> &[BufferSlotInfo] {
        &self.info.inputs
    }

    /// Per-port output-buffer slot info, ordered by recipe slot index.
    pub fn outputs(&self) -> &[BufferSlotInfo] {
        &self.info.outputs
    }
}

impl SyncFromSegment for FactoryBufferStateCacheEntry {
    type Id = FactoryId;

    fn sync_from_segment(
        &mut self,
        id: FactoryId,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        if !segment.factory_arrays().is_valid(id) {
            return false;
        }
        let Some(info) = segment.factory_buffer_info(id, slot_limit_registry) else {
            return false;
        };
        self.info = info;
        self.sync_tick = tick;
        true
    }
}
