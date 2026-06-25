//! Factory item-buffer state caching for efficient rendering and
//! render-overlay prediction.
//!
//! Mirrors the [`FactoryBufferInfo`](factory_core::production::FactoryBufferInfo)
//! read surface exposed by `Segment::factory_buffer_info` so renderers
//! and the planned overlay layer
//! (`docs/claude/overlay.md`) can read per-port buffer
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
use factory_types::{FactoryId, SlotLimitConfigId, Ticks};

use crate::entity_cache::SyncFromSegment;

/// Cached per-port buffer state for a single factory.
///
/// Wraps the canonical [`FactoryBufferInfo`] payload — every accessor
/// delegates to `self.info`. Each sync calls
/// `Segment::factory_buffer_info_into` to refill the existing
/// `inputs`/`outputs` Vecs in place; the backing allocations are
/// reused across syncs, so a dirty-factory hit per tick costs only
/// extending the existing Vec, not two heap allocations + drops.
#[derive(Debug, Clone, Default)]
pub struct FactoryBufferStateCacheEntry {
    info: FactoryBufferInfo,
    /// The factory's single slot-limit config id (every buffer of the
    /// factory shares it — see core `Factory::resize_buffers`). Cached
    /// here so the render-overlay fold can stamp the id onto buffers it
    /// *grows* (a `ResizeFactoryBuffers` / `SetFactoryRecipeWithBuffers`
    /// projection) the way core does — sourcing it from the factory, not
    /// guessing from an existing buffer (which a zero-buffer factory
    /// doesn't have). A guaranteed-registered id, so the fold's
    /// `registry.get` never panics on a grown buffer.
    slot_limit_config_id: SlotLimitConfigId,
    sync_tick: Ticks,
}

impl FactoryBufferStateCacheEntry {
    /// Returns the wrapped [`FactoryBufferInfo`] payload.
    pub fn info(&self) -> &FactoryBufferInfo {
        &self.info
    }

    /// The factory's slot-limit config id (shared by every buffer). The
    /// render-overlay fold stamps this onto buffers it grows.
    pub fn slot_limit_config_id(&self) -> SlotLimitConfigId {
        self.slot_limit_config_id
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
        if !segment.factory_buffer_info_into(id, slot_limit_registry, &mut self.info) {
            return false;
        }
        self.slot_limit_config_id = segment.factory_arrays().slot_limit_config_id(id);
        self.sync_tick = tick;
        true
    }
}
