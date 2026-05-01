//! Router observation caching for efficient rendering.
//!
//! Mirrors the [`RouterInfo`](factory_core::logistics::RouterInfo) read
//! surface exposed by `Segment::router_info` so renderers can read router
//! topology counts through `RenderView` without holding `&Universe`.
//! Discrete state — no sub-tick interpolation; each entry is a snapshot at
//! its `sync_tick`.
//!
//! Populated via [`SyncFromSegment`] dispatch from
//! [`crate::EntityCache::sync_from_segment`], called by
//! [`crate::ClientServices::sync_routers`] during Phase 2 (`sync_render_caches`)
//! for every observed router. Observation gates sync — unobserved routers
//! incur zero memory and zero per-tick cost.

use factory_core::logistics::{RouterInfo, SlotLimitConfigRegistry};
use factory_core::world::segment::Segment;
use factory_types::{RouterId, Ticks};

use crate::entity_cache::SyncFromSegment;

/// Cached router state for efficient rendering.
///
/// Wraps the canonical [`RouterInfo`] read surface as the entry's payload —
/// every accessor delegates to `self.info`. Discrete fields (no `RenderTick`
/// interpolation): connection counts are read from the snapshot taken at
/// `sync_tick`.
#[derive(Debug, Clone, Default)]
pub struct RouterCacheEntry {
    info: RouterInfo,
    sync_tick: Ticks,
}

impl RouterCacheEntry {
    /// Returns the wrapped [`RouterInfo`] payload.
    pub fn info(&self) -> &RouterInfo {
        &self.info
    }

    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    pub fn num_priority_inputs(&self) -> usize {
        self.info.num_priority_inputs
    }

    pub fn num_rr_inputs(&self) -> usize {
        self.info.num_rr_inputs
    }

    pub fn num_priority_outputs(&self) -> usize {
        self.info.num_priority_outputs
    }

    pub fn num_rr_outputs(&self) -> usize {
        self.info.num_rr_outputs
    }
}

impl SyncFromSegment for RouterCacheEntry {
    type Id = RouterId;

    fn sync_from_segment(
        &mut self,
        id: RouterId,
        segment: &Segment,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        let Some(info) = segment.router_info(id) else {
            return false;
        };
        self.info = info;
        self.sync_tick = tick;
        true
    }
}
