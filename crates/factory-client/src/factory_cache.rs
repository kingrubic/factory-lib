//! Factory observation caching for efficient rendering.
//!
//! This module provides [`FactoryCacheEntry`] for caching factory state with
//! support for sub-tick interpolation. Factory states are synced on wake events
//! and progress is computed lazily with fractional tick support.
//!
//! # Design
//!
//! - **Sync-on-wake**: Only sync when the factory executes, not every tick
//! - **Lazy interpolation**: Progress computed on query using [`RenderTick`]
//! - **No allocation**: All values stored in the entry, no per-query allocation

use factory_core::production::FactoryStatus;
use factory_core::world::segment::Segment;
use factory_types::{FactoryId, Ticks};

use crate::RenderTick;

/// Cached factory state for efficient rendering.
///
/// Stores base values at sync time and computes interpolated progress on query.
/// This enables smooth progress bar animation between simulation ticks.
#[derive(Debug, Clone)]
pub struct FactoryCacheEntry {
    /// Factory ID for correlation.
    factory_id: FactoryId,
    /// Tick when this entry was last synced.
    sync_tick: Ticks,

    // Base values at sync (copied from FactoryArrays)
    /// Remaining ticks in cycle at sync time.
    remaining_at_sync: Ticks,
    /// Total ticks per production cycle.
    ticks_per_cycle: Ticks,
    /// Current factory status (producing, waiting for inputs, etc.).
    status: FactoryStatus,
    /// Power satisfaction ratio (0-1024 scale, 1024 = 100%).
    power_satisfaction: u64,
}

impl FactoryCacheEntry {
    /// Creates a new cache entry for a factory.
    pub fn new(factory_id: FactoryId) -> Self {
        Self {
            factory_id,
            sync_tick: 0,
            remaining_at_sync: 0,
            ticks_per_cycle: 0,
            status: FactoryStatus::Ready,
            power_satisfaction: 1024,
        }
    }

    /// Syncs this entry from the authoritative segment state.
    ///
    /// Call this when the factory is woken (executed) to update cached values.
    /// The `factory_id` parameter should match the ID this entry was created for.
    pub fn sync(&mut self, factory_id: FactoryId, segment: &Segment, tick: Ticks) {
        // Update factory_id in case entry was created via Default
        self.factory_id = factory_id;
        self.sync_tick = tick;
        self.remaining_at_sync = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(factory_id);
        self.ticks_per_cycle = segment.factory_arrays().ticks_per_cycle(factory_id);

        let status_from_segment = segment.factory_status(factory_id);
        self.status = status_from_segment.unwrap_or(FactoryStatus::Ready);

        // Use segment's authoritative power satisfaction logic.
        // - Consumer factories: uses network satisfaction (0 if no network/generators)
        // - Producer factories: always 100% (they produce power, don't consume it)
        // - PowerRole::None: always 100% (no power requirements)
        self.power_satisfaction = segment.factory_satisfaction(factory_id);
    }

    /// Returns the factory ID.
    pub fn factory_id(&self) -> FactoryId {
        self.factory_id
    }

    /// Returns the sync tick (when this entry was last synced).
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    /// Returns interpolated progress at the given render tick.
    ///
    /// Progress is in the range `[0.0, 1.0]` where 1.0 means cycle complete.
    /// Smoothly interpolates between simulation ticks using the fractional component.
    pub fn progress(&self, render: RenderTick) -> f32 {
        if self.ticks_per_cycle == 0 {
            return 0.0;
        }

        let elapsed = render.elapsed_from(self.sync_tick);
        let remaining = (self.remaining_at_sync as f32 - elapsed).max(0.0);
        (1.0 - (remaining / self.ticks_per_cycle as f32)).clamp(0.0, 1.0)
    }

    /// Returns the current factory status.
    pub fn status(&self) -> FactoryStatus {
        self.status
    }

    /// Returns whether the factory is actively producing (in cycle).
    pub fn is_producing(&self) -> bool {
        self.status == FactoryStatus::InCycle
    }

    /// Returns the power satisfaction ratio (0-1024 scale).
    pub fn power_satisfaction(&self) -> u64 {
        self.power_satisfaction
    }

    /// Returns remaining ticks at the given render tick.
    ///
    /// Unlike `progress()`, this returns the raw remaining tick count
    /// with fractional interpolation applied.
    pub fn remaining_ticks(&self, render: RenderTick) -> f32 {
        let elapsed = render.elapsed_from(self.sync_tick);
        (self.remaining_at_sync as f32 - elapsed).max(0.0)
    }

    /// Returns the total ticks per production cycle.
    pub fn ticks_per_cycle(&self) -> Ticks {
        self.ticks_per_cycle
    }
}

impl Default for FactoryCacheEntry {
    fn default() -> Self {
        Self {
            factory_id: FactoryId::new(0, 0),
            sync_tick: 0,
            remaining_at_sync: 0,
            ticks_per_cycle: 0,
            status: FactoryStatus::Ready,
            power_satisfaction: 1024,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_factory_id(idx: u32) -> FactoryId {
        FactoryId::new(idx, 0)
    }

    #[test]
    fn new_entry_has_defaults() {
        let entry = FactoryCacheEntry::new(make_factory_id(5));
        assert_eq!(entry.factory_id().idx(), 5);
        assert_eq!(entry.sync_tick(), 0);
        assert_eq!(entry.progress(RenderTick::at_tick(0)), 0.0);
    }

    #[test]
    fn progress_interpolates_correctly() {
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 10;
        entry.ticks_per_cycle = 20;

        // At sync tick: progress = 1 - 10/20 = 0.5
        assert_eq!(entry.progress(RenderTick::at_tick(100)), 0.5);

        // 5 ticks later: remaining = 10 - 5 = 5, progress = 1 - 5/20 = 0.75
        assert_eq!(entry.progress(RenderTick::at_tick(105)), 0.75);

        // With fraction: 5.5 ticks later, remaining = 4.5, progress = 1 - 4.5/20 = 0.775
        assert_eq!(entry.progress(RenderTick::new(105, 0.5)), 0.775);

        // At completion: remaining = 0, progress = 1.0
        assert_eq!(entry.progress(RenderTick::at_tick(110)), 1.0);

        // Past completion: clamped to 1.0
        assert_eq!(entry.progress(RenderTick::at_tick(120)), 1.0);
    }

    #[test]
    fn progress_handles_zero_cycle() {
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.ticks_per_cycle = 0;

        assert_eq!(entry.progress(RenderTick::at_tick(100)), 0.0);
    }

    #[test]
    fn remaining_ticks_interpolates() {
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 10;

        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(100)), 10.0);
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(105)), 5.0);
        assert_eq!(entry.remaining_ticks(RenderTick::new(105, 0.5)), 4.5);
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(115)), 0.0); // Clamped
    }
}
