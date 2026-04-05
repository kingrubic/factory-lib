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
use factory_core::utils::TombstonedArrays;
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
    remaining_at_sync: u16,
    /// Total ticks per production cycle.
    ticks_per_cycle: u16,
    /// Current factory status (producing, waiting for inputs, etc.).
    status: FactoryStatus,
    /// Power satisfaction ratio (0-1024 scale, 1024 = 100%).
    power_satisfaction: u64,
    /// Fluid satisfaction ratio (0-1024 scale, 1024 = 100%).
    /// Minimum satisfaction across all fluid inputs. 1024 if no fluid inputs.
    fluid_satisfaction: u64,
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
            power_satisfaction: 0,
            fluid_satisfaction: 1024, // No fluid inputs = fully satisfied
        }
    }

    /// Syncs this entry from the authoritative segment state.
    ///
    /// Call this when the factory has executed to update cached values.
    /// The `factory_id` parameter should match the ID this entry was created for.
    pub fn sync(&mut self, factory_id: FactoryId, segment: &Segment, tick: Ticks) {
        // Guard against invalid/stale factory IDs (e.g. from observation sets
        // that outlive the factory). Without this, direct SoA indexing panics.
        if !segment.factory_arrays().is_valid(factory_id) {
            return;
        }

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
        self.fluid_satisfaction = segment.factory_fluid_satisfaction(factory_id);
    }

    /// Syncs only satisfaction values (power + fluid) without resetting interpolation state.
    ///
    /// Call this when satisfaction changes but the factory did NOT execute this tick.
    /// Leaves `remaining_at_sync`, `sync_tick`, and `ticks_per_cycle` untouched so
    /// progress interpolation continues smoothly from the last execution sync.
    pub fn sync_satisfaction_only(&mut self, factory_id: FactoryId, segment: &Segment) {
        if !segment.factory_arrays().is_valid(factory_id) {
            return;
        }
        self.power_satisfaction = segment.factory_satisfaction(factory_id);
        self.fluid_satisfaction = segment.factory_fluid_satisfaction(factory_id);
        if let Some(status) = segment.factory_status(factory_id) {
            self.status = status;
        }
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
    /// Progress rate is scaled by power satisfaction (at 50% power, progress advances
    /// at half the rate).
    pub fn progress(&self, render: RenderTick) -> f32 {
        if self.ticks_per_cycle == 0 || self.status == FactoryStatus::NoRecipe {
            return 0.0;
        }

        let elapsed = render.elapsed_from(self.sync_tick);
        // Scale elapsed by the minimum of power and fluid satisfaction (0-1024 each).
        // At partial satisfaction, factories make less progress per wall-clock tick.
        let satisfaction = self.power_satisfaction.min(self.fluid_satisfaction);
        let effective_elapsed = elapsed * (satisfaction as f32 / 1024.0);
        let remaining = (self.remaining_at_sync as f32 - effective_elapsed).max(0.0);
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

    /// Returns the fluid satisfaction ratio (0-1024 scale).
    /// Minimum satisfaction across all fluid inputs. 1024 if no fluid inputs.
    pub fn fluid_satisfaction(&self) -> u64 {
        self.fluid_satisfaction
    }

    /// Returns remaining ticks at the given render tick.
    ///
    /// Unlike `progress()`, this returns the raw remaining tick count
    /// with fractional interpolation applied. Remaining ticks decrease at a rate
    /// scaled by power satisfaction.
    pub fn remaining_ticks(&self, render: RenderTick) -> f32 {
        let elapsed = render.elapsed_from(self.sync_tick);
        // Scale elapsed by the minimum of power and fluid satisfaction.
        let satisfaction = self.power_satisfaction.min(self.fluid_satisfaction);
        let effective_elapsed = elapsed * (satisfaction as f32 / 1024.0);
        (self.remaining_at_sync as f32 - effective_elapsed).max(0.0)
    }

    /// Returns the total ticks per production cycle.
    pub fn ticks_per_cycle(&self) -> u16 {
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
            power_satisfaction: 0,
            fluid_satisfaction: 1024,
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
        entry.power_satisfaction = 1024; // Full power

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
        entry.power_satisfaction = 1024; // Full power

        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(100)), 10.0);
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(105)), 5.0);
        assert_eq!(entry.remaining_ticks(RenderTick::new(105, 0.5)), 4.5);
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(115)), 0.0); // Clamped
    }

    #[test]
    fn progress_scales_with_partial_power() {
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 100;
        entry.ticks_per_cycle = 100;
        entry.power_satisfaction = 512; // 50% power

        // At sync tick: progress = 1 - 100/100 = 0.0
        assert_eq!(entry.progress(RenderTick::at_tick(100)), 0.0);

        // 50 ticks later at 50% power: effective_elapsed = 50 * 0.5 = 25
        // remaining = 100 - 25 = 75, progress = 1 - 75/100 = 0.25
        assert_eq!(entry.progress(RenderTick::at_tick(150)), 0.25);

        // 100 ticks later at 50% power: effective_elapsed = 100 * 0.5 = 50
        // remaining = 100 - 50 = 50, progress = 1 - 50/100 = 0.5
        assert_eq!(entry.progress(RenderTick::at_tick(200)), 0.5);

        // 200 ticks later at 50% power: effective_elapsed = 200 * 0.5 = 100
        // remaining = 100 - 100 = 0, progress = 1.0
        assert_eq!(entry.progress(RenderTick::at_tick(300)), 1.0);

        // Sub-tick interpolation: 50 ticks + 0.5 at 50% power
        // effective_elapsed = 50.5 * 0.5 = 25.25
        // remaining = 100 - 25.25 = 74.75, progress = 1 - 74.75/100 = 0.2525
        assert_eq!(entry.progress(RenderTick::new(150, 0.5)), 0.2525);
    }

    #[test]
    fn remaining_ticks_scales_with_partial_power() {
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 100;
        entry.power_satisfaction = 512; // 50% power

        // At sync tick: remaining = 100
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(100)), 100.0);

        // 50 ticks later at 50% power: effective_elapsed = 25
        // remaining = 100 - 25 = 75
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(150)), 75.0);

        // 100 ticks later at 50% power: effective_elapsed = 50
        // remaining = 100 - 50 = 50
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(200)), 50.0);
    }

    #[test]
    fn full_power_progress_unchanged() {
        // Verify that full power (1024) behavior is unchanged
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 10;
        entry.ticks_per_cycle = 20;
        entry.power_satisfaction = 1024; // 100% power (default)

        // Same assertions as progress_interpolates_correctly
        assert_eq!(entry.progress(RenderTick::at_tick(100)), 0.5);
        assert_eq!(entry.progress(RenderTick::at_tick(105)), 0.75);
        assert_eq!(entry.progress(RenderTick::new(105, 0.5)), 0.775);
        assert_eq!(entry.progress(RenderTick::at_tick(110)), 1.0);
    }

    /// Helper for floating point comparison with tolerance.
    fn approx_eq(a: f32, b: f32) -> bool {
        (a - b).abs() < 1e-6
    }

    #[test]
    fn power_change_mid_cycle_resync() {
        // Simulate: factory starts at 50% power, then gets full power mid-cycle.
        // When power changes, the factory wakes and re-syncs with updated values.
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.ticks_per_cycle = 100;

        // Phase 1: Running at 50% power
        entry.sync_tick = 100;
        entry.remaining_at_sync = 100;
        entry.power_satisfaction = 512; // 50% power

        // At tick 120: 20 wall-clock ticks, 10 effective ticks of progress
        // remaining = 100 - 10 = 90, progress = 10/100 = 0.1
        assert!(approx_eq(entry.progress(RenderTick::at_tick(120)), 0.1));

        // Phase 2: Power restored to 100% at tick 120, factory re-syncs.
        // The simulation would have computed remaining=90 (from 100 - 10 effective).
        entry.sync_tick = 120;
        entry.remaining_at_sync = 90; // Actual remaining after 10 effective ticks
        entry.power_satisfaction = 1024; // Full power now

        // Progress at re-sync point: (100-90)/100 = 0.1
        assert!(approx_eq(entry.progress(RenderTick::at_tick(120)), 0.1));

        // At tick 130: 10 wall-clock ticks at full power = 10 effective ticks
        // remaining = 90 - 10 = 80, progress = 20/100 = 0.2
        assert!(approx_eq(entry.progress(RenderTick::at_tick(130)), 0.2));

        // Sub-tick just after power change: tick 120.5
        // 0.5 effective ticks at full power, remaining = 90 - 0.5 = 89.5
        // progress = (100 - 89.5) / 100 = 0.105
        assert!(approx_eq(entry.progress(RenderTick::new(120, 0.5)), 0.105));
    }

    #[test]
    fn power_drops_mid_cycle_resync() {
        // Opposite scenario: full power drops to 50% mid-cycle
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.ticks_per_cycle = 100;

        // Phase 1: Running at 100% power
        entry.sync_tick = 100;
        entry.remaining_at_sync = 100;
        entry.power_satisfaction = 1024;

        // At tick 120: 20 effective ticks of progress
        // remaining = 100 - 20 = 80, progress = 0.2
        assert!(approx_eq(entry.progress(RenderTick::at_tick(120)), 0.2));

        // Phase 2: Power drops to 50% at tick 120, factory re-syncs
        entry.sync_tick = 120;
        entry.remaining_at_sync = 80;
        entry.power_satisfaction = 512; // 50% power now

        // Progress at re-sync: 0.2
        assert!(approx_eq(entry.progress(RenderTick::at_tick(120)), 0.2));

        // At tick 140: 20 wall-clock ticks at 50% = 10 effective ticks
        // remaining = 80 - 10 = 70, progress = 30/100 = 0.3
        assert!(approx_eq(entry.progress(RenderTick::at_tick(140)), 0.3));

        // Would take 160 more wall-clock ticks to finish (80 remaining / 0.5 rate)
        // Completion at tick 120 + 160 = 280
        assert!(approx_eq(entry.progress(RenderTick::at_tick(280)), 1.0));
    }

    #[test]
    fn satisfaction_only_sync_preserves_interpolation() {
        // Simulate a factory mid-cycle that gets a satisfaction-only sync.
        // The sync should update satisfaction but NOT reset interpolation state.
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.sync_tick = 100;
        entry.remaining_at_sync = 128;
        entry.ticks_per_cycle = 128;
        entry.power_satisfaction = 1024; // Full power
        entry.fluid_satisfaction = 1024; // Full fluid
        entry.status = FactoryStatus::InCycle;

        // At tick 164: 64 ticks elapsed, remaining = 64, progress = 0.5
        assert!(approx_eq(entry.progress(RenderTick::at_tick(164)), 0.5));

        // Now simulate a satisfaction-only update (direct field manipulation,
        // matching the method's behavior without needing a Segment).
        // Only satisfaction fields change — sync_tick/remaining_at_sync stay.
        entry.power_satisfaction = 1024;
        entry.fluid_satisfaction = 512; // Fluid dropped to 50%

        // sync_tick and remaining_at_sync must be unchanged
        assert_eq!(entry.sync_tick(), 100);
        assert_eq!(entry.remaining_ticks(RenderTick::at_tick(100)), 128.0);

        // At tick 164 with 50% fluid: elapsed=64, effective=64*0.5=32
        // remaining = 128 - 32 = 96, progress = 1 - 96/128 = 0.25
        assert!(approx_eq(entry.progress(RenderTick::at_tick(164)), 0.25));
    }

    #[test]
    fn stale_remaining_regression() {
        // Reproduces the oscillation bug: a full sync() on a sleeping factory
        // copies stale remaining_ticks_in_cycle with a fresh sync_tick, causing
        // progress to jump back to ~0%.
        let mut entry = FactoryCacheEntry::new(make_factory_id(0));
        entry.ticks_per_cycle = 128;
        entry.power_satisfaction = 1024;
        entry.fluid_satisfaction = 1024;
        entry.status = FactoryStatus::InCycle;

        // Factory executes at tick 100, starting a 128-tick cycle
        entry.sync_tick = 100;
        entry.remaining_at_sync = 128;

        // At tick 164: 50% progress
        assert!(approx_eq(entry.progress(RenderTick::at_tick(164)), 0.5));

        // BUG scenario: full sync at tick 164 with stale remaining (still 128
        // in SoA because factory didn't execute — it was sleeping).
        let mut buggy_entry = entry.clone();
        buggy_entry.sync_tick = 164;
        buggy_entry.remaining_at_sync = 128; // Stale!
        // Progress jumps back to 0% — this is the bug
        assert!(approx_eq(
            buggy_entry.progress(RenderTick::at_tick(164)),
            0.0
        ));

        // CORRECT behavior: satisfaction-only sync preserves interpolation
        // (entry is still the original, untouched by buggy sync)
        entry.fluid_satisfaction = 512; // Only satisfaction changes
        // Progress at tick 164 with 50% fluid: elapsed=64, eff=32, rem=96
        // progress = 1 - 96/128 = 0.25 (slower due to fluid, but NOT reset to 0%)
        assert!(approx_eq(entry.progress(RenderTick::at_tick(164)), 0.25));
    }
}
