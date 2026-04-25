//! Active power buffer observation caching for efficient rendering.
//!
//! This module provides [`ActivePowerBufferCacheEntry`] for caching active
//! power buffer state with sub-tick interpolation. Buffers charge based on
//! network satisfaction each tick; the cache interpolates charge levels
//! between ticks for smooth charge bar animations.
//!
//! # Design
//!
//! - **Sync-every-tick**: All attached buffers charge every tick (no execution bitmap)
//! - **Lazy interpolation**: Charge levels computed on query using [`RenderTick`]
//! - **Satisfaction-scaled charge rate**: `fill_rate = capacity * satisfaction / 10240`

use factory_core::world::WorldRef;
use factory_types::{ActivePowerBufferId, CompactEnergy, CompactPower, Ticks};

use crate::RenderTick;
use crate::entity_cache::SyncFromWorldRef;

/// Cached active power buffer state for sub-tick interpolation.
///
/// Stores charge level and satisfaction-scaled fill rate at sync time.
/// Charge is interpolated forward on query, clamped to capacity.
#[derive(Debug, Clone)]
pub struct ActivePowerBufferCacheEntry {
    /// Tick when this entry was last synced.
    sync_tick: Ticks,
    /// Charge level at sync time (Joules, as f32).
    charge: f32,
    /// Maximum capacity (Joules, as f32).
    capacity: f32,
    /// Effective charge rate in J/tick at current satisfaction.
    /// Pre-computed as `capacity * satisfaction / 10240.0`.
    fill_rate: f32,
}

impl Default for ActivePowerBufferCacheEntry {
    fn default() -> Self {
        Self {
            sync_tick: 0,
            charge: 0.0,
            capacity: 0.0,
            fill_rate: 0.0,
        }
    }
}

impl ActivePowerBufferCacheEntry {
    /// Syncs this entry from the authoritative universe state.
    ///
    /// Reads charge, capacity, and network satisfaction to pre-compute
    /// the interpolation fill rate.
    ///
    /// # Arguments
    ///
    /// * `capacity` - Buffer capacity in Joules
    /// * `charge` - Current charge in Joules
    /// * `charge_rate` - Charge rate in J/tick at 100% satisfaction
    /// * `satisfaction` - Network satisfaction ratio (0-1024, where 1024 = 100%)
    /// * `tick` - Current simulation tick
    pub fn sync(
        &mut self,
        capacity: CompactEnergy,
        charge: CompactEnergy,
        charge_rate: CompactPower,
        satisfaction: u64,
        tick: Ticks,
    ) {
        self.sync_tick = tick;
        self.charge = charge as f32;
        self.capacity = capacity as f32;
        // Same formula as fill_active_power_buffers:
        // effective_charge_per_tick = charge_rate * satisfaction / POWER_SCALE
        self.fill_rate = (charge_rate as f64 * satisfaction as f64 / 1024.0) as f32;
    }

    /// Returns the sync tick (when this entry was last synced).
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    /// Returns the buffer capacity in Joules.
    pub fn capacity(&self) -> CompactEnergy {
        self.capacity as CompactEnergy
    }

    /// Returns the interpolated fill ratio at the given render tick.
    ///
    /// Returns a value in `[0.0, 1.0]` where 1.0 means fully charged.
    /// Returns `None` if capacity is zero.
    pub fn fill_ratio(&self, render: RenderTick) -> Option<f32> {
        if self.capacity == 0.0 {
            return None;
        }
        let elapsed = render.elapsed_from(self.sync_tick);
        let level = (self.charge + elapsed * self.fill_rate).clamp(0.0, self.capacity);
        Some(level / self.capacity)
    }

    /// Returns the interpolated charge level in Joules at the given render tick.
    pub fn charge(&self, render: RenderTick) -> f32 {
        let elapsed = render.elapsed_from(self.sync_tick);
        (self.charge + elapsed * self.fill_rate).clamp(0.0, self.capacity)
    }
}

impl SyncFromWorldRef for ActivePowerBufferCacheEntry {
    type Id = ActivePowerBufferId;

    fn sync_from_world_ref(
        &mut self,
        id: ActivePowerBufferId,
        world: &WorldRef<'_>,
        tick: Ticks,
    ) -> bool {
        let Some(info) = world.active_power_buffer_info(id) else {
            return false;
        };
        self.sync(
            info.capacity,
            info.charge,
            info.charge_rate,
            info.satisfaction,
            tick,
        );
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx_eq(a: f32, b: f32) -> bool {
        (a - b).abs() < 1e-4
    }

    fn make_entry(
        sync_tick: Ticks,
        charge: f32,
        capacity: f32,
        fill_rate: f32,
    ) -> ActivePowerBufferCacheEntry {
        ActivePowerBufferCacheEntry {
            sync_tick,
            charge,
            capacity,
            fill_rate,
        }
    }

    #[test]
    fn fill_ratio_at_sync_tick() {
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        let ratio = entry.fill_ratio(RenderTick::at_tick(100)).unwrap();
        assert!(approx_eq(ratio, 0.5));
    }

    #[test]
    fn fill_ratio_interpolates_forward() {
        // charge=500, capacity=1000, fill_rate=10 J/tick
        // At tick 105: charge = 500 + 5*10 = 550, ratio = 0.55
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        let ratio = entry.fill_ratio(RenderTick::at_tick(105)).unwrap();
        assert!(approx_eq(ratio, 0.55));
    }

    #[test]
    fn fill_ratio_with_fraction() {
        // At tick 105.5: charge = 500 + 5.5*10 = 555, ratio = 0.555
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        let ratio = entry.fill_ratio(RenderTick::new(105, 0.5)).unwrap();
        assert!(approx_eq(ratio, 0.555));
    }

    #[test]
    fn fill_ratio_clamps_at_capacity() {
        // charge=900, capacity=1000, fill_rate=50 J/tick
        // At tick 110: charge would be 900 + 10*50 = 1400, clamped to 1000
        let entry = make_entry(100, 900.0, 1000.0, 50.0);
        let ratio = entry.fill_ratio(RenderTick::at_tick(110)).unwrap();
        assert!(approx_eq(ratio, 1.0));
    }

    #[test]
    fn fill_ratio_zero_capacity_returns_none() {
        let entry = make_entry(100, 0.0, 0.0, 0.0);
        assert!(entry.fill_ratio(RenderTick::at_tick(100)).is_none());
    }

    #[test]
    fn charge_at_sync_tick() {
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        let charge = entry.charge(RenderTick::at_tick(100));
        assert!(approx_eq(charge, 500.0));
    }

    #[test]
    fn charge_interpolates_forward() {
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        let charge = entry.charge(RenderTick::at_tick(105));
        assert!(approx_eq(charge, 550.0));
    }

    #[test]
    fn charge_clamps_at_capacity() {
        let entry = make_entry(100, 900.0, 1000.0, 50.0);
        let charge = entry.charge(RenderTick::at_tick(110));
        assert!(approx_eq(charge, 1000.0));
    }

    #[test]
    fn zero_fill_rate_stays_constant() {
        // No satisfaction → fill_rate=0 → charge stays at base
        let entry = make_entry(100, 500.0, 1000.0, 0.0);
        let charge = entry.charge(RenderTick::at_tick(200));
        assert!(approx_eq(charge, 500.0));
    }

    #[test]
    fn sync_computes_fill_rate() {
        let mut entry = ActivePowerBufferCacheEntry::default();
        // capacity=10000, charge_rate=200, satisfaction=1024 (100%)
        // fill_rate = 200 * 1024 / 1024 = 200 J/tick
        entry.sync(10000, 0, 200, 1024, 100);
        assert!(approx_eq(entry.fill_rate, 200.0));
        assert_eq!(entry.sync_tick(), 100);
        assert_eq!(entry.capacity(), 10000);
    }

    #[test]
    fn sync_partial_satisfaction() {
        let mut entry = ActivePowerBufferCacheEntry::default();
        // capacity=10000, charge_rate=200, satisfaction=512 (50%)
        // fill_rate = 200 * 512 / 1024 = 100 J/tick
        entry.sync(10000, 5000, 200, 512, 50);
        assert!(approx_eq(entry.fill_rate, 100.0));
        assert!(approx_eq(entry.charge(RenderTick::at_tick(50)), 5000.0));
    }

    #[test]
    fn default_entry() {
        let entry = ActivePowerBufferCacheEntry::default();
        assert_eq!(entry.sync_tick(), 0);
        assert_eq!(entry.capacity(), 0);
        assert!(approx_eq(entry.charge(RenderTick::at_tick(0)), 0.0));
    }

    #[test]
    fn drain_resync_resets_baseline() {
        let mut entry = ActivePowerBufferCacheEntry::default();
        // Initial: fully charged
        entry.sync(10000, 10000, 200, 1024, 100);
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(100)).unwrap(),
            1.0
        ));

        // After drain: charge drops to 3000
        entry.sync(10000, 3000, 200, 1024, 100);
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(100)).unwrap(),
            0.3
        ));
    }
}
