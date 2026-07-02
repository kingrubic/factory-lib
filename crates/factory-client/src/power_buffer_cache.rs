//! Segment power-buffer observation caching for efficient rendering
//! (GH #191 P2a).
//!
//! Provides [`PowerBufferCacheEntry`] for caching **segment** power-buffer
//! state (the consumer-agnostic `PowerBufferArrays` row — a combat
//! battery, a station/depot trip-energy foot) with sub-tick charge
//! interpolation, the segment-tier sibling of
//! [`ActivePowerBufferCacheEntry`](crate::active_power_buffer_cache::ActivePowerBufferCacheEntry)
//! (the world-tier cache, which GH #191 P2b retires with its entity).
//!
//! # Design
//!
//! - **Sync-every-tick**: an attached buffer charges every tick (no
//!   execution bitmap), so every observed entry syncs each tick from
//!   [`crate::ClientServices::sync_power_buffers`].
//! - **Lazy interpolation**: charge levels computed on query using
//!   [`RenderTick`].
//! - **Satisfaction-scaled charge rate**: `fill_rate = charge_rate *
//!   satisfaction / 1024`, from the segment's cached per-network
//!   satisfaction — the same value the wave-head fill scaled by.

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::world::segment::Segment;
use factory_types::{CompactEnergy, CompactPower, PowerBufferId, Ticks};

use crate::RenderTick;
use crate::entity_cache::SyncFromSegment;

/// Cached segment power-buffer state for sub-tick interpolation.
///
/// Stores charge level and satisfaction-scaled fill rate at sync time.
/// Charge is interpolated forward on query, clamped to capacity.
#[derive(Debug, Clone)]
pub struct PowerBufferCacheEntry {
    /// Tick when this entry was last synced.
    sync_tick: Ticks,
    /// Charge level at sync time (Joules, as f32).
    charge: f32,
    /// Maximum capacity (Joules, as f32).
    capacity: f32,
    /// Effective charge rate in J/tick at current satisfaction.
    /// Pre-computed as `charge_rate * satisfaction / 1024.0`.
    fill_rate: f32,
}

impl Default for PowerBufferCacheEntry {
    fn default() -> Self {
        Self {
            sync_tick: 0,
            charge: 0.0,
            capacity: 0.0,
            fill_rate: 0.0,
        }
    }
}

impl PowerBufferCacheEntry {
    /// Syncs this entry from the authoritative segment state.
    ///
    /// # Arguments
    ///
    /// * `capacity` - Buffer capacity in Joules
    /// * `charge` - Current charge in Joules
    /// * `charge_rate` - Charge rate in J/tick at 100% satisfaction
    /// * `satisfaction` - Network satisfaction ratio (0-1024, where 1024 =
    ///   100%); pass 0 for a detached buffer (it never charges)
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
        // Same formula as PowerBufferArrays::fill_power_buffers:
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

impl SyncFromSegment for PowerBufferCacheEntry {
    type Id = PowerBufferId;

    fn sync_from_segment(
        &mut self,
        id: PowerBufferId,
        segment: &Segment,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        let buffers = segment.power_buffer_arrays();
        let (Some(charge), Some(capacity), Some(charge_rate)) = (
            buffers.charge(id),
            buffers.capacity(id),
            buffers.charge_rate(id),
        ) else {
            return false;
        };
        // A detached buffer (`network == NONE`) never charges — fill rate 0.
        let satisfaction = buffers
            .network(id)
            .filter(|n| !n.is_none())
            .map(|n| segment.network_satisfaction(n))
            .unwrap_or(0);
        self.sync(capacity, charge, charge_rate, satisfaction, tick);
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
    ) -> PowerBufferCacheEntry {
        PowerBufferCacheEntry {
            sync_tick,
            charge,
            capacity,
            fill_rate,
        }
    }

    #[test]
    fn fill_ratio_interpolates_and_clamps() {
        // charge=500, capacity=1000, fill_rate=10 J/tick.
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(100)).unwrap(),
            0.5
        ));
        // At tick 105: charge = 500 + 5*10 = 550, ratio = 0.55.
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(105)).unwrap(),
            0.55
        ));
        // Far future clamps at capacity.
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(1000)).unwrap(),
            1.0
        ));
    }

    #[test]
    fn fill_ratio_zero_capacity_returns_none() {
        let entry = make_entry(100, 0.0, 0.0, 0.0);
        assert!(entry.fill_ratio(RenderTick::at_tick(100)).is_none());
    }

    #[test]
    fn charge_interpolates_forward() {
        let entry = make_entry(100, 500.0, 1000.0, 10.0);
        assert!(approx_eq(entry.charge(RenderTick::at_tick(105)), 550.0));
    }

    #[test]
    fn sync_computes_fill_rate_and_drain_resync_resets_baseline() {
        let mut entry = PowerBufferCacheEntry::default();
        // capacity=10000, charge_rate=200, satisfaction=512 (50%)
        // fill_rate = 200 * 512 / 1024 = 100 J/tick.
        entry.sync(10_000, 5_000, 200, 512, 50);
        assert!(approx_eq(entry.fill_rate, 100.0));
        assert_eq!(entry.sync_tick(), 50);
        assert_eq!(entry.capacity(), 10_000);
        // A drain re-sync drops the baseline (no phantom charge).
        entry.sync(10_000, 3_000, 200, 512, 50);
        assert!(approx_eq(
            entry.fill_ratio(RenderTick::at_tick(50)).unwrap(),
            0.3
        ));
    }

    #[test]
    fn detached_buffer_stays_constant() {
        // satisfaction 0 (detached) → fill_rate 0 → charge stays at base.
        let mut entry = PowerBufferCacheEntry::default();
        entry.sync(10_000, 5_000, 200, 0, 100);
        assert!(approx_eq(entry.charge(RenderTick::at_tick(200)), 5_000.0));
    }
}
