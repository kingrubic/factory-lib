//! Fluid buffer observation caching for efficient rendering.
//!
//! This module provides [`FluidBufferCacheEntry`] for caching per-factory fluid
//! buffer state with sub-tick interpolation. Consumer buffers interpolate fill
//! levels between ticks based on network satisfaction; producer buffers
//! interpolate drain based on the network's pool drain rate.
//!
//! # Design
//!
//! - **Sync-on-wake**: Only sync when the factory executes or satisfaction changes
//! - **Lazy interpolation**: Fill/drain levels computed on query using [`RenderTick`]
//! - **Satisfaction-scaled fill rate**: Consumers fill at `satisfaction/1024 × vpc/tpc` mB/tick
//! - **Drain-rate interpolation**: Producers drain at `pool_net_drain_rate/1024` mB/tick

use factory_core::fluid::FLUID_SCALE;
use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::utils::TombstonedArrays;
use factory_core::world::segment::Segment;
use factory_types::{CompactFluidVolume, FactoryId, FluidNetworkId, FluidType, Ticks};

use crate::RenderTick;
use crate::entity_cache::SyncFromSegment;

/// Cached consumer buffer slot for interpolation.
#[derive(Debug, Clone)]
struct ConsumerSlot {
    /// Fluid level in mB at sync time.
    level: f32,
    /// Buffer capacity in mB (f32 for interpolation clamping).
    capacity: f32,
    /// Fill rate in mB/tick, pre-scaled by network satisfaction.
    /// Computed as `(satisfaction / 1024) × (vpc / tpc)`.
    fill_rate: f32,
    /// Fluid type for display.
    fluid_type: FluidType,
    /// Integer buffer capacity for UI display.
    capacity_raw: CompactFluidVolume,
    /// Volume consumed per factory cycle (mB).
    volume_per_cycle: CompactFluidVolume,
    /// Fluid network this buffer is connected to, or `None` if detached.
    network_id: Option<FluidNetworkId>,
}

/// Cached producer buffer slot with drain interpolation.
#[derive(Debug, Clone)]
struct ProducerSlot {
    /// Fluid level in mB at sync time.
    level: f32,
    /// Buffer capacity in mB.
    capacity: f32,
    /// Drain rate in mB/tick, derived from network pool net drain rate.
    /// Computed as `pool_net_drain_rate / FLUID_SCALE`. Zero when producers
    /// cannot drain (production >= consumption or detached).
    drain_rate: f32,
    /// Fluid type for display.
    fluid_type: FluidType,
    /// Integer buffer capacity for UI display.
    capacity_raw: CompactFluidVolume,
    /// Volume produced per factory cycle (mB).
    volume_per_cycle: CompactFluidVolume,
    /// Fluid network this buffer is connected to, or `None` if detached.
    network_id: Option<FluidNetworkId>,
}

/// Cached fluid buffer state for a single factory.
///
/// Stores consumer and producer buffer snapshots at sync time. Consumer buffers
/// support sub-tick interpolation scaled by fluid network satisfaction. Producer
/// buffers interpolate drain based on the network's pool drain rate.
#[derive(Debug, Clone, Default)]
pub struct FluidBufferCacheEntry {
    /// Tick when this entry was last synced.
    sync_tick: Ticks,
    /// Per-input-port consumer cache slots.
    consumers: Vec<ConsumerSlot>,
    /// Per-output-port producer cache slots.
    producers: Vec<ProducerSlot>,
}

impl SyncFromSegment for FluidBufferCacheEntry {
    type Id = FactoryId;

    /// Syncs this entry from the authoritative segment state.
    ///
    /// Reads consumer/producer buffer levels, capacities, and network
    /// satisfaction to pre-compute interpolation rates. Returns `false` if
    /// `factory_id` is no longer valid in the segment so the owning
    /// `EntityCache` can prune the entry.
    fn sync_from_segment(
        &mut self,
        factory_id: FactoryId,
        segment: &Segment,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        if !segment.factory_arrays().is_valid(factory_id) {
            return false;
        }

        self.sync_tick = tick;
        let fa = segment.factory_arrays();
        let fb = segment.fluid_buffers();

        // Render freeze while compiled (#222 D9). A compiled segment skips the
        // whole fluid tick — pools, satisfaction, and buffer levels are frozen
        // — so interpolation must stop: force every consumer fill-rate and
        // producer drain-rate to zero. Levels come from the D2-frozen reads
        // (`flushed_consumer_level` clamps to the compile tick; producer SoA
        // levels don't move while compiled), so they are already correct; only
        // the per-tick rates would drift. The compile apply marks fluid-bearing
        // factories dirty (`Segment::compile`) so this re-sync fires once at
        // compile; at decompile the wake loop re-marks the asleep / still-future
        // intermediates, while any past-due-wake intermediate self-heals on its
        // next execution (`sync_entities` re-syncs it) — either way live rates
        // return.
        let compiled = segment.is_compiled();

        // Sync consumers
        let consumer_ids = fa.fluid_consumer_ids(factory_id);
        self.consumers.clear();
        self.consumers.reserve(consumer_ids.len());
        for &cid in consumer_ids {
            let level = segment.flushed_consumer_level(cid) as f32;
            let capacity = fb.consumer_capacity(cid) as f32;
            let vpc = fb.consumer_volume_per_cycle(cid) as f32;
            let tpc = fb.consumer_ticks_per_cycle(cid) as f32;
            let fluid_type = fb.consumer_fluid_type(cid);

            // Compute satisfaction-scaled fill rate
            let network_id = fb.consumer_network_id(cid);
            let satisfaction = network_id
                .map(|nid| segment.fluid_network_satisfaction(nid))
                .unwrap_or(0) as f32;

            let fill_rate = if compiled || tpc == 0.0 {
                0.0
            } else {
                (satisfaction / 1024.0) * (vpc / tpc)
            };

            self.consumers.push(ConsumerSlot {
                level,
                capacity,
                fill_rate,
                fluid_type,
                capacity_raw: fb.consumer_capacity(cid),
                volume_per_cycle: fb.consumer_volume_per_cycle(cid),
                network_id,
            });
        }

        // Sync producers
        let producer_ids = fa.fluid_producer_ids(factory_id);
        let tpc = fa.ticks_per_cycle(factory_id) as f32;
        self.producers.clear();
        self.producers.reserve(producer_ids.len());
        for &pid in producer_ids {
            let level = fb.producer_level(pid) as f32;
            let capacity = fb.producer_capacity(pid) as f32;
            let fluid_type = fb.producer_fluid_type(pid);
            let vpc = fb.producer_volume_per_cycle(pid) as f32;

            // Compute this producer's proportional share of the network drain rate.
            // The network caches total online_production (sum of all producer rates),
            // so we can compute the share as (this_rate / total_rate) without iterating.
            let network_id = fb.producer_network_id(pid);
            let drain_rate = if compiled {
                0.0
            } else {
                network_id
                    .map(|nid| {
                        let net_drain =
                            segment.fluid_network_pool_drain_rate(nid) as f32 / FLUID_SCALE as f32;
                        let total_production = segment
                            .fluid_network(nid)
                            .map(|n| n.online_production() as f32)
                            .unwrap_or(0.0);
                        let this_rate = if tpc > 0.0 { vpc / tpc } else { 0.0 };
                        if total_production > 0.0 {
                            net_drain * (this_rate / total_production)
                        } else {
                            0.0
                        }
                    })
                    .unwrap_or(0.0)
            };

            self.producers.push(ProducerSlot {
                level,
                capacity,
                drain_rate,
                fluid_type,
                capacity_raw: fb.producer_capacity(pid),
                volume_per_cycle: fb.producer_volume_per_cycle(pid),
                network_id,
            });
        }

        true
    }
}

impl FluidBufferCacheEntry {
    /// Returns the sync tick (when this entry was last synced).
    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    /// Returns the number of consumer (input) slots.
    pub fn consumer_count(&self) -> usize {
        self.consumers.len()
    }

    /// Returns the number of producer (output) slots.
    pub fn producer_count(&self) -> usize {
        self.producers.len()
    }

    /// Returns the fluid type for a consumer slot, or `None` if out of range.
    pub fn consumer_fluid_type(&self, slot: usize) -> Option<FluidType> {
        self.consumers.get(slot).map(|s| s.fluid_type)
    }

    /// Returns the fluid type for a producer slot, or `None` if out of range.
    pub fn producer_fluid_type(&self, slot: usize) -> Option<FluidType> {
        self.producers.get(slot).map(|s| s.fluid_type)
    }

    /// Returns the interpolated consumer fill ratio at the given render tick.
    ///
    /// Returns a value in `[0.0, 1.0]` where 1.0 means full. Returns `None`
    /// if the slot index is out of range or capacity is zero.
    pub fn consumer_fill_ratio(&self, slot: usize, render: RenderTick) -> Option<f32> {
        let s = self.consumers.get(slot)?;
        if s.capacity == 0.0 {
            return None;
        }
        let elapsed = render.elapsed_from(self.sync_tick);
        let level = (s.level + elapsed * s.fill_rate).clamp(0.0, s.capacity);
        Some(level / s.capacity)
    }

    /// Returns the interpolated consumer level in mB at the given render tick.
    ///
    /// Returns `None` if the slot index is out of range.
    pub fn consumer_level(&self, slot: usize, render: RenderTick) -> Option<f32> {
        let s = self.consumers.get(slot)?;
        let elapsed = render.elapsed_from(self.sync_tick);
        Some((s.level + elapsed * s.fill_rate).clamp(0.0, s.capacity))
    }

    /// Returns the interpolated producer fill ratio at the given render tick.
    ///
    /// Producer levels decrease between ticks as the network pool drains,
    /// creating space for producer deposits. The drain rate comes from
    /// `pool_net_drain_rate / FLUID_SCALE`.
    ///
    /// Returns a value in `[0.0, 1.0]` where 1.0 means full. Returns `None`
    /// if the slot index is out of range or capacity is zero.
    pub fn producer_fill_ratio(&self, slot: usize, render: RenderTick) -> Option<f32> {
        let s = self.producers.get(slot)?;
        if s.capacity == 0.0 {
            return None;
        }
        let elapsed = render.elapsed_from(self.sync_tick);
        let level = (s.level - elapsed * s.drain_rate).clamp(0.0, s.capacity);
        Some(level / s.capacity)
    }

    /// Returns the interpolated producer level in mB at the given render tick.
    ///
    /// Returns `None` if the slot index is out of range.
    pub fn producer_level(&self, slot: usize, render: RenderTick) -> Option<f32> {
        let s = self.producers.get(slot)?;
        let elapsed = render.elapsed_from(self.sync_tick);
        Some((s.level - elapsed * s.drain_rate).clamp(0.0, s.capacity))
    }

    /// Returns the integer capacity (mB) for a consumer slot.
    pub fn consumer_capacity(&self, slot: usize) -> Option<CompactFluidVolume> {
        self.consumers.get(slot).map(|s| s.capacity_raw)
    }

    /// Returns the volume consumed per factory cycle (mB) for a consumer slot.
    pub fn consumer_volume_per_cycle(&self, slot: usize) -> Option<CompactFluidVolume> {
        self.consumers.get(slot).map(|s| s.volume_per_cycle)
    }

    /// Returns the fluid network ID for a consumer slot.
    pub fn consumer_network_id(&self, slot: usize) -> Option<Option<FluidNetworkId>> {
        self.consumers.get(slot).map(|s| s.network_id)
    }

    /// Returns the integer capacity (mB) for a producer slot.
    pub fn producer_capacity(&self, slot: usize) -> Option<CompactFluidVolume> {
        self.producers.get(slot).map(|s| s.capacity_raw)
    }

    /// Returns the volume produced per factory cycle (mB) for a producer slot.
    pub fn producer_volume_per_cycle(&self, slot: usize) -> Option<CompactFluidVolume> {
        self.producers.get(slot).map(|s| s.volume_per_cycle)
    }

    /// Returns the fluid network ID for a producer slot.
    pub fn producer_network_id(&self, slot: usize) -> Option<Option<FluidNetworkId>> {
        self.producers.get(slot).map(|s| s.network_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx_eq(a: f32, b: f32) -> bool {
        (a - b).abs() < 1e-6
    }

    fn make_entry(
        sync_tick: Ticks,
        consumers: Vec<(f32, f32, f32, FluidType)>,
        producers: Vec<(f32, f32, f32, FluidType)>,
    ) -> FluidBufferCacheEntry {
        FluidBufferCacheEntry {
            sync_tick,
            consumers: consumers
                .into_iter()
                .map(|(level, capacity, fill_rate, fluid_type)| ConsumerSlot {
                    level,
                    capacity,
                    fill_rate,
                    fluid_type,
                    capacity_raw: capacity as CompactFluidVolume,
                    volume_per_cycle: 0,
                    network_id: None,
                })
                .collect(),
            producers: producers
                .into_iter()
                .map(|(level, capacity, drain_rate, fluid_type)| ProducerSlot {
                    level,
                    capacity,
                    drain_rate,
                    fluid_type,
                    capacity_raw: capacity as CompactFluidVolume,
                    volume_per_cycle: 0,
                    network_id: None,
                })
                .collect(),
        }
    }

    #[test]
    fn consumer_fill_ratio_at_sync_tick() {
        // 50 / 100 = 0.5 fill ratio, fill_rate doesn't matter at sync tick
        let entry = make_entry(100, vec![(50.0, 100.0, 2.0, 1)], vec![]);
        let ratio = entry
            .consumer_fill_ratio(0, RenderTick::at_tick(100))
            .unwrap();
        assert!(approx_eq(ratio, 0.5));
    }

    #[test]
    fn consumer_fill_ratio_interpolates_forward() {
        // level=50, capacity=100, fill_rate=2.0 mB/tick
        // At tick 105: level = 50 + 5*2 = 60, ratio = 0.6
        let entry = make_entry(100, vec![(50.0, 100.0, 2.0, 1)], vec![]);
        let ratio = entry
            .consumer_fill_ratio(0, RenderTick::at_tick(105))
            .unwrap();
        assert!(approx_eq(ratio, 0.6));
    }

    #[test]
    fn consumer_fill_ratio_with_fraction() {
        // level=50, capacity=100, fill_rate=2.0
        // At tick 105.5: level = 50 + 5.5*2 = 61, ratio = 0.61
        let entry = make_entry(100, vec![(50.0, 100.0, 2.0, 1)], vec![]);
        let ratio = entry
            .consumer_fill_ratio(0, RenderTick::new(105, 0.5))
            .unwrap();
        assert!(approx_eq(ratio, 0.61));
    }

    #[test]
    fn consumer_fill_ratio_clamps_at_capacity() {
        // level=90, capacity=100, fill_rate=5.0
        // At tick 110: level would be 90 + 10*5 = 140, clamped to 100
        let entry = make_entry(100, vec![(90.0, 100.0, 5.0, 1)], vec![]);
        let ratio = entry
            .consumer_fill_ratio(0, RenderTick::at_tick(110))
            .unwrap();
        assert!(approx_eq(ratio, 1.0));
    }

    #[test]
    fn consumer_fill_ratio_zero_capacity_returns_none() {
        let entry = make_entry(100, vec![(0.0, 0.0, 0.0, 1)], vec![]);
        assert!(
            entry
                .consumer_fill_ratio(0, RenderTick::at_tick(100))
                .is_none()
        );
    }

    #[test]
    fn consumer_fill_ratio_out_of_range_returns_none() {
        let entry = make_entry(100, vec![], vec![]);
        assert!(
            entry
                .consumer_fill_ratio(0, RenderTick::at_tick(100))
                .is_none()
        );
    }

    #[test]
    fn consumer_level_interpolates() {
        // level=20, capacity=100, fill_rate=3.0
        // At tick 104: level = 20 + 4*3 = 32
        let entry = make_entry(100, vec![(20.0, 100.0, 3.0, 1)], vec![]);
        let level = entry.consumer_level(0, RenderTick::at_tick(104)).unwrap();
        assert!(approx_eq(level, 32.0));
    }

    #[test]
    fn consumer_zero_fill_rate_stays_constant() {
        // No satisfaction → fill_rate=0 → level stays at base
        let entry = make_entry(100, vec![(50.0, 100.0, 0.0, 1)], vec![]);
        let level = entry.consumer_level(0, RenderTick::at_tick(200)).unwrap();
        assert!(approx_eq(level, 50.0));
    }

    #[test]
    fn producer_fill_ratio_at_sync_tick() {
        // 75 / 100 = 0.75 fill ratio, drain_rate doesn't matter at sync tick
        let entry = make_entry(100, vec![], vec![(75.0, 100.0, 2.0, 2)]);
        let ratio = entry
            .producer_fill_ratio(0, RenderTick::at_tick(100))
            .unwrap();
        assert!(approx_eq(ratio, 0.75));
    }

    #[test]
    fn producer_fill_ratio_zero_capacity_returns_none() {
        let entry = make_entry(100, vec![], vec![(0.0, 0.0, 0.0, 2)]);
        assert!(
            entry
                .producer_fill_ratio(0, RenderTick::at_tick(100))
                .is_none()
        );
    }

    #[test]
    fn producer_level_at_sync_tick() {
        let entry = make_entry(100, vec![], vec![(42.0, 100.0, 3.0, 2)]);
        let level = entry.producer_level(0, RenderTick::at_tick(100)).unwrap();
        assert!(approx_eq(level, 42.0));
    }

    #[test]
    fn producer_fill_ratio_interpolates_forward() {
        // level=75, capacity=100, drain_rate=5.0 mB/tick
        // At tick 105: level = 75 - 5*5 = 50, ratio = 0.5
        let entry = make_entry(100, vec![], vec![(75.0, 100.0, 5.0, 2)]);
        let ratio = entry
            .producer_fill_ratio(0, RenderTick::at_tick(105))
            .unwrap();
        assert!(approx_eq(ratio, 0.5));
    }

    #[test]
    fn producer_fill_ratio_with_fraction() {
        // level=75, capacity=100, drain_rate=5.0
        // At tick 105.5: level = 75 - 5.5*5 = 47.5, ratio = 0.475
        let entry = make_entry(100, vec![], vec![(75.0, 100.0, 5.0, 2)]);
        let ratio = entry
            .producer_fill_ratio(0, RenderTick::new(105, 0.5))
            .unwrap();
        assert!(approx_eq(ratio, 0.475));
    }

    #[test]
    fn producer_fill_ratio_clamps_at_zero() {
        // level=10, capacity=100, drain_rate=5.0
        // At tick 110: level would be 10 - 10*5 = -40, clamped to 0
        let entry = make_entry(100, vec![], vec![(10.0, 100.0, 5.0, 2)]);
        let ratio = entry
            .producer_fill_ratio(0, RenderTick::at_tick(110))
            .unwrap();
        assert!(approx_eq(ratio, 0.0));
    }

    #[test]
    fn producer_zero_drain_rate_stays_constant() {
        // drain_rate=0 → production >= consumption, level stays put
        let entry = make_entry(100, vec![], vec![(50.0, 100.0, 0.0, 2)]);
        let level = entry.producer_level(0, RenderTick::at_tick(200)).unwrap();
        assert!(approx_eq(level, 50.0));
    }

    #[test]
    fn producer_level_interpolates() {
        // level=80, capacity=100, drain_rate=3.0
        // At tick 104: level = 80 - 4*3 = 68
        let entry = make_entry(100, vec![], vec![(80.0, 100.0, 3.0, 2)]);
        let level = entry.producer_level(0, RenderTick::at_tick(104)).unwrap();
        assert!(approx_eq(level, 68.0));
    }

    #[test]
    fn producer_drain_rate_scaling_example() {
        // pool_net_drain_rate = 2048 (raw), FLUID_SCALE = 1024
        // drain_rate = 2048/1024 = 2.0 mB/tick
        // level=100, capacity=200
        // After 30 ticks: level = 100 - 30*2.0 = 40
        let drain_rate = 2048.0 / 1024.0;
        let entry = make_entry(100, vec![], vec![(100.0, 200.0, drain_rate, 1)]);
        let level = entry.producer_level(0, RenderTick::at_tick(130)).unwrap();
        assert!(approx_eq(level, 40.0));
    }

    #[test]
    fn multiple_slots() {
        let entry = make_entry(
            100,
            vec![
                (50.0, 100.0, 1.0, 1), // water
                (30.0, 200.0, 2.0, 2), // steam
            ],
            vec![(80.0, 100.0, 4.0, 3)],
        );

        // Consumer slot 0: level=50+5=55, ratio=0.55
        assert!(approx_eq(
            entry
                .consumer_fill_ratio(0, RenderTick::at_tick(105))
                .unwrap(),
            0.55
        ));
        // Consumer slot 1: level=30+10=40, ratio=0.2
        assert!(approx_eq(
            entry
                .consumer_fill_ratio(1, RenderTick::at_tick(105))
                .unwrap(),
            0.2
        ));
        // Producer slot 0: level=80-5*4=60, ratio=0.6
        assert!(approx_eq(
            entry
                .producer_fill_ratio(0, RenderTick::at_tick(105))
                .unwrap(),
            0.6
        ));

        // Fluid types
        assert_eq!(entry.consumer_fluid_type(0), Some(1));
        assert_eq!(entry.consumer_fluid_type(1), Some(2));
        assert_eq!(entry.producer_fluid_type(0), Some(3));
    }

    #[test]
    fn default_entry_is_empty() {
        let entry = FluidBufferCacheEntry::default();
        assert_eq!(entry.sync_tick(), 0);
        assert_eq!(entry.consumer_count(), 0);
        assert_eq!(entry.producer_count(), 0);
    }

    #[test]
    fn consumer_metadata_getters() {
        let mut entry = FluidBufferCacheEntry::default();
        entry.consumers.push(ConsumerSlot {
            level: 50.0,
            capacity: 500.0,
            fill_rate: 1.0,
            fluid_type: 1,
            capacity_raw: 500,
            volume_per_cycle: 100,
            network_id: Some(FluidNetworkId(7)),
        });

        assert_eq!(entry.consumer_capacity(0), Some(500));
        assert_eq!(entry.consumer_volume_per_cycle(0), Some(100));
        assert_eq!(entry.consumer_network_id(0), Some(Some(FluidNetworkId(7))));
        // Out of range
        assert_eq!(entry.consumer_capacity(1), None);
    }

    #[test]
    fn producer_metadata_getters() {
        let mut entry = FluidBufferCacheEntry::default();
        entry.producers.push(ProducerSlot {
            level: 30.0,
            capacity: 200.0,
            drain_rate: 0.0,
            fluid_type: 2,
            capacity_raw: 200,
            volume_per_cycle: 50,
            network_id: None,
        });

        assert_eq!(entry.producer_capacity(0), Some(200));
        assert_eq!(entry.producer_volume_per_cycle(0), Some(50));
        assert_eq!(entry.producer_network_id(0), Some(None));
        // Out of range
        assert_eq!(entry.producer_capacity(1), None);
    }

    #[test]
    fn satisfaction_scaling_example() {
        // vpc=100 mB, tpc=60 ticks, satisfaction=512 (50%)
        // fill_rate = (512/1024) * (100/60) = 0.5 * 1.667 = 0.833 mB/tick
        let fill_rate = (512.0 / 1024.0) * (100.0 / 60.0);
        let entry = make_entry(100, vec![(0.0, 1000.0, fill_rate, 1)], vec![]);

        // After 60 ticks: level = 0 + 60 * 0.833 = 50.0
        let level = entry.consumer_level(0, RenderTick::at_tick(160)).unwrap();
        assert!(approx_eq(level, 50.0));
    }
}
