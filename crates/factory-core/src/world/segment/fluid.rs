//! Fluid satisfaction APIs for Segment.
//!
//! Contains methods for getting/setting fluid network satisfaction ratios,
//! fluid delivery tracking, factory fluid queries, and targeted fluid wakes.

use crate::fluid::{FactoryFluidBufferInfo, FluidBufferArrays};
use crate::utils::WakeableArrays;
use factory_types::{CompactFluidVolume, FactoryId, FluidConsumerId, FluidNetworkId};

use super::Segment;

impl Segment {
    /// Returns a reference to the segment's fluid buffer arrays.
    pub fn fluid_buffers(&self) -> &FluidBufferArrays {
        &self.fluid_buffers
    }

    /// Returns the consumer buffer level after accounting for pending delivery.
    ///
    /// Unlike [`FluidBufferArrays::consumer_level`], which returns the raw SoA
    /// level (stale for idle factories), this computes the level as if
    /// [`FluidBufferArrays::flush_consumers`] had just run — without mutating
    /// any state. Use this for observation/display.
    pub fn flushed_consumer_level(&self, id: FluidConsumerId) -> CompactFluidVolume {
        self.fluid_buffers
            .consumer_level_flushed(id, &self.fluid_delivered)
    }

    /// Returns a mutable reference to the segment's fluid buffer arrays.
    pub fn fluid_buffers_mut(&mut self) -> &mut FluidBufferArrays {
        &mut self.fluid_buffers
    }

    /// Sets the fluid satisfaction ratios for all fluid networks.
    /// Called by World before segment execution.
    pub fn set_fluid_satisfactions(&mut self, satisfactions: &[u64]) {
        self.fluid_satisfactions.clear();
        self.fluid_satisfactions.extend_from_slice(satisfactions);
    }

    /// Sets the cumulative fluid delivered for all fluid networks.
    /// Called by World before segment execution.
    pub fn set_fluid_delivered(&mut self, delivered: &[u64]) {
        self.fluid_delivered.clear();
        self.fluid_delivered.extend_from_slice(delivered);
        self.fluid_delivered_set_by_world = true;
    }

    /// Sets the per-network pool drain rates (in FLUID_SCALE units).
    /// Called by World before segment execution.
    pub fn set_fluid_pool_drain_rates(&mut self, rates: &[u64]) {
        self.fluid_pool_drain_rates.clear();
        self.fluid_pool_drain_rates.extend_from_slice(rates);
    }

    /// Returns accumulated fluid network reports from batch execution.
    ///
    /// Reports are cleared at the start of the next `run()` call, preserving
    /// the Vec's heap allocation across ticks.
    pub fn fluid_reports(&self) -> &[super::FluidReport] {
        &self.fluid_reports
    }

    /// Accumulates per-network producer level totals into the caller's array.
    ///
    /// Delegates to `FluidBufferArrays::sum_producer_levels_by_network`.
    pub(crate) fn sum_producer_levels_by_network(&self, totals: &mut [u64]) {
        self.fluid_buffers.sum_producer_levels_by_network(totals);
    }

    /// Applies proportional producer buffer deductions and inline wake checks.
    ///
    /// Uses disjoint field borrows to access `fluid_buffers` (for deduction)
    /// and `factory_arrays` (for waking) simultaneously without conflict.
    pub(crate) fn apply_proportional_producer_drain(
        &mut self,
        remaining_accepted: &mut [u64],
        remaining_total: &mut [u64],
    ) {
        let next_tick = self.current_tick + 1;
        let fluid_buffers = &mut self.fluid_buffers;
        let factory_arrays = &mut self.factory_arrays;

        fluid_buffers.apply_proportional_drain(remaining_accepted, remaining_total, |fid| {
            factory_arrays.wake(fid, next_tick);
        });
    }

    /// Returns the minimum fluid satisfaction across all fluid inputs for a factory.
    ///
    /// Returns `FLUID_SCALE` (1024) if the factory has no fluid inputs.
    /// Returns 0 if any fluid input has no network assigned.
    pub fn factory_fluid_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::fluid::FLUID_SCALE;

        let consumer_ids = self.factory_arrays.fluid_consumer_ids(factory_id);
        if consumer_ids.is_empty() {
            return FLUID_SCALE;
        }

        consumer_ids
            .iter()
            .map(|&cid| {
                if let Some(network_id) = self.fluid_buffers.consumer_network_id(cid) {
                    self.fluid_satisfactions
                        .get(network_id.0 as usize)
                        .copied()
                        .unwrap_or(0)
                } else {
                    0 // No network = no fluid
                }
            })
            .min()
            .unwrap_or(FLUID_SCALE)
    }

    /// Returns per-buffer fluid information for a factory's fluid inputs and outputs.
    ///
    /// Each slot includes the fluid type, current level, capacity, volume per cycle,
    /// and network connection. Buffer ordering matches recipe slot ordering.
    ///
    /// Returns `None` if the factory doesn't exist.
    pub fn factory_fluid_buffer_info(
        &self,
        factory_id: FactoryId,
    ) -> Option<FactoryFluidBufferInfo> {
        self.factory_arrays
            .fluid_buffer_info(factory_id, &self.fluid_buffers)
    }

    /// Returns the fluid network satisfaction ratio for a given network.
    ///
    /// Returns a value in `0..=1024` where 1024 means 100% satisfied.
    /// Returns 0 if the network ID is out of range.
    pub fn fluid_network_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_satisfactions
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Wakes factories with active fluid wake thresholds on a given network.
    ///
    /// Called by World when a fluid network's satisfaction increases. Only
    /// factories that previously set a threshold (because they were blocked
    /// on fluid input/output) are woken — others are unaffected.
    pub fn targeted_fluid_wake(&mut self, network_id: FluidNetworkId) {
        let next_tick = self.current_tick + 1;

        // Wake consumer-blocked factories whose threshold is on this network.
        // We check threshold *existence* only, not level vs threshold, because
        // consumer levels aren't up-to-date until flush_consumers() runs inside
        // the factory execution path. The threshold here acts as a "subscription"
        // marker — the factory will flush, re-check levels, and re-set thresholds
        // if still starved.
        let mut alive_consumers = Vec::new();
        self.fluid_buffers
            .for_each_alive_consumer(|cid| alive_consumers.push(cid));
        for cid in alive_consumers {
            if self.fluid_buffers.consumer_network_id(cid) == Some(network_id)
                && self.fluid_buffers.consumer_has_wake_threshold(cid)
                && let Some(owner) = self.fluid_buffers.factory_for_consumer(cid)
            {
                self.factory_arrays.wake(owner, next_tick);
            }
        }

        // Wake producer-blocked factories whose threshold is on this network
        let mut alive_producers = Vec::new();
        self.fluid_buffers
            .for_each_alive_producer(|pid| alive_producers.push(pid));
        for pid in alive_producers {
            if self.fluid_buffers.producer_network_id(pid) == Some(network_id)
                && self.fluid_buffers.producer_has_wake_threshold(pid)
                && let Some(owner) = self.fluid_buffers.producer_owner(pid)
            {
                self.factory_arrays.wake(owner, next_tick);
            }
        }
    }

    /// Marks factories with fluid buffers on changed networks in the
    /// `sync_satisfaction_changed` bitmap, so client caches resync fill rates.
    ///
    /// Called by World during Phase 1b when any fluid network's satisfaction
    /// changes (increase or decrease). Unlike [`targeted_fluid_wake`], this
    /// affects all factories on the network, not just those with wake thresholds.
    pub fn collect_fluid_satisfaction_changed(&mut self, networks_changed: &[FluidNetworkId]) {
        // Mark factories with consumer buffers on changed networks
        self.fluid_buffers.for_each_alive_consumer(|cid| {
            if let Some(nid) = self.fluid_buffers.consumer_network_id(cid)
                && networks_changed.contains(&nid)
                && let Some(owner) = self.fluid_buffers.factory_for_consumer(cid)
            {
                self.sync_satisfaction_changed.set(owner.idx());
            }
        });

        // Mark factories with producer buffers on changed networks
        self.fluid_buffers.for_each_alive_producer(|pid| {
            if let Some(nid) = self.fluid_buffers.producer_network_id(pid)
                && networks_changed.contains(&nid)
                && let Some(owner) = self.fluid_buffers.producer_owner(pid)
            {
                self.sync_satisfaction_changed.set(owner.idx());
            }
        });
    }

    /// Counts alive consumers per network into the caller's array.
    pub(crate) fn count_consumers_by_network(&self, counts: &mut [u32]) {
        self.fluid_buffers.count_consumers_by_network(counts);
    }

    /// Distributes per-network surplus to consumer buffers.
    ///
    /// Fires consumer wake thresholds inline and marks factories that
    /// received surplus in the sync_satisfaction_changed bitmap for
    /// client cache resync.
    pub(crate) fn distribute_surplus(&mut self, surplus_per_consumer: &[u64], totals: &mut [u64]) {
        let next_tick = self.current_tick + 1;
        let fluid_buffers = &mut self.fluid_buffers;
        let factory_arrays = &mut self.factory_arrays;
        let sync_bitmap = &mut self.sync_satisfaction_changed;

        fluid_buffers.distribute_surplus(surplus_per_consumer, totals, |fid| {
            factory_arrays.wake(fid, next_tick);
            sync_bitmap.set(fid.idx());
        });
    }
}
