//! Fluid satisfaction APIs for Segment.
//!
//! Contains methods for getting/setting fluid network satisfaction ratios,
//! fluid delivery tracking, factory fluid queries, and targeted fluid wakes.

use crate::fluid::{FLUID_SCALE, FactoryFluidBufferInfo, FluidBufferArrays};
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
        // Build a fluid_delivered array from our owned networks
        let delivered = self.build_fluid_delivered_array();
        self.fluid_buffers.consumer_level_flushed(id, &delivered)
    }

    /// Returns a mutable reference to the segment's fluid buffer arrays.
    pub fn fluid_buffers_mut(&mut self) -> &mut FluidBufferArrays {
        &mut self.fluid_buffers
    }

    /// Returns accumulated fluid network reports from batch execution.
    ///
    /// Reports are cleared at the start of the next `run()` call, preserving
    /// the Vec's heap allocation across ticks.
    pub fn fluid_reports(&self) -> &[super::FluidReport] {
        &self.fluid_reports
    }

    /// Returns the minimum fluid satisfaction across all fluid inputs for a factory.
    ///
    /// Returns `FLUID_SCALE` (1024) if the factory has no fluid inputs.
    /// Returns 0 if any fluid input has no network assigned.
    pub fn factory_fluid_satisfaction(&self, factory_id: FactoryId) -> u64 {
        let consumer_ids = self.factory_arrays.fluid_consumer_ids(factory_id);
        if consumer_ids.is_empty() {
            return FLUID_SCALE;
        }

        consumer_ids
            .iter()
            .map(|&cid| {
                if let Some(network_id) = self.fluid_buffers.consumer_network_id(cid) {
                    self.fluid_networks
                        .get(&network_id)
                        .map(|n| n.satisfaction())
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
    /// Returns 0 if the network is not owned by this segment.
    pub fn fluid_network_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.satisfaction())
            .unwrap_or(0)
    }

    /// Wakes factories with active fluid wake thresholds on a given network.
    ///
    /// Called when a fluid network's satisfaction increases. Only factories
    /// that previously set a threshold (because they were blocked on fluid
    /// input/output) are woken — others are unaffected.
    pub fn targeted_fluid_wake(&mut self, network_id: FluidNetworkId) {
        let next_tick = self.current_tick + 1;

        // Wake consumer-blocked factories whose threshold is on this network.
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

    /// Builds a fluid_delivered array from owned networks, indexed by FluidNetworkId.
    ///
    /// Used internally for lazy consumer buffer evaluation.
    pub(crate) fn build_fluid_delivered_array(&self) -> Vec<u64> {
        if self.fluid_networks.is_empty() {
            return Vec::new();
        }
        let max_id = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let mut delivered = vec![0u64; max_id + 1];
        for (&nid, network) in &self.fluid_networks {
            delivered[nid.0 as usize] = network.fluid_delivered(self.current_tick);
        }
        delivered
    }

    /// Builds a fluid satisfaction array from owned networks, indexed by FluidNetworkId.
    pub(super) fn build_fluid_satisfaction_array(&self) -> Vec<u64> {
        if self.fluid_networks.is_empty() {
            return Vec::new();
        }
        let max_id = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let mut sats = vec![0u64; max_id + 1];
        for (&nid, network) in &self.fluid_networks {
            sats[nid.0 as usize] = network.satisfaction();
        }
        sats
    }

    /// Builds a pool drain rate array from owned networks, indexed by FluidNetworkId.
    pub(super) fn build_fluid_drain_rate_array(&self) -> Vec<u64> {
        if self.fluid_networks.is_empty() {
            return Vec::new();
        }
        let max_id = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let mut rates = vec![0u64; max_id + 1];
        for (&nid, network) in &self.fluid_networks {
            rates[nid.0 as usize] = network.pool_net_drain_rate();
        }
        rates
    }

    /// Runs the fluid flow phase after factory execution.
    ///
    /// 1. Drains producer buffers into network pools (proportional drain)
    /// 2. Distributes pool surplus to consumer buffers
    ///
    /// This replaces the old World-level `fluid_flow_phase()` and
    /// `distribute_pool_surplus()` methods.
    pub(super) fn run_fluid_post_execution(&mut self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let max_nid = self
            .fluid_networks
            .keys()
            .map(|id| id.0)
            .max()
            .unwrap_or(0) as usize;
        let buf_len = max_nid + 1;

        // === Phase 1: Producer buffer drain → pool deposit ===
        // Reuse scratch buffers (resize + zero instead of allocating)
        self.fluid_drain_totals.resize(buf_len, 0);
        self.fluid_drain_totals.fill(0);
        self.fluid_drain_accepted.resize(buf_len, 0);
        self.fluid_drain_accepted.fill(0);
        self.fluid_drain_remaining.resize(buf_len, 0);
        self.fluid_drain_remaining.fill(0);

        // Step 1: Sum producer levels per network
        self.fluid_buffers
            .sum_producer_levels_by_network(&mut self.fluid_drain_totals);

        // Step 2: Deposit to pools, compute accepted amounts
        for (&nid, network) in &mut self.fluid_networks {
            let idx = nid.0 as usize;
            let total = self.fluid_drain_totals[idx];
            if total == 0 {
                continue;
            }
            let passive_surplus = network.passive_surplus_per_tick();
            let pool_space = network.pool_capacity().saturating_sub(network.pool_level()) as u64;
            let factory_space = pool_space.saturating_sub(passive_surplus);
            let capped_total = total.min(factory_space);
            let overflow = network.deposit(capped_total as factory_types::FluidVolume) as u64;
            self.fluid_drain_accepted[idx] = capped_total - overflow;
            self.fluid_drain_remaining[idx] = total;
        }

        // Step 3: Proportional drain from producer buffers
        {
            let next_tick = self.current_tick + 1;
            let fluid_buffers = &mut self.fluid_buffers;
            let factory_arrays = &mut self.factory_arrays;
            let drain_accepted = &mut self.fluid_drain_accepted;
            let drain_remaining = &mut self.fluid_drain_remaining;
            fluid_buffers.apply_proportional_drain(drain_accepted, drain_remaining, |fid| {
                factory_arrays.wake(fid, next_tick);
            });
        }

        // === Phase 2: Surplus distribution ===
        self.fluid_surplus_per_consumer.resize(buf_len, 0);
        self.fluid_surplus_per_consumer.fill(0);
        self.fluid_surplus_counts.resize(buf_len, 0);
        self.fluid_surplus_counts.fill(0);
        self.fluid_surplus_distributed.resize(buf_len, 0);
        self.fluid_surplus_distributed.fill(0);

        let mut any_surplus = false;

        // Step 1: Identify networks with surplus
        for (&nid, network) in &self.fluid_networks {
            let idx = nid.0 as usize;
            let total_prod = network.total_production() as u64;
            let total_cons = network.online_consumption() as u64;
            if total_prod <= total_cons {
                continue;
            }
            let surplus_mb = total_prod - total_cons;
            let pool_available = network.pool_level() as u64;
            if surplus_mb == 0 || pool_available == 0 {
                continue;
            }
            self.fluid_surplus_per_consumer[idx] = surplus_mb.min(pool_available);
            any_surplus = true;
        }

        if !any_surplus {
            return;
        }

        // Step 2: Count consumers per network
        self.fluid_buffers
            .count_consumers_by_network(&mut self.fluid_surplus_counts);

        // Step 3: Compute per-consumer share
        any_surplus = false;
        for idx in 0..buf_len {
            let total_surplus = self.fluid_surplus_per_consumer[idx];
            if total_surplus == 0 {
                continue;
            }
            let n = self.fluid_surplus_counts[idx];
            if n == 0 {
                self.fluid_surplus_per_consumer[idx] = 0;
                continue;
            }
            let per_consumer = total_surplus / n as u64;
            if per_consumer == 0 {
                self.fluid_surplus_per_consumer[idx] = 0;
                continue;
            }
            self.fluid_surplus_per_consumer[idx] = per_consumer;
            any_surplus = true;
        }

        if !any_surplus {
            return;
        }

        // Step 4: Distribute to consumer buffers
        {
            let next_tick = self.current_tick + 1;
            let fluid_buffers = &mut self.fluid_buffers;
            let factory_arrays = &mut self.factory_arrays;
            let sync_bitmap = &mut self.sync_satisfaction_changed;
            let surplus = &self.fluid_surplus_per_consumer;
            let distributed = &mut self.fluid_surplus_distributed;
            fluid_buffers.distribute_surplus(surplus, distributed, |fid| {
                factory_arrays.wake(fid, next_tick);
                sync_bitmap.set(fid.idx());
            });
        }

        // Step 5: Withdraw distributed amounts from pools
        for (&nid, network) in &mut self.fluid_networks {
            let idx = nid.0 as usize;
            let dist = self.fluid_surplus_distributed[idx];
            if dist > 0 {
                let amount = dist.min(factory_types::FluidVolume::MAX as u64)
                    as factory_types::FluidVolume;
                network.withdraw(amount);
            }
        }
    }

}
