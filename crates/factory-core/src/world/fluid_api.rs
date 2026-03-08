//! Fluid network APIs for the World orchestrator.
//!
//! Fluid network CRUD, attach/detach fluid buffers to networks,
//! passive sources, tank capacity, satisfaction queries, and
//! the deterministic fluid flow phase.

use crate::fluid::{
    FluidAttachResult, FluidDetachResult, FluidFlushResult, FluidNetwork, FluidNetworkError,
    FluidNetworkStats,
};
use crate::utils::soa_lifecycle::TombstonedArrays;
use factory_types::{
    FactoryRef, FluidConsumerId, FluidNetworkId, FluidProducerId, FluidRate, FluidVolume, SegmentId,
};
use std::sync::{Arc, Mutex};
use tracing::trace_span;

use super::World;
use super::orchestrator::InsertError;
use super::segment::Segment;

/// Validates factory liveness and resolves a fluid consumer buffer ID for the
/// given input port index.
fn resolve_fluid_consumer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    input_index: usize,
) -> Result<FluidConsumerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_consumer_ids(factory_local)
        .get(input_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

/// Validates factory liveness and resolves a fluid producer buffer ID for the
/// given output port index.
fn resolve_fluid_producer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    output_index: usize,
) -> Result<FluidProducerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_producer_ids(factory_local)
        .get(output_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

impl World {
    // =========================================================================
    // Fluid Network CRUD
    // =========================================================================

    /// Adds a fluid network with an auto-generated ID.
    ///
    /// The network is created without a fluid type. The type is set lazily
    /// when the first consumer or producer buffer is attached.
    pub fn add_fluid_network(&mut self) -> FluidNetworkId {
        let id = FluidNetworkId(self.next_fluid_network_id);
        self.next_fluid_network_id += 1;
        self.fluid_networks
            .insert(id, Arc::new(std::sync::RwLock::new(FluidNetwork::new())));
        id
    }

    /// Inserts a fluid network with a specific ID (for client sync).
    pub fn insert_fluid_network(
        &mut self,
        id: FluidNetworkId,
        network: FluidNetwork,
    ) -> Result<(), InsertError<FluidNetworkId>> {
        if self.fluid_networks.contains_key(id) {
            return Err(InsertError { id });
        }
        self.next_fluid_network_id = self.next_fluid_network_id.max(id.0 + 1);
        self.fluid_networks
            .insert(id, Arc::new(std::sync::RwLock::new(network)));
        Ok(())
    }

    /// Removes a fluid network.
    ///
    /// Returns `true` if the network existed and was removed.
    pub fn remove_fluid_network(&mut self, id: FluidNetworkId) -> bool {
        self.fluid_networks.remove(id).is_some()
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.fluid_networks.len()
    }

    /// Flushes a fluid network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// Returns an error if the network has online production or consumption
    /// (all consumers/producers must be detached first).
    pub fn flush_fluid_network(
        &mut self,
        id: FluidNetworkId,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        let mut network = network_arc.write().expect("network lock poisoned");
        if network.is_in_use() {
            return Err(FluidNetworkError::NetworkInUse);
        }
        Ok(network.flush())
    }

    // =========================================================================
    // Fluid Queries
    // =========================================================================

    /// Returns the satisfaction ratio for a fluid network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist.
    pub fn fluid_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_networks
            .get(network_id)
            .map(|n| n.read().expect("network lock poisoned").satisfaction())
            .unwrap_or(0)
    }

    /// Returns the pool level and capacity for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_pool_level(
        &self,
        network_id: FluidNetworkId,
    ) -> Option<(FluidVolume, FluidVolume)> {
        let network_arc = self.fluid_networks.get(network_id)?;
        let network = network_arc.read().expect("network lock poisoned");
        Some((network.pool_level(), network.pool_capacity()))
    }

    /// Returns statistics for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_network_stats(&self, network_id: FluidNetworkId) -> Option<FluidNetworkStats> {
        let network_arc = self.fluid_networks.get(network_id)?;
        Some(network_arc.read().expect("network lock poisoned").stats())
    }

    // =========================================================================
    // Passive Sources & Tank Capacity
    // =========================================================================

    /// Adds a passive fluid source to a network.
    pub fn add_passive_fluid_source(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        net.write()
            .expect("network lock poisoned")
            .add_passive_source(rate);
        Ok(())
    }

    /// Removes a passive fluid source from a network.
    pub fn remove_passive_fluid_source(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        net.write()
            .expect("network lock poisoned")
            .remove_passive_source(rate);
        Ok(())
    }

    /// Adds tank capacity to a fluid network.
    pub fn add_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        net.write()
            .expect("network lock poisoned")
            .add_tank_capacity(capacity);
        Ok(())
    }

    /// Removes tank capacity from a fluid network.
    pub fn remove_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        net.write()
            .expect("network lock poisoned")
            .remove_tank_capacity(capacity);
        Ok(())
    }

    /// Adds fluid directly to a network's pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added.
    pub fn add_fluid_to_pool(
        &mut self,
        network_id: FluidNetworkId,
        amount: FluidVolume,
    ) -> Result<FluidVolume, FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        Ok(net
            .write()
            .expect("network lock poisoned")
            .add_fluid(amount))
    }

    // =========================================================================
    // Fluid Network Attach / Detach
    // =========================================================================

    /// Resolves segment + factory liveness, returning a cloned Arc for locking.
    fn fluid_segment(
        &self,
        segment_id: SegmentId,
    ) -> Result<Arc<Mutex<Segment>>, FluidNetworkError> {
        self.segments
            .get(&segment_id)
            .cloned()
            .ok_or(FluidNetworkError::SegmentNotFound)
    }

    /// Attach a factory's fluid input buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, the buffer is
    /// not already attached, and the network's fluid type matches the buffer's.
    /// Syncs the delivery counter to prevent historical backfill.
    /// If the factory is mid-cycle, reports consumption online to the network.
    pub fn attach_fluid_input_to_network(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        network_id: FluidNetworkId,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(network_id)
            .cloned()
            .ok_or(FluidNetworkError::NetworkNotFound)?;

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().consumer_fluid_type(cid);
        {
            let mut network = network_arc.write().expect("network lock poisoned");
            match network.fluid_type() {
                None => network.set_fluid_type(buffer_fluid_type),
                Some(network_type) if network_type != buffer_fluid_type => {
                    return Err(FluidNetworkError::FluidTypeMismatch {
                        buffer_type: buffer_fluid_type,
                        network_type,
                    });
                }
                Some(_) => {} // types match
            }
        }

        // Attach the buffer
        self.collect_fluid_delivered();
        if let Some(existing) = segment.fluid_buffers_mut().attach_consumer(
            cid,
            network_id,
            &self.fluid_scratch_delivered,
        ) {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Sync factory config
        segment.factory_arrays_mut().set_fluid_input_network(
            factory.local,
            input_index,
            Some(network_id),
        );

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_consumption_online(rate);
        }

        Ok(FluidAttachResult {
            network: network_id,
        })
    }

    /// Detach a factory's fluid input buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports consumption offline to the old network.
    pub fn detach_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_consumer(cid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        // Sync factory config
        segment
            .factory_arrays_mut()
            .set_fluid_input_network(factory.local, input_index, None);

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
            && let Some(network_arc) = self.fluid_networks.get(old_network)
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_consumption_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    /// Attach a factory's fluid output buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, and the buffer is
    /// not already attached. Sets the network's fluid type on first attach, or
    /// validates the buffer's type matches the network's existing type.
    /// If the factory is mid-cycle, reports production online to the network.
    pub fn attach_fluid_output_to_network(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        network_id: FluidNetworkId,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().producer_fluid_type(pid);
        {
            let mut network = network_arc.write().expect("network lock poisoned");
            match network.fluid_type() {
                None => network.set_fluid_type(buffer_fluid_type),
                Some(network_type) if network_type != buffer_fluid_type => {
                    return Err(FluidNetworkError::FluidTypeMismatch {
                        buffer_type: buffer_fluid_type,
                        network_type,
                    });
                }
                Some(_) => {} // types match
            }
        }

        // Attach the buffer
        if let Some(existing) = segment.fluid_buffers_mut().attach_producer(pid, network_id) {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Sync factory config
        segment.factory_arrays_mut().set_fluid_output_network(
            factory.local,
            output_index,
            Some(network_id),
        );

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_production_online(rate);
        }

        Ok(FluidAttachResult {
            network: network_id,
        })
    }

    /// Detach a factory's fluid output buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports production offline to the old network.
    pub fn detach_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_producer(pid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        // Sync factory config
        segment
            .factory_arrays_mut()
            .set_fluid_output_network(factory.local, output_index, None);

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
            && let Some(network_arc) = self.fluid_networks.get(old_network)
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_production_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    // =========================================================================
    // Fluid Data Collection
    // =========================================================================

    /// Collects current fluid satisfaction values into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_satisfactions` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_satisfactions`.
    pub(super) fn collect_fluid_satisfactions(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_satisfactions.clear();
            return;
        };
        let len = max_id as usize + 1;
        self.fluid_scratch_satisfactions.resize(len, 0);
        self.fluid_scratch_satisfactions
            .fill(crate::fluid::FLUID_SCALE);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_satisfactions[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .satisfaction();
        }
    }

    /// Collects cumulative fluid delivered values into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_delivered` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_delivered`.
    pub(super) fn collect_fluid_delivered(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_delivered.clear();
            return;
        };
        let current_tick = self.current_tick;
        let len = max_id as usize + 1;
        self.fluid_scratch_delivered.resize(len, 0);
        self.fluid_scratch_delivered.fill(0);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_delivered[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .fluid_delivered(current_tick);
        }
    }

    /// Collects per-network pool net drain rates into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_pool_drain_rates` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_pool_drain_rates`.
    pub(super) fn collect_fluid_pool_drain_rates(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_pool_drain_rates.clear();
            return;
        };
        let len = max_id as usize + 1;
        self.fluid_scratch_pool_drain_rates.resize(len, 0);
        self.fluid_scratch_pool_drain_rates.fill(0);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_pool_drain_rates[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .pool_net_drain_rate();
        }
    }

    // =========================================================================
    // Fluid Wake & Network Updates
    // =========================================================================

    /// Wakes factories with active fluid wake thresholds on a given network
    /// across all segments.
    ///
    /// Only factories that previously declared a fluid deficit (and set a
    /// threshold) will be woken. Replaces the old blanket broadcast.
    pub(super) fn targeted_fluid_wake(&self, network_id: FluidNetworkId) {
        for segment_arc in self.segments.values() {
            segment_arc
                .lock()
                .expect("segment lock poisoned")
                .targeted_fluid_wake(network_id);
        }
    }

    /// Updates all fluid networks for the current tick.
    pub(super) fn update_fluid_networks(&self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let current_tick = self.current_tick;
        if self.is_parallel() && self.fluid_networks.len() >= 2 {
            let jobs: Vec<_> = self
                .fluid_networks
                .values()
                .map(|network_arc| {
                    let network_arc = Arc::clone(network_arc);
                    move || {
                        network_arc
                            .write()
                            .expect("network lock poisoned")
                            .update(current_tick);
                    }
                })
                .collect();
            self.pool.execute_batch(jobs);
        } else {
            for network_arc in self.fluid_networks.values() {
                network_arc
                    .write()
                    .expect("network lock poisoned")
                    .update(current_tick);
            }
        }
    }

    /// Post-run fluid flow phase: drains producer buffers into network pools
    /// and distributes overflow proportionally.
    ///
    /// Three steps, all sequential for determinism:
    /// 1. Accumulate per-network totals from all segments' producer buffers.
    /// 2. Deposit aggregated totals into fluid network pools.
    /// 3. Proportionally deduct accepted amounts from producer buffers,
    ///    firing wake thresholds inline.
    pub(super) fn fluid_flow_phase(&mut self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let _span = trace_span!("fluid_flow_phase").entered();

        let max_nid = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let buf_len = max_nid + 1;

        // Resize and zero scratch buffers
        self.fluid_drain_totals.resize(buf_len, 0);
        self.fluid_drain_totals.fill(0);
        self.fluid_drain_accepted.resize(buf_len, 0);
        self.fluid_drain_accepted.fill(0);
        self.fluid_drain_remaining_total.resize(buf_len, 0);
        self.fluid_drain_remaining_total.fill(0);

        // Step 1: Accumulate per-network totals across all segments.
        for seg_id in &self.segment_ids_cache {
            if let Some(segment_arc) = self.segments.get(seg_id) {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                segment.sum_producer_levels_by_network(&mut self.fluid_drain_totals);
            }
        }

        // Step 2: Deposit aggregated totals to network pools, compute accepted.
        for nid in 0..buf_len {
            let total = self.fluid_drain_totals[nid];
            if total == 0 {
                continue;
            }
            let network_id = FluidNetworkId(nid as u32);
            if let Some(network_arc) = self.fluid_networks.get(network_id) {
                let network = network_arc.read().expect("network lock poisoned");
                // Sum of u16 producer levels fits safely in u32 (FluidVolume).
                let overflow = network.deposit(total as FluidVolume) as u64;
                self.fluid_drain_accepted[nid] = total - overflow;
            }
            // If network doesn't exist, accepted stays 0 — no fluid is drained
            // from producers (fluid stays in buffers, matching old behavior).
            self.fluid_drain_remaining_total[nid] = total;
        }

        // Step 3: Proportional drain across all segments (deterministic order).
        for seg_id in &self.segment_ids_cache {
            if let Some(segment_arc) = self.segments.get(seg_id) {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.apply_proportional_producer_drain(
                    &mut self.fluid_drain_accepted,
                    &mut self.fluid_drain_remaining_total,
                );
            }
        }
    }
}
