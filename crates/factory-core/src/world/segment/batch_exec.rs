//! Batch execution methods for Segment.
//!
//! Contains batched execution of belts, factories, routers, and SCCs
//! for cache-efficient parallel processing.

use crate::execution::{BatchGroup, BatchLayer, BatchStep, SccBlock};
use crate::logistics::{BufferRef, SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::PowerNetwork;
use crate::utils::{PackedBitmap, WakeableArrays};
use crate::world::graph::GraphNode;

use factory_types::{BeltId, FactoryId, PowerRole, RouterId, StorageId, Ticks};

use super::Segment;
use super::endpoints_for_buffer_refs;

/// Immutable context for executing batch steps within a single tick.
pub(super) struct BatchExecutionContext<'a> {
    pub current_tick: Ticks,
    pub scc_blocks: &'a [SccBlock],
    pub networks: &'a [&'a PowerNetwork],
    pub stack_size_config: &'a StackSizeConfig,
    pub slot_limit_registry: &'a SlotLimitConfigRegistry,
    pub due_factory_set: &'a PackedBitmap,
    pub due_belt_set: &'a PackedBitmap,
    pub due_router_set: &'a PackedBitmap,
}

/// Result of processing completed factories through the streaming pipeline.
#[derive(Debug, Default)]
struct CompletedFactoriesResult {
    /// Factories that successfully emitted outputs.
    emitted: Vec<FactoryId>,
    /// Factories that started a new cycle.
    started: Vec<FactoryId>,
    /// Factories blocked on outputs or inputs (need to report offline).
    idle: Vec<FactoryId>,
}

impl CompletedFactoriesResult {
    fn merge(&mut self, other: CompletedFactoriesResult) {
        self.emitted.extend(other.emitted);
        self.started.extend(other.started);
        self.idle.extend(other.idle);
    }
}

impl Segment {
    /// Layer-by-layer batched execution.
    ///
    /// Executes components in topological layers, grouping independent components
    /// within each layer for cache-efficient batch processing.
    ///
    /// Reads `sync_executed_*` bitmaps (populated by `drain_due_into` at tick start)
    /// for O(1) due-set membership checks. No per-tick bitmap allocation.
    pub(super) fn run_batched(
        &mut self,
        networks: &[&PowerNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = tracing::info_span!("run_batched").entered();
        let current_tick = self.current_tick;

        // Cache network power delivered once per tick (reused across all factory batches).
        // Universe path: cache_network_state_from_refs() pre-fills indexed by PowerNetworkId.
        // Direct segment.run() callers skip that, so rebuild from the networks slice.
        if !self.network_power_delivered_set_by_world {
            self.network_power_delivered.clear();
            self.network_power_delivered
                .extend(networks.iter().map(|n| n.power_delivered(current_tick)));
        }
        self.network_power_delivered_set_by_world = false;

        // === Fluid phase: update networks, wake blocked factories, rebuild caches ===
        let _fluid_span = tracing::info_span!("fluid_phase").entered();

        // Update fluid networks (advance pool, recalculate satisfaction if dirty).
        // Track whether any network's rates changed to gate lazy cache rebuild.
        let fluid_rates_changed;
        {
            let _span = tracing::trace_span!("update_fluid_networks").entered();
            let current_tick_for_fluid = self.current_tick;
            let mut rates_changed = false;
            for network in self.fluid_networks.values_mut() {
                network.update(current_tick_for_fluid);
                if network.satisfaction_changed() || network.drain_rate_changed() {
                    rates_changed = true;
                }
            }
            fluid_rates_changed = rates_changed;
        }

        // Wake factories blocked on fluid when conditions improve.
        // Uses scratch buffers to avoid per-tick Vec allocations.
        {
            let _span = tracing::trace_span!("fluid_wake_scan").entered();
            self.fluid_networks_scratch.clear();
            self.fluid_networks_scratch2.clear();
            for (nid, network) in &self.fluid_networks {
                if network.satisfaction_increased() || network.drain_rate_became_positive() {
                    self.fluid_networks_scratch.push(nid);
                }
                if network.satisfaction_changed() {
                    self.fluid_networks_scratch2.push(nid);
                }
            }
            // Wake factories blocked on fluid using per-network membership lists.
            if !self.fluid_networks_scratch.is_empty() {
                let scratch = std::mem::take(&mut self.fluid_networks_scratch);
                let next_tick = self.current_tick + 1;
                let fluid_networks = &self.fluid_networks;
                let fluid_buffers = &self.fluid_buffers;
                let factory_arrays = &mut self.factory_arrays;
                let cache_tracking = &mut self.cache_tracking;

                for &nid in &scratch {
                    if let Some(network) = fluid_networks.get(nid) {
                        for &cid in network.consumers() {
                            if fluid_buffers.consumer_has_wake_threshold(cid)
                                && let Some(owner) = fluid_buffers.factory_for_consumer(cid)
                            {
                                factory_arrays.wake(owner, next_tick, Some(cache_tracking));
                            }
                        }
                        for &pid in network.producers() {
                            if fluid_buffers.producer_has_wake_threshold(pid)
                                && let Some(owner) = fluid_buffers.producer_owner(pid)
                            {
                                factory_arrays.wake(owner, next_tick, Some(cache_tracking));
                            }
                        }
                    }
                }

                self.fluid_networks_scratch = scratch;
            }

            // Mark factories on networks with changed satisfaction.
            if !self.fluid_networks_scratch2.is_empty() {
                let scratch2 = std::mem::take(&mut self.fluid_networks_scratch2);
                let fluid_networks = &self.fluid_networks;
                let fluid_buffers = &self.fluid_buffers;
                let satisfaction_changed = &mut self.sync_satisfaction_changed;

                for &nid in &scratch2 {
                    if let Some(network) = fluid_networks.get(nid) {
                        for &cid in network.consumers() {
                            if let Some(owner) = fluid_buffers.factory_for_consumer(cid) {
                                satisfaction_changed.set(owner.idx());
                            }
                        }
                        for &pid in network.producers() {
                            if let Some(owner) = fluid_buffers.producer_owner(pid) {
                                satisfaction_changed.set(owner.idx());
                            }
                        }
                    }
                }

                self.fluid_networks_scratch2 = scratch2;
            }
        }

        // Rebuild fluid caches from owned networks (in-place, no allocation).
        // Satisfaction and drain rate arrays are only rebuilt when rates changed.
        self.rebuild_fluid_caches(fluid_rates_changed);
        drop(_fluid_span);

        // Increment tick counter for metrics
        self.batch_metrics.ticks_executed += 1;

        // Take schedule and sync bitmaps out of self to iterate by reference
        // without cloning. This avoids cloning BatchLayer per layer per tick, and
        // lets us pass bitmap refs to BatchExecutionContext alongside &mut self.
        // Bitmaps are populated at tick start (drain_due_into) and only read here.
        let schedule = std::mem::take(&mut self.batch_schedule);
        let due_factory_set = std::mem::take(&mut self.sync_executed_factories);
        let due_belt_set = std::mem::take(&mut self.sync_executed_belts);
        let due_router_set = std::mem::take(&mut self.sync_executed_routers);

        let ctx = BatchExecutionContext {
            current_tick,
            scc_blocks: &schedule.scc_blocks,
            networks,
            stack_size_config,
            slot_limit_registry,
            due_factory_set: &due_factory_set,
            due_belt_set: &due_belt_set,
            due_router_set: &due_router_set,
        };

        {
            let _span = tracing::info_span!("execute_layers").entered();
            for (layer_idx, layer) in schedule.layers.iter().enumerate() {
                let _layer_span = tracing::trace_span!("execute_layer", layer_idx).entered();
                for step in &layer.steps {
                    self.execute_batch_step(step, layer, &ctx);
                }
            }
        }

        // Apply fluid reports to segment-local networks.
        // Reports are generated during factory execution (online/offline transitions)
        // and must be applied to update network production/consumption rates.
        {
            let _span = tracing::trace_span!("apply_fluid_reports").entered();
            for report in &self.fluid_reports {
                if let Some(network) = self.fluid_networks.get_mut(report.network_id) {
                    match report.kind {
                        super::FluidReportKind::ConsumptionOnline => {
                            network.report_consumption_online(report.rate);
                        }
                        super::FluidReportKind::ConsumptionOffline => {
                            network.report_consumption_offline(report.rate);
                        }
                        super::FluidReportKind::ProductionOnline => {
                            network.report_production_online(report.rate);
                        }
                        super::FluidReportKind::ProductionOffline => {
                            network.report_production_offline(report.rate);
                        }
                    }
                }
            }
        }

        // Run fluid flow phase: drain producer buffers → pool, distribute surplus
        self.run_fluid_post_execution();

        // Put schedule and bitmaps back (preserves heap allocations for next tick)
        self.batch_schedule = schedule;
        self.sync_executed_factories = due_factory_set;
        self.sync_executed_belts = due_belt_set;
        self.sync_executed_routers = due_router_set;
    }

    /// Execute a single batch step.
    pub(super) fn execute_batch_step(
        &mut self,
        step: &BatchStep,
        layer: &BatchLayer,
        ctx: &BatchExecutionContext<'_>,
    ) {
        let _span = tracing::trace_span!("execute_batch_step").entered();
        match *step {
            BatchStep::BeltBatch(idx) => {
                if let Some(batch) = layer.belt_batches.get(idx) {
                    self.execute_belt_batch(
                        batch,
                        ctx.current_tick,
                        ctx.stack_size_config,
                        ctx.slot_limit_registry,
                        ctx.due_belt_set,
                    );
                }
            }
            BatchStep::FactoryBatch(idx) => {
                if let Some(batch) = layer.factory_batches.get(idx) {
                    self.execute_factory_batch(
                        batch,
                        ctx.current_tick,
                        ctx.networks,
                        ctx.slot_limit_registry,
                        ctx.due_factory_set,
                    );
                }
            }
            BatchStep::RouterBatch(idx) => {
                if let Some(batch) = layer.router_batches.get(idx) {
                    self.execute_router_batch(batch, ctx.current_tick, ctx.due_router_set);
                }
            }
            BatchStep::Storage(sid) => self.execute_storage(sid, ctx.current_tick),
            BatchStep::Port(slot_bank_id, slot_id) => {
                self.execute_port_slot(
                    slot_bank_id,
                    slot_id,
                    ctx.current_tick,
                    ctx.slot_limit_registry,
                );
            }
            BatchStep::Scalar(step) => self.run_step_scalar(
                step,
                ctx.current_tick,
                ctx.networks,
                ctx.stack_size_config,
                ctx.slot_limit_registry,
                ctx.due_factory_set,
                ctx.due_belt_set,
                ctx.due_router_set,
            ),
            BatchStep::SccBlock(idx) => {
                if let Some(block) = ctx.scc_blocks.get(idx) {
                    self.execute_scc_block(block, ctx);
                }
            }
        }
    }

    /// Execute an SCC block (cycle in dependency graph).
    pub(super) fn execute_scc_block(&mut self, block: &SccBlock, ctx: &BatchExecutionContext<'_>) {
        let _span = tracing::trace_span!("execute_scc_block").entered();
        for step in &block.steps {
            match *step {
                BatchStep::BeltBatch(idx) => {
                    if let Some(batch) = block.belt_batches.get(idx) {
                        self.execute_belt_batch(
                            batch,
                            ctx.current_tick,
                            ctx.stack_size_config,
                            ctx.slot_limit_registry,
                            ctx.due_belt_set,
                        );
                    }
                }
                BatchStep::FactoryBatch(idx) => {
                    if let Some(batch) = block.factory_batches.get(idx) {
                        self.execute_factory_batch(
                            batch,
                            ctx.current_tick,
                            ctx.networks,
                            ctx.slot_limit_registry,
                            ctx.due_factory_set,
                        );
                    }
                }
                BatchStep::RouterBatch(idx) => {
                    if let Some(batch) = block.router_batches.get(idx) {
                        self.execute_router_batch(batch, ctx.current_tick, ctx.due_router_set);
                    }
                }
                BatchStep::Storage(sid) => self.execute_storage(sid, ctx.current_tick),
                BatchStep::Port(slot_bank_id, slot_id) => {
                    self.execute_port_slot(
                        slot_bank_id,
                        slot_id,
                        ctx.current_tick,
                        ctx.slot_limit_registry,
                    );
                }
                BatchStep::Scalar(step) => {
                    self.batch_metrics.scc_components_total += 1;
                    self.batch_metrics.scc_components_scalar += 1;
                    self.run_step_scalar(
                        step,
                        ctx.current_tick,
                        ctx.networks,
                        ctx.stack_size_config,
                        ctx.slot_limit_registry,
                        ctx.due_factory_set,
                        ctx.due_belt_set,
                        ctx.due_router_set,
                    );
                }
                BatchStep::SccBlock(_) => {} // Nested SCC blocks are not expected
            }
            // No inter-step flushing needed - work set is fixed at tick start
        }
    }

    /// Execute a belt batch with runtime classification.
    pub(super) fn execute_belt_batch(
        &mut self,
        batch: &BatchGroup<BeltId>,
        current_tick: Ticks,
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
        due_belt_set: &PackedBitmap,
    ) {
        let _span = tracing::trace_span!("execute_belt_batch").entered();
        // Filter to only due belts (from drain_due_belts at tick start)
        let filter_due_span = tracing::trace_span!("filter_due_belts").entered();
        let due_belts: Vec<BeltId> = batch
            .ids
            .iter()
            .copied()
            .filter(|bid| due_belt_set.get(bid.idx()))
            .collect();
        filter_due_span.exit();

        if due_belts.is_empty() {
            return;
        }

        // === Phase 1: Classify using BeltSleepArrays::classify_batch() ===
        let classify_belts_span = tracing::trace_span!("classify_belts").entered();
        let input_cache = &self.belt_has_input_cache;
        let output_cache = &self.belt_has_output_cache;
        self.belt_sleep_arrays.classify_batch(
            &due_belts,
            &self.belts,
            |bid| input_cache.get(bid.idx()),
            |bid| output_cache.get(bid.idx()),
            |_bid| true, // For now, all are batchable (conflict detection done at schedule build)
            &mut self.belt_classification,
        );
        classify_belts_span.exit();

        // Record metrics (access belt_classification directly to avoid borrow conflicts)
        self.batch_metrics.belts_empty += (self.belt_classification.empty_no_input.len()
            + self.belt_classification.empty_with_input.len())
            as u64;
        self.batch_metrics.belts_can_advance += self.belt_classification.can_advance.len() as u64;
        self.batch_metrics.belts_endpoint_run +=
            self.belt_classification.needs_endpoint_run.len() as u64;
        self.batch_metrics.belts_needs_output += self.belt_classification.needs_output.len() as u64;
        self.batch_metrics.belts_stalled += self.belt_classification.stalled.len() as u64;
        self.batch_metrics.scalar_fallbacks += self.belt_classification.scalar.len() as u64;

        // Track belt can_advance batch size (for SIMD viability analysis)
        let can_advance_len = self.belt_classification.can_advance.len();
        if can_advance_len > 0 {
            self.batch_metrics.belts_can_advance_batch_size_sum += can_advance_len as u64;
            self.batch_metrics.belts_can_advance_batch_invocations += 1;
            self.batch_metrics.belts_can_advance_max_batch = self
                .batch_metrics
                .belts_can_advance_max_batch
                .max(can_advance_len as u64);
        }

        let batch_size = self.belt_classification.can_advance.len()
            + self.belt_classification.needs_endpoint_run.len()
            + self.belt_classification.needs_output.len()
            + self.belt_classification.empty_with_input.len();
        if batch_size > 0 {
            self.batch_metrics.batches_executed += 1;
            self.batch_metrics.total_batch_size += batch_size as u64;
            self.batch_metrics.max_batch_size = self.batch_metrics.max_batch_size.max(batch_size);
            if batch_size == 1 {
                self.batch_metrics.single_element_batches += 1;
            }
        }
        self.batch_metrics.components_executed += due_belts.len() as u64;

        // === Phase 2: Execute by classification ===
        // Take ownership of classification vectors (swap with empty) to avoid
        // borrow conflicts when calling &mut self methods during execution.
        let classified = std::mem::take(&mut self.belt_classification);

        // 1. Empty belts with no input → batch set sleeping
        self.belt_sleep_arrays
            .set_sleeping_batch(&classified.empty_no_input, current_tick);

        // 2. Stalled belts → batch set sleeping
        self.belt_sleep_arrays
            .set_sleeping_batch(&classified.stalled, current_tick);

        // 3. Belts that can advance internally → batch advance
        let advance_results = self.execute_can_advance_batch(&classified.can_advance, current_tick);
        self.belt_sleep_arrays
            .apply_advance_results(&advance_results, current_tick);

        // Wake downstream components from advance results (for next tick).
        // Disjoint borrows on factory_arrays/router_arrays let us walk
        // belt_io_topology_cache and wake nodes inline without allocating
        // an intermediate Vec.
        let next_tick = current_tick + 1;
        let factory_arrays = &mut self.factory_arrays;
        let router_arrays = &mut self.router_arrays;
        let cache_tracking = &mut self.cache_tracking;
        let topology_cache = &self.belt_io_topology_cache;
        let mut wake_events = 0u64;
        for (bid, result) in &advance_results {
            let cache = topology_cache.get(bid.idx()).copied().unwrap_or_default();
            if result.item_newly_at_front
                && let Some(node) = cache.wake_on_front_item
            {
                Self::wake_graph_node_disjoint(
                    factory_arrays,
                    router_arrays,
                    cache_tracking,
                    node,
                    next_tick,
                );
                wake_events += 1;
            }
            if result.space_newly_at_back
                && let Some(node) = cache.wake_on_back_space
            {
                Self::wake_graph_node_disjoint(
                    factory_arrays,
                    router_arrays,
                    cache_tracking,
                    node,
                    next_tick,
                );
                wake_events += 1;
            }
        }
        self.batch_metrics.wake_events_emitted += wake_events;

        // 4-7. Execute belts needing I/O using batched approach
        // Collect all belt IDs that need endpoint runs into a single batch
        let mut io_belts: Vec<BeltId> = Vec::with_capacity(
            classified.empty_with_input.len()
                + classified.needs_endpoint_run.len()
                + classified.needs_output.len()
                + classified.scalar.len(),
        );
        io_belts.extend(&classified.empty_with_input);
        io_belts.extend(&classified.needs_endpoint_run);
        io_belts.extend(&classified.needs_output);
        io_belts.extend(&classified.scalar);

        // Move classification back for reuse next tick (preserves heap capacity)
        self.belt_classification = classified;

        if !io_belts.is_empty() {
            self.execute_belt_io_batch(
                &io_belts,
                current_tick,
                stack_size_config,
                slot_limit_registry,
            );
        }
    }

    /// Execute a batch of belts that need I/O (endpoint interactions).
    ///
    /// This is optimized for batch execution by:
    /// 1. Using topology-time cached endpoint/wake metadata (no per-tick edge traversal)
    /// 2. Running belt I/O in a tight loop with a single tracing span
    /// 3. Collapsing wake-state updates and wake-target extraction into one pass
    /// 4. Applying wake propagation in a final compact pass
    pub(super) fn execute_belt_io_batch(
        &mut self,
        belt_ids: &[BeltId],
        current_tick: Ticks,
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = tracing::trace_span!("execute_belt_io_batch", count = belt_ids.len()).entered();

        // Phase 1: Run I/O for each belt, collecting results
        // This is the unavoidably scalar part - each belt has different endpoints.
        // Endpoint metadata is read from topology-time cache.
        self.belt_io_results.clear();
        self.belt_io_results.reserve(belt_ids.len());
        {
            let _io_span = tracing::trace_span!("belt_io_loop", count = belt_ids.len()).entered();
            let trace_summary_enabled = tracing::enabled!(tracing::Level::TRACE);
            let mut belts_with_endpoints = 0u32;
            let mut belts_disconnected = 0u32;

            for &belt_id in belt_ids {
                let cache = self
                    .belt_io_topology_cache
                    .get(belt_id.idx())
                    .copied()
                    .unwrap_or_default();
                let from_buf = cache.from_buffer;
                let to_buf = cache.to_buffer;

                if trace_summary_enabled {
                    if from_buf.is_some() || to_buf.is_some() {
                        belts_with_endpoints += 1;
                    } else {
                        belts_disconnected += 1;
                    }
                }

                // Mark storages-as-belt-endpoints dirty before borrowing
                // `self.storages` for the endpoint resolve. The bitmap field
                // is disjoint from `connection_buffers` / `storages`, so the
                // borrow scope is sequential. Belt step may add/remove items
                // here without crossing transition flags, so we cannot rely
                // on `wake_storage_neighbors` to pick this up.
                if let Some(crate::logistics::BufferRef::Storage(sid)) = from_buf {
                    self.mark_storage_dirty(sid);
                }
                if let Some(crate::logistics::BufferRef::Storage(sid)) = to_buf {
                    self.mark_storage_dirty(sid);
                }

                let endpoints = endpoints_for_buffer_refs(
                    from_buf,
                    to_buf,
                    &mut self.connection_buffers,
                    self.storages.items_mut(),
                    stack_size_config,
                    slot_limit_registry,
                );

                let last_computed_tick = self.belt_sleep_arrays.last_computed_tick(belt_id);
                let belt = match self.belts.get_mut(belt_id.idx()) {
                    Some(b) => b,
                    None => continue,
                };

                let mut result = belt.run_lazy(endpoints, current_tick, last_computed_tick);

                // Check output buffer wake threshold (buffer still in cache from belt pull).
                // endpoints was consumed by run_lazy, releasing connection_buffers borrow.
                if result.back_consumed
                    && let Some(BufferRef::Buffer(buf_id)) = from_buf
                {
                    result.back_threshold_crossed = self
                        .connection_buffers
                        .check_and_clear_output_wake_threshold(buf_id);
                }

                // Check input buffer wake threshold (buffer still in cache from belt push).
                if result.transferred
                    && let Some(BufferRef::Buffer(buf_id)) = to_buf
                {
                    match self
                        .connection_buffers
                        .check_and_clear_input_wake_threshold(buf_id)
                    {
                        Some(true) => {
                            result.front_has_threshold = true;
                            result.front_threshold_crossed = true;
                        }
                        Some(false) => {
                            result.front_has_threshold = true;
                        }
                        None => {}
                    }
                }

                self.belt_io_results.push((belt_id, result));
            }

            if trace_summary_enabled {
                tracing::trace!(
                    belts_with_endpoints,
                    belts_disconnected,
                    "belt_io_loop summary"
                );
            }
        }

        // Take ownership of results for wake/state phases (avoids borrow conflicts with &mut self)
        let results = std::mem::take(&mut self.belt_io_results);

        let next_tick = current_tick + 1;
        let mut wake_targets: Vec<GraphNode> = Vec::with_capacity(results.len() * 3);

        // Phase 2: Collapse wake scheduling, mark_computed, and wake-target extraction
        {
            let _batch_span = tracing::trace_span!("batch_wake_update").entered();
            for &(belt_id, ref result) in &results {
                self.belt_sleep_arrays.reschedule_after_execution(
                    belt_id,
                    result.wake_at_tick,
                    current_tick,
                );

                // Wake target extraction from topology cache (already filters Port).
                let cache = self
                    .belt_io_topology_cache
                    .get(belt_id.idx())
                    .copied()
                    .unwrap_or_default();
                // Transfer wake: suppress when input threshold is active
                if result.transferred
                    && !result.front_has_threshold
                    && let Some(node) = cache.wake_on_transfer
                {
                    wake_targets.push(node);
                }
                // Item newly at front: always wake (rare state transition)
                if result.item_newly_at_front
                    && let Some(node) = cache.wake_on_front_item
                {
                    wake_targets.push(node);
                }
                if result.space_newly_at_back
                    && let Some(node) = cache.wake_on_back_space
                {
                    wake_targets.push(node);
                }
                // Threshold-based output wake (common case, O(1)).
                // Skip if space_newly_at_back already woke the same node above.
                if result.back_threshold_crossed
                    && !result.space_newly_at_back
                    && let Some(node) = cache.wake_on_back_space
                {
                    wake_targets.push(node);
                }
                // Threshold-based input wake.
                // Skip if item_newly_at_front already woke the same node above.
                if result.front_threshold_crossed
                    && !result.item_newly_at_front
                    && let Some(node) = cache.wake_on_transfer
                {
                    wake_targets.push(node);
                }
            }
        }

        // Phase 3: Batch wake propagation
        {
            let _wake_span = tracing::trace_span!("batch_wake_propagation").entered();
            // Now wake all targets
            for node in wake_targets {
                self.wake_graph_node(node, next_tick);
            }
        }

        // Restore results buffer capacity for reuse next tick
        self.belt_io_results = results;
        self.belt_io_results.clear();
    }

    /// Execute belts that can advance internally (no I/O needed).
    pub(super) fn execute_can_advance_batch(
        &mut self,
        belt_ids: &[BeltId],
        current_tick: Ticks,
    ) -> Vec<(BeltId, crate::logistics::BeltAdvanceResult)> {
        use crate::logistics::BeltAdvanceResult;

        // Phase 1: Classify belts into freely_flowing vs group_colliding
        let mut freely_flowing: Vec<BeltId> = Vec::new();
        let mut group_colliding: Vec<BeltId> = Vec::new();

        for &bid in belt_ids {
            if let Some(belt) = self.belts.get(bid.idx()) {
                if belt.is_freely_flowing(1) {
                    freely_flowing.push(bid);
                } else {
                    group_colliding.push(bid);
                }
            }
        }

        // Track metrics for optimization viability analysis
        self.batch_metrics.belts_freely_flowing += freely_flowing.len() as u64;
        self.batch_metrics.belts_group_colliding += group_colliding.len() as u64;

        let mut results = Vec::with_capacity(belt_ids.len());

        // Phase 2a: Execute freely-flowing belts using fast-path
        // Uses advance_freely_flowing() which skips group-collision checks
        for &bid in &freely_flowing {
            if let Some(belt) = self.belts.get_mut(bid.idx()) {
                let result: BeltAdvanceResult = belt.advance_freely_flowing(1, current_tick);
                results.push((bid, result));
            }
        }

        // Phase 2b: Execute group-colliding belts (must remain scalar)
        for &bid in &group_colliding {
            if let Some(belt) = self.belts.get_mut(bid.idx()) {
                let result: BeltAdvanceResult = belt.advance_internal(1, current_tick);
                results.push((bid, result));
            }
        }

        results
    }

    /// Execute a factory batch using a streaming pipeline for completed factories.
    ///
    /// The streaming pipeline processes completed factories in sequence:
    /// check outputs → emit → check inputs → consume. This ensures output space
    /// is verified immediately before consumption, avoiding stale classification state.
    pub(super) fn execute_factory_batch(
        &mut self,
        batch: &BatchGroup<FactoryId>,
        current_tick: Ticks,
        networks: &[&PowerNetwork],
        slot_limit_registry: &SlotLimitConfigRegistry,
        due_factory_set: &PackedBitmap,
    ) {
        let _span = tracing::trace_span!("execute_factory_batch").entered();

        // Ensure per-factory bitmaps are large enough for all factory indices.
        if self.emission_pending.len() < self.factory_arrays.len() {
            self.emission_pending.resize(self.factory_arrays.len());
        }
        if self.fluid_production_reported.len() < self.factory_arrays.len() {
            self.fluid_production_reported
                .resize(self.factory_arrays.len());
        }

        // Filter to only due factories (from drain_due_factories at tick start)
        let filter_due_span = tracing::trace_span!("filter_due_factories").entered();
        let due_factories: Vec<FactoryId> = batch
            .ids
            .iter()
            .copied()
            .filter(|fid| due_factory_set.get(fid.idx()))
            .collect();
        filter_due_span.exit();

        if due_factories.is_empty() {
            return;
        }

        // === Phase 0: Fast-forward mid-cycle factories ===
        // Catch up factories that have been sleeping by advancing their remaining ticks.
        // Reuse self.network_power_delivered (cached by Universe before run()) instead of
        // recomputing from networks per batch.
        let fast_forward_span = tracing::trace_span!("fast_forward_mid_cycle").entered();
        let ff_result = self.factory_arrays.fast_forward_mid_cycle_batch(
            &due_factories,
            current_tick,
            &self.network_power_delivered,
        );
        if ff_result.processed > 0 {
            self.batch_metrics.batch_factories_processed += ff_result.processed as u64;
        }
        fast_forward_span.exit();

        // === Phase 1: Partition factories into three groups ===
        //
        // 1. already_idle: remaining == 0 (never started, or previously IOBlocked).
        //    These have NOT produced output this tick — skip emission, just try to consume+start.
        //
        // 2. completing_this_tick: remaining > 0 but remaining <= tick_progress.
        //    These complete their cycle this tick — emit outputs, then try to consume+start.
        //    Note: ff_result.completed are already at remaining=0 from fast-forward and
        //    are included in already_idle, BUT they DID just produce — they need emission.
        //    We track them separately.
        //
        // 3. mid_cycle: remaining > tick_progress. Reschedule wake.
        let partition_span = tracing::trace_span!("partition_factories").entered();
        // Use scratch vectors (preserves heap capacity across ticks)
        let mut completing_this_tick = std::mem::take(&mut self.factory_completing_scratch);
        let mut already_idle = std::mem::take(&mut self.factory_idle_scratch);
        let mut mid_cycle = std::mem::take(&mut self.factory_mid_cycle_scratch);
        let mut no_power = std::mem::take(&mut self.factory_no_power_scratch);
        let mut mid_cycle_with_sat = std::mem::take(&mut self.factory_mid_cycle_sat_scratch);
        completing_this_tick.clear();
        already_idle.clear();
        mid_cycle.clear();
        no_power.clear();
        mid_cycle_with_sat.clear();

        // ff_result.completed are factories that fast-forwarded from remaining>0 to 0.
        // They need emission even though remaining is now 0.
        // Reuse scratch bitset to avoid per-batch allocation (this method runs multiple
        // times per tick — once per factory batch per layer).
        self.ff_completed_scratch.clear();
        self.ff_completed_scratch.grow(self.factory_arrays.len());
        for &fid in &ff_result.completed {
            // Index-only insert is safe: IDs come from fast_forward_mid_cycle_batch which
            // operates on due_factories (validated by drain_due), and factory slots cannot
            // be reused within a single tick (no mutations during execution).
            self.ff_completed_scratch.insert(fid.idx());
        }

        for &fid in &due_factories {
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);

            // Fetch config once (used for recipe check + satisfaction)
            let Some(config) = self.factory_arrays.config(fid) else {
                continue;
            };
            if config.is_no_recipe() {
                continue;
            }

            // Inline satisfaction lookup using config we already have
            let satisfaction = if !config.power_role.is_consumer() {
                crate::power::POWER_SCALE
            } else if let Some(network_id) = config.network_id {
                self.network_satisfactions
                    .get(network_id.0 as usize)
                    .copied()
                    .unwrap_or(0)
            } else {
                0
            };

            if remaining == 0 {
                if satisfaction == 0 {
                    no_power.push(fid);
                } else if self.ff_completed_scratch.contains(fid.idx())
                    || self.emission_pending.get(fid.idx())
                {
                    // Just completed via fast-forward, or completed previously
                    // but couldn't emit (output blocked) — needs emission retry
                    completing_this_tick.push(fid);
                } else {
                    // Was already at 0 (never started, or previously blocked)
                    already_idle.push(fid);
                }
                continue;
            }

            // remaining > 0
            if satisfaction == 0 {
                no_power.push(fid);
                continue;
            }

            let tick_progress = (satisfaction >> crate::power::POWER_SHIFT) as u32;

            if (remaining as u32) <= tick_progress {
                // Completes this tick — needs emission
                completing_this_tick.push(fid);
            } else {
                // Mid-cycle — reschedule wake
                mid_cycle.push(fid);
                mid_cycle_with_sat.push((fid, satisfaction));
            }
        }
        partition_span.exit();

        self.batch_metrics.components_executed += due_factories.len() as u64;
        self.batch_metrics.factories_no_power += no_power.len() as u64;

        // === Phase 2: Process completing factories (emit → try consume) ===
        let mut result = self.process_completing_factories(
            &completing_this_tick,
            current_tick,
            slot_limit_registry,
        );

        // === Phase 2b: Process already-idle factories (skip emit → try consume) ===
        let idle_result =
            self.process_idle_factories(&already_idle, current_tick, slot_limit_registry);
        result.merge(idle_result);

        self.batch_metrics.factories_emitted += result.emitted.len() as u64;
        self.batch_metrics.factories_starting += result.started.len() as u64;
        self.batch_metrics.factories_io_blocked += result.idle.len() as u64;

        // Schedule timed wakes for idle factories blocked on fluid availability.
        for &fid in &result.idle {
            let fluid_input_ok = has_fluid_inputs(&self.factory_arrays, &self.fluid_buffers, fid);
            let fluid_output_ok =
                has_fluid_output_space(&self.factory_arrays, &self.fluid_buffers, fid);

            if !fluid_input_ok {
                // Predict when consumer buffers will reach vpc threshold
                let consumer_ids = self.factory_arrays.fluid_consumer_ids(fid);
                if !consumer_ids.is_empty()
                    && let Some(ticks) = self
                        .fluid_buffers
                        .predict_fill_ticks(consumer_ids, &self.fluid_satisfactions)
                    && ticks > 0
                {
                    self.factory_arrays.wake(
                        fid,
                        current_tick + ticks,
                        Some(&mut self.cache_tracking),
                    );
                }
            } else if !fluid_output_ok {
                // Predict when producer buffers will have space based on pool drain rate
                let producer_ids = self.factory_arrays.fluid_producer_ids(fid);
                if !producer_ids.is_empty()
                    && let Some(ticks) = self
                        .fluid_buffers
                        .predict_drain_ticks(producer_ids, &self.fluid_pool_drain_rates)
                    && ticks > 0
                {
                    self.factory_arrays.wake(
                        fid,
                        current_tick + ticks,
                        Some(&mut self.cache_tracking),
                    );
                }
            }
        }

        // === Phase 3: Process mid-cycle factories ===
        if !mid_cycle.is_empty() {
            self.batch_metrics.factories_mid_cycle += mid_cycle_with_sat.len() as u64;

            let batch_size = mid_cycle_with_sat.len();
            if batch_size > 0 {
                self.batch_metrics.batches_executed += 1;
                self.batch_metrics.total_batch_size += batch_size as u64;
                self.batch_metrics.max_batch_size =
                    self.batch_metrics.max_batch_size.max(batch_size);
                if batch_size == 1 {
                    self.batch_metrics.single_element_batches += 1;
                }
            }

            // Mid-cycle → batch reschedule via FactoryArrays::reschedule_wakes_batch()
            let mid_cycle_result = self
                .factory_arrays
                .reschedule_wakes_batch(&mid_cycle_with_sat, current_tick);

            if mid_cycle_result.batch_uniform {
                self.batch_metrics.batch_uniform_count += 1;
                self.batch_metrics.batch_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            } else if mid_cycle_result.batch_variable {
                self.batch_metrics.batch_variable_count += 1;
                self.batch_metrics.batch_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            } else if mid_cycle_result.factories_processed > 0 {
                self.batch_metrics.scalar_small_batches += 1;
                self.batch_metrics.scalar_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            }
        }

        // === Phase 4: Power reporting + wake propagation ===
        let next_tick = current_tick + 1;

        // Report power + fluid online for factories that transitioned offline→online.
        // set_online is called unconditionally so fluid-only factories are tracked too.
        for &fid in &result.started {
            if self.factory_arrays.is_online(fid) {
                continue; // Already online (completing→re-start), no transition
            }
            self.factory_arrays.set_online(fid, true);
            // Power online
            let power_info = self
                .factory_arrays
                .config(fid)
                .and_then(|config| config.network_id.map(|nid| (nid, config.power_role)));
            if let Some((network_id, power_role)) = power_info
                && let Some(network) = networks.get(network_id.0 as usize)
            {
                match power_role {
                    PowerRole::Producer { power } => network.report_capacity_online(power),
                    PowerRole::Consumer { power } => network.report_consumer_online(power),
                    PowerRole::None => {}
                }
            }
            // Fluid online
            collect_fluid_reports_online(
                &self.factory_arrays,
                &self.fluid_buffers,
                &[fid],
                &mut self.fluid_reports,
            );
        }

        // Report power + fluid offline for factories that transitioned online→offline.
        for &fid in &result.idle {
            if !self.factory_arrays.is_online(fid) {
                continue; // Already offline, no transition
            }
            self.factory_arrays.set_online(fid, false);
            // Power offline
            let power_info = self
                .factory_arrays
                .config(fid)
                .and_then(|config| config.network_id.map(|nid| (nid, config.power_role)));
            if let Some((network_id, power_role)) = power_info
                && let Some(network) = networks.get(network_id.0 as usize)
            {
                match power_role {
                    PowerRole::Producer { power } => network.report_capacity_offline(power),
                    PowerRole::Consumer { power } => network.report_consumer_offline(power),
                    PowerRole::None => {}
                }
            }
            // Fluid offline
            collect_fluid_reports_offline(
                &self.factory_arrays,
                &self.fluid_buffers,
                &[fid],
                &mut self.fluid_production_reported,
                &mut self.fluid_reports,
            );
            // Sync consumer delivery counters so the factory doesn't get
            // phantom fluid credit for delivery during the offline period.
            for &cid in self.factory_arrays.fluid_consumer_ids(fid) {
                self.fluid_buffers
                    .sync_consumer_delivery(cid, &self.fluid_delivered);
            }
        }

        // Wake downstream belts for factories that emitted
        let wake_downstream_span = tracing::trace_span!("wake_downstream_belts").entered();
        let factory_to_downstream = &self.factory_to_downstream_belts;
        let factory_to_upstream = &self.factory_to_upstream_belts;
        let belt_sleep = &mut self.belt_sleep_arrays;
        let cache_tracking = &mut self.cache_tracking;
        let metrics = &mut self.batch_metrics;

        for &fid in &result.emitted {
            for &belt in factory_to_downstream.get(fid.idx()) {
                belt_sleep.wake(belt, next_tick, Some(cache_tracking));
                metrics.wake_events_emitted += 1;
                metrics.belts_event_wakes += 1;
            }
        }
        wake_downstream_span.exit();

        // Wake upstream AND downstream belts for factories that started.
        // Upstream: factory consumed inputs, upstream belt should push more.
        // Downstream: output buffer may have items from a previous cycle that
        // a sleeping belt should pull. Matches scalar path (scalar_exec.rs:507-518).
        let wake_started_span = tracing::trace_span!("wake_started_belts").entered();
        for &fid in &result.started {
            for &belt in factory_to_upstream.get(fid.idx()) {
                belt_sleep.wake(belt, next_tick, Some(cache_tracking));
                metrics.wake_events_emitted += 1;
                metrics.belts_event_wakes += 1;
            }
            for &belt in factory_to_downstream.get(fid.idx()) {
                belt_sleep.wake(belt, next_tick, Some(cache_tracking));
                metrics.wake_events_emitted += 1;
                metrics.belts_event_wakes += 1;
            }
        }
        wake_started_span.exit();

        // Restore scratch vectors (preserves heap capacity for next batch)
        self.factory_completing_scratch = completing_this_tick;
        self.factory_idle_scratch = already_idle;
        self.factory_mid_cycle_scratch = mid_cycle;
        self.factory_no_power_scratch = no_power;
        self.factory_mid_cycle_sat_scratch = mid_cycle_with_sat;
    }

    /// Process factories that just completed their cycle this tick.
    ///
    /// These factories have remaining > 0 that will reach 0 (or already reached 0
    /// via fast-forward). They need to emit their produced outputs, then optionally
    /// start a new cycle if inputs are available.
    ///
    /// Steps: check output space → emit → check inputs → consume+start
    fn process_completing_factories(
        &mut self,
        completing: &[FactoryId],
        current_tick: Ticks,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> CompletedFactoriesResult {
        let _span = tracing::trace_span!("process_completing_factories").entered();

        if completing.is_empty() {
            return CompletedFactoriesResult::default();
        }

        // Flush consumer buffers so has_fluid_inputs sees current levels
        flush_fluid_consumers(
            &self.factory_arrays,
            &mut self.fluid_buffers,
            completing,
            &self.fluid_delivered,
            &mut self.delivery_fill_totals,
        );

        // Step A: Check output space and research cap, then partition (items + fluids)
        let mut can_emit: Vec<FactoryId> = Vec::with_capacity(completing.len());
        let mut output_blocked: Vec<FactoryId> = Vec::new();

        for &fid in completing {
            // has_output_space returns false for NoRecipe, so they land in output_blocked
            let item_output_ok = self.factory_arrays.has_output_space(
                fid,
                &self.connection_buffers,
                slot_limit_registry,
            );
            let fluid_output_ok =
                has_fluid_output_space(&self.factory_arrays, &self.fluid_buffers, fid);
            let research_ok = !self.is_research_blocked(fid);
            if item_output_ok && fluid_output_ok && research_ok {
                can_emit.push(fid);
            } else {
                output_blocked.push(fid);
            }
        }

        // Set output wake thresholds on output-blocked factories.
        // Item thresholds only set for item-type deficits; fluid thresholds
        // cover fluid-output-blocked factories.
        if !output_blocked.is_empty() {
            self.factory_arrays.set_output_wake_thresholds_batch(
                &output_blocked,
                &mut self.connection_buffers,
                slot_limit_registry,
            );
            self.factory_arrays
                .set_fluid_producer_wake_thresholds_batch(&output_blocked, &mut self.fluid_buffers);
            // Mark ff-completed output-blocked factories as having a pending emission.
            // Without this, remaining=0 causes them to fall into process_idle_factories
            // next tick, which skips emission and loses the completed cycle's products.
            for &fid in &output_blocked {
                if self.factory_arrays.remaining_ticks_in_cycle(fid) == 0 {
                    self.emission_pending.set(fid.idx());
                }
            }
        }

        // Step B: Emit outputs for factories with space (items + fluids)
        let emitted = if !can_emit.is_empty() {
            self.factory_arrays.emit_outputs_batch(
                &can_emit,
                current_tick,
                &mut self.connection_buffers,
                slot_limit_registry,
            )
        } else {
            Vec::new()
        };
        // Deposit fluid outputs for emitted factories
        deposit_fluid_outputs(&self.factory_arrays, &mut self.fluid_buffers, &emitted);
        // Report deferred fluid production online for first-time emitters
        collect_fluid_production_online(
            &self.factory_arrays,
            &self.fluid_buffers,
            &emitted,
            &mut self.fluid_production_reported,
            &mut self.fluid_reports,
        );
        // Clear emission_pending for factories that successfully emitted
        for &fid in &emitted {
            self.emission_pending.clear_bit(fid.idx());
        }

        // Accumulate research points for factories that completed a cycle
        for &fid in &emitted {
            if let Some(config) = self.factory_arrays.config(fid) {
                for contrib in config.research_contributions() {
                    *self
                        .research_counters
                        .entry(contrib.research_type)
                        .or_insert(0) += contrib.amount as u64;
                }
            }
        }

        // Step C: Check input availability and research cap on emitted factories (items + fluids)
        let mut can_start: Vec<FactoryId> = Vec::with_capacity(emitted.len());
        let mut input_blocked: Vec<FactoryId> = Vec::new();

        for &fid in &emitted {
            let item_input_ok = self
                .factory_arrays
                .has_inputs_available(fid, &self.connection_buffers);
            let fluid_input_ok = has_fluid_inputs(&self.factory_arrays, &self.fluid_buffers, fid);
            let research_ok = !self.is_research_blocked(fid);
            if item_input_ok && fluid_input_ok && research_ok {
                can_start.push(fid);
            } else {
                input_blocked.push(fid);
            }
        }

        // Set input wake thresholds on input-blocked factories.
        if !input_blocked.is_empty() {
            self.factory_arrays
                .set_input_wake_thresholds_batch(&input_blocked, &mut self.connection_buffers);
            self.factory_arrays
                .set_fluid_consumer_wake_thresholds_batch(&input_blocked, &mut self.fluid_buffers);
        }

        // Step D: Clear stale wake thresholds, consume inputs, start new cycle
        if !can_start.is_empty() {
            self.factory_arrays
                .clear_output_wake_thresholds_batch(&can_start, &mut self.connection_buffers);
            self.factory_arrays
                .clear_input_wake_thresholds_batch(&can_start, &mut self.connection_buffers);
            self.factory_arrays
                .clear_fluid_consumer_wake_thresholds_batch(&can_start, &mut self.fluid_buffers);
            self.factory_arrays
                .clear_fluid_producer_wake_thresholds_batch(&can_start, &mut self.fluid_buffers);
        }
        let started = if !can_start.is_empty() {
            self.factory_arrays.consume_start_batch(
                &can_start,
                current_tick,
                &mut self.connection_buffers,
            )
        } else {
            Vec::new()
        };
        // Consume fluid inputs for started factories
        consume_fluid_inputs(&self.factory_arrays, &mut self.fluid_buffers, &started);

        // Combine all idle factories
        let mut idle = output_blocked;
        idle.extend(input_blocked);

        CompletedFactoriesResult {
            emitted,
            started,
            idle,
        }
    }

    /// Process factories that were already idle (remaining == 0 from a previous tick).
    ///
    /// These are factories that either never started or were previously IOBlocked.
    /// They should NOT emit (they have no new outputs to deliver). Just try to
    /// consume inputs and start a new cycle.
    fn process_idle_factories(
        &mut self,
        idle_factories: &[FactoryId],
        current_tick: Ticks,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> CompletedFactoriesResult {
        let _span = tracing::trace_span!("process_idle_factories").entered();

        if idle_factories.is_empty() {
            return CompletedFactoriesResult::default();
        }

        // Flush consumer buffers so has_fluid_inputs sees current levels
        flush_fluid_consumers(
            &self.factory_arrays,
            &mut self.fluid_buffers,
            idle_factories,
            &self.fluid_delivered,
            &mut self.delivery_fill_totals,
        );

        // Check if factory can start (items + fluids + research: both inputs and outputs)
        let mut can_start: Vec<FactoryId> = Vec::with_capacity(idle_factories.len());
        let mut still_blocked: Vec<FactoryId> = Vec::new();

        for &fid in idle_factories {
            let item_ok = self.factory_arrays.can_start_cycle_from_config(
                fid,
                &self.connection_buffers,
                slot_limit_registry,
            );
            let fluid_input_ok = has_fluid_inputs(&self.factory_arrays, &self.fluid_buffers, fid);
            let fluid_output_ok =
                has_fluid_output_space(&self.factory_arrays, &self.fluid_buffers, fid);
            let research_ok = !self.is_research_blocked(fid);
            if item_ok && fluid_input_ok && fluid_output_ok && research_ok {
                can_start.push(fid);
            } else {
                still_blocked.push(fid);
            }
        }

        // Set wake thresholds on blocked factories.
        // Safe for mixed blocks: each method only sets thresholds for actual deficits.
        if !still_blocked.is_empty() {
            self.factory_arrays.set_output_wake_thresholds_batch(
                &still_blocked,
                &mut self.connection_buffers,
                slot_limit_registry,
            );
            self.factory_arrays
                .set_input_wake_thresholds_batch(&still_blocked, &mut self.connection_buffers);
            self.factory_arrays
                .set_fluid_consumer_wake_thresholds_batch(&still_blocked, &mut self.fluid_buffers);
            self.factory_arrays
                .set_fluid_producer_wake_thresholds_batch(&still_blocked, &mut self.fluid_buffers);
        }

        // Clear stale wake thresholds before starting
        if !can_start.is_empty() {
            self.factory_arrays
                .clear_output_wake_thresholds_batch(&can_start, &mut self.connection_buffers);
            self.factory_arrays
                .clear_input_wake_thresholds_batch(&can_start, &mut self.connection_buffers);
            self.factory_arrays
                .clear_fluid_consumer_wake_thresholds_batch(&can_start, &mut self.fluid_buffers);
            self.factory_arrays
                .clear_fluid_producer_wake_thresholds_batch(&can_start, &mut self.fluid_buffers);
        }
        let started = if !can_start.is_empty() {
            self.factory_arrays.consume_start_batch(
                &can_start,
                current_tick,
                &mut self.connection_buffers,
            )
        } else {
            Vec::new()
        };
        // Consume fluid inputs for started factories
        consume_fluid_inputs(&self.factory_arrays, &mut self.fluid_buffers, &started);

        CompletedFactoriesResult {
            emitted: Vec::new(),
            started,
            idle: still_blocked,
        }
    }

    /// Execute a router batch with runtime classification.
    ///
    /// # Determinism Guarantees
    ///
    /// Router batching maintains determinism through:
    ///
    /// 1. **Sorted batch IDs**: `BatchGroup::new()` sorts router IDs, ensuring
    ///    consistent iteration order across runs.
    ///
    /// 2. **Sorted wake targets**: Output belt wake events are sorted by belt ID
    ///    before application, ensuring consistent wake ordering.
    ///
    /// 4. **Contiguous-only batching**: Only contiguous runs of batch members
    ///    in `execution_order` are batched together (see `build_layer_steps`).
    ///    Non-contiguous members emit as scalars to preserve stable order.
    ///
    /// 5. **Round-robin state isolation**: Each router's RR indices are stored
    ///    in `RouterArrays` and only accessed by that router, so batch execution
    ///    order doesn't affect RR fairness within a router.
    pub(super) fn execute_router_batch(
        &mut self,
        batch: &BatchGroup<RouterId>,
        current_tick: Ticks,
        due_router_set: &PackedBitmap,
    ) {
        let _span = tracing::trace_span!("execute_router_batch").entered();
        let next_tick = current_tick + 1;

        // Fused filter → classify → execute in a single pass.
        // Eliminates intermediate Vec allocations and redundant buffer scanning.
        for &rid in &batch.ids {
            if !due_router_set.get(rid.idx()) {
                continue;
            }

            self.batch_metrics.components_executed += 1;

            // Inline classification: check buffer state directly
            let has_input = self
                .router_arrays
                .any_input_buffer_has_item(rid, &self.connection_buffers);
            let has_output_space = self
                .router_arrays
                .any_output_buffer_has_space(rid, &self.connection_buffers);

            if !has_input || !has_output_space {
                self.batch_metrics.routers_no_work += 1;
                continue;
            }

            self.batch_metrics.routers_scalar += 1;

            // Execute routing directly (skip redundant guard check in run_router_buffer_scalar)
            let routed = self
                .router_arrays
                .execute_buffer_routing(rid, &mut self.connection_buffers);

            if routed {
                self.mark_router_dirty(rid);
                let rid_idx = rid.idx();
                let belt_sleep_arrays = &mut self.belt_sleep_arrays;
                let router_arrays = &mut self.router_arrays;
                let cache_tracking = &mut self.cache_tracking;
                // Re-arm the router itself for the next tick alongside its
                // adjacent belts. A feed belt short enough to hold one item
                // at a time only re-pushes into the input buffer on alternate
                // ticks; without this the router phase-locks to a half-duty
                // cycle (lands on a full output the intervening ticks and
                // early-returns). min-wins, so a same-tick feed-belt push wake
                // for the same slot pre-empts it — a silent no-op in the
                // saturated groove. (Kept in lockstep with the scalar path in
                // `run_router_buffer_scalar`.)
                router_arrays.wake(rid, next_tick, Some(cache_tracking));
                for &belt_id in self.router_to_downstream_belts.get(rid_idx) {
                    belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                    self.batch_metrics.belts_event_wakes += 1;
                }
                for &belt_id in self.router_to_upstream_belts.get(rid_idx) {
                    belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                    self.batch_metrics.belts_event_wakes += 1;
                }
            }
        }
    }

    /// Execute a storage.
    ///
    /// Storages are passive containers. Instead of waking neighbors every tick,
    /// we only wake on state transitions:
    /// - **empty → non-empty**: wake downstream belts (they can now pull items)
    /// - **full → non-full**: wake upstream belts (they can now push items)
    pub(super) fn execute_storage(&mut self, storage_id: StorageId, current_tick: Ticks) {
        self.batch_metrics.components_executed += 1;
        self.wake_storage_neighbors(storage_id, current_tick);
    }
}

// =========================================================================
// Fluid Check / Consume / Deposit Helpers
// =========================================================================
//
// Free functions to avoid borrow conflicts when accessing disjoint Segment
// fields (factory_arrays + fluid_buffers) simultaneously.

use crate::fluid::FluidBuffers;

/// Returns true if all fluid producer buffers for this factory have space
/// for the per-cycle output volume. Vacuously true for factories with no
/// fluid outputs.
pub(super) fn has_fluid_output_space(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &FluidBuffers,
    fid: FactoryId,
) -> bool {
    let Some(config) = factory_arrays.config(fid) else {
        return true;
    };
    if config.fluid_outputs.is_empty() {
        return true;
    }
    let producer_ids = factory_arrays.fluid_producer_ids(fid);
    debug_assert!(
        producer_ids.len() >= config.fluid_outputs.len(),
        "fluid producer buffer count ({}) < config entries ({}) for factory {:?}",
        producer_ids.len(),
        config.fluid_outputs.len(),
        fid
    );
    config.fluid_outputs.iter().enumerate().all(|(i, req)| {
        producer_ids
            .get(i)
            .is_some_and(|&pid| fluid_buffers.producer_has_space(pid, req.volume_per_cycle))
    })
}

/// Returns true if all fluid consumer buffers for this factory have
/// sufficient fluid for the per-cycle input volume. Vacuously true for
/// factories with no fluid inputs.
pub(super) fn has_fluid_inputs(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &FluidBuffers,
    fid: FactoryId,
) -> bool {
    let Some(config) = factory_arrays.config(fid) else {
        return true;
    };
    if config.fluid_inputs.is_empty() {
        return true;
    }
    let consumer_ids = factory_arrays.fluid_consumer_ids(fid);
    debug_assert!(
        consumer_ids.len() >= config.fluid_inputs.len(),
        "fluid consumer buffer count ({}) < config entries ({}) for factory {:?}",
        consumer_ids.len(),
        config.fluid_inputs.len(),
        fid
    );
    config.fluid_inputs.iter().enumerate().all(|(i, req)| {
        consumer_ids
            .get(i)
            .is_some_and(|&cid| fluid_buffers.consumer_has_fluid(cid, req.volume_per_cycle))
    })
}

/// Deposits fluid outputs into producer buffers for each factory.
/// Called after item emission succeeds.
pub(super) fn deposit_fluid_outputs(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &mut FluidBuffers,
    factories: &[FactoryId],
) {
    for &fid in factories {
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        if config.fluid_outputs.is_empty() {
            continue;
        }
        let producer_ids = factory_arrays.fluid_producer_ids(fid);
        debug_assert!(
            producer_ids.len() >= config.fluid_outputs.len(),
            "fluid producer buffer count ({}) < config entries ({}) for factory {:?}",
            producer_ids.len(),
            config.fluid_outputs.len(),
            fid
        );
        for (i, req) in config.fluid_outputs.iter().enumerate() {
            if let Some(&pid) = producer_ids.get(i) {
                fluid_buffers.deposit_to_producer(pid, req.volume_per_cycle);
            }
        }
    }
}

/// Consumes fluid inputs from consumer buffers for each factory.
/// Called after item consumption succeeds and cycle starts.
pub(super) fn consume_fluid_inputs(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &mut FluidBuffers,
    factories: &[FactoryId],
) {
    for &fid in factories {
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        if config.fluid_inputs.is_empty() {
            continue;
        }
        let consumer_ids = factory_arrays.fluid_consumer_ids(fid);
        debug_assert!(
            consumer_ids.len() >= config.fluid_inputs.len(),
            "fluid consumer buffer count ({}) < config entries ({}) for factory {:?}",
            consumer_ids.len(),
            config.fluid_inputs.len(),
            fid
        );
        for (i, req) in config.fluid_inputs.iter().enumerate() {
            if let Some(&cid) = consumer_ids.get(i) {
                fluid_buffers.consume_from_consumer(cid, req.volume_per_cycle);
            }
        }
    }
}

/// Collects fluid **consumption** online reports for factories that just started a cycle.
///
/// Production online reports are deferred until the factory actually deposits fluid
/// (see `collect_fluid_production_online`).
pub(super) fn collect_fluid_reports_online(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &FluidBuffers,
    started: &[FactoryId],
    reports: &mut Vec<super::FluidReport>,
) {
    for &fid in started {
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        let tpc = factory_arrays.ticks_per_cycle(fid);
        // Report consumption online for fluid inputs
        let consumer_ids = factory_arrays.fluid_consumer_ids(fid);
        debug_assert_eq!(consumer_ids.len(), config.fluid_inputs.len());
        for (i, &cid) in consumer_ids.iter().enumerate() {
            if let Some(network_id) = fluid_buffers.consumer_network_id(cid) {
                let vpc = config.fluid_inputs[i].volume_per_cycle;
                reports.push(super::FluidReport {
                    network_id,
                    rate: crate::fluid::fluid_rate_per_tick(vpc as u64, tpc as u64),
                    kind: super::FluidReportKind::ConsumptionOnline,
                });
            }
        }
        // NOTE: Production online is NOT reported here. It is deferred until
        // the factory completes its first cycle and deposits fluid — see
        // `collect_fluid_production_online`.
    }
}

/// Collects deferred fluid **production** online reports for factories that just
/// deposited fluid outputs after completing a cycle.
///
/// Only reports once per factory (tracked via `already_reported` bitmap).
pub(super) fn collect_fluid_production_online(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &FluidBuffers,
    emitted: &[FactoryId],
    already_reported: &mut crate::utils::PackedBitmap,
    reports: &mut Vec<super::FluidReport>,
) {
    for &fid in emitted {
        if already_reported.get(fid.idx()) {
            continue; // Already reported in a previous cycle
        }
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        if config.fluid_outputs.is_empty() {
            continue;
        }
        let tpc = factory_arrays.ticks_per_cycle(fid);
        let producer_ids = factory_arrays.fluid_producer_ids(fid);
        debug_assert_eq!(producer_ids.len(), config.fluid_outputs.len());
        for (i, &pid) in producer_ids.iter().enumerate() {
            if let Some(network_id) = fluid_buffers.producer_network_id(pid) {
                let vpc = config.fluid_outputs[i].volume_per_cycle;
                reports.push(super::FluidReport {
                    network_id,
                    rate: crate::fluid::fluid_rate_per_tick(vpc as u64, tpc as u64),
                    kind: super::FluidReportKind::ProductionOnline,
                });
            }
        }
        already_reported.set(fid.idx());
    }
}

/// Collects fluid offline reports for factories that went idle.
///
/// For each idle factory with fluid requirements, records consumption/production
/// offline events. Production offline is only reported if the factory had
/// previously reported production online (tracked via `production_reported`).
pub(super) fn collect_fluid_reports_offline(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &FluidBuffers,
    idle: &[FactoryId],
    production_reported: &mut crate::utils::PackedBitmap,
    reports: &mut Vec<super::FluidReport>,
) {
    for &fid in idle {
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        let tpc = factory_arrays.ticks_per_cycle(fid);
        // Report consumption offline for fluid inputs
        let consumer_ids = factory_arrays.fluid_consumer_ids(fid);
        debug_assert_eq!(consumer_ids.len(), config.fluid_inputs.len());
        for (i, &cid) in consumer_ids.iter().enumerate() {
            if let Some(network_id) = fluid_buffers.consumer_network_id(cid) {
                let vpc = config.fluid_inputs[i].volume_per_cycle;
                reports.push(super::FluidReport {
                    network_id,
                    rate: crate::fluid::fluid_rate_per_tick(vpc as u64, tpc as u64),
                    kind: super::FluidReportKind::ConsumptionOffline,
                });
            }
        }
        // Report production offline only if production was previously reported online
        if production_reported.get(fid.idx()) {
            let producer_ids = factory_arrays.fluid_producer_ids(fid);
            debug_assert_eq!(producer_ids.len(), config.fluid_outputs.len());
            for (i, &pid) in producer_ids.iter().enumerate() {
                if let Some(network_id) = fluid_buffers.producer_network_id(pid) {
                    let vpc = config.fluid_outputs[i].volume_per_cycle;
                    reports.push(super::FluidReport {
                        network_id,
                        rate: crate::fluid::fluid_rate_per_tick(vpc as u64, tpc as u64),
                        kind: super::FluidReportKind::ProductionOffline,
                    });
                }
            }
            production_reported.clear_bit(fid.idx());
        }
    }
}

/// Flushes fluid consumer buffers for a set of factories using the cumulative
/// delivery counter. Only the consumers owned by the given factories are updated.
pub(super) fn flush_fluid_consumers(
    factory_arrays: &crate::production::FactoryArrays,
    fluid_buffers: &mut FluidBuffers,
    factories: &[FactoryId],
    fluid_delivered: &[u64],
    delivery_fill_totals: &mut [u64],
) {
    for &fid in factories {
        let consumer_ids = factory_arrays.fluid_consumer_ids(fid);
        if !consumer_ids.is_empty() {
            fluid_buffers.flush_consumers(consumer_ids, fluid_delivered, delivery_fill_totals);
        }
    }
}
