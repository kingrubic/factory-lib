//! Batch execution methods for Segment.
//!
//! Contains batched execution of belts, factories, routers, and SCCs
//! for cache-efficient parallel processing.

use crate::execution::{BatchGroup, BatchLayer, BatchStep, SccBlock};
use crate::logistics::buffer::BufferRef;
use crate::power::PowerNetwork;
use crate::utils::WakeableArrays;
use crate::world::graph::GraphNode;

use super::NO_EDGE;
use factory_types::{BeltId, FactoryId, PowerRole, RouterId, StorageId, TICK_NEVER, Ticks};
use fixedbitset::FixedBitSet;

use super::Segment;
use super::endpoints_for_buffer_refs;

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
    /// Takes pre-computed lists of components due to run this tick.
    /// Work set is fixed at tick start - no mid-tick additions (deferred wakes only).
    pub(super) fn run_batched(
        &mut self,
        networks: &[&PowerNetwork],
        due_factories: &[FactoryId],
        due_belts: &[BeltId],
        due_routers: &[RouterId],
    ) {
        let _span = tracing::trace_span!("run_batched").entered();
        let current_tick = self.current_tick;

        // Store due lists for batch filtering
        // Use FixedBitSet for O(1) lookup with no heap allocation
        let build_due_sets_span = tracing::trace_span!("build_due_sets").entered();
        let mut due_factory_set = FixedBitSet::with_capacity(self.factory_arrays.len());
        for &fid in due_factories {
            due_factory_set.insert(fid.idx());
        }
        let mut due_belt_set = FixedBitSet::with_capacity(self.belts.len());
        for &bid in due_belts {
            due_belt_set.insert(bid.idx());
        }
        let mut due_router_set = FixedBitSet::with_capacity(self.router_arrays.len());
        for &rid in due_routers {
            due_router_set.insert(rid.idx());
        }
        build_due_sets_span.exit();

        // Cache network power delivered once per tick (reused across all factory batches).
        // World normally calls set_network_power_delivered before run(), but direct
        // segment.run() callers may skip it, so we always refresh from networks here.
        self.network_power_delivered.clear();
        self.network_power_delivered
            .extend(networks.iter().map(|n| n.power_delivered(current_tick)));

        // Increment tick counter for metrics
        self.batch_metrics.ticks_executed += 1;

        // Take schedule out of self to iterate by reference without cloning layers.
        // This avoids cloning BatchLayer (3 Vecs + Vec<BatchStep>) per layer per tick.
        let schedule = std::mem::take(&mut self.batch_schedule);

        for (layer_idx, layer) in schedule.layers.iter().enumerate() {
            let _layer_span = tracing::trace_span!("execute_layer", layer_idx).entered();
            for step in &layer.steps {
                self.execute_batch_step(
                    step,
                    current_tick,
                    layer,
                    &schedule.scc_blocks,
                    networks,
                    &due_factory_set,
                    &due_belt_set,
                    &due_router_set,
                );
            }
        }

        // Put the schedule back (preserves heap allocations for next tick)
        self.batch_schedule = schedule;
    }

    /// Execute a single batch step.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_batch_step(
        &mut self,
        step: &BatchStep,
        current_tick: Ticks,
        layer: &BatchLayer,
        scc_blocks: &[SccBlock],
        networks: &[&PowerNetwork],
        due_factory_set: &FixedBitSet,
        due_belt_set: &FixedBitSet,
        due_router_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("execute_batch_step").entered();
        match *step {
            BatchStep::BeltBatch(idx) => {
                if let Some(batch) = layer.belt_batches.get(idx) {
                    self.execute_belt_batch(batch, current_tick, due_belt_set);
                }
            }
            BatchStep::FactoryBatch(idx) => {
                if let Some(batch) = layer.factory_batches.get(idx) {
                    self.execute_factory_batch(batch, current_tick, networks, due_factory_set);
                }
            }
            BatchStep::RouterBatch(idx) => {
                if let Some(batch) = layer.router_batches.get(idx) {
                    self.execute_router_batch(batch, current_tick, due_router_set);
                }
            }
            BatchStep::Storage(sid) => self.execute_storage(sid, current_tick),
            BatchStep::Scalar(step) => self.run_step_scalar(
                step,
                current_tick,
                networks,
                due_factory_set,
                due_belt_set,
                due_router_set,
            ),
            BatchStep::SccBlock(idx) => {
                if let Some(block) = scc_blocks.get(idx) {
                    self.execute_scc_block(
                        block,
                        current_tick,
                        networks,
                        due_factory_set,
                        due_belt_set,
                        due_router_set,
                    );
                }
            }
        }
    }

    /// Execute an SCC block (cycle in dependency graph).
    pub(super) fn execute_scc_block(
        &mut self,
        block: &SccBlock,
        current_tick: Ticks,
        networks: &[&PowerNetwork],
        due_factory_set: &FixedBitSet,
        due_belt_set: &FixedBitSet,
        due_router_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("execute_scc_block").entered();
        for step in &block.steps {
            match *step {
                BatchStep::BeltBatch(idx) => {
                    if let Some(batch) = block.belt_batches.get(idx) {
                        self.execute_belt_batch(batch, current_tick, due_belt_set);
                    }
                }
                BatchStep::FactoryBatch(idx) => {
                    if let Some(batch) = block.factory_batches.get(idx) {
                        self.execute_factory_batch(batch, current_tick, networks, due_factory_set);
                    }
                }
                BatchStep::RouterBatch(idx) => {
                    if let Some(batch) = block.router_batches.get(idx) {
                        self.execute_router_batch(batch, current_tick, due_router_set);
                    }
                }
                BatchStep::Storage(sid) => self.execute_storage(sid, current_tick),
                BatchStep::Scalar(step) => {
                    self.batch_metrics.scc_components_total += 1;
                    self.batch_metrics.scc_components_scalar += 1;
                    self.run_step_scalar(
                        step,
                        current_tick,
                        networks,
                        due_factory_set,
                        due_belt_set,
                        due_router_set,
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
        due_belt_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("execute_belt_batch").entered();
        // Filter to only due belts (from drain_due_belts at tick start)
        let filter_due_span = tracing::trace_span!("filter_due_belts").entered();
        let due_belts: Vec<BeltId> = batch
            .ids
            .iter()
            .copied()
            .filter(|bid| due_belt_set.contains(bid.idx()))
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
            current_tick,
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

        // Wake downstream components from advance results (for next tick)
        // First collect wake targets to avoid borrowing issues
        let next_tick = current_tick + 1;
        let wake_targets: Vec<(Option<GraphNode>, Option<GraphNode>)> = advance_results
            .iter()
            .map(|(bid, result)| {
                if let Some(&edge_idx) = self
                    .belt_to_graph_edge
                    .get(bid.idx())
                    .filter(|&&v| v != NO_EDGE)
                    && let Some(edge) = self.graph_edges.get(edge_idx)
                {
                    let front_target = if result.item_newly_at_front {
                        edge.wake_on_front_item()
                    } else {
                        None
                    };
                    let back_target = if result.space_newly_at_back {
                        edge.wake_on_back_space()
                    } else {
                        None
                    };
                    return (front_target, back_target);
                }
                (None, None)
            })
            .collect();

        for (front_target, back_target) in wake_targets {
            if let Some(node) = front_target {
                self.wake_graph_node(node, next_tick);
                self.batch_metrics.wake_events_emitted += 1;
            }
            if let Some(node) = back_target {
                self.wake_graph_node(node, next_tick);
                self.batch_metrics.wake_events_emitted += 1;
            }
        }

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
            self.execute_belt_io_batch(&io_belts, current_tick);
        }
    }

    /// Execute a batch of belts that need I/O (endpoint interactions).
    ///
    /// This is optimized for batch execution by:
    /// 1. Pre-gathering edge indices and buffer refs (avoids HashMap lookups and
    ///    GraphEdge clones in hot loop)
    /// 2. Running I/O in a tight loop with single tracing span
    /// 3. Batching post-I/O operations (wake scheduling, mark_computed)
    /// 4. Batching wake propagation
    pub(super) fn execute_belt_io_batch(&mut self, belt_ids: &[BeltId], current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_belt_io_batch", count = belt_ids.len()).entered();

        // Phase 1: Pre-gather edge indices and buffer refs to avoid HashMap lookups
        // and GraphEdge clones in the hot loop. Only the BufferRef pair is needed for
        // endpoint resolution; wake propagation in Phase 4 re-reads graph_edges cheaply.
        let pre_gathered: Vec<(Option<usize>, Option<BufferRef>, Option<BufferRef>)> = {
            let _gather_span = tracing::trace_span!("pre_gather_edge_data").entered();
            belt_ids
                .iter()
                .map(|bid| {
                    let edge_idx = self
                        .belt_to_graph_edge
                        .get(bid.idx())
                        .copied()
                        .filter(|&v| v != NO_EDGE);
                    let (from_buf, to_buf) = edge_idx
                        .and_then(|idx| self.graph_edges.get(idx))
                        .map(|e| (e.from_buffer(), e.to_buffer()))
                        .unwrap_or((None, None));
                    (edge_idx, from_buf, to_buf)
                })
                .collect()
        };

        // Phase 2: Run I/O for each belt, collecting results
        // This is the unavoidably scalar part - each belt has different endpoints
        self.belt_io_results.clear();
        {
            let _io_span = tracing::trace_span!("belt_io_loop", count = belt_ids.len()).entered();
            let mut belts_with_endpoints = 0u32;
            let mut belts_disconnected = 0u32;

            for (i, &belt_id) in belt_ids.iter().enumerate() {
                let (edge_idx, from_buf, to_buf) = pre_gathered[i];

                let has_endpoint = from_buf.is_some() || to_buf.is_some();
                if has_endpoint {
                    belts_with_endpoints += 1;
                } else {
                    belts_disconnected += 1;
                }

                let endpoints = endpoints_for_buffer_refs(
                    from_buf,
                    to_buf,
                    &mut self.connection_buffers,
                    &mut self.storages,
                );

                let last_computed_tick = self.belt_sleep_arrays.last_computed_tick(belt_id);
                let belt = match self.belts.get_mut(belt_id.idx()) {
                    Some(b) => b,
                    None => continue,
                };

                let result = belt.run_lazy(endpoints, current_tick, last_computed_tick);
                self.belt_io_results.push((belt_id, result, edge_idx));
            }

            tracing::trace!(
                belts_with_endpoints,
                belts_disconnected,
                "belt_io_loop summary"
            );
        }

        // Take ownership of results for Phase 3-4 (avoids borrow conflicts with &mut self)
        let results = std::mem::take(&mut self.belt_io_results);

        // Phase 3: Batch update wake scheduling and mark_computed
        // This avoids per-belt method call overhead
        {
            let _batch_span = tracing::trace_span!("batch_wake_update").entered();
            for &(belt_id, ref result, _) in &results {
                // Clear the one-shot wake that was just processed
                self.belt_sleep_arrays.clear_scheduled_wake(belt_id);
                // Schedule the next wake if provided
                if result.wake_at_tick != TICK_NEVER {
                    self.belt_sleep_arrays.wake(belt_id, result.wake_at_tick);
                }
                // Mark as computed
                self.belt_sleep_arrays.mark_computed(belt_id, current_tick);
            }
        }

        // Phase 4: Batch wake propagation
        // First collect all wake targets, then wake them (to avoid borrow conflicts)
        {
            let _wake_span = tracing::trace_span!("batch_wake_propagation").entered();
            let next_tick = current_tick + 1;

            // Collect wake targets
            let mut wake_targets: Vec<GraphNode> = Vec::new();
            for &(_, ref result, edge_idx) in &results {
                if let Some(idx) = edge_idx
                    && let Some(edge) = self.graph_edges.get(idx)
                {
                    // Wake downstream on transfer
                    if result.transferred
                        && let Some(ref to) = edge.to
                    {
                        match to.node() {
                            GraphNode::Factory(_)
                            | GraphNode::Storage(_)
                            | GraphNode::Router(_) => {
                                wake_targets.push(to.node());
                            }
                            GraphNode::StationSlot(_, _) => {}
                        }
                    }

                    // Wake downstream on item at front
                    if result.item_newly_at_front
                        && let Some(node) = edge.wake_on_front_item()
                    {
                        match node {
                            GraphNode::Factory(_)
                            | GraphNode::Storage(_)
                            | GraphNode::Router(_) => {
                                wake_targets.push(node);
                            }
                            GraphNode::StationSlot(_, _) => {}
                        }
                    }

                    // Wake upstream on space at back
                    if result.space_newly_at_back
                        && let Some(node) = edge.wake_on_back_space()
                    {
                        match node {
                            GraphNode::Factory(_)
                            | GraphNode::Storage(_)
                            | GraphNode::Router(_) => {
                                wake_targets.push(node);
                            }
                            GraphNode::StationSlot(_, _) => {}
                        }
                    }
                }
            }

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
        due_factory_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("execute_factory_batch").entered();

        // Filter to only due factories (from drain_due_factories at tick start)
        let filter_due_span = tracing::trace_span!("filter_due_factories").entered();
        let due_factories: Vec<FactoryId> = batch
            .ids
            .iter()
            .copied()
            .filter(|fid| due_factory_set.contains(fid.idx()))
            .collect();
        filter_due_span.exit();

        if due_factories.is_empty() {
            return;
        }

        // === Phase 0: Fast-forward mid-cycle factories ===
        // Catch up factories that have been sleeping by advancing their remaining ticks.
        // Reuse self.network_power_delivered (cached by World before run()) instead of
        // recomputing from networks per batch.
        let fast_forward_span = tracing::trace_span!("fast_forward_mid_cycle").entered();
        let ff_result = self.factory_arrays.fast_forward_mid_cycle_batch(
            &due_factories,
            current_tick,
            &self.network_power_delivered,
        );
        if ff_result.processed > 0 {
            self.batch_metrics.simd_factories_processed += ff_result.processed as u64;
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
        let mut completing_this_tick: Vec<FactoryId> = Vec::new();
        let mut already_idle: Vec<FactoryId> = Vec::new();
        let mut mid_cycle: Vec<FactoryId> = Vec::new();
        let mut no_power: Vec<FactoryId> = Vec::new();
        let mut mid_cycle_with_sat: Vec<(FactoryId, u64)> = Vec::new();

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
                    .get(network_id.0)
                    .copied()
                    .unwrap_or(0)
            } else {
                0
            };

            if remaining == 0 {
                if satisfaction == 0 {
                    no_power.push(fid);
                } else if self.ff_completed_scratch.contains(fid.idx()) {
                    // Just completed via fast-forward — needs emission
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

            let tick_progress = (satisfaction >> crate::power::POWER_SHIFT) as Ticks;

            if remaining <= tick_progress {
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
        let mut result = self.process_completing_factories(&completing_this_tick, current_tick);

        // === Phase 2b: Process already-idle factories (skip emit → try consume) ===
        let idle_result = self.process_idle_factories(&already_idle, current_tick);
        result.merge(idle_result);

        self.batch_metrics.factories_emitted += result.emitted.len() as u64;
        self.batch_metrics.factories_starting += result.started.len() as u64;
        self.batch_metrics.factories_io_blocked += result.idle.len() as u64;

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

            if mid_cycle_result.simd_uniform {
                self.batch_metrics.simd_uniform_batches += 1;
                self.batch_metrics.simd_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            } else if mid_cycle_result.simd_variable {
                self.batch_metrics.simd_variable_batches += 1;
                self.batch_metrics.simd_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            } else if mid_cycle_result.factories_processed > 0 {
                self.batch_metrics.scalar_small_batches += 1;
                self.batch_metrics.scalar_factories_processed +=
                    mid_cycle_result.factories_processed as u64;
            }
        }

        // === Phase 4: Power reporting + wake propagation ===
        let next_tick = current_tick + 1;

        // Report power online for factories that started
        for &fid in &result.started {
            let power_info = self
                .factory_arrays
                .config(fid)
                .and_then(|config| config.network_id.map(|nid| (nid, config.power_role)));
            if let Some((network_id, power_role)) = power_info
                && !self.factory_arrays.is_online(fid)
            {
                self.factory_arrays.set_online(fid, true);
                if let Some(network) = networks.get(network_id.0) {
                    match power_role {
                        PowerRole::Producer { watts } => network.report_capacity_online(watts),
                        PowerRole::Consumer { watts } => network.report_consumer_online(watts),
                        PowerRole::None => {}
                    }
                }
            }
        }

        // Report power offline for idle factories (output-blocked or input-blocked)
        for &fid in &result.idle {
            let power_info = self
                .factory_arrays
                .config(fid)
                .and_then(|config| config.network_id.map(|nid| (nid, config.power_role)));
            if let Some((network_id, power_role)) = power_info
                && self.factory_arrays.is_online(fid)
            {
                self.factory_arrays.set_online(fid, false);
                if let Some(network) = networks.get(network_id.0) {
                    match power_role {
                        PowerRole::Producer { watts } => network.report_capacity_offline(watts),
                        PowerRole::Consumer { watts } => network.report_consumer_offline(watts),
                        PowerRole::None => {}
                    }
                }
            }
        }

        // Wake downstream belts for factories that emitted
        let wake_downstream_span = tracing::trace_span!("wake_downstream_belts").entered();
        let factory_to_downstream = &self.factory_to_downstream_belts;
        let factory_to_upstream = &self.factory_to_upstream_belts;
        let belt_sleep = &mut self.belt_sleep_arrays;
        let metrics = &mut self.batch_metrics;

        for &fid in &result.emitted {
            if let Some(belts) = factory_to_downstream.get(fid.idx()) {
                for &belt in belts {
                    belt_sleep.wake(belt, next_tick);
                    metrics.wake_events_emitted += 1;
                    metrics.belts_event_wakes += 1;
                }
            }
        }
        wake_downstream_span.exit();

        // Wake upstream belts for factories that started (may pull more items)
        let wake_upstream_span = tracing::trace_span!("wake_upstream_belts").entered();
        for &fid in &result.started {
            if let Some(belts) = factory_to_upstream.get(fid.idx()) {
                for &belt in belts {
                    belt_sleep.wake(belt, next_tick);
                    metrics.wake_events_emitted += 1;
                    metrics.belts_event_wakes += 1;
                }
            }
        }
        wake_upstream_span.exit();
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
    ) -> CompletedFactoriesResult {
        let _span = tracing::trace_span!("process_completing_factories").entered();

        if completing.is_empty() {
            return CompletedFactoriesResult::default();
        }

        // Step A: Check output space and partition
        let mut can_emit: Vec<FactoryId> = Vec::with_capacity(completing.len());
        let mut output_blocked: Vec<FactoryId> = Vec::new();

        for &fid in completing {
            // has_output_space returns false for NoRecipe, so they land in output_blocked
            if self
                .factory_arrays
                .has_output_space(fid, &self.connection_buffers)
            {
                can_emit.push(fid);
            } else {
                output_blocked.push(fid);
            }
        }

        // Step B: Emit outputs for factories with space
        let emitted = if !can_emit.is_empty() {
            self.factory_arrays.emit_outputs_batch(
                &can_emit,
                current_tick,
                &mut self.connection_buffers,
            )
        } else {
            Vec::new()
        };

        // Step C: Check input availability on emitted factories
        let mut can_start: Vec<FactoryId> = Vec::with_capacity(emitted.len());
        let mut input_blocked: Vec<FactoryId> = Vec::new();

        for &fid in &emitted {
            if self
                .factory_arrays
                .has_inputs_available(fid, &self.connection_buffers)
            {
                can_start.push(fid);
            } else {
                input_blocked.push(fid);
            }
        }

        // Step D: Consume inputs and start new cycle
        let started = if !can_start.is_empty() {
            self.factory_arrays.consume_start_batch(
                &can_start,
                current_tick,
                &mut self.connection_buffers,
            )
        } else {
            Vec::new()
        };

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
    ) -> CompletedFactoriesResult {
        let _span = tracing::trace_span!("process_idle_factories").entered();

        if idle_factories.is_empty() {
            return CompletedFactoriesResult::default();
        }

        // Check if factory can start (both inputs and outputs for the new cycle)
        let mut can_start: Vec<FactoryId> = Vec::with_capacity(idle_factories.len());
        let mut still_blocked: Vec<FactoryId> = Vec::new();

        for &fid in idle_factories {
            if self
                .factory_arrays
                .can_start_cycle_from_config(fid, &self.connection_buffers)
            {
                can_start.push(fid);
            } else {
                still_blocked.push(fid);
            }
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
        due_router_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("execute_router_batch").entered();

        // Filter to only due routers (from drain_due_routers at tick start)
        // Note: drain_due_routers already cleared wake_at_tick, so we check set membership
        let filter_due_span = tracing::trace_span!("filter_due_routers").entered();
        let due_routers: Vec<RouterId> = batch
            .ids
            .iter()
            .copied()
            .filter(|rid| due_router_set.contains(rid.idx()))
            .collect();
        filter_due_span.exit();

        if due_routers.is_empty() {
            return;
        }

        // Note: wake_at_tick was already cleared by drain_due_routers

        // === Phase 1: Classify using RouterArrays::classify_batch() ===
        let classify_routers_span = tracing::trace_span!("classify_routers").entered();
        let classified = self.router_arrays.classify_batch(
            &due_routers,
            |_rid| true, // All routers in a batch are batchable by definition
            &self.connection_buffers,
        );
        classify_routers_span.exit();

        // Record metrics
        self.batch_metrics.routers_has_work += classified.has_work.len() as u64;
        self.batch_metrics.routers_no_work += classified.no_work.len() as u64;
        self.batch_metrics.routers_scalar += classified.needs_scalar.len() as u64;

        let batch_size = classified.has_work.len();
        if batch_size > 0 {
            self.batch_metrics.batches_executed += 1;
            self.batch_metrics.total_batch_size += batch_size as u64;
            self.batch_metrics.max_batch_size = self.batch_metrics.max_batch_size.max(batch_size);
            if batch_size == 1 {
                self.batch_metrics.single_element_batches += 1;
            }
        }
        self.batch_metrics.components_executed += due_routers.len() as u64;

        // === Phase 2: Execute by classification ===
        // (No special handling for no_work - wake already cleared above)

        // 2. Has work → should be empty (all routers classify as NoWork or NeedsScalar)
        debug_assert!(
            classified.has_work.is_empty(),
            "has_work should be empty (routers only classify as NoWork or NeedsScalar)"
        );

        // 3. Needs scalar → run buffer-based routing
        for &rid in &classified.needs_scalar {
            self.run_router_scalar(rid, 0, current_tick);
        }
    }

    /// Execute a storage.
    ///
    /// Storages are passive containers. Instead of waking neighbors every tick,
    /// we only wake on state transitions:
    /// - **empty → non-empty**: wake downstream belts (they can now pull items)
    /// - **full → non-full**: wake upstream belts (they can now push items)
    pub(super) fn execute_storage(&mut self, storage_id: StorageId, _current_tick: Ticks) {
        let storage = &mut self.storages[storage_id.idx()];
        let wake_downstream = storage.became_non_empty();
        let wake_upstream = storage.became_non_full();
        storage.clear_transition_flags();

        if !wake_downstream && !wake_upstream {
            return;
        }

        self.batch_metrics.components_executed += 1;
        let sid_idx = storage_id.idx();
        let next_tick = self.current_tick + 1;

        if wake_downstream
            && let Some(downstream_belts) = self.storage_to_downstream_belts.get(sid_idx)
        {
            for &belt_id in downstream_belts {
                // Skip waking full belts - they can't pull anything anyway
                if let Some(belt) = self.belts.get(belt_id.idx())
                    && belt.is_full()
                {
                    continue;
                }
                self.belt_sleep_arrays.wake(belt_id, next_tick);
                self.batch_metrics.belts_event_wakes += 1;
            }
        }

        if wake_upstream && let Some(upstream_belts) = self.storage_to_upstream_belts.get(sid_idx) {
            for &belt_id in upstream_belts {
                self.belt_sleep_arrays.wake(belt_id, next_tick);
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
    }
}
