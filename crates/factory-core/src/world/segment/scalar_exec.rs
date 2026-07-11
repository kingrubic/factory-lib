//! Scalar execution methods for Segment.
//!
//! Contains scalar fallback execution for belts, factories, routers, and nodes
//! when batch execution is not applicable.

use crate::execution::ExecutionStep;
use crate::logistics::{BufferRef, SlotLimitConfigRegistry, StackSizeConfig};
use crate::power::PowerNetwork;
use crate::utils::{PackedBitmap, WakeableArrays};
use crate::world::graph::GraphNode;
use factory_types::{BeltId, FactoryId, NodeId, PortId, PowerRole, RouterId, Ticks};

use super::NO_EDGE;

use super::Segment;
use super::endpoints_for_buffer_refs;

impl Segment {
    /// Scalar fallback for a single execution step.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_step_scalar(
        &mut self,
        step: ExecutionStep,
        current_tick: Ticks,
        networks: &[&PowerNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
        due_factory_set: &PackedBitmap,
        due_belt_set: &PackedBitmap,
        due_router_set: &PackedBitmap,
    ) {
        let _span = tracing::trace_span!("run_step_scalar").entered();

        // Check if component is due to run (was collected by drain_due_* at tick start)
        let is_due = match step {
            ExecutionStep::Node(graph_node) => match graph_node {
                GraphNode::Factory(fid) => due_factory_set.get(fid.idx()),
                GraphNode::Router(rid) => due_router_set.get(rid.idx()),
                GraphNode::Storage(_) => true, // Storages are passive, always run if in order
                GraphNode::Port(_) => false,   // Handled at Universe level
            },
            ExecutionStep::Belt(bid) => due_belt_set.get(bid.idx()),
        };

        if !is_due {
            return;
        }

        // Note: wake_at_tick was already cleared by drain_due_* for all component types

        self.batch_metrics.components_executed += 1;
        self.batch_metrics.scalar_fallbacks += 1;

        match step {
            ExecutionStep::Node(graph_node) => {
                self.run_graph_node_scalar(
                    graph_node,
                    current_tick,
                    0,
                    networks,
                    slot_limit_registry,
                );
            }
            ExecutionStep::Belt(belt_id) => {
                self.run_belt_scalar(
                    belt_id,
                    current_tick,
                    0,
                    stack_size_config,
                    slot_limit_registry,
                );
            }
        }
    }

    /// Runs a single node (factory or storage) for scalar fallback.
    pub(super) fn run_node_scalar(
        &mut self,
        node_id: NodeId,
        current_tick: Ticks,
        _order_idx: usize,
        networks: &[&PowerNetwork],
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = tracing::trace_span!("run_node_scalar").entered();
        match node_id {
            NodeId::Factory(factory_id) => {
                self.run_factory_scalar(factory_id, current_tick, networks, slot_limit_registry);
            }
            NodeId::Storage(storage_id) => {
                let _storage_span = tracing::trace_span!("run_storage_scalar").entered();
                self.wake_storage_neighbors(storage_id, current_tick);
            }
            NodeId::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            }) => {
                self.execute_port_slot(slot_bank_id, slot_id, current_tick, slot_limit_registry);
            }
            NodeId::Router(_) => {
                // Routers are executed separately via run_routers, not through run_node_scalar
            }
        }
    }

    /// Runs a single belt for scalar fallback.
    pub(super) fn run_belt_scalar(
        &mut self,
        belt_id: BeltId,
        current_tick: Ticks,
        _order_idx: usize,
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        let _span = tracing::trace_span!("run_belt_scalar").entered();
        // Find the graph edge for this belt to get endpoints (using unified graph model).
        // Extract only buffer refs to avoid cloning the full GraphEdge.
        let graph_edge_idx = self
            .belt_to_graph_edge
            .get(belt_id.idx())
            .copied()
            .filter(|&v| v != NO_EDGE);
        let (from_buf, to_buf) = graph_edge_idx
            .and_then(|idx| self.graph_edges.get(idx))
            .map(|e| (e.from_buffer(), e.to_buffer()))
            .unwrap_or((None, None));

        let endpoints = endpoints_for_buffer_refs(
            from_buf,
            to_buf,
            &mut self.connection_buffers,
            self.storages.items_mut(),
            stack_size_config,
            slot_limit_registry,
        );

        // Run the belt (computes elapsed ticks from BeltSleepArrays' last_computed_tick)
        let last_computed_tick = self.belt_sleep_arrays.last_computed_tick(belt_id);
        let belt = match self.belts.get_mut(belt_id.idx()) {
            Some(b) => b,
            None => return,
        };

        let mut result = belt.run_lazy(endpoints, current_tick, last_computed_tick);

        // Check output buffer wake threshold (buffer still in cache from belt pull)
        if result.back_consumed
            && let Some(BufferRef::Buffer(buf_id)) = from_buf
        {
            result.back_threshold_crossed = self
                .connection_buffers
                .check_and_clear_output_wake_threshold(buf_id);
        }

        // Check input buffer wake threshold (buffer still in cache from belt push)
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

        self.belt_sleep_arrays.reschedule_after_execution(
            belt_id,
            result.wake_at_tick,
            current_tick,
        );

        // Wake downstream/upstream based on state changes.
        // Extract wake targets from graph_edges first, then wake (avoids borrow conflict).
        let wake_targets = graph_edge_idx
            .and_then(|idx| self.graph_edges.get(idx))
            .map(|edge| {
                // Transfer wake: suppress when input threshold is active
                let downstream = if result.transferred && !result.front_has_threshold {
                    edge.to.as_ref().map(|e| e.node())
                } else {
                    None
                };
                let front_item = if result.item_newly_at_front {
                    edge.wake_on_front_item()
                } else {
                    None
                };
                let back_space = if result.space_newly_at_back {
                    edge.wake_on_back_space()
                } else {
                    None
                };
                // Extract wake_on_back_space for threshold/fallback wakes
                let back_space_for_threshold = if result.back_consumed {
                    edge.wake_on_back_space()
                } else {
                    None
                };
                // Extract wake_on_transfer for input threshold wakes
                let front_for_threshold = if result.front_threshold_crossed {
                    edge.to.as_ref().map(|e| e.node())
                } else {
                    None
                };
                (
                    downstream,
                    front_item,
                    back_space,
                    back_space_for_threshold,
                    front_for_threshold,
                )
            });

        if let Some((
            downstream,
            front_item,
            back_space,
            back_space_for_threshold,
            front_for_threshold,
        )) = wake_targets
        {
            let next_tick = current_tick + 1;

            // If transferred items (no input threshold active), wake downstream consumer
            if let Some(node) = downstream {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::Port(_) => {} // Handled at Universe level
                }
            }

            // If item newly at front, always wake downstream (rare state transition)
            if let Some(node) = front_item {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::Port(_) => {} // Handled at Universe level
                }
            }

            // If space newly at back, wake upstream producer
            if let Some(node) = back_space {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::Port(_) => {} // Handled at Universe level
                }
            }

            // Threshold-based output wake (common case, O(1)).
            // Skip if space_newly_at_back already woke the same node above.
            if result.back_threshold_crossed
                && !result.space_newly_at_back
                && let Some(node) = back_space_for_threshold
            {
                self.wake_graph_node(node, next_tick);
            }

            // Threshold-based input wake.
            // Skip if item_newly_at_front already woke the same node above.
            if let Some(node) = front_for_threshold
                && !result.item_newly_at_front
            {
                self.wake_graph_node(node, next_tick);
            }
        }
    }

    /// Runs a single router for scalar fallback.
    /// Note: wake_at_tick is already cleared by drain_due_routers at tick start.
    pub(super) fn run_router_scalar(
        &mut self,
        router_id: RouterId,
        _order_idx: usize,
        current_tick: Ticks,
    ) {
        let _span = tracing::trace_span!("run_router_scalar").entered();
        // Execute buffer-based routing
        self.run_router_buffer_scalar(router_id, current_tick);
    }

    /// Runs a router using the buffer-based model (graph-unified).
    pub(super) fn run_router_buffer_scalar(&mut self, router_id: RouterId, current_tick: Ticks) {
        // Check if there's any work to do
        if !self
            .router_arrays
            .any_input_buffer_has_item(router_id, &self.connection_buffers)
            || !self
                .router_arrays
                .any_output_buffer_has_space(router_id, &self.connection_buffers)
        {
            return;
        }

        // Execute buffer-based routing
        let routed = self
            .router_arrays
            .execute_buffer_routing(router_id, &mut self.connection_buffers);

        // If items were routed, wake downstream belts (router filled output buffers)
        // and upstream belts (router consumed from input buffers, freeing space).
        // Uses disjoint field borrows: router_to_*_belts are read-only while
        // belt_sleep_arrays and batch_metrics are mutated independently.
        if routed {
            let rid_idx = router_id.idx();
            let next_tick = current_tick + 1;
            // Disjoint field borrows so wake can fold the cache dirty
            // mark in alongside the schedule.
            let belt_sleep_arrays = &mut self.belt_sleep_arrays;
            let router_arrays = &mut self.router_arrays;
            let cache_tracking = &mut self.cache_tracking;
            // Re-arm the router itself for the next tick. Its adjacent belts
            // are woken below; without also waking the router, a feed belt
            // short enough to hold one item at a time only pushes into the
            // input buffer on alternate ticks, phase-locking the router to a
            // half-duty cycle (it lands on a full output the intervening
            // ticks and early-returns). The self-wake keeps the router due on
            // the tick the freed input is re-pushed. It is min-wins, so a
            // same-tick feed-belt push wake for the same slot pre-empts it —
            // in a saturated push-driven groove this is a silent no-op and
            // records no wake. (Kept in lockstep with the batch path in
            // `execute_router_batch`.)
            router_arrays.wake(router_id, next_tick, Some(cache_tracking));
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

    /// Runs a single factory for scalar fallback, including fluid logic.
    ///
    /// Mirrors the batch path's fluid handling: gates idle factories on fluid
    /// availability, deposits fluid outputs after production, and consumes
    /// fluid inputs / reports online-offline transitions.
    fn run_factory_scalar(
        &mut self,
        factory_id: FactoryId,
        current_tick: Ticks,
        networks: &[&PowerNetwork],
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        use super::batch_exec::{
            collect_fluid_production_online, collect_fluid_reports_offline,
            collect_fluid_reports_online, consume_fluid_inputs, deposit_fluid_outputs,
            has_fluid_inputs, has_fluid_output_space,
        };

        let _factory_span = tracing::trace_span!("run_factory_scalar").entered();

        // Check power satisfaction — if 0, factory makes no progress.
        let satisfaction = self.factory_satisfaction(factory_id);
        if satisfaction == 0 {
            return;
        }

        // For idle factories, gate on fluid buffer availability and research cap
        // before calling run_lazy. This prevents starting a cycle without the
        // required fluids or when research is capped.
        let remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        let research_blocked = self.is_research_blocked(factory_id);
        if remaining == 0 {
            // Flush consumer buffers so has_fluid_inputs sees current levels
            {
                let consumer_ids = self.factory_arrays.fluid_consumer_ids(factory_id);
                if !consumer_ids.is_empty() {
                    self.fluid_buffers.flush_consumers(
                        consumer_ids,
                        &self.fluid_delivered,
                        &mut self.delivery_fill_totals,
                    );
                }
            }

            let fluid_input_ok =
                has_fluid_inputs(&self.factory_arrays, &self.fluid_buffers, factory_id);
            let fluid_output_ok =
                has_fluid_output_space(&self.factory_arrays, &self.fluid_buffers, factory_id);
            if !fluid_input_ok || !fluid_output_ok || research_blocked {
                // Can't start — handle offline transition if needed.
                if self.factory_arrays.is_online(factory_id) {
                    self.factory_arrays.set_online(factory_id, false);
                    // Report power offline (mirrors run_lazy's idle path)
                    if let Some(config) = self.factory_arrays.config(factory_id)
                        && let Some(network_id) = config.network_id
                        && let Some(network) = networks.get(network_id.0 as usize)
                    {
                        match config.power_role {
                            PowerRole::Producer { power } => network.report_capacity_offline(power),
                            PowerRole::Consumer { power } => network.report_consumer_offline(power),
                            PowerRole::None => {}
                        }
                    }
                    // Report fluid offline
                    collect_fluid_reports_offline(
                        &self.factory_arrays,
                        &self.fluid_buffers,
                        &[factory_id],
                        &mut self.fluid_production_reported,
                        &mut self.fluid_reports,
                    );
                    // Sync consumer delivery counters so the factory doesn't get
                    // phantom fluid credit for delivery during the offline period.
                    for &cid in self.factory_arrays.fluid_consumer_ids(factory_id) {
                        self.fluid_buffers
                            .sync_consumer_delivery(cid, &self.fluid_delivered);
                    }
                }
                // Schedule wake based on which fluid resource is blocking
                if !fluid_input_ok {
                    // Predict when consumer buffers will reach vpc threshold
                    let predicted_ticks = {
                        let cids = self.factory_arrays.fluid_consumer_ids(factory_id);
                        if cids.is_empty() {
                            None
                        } else {
                            self.fluid_buffers
                                .predict_fill_ticks(cids, &self.fluid_satisfactions)
                        }
                    };
                    if let Some(ticks) = predicted_ticks
                        && ticks > 0
                    {
                        self.factory_arrays.wake(
                            factory_id,
                            current_tick + ticks,
                            Some(&mut self.cache_tracking),
                        );
                    }
                    // Set fluid consumer wake thresholds for targeted broadcast
                    self.factory_arrays
                        .set_fluid_consumer_wake_thresholds(factory_id, &mut self.fluid_buffers);
                }
                if !fluid_output_ok {
                    // Predict when producer buffers will have space based on pool drain rate
                    let pids = self.factory_arrays.fluid_producer_ids(factory_id);
                    if !pids.is_empty()
                        && let Some(ticks) = self
                            .fluid_buffers
                            .predict_drain_ticks(pids, &self.fluid_pool_drain_rates)
                        && ticks > 0
                    {
                        self.factory_arrays.wake(
                            factory_id,
                            current_tick + ticks,
                            Some(&mut self.cache_tracking),
                        );
                    }
                    // Set fluid producer wake thresholds for targeted broadcast
                    self.factory_arrays
                        .set_fluid_producer_wake_thresholds(factory_id, &mut self.fluid_buffers);
                }
                return;
            }
        }

        // Capture online state for fluid transition detection
        let was_online = self.factory_arrays.is_online(factory_id);

        // Run factory with power-scaled efficiency
        let power_delivered = self.factory_power_delivered(factory_id);
        let produced = self.factory_arrays.run_lazy(
            factory_id,
            current_tick,
            satisfaction,
            power_delivered,
            networks,
            &mut self.connection_buffers,
            slot_limit_registry,
            research_blocked,
        );

        // Deposit fluid outputs if factory completed a cycle
        if produced {
            deposit_fluid_outputs(&self.factory_arrays, &mut self.fluid_buffers, &[factory_id]);
            // Report deferred fluid production online for first-time emitters
            collect_fluid_production_online(
                &self.factory_arrays,
                &self.fluid_buffers,
                &[factory_id],
                &mut self.fluid_production_reported,
                &mut self.fluid_reports,
            );

            // Accumulate research points for completed cycle
            if let Some(config) = self.factory_arrays.config(factory_id) {
                for contrib in config.research_contributions() {
                    *self
                        .research_counters
                        .entry(contrib.research_type)
                        .or_insert(0) += contrib.amount as u64;
                }
            }
        }

        // Consume fluid inputs on every cycle start (not just transitions).
        // A factory starts a new cycle when it was idle and run_lazy succeeded.
        // run_lazy only calls consume_inputs when remaining was 0.
        let factory_started_cycle = remaining == 0 && produced;
        if factory_started_cycle {
            consume_fluid_inputs(&self.factory_arrays, &mut self.fluid_buffers, &[factory_id]);
            self.factory_arrays
                .clear_fluid_consumer_wake_thresholds(factory_id, &mut self.fluid_buffers);
            self.factory_arrays
                .clear_fluid_producer_wake_thresholds(factory_id, &mut self.fluid_buffers);
        }

        // run_lazy only toggles is_online for powered factories (guarded by
        // network_id). Fluid-only factories need the toggle here so their
        // rates are reported correctly. The conditions are idempotent with
        // run_lazy's own toggles, so powered factories are unaffected.
        if factory_started_cycle && !self.factory_arrays.is_online(factory_id) {
            self.factory_arrays.set_online(factory_id, true);
        } else if remaining == 0 && !produced && self.factory_arrays.is_online(factory_id) {
            // Factory was idle (remaining==0), failed to start (!produced) →
            // going offline. For powered factories run_lazy already cleared
            // is_online, so the guard is false and this is a no-op.
            self.factory_arrays.set_online(factory_id, false);
        }

        // Handle fluid online/offline transitions (rate reporting only)
        let is_online = self.factory_arrays.is_online(factory_id);
        if !was_online && is_online {
            collect_fluid_reports_online(
                &self.factory_arrays,
                &self.fluid_buffers,
                &[factory_id],
                &mut self.fluid_reports,
            );
        } else if was_online && !is_online {
            collect_fluid_reports_offline(
                &self.factory_arrays,
                &self.fluid_buffers,
                &[factory_id],
                &mut self.fluid_production_reported,
                &mut self.fluid_reports,
            );
        }

        // Wake downstream/upstream belts if produced
        if produced {
            let next_tick = current_tick + 1;
            let belt_sleep_arrays = &mut self.belt_sleep_arrays;
            let cache_tracking = &mut self.cache_tracking;
            for &belt_id in self.factory_to_downstream_belts.get(factory_id.idx()) {
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
            for &belt_id in self.factory_to_upstream_belts.get(factory_id.idx()) {
                belt_sleep_arrays.wake(belt_id, next_tick, Some(cache_tracking));
                self.batch_metrics.belts_event_wakes += 1;
            }
        }
    }

    /// Runs a single graph node for scalar fallback.
    /// Dispatches to the appropriate handler based on node type.
    pub(super) fn run_graph_node_scalar(
        &mut self,
        node: GraphNode,
        current_tick: Ticks,
        order_idx: usize,
        networks: &[&PowerNetwork],
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) {
        match node {
            GraphNode::Factory(fid) => self.run_node_scalar(
                NodeId::Factory(fid),
                current_tick,
                order_idx,
                networks,
                slot_limit_registry,
            ),
            GraphNode::Storage(sid) => self.run_node_scalar(
                NodeId::Storage(sid),
                current_tick,
                order_idx,
                networks,
                slot_limit_registry,
            ),
            GraphNode::Port(PortId {
                bank: slot_bank_id,
                slot: slot_id,
            }) => self.run_node_scalar(
                NodeId::Port(PortId {
                    bank: slot_bank_id,
                    slot: slot_id,
                }),
                current_tick,
                order_idx,
                networks,
                slot_limit_registry,
            ),
            GraphNode::Router(rid) => self.run_router_scalar(rid, order_idx, current_tick),
        }
    }
}

// =========================================================================
// Two-site router self-wake lockstep
// =========================================================================
//
// The router post-route self-wake lives at two sites that must stay in
// semantic lockstep: `run_router_buffer_scalar` (this file) and
// `execute_router_batch` (batch_exec.rs). Routers batch contiguously in
// normal shapes, so the scalar site is reached only via the
// `BatchStep::Scalar` fallback (non-contiguous / SCC-scalar runs) — rarely
// enough that no `Segment::run`-level fixture exercises it. This test drives both
// `pub(super)` sites directly from an identical pre-route state and asserts
// they produce the identical routing outcome, self-wake schedule, and
// adjacent-belt wake schedule.
#[cfg(test)]
mod router_two_site_lockstep {
    use crate::execution::BatchGroup;
    use crate::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, Stack};
    use crate::utils::PackedBitmap;
    use crate::utils::WakeableArrays;
    use crate::utils::builders::{EdgeSpec, Endpoint, RouterPortKind, SegmentBuilder};
    use crate::world::Segment;
    use factory_types::{BeltId, ItemType, RouterId};

    const ITEM: ItemType = 7;
    const T: crate::Ticks = 100;

    /// A minimal one-in/one-out router with seedable storage endpoints.
    fn build() -> Segment {
        let mut r = SlotLimitConfigRegistry::new();
        let store = r.add(SlotLimitConfig::new(u16::MAX));
        SegmentBuilder::new()
            .storage(10_000, store) // s0 source
            .storage(10_000, store) // s1 dest
            .edge(EdgeSpec::to_router(
                Endpoint::storage(0),
                0,
                RouterPortKind::RoundRobin,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
                Endpoint::storage(1),
            ))
            .build_with_registry(&r)
    }

    /// Put the router into a routable pre-state on `seg`: one item in the input
    /// buffer, output empty, router slot cleared (as `drain_due` leaves it at
    /// tick start).
    fn arm(seg: &mut Segment, rid: RouterId) {
        let input = seg.router_arrays.rr_input_connections(rid)[0];
        assert!(
            seg.connection_buffers
                .stack_buffer_put(input, Stack::new(ITEM, 1))
        );
        seg.router_arrays.clear_scheduled_wake(rid);
    }

    #[test]
    fn scalar_and_batch_router_paths_agree() {
        let rid = RouterId::new(0);
        let base = build();

        // Scalar site.
        let mut a = base.clone();
        arm(&mut a, rid);
        a.run_router_buffer_scalar(rid, T);

        // Batch site: a single-router batch with the router marked due.
        let mut b = base.clone();
        arm(&mut b, rid);
        let mut due = PackedBitmap::new(seg_router_capacity(&b));
        due.set(rid.idx());
        b.execute_router_batch(&BatchGroup::new(vec![rid]), T, &due);

        // Identical self-wake schedule — the load-bearing lockstep property.
        assert_eq!(
            a.router_arrays.get_wake_at_tick(rid),
            b.router_arrays.get_wake_at_tick(rid),
            "self-wake schedule identical across scalar and batch sites"
        );
        assert_eq!(
            a.router_arrays.get_wake_at_tick(rid),
            T + 1,
            "a successful route arms the self-wake for the next tick"
        );

        // Identical routing outcome: input drained, output filled.
        let input = a.router_arrays.rr_input_connections(rid)[0];
        let output = a.router_arrays.rr_output_connections(rid)[0];
        assert!(
            !a.connection_buffers.input_stack_has_item(input),
            "input routed"
        );
        assert_eq!(
            a.connection_buffers.input_stack_has_item(input),
            b.connection_buffers.input_stack_has_item(input),
            "input buffer state identical across sites"
        );
        assert!(
            !a.connection_buffers.output_stack_is_empty(output),
            "output filled"
        );
        assert_eq!(
            a.connection_buffers.output_stack_is_empty(output),
            b.connection_buffers.output_stack_is_empty(output),
            "output buffer state identical across sites"
        );

        // Identical adjacent-belt wake schedules.
        assert!(!a.belts().is_empty(), "the router has adjacent belts");
        for i in 0..a.belts().len() {
            let bid = BeltId::new(i as u16);
            assert_eq!(
                a.belt_sleep_arrays.get_wake_at_tick(bid),
                b.belt_sleep_arrays.get_wake_at_tick(bid),
                "belt {i} wake schedule identical across scalar and batch sites"
            );
        }
    }

    fn seg_router_capacity(seg: &Segment) -> usize {
        // Enough to index the single router; keep it small but non-zero.
        seg.router_arrays.len().max(1)
    }
}
