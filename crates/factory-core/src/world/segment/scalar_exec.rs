//! Scalar execution methods for Segment.
//!
//! Contains scalar fallback execution for belts, factories, routers, and nodes
//! when batch execution is not applicable.

use crate::execution::ExecutionStep;
use crate::power::PowerNetwork;
use crate::utils::WakeableArrays;
use crate::world::graph::GraphNode;
use factory_types::{BeltId, NodeId, RouterId, TICK_NEVER, Ticks};
use fixedbitset::FixedBitSet;

use super::Segment;
use super::endpoints_for_buffer_refs;

impl Segment {
    /// Scalar fallback for a single execution step.
    pub(super) fn run_step_scalar(
        &mut self,
        step: ExecutionStep,
        current_tick: Ticks,
        networks: &[&PowerNetwork],
        due_factory_set: &FixedBitSet,
        due_belt_set: &FixedBitSet,
        due_router_set: &FixedBitSet,
    ) {
        let _span = tracing::trace_span!("run_step_scalar").entered();

        // Check if component is due to run (was collected by drain_due_* at tick start)
        let is_due = match step {
            ExecutionStep::Node(graph_node) => match graph_node {
                GraphNode::Factory(fid) => due_factory_set.contains(fid.idx()),
                GraphNode::Router(rid) => due_router_set.contains(rid.idx()),
                GraphNode::Storage(_) => true, // Storages are passive, always run if in order
                GraphNode::StationSlot(_, _) => false, // Handled at World level
            },
            ExecutionStep::Belt(bid) => due_belt_set.contains(bid.idx()),
        };

        if !is_due {
            return;
        }

        // Note: wake_at_tick was already cleared by drain_due_* for all component types

        self.batch_metrics.components_executed += 1;
        self.batch_metrics.scalar_fallbacks += 1;

        match step {
            ExecutionStep::Node(graph_node) => {
                self.run_graph_node_scalar(graph_node, current_tick, 0, networks);
            }
            ExecutionStep::Belt(belt_id) => {
                self.run_belt_scalar(belt_id, current_tick, 0);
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
    ) {
        let _span = tracing::trace_span!("run_node_scalar").entered();
        match node_id {
            NodeId::Factory(factory_id) => {
                let _factory_span = tracing::trace_span!("run_factory_scalar").entered();
                // Check power satisfaction
                let satisfaction = self.factory_satisfaction(factory_id);
                if satisfaction == 0 {
                    // No power available - factory makes no progress
                    // It will be woken via wake_factories_on_network when power is restored
                    return;
                }

                // Collect both upstream and downstream belt IDs for wake
                let (upstream_belt_ids, downstream_belt_ids) =
                    self.collect_factory_belt_neighbors(factory_id);

                // Get power delivered for this factory's network
                let power_delivered = self.factory_power_delivered(factory_id);

                // Run the factory with satisfaction-based efficiency using buffer-based I/O
                let produced = self.factory_arrays.run_lazy(
                    factory_id,
                    current_tick,
                    satisfaction,
                    power_delivered,
                    networks,
                    &mut self.connection_buffers,
                );

                // If produced items, wake downstream belts for next tick.
                // Also wake upstream belts — the factory likely consumed inputs
                // (started a new cycle), freeing space in input buffers.
                if produced {
                    let next_tick = current_tick + 1;
                    for belt_id in downstream_belt_ids {
                        self.belt_sleep_arrays.wake(belt_id, next_tick);
                        self.batch_metrics.belts_event_wakes += 1;
                    }
                    for belt_id in upstream_belt_ids {
                        self.belt_sleep_arrays.wake(belt_id, next_tick);
                        self.batch_metrics.belts_event_wakes += 1;
                    }
                }
            }
            NodeId::Storage(storage_id) => {
                let _storage_span = tracing::trace_span!("run_storage_scalar").entered();
                // Event-driven storage wake: only wake neighbors on state transitions.
                let storage = &mut self.storages[storage_id.idx()];
                let wake_downstream = storage.became_non_empty();
                let wake_upstream = storage.became_non_full();
                storage.clear_transition_flags();

                if wake_downstream || wake_upstream {
                    let graph_node = GraphNode::Storage(storage_id);
                    let next_tick = current_tick + 1;

                    if wake_downstream {
                        let downstream_belts: Vec<BeltId> = self
                            .graph_edges
                            .iter()
                            .filter(|edge| {
                                edge.from
                                    .as_ref()
                                    .is_some_and(|f| f.node() == graph_node && f.kind().is_output())
                            })
                            .map(|edge| edge.belt)
                            .collect();

                        for belt_id in downstream_belts {
                            if let Some(belt) = self.belts.get(belt_id.idx())
                                && belt.is_full()
                            {
                                continue;
                            }
                            self.belt_sleep_arrays.wake(belt_id, next_tick);
                            self.batch_metrics.belts_event_wakes += 1;
                        }
                    }

                    if wake_upstream {
                        let upstream_belts: Vec<BeltId> = self
                            .graph_edges
                            .iter()
                            .filter(|edge| edge.to.as_ref().is_some_and(|t| t.node() == graph_node))
                            .map(|edge| edge.belt)
                            .collect();

                        for belt_id in upstream_belts {
                            self.belt_sleep_arrays.wake(belt_id, next_tick);
                            self.batch_metrics.belts_event_wakes += 1;
                        }
                    }
                }
            }
            NodeId::StationSlot(_, _) => {
                let _station_slot_span = tracing::trace_span!("run_station_slot_scalar").entered();
                // Station slots are handled at World level, not in segment execution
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
    ) {
        let _span = tracing::trace_span!("run_belt_scalar").entered();
        // Find the graph edge for this belt to get endpoints (using unified graph model).
        // Extract only buffer refs to avoid cloning the full GraphEdge.
        let graph_edge_idx = self
            .belt_to_graph_edge
            .get(belt_id.idx())
            .copied()
            .flatten();
        let (from_buf, to_buf) = graph_edge_idx
            .and_then(|idx| self.graph_edges.get(idx))
            .map(|e| (e.from_buffer(), e.to_buffer()))
            .unwrap_or((None, None));

        let endpoints = endpoints_for_buffer_refs(
            from_buf,
            to_buf,
            &mut self.connection_buffers,
            &mut self.storages,
        );

        // Run the belt (computes elapsed ticks from BeltSleepArrays' last_computed_tick)
        let last_computed_tick = self.belt_sleep_arrays.last_computed_tick(belt_id);
        let belt = match self.belts.get_mut(belt_id.idx()) {
            Some(b) => b,
            None => return,
        };

        let result = belt.run_lazy(endpoints, current_tick, last_computed_tick);

        // Schedule the next wake if provided (drain_due_belts already cleared the one-shot wake)
        if result.wake_at_tick != TICK_NEVER {
            self.belt_sleep_arrays.wake(belt_id, result.wake_at_tick);
        }

        // Mark the belt as computed
        self.belt_sleep_arrays.mark_computed(belt_id, current_tick);

        // Wake downstream/upstream based on state changes.
        // Extract wake targets from graph_edges first, then wake (avoids borrow conflict).
        let wake_targets = graph_edge_idx
            .and_then(|idx| self.graph_edges.get(idx))
            .map(|edge| {
                let downstream = if result.transferred {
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
                (downstream, front_item, back_space)
            });

        if let Some((downstream, front_item, back_space)) = wake_targets {
            let next_tick = current_tick + 1;

            // If transferred items, wake downstream consumer
            if let Some(node) = downstream {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::StationSlot(_, _) => {} // Handled at World level
                }
            }

            // If item newly at front, also wake downstream
            if let Some(node) = front_item {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::StationSlot(_, _) => {} // Handled at World level
                }
            }

            // If space newly at back, wake upstream producer
            if let Some(node) = back_space {
                match node {
                    GraphNode::Factory(_) | GraphNode::Storage(_) | GraphNode::Router(_) => {
                        self.wake_graph_node(node, next_tick);
                    }
                    GraphNode::StationSlot(_, _) => {} // Handled at World level
                }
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

        // Collect downstream and upstream belt IDs before executing (to avoid borrow issues)
        let mut downstream_belts: Vec<BeltId> = Vec::new();
        let mut upstream_belts: Vec<BeltId> = Vec::new();
        for edge in self.graph_edges.iter() {
            if let Some(ref from) = edge.from
                && let GraphNode::Router(rid) = from.node()
                && rid == router_id
            {
                downstream_belts.push(edge.belt);
            }
            if let Some(ref to) = edge.to
                && let GraphNode::Router(rid) = to.node()
                && rid == router_id
            {
                upstream_belts.push(edge.belt);
            }
        }

        // Execute buffer-based routing
        let routed = self
            .router_arrays
            .execute_buffer_routing(router_id, &mut self.connection_buffers);

        // If items were routed, wake downstream belts (router filled output buffers)
        // and upstream belts (router consumed from input buffers, freeing space).
        if routed {
            let next_tick = current_tick + 1;
            for belt_id in downstream_belts {
                self.belt_sleep_arrays.wake(belt_id, next_tick);
                self.batch_metrics.belts_event_wakes += 1;
            }
            for belt_id in upstream_belts {
                self.belt_sleep_arrays.wake(belt_id, next_tick);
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
    ) {
        match node {
            GraphNode::Factory(fid) => {
                self.run_node_scalar(NodeId::Factory(fid), current_tick, order_idx, networks)
            }
            GraphNode::Storage(sid) => {
                self.run_node_scalar(NodeId::Storage(sid), current_tick, order_idx, networks)
            }
            GraphNode::StationSlot(g, s) => {
                self.run_node_scalar(NodeId::StationSlot(g, s), current_tick, order_idx, networks)
            }
            GraphNode::Router(rid) => self.run_router_scalar(rid, order_idx, current_tick),
        }
    }
}
