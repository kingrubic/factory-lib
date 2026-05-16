//! Topology building functions for Segment.
//!
//! Contains methods for building dependency graphs, computing factory-belt indices,
//! and deriving station slot adjacency information.

use crate::execution::{BatchSchedule, ExecutionStep};
use crate::logistics::buffer::BufferRef;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::world::graph::GraphNode;
use factory_types::{BeltId, FactoryId, PortId, RouterId, StationId, StationSlotId, StorageId};
use std::collections::{HashMap, HashSet};

use super::graph_algorithms::{analyze_scc_dag, tarjan_scc};
use super::{BeltIoTopologyCacheEntry, NO_EDGE, Segment};

impl Segment {
    /// Rebuilds the belt-to-graph-edge index Vec from current graph_edges.
    pub(super) fn build_graph_edges(&mut self) {
        self.belt_to_graph_edge.clear();
        self.belt_to_graph_edge.resize(self.belts.len(), NO_EDGE);
        for (idx, ge) in self.graph_edges.iter().enumerate() {
            if ge.belt.idx() < self.belt_to_graph_edge.len() {
                self.belt_to_graph_edge[ge.belt.idx()] = idx;
            }
        }
    }

    /// Converts a GraphNode to the corresponding ExecutionStep.
    ///
    /// With the unified ExecutionStep, this is now a simple wrapping.
    pub(super) fn graph_node_to_execution_step(node: GraphNode) -> ExecutionStep {
        ExecutionStep::Node(node)
    }

    /// Builds the dependency graph over all components.
    /// Returns (adjacency list, vertex->step map, step->vertex map).
    pub(super) fn build_dependency_graph(
        &self,
    ) -> (
        Vec<Vec<usize>>,
        Vec<ExecutionStep>,
        HashMap<ExecutionStep, usize>,
    ) {
        let mut step_to_vertex: HashMap<ExecutionStep, usize> = HashMap::new();
        let mut vertex_to_step: Vec<ExecutionStep> = Vec::new();

        // Add all live components as vertices (skip tombstoned slots)
        let factory_alive = self.factory_arrays.is_alive();
        for i in 0..self.factory_arrays.len() {
            if !factory_alive.get(i) {
                continue;
            }
            let step = ExecutionStep::Node(GraphNode::Factory(FactoryId::new(i as u16)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        let storage_alive = self.storages.is_alive();
        for i in 0..self.storages.len() {
            if !storage_alive.get(i) {
                continue;
            }
            let step = ExecutionStep::Node(GraphNode::Storage(StorageId::new(i as u16)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        let belt_alive = self.belt_sleep_arrays.is_alive();
        for i in 0..self.belts.len() {
            if !belt_alive.get(i) {
                continue;
            }
            let step = ExecutionStep::Belt(BeltId::new(i as u16));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        let router_alive = self.router_arrays.is_alive();
        for i in 0..self.router_arrays.len() {
            if !router_alive.get(i) {
                continue;
            }
            let step = ExecutionStep::Node(GraphNode::Router(RouterId::new(i as u16)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }

        // Add station slots discovered from graph_edges (they're sparse, so scan edges)
        let mut seen_station_slots: HashSet<(StationId, StationSlotId)> = HashSet::new();
        for edge in &self.graph_edges {
            if let Some(ref from) = edge.from
                && let GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }) = from.node()
                && seen_station_slots.insert((station_id, slot_id))
            {
                let step = ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }));
                step_to_vertex.insert(step, vertex_to_step.len());
                vertex_to_step.push(step);
            }
            if let Some(ref to) = edge.to
                && let GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }) = to.node()
                && seen_station_slots.insert((station_id, slot_id))
            {
                let step = ExecutionStep::Node(GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }));
                step_to_vertex.insert(step, vertex_to_step.len());
                vertex_to_step.push(step);
            }
        }

        let vertex_count = vertex_to_step.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); vertex_count];

        // Add dependency edges from unified graph_edges (single loop for all connections)
        for edge in &self.graph_edges {
            let belt_step = ExecutionStep::Belt(edge.belt);
            let Some(&belt_vertex) = step_to_vertex.get(&belt_step) else {
                continue;
            };

            // Source node → Belt (producer must run before its output belt transfers)
            if let Some(ref from) = edge.from {
                let from_step = Self::graph_node_to_execution_step(from.node());
                if let Some(&from_vertex) = step_to_vertex.get(&from_step) {
                    graph[from_vertex].push(belt_vertex);
                }
            }

            // Belt → Destination node (belt must transfer before consumer runs)
            if let Some(ref to) = edge.to {
                let to_step = Self::graph_node_to_execution_step(to.node());
                if let Some(&to_vertex) = step_to_vertex.get(&to_step) {
                    graph[belt_vertex].push(to_vertex);
                }
            }
        }

        (graph, vertex_to_step, step_to_vertex)
    }

    /// Rebuilds the station slot index for O(1) lookup from slot ID to execution order index.
    pub(super) fn rebuild_station_slot_index(&mut self) {
        self.station_slot_to_order_index.clear();

        for (idx, step) in self.execution_order.iter().enumerate() {
            if let ExecutionStep::Node(GraphNode::Port(PortId {
                station: global_id,
                slot: slot_id,
            })) = step
            {
                self.station_slot_to_order_index
                    .insert((*global_id, *slot_id), idx);
            }
        }
    }

    /// Computes factory-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `factory_to_upstream_belts` and `factory_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    pub(super) fn compute_factory_belt_indices(&mut self) {
        let factory_count = self.factory_arrays.len();

        let mut upstream: Vec<Vec<BeltId>> = vec![Vec::new(); factory_count];
        let mut downstream: Vec<Vec<BeltId>> = vec![Vec::new(); factory_count];

        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let GraphNode::Factory(fid) = to.node()
                && fid.idx() < factory_count
            {
                upstream[fid.idx()].push(edge.belt);
            }
            if let Some(ref from) = edge.from
                && let GraphNode::Factory(fid) = from.node()
                && fid.idx() < factory_count
            {
                downstream[fid.idx()].push(edge.belt);
            }
        }

        self.factory_to_upstream_belts
            .rebuild_from_slices(upstream.iter().map(|v| v.as_slice()));
        self.factory_to_downstream_belts
            .rebuild_from_slices(downstream.iter().map(|v| v.as_slice()));
    }

    /// Computes storage-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `storage_to_upstream_belts` and `storage_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    pub(super) fn compute_storage_belt_indices(&mut self) {
        let storage_count = self.storages.len();

        let mut upstream: Vec<Vec<BeltId>> = vec![Vec::new(); storage_count];
        let mut downstream: Vec<Vec<BeltId>> = vec![Vec::new(); storage_count];

        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let GraphNode::Storage(sid) = to.node()
                && sid.idx() < storage_count
            {
                upstream[sid.idx()].push(edge.belt);
            }
            if let Some(ref from) = edge.from
                && let GraphNode::Storage(sid) = from.node()
                && sid.idx() < storage_count
            {
                downstream[sid.idx()].push(edge.belt);
            }
        }

        self.storage_to_upstream_belts
            .rebuild_from_slices(upstream.iter().map(|v| v.as_slice()));
        self.storage_to_downstream_belts
            .rebuild_from_slices(downstream.iter().map(|v| v.as_slice()));
    }

    /// Computes router-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `router_to_upstream_belts` and `router_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    pub(super) fn compute_router_belt_indices(&mut self) {
        let router_count = self.router_arrays.len();

        let mut upstream: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];
        let mut downstream: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];

        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let GraphNode::Router(rid) = to.node()
                && rid.idx() < router_count
            {
                upstream[rid.idx()].push(edge.belt);
            }
            if let Some(ref from) = edge.from
                && let GraphNode::Router(rid) = from.node()
                && rid.idx() < router_count
            {
                downstream[rid.idx()].push(edge.belt);
            }
        }

        self.router_to_upstream_belts
            .rebuild_from_slices(upstream.iter().map(|v| v.as_slice()));
        self.router_to_downstream_belts
            .rebuild_from_slices(downstream.iter().map(|v| v.as_slice()));
    }

    /// Derives station slot adjacency maps from graph_edges.
    ///
    /// Populates `station_slot_input_belts` and `station_slot_output_belts` for O(1)
    /// lookup of belts connected to each station slot. Only topology data is rebuilt;
    /// station slot runtime state is preserved.
    pub(super) fn derive_station_slot_adjacency(&mut self) {
        self.station_slot_input_belts.clear();
        self.station_slot_output_belts.clear();
        self.drone_state
            .station_arrays_mut()
            .clear_buffer_topology();

        for edge in &self.graph_edges {
            // Belt feeds INTO station slot (station slot is consumer)
            if let Some(ref to) = edge.to
                && let GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }) = to.node()
            {
                self.station_slot_input_belts
                    .entry((station_id, slot_id))
                    .or_default()
                    .push(edge.belt);
                if let BufferRef::Buffer(buf_id) = to.buffer {
                    self.drone_state
                        .station_arrays_mut()
                        .add_slot_input_buffer(station_id, slot_id, buf_id);
                }
            }
            // Station slot feeds OUT to belt (station slot is producer)
            if let Some(ref from) = edge.from
                && let GraphNode::Port(PortId {
                    station: station_id,
                    slot: slot_id,
                }) = from.node()
            {
                self.station_slot_output_belts
                    .entry((station_id, slot_id))
                    .or_default()
                    .push(edge.belt);
                if let BufferRef::Buffer(buf_id) = from.buffer {
                    self.drone_state
                        .station_arrays_mut()
                        .add_slot_output_buffer(station_id, slot_id, buf_id);
                }
            }
        }
    }

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    pub(in crate::world) fn recompute_execution_order(&mut self) {
        let _span = tracing::trace_span!("recompute_execution_order").entered();

        // Rebuild unified graph edges from current topology (edges + router arrays)
        self.build_graph_edges();

        // Refresh entity-to-belt indices (topology may have changed)
        self.compute_factory_belt_indices();
        self.compute_storage_belt_indices();
        self.compute_router_belt_indices();

        // Refresh station slot adjacency (topology may have changed)
        self.derive_station_slot_adjacency();

        // Build adjacency list for the dependency graph
        // Vertices: all components (nodes, belts, routers)
        // Edges: dependency relationships (A -> B means A must run before B)
        let (graph, vertex_to_step, step_to_vertex) = self.build_dependency_graph();

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Single BFS traversal to compute both topological order and layer assignments
        let Some(analysis) = analyze_scc_dag(&graph, &sccs) else {
            // Empty graph - clear everything
            self.execution_order.clear();
            self.rebuild_station_slot_index();
            self.rebuild_belt_topology_caches();
            self.batch_schedule = BatchSchedule::default();
            self.order_dirty = false;
            return;
        };

        // Flatten SCCs using sorted order, sorting by ID within each SCC for determinism
        self.execution_order.clear();
        for &scc_idx in &analysis.sorted_sccs {
            let mut components: Vec<ExecutionStep> =
                sccs[scc_idx].iter().map(|&v| vertex_to_step[v]).collect();
            components.sort_by_key(|s| s.ordering_key());
            self.execution_order.extend(components);
        }

        // Build batch structure and get sorted execution order.
        let (batch_layers, scc_blocks, new_execution_order) =
            self.build_batch_schedule_structure(&sccs, &step_to_vertex, &analysis);

        // Apply the sorted execution order
        self.execution_order = new_execution_order;

        // Rebuild station slot index for O(1) lookup (must be after execution_order is set)
        self.rebuild_station_slot_index();

        // Build order_to_batch mapping (must be after execution_order is finalized)
        let order_to_batch =
            self.build_order_to_batch_mapping(&batch_layers, &scc_blocks, &step_to_vertex);

        // Assemble final batch schedule
        self.batch_schedule = BatchSchedule {
            layers: batch_layers,
            scc_blocks,
            order_to_batch,
        };

        // Rebuild belt endpoint + wake caches for O(1) hot-path lookups
        self.rebuild_belt_topology_caches();

        self.order_dirty = false;
    }

    /// Rebuild belt topology-derived execution caches from graph edges.
    /// Called after topology changes (in `recompute_execution_order`).
    pub(super) fn rebuild_belt_topology_caches(&mut self) {
        let len = self.belts.len();
        self.belt_has_input_cache.clear_and_resize(len);
        self.belt_has_output_cache.clear_and_resize(len);
        self.belt_io_topology_cache.clear();
        self.belt_io_topology_cache
            .resize(len, BeltIoTopologyCacheEntry::default());

        for ge in &self.graph_edges {
            let idx = ge.belt.idx();
            if idx >= len {
                continue;
            }
            if ge.from.as_ref().is_some_and(|f| f.kind().is_output()) {
                self.belt_has_input_cache.set(idx);
            }
            if ge.to.as_ref().is_some_and(|t| t.kind().is_input()) {
                self.belt_has_output_cache.set(idx);
            }

            let entry = &mut self.belt_io_topology_cache[idx];
            entry.from_buffer = ge.from_buffer();
            entry.to_buffer = ge.to_buffer();
            entry.wake_on_transfer = ge
                .to
                .as_ref()
                .map(|to| to.node())
                .filter(|node| !matches!(node, GraphNode::Port(_)));
            entry.wake_on_front_item = ge
                .wake_on_front_item()
                .filter(|node| !matches!(node, GraphNode::Port(_)));
            entry.wake_on_back_space = ge
                .wake_on_back_space()
                .filter(|node| !matches!(node, GraphNode::Port(_)));
        }
    }
}
