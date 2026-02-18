//! Topology building functions for Segment.
//!
//! Contains methods for building dependency graphs, computing factory-belt indices,
//! and deriving station slot adjacency information.

use crate::execution::ExecutionStep;
use crate::utils::soa_lifecycle::TombstonedArrays;
use crate::world::graph::GraphNode;
use factory_types::{BeltId, FactoryId, RouterId, SegmentLocalStationId, StationSlotId, StorageId};
use std::collections::{HashMap, HashSet};

use super::{NO_EDGE, Segment};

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
        let factory_gens = self.factory_arrays.generations();
        for i in 0..self.factory_arrays.len() {
            if !factory_alive.get(i) {
                continue;
            }
            let generation = factory_gens.get(i).copied().unwrap_or(0);
            let step =
                ExecutionStep::Node(GraphNode::Factory(FactoryId::new(i as u32, generation)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        // Storages don't use tombstoning
        for i in 0..self.storages.len() {
            let step = ExecutionStep::Node(GraphNode::Storage(StorageId::new(i as u32, 0)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        let belt_alive = self.belt_sleep_arrays.is_alive();
        let belt_gens = self.belt_sleep_arrays.generations();
        for i in 0..self.belts.len() {
            if !belt_alive.get(i) {
                continue;
            }
            let generation = belt_gens.get(i).copied().unwrap_or(0);
            let step = ExecutionStep::Belt(BeltId::new(i as u32, generation));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        let router_alive = self.router_arrays.is_alive();
        let router_gens = self.router_arrays.generations();
        for i in 0..self.router_arrays.len() {
            if !router_alive.get(i) {
                continue;
            }
            let generation = router_gens.get(i).copied().unwrap_or(0);
            let step = ExecutionStep::Node(GraphNode::Router(RouterId::new(i as u32, generation)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }

        // Add station slots discovered from graph_edges (they're sparse, so scan edges)
        let mut seen_station_slots: HashSet<(SegmentLocalStationId, StationSlotId)> =
            HashSet::new();
        for edge in &self.graph_edges {
            if let Some(ref from) = edge.from
                && let GraphNode::StationSlot(g, s) = from.node()
                && seen_station_slots.insert((g, s))
            {
                let step = ExecutionStep::Node(GraphNode::StationSlot(g, s));
                step_to_vertex.insert(step, vertex_to_step.len());
                vertex_to_step.push(step);
            }
            if let Some(ref to) = edge.to
                && let GraphNode::StationSlot(g, s) = to.node()
                && seen_station_slots.insert((g, s))
            {
                let step = ExecutionStep::Node(GraphNode::StationSlot(g, s));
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
            if let ExecutionStep::Node(GraphNode::StationSlot(global_id, slot_id)) = step {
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

        // Clear and resize
        self.factory_to_upstream_belts.clear();
        self.factory_to_upstream_belts
            .resize(factory_count, Vec::new());
        self.factory_to_downstream_belts.clear();
        self.factory_to_downstream_belts
            .resize(factory_count, Vec::new());

        // Populate from graph edges
        for edge in &self.graph_edges {
            // Upstream: edge.to is the factory's input
            if let Some(ref to) = edge.to
                && let GraphNode::Factory(fid) = to.node()
                && fid.idx() < factory_count
            {
                self.factory_to_upstream_belts[fid.idx()].push(edge.belt);
            }
            // Downstream: edge.from is the factory's output
            if let Some(ref from) = edge.from
                && let GraphNode::Factory(fid) = from.node()
                && fid.idx() < factory_count
            {
                self.factory_to_downstream_belts[fid.idx()].push(edge.belt);
            }
        }
    }

    /// Computes storage-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `storage_to_upstream_belts` and `storage_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    pub(super) fn compute_storage_belt_indices(&mut self) {
        let storage_count = self.storages.len();

        self.storage_to_upstream_belts.clear();
        self.storage_to_upstream_belts
            .resize(storage_count, Vec::new());
        self.storage_to_downstream_belts.clear();
        self.storage_to_downstream_belts
            .resize(storage_count, Vec::new());

        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let GraphNode::Storage(sid) = to.node()
                && sid.idx() < storage_count
            {
                self.storage_to_upstream_belts[sid.idx()].push(edge.belt);
            }
            if let Some(ref from) = edge.from
                && let GraphNode::Storage(sid) = from.node()
                && sid.idx() < storage_count
            {
                self.storage_to_downstream_belts[sid.idx()].push(edge.belt);
            }
        }
    }

    /// Computes router-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `router_to_upstream_belts` and `router_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    pub(super) fn compute_router_belt_indices(&mut self) {
        let router_count = self.router_arrays.len();

        self.router_to_upstream_belts.clear();
        self.router_to_upstream_belts
            .resize(router_count, Vec::new());
        self.router_to_downstream_belts.clear();
        self.router_to_downstream_belts
            .resize(router_count, Vec::new());

        for edge in &self.graph_edges {
            if let Some(ref to) = edge.to
                && let GraphNode::Router(rid) = to.node()
                && rid.idx() < router_count
            {
                self.router_to_upstream_belts[rid.idx()].push(edge.belt);
            }
            if let Some(ref from) = edge.from
                && let GraphNode::Router(rid) = from.node()
                && rid.idx() < router_count
            {
                self.router_to_downstream_belts[rid.idx()].push(edge.belt);
            }
        }
    }

    /// Derives station slot adjacency maps from graph_edges.
    ///
    /// Populates `station_slot_input_belts` and `station_slot_output_belts` for O(1)
    /// lookup of belts connected to each station slot. Only topology data is rebuilt;
    /// station slot runtime state is preserved.
    pub(super) fn derive_station_slot_adjacency(&mut self) {
        self.station_slot_input_belts.clear();
        self.station_slot_output_belts.clear();

        for edge in &self.graph_edges {
            // Belt feeds INTO station slot (station slot is consumer)
            if let Some(ref to) = edge.to
                && let GraphNode::StationSlot(g, s) = to.node()
            {
                self.station_slot_input_belts
                    .entry((g, s))
                    .or_default()
                    .push(edge.belt);
            }
            // Station slot feeds OUT to belt (station slot is producer)
            if let Some(ref from) = edge.from
                && let GraphNode::StationSlot(g, s) = from.node()
            {
                self.station_slot_output_belts
                    .entry((g, s))
                    .or_default()
                    .push(edge.belt);
            }
        }
    }
}
