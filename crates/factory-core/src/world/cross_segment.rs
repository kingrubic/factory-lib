//! Cross-segment edge handling for the World orchestrator.
//!
//! This module contains functions for managing belt-like connections between
//! segments, enabling items to flow from one segment to another.

use crate::execution::{BufferedNodeId, CrossSegmentEdge, CrossSegmentEdgeId};
use crate::world::graph::GraphNode;
use factory_types::SegmentId;

use super::World;

impl World {
    /// Connects a node output in one segment to a node input in another segment.
    ///
    /// This creates a belt-like dependency between segments: items produced at
    /// the source node will be transferred to the destination node. The destination
    /// segment must run after the source segment (wave ordering).
    ///
    /// Only [`BufferedNodeId`] endpoints (Factory, Storage) can participate in
    /// cross-segment edges because they have buffered connections that can
    /// accept/emit stacks. Routers and StationSlots are rejected at compile time.
    ///
    /// Returns the edge ID for later disconnection.
    pub fn connect_segments(
        &mut self,
        from_segment: SegmentId,
        from_node: BufferedNodeId,
        from_output_idx: usize,
        to_segment: SegmentId,
        to_node: BufferedNodeId,
        to_input_idx: usize,
    ) -> CrossSegmentEdgeId {
        // Skip validation for storage nodes - they can have multiple connections
        let from_is_factory = matches!(from_node, BufferedNodeId::Factory(_));
        let to_is_factory = matches!(to_node, BufferedNodeId::Factory(_));

        // Convert to NodeId for GraphNode comparison
        let from_node_id: factory_types::NodeId = from_node.into();
        let to_node_id: factory_types::NodeId = to_node.into();

        // Validate: the output is not already used by an internal edge in the source segment
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory && let Some(segment_arc) = self.segments.get(from_segment.0) {
            let segment = segment_arc.lock().unwrap();
            let from_graph_node: GraphNode = from_node_id.into();
            for edge in segment.graph_edges() {
                if edge.from.kind.is_output()
                    && edge.from.node == from_graph_node
                    && edge.from.index == from_output_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} output index {} is already \
                         connected to an internal belt in segment {:?}. Each factory output \
                         can only be connected to one belt (internal or cross-segment).",
                        from_node, from_output_idx, from_segment
                    );
                }
            }
        }

        // Validate: the input is not already used by an internal edge in the destination segment
        // (only for factory inputs - storage can have multiple inputs)
        if to_is_factory && let Some(segment_arc) = self.segments.get(to_segment.0) {
            let segment = segment_arc.lock().unwrap();
            let to_graph_node: GraphNode = to_node_id.into();
            for edge in segment.graph_edges() {
                if edge.to.kind.is_input()
                    && edge.to.node == to_graph_node
                    && edge.to.index == to_input_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} input index {} is already \
                         connected to an internal belt in segment {:?}. Each factory input \
                         can only be connected to one belt (internal or cross-segment).",
                        to_node, to_input_idx, to_segment
                    );
                }
            }
        }

        // Validate: the output is not already used by another cross-segment edge
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory {
            for existing_edge in self.dependency_graph.edges() {
                if existing_edge.from_segment == from_segment
                    && existing_edge.from_node == from_node
                    && existing_edge.from_output_idx == from_output_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} output index {} in segment {:?} \
                         is already connected to another cross-segment edge. Each factory output \
                         can only be connected to one belt (internal or cross-segment).",
                        from_node, from_output_idx, from_segment
                    );
                }
            }
        }

        // Validate: the input is not already used by another cross-segment edge
        // (only for factory inputs - storage can have multiple inputs)
        if to_is_factory {
            for existing_edge in self.dependency_graph.edges() {
                if existing_edge.to_segment == to_segment
                    && existing_edge.to_node == to_node
                    && existing_edge.to_input_idx == to_input_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} input index {} in segment {:?} \
                         is already connected to another cross-segment edge. Each factory input \
                         can only be connected to one belt (internal or cross-segment).",
                        to_node, to_input_idx, to_segment
                    );
                }
            }
        }

        // If destination is a factory, ensure it has an input buffer allocated
        // for the specified input index
        if to_is_factory
            && let BufferedNodeId::Factory(fid) = to_node
            && let Some(segment_arc) = self.segments.get(to_segment.0)
        {
            let mut segment = segment_arc.lock().unwrap();

            // Get current input buffer count
            let current_input_count = segment.factory_arrays().input_buffer_ids(fid).len();

            // Allocate input buffers up to and including the required index
            if to_input_idx >= current_input_count {
                let buffers_needed = to_input_idx - current_input_count + 1;
                for _ in 0..buffers_needed {
                    // Allocate input buffer with default capacity (100 items, no filter)
                    let buffer_id = segment
                        .connection_buffers_mut()
                        .allocate_input_item(100, None);
                    segment
                        .factory_arrays_mut()
                        .add_input_buffer_id(fid, buffer_id);
                }
            }
        }

        let edge = CrossSegmentEdge::new(
            from_segment,
            to_segment,
            from_node,
            from_output_idx,
            to_node,
            to_input_idx,
        );
        self.dependency_graph.add_edge(edge)
    }

    /// Disconnects a cross-segment edge.
    ///
    /// Note: This invalidates edge IDs for edges added after the removed edge.
    pub fn disconnect_segments(&mut self, edge_id: CrossSegmentEdgeId) {
        self.dependency_graph.remove_edge(edge_id);
    }

    /// Transfers items from cross-segment edge buffers to destination segments.
    pub(super) fn transfer_cross_segment_items(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the destination is in the current wave
        let edge_count = self.dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            // Check if this edge's destination is in the current wave
            let (to_segment, to_node, to_input_idx) = {
                let Some(edge) = self.dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.to_segment) {
                    continue;
                }
                (edge.to_segment, edge.to_node, edge.to_input_idx)
            };

            // Drain items from edge buffer and deliver to destination segment
            if let Some(edge) = self.dependency_graph.edge_mut(edge_id) {
                let items: Vec<_> = edge.drain_items().collect();

                if let Some(segment_arc) = self.segments.get(to_segment.0) {
                    let mut segment = segment_arc.lock().unwrap();
                    for stack in items {
                        segment.accept_cross_segment_input(to_node, to_input_idx, stack);
                    }
                }
            }
        }
    }

    /// Collects outputs from source segments and buffers them in cross-segment edges.
    pub(super) fn collect_cross_segment_outputs(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the source is in the current wave
        let edge_count = self.dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            // Check if this edge's source is in the current wave
            let (from_segment, from_node, from_output_idx) = {
                let Some(edge) = self.dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.from_segment) {
                    continue;
                }
                (edge.from_segment, edge.from_node, edge.from_output_idx)
            };

            // Take output from source segment and buffer in edge
            if let Some(segment_arc) = self.segments.get(from_segment.0) {
                let mut segment = segment_arc.lock().unwrap();
                if let Some(stack) = segment.take_cross_segment_output(from_node, from_output_idx)
                    && let Some(edge) = self.dependency_graph.edge_mut(edge_id)
                {
                    edge.push_items(stack);
                }
            }
        }
    }
}
