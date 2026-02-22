//! Cross-segment edge handling for the World orchestrator.
//!
//! This module contains functions for managing belt-like connections between
//! segments, enabling items to flow from one segment to another.

use crate::execution::{BufferedNodeId, CrossSegmentEdge};
use crate::logistics::buffer::BufferFilter;
use crate::world::graph::GraphNode;
use factory_types::{CrossSegmentEdgeId, SegmentId};

use super::World;

/// Errors that can occur when creating a cross-segment edge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrossSegmentError {
    /// The specified output is already connected to an internal belt in the source segment.
    OutputConnectedToInternalBelt {
        node: BufferedNodeId,
        output_idx: usize,
        segment: SegmentId,
    },
    /// The specified input is already connected to an internal belt in the destination segment.
    InputConnectedToInternalBelt {
        node: BufferedNodeId,
        input_idx: usize,
        segment: SegmentId,
    },
    /// The specified output is already connected to another cross-segment edge.
    OutputConnectedToCrossSegmentEdge {
        node: BufferedNodeId,
        output_idx: usize,
        segment: SegmentId,
    },
    /// The specified input is already connected to another cross-segment edge.
    InputConnectedToCrossSegmentEdge {
        node: BufferedNodeId,
        input_idx: usize,
        segment: SegmentId,
    },
}

impl std::fmt::Display for CrossSegmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OutputConnectedToInternalBelt {
                node,
                output_idx,
                segment,
            } => write!(
                f,
                "{node:?} output index {output_idx} is already connected to an internal belt \
                 in segment {segment:?}. Each factory output can only be connected to one belt."
            ),
            Self::InputConnectedToInternalBelt {
                node,
                input_idx,
                segment,
            } => write!(
                f,
                "{node:?} input index {input_idx} is already connected to an internal belt \
                 in segment {segment:?}. Each factory input can only be connected to one belt."
            ),
            Self::OutputConnectedToCrossSegmentEdge {
                node,
                output_idx,
                segment,
            } => write!(
                f,
                "{node:?} output index {output_idx} in segment {segment:?} is already connected \
                 to another cross-segment edge. Each factory output can only be connected to one belt."
            ),
            Self::InputConnectedToCrossSegmentEdge {
                node,
                input_idx,
                segment,
            } => write!(
                f,
                "{node:?} input index {input_idx} in segment {segment:?} is already connected \
                 to another cross-segment edge. Each factory input can only be connected to one belt."
            ),
        }
    }
}

impl std::error::Error for CrossSegmentError {}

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
    /// # Errors
    ///
    /// Returns [`CrossSegmentError`] if the specified input or output is already
    /// connected to an internal belt or another cross-segment edge.
    pub fn connect_segments(
        &mut self,
        from_segment: SegmentId,
        from_node: BufferedNodeId,
        from_output_idx: usize,
        to_segment: SegmentId,
        to_node: BufferedNodeId,
        to_input_idx: usize,
    ) -> Result<CrossSegmentEdgeId, CrossSegmentError> {
        // Skip validation for storage nodes - they can have multiple connections
        let from_is_factory = matches!(from_node, BufferedNodeId::Factory(_));
        let to_is_factory = matches!(to_node, BufferedNodeId::Factory(_));

        // Convert to NodeId for GraphNode comparison
        let from_node_id: factory_types::NodeId = from_node.into();
        let to_node_id: factory_types::NodeId = to_node.into();

        // Validate: the output is not already used by an internal edge in the source segment
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory && let Some(segment_arc) = self.segments.get(&from_segment) {
            let segment = segment_arc.lock().unwrap();
            let from_graph_node: GraphNode = from_node_id.into();
            for edge in segment.graph_edges() {
                if let Some(ref from) = edge.from
                    && from.kind().is_output()
                    && from.node() == from_graph_node
                    && from.index() == from_output_idx
                {
                    return Err(CrossSegmentError::OutputConnectedToInternalBelt {
                        node: from_node,
                        output_idx: from_output_idx,
                        segment: from_segment,
                    });
                }
            }
        }

        // Validate: the input is not already used by an internal edge in the destination segment
        // (only for factory inputs - storage can have multiple inputs)
        if to_is_factory && let Some(segment_arc) = self.segments.get(&to_segment) {
            let segment = segment_arc.lock().unwrap();
            let to_graph_node: GraphNode = to_node_id.into();
            for edge in segment.graph_edges() {
                if let Some(ref to) = edge.to
                    && to.kind().is_input()
                    && to.node() == to_graph_node
                    && to.index() == to_input_idx
                {
                    return Err(CrossSegmentError::InputConnectedToInternalBelt {
                        node: to_node,
                        input_idx: to_input_idx,
                        segment: to_segment,
                    });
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
                    return Err(CrossSegmentError::OutputConnectedToCrossSegmentEdge {
                        node: from_node,
                        output_idx: from_output_idx,
                        segment: from_segment,
                    });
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
                    return Err(CrossSegmentError::InputConnectedToCrossSegmentEdge {
                        node: to_node,
                        input_idx: to_input_idx,
                        segment: to_segment,
                    });
                }
            }
        }

        // If destination is a factory, ensure it has an input buffer allocated
        // for the specified input index
        if to_is_factory
            && let BufferedNodeId::Factory(fid) = to_node
            && let Some(segment_arc) = self.segments.get(&to_segment)
        {
            let mut segment = segment_arc.lock().unwrap();

            // Get current input buffer count
            let current_input_count = segment.factory_arrays().input_buffer_ids(fid).len();

            // Allocate input buffers up to and including the required index
            if to_input_idx >= current_input_count {
                let buffers_needed = to_input_idx - current_input_count + 1;
                let config_id = segment.factory_arrays().slot_limit_config_id(fid);
                let config = self.slot_limit_registry().get(config_id);
                for _ in 0..buffers_needed {
                    let buffer_id = segment.connection_buffers_mut().allocate_input_item(
                        config_id,
                        config,
                        BufferFilter::RejectAll,
                    );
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
        Ok(self.dependency_graph.add_edge(edge))
    }

    /// Disconnects a cross-segment edge (tombstones the slot).
    ///
    /// Other `CrossSegmentEdgeId` values remain valid after removal.
    pub fn disconnect_segments(&mut self, edge_id: CrossSegmentEdgeId) {
        self.dependency_graph.remove_edge(edge_id);
    }

    /// Transfers items from cross-segment edge buffers to destination segments.
    pub(super) fn transfer_cross_segment_items(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the destination is in the current wave
        let edge_count = self.dependency_graph.edge_slot_count();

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

                if let Some(segment_arc) = self.segments.get(&to_segment) {
                    let mut segment = segment_arc.lock().unwrap();
                    for stack in items {
                        segment.accept_cross_segment_input(
                            to_node,
                            to_input_idx,
                            stack,
                            self.slot_limit_registry(),
                        );
                    }
                }
            }
        }
    }

    /// Collects outputs from source segments and buffers them in cross-segment edges.
    pub(super) fn collect_cross_segment_outputs(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the source is in the current wave
        let edge_count = self.dependency_graph.edge_slot_count();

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
            if let Some(segment_arc) = self.segments.get(&from_segment) {
                let mut segment = segment_arc.lock().unwrap();
                if let Some(stack) = segment.take_cross_segment_output(
                    from_node,
                    from_output_idx,
                    self.stack_size_config(),
                ) && let Some(edge) = self.dependency_graph.edge_mut(edge_id)
                {
                    edge.push_items(stack);
                }
            }
        }
    }
}
