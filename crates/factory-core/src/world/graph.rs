//! Unified graph types for segment topology.
//!
//! This module provides `GraphNode` and `GraphEdge` which unify the representation
//! of all nodes (including routers) in the segment graph. Unlike `NodeId` which
//! only includes production/storage nodes for the wire format, `GraphNode` includes
//! routers as first-class citizens.

use crate::logistics::connection_buffer::BufferRef;
use crate::logistics::{BeltId, RouterId};
use crate::production::FactoryId;
use factory_types::{GlobalStationId, NodeId, StationSlotId, StorageId};

/// A node in the segment's graph topology.
///
/// This is the unified internal representation that includes routers.
/// Unlike `NodeId` (which is for wire format), `GraphNode` includes all
/// components that participate in the segment's topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GraphNode {
    /// A factory node (produces/consumes items).
    Factory(FactoryId),
    /// A storage node (buffers items).
    Storage(StorageId),
    /// A station slot for drone logistics.
    StationSlot(GlobalStationId, StationSlotId),
    /// A router node (redistributes items between belts).
    Router(RouterId),
}

impl From<NodeId> for GraphNode {
    fn from(node: NodeId) -> Self {
        match node {
            NodeId::Factory(id) => GraphNode::Factory(id),
            NodeId::Storage(id) => GraphNode::Storage(id),
            NodeId::StationSlot(global_id, slot_id) => GraphNode::StationSlot(global_id, slot_id),
            NodeId::Router(id) => GraphNode::Router(id),
        }
    }
}

impl From<FactoryId> for GraphNode {
    fn from(id: FactoryId) -> Self {
        GraphNode::Factory(id)
    }
}

impl From<StorageId> for GraphNode {
    fn from(id: StorageId) -> Self {
        GraphNode::Storage(id)
    }
}

impl From<RouterId> for GraphNode {
    fn from(id: RouterId) -> Self {
        GraphNode::Router(id)
    }
}

impl From<GraphNode> for NodeId {
    fn from(node: GraphNode) -> Self {
        node.to_node_id()
    }
}

impl GraphNode {
    /// Returns true if this is a router node.
    pub fn is_router(&self) -> bool {
        matches!(self, GraphNode::Router(_))
    }

    /// Converts to a NodeId (infallible now that NodeId includes Router).
    pub fn to_node_id(&self) -> NodeId {
        match self {
            GraphNode::Factory(id) => NodeId::Factory(*id),
            GraphNode::Storage(id) => NodeId::Storage(*id),
            GraphNode::StationSlot(global_id, slot_id) => NodeId::StationSlot(*global_id, *slot_id),
            GraphNode::Router(id) => NodeId::Router(*id),
        }
    }
}

/// Connection kinds for graph edges.
///
/// This captures both regular node connections and router-specific
/// priority/round-robin semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GraphConnectionKind {
    /// Regular input connection (for factories/storages/station slots).
    Input,
    /// Regular output connection (for factories/storages/station slots).
    Output,
    /// Router priority input belt (processed first, in order).
    RouterPriorityInput,
    /// Router round-robin input belt.
    RouterRrInput,
    /// Router priority output belt (filled first, in order).
    RouterPriorityOutput,
    /// Router round-robin output belt.
    RouterRrOutput,
}

impl GraphConnectionKind {
    /// Returns true if this is an input-side connection.
    pub fn is_input(&self) -> bool {
        matches!(
            self,
            GraphConnectionKind::Input
                | GraphConnectionKind::RouterPriorityInput
                | GraphConnectionKind::RouterRrInput
        )
    }

    /// Returns true if this is an output-side connection.
    pub fn is_output(&self) -> bool {
        matches!(
            self,
            GraphConnectionKind::Output
                | GraphConnectionKind::RouterPriorityOutput
                | GraphConnectionKind::RouterRrOutput
        )
    }

    /// Returns true if this is a router connection.
    pub fn is_router_connection(&self) -> bool {
        matches!(
            self,
            GraphConnectionKind::RouterPriorityInput
                | GraphConnectionKind::RouterRrInput
                | GraphConnectionKind::RouterPriorityOutput
                | GraphConnectionKind::RouterRrOutput
        )
    }
}

/// Connection handle pointing to a specific slot on a graph node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GraphConnectionHandle {
    /// The node this connection belongs to.
    pub node: GraphNode,
    /// The type of connection (input/output, or router-specific).
    pub kind: GraphConnectionKind,
    /// The index of this connection slot on the node.
    pub index: usize,
}

impl GraphConnectionHandle {
    /// Creates a new graph connection handle.
    pub fn new(node: GraphNode, kind: GraphConnectionKind, index: usize) -> Self {
        Self { node, kind, index }
    }
}

/// An edge in the segment graph, connecting a belt between two graph nodes.
///
/// This is the unified edge type that can represent:
/// - Node → Node connections (factories, storages, station slots)
/// - Node → Router connections (router inputs)
/// - Router → Node connections (router outputs)
///
/// Router → Router edges are forbidden (see validation).
#[derive(Debug, Clone)]
pub struct GraphEdge {
    /// The belt this edge represents.
    pub belt: BeltId,
    /// The source connection (where items come from).
    pub from: GraphConnectionHandle,
    /// The destination connection (where items go to).
    pub to: GraphConnectionHandle,
    /// Buffer reference for the source (BeltSource side).
    /// Points to the connection buffer arrays or a Storage.
    pub from_buffer: BufferRef,
    /// Buffer reference for the destination (BeltSink side).
    /// Points to the connection buffer arrays or a Storage.
    pub to_buffer: BufferRef,
    /// Component to wake when items arrive at belt front (downstream consumer).
    pub wake_on_front_item: GraphNode,
    /// Component to wake when space opens at belt back (upstream producer).
    pub wake_on_back_space: GraphNode,
}

impl GraphEdge {
    /// Creates a new graph edge with wake targets derived from endpoints.
    pub fn new(
        belt: BeltId,
        from: GraphConnectionHandle,
        to: GraphConnectionHandle,
        from_buffer: BufferRef,
        to_buffer: BufferRef,
    ) -> Self {
        let (wake_on_front_item, wake_on_back_space) = Self::derive_wake_targets(&from, &to);
        Self {
            belt,
            from,
            to,
            from_buffer,
            to_buffer,
            wake_on_front_item,
            wake_on_back_space,
        }
    }

    /// Derives wake targets from connection handles.
    ///
    /// - `wake_on_front_item`: The destination node (consumer/router)
    /// - `wake_on_back_space`: The source node (producer/router)
    fn derive_wake_targets(
        from: &GraphConnectionHandle,
        to: &GraphConnectionHandle,
    ) -> (GraphNode, GraphNode) {
        (to.node, from.node)
    }

    /// Returns true if this edge involves a router.
    pub fn involves_router(&self) -> bool {
        self.from.node.is_router() || self.to.node.is_router()
    }

    /// Returns true if both endpoints are routers (invalid topology).
    pub fn is_router_to_router(&self) -> bool {
        self.from.node.is_router() && self.to.node.is_router()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::ConnectionBufferId;

    // Helper to create dummy buffer refs for tests
    fn dummy_buffer_ref(idx: u32) -> BufferRef {
        BufferRef::Buffer(ConnectionBufferId::new(idx, 0))
    }

    #[test]
    fn graph_node_from_node_id() {
        let factory_node = NodeId::Factory(FactoryId::new(0, 0));
        let graph_node: GraphNode = factory_node.into();
        assert_eq!(graph_node, GraphNode::Factory(FactoryId::new(0, 0)));
    }

    #[test]
    fn graph_node_to_node_id() {
        let graph_node = GraphNode::Factory(FactoryId::new(0, 0));
        assert_eq!(
            graph_node.to_node_id(),
            NodeId::Factory(FactoryId::new(0, 0))
        );

        let router_node = GraphNode::Router(RouterId::new(0, 0));
        assert_eq!(
            router_node.to_node_id(),
            NodeId::Router(RouterId::new(0, 0))
        );
    }

    #[test]
    fn graph_edge_wake_targets() {
        let from = GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(0, 0)),
            GraphConnectionKind::Output,
            0,
        );
        let to = GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(1, 0)),
            GraphConnectionKind::Input,
            0,
        );
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            from,
            to,
            dummy_buffer_ref(0),
            dummy_buffer_ref(1),
        );

        // wake_on_front_item should be the destination
        assert_eq!(
            edge.wake_on_front_item,
            GraphNode::Factory(FactoryId::new(1, 0))
        );
        // wake_on_back_space should be the source
        assert_eq!(
            edge.wake_on_back_space,
            GraphNode::Factory(FactoryId::new(0, 0))
        );
    }

    #[test]
    fn router_to_router_detection() {
        let from = GraphConnectionHandle::new(
            GraphNode::Router(RouterId::new(0, 0)),
            GraphConnectionKind::RouterPriorityOutput,
            0,
        );
        let to = GraphConnectionHandle::new(
            GraphNode::Router(RouterId::new(1, 0)),
            GraphConnectionKind::RouterPriorityInput,
            0,
        );
        let edge = GraphEdge::new(
            BeltId::new(0, 0),
            from,
            to,
            dummy_buffer_ref(0),
            dummy_buffer_ref(1),
        );

        assert!(edge.is_router_to_router());
        assert!(edge.involves_router());
    }
}
