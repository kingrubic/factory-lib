//! Unified graph types for segment topology.
//!
//! This module provides `GraphNode` and `GraphEdge` which unify the representation
//! of all nodes (including routers) in the segment graph. Unlike `NodeId` which
//! only includes production/storage nodes for the wire format, `GraphNode` includes
//! routers as first-class citizens.

use crate::logistics::buffer::BufferRef;
use crate::logistics::router::RouterPort;
use factory_types::{
    BeltId, FactoryId, NodeId, RouterId, SegmentLocalStationId, StationSlotId, StorageId,
};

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
    /// A station slot for drone logistics (segment-local).
    StationSlot(SegmentLocalStationId, StationSlotId),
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

impl From<RouterPort> for GraphConnectionKind {
    fn from(port: RouterPort) -> Self {
        match port {
            RouterPort::PriorityInput => GraphConnectionKind::RouterPriorityInput,
            RouterPort::RrInput => GraphConnectionKind::RouterRrInput,
            RouterPort::PriorityOutput => GraphConnectionKind::RouterPriorityOutput,
            RouterPort::RrOutput => GraphConnectionKind::RouterRrOutput,
        }
    }
}

impl GraphConnectionKind {
    /// Converts a router connection kind to a `RouterPort`.
    ///
    /// Returns `None` for non-router connection kinds (`Input`/`Output`).
    pub fn to_router_port(self) -> Option<RouterPort> {
        match self {
            GraphConnectionKind::RouterPriorityInput => Some(RouterPort::PriorityInput),
            GraphConnectionKind::RouterRrInput => Some(RouterPort::RrInput),
            GraphConnectionKind::RouterPriorityOutput => Some(RouterPort::PriorityOutput),
            GraphConnectionKind::RouterRrOutput => Some(RouterPort::RrOutput),
            _ => None,
        }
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
/// - Dangling belts (one or both endpoints unconnected)
///
/// Router → Router edges are forbidden (see validation).
///
/// # Invariants
///
/// The following invariants are enforced by constructors:
/// - `from.is_none()` ⟹ `from_buffer.is_none() ∧ wake_on_back_space.is_none()`
/// - `to.is_none()` ⟹ `to_buffer.is_none() ∧ wake_on_front_item.is_none()`
#[derive(Debug, Clone)]
pub struct GraphEdge {
    /// The belt this edge represents.
    pub belt: BeltId,
    /// The source connection (where items come from). None for dangling source.
    pub from: Option<GraphConnectionHandle>,
    /// The destination connection (where items go to). None for dangling sink.
    pub to: Option<GraphConnectionHandle>,
    /// Buffer reference for the source (BeltSource side). None when from is None.
    pub from_buffer: Option<BufferRef>,
    /// Buffer reference for the destination (BeltSink side). None when to is None.
    pub to_buffer: Option<BufferRef>,
    /// Component to wake when items arrive at belt front. None when to is None.
    pub wake_on_front_item: Option<GraphNode>,
    /// Component to wake when space opens at belt back. None when from is None.
    pub wake_on_back_space: Option<GraphNode>,
}

impl GraphEdge {
    /// Creates a new fully-connected graph edge with wake targets derived from endpoints.
    pub fn new(
        belt: BeltId,
        from: GraphConnectionHandle,
        to: GraphConnectionHandle,
        from_buffer: BufferRef,
        to_buffer: BufferRef,
    ) -> Self {
        Self {
            belt,
            from: Some(from),
            to: Some(to),
            from_buffer: Some(from_buffer),
            to_buffer: Some(to_buffer),
            wake_on_front_item: Some(to.node),
            wake_on_back_space: Some(from.node),
        }
    }

    /// Creates an edge with only the source connected (dangling sink).
    ///
    /// Items can enter from the source but have nowhere to go at the front.
    pub fn dangling_from_source(
        belt: BeltId,
        from: GraphConnectionHandle,
        from_buffer: BufferRef,
    ) -> Self {
        Self {
            belt,
            from: Some(from),
            to: None,
            from_buffer: Some(from_buffer),
            to_buffer: None,
            wake_on_front_item: None,
            wake_on_back_space: Some(from.node),
        }
    }

    /// Creates an edge with only the sink connected (dangling source).
    ///
    /// Items have nowhere to come from but can exit at the front.
    pub fn dangling_to_sink(belt: BeltId, to: GraphConnectionHandle, to_buffer: BufferRef) -> Self {
        Self {
            belt,
            from: None,
            to: Some(to),
            from_buffer: None,
            to_buffer: Some(to_buffer),
            wake_on_front_item: Some(to.node),
            wake_on_back_space: None,
        }
    }

    /// Creates a completely disconnected edge (both ends dangling).
    ///
    /// The belt exists but has no connections to any nodes.
    pub fn disconnected(belt: BeltId) -> Self {
        Self {
            belt,
            from: None,
            to: None,
            from_buffer: None,
            to_buffer: None,
            wake_on_front_item: None,
            wake_on_back_space: None,
        }
    }

    /// Returns true if this edge has a connected source.
    pub fn has_source(&self) -> bool {
        self.from.is_some()
    }

    /// Returns true if this edge has a connected sink.
    pub fn has_sink(&self) -> bool {
        self.to.is_some()
    }

    /// Connects the source endpoint, setting all source-related fields.
    ///
    /// # Panics
    /// Debug-asserts that the source is currently disconnected.
    pub fn connect_source(&mut self, handle: GraphConnectionHandle, buffer: BufferRef) {
        debug_assert!(self.from.is_none(), "source already connected");
        self.from = Some(handle);
        self.from_buffer = Some(buffer);
        self.wake_on_back_space = Some(handle.node);
    }

    /// Connects the sink endpoint, setting all sink-related fields.
    ///
    /// # Panics
    /// Debug-asserts that the sink is currently disconnected.
    pub fn connect_sink(&mut self, handle: GraphConnectionHandle, buffer: BufferRef) {
        debug_assert!(self.to.is_none(), "sink already connected");
        self.to = Some(handle);
        self.to_buffer = Some(buffer);
        self.wake_on_front_item = Some(handle.node);
    }

    /// Disconnects the source endpoint, clearing all source-related fields.
    ///
    /// After this call: `from`, `from_buffer`, and `wake_on_back_space` are all `None`.
    pub fn disconnect_source(&mut self) {
        self.from = None;
        self.from_buffer = None;
        self.wake_on_back_space = None;
    }

    /// Disconnects the sink endpoint, clearing all sink-related fields.
    ///
    /// After this call: `to`, `to_buffer`, and `wake_on_front_item` are all `None`.
    pub fn disconnect_sink(&mut self) {
        self.to = None;
        self.to_buffer = None;
        self.wake_on_front_item = None;
    }

    /// Asserts that the structural invariants hold in debug builds.
    ///
    /// Invariants:
    /// - `from.is_none()` ⟹ `from_buffer.is_none() ∧ wake_on_back_space.is_none()`
    /// - `to.is_none()` ⟹ `to_buffer.is_none() ∧ wake_on_front_item.is_none()`
    pub fn debug_assert_invariants(&self) {
        if self.from.is_none() {
            debug_assert!(
                self.from_buffer.is_none(),
                "from_buffer must be None when from is None"
            );
            debug_assert!(
                self.wake_on_back_space.is_none(),
                "wake_on_back_space must be None when from is None"
            );
        }
        if self.to.is_none() {
            debug_assert!(
                self.to_buffer.is_none(),
                "to_buffer must be None when to is None"
            );
            debug_assert!(
                self.wake_on_front_item.is_none(),
                "wake_on_front_item must be None when to is None"
            );
        }
    }

    /// Returns true if this edge involves a router (on either connected end).
    pub fn involves_router(&self) -> bool {
        self.from.as_ref().is_some_and(|f| f.node.is_router())
            || self.to.as_ref().is_some_and(|t| t.node.is_router())
    }

    /// Returns true if both endpoints are routers (invalid topology).
    pub fn is_router_to_router(&self) -> bool {
        self.from.as_ref().is_some_and(|f| f.node.is_router())
            && self.to.as_ref().is_some_and(|t| t.node.is_router())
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
            Some(GraphNode::Factory(FactoryId::new(1, 0)))
        );
        // wake_on_back_space should be the source
        assert_eq!(
            edge.wake_on_back_space,
            Some(GraphNode::Factory(FactoryId::new(0, 0)))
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

    // =========================================================================
    // Dangling Edge Tests
    // =========================================================================

    #[test]
    fn dangling_from_source_has_correct_fields() {
        let from = GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(0, 0)),
            GraphConnectionKind::Output,
            0,
        );
        let edge = GraphEdge::dangling_from_source(BeltId::new(0, 0), from, dummy_buffer_ref(0));

        assert!(edge.has_source());
        assert!(!edge.has_sink());
        assert!(edge.from.is_some());
        assert!(edge.from_buffer.is_some());
        assert!(edge.wake_on_back_space.is_some());
        assert!(edge.to.is_none());
        assert!(edge.to_buffer.is_none());
        assert!(edge.wake_on_front_item.is_none());
    }

    #[test]
    fn dangling_to_sink_has_correct_fields() {
        let to = GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(1, 0)),
            GraphConnectionKind::Input,
            0,
        );
        let edge = GraphEdge::dangling_to_sink(BeltId::new(0, 0), to, dummy_buffer_ref(1));

        assert!(!edge.has_source());
        assert!(edge.has_sink());
        assert!(edge.from.is_none());
        assert!(edge.from_buffer.is_none());
        assert!(edge.wake_on_back_space.is_none());
        assert!(edge.to.is_some());
        assert!(edge.to_buffer.is_some());
        assert!(edge.wake_on_front_item.is_some());
    }

    #[test]
    fn disconnected_edge_has_no_connections() {
        let edge = GraphEdge::disconnected(BeltId::new(0, 0));

        assert!(!edge.has_source());
        assert!(!edge.has_sink());
        assert!(edge.from.is_none());
        assert!(edge.to.is_none());
        assert!(edge.from_buffer.is_none());
        assert!(edge.to_buffer.is_none());
        assert!(edge.wake_on_front_item.is_none());
        assert!(edge.wake_on_back_space.is_none());
    }

    #[test]
    fn disconnect_source_clears_fields() {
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
        let mut edge = GraphEdge::new(
            BeltId::new(0, 0),
            from,
            to,
            dummy_buffer_ref(0),
            dummy_buffer_ref(1),
        );

        assert!(edge.has_source());
        edge.disconnect_source();
        assert!(!edge.has_source());
        assert!(edge.from.is_none());
        assert!(edge.from_buffer.is_none());
        assert!(edge.wake_on_back_space.is_none());
        // Sink should be unchanged
        assert!(edge.has_sink());
    }

    #[test]
    fn disconnect_sink_clears_fields() {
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
        let mut edge = GraphEdge::new(
            BeltId::new(0, 0),
            from,
            to,
            dummy_buffer_ref(0),
            dummy_buffer_ref(1),
        );

        assert!(edge.has_sink());
        edge.disconnect_sink();
        assert!(!edge.has_sink());
        assert!(edge.to.is_none());
        assert!(edge.to_buffer.is_none());
        assert!(edge.wake_on_front_item.is_none());
        // Source should be unchanged
        assert!(edge.has_source());
    }

    #[test]
    fn involves_router_with_dangling_ends() {
        // Disconnected edge doesn't involve router
        let edge = GraphEdge::disconnected(BeltId::new(0, 0));
        assert!(!edge.involves_router());

        // Edge with router source only
        let from = GraphConnectionHandle::new(
            GraphNode::Router(RouterId::new(0, 0)),
            GraphConnectionKind::RouterPriorityOutput,
            0,
        );
        let edge = GraphEdge::dangling_from_source(BeltId::new(0, 0), from, dummy_buffer_ref(0));
        assert!(edge.involves_router());

        // Edge with router sink only
        let to = GraphConnectionHandle::new(
            GraphNode::Router(RouterId::new(0, 0)),
            GraphConnectionKind::RouterPriorityInput,
            0,
        );
        let edge = GraphEdge::dangling_to_sink(BeltId::new(0, 0), to, dummy_buffer_ref(0));
        assert!(edge.involves_router());
    }
}
