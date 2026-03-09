//! Fluid node graph for abstract fluid network topology.
//!
//! Fluid nodes are abstract connection points that form a graph. Core computes
//! fluid networks as connected components of this graph. Entities (factory fluid
//! ports, tanks, passive sources) attach to nodes, not directly to networks.
//!
//! This design keeps core spatial-agnostic: the game layer decides what "nearby"
//! means and builds the graph accordingly (pipe junctions, etc.).
//!
//! Unlike power networks, fluid networks have an additional constraint: they are
//! typed by fluid type. Connecting two nodes whose networks have different fluid
//! types is an error.

use factory_types::{FactoryRef, FluidEntityId, FluidNetworkId, FluidNodeId, FluidType};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Error types for fluid node operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FluidNodeError {
    NodeNotFound(FluidNodeId),
    NetworkNotFound(FluidNetworkId),
    AlreadyConnected,
    NotConnected,
    EntityNotFound,
    EntityAlreadyAttached,
    /// Cannot connect nodes: their networks carry different fluid types.
    FluidTypeMismatch {
        type_a: FluidType,
        type_b: FluidType,
    },
    /// Cannot remove node: it still has attached entities.
    HasAttachedEntities,
    /// Cannot remove network: it still has nodes in the graph.
    NetworkHasNodes,
    /// Segment referenced by the factory was not found.
    SegmentNotFound,
    /// Factory referenced by the entity was not found.
    FactoryNotFound,
    /// Port index is out of range for the factory.
    PortIndexOutOfRange,
    /// Buffer is already attached to a network; detach first.
    AlreadyAttached(FluidNetworkId),
    /// Buffer is not attached to any network.
    AlreadyDetached,
}

impl std::fmt::Display for FluidNodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeNotFound(id) => write!(f, "fluid node {} not found", id.0),
            Self::NetworkNotFound(id) => write!(f, "fluid network {} not found", id.0),
            Self::AlreadyConnected => write!(f, "nodes are already connected"),
            Self::NotConnected => write!(f, "nodes are not connected"),
            Self::EntityNotFound => write!(f, "entity not found"),
            Self::EntityAlreadyAttached => {
                write!(f, "entity is already attached to a fluid node")
            }
            Self::FluidTypeMismatch { type_a, type_b } => {
                write!(
                    f,
                    "cannot connect nodes: fluid type mismatch ({} vs {})",
                    type_a, type_b
                )
            }
            Self::HasAttachedEntities => {
                write!(f, "cannot remove node: has attached entities")
            }
            Self::NetworkHasNodes => {
                write!(f, "cannot remove network: it still has nodes in the graph")
            }
            Self::SegmentNotFound => write!(f, "segment not found"),
            Self::FactoryNotFound => write!(f, "factory not found"),
            Self::PortIndexOutOfRange => write!(f, "port index out of range"),
            Self::AlreadyAttached(id) => {
                write!(f, "buffer already attached to network {:?}", id)
            }
            Self::AlreadyDetached => write!(f, "buffer is not attached to any network"),
        }
    }
}

impl std::error::Error for FluidNodeError {}

/// Result of connecting two fluid nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidConnectionResult {
    /// The network that survives after the connection.
    pub resulting_network: FluidNetworkId,
    /// If networks merged, this is the absorbed network (now invalid).
    pub absorbed_network: Option<FluidNetworkId>,
}

/// Result of disconnecting two fluid nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidDisconnectionResult {
    /// The network that node `a` now belongs to.
    pub network_a: FluidNetworkId,
    /// The network that node `b` now belongs to (same as network_a if no split).
    pub network_b: FluidNetworkId,
}

impl FluidDisconnectionResult {
    /// Returns true if the disconnection caused a network split.
    pub fn did_split(&self) -> bool {
        self.network_a != self.network_b
    }
}

/// Result of removing a fluid node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidNodeRemovalResult {
    /// The network the removed node was on before removal.
    pub old_network: FluidNetworkId,
    /// Network IDs assigned to the surviving connected components.
    /// Empty if the removed node had no adjacent nodes (singleton).
    /// One element if removal didn't split anything.
    /// Multiple elements if the node was a bridge and removal split the graph.
    pub resulting_networks: Vec<FluidNetworkId>,
    /// Factories affected by network reassignment (populated by World, not graph).
    pub affected_factories: Vec<FactoryRef>,
}

/// Internal node data.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
struct FluidNode {
    /// Which network this node currently belongs to.
    network: FluidNetworkId,
    /// Adjacent nodes in the graph.
    connections: HashSet<FluidNodeId>,
    /// Entities attached to this node.
    attached_entities: HashSet<FluidEntityId>,
}

/// Fluid node graph managing topology and network assignments.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FluidNodeGraph {
    /// Storage for all fluid nodes.
    nodes: HashMap<FluidNodeId, FluidNode>,
    /// Next node ID to assign.
    next_node_id: usize,
    /// Reverse mapping: entity -> node.
    entity_to_node: HashMap<FluidEntityId, FluidNodeId>,
    /// Reverse index: network -> set of nodes in that network.
    network_to_nodes: HashMap<FluidNetworkId, HashSet<FluidNodeId>>,
}

impl FluidNodeGraph {
    /// Create a new empty fluid node graph.
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            next_node_id: 0,
            entity_to_node: HashMap::new(),
            network_to_nodes: HashMap::new(),
        }
    }

    /// Add a new fluid node. Returns the node ID.
    /// The node is created in its own singleton network.
    ///
    /// `next_network_id` is the World-level counter shared across all network
    /// allocation paths, preventing ID collisions.
    pub fn add_node(&mut self, next_network_id: &mut u32) -> (FluidNodeId, FluidNetworkId) {
        let node_id = FluidNodeId(self.next_node_id as u32);
        self.next_node_id += 1;

        let network_id = FluidNetworkId(*next_network_id);
        *next_network_id += 1;

        self.nodes.insert(
            node_id,
            FluidNode {
                network: network_id,
                connections: HashSet::new(),
                attached_entities: HashSet::new(),
            },
        );
        self.network_to_nodes
            .entry(network_id)
            .or_default()
            .insert(node_id);

        (node_id, network_id)
    }

    /// Remove a fluid node and all its connections.
    ///
    /// Unlike power nodes, this requires all entities to be detached first.
    /// Returns an error if entities are still attached.
    ///
    /// Returns the old network and the list of new network IDs assigned to
    /// surviving connected components (empty if the node was a singleton).
    ///
    /// **Note**: Unlike `disconnect_nodes` (which preserves one existing network
    /// ID), removal assigns fresh IDs to *all* resulting components. The caller
    /// must create new `FluidNetwork` objects for every resulting ID and remove
    /// the old one.
    ///
    /// `next_network_id` is the World-level counter for allocating new network IDs.
    pub fn remove_node(
        &mut self,
        node_id: FluidNodeId,
        next_network_id: &mut u32,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(FluidNodeError::NodeNotFound(node_id))?;

        // Require explicit detach of all entities first
        if !node.attached_entities.is_empty() {
            return Err(FluidNodeError::HasAttachedEntities);
        }

        let node = self.nodes.remove(&node_id).unwrap();
        let old_network = node.network;

        // Remove from reverse index
        if let Some(set) = self.network_to_nodes.get_mut(&old_network) {
            set.remove(&node_id);
            if set.is_empty() {
                self.network_to_nodes.remove(&old_network);
            }
        }

        // Remove connections from adjacent nodes
        for adjacent_id in &node.connections {
            if let Some(adjacent) = self.nodes.get_mut(adjacent_id) {
                adjacent.connections.remove(&node_id);
            }
        }

        // If the node had connections, we may have split the network.
        // Recompute connected components for all affected nodes.
        let resulting_networks = if !node.connections.is_empty() {
            self.recompute_networks_for_components_returning_ids(
                old_network,
                &node.connections,
                next_network_id,
            )
        } else {
            Vec::new()
        };

        Ok(FluidNodeRemovalResult {
            old_network,
            resulting_networks,
            affected_factories: Vec::new(),
        })
    }

    /// Connect two fluid nodes. If they were in different networks, the networks merge.
    ///
    /// **Note**: This method only validates graph connectivity, not fluid type compatibility.
    /// The caller (World) must check fluid type compatibility before calling this method.
    pub fn connect_nodes(
        &mut self,
        a: FluidNodeId,
        b: FluidNodeId,
    ) -> Result<FluidConnectionResult, FluidNodeError> {
        if !self.nodes.contains_key(&a) {
            return Err(FluidNodeError::NodeNotFound(a));
        }
        if !self.nodes.contains_key(&b) {
            return Err(FluidNodeError::NodeNotFound(b));
        }

        // Check if already connected
        let already_connected = self
            .nodes
            .get(&a)
            .map(|node| node.connections.contains(&b))
            .unwrap_or(false);

        if already_connected {
            return Err(FluidNodeError::AlreadyConnected);
        }

        // Add bidirectional connection
        self.nodes.get_mut(&a).unwrap().connections.insert(b);
        self.nodes.get_mut(&b).unwrap().connections.insert(a);

        // Get current networks
        let network_a = self.nodes.get(&a).unwrap().network;
        let network_b = self.nodes.get(&b).unwrap().network;

        // If already same network, nothing to merge
        if network_a == network_b {
            return Ok(FluidConnectionResult {
                resulting_network: network_a,
                absorbed_network: None,
            });
        }

        // Merge networks: keep the larger component to minimize work.
        // Tiebreaker: keep lower ID for determinism.
        let size_a = self.network_to_nodes.get(&network_a).map_or(0, |s| s.len());
        let size_b = self.network_to_nodes.get(&network_b).map_or(0, |s| s.len());
        let (keep_network, absorb_network) =
            if size_a > size_b || (size_a == size_b && network_a.0 <= network_b.0) {
                (network_a, network_b)
            } else {
                (network_b, network_a)
            };

        // Move only the absorbed network's nodes — O(smaller component)
        let absorbed_nodes = self
            .network_to_nodes
            .remove(&absorb_network)
            .unwrap_or_default();
        for &node_id in &absorbed_nodes {
            if let Some(node) = self.nodes.get_mut(&node_id) {
                node.network = keep_network;
            }
        }
        self.network_to_nodes
            .get_mut(&keep_network)
            .unwrap()
            .extend(absorbed_nodes);

        Ok(FluidConnectionResult {
            resulting_network: keep_network,
            absorbed_network: Some(absorb_network),
        })
    }

    /// Disconnect two fluid nodes. May cause network to split.
    ///
    /// `next_network_id` is the World-level counter for allocating new network IDs.
    pub fn disconnect_nodes(
        &mut self,
        a: FluidNodeId,
        b: FluidNodeId,
        next_network_id: &mut u32,
    ) -> Result<FluidDisconnectionResult, FluidNodeError> {
        if !self.nodes.contains_key(&a) {
            return Err(FluidNodeError::NodeNotFound(a));
        }
        if !self.nodes.contains_key(&b) {
            return Err(FluidNodeError::NodeNotFound(b));
        }

        // Check if actually connected
        let is_connected = self
            .nodes
            .get(&a)
            .map(|node| node.connections.contains(&b))
            .unwrap_or(false);

        if !is_connected {
            return Err(FluidNodeError::NotConnected);
        }

        // Remove bidirectional connection
        self.nodes.get_mut(&a).unwrap().connections.remove(&b);
        self.nodes.get_mut(&b).unwrap().connections.remove(&a);

        // Check if this caused a split by seeing if a and b are still connected
        let still_connected = self.are_nodes_connected(a, b);

        if still_connected {
            // No split - they're still in same connected component
            let network = self.nodes.get(&a).unwrap().network;
            Ok(FluidDisconnectionResult {
                network_a: network,
                network_b: network,
            })
        } else {
            // Split occurred - recompute networks for both components
            let mut visited = HashSet::new();
            visited.insert(a);
            let _component_a = self.find_connected_component(a, &mut visited);

            visited.insert(b);
            let component_b = self.find_connected_component(b, &mut visited);

            // Assign new network IDs
            let network_a = self.nodes.get(&a).unwrap().network; // Keep original for component A
            let network_b = FluidNetworkId(*next_network_id); // New network for component B
            *next_network_id += 1;

            // Update component B nodes and reverse index
            if let Some(set_a) = self.network_to_nodes.get_mut(&network_a) {
                for &node_id in &component_b {
                    set_a.remove(&node_id);
                }
            }
            let mut set_b = HashSet::with_capacity(component_b.len());
            for node_id in component_b {
                if let Some(node) = self.nodes.get_mut(&node_id) {
                    node.network = network_b;
                }
                set_b.insert(node_id);
            }
            self.network_to_nodes.insert(network_b, set_b);

            Ok(FluidDisconnectionResult {
                network_a,
                network_b,
            })
        }
    }

    /// Attach an entity to a fluid node.
    pub fn attach_entity(
        &mut self,
        entity: FluidEntityId,
        node_id: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        // Check if entity already attached
        if self.entity_to_node.contains_key(&entity) {
            return Err(FluidNodeError::EntityAlreadyAttached);
        }

        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(FluidNodeError::NodeNotFound(node_id))?;

        node.attached_entities.insert(entity);
        self.entity_to_node.insert(entity, node_id);

        Ok(())
    }

    /// Detach an entity from its fluid node.
    pub fn detach_entity(&mut self, entity: FluidEntityId) -> Result<(), FluidNodeError> {
        let node_id = self
            .entity_to_node
            .remove(&entity)
            .ok_or(FluidNodeError::EntityNotFound)?;

        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.attached_entities.remove(&entity);
        }

        Ok(())
    }

    /// Get which network a node belongs to.
    pub fn network_for_node(&self, node_id: FluidNodeId) -> Option<FluidNetworkId> {
        self.nodes.get(&node_id).map(|node| node.network)
    }

    /// Get which node an entity is attached to.
    pub fn node_for_entity(&self, entity: FluidEntityId) -> Option<FluidNodeId> {
        self.entity_to_node.get(&entity).copied()
    }

    /// Get which network an entity is on.
    pub fn network_for_entity(&self, entity: FluidEntityId) -> Option<FluidNetworkId> {
        self.entity_to_node
            .get(&entity)
            .and_then(|node_id| self.nodes.get(node_id))
            .map(|node| node.network)
    }

    /// Get all nodes in a network.
    pub fn nodes_in_network(&self, network: FluidNetworkId) -> Vec<FluidNodeId> {
        self.network_to_nodes
            .get(&network)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Get all entities attached to a node.
    pub fn entities_on_node(&self, node_id: FluidNodeId) -> Vec<FluidEntityId> {
        self.nodes
            .get(&node_id)
            .map(|node| node.attached_entities.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Get all entities in a network (across all nodes).
    pub fn entities_in_network(&self, network: FluidNetworkId) -> Vec<FluidEntityId> {
        self.network_to_nodes
            .get(&network)
            .map(|node_ids| {
                node_ids
                    .iter()
                    .filter_map(|id| self.nodes.get(id))
                    .flat_map(|node| node.attached_entities.iter().copied())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get all unique networks currently in use.
    pub fn all_networks(&self) -> HashSet<FluidNetworkId> {
        self.network_to_nodes.keys().copied().collect()
    }

    /// Returns true if the node exists.
    pub fn contains_node(&self, node_id: FluidNodeId) -> bool {
        self.nodes.contains_key(&node_id)
    }

    // === Internal helpers ===

    /// Check if two nodes are in the same connected component via BFS.
    fn are_nodes_connected(&self, start: FluidNodeId, target: FluidNodeId) -> bool {
        if start == target {
            return true;
        }

        let mut visited = HashSet::new();
        let mut queue = VecDeque::new();
        queue.push_back(start);
        visited.insert(start);

        while let Some(current) = queue.pop_front() {
            if current == target {
                return true;
            }

            if let Some(node) = self.nodes.get(&current) {
                for &neighbor in &node.connections {
                    if visited.insert(neighbor) {
                        queue.push_back(neighbor);
                    }
                }
            }
        }

        false
    }

    /// Find all nodes in the connected component containing start.
    fn find_connected_component(
        &self,
        start: FluidNodeId,
        visited: &mut HashSet<FluidNodeId>,
    ) -> HashSet<FluidNodeId> {
        let mut component = HashSet::new();
        let mut queue = VecDeque::new();
        queue.push_back(start);
        component.insert(start);

        while let Some(current) = queue.pop_front() {
            if let Some(node) = self.nodes.get(&current) {
                for &neighbor in &node.connections {
                    if visited.insert(neighbor) && component.insert(neighbor) {
                        queue.push_back(neighbor);
                    }
                }
            }
        }

        component
    }

    /// Recompute network assignments for multiple disconnected components.
    /// Returns the newly assigned network IDs.
    ///
    /// `old_network` is the network the seed nodes belonged to before this
    /// recomputation — its reverse-index entry is removed and replaced by
    /// per-component entries.
    fn recompute_networks_for_components_returning_ids(
        &mut self,
        old_network: FluidNetworkId,
        seed_nodes: &HashSet<FluidNodeId>,
        next_network_id: &mut u32,
    ) -> Vec<FluidNetworkId> {
        let mut visited = HashSet::new();
        let mut components = Vec::new();

        for &seed in seed_nodes {
            if !visited.contains(&seed) && self.nodes.contains_key(&seed) {
                let component = self.find_connected_component(seed, &mut visited);
                components.push(component);
            }
        }

        // Remove old network from reverse index (nodes have been redistributed)
        self.network_to_nodes.remove(&old_network);

        // Assign network IDs to each component and build new reverse index entries
        let mut new_ids = Vec::with_capacity(components.len());
        for component in components {
            let network_id = FluidNetworkId(*next_network_id);
            *next_network_id += 1;

            for &node_id in &component {
                if let Some(node) = self.nodes.get_mut(&node_id) {
                    node.network = network_id;
                }
            }
            self.network_to_nodes.insert(network_id, component);
            new_ids.push(network_id);
        }
        new_ids
    }

    /// Validates that the reverse index (`network_to_nodes`) is consistent
    /// with the forward mapping (`node.network`).
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        // Every node must appear in its network's reverse-index set
        for (&node_id, node) in &self.nodes {
            let set = self.network_to_nodes.get(&node.network);
            debug_assert!(
                set.is_some_and(|s| s.contains(&node_id)),
                "node {} claims network {} but reverse index disagrees",
                node_id.0,
                node.network.0
            );
        }
        // Every reverse-index entry must be non-empty and point to valid nodes
        for (&net_id, node_set) in &self.network_to_nodes {
            debug_assert!(
                !node_set.is_empty(),
                "network_to_nodes has empty set for network {}",
                net_id.0
            );
            for &node_id in node_set {
                let node = self.nodes.get(&node_id);
                debug_assert!(
                    node.is_some_and(|n| n.network == net_id),
                    "reverse index says node {} is in network {} but forward map disagrees",
                    node_id.0,
                    net_id.0
                );
            }
        }
        // Total node count must match
        let reverse_total: usize = self.network_to_nodes.values().map(|s| s.len()).sum();
        debug_assert_eq!(
            reverse_total,
            self.nodes.len(),
            "reverse index total ({}) != nodes count ({})",
            reverse_total,
            self.nodes.len()
        );
    }
}

impl Default for FluidNodeGraph {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FactoryId, FactoryRef, FluidTankId, SegmentId};

    #[test]
    fn test_add_node_creates_singleton_network() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node_a, net_a) = graph.add_node(&mut nid);
        let (node_b, net_b) = graph.add_node(&mut nid);

        assert_eq!(graph.network_for_node(node_a), Some(net_a));
        assert_eq!(graph.network_for_node(node_b), Some(net_b));

        // Each node should be in its own network
        assert_ne!(net_a, net_b);
    }

    #[test]
    fn test_connect_nodes_merges_networks() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node_a, net_a) = graph.add_node(&mut nid);
        let (node_b, net_b) = graph.add_node(&mut nid);
        assert_ne!(net_a, net_b);

        let result = graph.connect_nodes(node_a, node_b).unwrap();

        // Equal-size singletons: tiebreaker keeps lower ID
        let expected_network = if net_a.0 < net_b.0 { net_a } else { net_b };
        assert_eq!(result.resulting_network, expected_network);
        assert!(result.absorbed_network.is_some());

        // Both nodes should now be in same network
        assert_eq!(graph.network_for_node(node_a), Some(expected_network));
        assert_eq!(graph.network_for_node(node_b), Some(expected_network));
    }

    #[test]
    fn test_disconnect_without_split() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node_a, _) = graph.add_node(&mut nid);
        let (node_b, _) = graph.add_node(&mut nid);
        let (node_c, _) = graph.add_node(&mut nid);

        // Connect in a triangle: A-B, B-C, C-A
        graph.connect_nodes(node_a, node_b).unwrap();
        graph.connect_nodes(node_b, node_c).unwrap();
        graph.connect_nodes(node_c, node_a).unwrap();

        let network_before = graph.network_for_node(node_a).unwrap();

        // Disconnect A-B (but A and B still connected via C)
        let result = graph.disconnect_nodes(node_a, node_b, &mut nid).unwrap();

        assert!(!result.did_split());
        assert_eq!(result.network_a, result.network_b);
        assert_eq!(result.network_a, network_before);
    }

    #[test]
    fn test_disconnect_with_split() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node_a, _) = graph.add_node(&mut nid);
        let (node_b, _) = graph.add_node(&mut nid);

        graph.connect_nodes(node_a, node_b).unwrap();

        let result = graph.disconnect_nodes(node_a, node_b, &mut nid).unwrap();

        assert!(result.did_split());
        assert_ne!(result.network_a, result.network_b);
    }

    #[test]
    fn test_attach_tank_entity() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node, _) = graph.add_node(&mut nid);
        let tank = FluidEntityId::Tank(FluidTankId::new(0, 0));

        graph.attach_entity(tank, node).unwrap();

        let network = graph.network_for_node(node).unwrap();
        assert_eq!(graph.network_for_entity(tank), Some(network));
        assert_eq!(graph.node_for_entity(tank), Some(node));

        let entities = graph.entities_on_node(node);
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0], tank);
    }

    #[test]
    fn test_attach_factory_port_entity() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node, _) = graph.add_node(&mut nid);
        let seg = SegmentId::new(0, 0);
        let factory = FactoryRef::new(seg, FactoryId::new(0, 0));
        let entity = FluidEntityId::FactoryInput(factory, 0);

        graph.attach_entity(entity, node).unwrap();

        let network = graph.network_for_node(node).unwrap();
        assert_eq!(graph.network_for_entity(entity), Some(network));
    }

    #[test]
    fn test_detach_entity() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node, _) = graph.add_node(&mut nid);
        let tank = FluidEntityId::Tank(FluidTankId::new(0, 0));

        graph.attach_entity(tank, node).unwrap();
        graph.detach_entity(tank).unwrap();

        assert_eq!(graph.network_for_entity(tank), None);
        assert_eq!(graph.node_for_entity(tank), None);
        assert!(graph.entities_on_node(node).is_empty());
    }

    #[test]
    fn test_remove_node_requires_detach() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node, _) = graph.add_node(&mut nid);
        let tank = FluidEntityId::Tank(FluidTankId::new(0, 0));

        graph.attach_entity(tank, node).unwrap();

        // Should fail because entity is attached
        let result = graph.remove_node(node, &mut nid);
        assert!(matches!(result, Err(FluidNodeError::HasAttachedEntities)));

        // Detach and try again
        graph.detach_entity(tank).unwrap();
        let result = graph.remove_node(node, &mut nid);
        assert!(result.is_ok());
    }

    #[test]
    fn test_entities_in_network() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;
        let (node_a, _) = graph.add_node(&mut nid);
        let (node_b, _) = graph.add_node(&mut nid);

        let tank_a = FluidEntityId::Tank(FluidTankId::new(0, 0));
        let tank_b = FluidEntityId::Tank(FluidTankId::new(1, 0));

        graph.attach_entity(tank_a, node_a).unwrap();
        graph.attach_entity(tank_b, node_b).unwrap();

        // Connect nodes to merge networks
        graph.connect_nodes(node_a, node_b).unwrap();

        let network = graph.network_for_node(node_a).unwrap();
        let entities = graph.entities_in_network(network);

        assert_eq!(entities.len(), 2);
        assert!(entities.contains(&tank_a));
        assert!(entities.contains(&tank_b));
    }

    #[test]
    fn test_merge_keeps_larger_network() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;

        // Build a 3-node network
        let (a1, _) = graph.add_node(&mut nid);
        let (a2, _) = graph.add_node(&mut nid);
        let (a3, _) = graph.add_node(&mut nid);
        graph.connect_nodes(a1, a2).unwrap();
        graph.connect_nodes(a2, a3).unwrap();
        let net_large = graph.network_for_node(a1).unwrap();

        // Build a 1-node network
        let (b1, net_small) = graph.add_node(&mut nid);
        assert_ne!(net_large, net_small);

        // Connect small into large — larger network should survive
        let result = graph.connect_nodes(a1, b1).unwrap();
        assert_eq!(result.resulting_network, net_large);
        assert_eq!(result.absorbed_network, Some(net_small));

        // All four nodes in the surviving network
        let nodes = graph.nodes_in_network(net_large);
        assert_eq!(nodes.len(), 4);
    }

    #[test]
    fn test_reverse_index_after_remove_bridge() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = 0u32;

        // A - B - C  (B is a bridge)
        let (a, _) = graph.add_node(&mut nid);
        let (b, _) = graph.add_node(&mut nid);
        let (c, _) = graph.add_node(&mut nid);
        graph.connect_nodes(a, b).unwrap();
        graph.connect_nodes(b, c).unwrap();

        let result = graph.remove_node(b, &mut nid).unwrap();
        assert_eq!(result.resulting_networks.len(), 2);

        // Each resulting network should have exactly 1 node via reverse index
        for &net_id in &result.resulting_networks {
            let nodes = graph.nodes_in_network(net_id);
            assert_eq!(nodes.len(), 1);
        }

        // Old network should have no nodes
        assert!(graph.nodes_in_network(result.old_network).is_empty());
    }
}
