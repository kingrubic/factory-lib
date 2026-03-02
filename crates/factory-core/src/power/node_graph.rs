//! Power node graph for abstract power distribution topology.
//!
//! Power nodes are abstract connection points that form a graph. Core computes
//! power networks as connected components of this graph. Entities (factories,
//! fuel generators) attach to nodes, not directly to networks.
//!
//! This design keeps core spatial-agnostic: the game layer decides what "nearby"
//! means and builds the graph accordingly (3D distance, 2D grid, hex, etc.).

use factory_types::{PowerNetworkId, PowerNodeId, PoweredEntityId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// Error types for power node operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PowerNodeError {
    NodeNotFound(PowerNodeId),
    /// The power network was not found.
    NetworkNotFound(PowerNetworkId),
    AlreadyConnected,
    NotConnected,
    EntityNotFound,
    EntityAlreadyAttached,
    /// Entity doesn't require power (energy_per_tick = 0).
    /// Factories with no power requirements should not be attached to power nodes.
    PowerNotRequired,
}

impl std::fmt::Display for PowerNodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NodeNotFound(id) => write!(f, "power node {} not found", id.0),
            Self::NetworkNotFound(id) => write!(f, "power network {} not found", id.0),
            Self::AlreadyConnected => write!(f, "nodes are already connected"),
            Self::NotConnected => write!(f, "nodes are not connected"),
            Self::EntityNotFound => write!(f, "entity not found"),
            Self::EntityAlreadyAttached => {
                write!(f, "entity is already attached to a power node")
            }
            Self::PowerNotRequired => write!(f, "entity does not require power"),
        }
    }
}

impl std::error::Error for PowerNodeError {}

/// Result of connecting two power nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionResult {
    /// The network that survives after the connection
    pub resulting_network: PowerNetworkId,
    /// If networks merged, this is the absorbed network (now invalid)
    pub absorbed_network: Option<PowerNetworkId>,
}

/// Result of disconnecting two power nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisconnectionResult {
    /// The network that node `a` now belongs to
    pub network_a: PowerNetworkId,
    /// The network that node `b` now belongs to (same as network_a if no split)
    pub network_b: PowerNetworkId,
}

impl DisconnectionResult {
    /// Returns true if the disconnection caused a network split.
    pub fn did_split(&self) -> bool {
        self.network_a != self.network_b
    }
}

/// Result of removing a power node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRemovalResult {
    /// The network the removed node was on before removal.
    pub old_network: PowerNetworkId,
    /// Network IDs assigned to the surviving connected components.
    /// Empty if the removed node had no adjacent nodes (singleton).
    /// One element if removal didn't split anything.
    /// Multiple elements if the node was a bridge and removal split the graph.
    pub resulting_networks: Vec<PowerNetworkId>,
}

/// Internal node data.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
struct PowerNode {
    /// Which network this node currently belongs to
    network: PowerNetworkId,
    /// Adjacent nodes in the graph
    connections: HashSet<PowerNodeId>,
    /// Entities attached to this node
    attached_entities: HashSet<PoweredEntityId>,
}

/// Power node graph managing topology and network assignments.
#[derive(Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PowerNodeGraph {
    /// Storage for all power nodes
    nodes: HashMap<PowerNodeId, PowerNode>,
    /// Next node ID to assign
    next_node_id: usize,
    /// Next network ID to assign
    next_network_id: usize,
    /// Reverse mapping: entity -> node
    entity_to_node: HashMap<PoweredEntityId, PowerNodeId>,
}

impl PowerNodeGraph {
    /// Create a new empty power node graph.
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            next_node_id: 0,
            next_network_id: 0,
            entity_to_node: HashMap::new(),
        }
    }

    /// Add a new power node. Returns the node ID.
    /// The node is created in its own singleton network.
    pub fn add_node(&mut self) -> PowerNodeId {
        let node_id = PowerNodeId(self.next_node_id as u32);
        self.next_node_id += 1;

        let network_id = PowerNetworkId(self.next_network_id as u32);
        self.next_network_id += 1;

        self.nodes.insert(
            node_id,
            PowerNode {
                network: network_id,
                connections: HashSet::new(),
                attached_entities: HashSet::new(),
            },
        );

        node_id
    }

    /// Remove a power node and all its connections.
    /// Attached entities are detached. May cause network splits.
    ///
    /// Returns the old network and the list of new network IDs assigned to
    /// surviving connected components (empty if the node was a singleton).
    pub fn remove_node(
        &mut self,
        node_id: PowerNodeId,
    ) -> Result<NodeRemovalResult, PowerNodeError> {
        let node = self
            .nodes
            .remove(&node_id)
            .ok_or(PowerNodeError::NodeNotFound(node_id))?;

        let old_network = node.network;

        // Remove entity mappings
        for entity in &node.attached_entities {
            self.entity_to_node.remove(entity);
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
            self.recompute_networks_for_components_returning_ids(&node.connections)
        } else {
            Vec::new()
        };

        Ok(NodeRemovalResult {
            old_network,
            resulting_networks,
        })
    }

    /// Connect two power nodes. If they were in different networks, the networks merge.
    pub fn connect_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<ConnectionResult, PowerNodeError> {
        if !self.nodes.contains_key(&a) {
            return Err(PowerNodeError::NodeNotFound(a));
        }
        if !self.nodes.contains_key(&b) {
            return Err(PowerNodeError::NodeNotFound(b));
        }

        // Check if already connected
        let already_connected = self
            .nodes
            .get(&a)
            .map(|node| node.connections.contains(&b))
            .unwrap_or(false);

        if already_connected {
            return Err(PowerNodeError::AlreadyConnected);
        }

        // Add bidirectional connection
        self.nodes.get_mut(&a).unwrap().connections.insert(b);
        self.nodes.get_mut(&b).unwrap().connections.insert(a);

        // Get current networks
        let network_a = self.nodes.get(&a).unwrap().network;
        let network_b = self.nodes.get(&b).unwrap().network;

        // If already same network, nothing to do
        if network_a == network_b {
            return Ok(ConnectionResult {
                resulting_network: network_a,
                absorbed_network: None,
            });
        }

        // Merge networks: keep lower ID, absorb higher ID
        let (keep_network, absorb_network) = if network_a.0 < network_b.0 {
            (network_a, network_b)
        } else {
            (network_b, network_a)
        };

        // Update all nodes in absorbed network to point to keep_network
        for node in self.nodes.values_mut() {
            if node.network == absorb_network {
                node.network = keep_network;
            }
        }

        Ok(ConnectionResult {
            resulting_network: keep_network,
            absorbed_network: Some(absorb_network),
        })
    }

    /// Disconnect two power nodes. May cause network to split.
    pub fn disconnect_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<DisconnectionResult, PowerNodeError> {
        if !self.nodes.contains_key(&a) {
            return Err(PowerNodeError::NodeNotFound(a));
        }
        if !self.nodes.contains_key(&b) {
            return Err(PowerNodeError::NodeNotFound(b));
        }

        // Check if actually connected
        let is_connected = self
            .nodes
            .get(&a)
            .map(|node| node.connections.contains(&b))
            .unwrap_or(false);

        if !is_connected {
            return Err(PowerNodeError::NotConnected);
        }

        // Remove bidirectional connection
        self.nodes.get_mut(&a).unwrap().connections.remove(&b);
        self.nodes.get_mut(&b).unwrap().connections.remove(&a);

        // Check if this caused a split by seeing if a and b are still connected
        let still_connected = self.are_nodes_connected(a, b);

        if still_connected {
            // No split - they're still in same connected component
            let network = self.nodes.get(&a).unwrap().network;
            Ok(DisconnectionResult {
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
            let network_b = PowerNetworkId(self.next_network_id as u32); // New network for component B
            self.next_network_id += 1;

            // Update component B nodes
            for node_id in component_b {
                self.nodes.get_mut(&node_id).unwrap().network = network_b;
            }

            Ok(DisconnectionResult {
                network_a,
                network_b,
            })
        }
    }

    /// Attach an entity to a power node. Entity joins the node's network.
    pub fn attach_entity(
        &mut self,
        entity: PoweredEntityId,
        node_id: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        // Check if entity already attached
        if self.entity_to_node.contains_key(&entity) {
            return Err(PowerNodeError::EntityAlreadyAttached);
        }

        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(PowerNodeError::NodeNotFound(node_id))?;

        node.attached_entities.insert(entity);
        self.entity_to_node.insert(entity, node_id);

        Ok(())
    }

    /// Detach an entity from power.
    pub fn detach_entity(&mut self, entity: PoweredEntityId) -> Result<(), PowerNodeError> {
        let node_id = self
            .entity_to_node
            .remove(&entity)
            .ok_or(PowerNodeError::EntityNotFound)?;

        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.attached_entities.remove(&entity);
        }

        Ok(())
    }

    /// Get which network a node belongs to.
    pub fn network_for_node(&self, node_id: PowerNodeId) -> Option<PowerNetworkId> {
        self.nodes.get(&node_id).map(|node| node.network)
    }

    /// Get which network an entity is on.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId> {
        self.entity_to_node
            .get(&entity)
            .and_then(|node_id| self.nodes.get(node_id))
            .map(|node| node.network)
    }

    /// Get all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> Vec<PowerNodeId> {
        self.nodes
            .iter()
            .filter(|(_, node)| node.network == network)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Get all entities attached to a node.
    pub fn entities_on_node(&self, node_id: PowerNodeId) -> Vec<PoweredEntityId> {
        self.nodes
            .get(&node_id)
            .map(|node| node.attached_entities.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Get all unique networks currently in use.
    pub fn all_networks(&self) -> HashSet<PowerNetworkId> {
        self.nodes.values().map(|node| node.network).collect()
    }

    // === Internal helpers ===

    /// Check if two nodes are in the same connected component via BFS.
    fn are_nodes_connected(&self, start: PowerNodeId, target: PowerNodeId) -> bool {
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
        start: PowerNodeId,
        visited: &mut HashSet<PowerNodeId>,
    ) -> HashSet<PowerNodeId> {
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
    fn recompute_networks_for_components_returning_ids(
        &mut self,
        seed_nodes: &HashSet<PowerNodeId>,
    ) -> Vec<PowerNetworkId> {
        let mut visited = HashSet::new();
        let mut components = Vec::new();

        for &seed in seed_nodes {
            if !visited.contains(&seed) && self.nodes.contains_key(&seed) {
                let component = self.find_connected_component(seed, &mut visited);
                components.push(component);
            }
        }

        // Assign network IDs to each component
        let mut new_ids = Vec::with_capacity(components.len());
        for component in components {
            let network_id = PowerNetworkId(self.next_network_id as u32);
            self.next_network_id += 1;

            for node_id in component {
                if let Some(node) = self.nodes.get_mut(&node_id) {
                    node.network = network_id;
                }
            }
            new_ids.push(network_id);
        }
        new_ids
    }
}

impl Default for PowerNodeGraph {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FactoryId, FactoryRef, SegmentId};

    #[test]
    fn test_add_node_creates_singleton_network() {
        let mut graph = PowerNodeGraph::new();
        let node_a = graph.add_node();
        let node_b = graph.add_node();

        let net_a = graph.network_for_node(node_a).unwrap();
        let net_b = graph.network_for_node(node_b).unwrap();

        // Each node should be in its own network
        assert_ne!(net_a, net_b);
    }

    #[test]
    fn test_connect_nodes_merges_networks() {
        let mut graph = PowerNodeGraph::new();
        let node_a = graph.add_node();
        let node_b = graph.add_node();

        let net_a = graph.network_for_node(node_a).unwrap();
        let net_b = graph.network_for_node(node_b).unwrap();
        assert_ne!(net_a, net_b);

        let result = graph.connect_nodes(node_a, node_b).unwrap();

        // Should merge into lower ID network
        let expected_network = if net_a.0 < net_b.0 { net_a } else { net_b };
        assert_eq!(result.resulting_network, expected_network);
        assert!(result.absorbed_network.is_some());

        // Both nodes should now be in same network
        assert_eq!(graph.network_for_node(node_a), Some(expected_network));
        assert_eq!(graph.network_for_node(node_b), Some(expected_network));
    }

    #[test]
    fn test_disconnect_without_split() {
        let mut graph = PowerNodeGraph::new();
        let node_a = graph.add_node();
        let node_b = graph.add_node();
        let node_c = graph.add_node();

        // Connect in a triangle: A-B, B-C, C-A
        graph.connect_nodes(node_a, node_b).unwrap();
        graph.connect_nodes(node_b, node_c).unwrap();
        graph.connect_nodes(node_c, node_a).unwrap();

        let network_before = graph.network_for_node(node_a).unwrap();

        // Disconnect A-B (but A and B still connected via C)
        let result = graph.disconnect_nodes(node_a, node_b).unwrap();

        assert!(!result.did_split());
        assert_eq!(result.network_a, result.network_b);
        assert_eq!(result.network_a, network_before);
    }

    #[test]
    fn test_disconnect_with_split() {
        let mut graph = PowerNodeGraph::new();
        let node_a = graph.add_node();
        let node_b = graph.add_node();

        graph.connect_nodes(node_a, node_b).unwrap();

        let result = graph.disconnect_nodes(node_a, node_b).unwrap();

        assert!(result.did_split());
        assert_ne!(result.network_a, result.network_b);
    }

    #[test]
    fn test_attach_entity() {
        let mut graph = PowerNodeGraph::new();
        let node = graph.add_node();
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0, 0)));

        graph.attach_entity(entity, node).unwrap();

        let network = graph.network_for_node(node).unwrap();
        assert_eq!(graph.network_for_entity(entity), Some(network));

        let entities = graph.entities_on_node(node);
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0], entity);
    }

    #[test]
    fn test_detach_entity() {
        let mut graph = PowerNodeGraph::new();
        let node = graph.add_node();
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0, 0)));

        graph.attach_entity(entity, node).unwrap();
        graph.detach_entity(entity).unwrap();

        assert_eq!(graph.network_for_entity(entity), None);
        assert!(graph.entities_on_node(node).is_empty());
    }

    #[test]
    fn test_remove_node_detaches_entities() {
        let mut graph = PowerNodeGraph::new();
        let node = graph.add_node();
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0, 0)));

        graph.attach_entity(entity, node).unwrap();
        graph.remove_node(node).unwrap();

        assert_eq!(graph.network_for_entity(entity), None);
    }
}
