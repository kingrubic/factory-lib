//! Power node graph for abstract power distribution topology.
//!
//! Power nodes are abstract connection points that form a graph. Core computes
//! power networks as connected components of this graph. Entities (factories,
//! fuel generators) attach to nodes, not directly to networks.
//!
//! This design keeps core spatial-agnostic: the game layer decides what "nearby"
//! means and builds the graph accordingly (3D distance, 2D grid, hex, etc.).

use factory_types::{PowerNetworkId, PowerNodeId, PoweredEntityId};

use crate::power::PowerNetwork;
use crate::utils::DenseMap;
use crate::utils::node_graph::NetworkIdAllocator;

/// Slot-reusing allocator backing `PowerNetworkId` with `DenseMap::allocate`
/// (post-#83 Part B).
///
/// Every mint for power networks flows through this — `add_power_node`,
/// `reconcile_node_removal_split`, and `disconnect_power_nodes` all call
/// `add_node` / `remove_node` / `disconnect_nodes` on `PowerNodeGraph`
/// which ask this allocator. Freed slots are reused, so build/destroy
/// loops and network merges do not climb the `u32` counter.
///
/// Also owns the bump on the per-slot generation sidecar
/// (`Universe::power_network_generations`, see umbrella #72): a fresh slot
/// starts at generation `0`, and every reuse of a freed slot increments
/// its sidecar entry (`wrapping_add(1)`). This is the single mint point
/// for the power network ABA defense.
///
/// The allocator eagerly materializes an empty `PowerNetwork` inside the
/// `DenseMap` — callers that need to write into the network after mint
/// look it up by the returned id.
pub struct PowerNetAlloc<'a> {
    pub networks: &'a mut DenseMap<PowerNetworkId, PowerNetwork>,
    pub generations: &'a mut Vec<u16>,
}

impl<'a> PowerNetAlloc<'a> {
    pub fn new(
        networks: &'a mut DenseMap<PowerNetworkId, PowerNetwork>,
        generations: &'a mut Vec<u16>,
    ) -> Self {
        Self {
            networks,
            generations,
        }
    }
}

impl NetworkIdAllocator<PowerNetworkId> for PowerNetAlloc<'_> {
    fn allocate(&mut self) -> PowerNetworkId {
        let id = self.networks.allocate(PowerNetwork::new());
        bump_generation_on_allocate(self.generations, id.idx());
        debug_assert_eq!(
            self.generations.len(),
            self.networks.capacity(),
            "power_network_generations sidecar desynced from power_networks after PowerNetAlloc::allocate",
        );
        id
    }
}

/// Maintains a per-slot generation sidecar after a `DenseMap::allocate`
/// call. Fresh slot → push `0`. Reused slot → `wrapping_add(1)`. See
/// #76/#83 for the u16 safety precondition.
///
/// Generic over id type (the caller passes `id.idx()`) so the same
/// helper serves `PowerNetAlloc` and `DroneNetAlloc`.
///
/// Invariant: after this call, `generations.len() ==
/// networks.capacity()` of the backing `DenseMap`.
#[inline]
pub(crate) fn bump_generation_on_allocate(generations: &mut Vec<u16>, idx: usize) {
    if idx == generations.len() {
        generations.push(0);
    } else {
        debug_assert!(
            idx < generations.len(),
            "generation sidecar out of sync: idx={idx} len={}",
            generations.len(),
        );
        generations[idx] = generations[idx].wrapping_add(1);
    }
}

/// Error types for power node operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
    /// The two power node references belong to different worlds. Power
    /// networks are world-local; cross-world connections are not allowed.
    CrossWorldConnection {
        a: factory_types::WorldId,
        b: factory_types::WorldId,
    },
    /// The entity (`PoweredEntityId`) belongs to a segment that is owned by
    /// a different world than the facade. Returned by `WorldMut`'s
    /// `attach_to_power_node` / `detach_from_power` to distinguish a true
    /// cross-world handle from "entity not attached" or "entity unknown".
    EntityCrossWorld {
        segment: factory_types::SegmentId,
        facade_world: factory_types::WorldId,
    },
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
            Self::CrossWorldConnection { a, b } => write!(
                f,
                "cannot connect power nodes across worlds: {} vs {}",
                a.0, b.0
            ),
            Self::EntityCrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "powered entity's segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
        }
    }
}

impl std::error::Error for PowerNodeError {}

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

crate::utils::node_graph::define_node_graph! {
    graph_name: PowerNodeGraph,
    internal_node: PowerNode,
    node_id: PowerNodeId,
    network_id: PowerNetworkId,
    entity_id: PoweredEntityId,
    error_type: PowerNodeError,
    connection_result: ConnectionResult,
    disconnection_result: DisconnectionResult,
    error_node_not_found: NodeNotFound,
    error_already_connected: AlreadyConnected,
    error_not_connected: NotConnected,
    error_entity_not_found: EntityNotFound,
    error_entity_already_attached: EntityAlreadyAttached,
}

impl PowerNodeGraph {
    /// Add a new power node. Returns the node ID.
    /// The node is created in its own singleton network.
    ///
    /// `alloc` mints the singleton network's ID.
    pub fn add_node<A: NetworkIdAllocator<PowerNetworkId>>(
        &mut self,
        alloc: &mut A,
    ) -> PowerNodeId {
        let node_id = PowerNodeId(self.next_node_id as u32);
        self.next_node_id += 1;

        let network_id = alloc.allocate();

        self.nodes.insert(
            node_id,
            PowerNode {
                network: network_id,
                connections: BTreeSet::new(),
                attached_entities: BTreeSet::new(),
            },
        );
        self.network_to_nodes
            .entry(network_id)
            .or_default()
            .insert(node_id);

        node_id
    }

    /// Remove a power node and all its connections.
    /// Attached entities are detached. May cause network splits.
    ///
    /// Returns the old network and the list of new network IDs assigned to
    /// surviving connected components (empty if the node was a singleton).
    ///
    /// `alloc` mints new network IDs for each surviving component.
    pub fn remove_node<A: NetworkIdAllocator<PowerNetworkId>>(
        &mut self,
        node_id: PowerNodeId,
        alloc: &mut A,
    ) -> Result<NodeRemovalResult, PowerNodeError> {
        let node = self
            .nodes
            .remove(&node_id)
            .ok_or(PowerNodeError::NodeNotFound(node_id))?;

        let old_network = node.network;

        // Remove from reverse index
        if let Some(set) = self.network_to_nodes.get_mut(&old_network) {
            set.remove(&node_id);
            if set.is_empty() {
                self.network_to_nodes.remove(&old_network);
            }
        }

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
            self.recompute_networks_for_components_returning_ids(
                old_network,
                &node.connections,
                alloc,
            )
        } else {
            Vec::new()
        };

        Ok(NodeRemovalResult {
            old_network,
            resulting_networks,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FactoryId, FactoryRef, SegmentId};

    /// Owning counter allocator for graph-only unit tests. Production code
    /// uses [`PowerNetAlloc`], which borrows `Universe::next_power_network_id`.
    struct CounterAlloc(u32);
    impl NetworkIdAllocator<PowerNetworkId> for CounterAlloc {
        fn allocate(&mut self) -> PowerNetworkId {
            let id = PowerNetworkId(self.0);
            self.0 += 1;
            id
        }
    }

    #[test]
    fn test_add_node_creates_singleton_network() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node_a = graph.add_node(&mut nid);
        let node_b = graph.add_node(&mut nid);

        let net_a = graph.network_for_node(node_a).unwrap();
        let net_b = graph.network_for_node(node_b).unwrap();

        // Each node should be in its own network
        assert_ne!(net_a, net_b);
    }

    #[test]
    fn test_connect_nodes_merges_networks() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node_a = graph.add_node(&mut nid);
        let node_b = graph.add_node(&mut nid);

        let net_a = graph.network_for_node(node_a).unwrap();
        let net_b = graph.network_for_node(node_b).unwrap();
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
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node_a = graph.add_node(&mut nid);
        let node_b = graph.add_node(&mut nid);
        let node_c = graph.add_node(&mut nid);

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
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node_a = graph.add_node(&mut nid);
        let node_b = graph.add_node(&mut nid);

        graph.connect_nodes(node_a, node_b).unwrap();

        let result = graph.disconnect_nodes(node_a, node_b, &mut nid).unwrap();

        assert!(result.did_split());
        assert_ne!(result.network_a, result.network_b);
    }

    #[test]
    fn test_attach_entity() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node = graph.add_node(&mut nid);
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0)));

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
        let mut nid = CounterAlloc(0);
        let node = graph.add_node(&mut nid);
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0)));

        graph.attach_entity(entity, node).unwrap();
        graph.detach_entity(entity).unwrap();

        assert_eq!(graph.network_for_entity(entity), None);
        assert!(graph.entities_on_node(node).is_empty());
    }

    #[test]
    fn test_remove_node_detaches_entities() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let node = graph.add_node(&mut nid);
        let seg = SegmentId::new(0, 0);
        let entity = PoweredEntityId::Factory(FactoryRef::new(seg, FactoryId::new(0)));

        graph.attach_entity(entity, node).unwrap();
        graph.remove_node(node, &mut nid).unwrap();

        assert_eq!(graph.network_for_entity(entity), None);
    }

    #[test]
    fn test_merge_keeps_larger_network() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);

        // Build a 3-node network
        let a1 = graph.add_node(&mut nid);
        let a2 = graph.add_node(&mut nid);
        let a3 = graph.add_node(&mut nid);
        graph.connect_nodes(a1, a2).unwrap();
        graph.connect_nodes(a2, a3).unwrap();
        let net_large = graph.network_for_node(a1).unwrap();

        // Build a 1-node network
        let b1 = graph.add_node(&mut nid);
        let net_small = graph.network_for_node(b1).unwrap();
        assert_ne!(net_large, net_small);

        // Connect small into large — larger network should survive
        let result = graph.connect_nodes(a1, b1).unwrap();
        assert_eq!(result.resulting_network, net_large);
        assert_eq!(result.absorbed_network, Some(net_small));

        let nodes = graph.nodes_in_network(net_large);
        assert_eq!(nodes.len(), 4);
    }

    #[test]
    fn test_reverse_index_after_remove_bridge() {
        let mut graph = PowerNodeGraph::new();
        let mut nid = CounterAlloc(0);

        // A - B - C  (B is a bridge)
        let a = graph.add_node(&mut nid);
        let b = graph.add_node(&mut nid);
        let c = graph.add_node(&mut nid);
        graph.connect_nodes(a, b).unwrap();
        graph.connect_nodes(b, c).unwrap();

        let result = graph.remove_node(b, &mut nid).unwrap();
        assert_eq!(result.resulting_networks.len(), 2);

        for &net_id in &result.resulting_networks {
            let nodes = graph.nodes_in_network(net_id);
            assert_eq!(nodes.len(), 1);
        }

        assert!(graph.nodes_in_network(result.old_network).is_empty());
    }
}
