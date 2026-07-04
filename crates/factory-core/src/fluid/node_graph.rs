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

use factory_types::{
    EntityKind, FactoryRef, FluidEntityId, FluidNetworkId, FluidNodeGeneration, FluidNodeId,
    FluidType, SegmentId,
};

use crate::fluid::FluidNetwork;
use crate::utils::DenseMap;
use crate::utils::node_graph::NetworkIdAllocator;

/// Slot-reusing allocator backing fluid-graph network IDs with `DenseMap::allocate`.
///
/// Every mint on the fluid side (graph add_node, disconnect split, remove_node
/// split) flows through this — the resulting `FluidNetwork` is materialized in
/// `fluid_networks` at the same instant the graph learns the ID. Freed slots
/// are reused, so a build/destroy loop does not climb the `u16` counter.
///
/// Also owns the bump on the per-slot generation sidecar
/// (`Segment::fluid_network_generations`): a fresh slot starts at
/// generation `0`, and every reuse of a freed slot increments its sidecar
/// entry (`wrapping_add(1)`). This is the single mint point for the fluid
/// ABA defense.
///
/// Holds an optional `segment_id` to stamp on the new network (matches the
/// `set_segment_id(Some(segment_id))` that every non-test caller does).
pub struct FluidNetAlloc<'a> {
    pub networks: &'a mut DenseMap<FluidNetworkId, FluidNetwork>,
    pub generations: &'a mut Vec<u16>,
    pub segment_id: Option<SegmentId>,
}

impl<'a> FluidNetAlloc<'a> {
    pub fn new(
        networks: &'a mut DenseMap<FluidNetworkId, FluidNetwork>,
        generations: &'a mut Vec<u16>,
        segment_id: SegmentId,
    ) -> Self {
        Self {
            networks,
            generations,
            segment_id: Some(segment_id),
        }
    }
}

impl NetworkIdAllocator<FluidNetworkId> for FluidNetAlloc<'_> {
    fn allocate(&mut self) -> FluidNetworkId {
        let mut network = FluidNetwork::new();
        network.set_segment_id(self.segment_id);
        debug_assert!(
            self.networks.len() < factory_types::SEGMENT_LOCAL_ID_CAP,
            "FluidNetworkId space exhausted: allocate would mint the NONE sentinel"
        );
        let id = self.networks.allocate(network);
        crate::world::segment::bump_generation_on_allocate(self.generations, id);
        debug_assert_eq!(
            self.generations.len(),
            self.networks.capacity(),
            "fluid_network_generations sidecar desynced from fluid_networks after FluidNetAlloc::allocate",
        );
        id
    }
}

/// Error types for fluid node operations.
///
/// `#[non_exhaustive]` so adding new variants (e.g., future
/// `ShimInvariantBroken`-style internal-invariant reports) is a non-breaking
/// change for downstream `match` arms.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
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
    /// Cannot connect nodes: their networks belong to different segments.
    SegmentMismatch {
        segment_a: SegmentId,
        segment_b: SegmentId,
    },
    /// Cannot remove node: it still has attached entities.
    HasAttachedEntities,
    /// Cannot remove network: it still has nodes in the graph.
    NetworkHasNodes,
    /// Cannot flush: network has online production or consumption.
    NetworkInUse,
    /// Segment referenced by the factory was not found.
    SegmentNotFound,
    /// Segment belongs to a different world than the facade. Returned by
    /// world-scoped facade methods (`WorldMut`) to distinguish a true
    /// cross-world handle from "segment unknown to the universe".
    CrossWorld {
        segment: SegmentId,
        facade_world: factory_types::WorldId,
    },
    /// Factory referenced by the entity was not found.
    FactoryNotFound,
    /// Port index is out of range for the factory.
    PortIndexOutOfRange,
    /// Buffer is already attached to a network; detach first.
    AlreadyAttached(FluidNetworkId),
    /// Buffer is not attached to any network.
    AlreadyDetached,
    /// A fluid mint (node, singleton/split network, tank, or source) would
    /// exceed [`SEGMENT_LOCAL_ID_CAP`](factory_types::SEGMENT_LOCAL_ID_CAP) for
    /// the named family — the segment-local id space is full (#211). Surfaced
    /// by the direct fluid APIs; the wire/batch path carries the equivalent
    /// `MutationError::EntityCapExceeded` instead.
    EntityCapExceeded {
        kind: EntityKind,
    },
    /// A shim's post-commit invariant held a concrete ref and expected the
    /// apply helper to push a single result into the corresponding
    /// `CommitResult` vec / map, but the extraction was empty. Unreachable
    /// from direct-path callers; surfaces as a caller-visible error if a
    /// future apply-helper refactor widens the silent-skip conditions.
    ShimInvariantBroken,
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
            Self::SegmentMismatch {
                segment_a,
                segment_b,
            } => {
                write!(
                    f,
                    "cannot connect nodes: segment mismatch ({segment_a:?} vs {segment_b:?})"
                )
            }
            Self::HasAttachedEntities => {
                write!(f, "cannot remove node: has attached entities")
            }
            Self::NetworkHasNodes => {
                write!(f, "cannot remove network: it still has nodes in the graph")
            }
            Self::NetworkInUse => {
                write!(
                    f,
                    "cannot flush: network has online production or consumption"
                )
            }
            Self::SegmentNotFound => write!(f, "segment not found"),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
            Self::FactoryNotFound => write!(f, "factory not found"),
            Self::PortIndexOutOfRange => write!(f, "port index out of range"),
            Self::AlreadyAttached(id) => {
                write!(f, "buffer already attached to network {:?}", id)
            }
            Self::AlreadyDetached => write!(f, "buffer is not attached to any network"),
            Self::EntityCapExceeded { kind } => {
                write!(
                    f,
                    "fluid {:?} id space exhausted (> {} per segment)",
                    kind,
                    factory_types::SEGMENT_LOCAL_ID_CAP
                )
            }
            Self::ShimInvariantBroken => write!(f, "shim post-commit invariant broken"),
        }
    }
}

impl std::error::Error for FluidNodeError {}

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
    /// Factories affected by network reassignment (populated by Universe, not graph).
    pub affected_factories: Vec<FactoryRef>,
}

crate::utils::node_graph::define_node_graph! {
    graph_name: FluidNodeGraph,
    internal_node: FluidNode,
    node_id: FluidNodeId,
    network_id: FluidNetworkId,
    entity_id: FluidEntityId,
    error_type: FluidNodeError,
    connection_result: FluidConnectionResult,
    disconnection_result: FluidDisconnectionResult,
    error_node_not_found: NodeNotFound,
    error_already_connected: AlreadyConnected,
    error_not_connected: NotConnected,
    error_entity_not_found: EntityNotFound,
    error_entity_already_attached: EntityAlreadyAttached,
    // Opts the fluid graph into slot reuse + a generation sidecar: `FluidNodeId`
    // is u16, so a monotonic counter could exhaust the 65 536-ID space.
    node_generation: FluidNodeGeneration,
}

impl FluidNodeGraph {
    /// Add a new fluid node. Returns the node ID.
    /// The node is created in its own singleton network.
    ///
    /// Reuses the lowest freed `FluidNodeId` if one is available (bumping its
    /// generation), otherwise mints a fresh slot at the high-water mark. Read
    /// the new slot's generation back with [`Self::node_generation`].
    ///
    /// `alloc` mints the new network's ID (and materializes the backing
    /// `FluidNetwork` storage, in the `FluidNetAlloc` case).
    ///
    /// Returns `None` when the node id space is exhausted
    /// ([`SEGMENT_LOCAL_ID_CAP`](factory_types::SEGMENT_LOCAL_ID_CAP) live
    /// nodes, empty free list) — the node mint is checked **before** `alloc`
    /// runs, so a cap-hit mints neither a node nor a network (#211, zero
    /// partial materialization). Sanctioned ingresses pre-check
    /// [`Self::has_capacity`] and map `None` to a typed entity-cap error; the
    /// network side is pre-checked separately by the caller (the allocator seam
    /// stays infallible).
    pub fn add_node<A: NetworkIdAllocator<FluidNetworkId>>(
        &mut self,
        alloc: &mut A,
    ) -> Option<(FluidNodeId, FluidNetworkId)> {
        let node_id = self.reuse_or_mint_node()?;

        let network_id = alloc.allocate();

        self.nodes.insert(
            node_id,
            FluidNode {
                network: network_id,
                connections: BTreeSet::new(),
                attached_entities: BTreeSet::new(),
            },
        );
        self.network_to_nodes
            .entry(network_id)
            .or_default()
            .insert(node_id);

        Some((node_id, network_id))
    }

    /// Picks the node ID for a new node: the lowest freed slot (bumping its
    /// generation), else a fresh slot at the high-water mark (generation
    /// `ZERO`). Keeps `node_generations.len() == next_node_id`.
    ///
    /// Returns `None` at the id-space cap (`next_node_id == SEGMENT_LOCAL_ID_CAP`
    /// with an empty free list): the next fresh mint's index would be the
    /// `u16::MAX` `NONE` sentinel and then wrap. The typed fallibility (#211)
    /// replaces the former `.expect()` panic — the mint is now propagated as
    /// `None` up through [`Self::add_node`] to the guarded ingresses.
    fn reuse_or_mint_node(&mut self) -> Option<FluidNodeId> {
        if let Some(id) = self.node_free_list.pop_first() {
            let idx = id.0 as usize;
            self.node_generations[idx] = self.node_generations[idx].bumped();
            Some(id)
        } else if self.next_node_id < factory_types::SEGMENT_LOCAL_ID_CAP {
            let id = FluidNodeId(self.next_node_id as u16);
            self.next_node_id += 1;
            self.node_generations.push(FluidNodeGeneration::ZERO);
            Some(id)
        } else {
            None
        }
    }

    /// Returns `true` if another fluid node can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a freed node
    /// slot is available for reuse, or the high-water `next_node_id` is still
    /// below the cap. The free-list reuse branch is never gated.
    ///
    /// This is the single-mint predicate the sanctioned node-add ingresses
    /// pre-check; [`Self::add_node`] itself now returns `None` at the cap
    /// (#211), so this predicate and the mint agree by construction.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.node_free_list.is_empty() || self.next_node_id < factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Returns `true` if `n` more fluid nodes can be minted without any mint
    /// landing on the `u16::MAX` `NONE` sentinel. Free-list reuse means the
    /// exact available capacity is `SEGMENT_LOCAL_ID_CAP - alive_node_count`, so
    /// `alive + n <= cap` is the exact multi-mint gate (mirrors
    /// `has_capacity` at `n == 1`). Used by `connect_factory_fluid_ports`,
    /// which mints two implicit nodes up front (#211).
    #[inline]
    pub fn has_capacity_for(&self, n: usize) -> bool {
        self.alive_node_count() + n <= factory_types::SEGMENT_LOCAL_ID_CAP
    }

    /// Number of nodes directly connected to `node_id` (0 if the node is
    /// absent or a singleton). This is the upper bound on the fresh networks a
    /// [`Self::remove_node`] of `node_id` can materialize — one per surviving
    /// connected component — used by the entity-cap pre-check on the remove arm
    /// (#211).
    #[inline]
    pub fn node_degree(&self, node_id: FluidNodeId) -> usize {
        self.nodes
            .get(&node_id)
            .map(|n| n.connections.len())
            .unwrap_or(0)
    }

    /// Returns the number of live (non-freed) fluid nodes.
    ///
    /// Companion to the `alive_count()` accessors on the tombstoned SoA
    /// containers; here the backing `BTreeMap` tracks live nodes exactly
    /// (freed slots are removed, not tombstoned in place).
    #[inline]
    pub fn alive_node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Current generation stamp for a node-ID slot, or `None` if the slot was
    /// never allocated (`id >= next_node_id`). A freed-but-not-reused slot still
    /// returns its last generation (the sidecar persists across free). Read at
    /// wire ingress by `Universe::validate_fluid_node_ref` and at egress
    /// (`add_fluid_node_to_segment`) to stamp the outgoing wire ref.
    pub fn node_generation(&self, id: FluidNodeId) -> Option<FluidNodeGeneration> {
        self.node_generations.get(id.0 as usize).copied()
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
    /// ID), removal assigns fresh IDs to *all* resulting components via `alloc`.
    /// When `alloc` is `FluidNetAlloc`, each new `FluidNetwork` is materialized
    /// in `fluid_networks` at mint time — callers must NOT re-insert them, but
    /// are still responsible for removing the now-orphaned `old_network`.
    pub fn remove_node<A: NetworkIdAllocator<FluidNetworkId>>(
        &mut self,
        node_id: FluidNodeId,
        alloc: &mut A,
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

        // Reclaim the slot for lowest-first reuse. The generation stays in
        // `node_generations` so the next reuse can bump it.
        self.node_free_list.insert(node_id);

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
                alloc,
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

    /// Get which node an entity is attached to.
    pub fn node_for_entity(&self, entity: FluidEntityId) -> Option<FluidNodeId> {
        self.entity_to_node.get(&entity).copied()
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

    /// Returns true if the node exists.
    pub fn contains_node(&self, node_id: FluidNodeId) -> bool {
        self.nodes.contains_key(&node_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FactoryId, FluidTankId};

    /// Tiny counter-based allocator for graph-only unit tests. Production code
    /// uses [`FluidNetAlloc`] (DenseMap-backed).
    struct CounterAlloc(u16);
    impl NetworkIdAllocator<FluidNetworkId> for CounterAlloc {
        fn allocate(&mut self) -> FluidNetworkId {
            let id = FluidNetworkId(self.0);
            self.0 += 1;
            id
        }
    }

    #[test]
    fn test_add_node_creates_singleton_network() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (node_a, net_a) = graph.add_node(&mut nid).unwrap();
        let (node_b, net_b) = graph.add_node(&mut nid).unwrap();

        assert_eq!(graph.network_for_node(node_a), Some(net_a));
        assert_eq!(graph.network_for_node(node_b), Some(net_b));

        // Each node should be in its own network
        assert_ne!(net_a, net_b);
    }

    #[test]
    fn test_connect_nodes_merges_networks() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (node_a, net_a) = graph.add_node(&mut nid).unwrap();
        let (node_b, net_b) = graph.add_node(&mut nid).unwrap();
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
        let mut nid = CounterAlloc(0);
        let (node_a, _) = graph.add_node(&mut nid).unwrap();
        let (node_b, _) = graph.add_node(&mut nid).unwrap();
        let (node_c, _) = graph.add_node(&mut nid).unwrap();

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
        let mut nid = CounterAlloc(0);
        let (node_a, _) = graph.add_node(&mut nid).unwrap();
        let (node_b, _) = graph.add_node(&mut nid).unwrap();

        graph.connect_nodes(node_a, node_b).unwrap();

        let result = graph.disconnect_nodes(node_a, node_b, &mut nid).unwrap();

        assert!(result.did_split());
        assert_ne!(result.network_a, result.network_b);
    }

    #[test]
    fn test_attach_tank_entity() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (node, _) = graph.add_node(&mut nid).unwrap();
        let tank = FluidEntityId::Tank(FluidTankId::new(0));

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
        let mut nid = CounterAlloc(0);
        let (node, _) = graph.add_node(&mut nid).unwrap();
        let factory_id = FactoryId::new(0);
        let entity = FluidEntityId::FactoryInput(factory_id, 0);

        graph.attach_entity(entity, node).unwrap();

        let network = graph.network_for_node(node).unwrap();
        assert_eq!(graph.network_for_entity(entity), Some(network));
    }

    #[test]
    fn test_detach_entity() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (node, _) = graph.add_node(&mut nid).unwrap();
        let tank = FluidEntityId::Tank(FluidTankId::new(0));

        graph.attach_entity(tank, node).unwrap();
        graph.detach_entity(tank).unwrap();

        assert_eq!(graph.network_for_entity(tank), None);
        assert_eq!(graph.node_for_entity(tank), None);
        assert!(graph.entities_on_node(node).is_empty());
    }

    #[test]
    fn test_remove_node_requires_detach() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (node, _) = graph.add_node(&mut nid).unwrap();
        let tank = FluidEntityId::Tank(FluidTankId::new(0));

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
        let mut nid = CounterAlloc(0);
        let (node_a, _) = graph.add_node(&mut nid).unwrap();
        let (node_b, _) = graph.add_node(&mut nid).unwrap();

        let tank_a = FluidEntityId::Tank(FluidTankId::new(0));
        let tank_b = FluidEntityId::Tank(FluidTankId::new(1));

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
        let mut nid = CounterAlloc(0);

        // Build a 3-node network
        let (a1, _) = graph.add_node(&mut nid).unwrap();
        let (a2, _) = graph.add_node(&mut nid).unwrap();
        let (a3, _) = graph.add_node(&mut nid).unwrap();
        graph.connect_nodes(a1, a2).unwrap();
        graph.connect_nodes(a2, a3).unwrap();
        let net_large = graph.network_for_node(a1).unwrap();

        // Build a 1-node network
        let (b1, net_small) = graph.add_node(&mut nid).unwrap();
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
        let mut nid = CounterAlloc(0);

        // A - B - C  (B is a bridge)
        let (a, _) = graph.add_node(&mut nid).unwrap();
        let (b, _) = graph.add_node(&mut nid).unwrap();
        let (c, _) = graph.add_node(&mut nid).unwrap();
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

    // === Node-ID reuse + generation sidecar ===

    #[test]
    fn fresh_slots_start_at_generation_zero() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (a, _) = graph.add_node(&mut nid).unwrap();
        let (b, _) = graph.add_node(&mut nid).unwrap();
        assert_eq!(a, FluidNodeId(0));
        assert_eq!(b, FluidNodeId(1));
        assert_eq!(graph.node_generation(a).unwrap().raw(), 0);
        assert_eq!(graph.node_generation(b).unwrap().raw(), 0);
        // Never-allocated slot has no generation.
        assert_eq!(graph.node_generation(FluidNodeId(2)), None);
    }

    #[test]
    fn remove_then_add_reuses_slot_and_bumps_generation() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (_a, _) = graph.add_node(&mut nid).unwrap(); // id 0
        let (b, _) = graph.add_node(&mut nid).unwrap(); // id 1
        let (_c, _) = graph.add_node(&mut nid).unwrap(); // id 2

        graph.remove_node(b, &mut nid).unwrap();
        // Freed-without-reuse: id still has its generation, but is not live.
        assert_eq!(graph.node_generation(b).unwrap().raw(), 0);
        assert!(!graph.contains_node(b));

        let (d, _) = graph.add_node(&mut nid).unwrap();
        assert_eq!(d, b, "lowest freed slot is reused");
        assert_eq!(
            graph.node_generation(d).unwrap().raw(),
            1,
            "reused slot bumps its generation"
        );
    }

    #[test]
    fn reuse_is_lowest_first() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (a, _) = graph.add_node(&mut nid).unwrap(); // id 0
        let (_b, _) = graph.add_node(&mut nid).unwrap(); // id 1
        let (c, _) = graph.add_node(&mut nid).unwrap(); // id 2

        // Free 2 then 0 — reuse must pick the lowest (0) first regardless of
        // free order.
        graph.remove_node(c, &mut nid).unwrap();
        graph.remove_node(a, &mut nid).unwrap();

        let (first, _) = graph.add_node(&mut nid).unwrap();
        assert_eq!(first, a, "lowest freed id reused first");
        let (second, _) = graph.add_node(&mut nid).unwrap();
        assert_eq!(second, c, "next-lowest freed id reused next");
    }

    #[test]
    fn no_reuse_keeps_monotonic_ids() {
        // Without any removal, ids climb monotonically and the high-water mark
        // tracks the add count — the free list never participates.
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        for expected in 0..5u16 {
            let (id, _) = graph.add_node(&mut nid).unwrap();
            assert_eq!(id, FluidNodeId(expected));
            assert_eq!(graph.node_generation(id).unwrap().raw(), 0);
        }
    }

    #[test]
    fn mint_returns_none_when_id_space_exhausted() {
        // Typed fallibility (#211): at the id-space cap a fresh node mint
        // returns `None` instead of the former `.expect()` panic — the next
        // index would be the `u16::MAX` NONE sentinel and then wrap.
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        // One below the cap: the 65_535th node (index 65_534) still mints.
        graph.next_node_id = factory_types::SEGMENT_LOCAL_ID_CAP - 1;
        let (last, _) = graph
            .add_node(&mut nid)
            .expect("index 65_534 is the last valid node slot");
        assert_eq!(last.0, (factory_types::SEGMENT_LOCAL_ID_CAP - 1) as u16);
        // High-water now at the sentinel: the 65_536th fresh mint fails typed.
        assert!(
            graph.add_node(&mut nid).is_none(),
            "a fresh mint at the cap returns None rather than minting NONE",
        );
    }

    #[test]
    fn freed_slot_and_generation_survive_rkyv_round_trip() {
        let mut graph = FluidNodeGraph::new();
        let mut nid = CounterAlloc(0);
        let (a, _) = graph.add_node(&mut nid).unwrap(); // id 0
        let (_b, _) = graph.add_node(&mut nid).unwrap(); // id 1
        graph.remove_node(a, &mut nid).unwrap(); // free slot 0 (generation 0)

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&graph).unwrap();
        let mut restored = rkyv::from_bytes::<FluidNodeGraph, rkyv::rancor::Error>(&bytes).unwrap();

        // The free-list + generation sidecar survived: slot 0 is freed (not
        // live) with generation 0, and the next add reuses it at generation 1.
        assert!(!restored.contains_node(a));
        assert_eq!(restored.node_generation(a).unwrap().raw(), 0);
        let (reused, _) = restored.add_node(&mut nid).unwrap();
        assert_eq!(
            reused, a,
            "freed slot survived the round trip and is reused"
        );
        assert_eq!(restored.node_generation(reused).unwrap().raw(), 1);
    }
}
