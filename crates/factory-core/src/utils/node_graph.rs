//! Generic node graph macro for network topology management.
//!
//! Both power and fluid systems use the same graph algorithm for managing nodes,
//! edges, connected components, and network ID assignment. This macro generates
//! the common types and methods, leaving domain-specific logic (add_node,
//! remove_node, extra methods) to each caller.

/// Strategy for minting fresh network IDs inside the graph.
///
/// The graph doesn't own the network storage — it asks an allocator whenever a
/// split or fresh singleton needs an ID. Each domain provides its own impl, and
/// both wrap a `DenseMap::allocate` call so freed network slots are reused (and
/// bump a per-slot generation sidecar for ABA defense): fluid's `FluidNetAlloc`,
/// power's `PowerNetAlloc`.
///
/// Using a trait (rather than `&mut FnMut`) keeps the graph monomorphized and
/// gives a single, greppable mint point per domain — by construction there is
/// no way for a split path to skip the allocator and bump a raw counter.
pub trait NetworkIdAllocator<Id> {
    fn allocate(&mut self) -> Id;
}

/// Generates a node graph type with standard graph operations.
///
/// The generated graph manages:
/// - Nodes with bidirectional connections
/// - Network assignment via connected components
/// - Entity-to-node attachment
/// - Reverse index (network -> nodes) maintenance
///
/// The caller must define the error type separately and provide variant names
/// for the errors used by generated methods.
macro_rules! define_node_graph {
    (
        graph_name: $GraphName:ident,
        internal_node: $NodeName:ident,
        node_id: $NodeId:ty,
        network_id: $NetworkId:ident,
        entity_id: $EntityId:ty,
        error_type: $ErrorType:ty,
        connection_result: $ConnectionResult:ident,
        disconnection_result: $DisconnectionResult:ident,
        error_node_not_found: $err_node_not_found:ident,
        error_already_connected: $err_already_connected:ident,
        error_not_connected: $err_not_connected:ident,
        error_entity_not_found: $err_entity_not_found:ident,
        error_entity_already_attached: $err_entity_already_attached:ident,
        // Optional: opt a graph into slot reuse + a generation sidecar by
        // naming the per-slot generation newtype. Present only for fluid
        // (`FluidNodeId` is u16 — exhaustion is reachable). Power omits it and
        // keeps the monotonic `next_node_id` with byte-identical struct/archive
        // (`PowerNodeId` is u32 — exhaustion is effectively impossible). #149.
        $( node_generation: $GenTy:ty, )?
    ) => {
        use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
        use std::collections::{BTreeMap, BTreeSet, VecDeque};

        /// Result of connecting two nodes.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $ConnectionResult {
            /// The network that survives after the connection.
            pub resulting_network: $NetworkId,
            /// If networks merged, this is the absorbed network (now invalid).
            pub absorbed_network: Option<$NetworkId>,
        }

        /// Result of disconnecting two nodes.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $DisconnectionResult {
            /// The network that node `a` now belongs to.
            pub network_a: $NetworkId,
            /// The network that node `b` now belongs to (same as network_a if no split).
            pub network_b: $NetworkId,
        }

        impl $DisconnectionResult {
            /// Returns true if the disconnection caused a network split.
            pub fn did_split(&self) -> bool {
                self.network_a != self.network_b
            }
        }

        /// Internal node data (not part of the public API; `pub` visibility is required
        /// because rkyv-generated `Archived*`/`*Resolver` types reference it).
        #[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
        #[doc(hidden)]
        pub struct $NodeName {
            /// Which network this node currently belongs to.
            network: $NetworkId,
            /// Adjacent nodes in the graph.
            connections: BTreeSet<$NodeId>,
            /// Entities attached to this node.
            attached_entities: BTreeSet<$EntityId>,
        }

        /// Node graph managing topology and network assignments.
        ///
        /// Uses `BTreeMap`/`BTreeSet` (not hash-based containers) so that the
        /// archived form is bytewise deterministic across independently-built
        /// instances — required by `SpatialSim::state_hash`
        /// (factory-spatial Step 5c-ii; gh #67).
        #[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
        pub struct $GraphName {
            /// Storage for all nodes.
            nodes: BTreeMap<$NodeId, $NodeName>,
            /// High-water node-ID counter. With a generation sidecar (fluid),
            /// this is the high-water mark of the slot space and stays equal to
            /// `node_generations.len()`; freed slots below it are reclaimed via
            /// `node_free_list`. Without one (power), it climbs monotonically.
            next_node_id: usize,
            /// Reverse mapping: entity -> node.
            entity_to_node: BTreeMap<$EntityId, $NodeId>,
            /// Reverse index: network -> set of nodes in that network.
            network_to_nodes: BTreeMap<$NetworkId, BTreeSet<$NodeId>>,
            $(
                /// Freed node-ID slots available for deterministic lowest-first
                /// reuse (`pop_first`). Emitted only for graphs with a
                /// generation sidecar (#149). A slot's generation persists in
                /// `node_generations` while it sits here, so reuse bumps it.
                node_free_list: BTreeSet<$NodeId>,
                /// Per-slot generation sidecar, parallel to the node-ID space
                /// (indexed by `$NodeId`), sized to `next_node_id`. A fresh slot
                /// starts at `ZERO`; reuse `bumped()`s it. Read at wire ingress
                /// by `validate_*_node_ref` and at egress to stamp the wire ref.
                node_generations: Vec<$GenTy>,
            )?
        }

        impl $GraphName {
            /// Create a new empty node graph.
            pub fn new() -> Self {
                Self {
                    nodes: BTreeMap::new(),
                    next_node_id: 0,
                    entity_to_node: BTreeMap::new(),
                    network_to_nodes: BTreeMap::new(),
                    $(
                        node_free_list: BTreeSet::new(),
                        node_generations: Vec::<$GenTy>::new(),
                    )?
                }
            }

            /// Connect two nodes. If they were in different networks, the networks merge.
            pub fn connect_nodes(
                &mut self,
                a: $NodeId,
                b: $NodeId,
            ) -> Result<$ConnectionResult, $ErrorType> {
                if !self.nodes.contains_key(&a) {
                    return Err(<$ErrorType>::$err_node_not_found(a));
                }
                if !self.nodes.contains_key(&b) {
                    return Err(<$ErrorType>::$err_node_not_found(b));
                }

                // Check if already connected
                let already_connected = self
                    .nodes
                    .get(&a)
                    .map(|node| node.connections.contains(&b))
                    .unwrap_or(false);

                if already_connected {
                    return Err(<$ErrorType>::$err_already_connected);
                }

                // Add bidirectional connection
                self.nodes.get_mut(&a).unwrap().connections.insert(b);
                self.nodes.get_mut(&b).unwrap().connections.insert(a);

                // Get current networks
                let network_a = self.nodes.get(&a).unwrap().network;
                let network_b = self.nodes.get(&b).unwrap().network;

                // If already same network, nothing to merge
                if network_a == network_b {
                    return Ok($ConnectionResult {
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

                Ok($ConnectionResult {
                    resulting_network: keep_network,
                    absorbed_network: Some(absorb_network),
                })
            }

            /// Disconnect two nodes. May cause network to split.
            ///
            /// `alloc` mints an ID for the new component if a split occurs.
            pub fn disconnect_nodes<
                A: $crate::utils::node_graph::NetworkIdAllocator<$NetworkId>,
            >(
                &mut self,
                a: $NodeId,
                b: $NodeId,
                alloc: &mut A,
            ) -> Result<$DisconnectionResult, $ErrorType> {
                if !self.nodes.contains_key(&a) {
                    return Err(<$ErrorType>::$err_node_not_found(a));
                }
                if !self.nodes.contains_key(&b) {
                    return Err(<$ErrorType>::$err_node_not_found(b));
                }

                // Check if actually connected
                let is_connected = self
                    .nodes
                    .get(&a)
                    .map(|node| node.connections.contains(&b))
                    .unwrap_or(false);

                if !is_connected {
                    return Err(<$ErrorType>::$err_not_connected);
                }

                // Remove bidirectional connection
                self.nodes.get_mut(&a).unwrap().connections.remove(&b);
                self.nodes.get_mut(&b).unwrap().connections.remove(&a);

                // Check if this caused a split by seeing if a and b are still connected
                let still_connected = self.are_nodes_connected(a, b);

                if still_connected {
                    // No split - they're still in same connected component
                    let network = self.nodes.get(&a).unwrap().network;
                    Ok($DisconnectionResult {
                        network_a: network,
                        network_b: network,
                    })
                } else {
                    // Split occurred - recompute networks for both components
                    let mut visited = BTreeSet::new();
                    visited.insert(a);
                    let _component_a = self.find_connected_component(a, &mut visited);

                    visited.insert(b);
                    let component_b = self.find_connected_component(b, &mut visited);

                    // Assign new network IDs
                    let network_a = self.nodes.get(&a).unwrap().network; // Keep original for component A
                    let network_b = alloc.allocate(); // New network for component B

                    // Update component B nodes and reverse index
                    if let Some(set_a) = self.network_to_nodes.get_mut(&network_a) {
                        for &node_id in &component_b {
                            set_a.remove(&node_id);
                        }
                    }
                    let mut set_b = BTreeSet::new();
                    for node_id in component_b {
                        if let Some(node) = self.nodes.get_mut(&node_id) {
                            node.network = network_b;
                        }
                        set_b.insert(node_id);
                    }
                    self.network_to_nodes.insert(network_b, set_b);

                    Ok($DisconnectionResult {
                        network_a,
                        network_b,
                    })
                }
            }

            /// Attach an entity to a node. Entity joins the node's network.
            pub fn attach_entity(
                &mut self,
                entity: $EntityId,
                node_id: $NodeId,
            ) -> Result<(), $ErrorType> {
                // Check if entity already attached
                if self.entity_to_node.contains_key(&entity) {
                    return Err(<$ErrorType>::$err_entity_already_attached);
                }

                let node = self
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(<$ErrorType>::$err_node_not_found(node_id))?;

                node.attached_entities.insert(entity);
                self.entity_to_node.insert(entity, node_id);

                Ok(())
            }

            /// Detach an entity from its node.
            pub fn detach_entity(&mut self, entity: $EntityId) -> Result<(), $ErrorType> {
                let node_id = self
                    .entity_to_node
                    .remove(&entity)
                    .ok_or(<$ErrorType>::$err_entity_not_found)?;

                if let Some(node) = self.nodes.get_mut(&node_id) {
                    node.attached_entities.remove(&entity);
                }

                Ok(())
            }

            /// Get which network a node belongs to.
            pub fn network_for_node(&self, node_id: $NodeId) -> Option<$NetworkId> {
                self.nodes.get(&node_id).map(|node| node.network)
            }

            /// Get which network an entity is on.
            pub fn network_for_entity(&self, entity: $EntityId) -> Option<$NetworkId> {
                self.entity_to_node
                    .get(&entity)
                    .and_then(|node_id| self.nodes.get(node_id))
                    .map(|node| node.network)
            }

            /// Get all nodes in a network.
            pub fn nodes_in_network(&self, network: $NetworkId) -> Vec<$NodeId> {
                self.network_to_nodes
                    .get(&network)
                    .map(|set| set.iter().copied().collect())
                    .unwrap_or_default()
            }

            /// Get all entities attached to a node.
            pub fn entities_on_node(&self, node_id: $NodeId) -> Vec<$EntityId> {
                self.nodes
                    .get(&node_id)
                    .map(|node| node.attached_entities.iter().copied().collect())
                    .unwrap_or_default()
            }

            /// Get all unique networks currently in use.
            pub fn all_networks(&self) -> BTreeSet<$NetworkId> {
                self.network_to_nodes.keys().copied().collect()
            }

            // === Internal helpers ===

            /// Check if two nodes are in the same connected component via BFS.
            fn are_nodes_connected(&self, start: $NodeId, target: $NodeId) -> bool {
                if start == target {
                    return true;
                }

                let mut visited = BTreeSet::new();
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
                start: $NodeId,
                visited: &mut BTreeSet<$NodeId>,
            ) -> BTreeSet<$NodeId> {
                let mut component = BTreeSet::new();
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
            fn recompute_networks_for_components_returning_ids<
                A: $crate::utils::node_graph::NetworkIdAllocator<$NetworkId>,
            >(
                &mut self,
                old_network: $NetworkId,
                seed_nodes: &BTreeSet<$NodeId>,
                alloc: &mut A,
            ) -> Vec<$NetworkId> {
                let mut visited = BTreeSet::new();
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
                    let network_id = alloc.allocate();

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
                $(
                    // Node-ID slots exactly partition `[0, next_node_id)`: every
                    // slot below the high-water mark is either live (`nodes`) or
                    // free (`node_free_list`), never both, never neither. This
                    // is what proves "no leak / bounded by peak concurrency"
                    // (#149) — a missing free-list entry would orphan a
                    // reclaimable id and let `next_node_id` climb unbounded.
                    debug_assert_eq!(
                        self.node_generations.len(),
                        self.next_node_id,
                        "node_generations sidecar ({}) desynced from next_node_id ({})",
                        self.node_generations.len(),
                        self.next_node_id,
                    );
                    debug_assert_eq!(
                        self.nodes.len() + self.node_free_list.len(),
                        self.next_node_id,
                        "node id partition broken: live ({}) + free ({}) != next_node_id ({})",
                        self.nodes.len(),
                        self.node_free_list.len(),
                        self.next_node_id,
                    );
                    for free_id in &self.node_free_list {
                        debug_assert!(
                            !self.nodes.contains_key(free_id),
                            "node {} is in the free list but still live",
                            free_id.0,
                        );
                        debug_assert!(
                            (free_id.0 as usize) < self.next_node_id,
                            "free node id {} >= next_node_id ({})",
                            free_id.0,
                            self.next_node_id,
                        );
                    }
                    for node_id in self.nodes.keys() {
                        debug_assert!(
                            (node_id.0 as usize) < self.next_node_id,
                            "live node id {} >= next_node_id ({})",
                            node_id.0,
                            self.next_node_id,
                        );
                    }
                    // Tie this optional region to `$GenTy` so the macro
                    // repetition resolves (no-op; `$GenTy: Copy`).
                    let _: Option<$GenTy> = self.node_generations.first().copied();
                )?
            }
        }

        impl Default for $GraphName {
            fn default() -> Self {
                Self::new()
            }
        }
    };
}

pub(crate) use define_node_graph;
