//! Fluid network APIs for the World orchestrator.
//!
//! Fluid network CRUD, attach/detach fluid buffers to networks,
//! passive sources, tank capacity, satisfaction queries, and
//! the deterministic fluid flow phase.

use crate::fluid::{
    FluidAttachResult, FluidConnectionMutationResult, FluidDetachResult,
    FluidDisconnectionMutationResult, FluidFlushResult, FluidNetwork, FluidNetworkError,
    FluidNetworkStats, FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
use crate::utils::soa_lifecycle::TombstonedArrays;
#[cfg(test)]
use factory_types::FluidType;
use factory_types::{
    FactoryRef, FluidConsumerId, FluidEntityId, FluidNetworkId, FluidNodeId, FluidProducerId,
    FluidRate, FluidTankId, FluidVolume, PassiveFluidSourceId, SegmentId,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tracing::trace_span;

use super::World;
use super::orchestrator::InsertError;
use super::segment::Segment;

/// Maps a `FluidNetworkError` to the corresponding `FluidNodeError` variant,
/// preserving the specific error kind rather than discarding it.
fn map_network_error(e: FluidNetworkError) -> FluidNodeError {
    match e {
        FluidNetworkError::FluidTypeMismatch {
            buffer_type,
            network_type,
        } => FluidNodeError::FluidTypeMismatch {
            type_a: buffer_type,
            type_b: network_type,
        },
        FluidNetworkError::SegmentNotFound => FluidNodeError::SegmentNotFound,
        FluidNetworkError::FactoryNotFound => FluidNodeError::FactoryNotFound,
        FluidNetworkError::PortIndexOutOfRange => FluidNodeError::PortIndexOutOfRange,
        FluidNetworkError::NetworkNotFound(id) => FluidNodeError::NetworkNotFound(id),
        FluidNetworkError::AlreadyAttached(id) => FluidNodeError::AlreadyAttached(id),
        FluidNetworkError::SegmentMismatch {
            factory_segment,
            network_segment,
        } => FluidNodeError::SegmentMismatch {
            segment_a: factory_segment,
            segment_b: network_segment,
        },
        FluidNetworkError::AlreadyDetached => FluidNodeError::AlreadyDetached,
        FluidNetworkError::NetworkInUse => FluidNodeError::EntityNotFound,
    }
}

/// Validates factory liveness and resolves a fluid consumer buffer ID for the
/// given input port index.
fn resolve_fluid_consumer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    input_index: usize,
) -> Result<FluidConsumerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_consumer_ids(factory_local)
        .get(input_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

/// Validates factory liveness and resolves a fluid producer buffer ID for the
/// given output port index.
fn resolve_fluid_producer(
    segment: &Segment,
    factory_local: factory_types::FactoryId,
    output_index: usize,
) -> Result<FluidProducerId, FluidNetworkError> {
    if !segment.factory_arrays().is_valid(factory_local) {
        return Err(FluidNetworkError::FactoryNotFound);
    }
    segment
        .factory_arrays()
        .fluid_producer_ids(factory_local)
        .get(output_index)
        .copied()
        .ok_or(FluidNetworkError::PortIndexOutOfRange)
}

/// Extracts the `FactoryRef` from a `FluidEntityId`, if it represents a factory port.
fn entity_factory_ref(entity: &FluidEntityId) -> Option<FactoryRef> {
    match entity {
        FluidEntityId::FactoryInput(factory_ref, _)
        | FluidEntityId::FactoryOutput(factory_ref, _) => Some(*factory_ref),
        FluidEntityId::Tank(_) | FluidEntityId::PassiveSource(_) => None,
    }
}

impl World {
    // =========================================================================
    // Fluid Network CRUD
    // =========================================================================

    /// Adds a fluid network with an auto-generated ID.
    ///
    /// The network is created without a fluid type. The type is set lazily
    /// when the first consumer or producer buffer is attached.
    pub fn add_fluid_network(&mut self) -> FluidNetworkId {
        let id = FluidNetworkId(self.next_fluid_network_id);
        self.next_fluid_network_id += 1;
        self.fluid_networks
            .insert(id, Arc::new(std::sync::RwLock::new(FluidNetwork::new())));
        id
    }

    /// Inserts a fluid network with a specific ID (for client sync).
    pub fn insert_fluid_network(
        &mut self,
        id: FluidNetworkId,
        network: FluidNetwork,
    ) -> Result<(), InsertError<FluidNetworkId>> {
        if self.fluid_networks.contains_key(id) {
            return Err(InsertError { id });
        }
        self.next_fluid_network_id = self.next_fluid_network_id.max(id.0 + 1);
        self.fluid_networks
            .insert(id, Arc::new(std::sync::RwLock::new(network)));
        Ok(())
    }

    /// Removes a fluid network.
    ///
    /// Returns an error if the network still has nodes in the graph.
    /// Returns `false` if the network ID didn't exist.
    pub fn remove_fluid_network(&mut self, id: FluidNetworkId) -> Result<bool, FluidNodeError> {
        // Guard: ensure no nodes reference this network
        let nodes = self.fluid_node_graph.nodes_in_network(id);
        if !nodes.is_empty() {
            return Err(FluidNodeError::NetworkHasNodes);
        }
        Ok(self.fluid_networks.remove(id).is_some())
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.fluid_networks.len()
    }

    /// Flushes a fluid network: drains the pool and resets the fluid type.
    ///
    /// Tank capacity and passive source rates are retained (infrastructure stays).
    /// Returns an error if the network has online production or consumption
    /// (all consumers/producers must be detached first).
    pub fn flush_fluid_network(
        &mut self,
        id: FluidNetworkId,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(id)
            .ok_or(FluidNetworkError::NetworkNotFound(id))?;
        let mut network = network_arc.write().expect("network lock poisoned");
        if network.is_in_use() {
            return Err(FluidNetworkError::NetworkInUse);
        }
        Ok(network.flush())
    }

    // =========================================================================
    // Fluid Node Management
    // =========================================================================

    /// Adds a fluid node with an auto-generated ID.
    ///
    /// The node is created in its own singleton network, which is also created.
    /// Returns both the node ID and the network ID.
    pub fn add_fluid_node(&mut self) -> (FluidNodeId, FluidNetworkId) {
        let (node_id, network_id) = self
            .fluid_node_graph
            .add_node(&mut self.next_fluid_network_id);

        // Create the FluidNetwork object
        self.fluid_networks.insert(
            network_id,
            Arc::new(std::sync::RwLock::new(FluidNetwork::new())),
        );

        (node_id, network_id)
    }

    /// Removes a fluid node and all its connections.
    ///
    /// Requires all entities to be detached first (returns error otherwise).
    /// May cause the network to split into multiple networks if the node was a bridge.
    ///
    /// Returns the old network, the list of resulting network IDs, and affected factories.
    pub fn remove_fluid_node(
        &mut self,
        node_id: FluidNodeId,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let mut result = self
            .fluid_node_graph
            .remove_node(node_id, &mut self.next_fluid_network_id)?;

        // If the removed node was a singleton (no adjacent nodes), remove its network
        if result.resulting_networks.is_empty() {
            self.fluid_networks.remove(result.old_network);
        } else {
            // All resulting networks got new IDs from the graph — create
            // FluidNetwork objects for each and distribute pool proportionally.
            for &network_id in &result.resulting_networks {
                self.fluid_networks.insert(
                    network_id,
                    Arc::new(std::sync::RwLock::new(FluidNetwork::new())),
                );
            }

            // Snapshot delivery counters before buffer updates
            self.collect_fluid_delivered();

            // For each new network: sync buffer network IDs and transfer online rates
            for &network_id in &result.resulting_networks {
                let entities = self.fluid_node_graph.entities_in_network(network_id);
                for entity in &entities {
                    self.transfer_fluid_entity_online_rate(entity, result.old_network, network_id);
                    self.sync_fluid_entity_network(entity, network_id);
                    if let Some(factory_ref) = entity_factory_ref(entity) {
                        result.affected_factories.push(factory_ref);
                    }
                }
            }

            self.split_fluid_network_n_way(result.old_network, &result.resulting_networks);
            // Remove the old (now orphaned) network object
            self.fluid_networks.remove(result.old_network);
        }

        Ok(result)
    }

    /// Connects two fluid nodes, potentially merging their networks.
    ///
    /// Validates fluid type compatibility: if both networks have a fluid type,
    /// they must match. If one or both are typeless, the connection is allowed.
    ///
    /// On merge: updates factory buffer network IDs and transfers online
    /// production/consumption counters from the absorbed network to the
    /// surviving network.
    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeId,
        b: FluidNodeId,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        // Get networks for both nodes first to check type compatibility
        let network_a = self
            .fluid_node_graph
            .network_for_node(a)
            .ok_or(FluidNodeError::NodeNotFound(a))?;
        let network_b = self
            .fluid_node_graph
            .network_for_node(b)
            .ok_or(FluidNodeError::NodeNotFound(b))?;

        // If already same network, just add the edge (no merge needed)
        if network_a != network_b {
            // Check fluid type compatibility
            let type_a = self
                .fluid_networks
                .get(network_a)
                .and_then(|n| n.read().expect("lock poisoned").fluid_type());
            let type_b = self
                .fluid_networks
                .get(network_b)
                .and_then(|n| n.read().expect("lock poisoned").fluid_type());

            if let (Some(ta), Some(tb)) = (type_a, type_b)
                && ta != tb
            {
                return Err(FluidNodeError::FluidTypeMismatch {
                    type_a: ta,
                    type_b: tb,
                });
            }
        }

        // Collect entities on the to-be-absorbed side BEFORE the graph merge
        // (so we know which network each entity was on). The graph merge will
        // pick one side as `keep` and absorb the other — we need to determine
        // which side gets absorbed after the merge.
        let entities_a: Vec<FluidEntityId> = self.fluid_node_graph.entities_in_network(network_a);
        let entities_b: Vec<FluidEntityId> = self.fluid_node_graph.entities_in_network(network_b);

        // Perform the graph connection
        let result = self.fluid_node_graph.connect_nodes(a, b)?;

        let mut affected_factories_set = HashSet::new();

        // If networks merged, handle the merge
        if let Some(absorbed_network) = result.absorbed_network {
            // Snapshot delivery counters before any buffer updates
            self.collect_fluid_delivered();

            // Transfer online rates from absorbed → keep (entire network moves)
            self.transfer_fluid_online_rates_merge(absorbed_network, result.resulting_network);

            // Determine which entities were on the absorbed side
            let absorbed_entities = if absorbed_network == network_a {
                &entities_a
            } else {
                &entities_b
            };

            // Update buffer network IDs for entities that moved
            for entity in absorbed_entities {
                self.sync_fluid_entity_network(entity, result.resulting_network);
            }

            // Collect ALL factories on the merged network (both sides).
            // Factories from the absorbed side may have been stalled at 0%, and
            // factories on the surviving side may benefit from new production/pool.
            for entity in entities_a.iter().chain(entities_b.iter()) {
                if let Some(factory_ref) = entity_factory_ref(entity) {
                    affected_factories_set.insert(factory_ref);
                }
            }

            // Merge the FluidNetwork objects (pool, capacity, passive sources)
            self.merge_fluid_networks(result.resulting_network, absorbed_network);

            // Force satisfaction recalculation on the surviving network so that
            // client cache reads see the post-merge value, not stale satisfaction.
            // Without this, `collect_fluid_satisfactions()` would return the
            // pre-merge cached value (e.g. 0% for an empty consumer network that
            // just gained a passive source via merge).
            if let Some(net_arc) = self.fluid_networks.get(result.resulting_network) {
                net_arc
                    .write()
                    .expect("network lock poisoned")
                    .flush_satisfaction();
            }

            // Wake fluid-blocked consumers on the merged network so the
            // simulation reacts promptly to the new production/pool.
            let merged_has_fluid = self
                .fluid_networks
                .get(result.resulting_network)
                .is_some_and(|n| {
                    let net = n.read().expect("network lock poisoned");
                    net.total_production() > 0 || net.pool_level() > 0
                });
            if merged_has_fluid {
                self.targeted_fluid_wake(result.resulting_network);
            }
        }

        Ok(FluidConnectionMutationResult {
            connection: result,
            affected_factories: affected_factories_set.into_iter().collect(),
        })
    }

    /// Disconnects two fluid nodes, potentially splitting their network.
    ///
    /// If the disconnection causes the network to split, the pool level and
    /// capacity are distributed proportionally based on buffer + tank capacity
    /// on each side. Also updates factory buffer network IDs and transfers
    /// online production/consumption counters.
    pub fn disconnect_fluid_nodes(
        &mut self,
        a: FluidNodeId,
        b: FluidNodeId,
    ) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
        let result =
            self.fluid_node_graph
                .disconnect_nodes(a, b, &mut self.next_fluid_network_id)?;

        let mut affected_factories_set = HashSet::new();

        if result.did_split() {
            // Create the new network object (ID already allocated by graph)
            self.fluid_networks.insert(
                result.network_b,
                Arc::new(std::sync::RwLock::new(FluidNetwork::new())),
            );

            // Snapshot delivery counters
            self.collect_fluid_delivered();

            // Get entities on the split-off side (network_b)
            let entities_b = self.fluid_node_graph.entities_in_network(result.network_b);

            // Transfer online rates and update buffer network IDs for network_b entities
            for entity in &entities_b {
                self.transfer_fluid_entity_online_rate(entity, result.network_a, result.network_b);
                self.sync_fluid_entity_network(entity, result.network_b);
            }

            // Collect ALL factories on both halves — satisfaction changes on
            // both sides (network_a loses production/pool, network_b is new).
            let entities_a = self.fluid_node_graph.entities_in_network(result.network_a);
            for entity in entities_a.iter().chain(entities_b.iter()) {
                if let Some(factory_ref) = entity_factory_ref(entity) {
                    affected_factories_set.insert(factory_ref);
                }
            }

            // Distribute pool capacity and level proportionally
            self.split_fluid_network(result.network_a, result.network_b);

            // Force satisfaction recalculation on both halves so that
            // client cache reads see post-split values, not stale satisfaction.
            for &network_id in &[result.network_a, result.network_b] {
                if let Some(net_arc) = self.fluid_networks.get(network_id) {
                    net_arc
                        .write()
                        .expect("network lock poisoned")
                        .flush_satisfaction();
                }
            }

            // Wake fluid-blocked consumers on both halves — satisfaction on
            // network_b may have increased if it retained more production
            // than consumption after the split.
            for &network_id in &[result.network_a, result.network_b] {
                let has_fluid = self.fluid_networks.get(network_id).is_some_and(|n| {
                    let net = n.read().expect("network lock poisoned");
                    net.total_production() > 0 || net.pool_level() > 0
                });
                if has_fluid {
                    self.targeted_fluid_wake(network_id);
                }
            }
        }

        Ok(FluidDisconnectionMutationResult {
            disconnection: result,
            affected_factories: affected_factories_set.into_iter().collect(),
        })
    }

    /// Splits a fluid network after a 2-way disconnection.
    ///
    /// `network_a` keeps its identity (the same FluidNetwork object).
    /// `network_b` is freshly created (empty). Distributes pool contents
    /// proportionally based on tank capacity. Uses integer arithmetic for
    /// determinism.
    fn split_fluid_network(&mut self, network_a: FluidNetworkId, network_b: FluidNetworkId) {
        // Get nodes on each side
        let nodes_a: HashSet<FluidNodeId> = self
            .fluid_node_graph
            .nodes_in_network(network_a)
            .into_iter()
            .collect();
        let nodes_b: HashSet<FluidNodeId> = self
            .fluid_node_graph
            .nodes_in_network(network_b)
            .into_iter()
            .collect();

        // Calculate passive source rates on each side
        let source_rate_a = self.fluid_sources.total_rate_on_nodes(&nodes_a);
        let source_rate_b = self.fluid_sources.total_rate_on_nodes(&nodes_b);

        // Calculate total capacity on each side (tanks + passive source + producer vpc implicit capacity)
        let producer_vpc_a = self.total_producer_vpc_on_nodes(&nodes_a);
        let producer_vpc_b = self.total_producer_vpc_on_nodes(&nodes_b);
        let tank_capacity_a =
            self.fluid_tanks.total_capacity_on_nodes(&nodes_a) + source_rate_a + producer_vpc_a;
        let tank_capacity_b =
            self.fluid_tanks.total_capacity_on_nodes(&nodes_b) + source_rate_b + producer_vpc_b;
        let total_tank_capacity = tank_capacity_a as u64 + tank_capacity_b as u64;

        // Get original network state
        let Some(net_a_arc) = self.fluid_networks.get(network_a) else {
            return;
        };
        let Some(net_b_arc) = self.fluid_networks.get(network_b) else {
            return;
        };

        let (pre_level, fluid_type) = {
            let net_a = net_a_arc.read().expect("lock poisoned");
            (net_a.pool_level() as u64, net_a.fluid_type())
        };
        #[cfg(debug_assertions)]
        let pre_capacity = {
            let net_a = net_a_arc.read().expect("lock poisoned");
            net_a.pool_capacity()
        };

        // Calculate how much goes to network B using integer arithmetic.
        // B gets floor(level * cap_b / total_cap), A gets the remainder.
        let level_b = if total_tank_capacity > 0 {
            pre_level * tank_capacity_b as u64 / total_tank_capacity
        } else {
            pre_level / 2
        };
        let level_a = pre_level - level_b;

        // Update network A (keep what's left)
        {
            let mut net_a = net_a_arc.write().expect("lock poisoned");
            net_a.remove_tank_capacity(tank_capacity_b);
            net_a.remove_passive_source(source_rate_b);
            net_a.set_pool_level(level_a as FluidVolume);
        }

        // Update network B (set up from scratch)
        {
            let mut net_b = net_b_arc.write().expect("lock poisoned");
            net_b.add_tank_capacity(tank_capacity_b);
            net_b.add_passive_source(source_rate_b);
            net_b.set_pool_level(level_b as FluidVolume);
            if let Some(ft) = fluid_type {
                net_b.set_fluid_type(ft);
            }
        }

        // Conservation assertions
        #[cfg(debug_assertions)]
        {
            let net_a = net_a_arc.read().expect("lock poisoned");
            let net_b = net_b_arc.read().expect("lock poisoned");
            debug_assert_eq!(
                net_a.pool_capacity() + net_b.pool_capacity(),
                pre_capacity,
                "pool capacity must be conserved across split"
            );
            debug_assert_eq!(
                net_a.pool_level() as u64 + net_b.pool_level() as u64,
                pre_level,
                "pool level must be conserved across split"
            );
        }
    }

    /// Distributes an old network's pool, capacity, passive sources, and fluid
    /// type across N freshly-created (empty) networks.
    ///
    /// Used by `remove_fluid_node` when a bridge removal produces multiple
    /// connected components. All `new_networks` must already have empty
    /// FluidNetwork objects in `self.fluid_networks`. The old network is NOT
    /// modified here — the caller removes it afterwards.
    ///
    /// Uses integer arithmetic only for cross-platform determinism.
    fn split_fluid_network_n_way(
        &mut self,
        old_network: FluidNetworkId,
        new_networks: &[FluidNetworkId],
    ) {
        if new_networks.is_empty() {
            return;
        }

        // Read old network state
        let Some(old_arc) = self.fluid_networks.get(old_network) else {
            return;
        };
        let (pre_level, _pre_capacity, fluid_type) = {
            let old = old_arc.read().expect("lock poisoned");
            (
                old.pool_level() as u64,
                old.pool_capacity(),
                old.fluid_type(),
            )
        };

        // Collect per-component tank capacity and passive source rates
        let n = new_networks.len();
        let mut tank_caps: Vec<u64> = Vec::with_capacity(n);
        let mut source_rates: Vec<FluidRate> = Vec::with_capacity(n);
        let mut total_tank_cap: u64 = 0;

        for &net_id in new_networks {
            let nodes: HashSet<FluidNodeId> = self
                .fluid_node_graph
                .nodes_in_network(net_id)
                .into_iter()
                .collect();
            let rate = self.fluid_sources.total_rate_on_nodes(&nodes);
            let producer_vpc = self.total_producer_vpc_on_nodes(&nodes);
            let cap = self.fluid_tanks.total_capacity_on_nodes(&nodes) as u64
                + rate as u64
                + producer_vpc as u64;
            tank_caps.push(cap);
            source_rates.push(rate);
            total_tank_cap += cap;
        }

        // Distribute pool level proportionally. Last component gets the
        // remainder to guarantee conservation.
        let mut remaining_level = pre_level;
        let mut levels: Vec<u64> = Vec::with_capacity(n);

        for (i, &cap) in tank_caps.iter().enumerate() {
            if i == n - 1 {
                levels.push(remaining_level);
            } else if total_tank_cap > 0 {
                let share = pre_level * cap / total_tank_cap;
                levels.push(share);
                remaining_level -= share;
            } else {
                let share = pre_level / n as u64;
                levels.push(share);
                remaining_level -= share;
            }
        }

        // Write to each new (empty) network
        for (i, &net_id) in new_networks.iter().enumerate() {
            let Some(arc) = self.fluid_networks.get(net_id) else {
                continue;
            };
            let mut net = arc.write().expect("lock poisoned");
            net.add_tank_capacity(tank_caps[i] as FluidVolume);
            net.add_passive_source(source_rates[i]);
            net.set_pool_level(levels[i] as FluidVolume);
            if let Some(ft) = fluid_type {
                net.set_fluid_type(ft);
            }
        }

        // Conservation assertion
        #[cfg(debug_assertions)]
        {
            let total_level: u64 = new_networks
                .iter()
                .filter_map(|id| self.fluid_networks.get(*id))
                .map(|arc| arc.read().expect("lock poisoned").pool_level() as u64)
                .sum();
            let total_cap: FluidVolume = new_networks
                .iter()
                .filter_map(|id| self.fluid_networks.get(*id))
                .map(|arc| arc.read().expect("lock poisoned").pool_capacity())
                .sum();
            debug_assert_eq!(
                total_level, pre_level,
                "pool level must be conserved across N-way split"
            );
            debug_assert_eq!(
                total_cap, _pre_capacity,
                "pool capacity must be conserved across N-way split"
            );
        }
    }

    /// Returns the network ID for a fluid node.
    pub fn network_for_fluid_node(&self, node_id: FluidNodeId) -> Option<FluidNetworkId> {
        self.fluid_node_graph.network_for_node(node_id)
    }

    /// Returns all nodes in a fluid network.
    pub fn fluid_nodes_in_network(&self, network_id: FluidNetworkId) -> Vec<FluidNodeId> {
        self.fluid_node_graph.nodes_in_network(network_id)
    }

    /// Returns all entities attached to a fluid node.
    pub fn entities_on_fluid_node(&self, node: FluidNodeId) -> Vec<FluidEntityId> {
        self.fluid_node_graph.entities_on_node(node)
    }

    /// Returns all entities in a fluid network (across all nodes).
    pub fn entities_in_fluid_network(&self, network: FluidNetworkId) -> Vec<FluidEntityId> {
        self.fluid_node_graph.entities_in_network(network)
    }

    /// Returns all fluid network IDs currently in use.
    pub fn fluid_network_ids(&self) -> Vec<FluidNetworkId> {
        self.fluid_node_graph.all_networks().into_iter().collect()
    }

    // =========================================================================
    // Fluid Buffer / Online Rate Sync Helpers
    // =========================================================================

    /// Updates a single entity's buffer network ID after a topology change.
    ///
    /// For factory inputs/outputs: sets the buffer's network ID and syncs the
    /// delivery counter to prevent historical backfill. Also updates the
    /// factory config's network reference.
    ///
    /// Tanks and passive sources have no per-entity buffer to update (they are
    /// handled by pool transfer in merge/split).
    fn sync_fluid_entity_network(&self, entity: &FluidEntityId, new_network: FluidNetworkId) {
        match *entity {
            FluidEntityId::FactoryInput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                let Ok(cid) = resolve_fluid_consumer(&segment, factory_ref.local, idx as usize)
                else {
                    return;
                };
                segment
                    .fluid_buffers_mut()
                    .set_consumer_network_id(cid, Some(new_network));
                segment
                    .fluid_buffers_mut()
                    .sync_consumer_delivery(cid, &self.fluid_scratch_delivered);
            }
            FluidEntityId::FactoryOutput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                let Ok(pid) = resolve_fluid_producer(&segment, factory_ref.local, idx as usize)
                else {
                    return;
                };
                segment
                    .fluid_buffers_mut()
                    .set_producer_network_id(pid, Some(new_network));
            }
            FluidEntityId::Tank(_) | FluidEntityId::PassiveSource(_) => {
                // No per-entity buffer to update
            }
        }
    }

    /// Sums producer buffer VPCs for factory output entities on the given nodes.
    ///
    /// Used during split/merge to account for producer implicit pool capacity.
    fn total_producer_vpc_on_nodes(&self, nodes: &HashSet<FluidNodeId>) -> FluidVolume {
        let mut total: FluidVolume = 0;
        for &node in nodes {
            for entity in self.fluid_node_graph.entities_on_node(node) {
                if let FluidEntityId::FactoryOutput(factory_ref, idx) = entity {
                    let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                        continue;
                    };
                    let segment = segment_arc.lock().expect("segment lock poisoned");
                    let Ok(pid) = resolve_fluid_producer(&segment, factory_ref.local, idx as usize)
                    else {
                        continue;
                    };
                    total += segment.fluid_buffers().producer_volume_per_cycle(pid) as FluidVolume;
                }
            }
        }
        total
    }

    /// Transfers online production/consumption rates for a single entity
    /// from `old_network` to `new_network`.
    ///
    /// Only factory entities have online rates. The factory must be mid-cycle
    /// (online) for there to be any rate to transfer.
    fn transfer_fluid_entity_online_rate(
        &self,
        entity: &FluidEntityId,
        old_network: FluidNetworkId,
        new_network: FluidNetworkId,
    ) {
        let old_arc = self.fluid_networks.get(old_network);
        let new_arc = self.fluid_networks.get(new_network);
        let (Some(old_arc), Some(new_arc)) = (old_arc, new_arc) else {
            return;
        };

        match *entity {
            FluidEntityId::FactoryInput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let segment = segment_arc.lock().expect("segment lock poisoned");
                if !segment.factory_arrays().is_online(factory_ref.local) {
                    return;
                }
                let Some(rate) = segment
                    .factory_arrays()
                    .fluid_consumer_rate(factory_ref.local, idx as usize)
                else {
                    return;
                };
                if rate > 0 {
                    old_arc
                        .read()
                        .expect("lock poisoned")
                        .report_consumption_offline(rate);
                    new_arc
                        .read()
                        .expect("lock poisoned")
                        .report_consumption_online(rate);
                }
            }
            FluidEntityId::FactoryOutput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let segment = segment_arc.lock().expect("segment lock poisoned");
                if !segment.factory_arrays().is_online(factory_ref.local) {
                    return;
                }
                let Some(rate) = segment
                    .factory_arrays()
                    .fluid_producer_rate(factory_ref.local, idx as usize)
                else {
                    return;
                };
                if rate > 0 {
                    old_arc
                        .read()
                        .expect("lock poisoned")
                        .report_production_offline(rate);
                    new_arc
                        .read()
                        .expect("lock poisoned")
                        .report_production_online(rate);
                }
            }
            FluidEntityId::Tank(_) | FluidEntityId::PassiveSource(_) => {
                // No online rates for non-factory entities
            }
        }
    }

    /// Transfers all online production/consumption rates from an absorbed
    /// network to the surviving network during a merge.
    ///
    /// Since all entities on the absorbed network move to the surviving network,
    /// we can transfer the entire atomic counters at once instead of per-entity.
    fn transfer_fluid_online_rates_merge(&self, absorbed: FluidNetworkId, keep: FluidNetworkId) {
        let Some(absorbed_arc) = self.fluid_networks.get(absorbed) else {
            return;
        };
        let Some(keep_arc) = self.fluid_networks.get(keep) else {
            return;
        };

        let absorbed_net = absorbed_arc.read().expect("lock poisoned");
        let keep_net = keep_arc.read().expect("lock poisoned");

        // Read the raw scaled values (not the unscaled public getters)
        let cons = absorbed_net.online_consumption_raw();
        let prod = absorbed_net.online_production_raw();

        if cons > 0 {
            keep_net.report_consumption_online(cons);
        }
        if prod > 0 {
            keep_net.report_production_online(prod);
        }
    }

    /// Merges two fluid networks, absorbing the second into the first.
    ///
    /// Transfers pool level, capacity, production/consumption rates.
    fn merge_fluid_networks(&mut self, keep: FluidNetworkId, absorb: FluidNetworkId) {
        let absorb_arc = match self.fluid_networks.remove(absorb) {
            Some(arc) => arc,
            None => return,
        };
        let absorb_net = absorb_arc.read().expect("lock poisoned");

        let Some(keep_arc) = self.fluid_networks.get(keep) else {
            return;
        };
        let mut keep_net = keep_arc.write().expect("lock poisoned");

        // Conservation check: record pre-merge totals
        let pre_level = keep_net.pool_level() + absorb_net.pool_level();
        let pre_capacity = keep_net.pool_capacity() + absorb_net.pool_capacity();

        // Transfer pool capacity FIRST (so fluid addition isn't clamped)
        keep_net.add_tank_capacity(absorb_net.pool_capacity());

        // Transfer pool level
        keep_net.add_fluid(absorb_net.pool_level());

        // Transfer passive production
        keep_net.add_passive_source(absorb_net.passive_production());
        // Note: Online production/consumption counters are transferred by
        // transfer_fluid_online_rates_merge() before this method is called.

        // Set fluid type if keep is typeless but absorb has a type
        if keep_net.fluid_type().is_none()
            && let Some(absorb_type) = absorb_net.fluid_type()
        {
            keep_net.set_fluid_type(absorb_type);
        }

        // Conservation assertion
        debug_assert_eq!(
            keep_net.pool_level(),
            pre_level,
            "pool level must be conserved across merge"
        );
        debug_assert_eq!(
            keep_net.pool_capacity(),
            pre_capacity,
            "pool capacity must be conserved across merge"
        );
    }

    // =========================================================================
    // Fluid Tank Management
    // =========================================================================

    /// Adds a tank to a fluid node.
    ///
    /// The tank provides pool capacity to the node's network.
    /// Returns the tank ID.
    pub fn add_tank(
        &mut self,
        node: FluidNodeId,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        // Verify node exists and get its network
        let network_id = self
            .fluid_node_graph
            .network_for_node(node)
            .ok_or(FluidNodeError::NodeNotFound(node))?;

        // Add tank to storage
        let tank_id = self.fluid_tanks.add(capacity, node);

        // Register entity in node graph
        self.fluid_node_graph
            .attach_entity(FluidEntityId::Tank(tank_id), node)?;

        // Add capacity to the network
        if let Some(network_arc) = self.fluid_networks.get(network_id) {
            network_arc
                .write()
                .expect("lock poisoned")
                .add_tank_capacity(capacity);
        }

        Ok(tank_id)
    }

    /// Removes a tank from its fluid node.
    ///
    /// Returns the tank's capacity if it existed.
    pub fn remove_tank(&mut self, tank_id: FluidTankId) -> Result<FluidVolume, FluidNodeError> {
        // Get tank info before removal
        let capacity = self
            .fluid_tanks
            .capacity(tank_id)
            .ok_or(FluidNodeError::EntityNotFound)?;
        let node = self
            .fluid_tanks
            .node(tank_id)
            .ok_or(FluidNodeError::EntityNotFound)?;

        // Get network to update
        let network_id = self.fluid_node_graph.network_for_node(node);

        // Detach entity from node graph
        self.fluid_node_graph
            .detach_entity(FluidEntityId::Tank(tank_id))?;

        // Remove tank from storage
        self.fluid_tanks.remove(tank_id);

        // Remove capacity from the network
        if let Some(nid) = network_id
            && let Some(network_arc) = self.fluid_networks.get(nid)
        {
            network_arc
                .write()
                .expect("lock poisoned")
                .remove_tank_capacity(capacity);
        }

        Ok(capacity)
    }

    /// Returns the capacity of a tank.
    pub fn tank_capacity(&self, tank_id: FluidTankId) -> Option<FluidVolume> {
        self.fluid_tanks.capacity(tank_id)
    }

    /// Returns the node a tank is attached to.
    pub fn tank_node(&self, tank_id: FluidTankId) -> Option<FluidNodeId> {
        self.fluid_tanks.node(tank_id)
    }

    /// Returns total tank capacity attached to the given nodes.
    pub fn total_tank_capacity_on_nodes(&self, nodes: &HashSet<FluidNodeId>) -> FluidVolume {
        self.fluid_tanks.total_capacity_on_nodes(nodes)
    }

    // =========================================================================
    // Fluid Passive Source Management
    // =========================================================================

    /// Creates a new passive fluid source with the given production rate.
    ///
    /// Starts unattached. Attach to a fluid node via [`attach_passive_fluid_source`].
    pub fn add_passive_fluid_source(&mut self, rate: FluidRate) -> PassiveFluidSourceId {
        self.fluid_sources.add(rate)
    }

    /// Removes a passive fluid source. If attached, detaches from its node first.
    ///
    /// Returns the source's rate on success.
    pub fn remove_passive_fluid_source(
        &mut self,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        if !self.fluid_sources.is_valid(source_id) {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        }
        let rate = self.fluid_sources.rate[source_id.idx()];
        let node_id = self.fluid_sources.node[source_id.idx()];

        if !node_id.is_none() {
            // Detach entity from node graph
            let _ = self
                .fluid_node_graph
                .detach_entity(FluidEntityId::PassiveSource(source_id));

            // Remove production rate and implicit capacity from the network
            if let Some(network_id) = self.fluid_node_graph.network_for_node(node_id)
                && let Some(network_arc) = self.fluid_networks.get(network_id)
            {
                let mut network = network_arc.write().expect("lock poisoned");
                network.remove_passive_source(rate);
                network.remove_tank_capacity(rate);
            }
        }

        // Remove source from storage
        self.fluid_sources.remove(source_id);

        Ok(rate)
    }

    /// Attaches a passive fluid source to a fluid node.
    ///
    /// The source's production rate is immediately applied to the node's network.
    pub fn attach_passive_fluid_source(
        &mut self,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        if !self.fluid_sources.is_valid(source_id) {
            return Err(FluidNodeError::EntityNotFound);
        }
        let idx = source_id.idx();
        if !self.fluid_sources.node[idx].is_none() {
            return Err(FluidNodeError::EntityAlreadyAttached);
        }
        let rate = self.fluid_sources.rate[idx];

        // Verify node exists and get its network
        let network_id = self
            .fluid_node_graph
            .network_for_node(node)
            .ok_or(FluidNodeError::NodeNotFound(node))?;

        // Register entity in node graph
        self.fluid_node_graph
            .attach_entity(FluidEntityId::PassiveSource(source_id), node)?;

        // Add production rate and implicit capacity to the network
        if let Some(network_arc) = self.fluid_networks.get(network_id) {
            let mut network = network_arc.write().expect("lock poisoned");
            network.add_passive_source(rate);
            network.add_tank_capacity(rate);
        }

        self.fluid_sources.node[idx] = node;
        Ok(())
    }

    /// Detaches a passive fluid source from its fluid node.
    pub fn detach_passive_fluid_source(
        &mut self,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        if !self.fluid_sources.is_valid(source_id) {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        }
        let idx = source_id.idx();
        let node_id = self.fluid_sources.node[idx];
        if node_id.is_none() {
            return Err(PassiveFluidSourceError::NotAttached);
        }
        let rate = self.fluid_sources.rate[idx];

        self.fluid_sources.node[idx] = FluidNodeId::NONE;

        // Detach entity from node graph
        let _ = self
            .fluid_node_graph
            .detach_entity(FluidEntityId::PassiveSource(source_id));

        // Remove production rate and implicit capacity from the network
        if let Some(network_id) = self.fluid_node_graph.network_for_node(node_id)
            && let Some(network_arc) = self.fluid_networks.get(network_id)
        {
            let mut network = network_arc.write().expect("lock poisoned");
            network.remove_passive_source(rate);
            network.remove_tank_capacity(rate);
        }
        Ok(())
    }

    /// Returns the production rate of a passive fluid source.
    pub fn passive_source_rate(&self, source_id: PassiveFluidSourceId) -> Option<FluidRate> {
        self.fluid_sources.rate(source_id)
    }

    /// Returns the node a passive fluid source is attached to, or `None` if unattached.
    pub fn passive_source_node(&self, source_id: PassiveFluidSourceId) -> Option<FluidNodeId> {
        self.fluid_sources.node(source_id)
    }

    /// Returns total passive production rate attached to the given nodes.
    pub fn total_passive_production_on_nodes(&self, nodes: &HashSet<FluidNodeId>) -> FluidRate {
        self.fluid_sources.total_rate_on_nodes(nodes)
    }

    // =========================================================================
    // Fluid Factory Port Connection (Public API)
    // =========================================================================

    /// Connect a factory's fluid input port to a pipe junction.
    ///
    /// Internally creates an implicit node for the port, attaches the entity,
    /// and connects it to the target junction. The caller never manages the
    /// implicit node.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeId,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        // Create implicit node for this factory port
        let (implicit_node, _implicit_net) = self.add_fluid_node();

        // Attach factory buffer to the implicit node
        if let Err(e) = self.attach_fluid_input_to_node(factory, input_index, implicit_node) {
            // Clean up the implicit node on failure
            let _ = self.remove_fluid_node(implicit_node);
            return Err(e);
        }

        // Connect the implicit node to the target junction (merges networks)
        match self.connect_fluid_nodes(implicit_node, junction) {
            Ok(result) => Ok(result),
            Err(e) => {
                // Clean up: detach entity + remove implicit node
                let _ = self.detach_fluid_input_from_node(factory, input_index);
                let _ = self.remove_fluid_node(implicit_node);
                Err(e)
            }
        }
    }

    /// Disconnect a factory's fluid input port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the entity from the network.
    /// Returns the removal result with affected factories (for cache sync).
    pub fn disconnect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let entity = FluidEntityId::FactoryInput(factory, input_index as u8);
        let implicit_node = self
            .fluid_node_graph
            .node_for_entity(entity)
            .ok_or(FluidNodeError::EntityNotFound)?;

        // Detach entity from node and network
        self.detach_fluid_input_from_node(factory, input_index)?;

        // Remove the now entity-free implicit node (handles disconnection + splits)
        self.remove_fluid_node(implicit_node)
    }

    /// Connect a factory's fluid output port to a pipe junction.
    ///
    /// Internally creates an implicit node for the port, attaches the entity,
    /// and connects it to the target junction. The caller never manages the
    /// implicit node.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeId,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        // Create implicit node for this factory port
        let (implicit_node, _implicit_net) = self.add_fluid_node();

        // Attach factory buffer to the implicit node
        if let Err(e) = self.attach_fluid_output_to_node(factory, output_index, implicit_node) {
            let _ = self.remove_fluid_node(implicit_node);
            return Err(e);
        }

        // Connect the implicit node to the target junction (merges networks)
        match self.connect_fluid_nodes(implicit_node, junction) {
            Ok(result) => Ok(result),
            Err(e) => {
                let _ = self.detach_fluid_output_from_node(factory, output_index);
                let _ = self.remove_fluid_node(implicit_node);
                Err(e)
            }
        }
    }

    /// Disconnect a factory's fluid output port from its pipe junction.
    ///
    /// Removes the implicit node and detaches the entity from the network.
    /// Returns the removal result with affected factories (for cache sync).
    pub fn disconnect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        let entity = FluidEntityId::FactoryOutput(factory, output_index as u8);
        let implicit_node = self
            .fluid_node_graph
            .node_for_entity(entity)
            .ok_or(FluidNodeError::EntityNotFound)?;

        // Detach entity from node and network
        self.detach_fluid_output_from_node(factory, output_index)?;

        // Remove the now entity-free implicit node (handles disconnection + splits)
        self.remove_fluid_node(implicit_node)
    }

    // =========================================================================
    // Fluid Factory Port Attachment to Nodes (Internal)
    // =========================================================================

    /// Attach a factory's fluid input buffer to a fluid node.
    ///
    /// The buffer will be connected to the node's network. Validates type
    /// compatibility and registers the entity in the node graph.
    fn attach_fluid_input_to_node(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        node: FluidNodeId,
    ) -> Result<FluidAttachResult, FluidNodeError> {
        // Get network for the node
        let network_id = self
            .fluid_node_graph
            .network_for_node(node)
            .ok_or(FluidNodeError::NodeNotFound(node))?;

        // First attach to the network (validates type, sets up buffer)
        let result = self
            .attach_fluid_input_to_network(factory, input_index, network_id)
            .map_err(map_network_error)?;

        // Register entity in node graph
        let entity = FluidEntityId::FactoryInput(factory, input_index as u8);
        self.fluid_node_graph.attach_entity(entity, node)?;

        Ok(result)
    }

    /// Detach a factory's fluid input buffer from its fluid node.
    ///
    /// The buffer is detached from both the node graph and the network.
    fn detach_fluid_input_from_node(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidDetachResult, FluidNodeError> {
        let entity = FluidEntityId::FactoryInput(factory, input_index as u8);

        // Detach from node graph first
        self.fluid_node_graph.detach_entity(entity)?;

        // Then detach from network
        self.detach_fluid_input(factory, input_index)
            .map_err(|_| FluidNodeError::EntityNotFound)
    }

    /// Attach a factory's fluid output buffer to a fluid node.
    ///
    /// The buffer will be connected to the node's network. Validates type
    /// compatibility and registers the entity in the node graph.
    fn attach_fluid_output_to_node(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        node: FluidNodeId,
    ) -> Result<FluidAttachResult, FluidNodeError> {
        // Get network for the node
        let network_id = self
            .fluid_node_graph
            .network_for_node(node)
            .ok_or(FluidNodeError::NodeNotFound(node))?;

        // First attach to the network (validates type, sets up buffer)
        let result = self
            .attach_fluid_output_to_network(factory, output_index, network_id)
            .map_err(map_network_error)?;

        // Register entity in node graph
        let entity = FluidEntityId::FactoryOutput(factory, output_index as u8);
        self.fluid_node_graph.attach_entity(entity, node)?;

        Ok(result)
    }

    /// Detach a factory's fluid output buffer from its fluid node.
    ///
    /// The buffer is detached from both the node graph and the network.
    fn detach_fluid_output_from_node(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidDetachResult, FluidNodeError> {
        let entity = FluidEntityId::FactoryOutput(factory, output_index as u8);

        // Detach from node graph first
        self.fluid_node_graph.detach_entity(entity)?;

        // Then detach from network
        self.detach_fluid_output(factory, output_index)
            .map_err(|_| FluidNodeError::EntityNotFound)
    }

    /// Returns the node a factory fluid input is attached to.
    pub fn fluid_input_node(&self, factory: FactoryRef, input_index: usize) -> Option<FluidNodeId> {
        let entity = FluidEntityId::FactoryInput(factory, input_index as u8);
        self.fluid_node_graph.node_for_entity(entity)
    }

    /// Returns the node a factory fluid output is attached to.
    pub fn fluid_output_node(
        &self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Option<FluidNodeId> {
        let entity = FluidEntityId::FactoryOutput(factory, output_index as u8);
        self.fluid_node_graph.node_for_entity(entity)
    }

    // =========================================================================
    // Fluid Queries
    // =========================================================================

    /// Returns the satisfaction ratio for a fluid network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist.
    pub fn fluid_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_networks
            .get(network_id)
            .map(|n| n.read().expect("network lock poisoned").satisfaction())
            .unwrap_or(0)
    }

    /// Returns a snapshot of all fluid network satisfactions, indexed by
    /// `FluidNetworkId`. Missing networks default to `FLUID_SCALE` (100%).
    ///
    /// Use with `Segment::set_fluid_satisfactions` for client-side cache sync.
    pub fn collect_fluid_network_satisfactions(&self) -> Vec<u64> {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0);
        let mut satisfactions: Vec<u64> = vec![crate::fluid::FLUID_SCALE; max_id as usize + 1];
        for (id, network) in &self.fluid_networks {
            satisfactions[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .satisfaction();
        }
        satisfactions
    }

    /// Returns the pool level and capacity for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_pool_level(
        &self,
        network_id: FluidNetworkId,
    ) -> Option<(FluidVolume, FluidVolume)> {
        let network_arc = self.fluid_networks.get(network_id)?;
        let network = network_arc.read().expect("network lock poisoned");
        Some((network.pool_level(), network.pool_capacity()))
    }

    /// Returns statistics for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_network_stats(&self, network_id: FluidNetworkId) -> Option<FluidNetworkStats> {
        let network_arc = self.fluid_networks.get(network_id)?;
        Some(network_arc.read().expect("network lock poisoned").stats())
    }

    /// Returns whether passive sources on a fluid network are stalled.
    ///
    /// Passive sources stall when the pool is at capacity and passive production
    /// exceeds consumption. Returns `None` if the network doesn't exist.
    pub fn fluid_network_passive_stalled(&self, network_id: FluidNetworkId) -> Option<bool> {
        let network_arc = self.fluid_networks.get(network_id)?;
        Some(
            network_arc
                .read()
                .expect("network lock poisoned")
                .passive_stalled(),
        )
    }

    /// Returns whether a passive fluid source is stalled.
    ///
    /// Looks up the source's node → network → stall flag.
    /// Returns `None` if the source or its network doesn't exist.
    pub fn passive_source_stalled(&self, source_id: PassiveFluidSourceId) -> Option<bool> {
        let node = self.fluid_sources.node(source_id)?;
        let network_id = self.fluid_node_graph.network_for_node(node)?;
        self.fluid_network_passive_stalled(network_id)
    }

    /// Sets the fluid type for a network.
    ///
    /// This is `pub(crate)` because network types should normally be set by attaching
    /// typed factory buffers. This method is exposed for testing type mismatch logic.
    ///
    /// Returns an error if the network doesn't exist or already has a different type.
    #[cfg(test)]
    pub(crate) fn set_fluid_type(
        &mut self,
        network_id: FluidNetworkId,
        fluid_type: FluidType,
    ) -> Result<(), FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let mut network = network_arc.write().expect("network lock poisoned");

        // Check if already typed with a different type
        if let Some(existing) = network.fluid_type()
            && existing != fluid_type
        {
            return Err(FluidNetworkError::FluidTypeMismatch {
                buffer_type: fluid_type,
                network_type: existing,
            });
        }

        network.set_fluid_type(fluid_type);
        Ok(())
    }

    // =========================================================================
    // Passive Sources & Tank Capacity
    // =========================================================================

    /// Adds passive production rate directly to a network (bypasses entity tracking).
    ///
    /// Prefer [`add_passive_fluid_source`] + [`attach_passive_fluid_source`] for
    /// entity-tracked sources. This lower-level API is for internal use.
    pub fn add_passive_production_to_network(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let mut network = net.write().expect("network lock poisoned");
        network.add_passive_source(rate);
        network.add_tank_capacity(rate);
        Ok(())
    }

    /// Removes passive production rate directly from a network (bypasses entity tracking).
    ///
    /// Prefer [`remove_passive_fluid_source`] for entity-tracked sources.
    pub fn remove_passive_production_from_network(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let mut network = net.write().expect("network lock poisoned");
        network.remove_passive_source(rate);
        network.remove_tank_capacity(rate);
        Ok(())
    }

    /// Adds tank capacity to a fluid network.
    pub fn add_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        net.write()
            .expect("network lock poisoned")
            .add_tank_capacity(capacity);
        Ok(())
    }

    /// Removes tank capacity from a fluid network.
    pub fn remove_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        net.write()
            .expect("network lock poisoned")
            .remove_tank_capacity(capacity);
        Ok(())
    }

    /// Adds fluid directly to a network's pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added.
    pub fn add_fluid_to_pool(
        &mut self,
        network_id: FluidNetworkId,
        amount: FluidVolume,
    ) -> Result<FluidVolume, FluidNetworkError> {
        let net = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        Ok(net
            .write()
            .expect("network lock poisoned")
            .add_fluid(amount))
    }

    // =========================================================================
    // Fluid Network Attach / Detach
    // =========================================================================

    /// Resolves segment + factory liveness, returning a cloned Arc for locking.
    fn fluid_segment(
        &self,
        segment_id: SegmentId,
    ) -> Result<Arc<Mutex<Segment>>, FluidNetworkError> {
        self.segments
            .get(&segment_id)
            .cloned()
            .ok_or(FluidNetworkError::SegmentNotFound)
    }

    /// Attach a factory's fluid input buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, the buffer is
    /// not already attached, and the network's fluid type matches the buffer's.
    /// Syncs the delivery counter to prevent historical backfill.
    /// If the factory is mid-cycle, reports consumption online to the network.
    pub fn attach_fluid_input_to_network(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        network_id: FluidNetworkId,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(network_id)
            .cloned()
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().consumer_fluid_type(cid);
        {
            let mut network = network_arc.write().expect("network lock poisoned");
            match network.fluid_type() {
                None => network.set_fluid_type(buffer_fluid_type),
                Some(network_type) if network_type != buffer_fluid_type => {
                    return Err(FluidNetworkError::FluidTypeMismatch {
                        buffer_type: buffer_fluid_type,
                        network_type,
                    });
                }
                Some(_) => {} // types match
            }
        }

        // Attach the buffer
        self.collect_fluid_delivered();
        if let Some(existing) = segment.fluid_buffers_mut().attach_consumer(
            cid,
            network_id,
            &self.fluid_scratch_delivered,
        ) {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_consumption_online(rate);
        }

        Ok(FluidAttachResult {
            network: network_id,
        })
    }

    /// Detach a factory's fluid input buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports consumption offline to the old network.
    pub fn detach_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_consumer(cid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
            && let Some(network_arc) = self.fluid_networks.get(old_network)
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_consumption_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    /// Attach a factory's fluid output buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, and the buffer is
    /// not already attached. Sets the network's fluid type on first attach, or
    /// validates the buffer's type matches the network's existing type.
    /// If the factory is mid-cycle, reports production online to the network.
    pub fn attach_fluid_output_to_network(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        network_id: FluidNetworkId,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().producer_fluid_type(pid);
        {
            let mut network = network_arc.write().expect("network lock poisoned");
            match network.fluid_type() {
                None => network.set_fluid_type(buffer_fluid_type),
                Some(network_type) if network_type != buffer_fluid_type => {
                    return Err(FluidNetworkError::FluidTypeMismatch {
                        buffer_type: buffer_fluid_type,
                        network_type,
                    });
                }
                Some(_) => {} // types match
            }
        }

        // Attach the buffer
        if let Some(existing) = segment.fluid_buffers_mut().attach_producer(pid, network_id) {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Add implicit pool capacity for the producer buffer's vpc.
        // Factory production enters the pool via bursty deposits (fluid_flow_phase),
        // so the pool needs capacity to absorb one deposit cycle's worth.
        let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);
        if vpc > 0 {
            network_arc
                .write()
                .expect("network lock poisoned")
                .add_tank_capacity(vpc as FluidVolume);
        }

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
        {
            network_arc
                .read()
                .expect("network lock poisoned")
                .report_production_online(rate);
        }

        Ok(FluidAttachResult {
            network: network_id,
        })
    }

    /// Detach a factory's fluid output buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports production offline to the old network.
    /// Removes the producer's implicit pool capacity contribution.
    pub fn detach_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidDetachResult, FluidNetworkError> {
        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Read vpc before detaching (needed for implicit capacity removal)
        let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_producer(pid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        if let Some(network_arc) = self.fluid_networks.get(old_network) {
            // Remove implicit pool capacity
            if vpc > 0 {
                network_arc
                    .write()
                    .expect("network lock poisoned")
                    .remove_tank_capacity(vpc as FluidVolume);
            }

            // Report offline if factory is mid-cycle
            if segment.factory_arrays().is_online(factory.local)
                && let Some(rate) = segment
                    .factory_arrays()
                    .fluid_producer_rate(factory.local, output_index)
                && rate > 0
            {
                network_arc
                    .read()
                    .expect("network lock poisoned")
                    .report_production_offline(rate);
            }
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    // =========================================================================
    // Fluid Data Collection
    // =========================================================================

    /// Collects current fluid satisfaction values into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_satisfactions` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_satisfactions`.
    pub(super) fn collect_fluid_satisfactions(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_satisfactions.clear();
            return;
        };
        let len = max_id as usize + 1;
        self.fluid_scratch_satisfactions.resize(len, 0);
        self.fluid_scratch_satisfactions
            .fill(crate::fluid::FLUID_SCALE);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_satisfactions[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .satisfaction();
        }
    }

    /// Collects cumulative fluid delivered values into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_delivered` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_delivered`.
    pub(super) fn collect_fluid_delivered(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_delivered.clear();
            return;
        };
        let current_tick = self.current_tick;
        let len = max_id as usize + 1;
        self.fluid_scratch_delivered.resize(len, 0);
        self.fluid_scratch_delivered.fill(0);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_delivered[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .fluid_delivered(current_tick);
        }
    }

    /// Collects per-network pool net drain rates into a reusable scratch buffer.
    ///
    /// Populates `fluid_scratch_pool_drain_rates` indexed by `FluidNetworkId`,
    /// suitable for passing to `Segment::set_fluid_pool_drain_rates`.
    pub(super) fn collect_fluid_pool_drain_rates(&mut self) {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            self.fluid_scratch_pool_drain_rates.clear();
            return;
        };
        let len = max_id as usize + 1;
        self.fluid_scratch_pool_drain_rates.resize(len, 0);
        self.fluid_scratch_pool_drain_rates.fill(0);
        for (id, network) in &self.fluid_networks {
            self.fluid_scratch_pool_drain_rates[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .pool_net_drain_rate();
        }
    }

    // =========================================================================
    // Fluid Wake & Network Updates
    // =========================================================================

    /// Wakes factories with active fluid wake thresholds on a given network
    /// across all segments.
    ///
    /// Only factories that previously declared a fluid deficit (and set a
    /// threshold) will be woken. Replaces the old blanket broadcast.
    pub(super) fn targeted_fluid_wake(&self, network_id: FluidNetworkId) {
        for segment_arc in self.segments.values() {
            segment_arc
                .lock()
                .expect("segment lock poisoned")
                .targeted_fluid_wake(network_id);
        }
    }

    /// Updates all fluid networks for the current tick.
    pub(super) fn update_fluid_networks(&self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let current_tick = self.current_tick;
        if self.is_parallel() && self.fluid_networks.len() >= 2 {
            let jobs: Vec<_> = self
                .fluid_networks
                .values()
                .map(|network_arc| {
                    let network_arc = Arc::clone(network_arc);
                    move || {
                        network_arc
                            .write()
                            .expect("network lock poisoned")
                            .update(current_tick);
                    }
                })
                .collect();
            self.pool.execute_batch(jobs);
        } else {
            for network_arc in self.fluid_networks.values() {
                network_arc
                    .write()
                    .expect("network lock poisoned")
                    .update(current_tick);
            }
        }
    }

    /// Post-run fluid flow phase: drains producer buffers into network pools
    /// and distributes overflow proportionally.
    ///
    /// Three steps, all sequential for determinism:
    /// 1. Accumulate per-network totals from all segments' producer buffers.
    /// 2. Deposit aggregated totals into fluid network pools.
    /// 3. Proportionally deduct accepted amounts from producer buffers,
    ///    firing wake thresholds inline.
    pub(super) fn fluid_flow_phase(&mut self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let _span = trace_span!("fluid_flow_phase").entered();

        let max_nid = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let buf_len = max_nid + 1;

        // Resize and zero scratch buffers
        self.fluid_drain_totals.resize(buf_len, 0);
        self.fluid_drain_totals.fill(0);
        self.fluid_drain_accepted.resize(buf_len, 0);
        self.fluid_drain_accepted.fill(0);
        self.fluid_drain_remaining_total.resize(buf_len, 0);
        self.fluid_drain_remaining_total.fill(0);

        // Step 1: Accumulate per-network totals across all segments.
        for seg_id in &self.segment_ids_cache {
            if let Some(segment_arc) = self.segments.get(seg_id) {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                segment.sum_producer_levels_by_network(&mut self.fluid_drain_totals);
            }
        }

        // Step 2: Deposit aggregated totals to network pools, compute accepted.
        // Reserve pool space for passive surplus so passive sources have priority.
        for nid in 0..buf_len {
            let total = self.fluid_drain_totals[nid];
            if total == 0 {
                continue;
            }
            let network_id = FluidNetworkId(nid as u32);
            if let Some(network_arc) = self.fluid_networks.get(network_id) {
                let network = network_arc.read().expect("network lock poisoned");
                // Reserve pool space for passive surplus (arrives via update_pool each tick)
                let passive_surplus = network.passive_surplus_per_tick();
                let pool_space =
                    network.pool_capacity().saturating_sub(network.pool_level()) as u64;
                let factory_space = pool_space.saturating_sub(passive_surplus);
                let capped_total = total.min(factory_space);
                // Sum of u16 producer levels fits safely in u32 (FluidVolume).
                let overflow = network.deposit(capped_total as FluidVolume) as u64;
                self.fluid_drain_accepted[nid] = capped_total - overflow;
            }
            // If network doesn't exist, accepted stays 0 — no fluid is drained
            // from producers (fluid stays in buffers, matching old behavior).
            self.fluid_drain_remaining_total[nid] = total;
        }

        // Step 3: Proportional drain across all segments (deterministic order).
        for seg_id in &self.segment_ids_cache {
            if let Some(segment_arc) = self.segments.get(seg_id) {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.apply_proportional_producer_drain(
                    &mut self.fluid_drain_accepted,
                    &mut self.fluid_drain_remaining_total,
                );
            }
        }
    }

    /// Distributes per-tick production surplus to consumer buffers.
    ///
    /// For each network where production > consumption, computes the
    /// per-consumer share of the surplus and distributes it to consumer
    /// buffers (capped at remaining capacity). Backed by actual pool
    /// withdrawals — conserves fluid.
    ///
    /// Runs after `fluid_flow_phase()` so producer deposits are in the pool.
    /// Skipped entirely when no network has surplus (zero cost in balanced
    /// steady state).
    pub(super) fn distribute_pool_surplus(&mut self) {
        if self.fluid_networks.is_empty() {
            return;
        }

        let max_nid = self.fluid_networks.keys().map(|id| id.0).max().unwrap_or(0) as usize;
        let buf_len = max_nid + 1;

        // Resize and zero scratch buffers
        self.fluid_surplus_per_consumer.resize(buf_len, 0);
        self.fluid_surplus_per_consumer.fill(0);
        self.fluid_surplus_consumer_counts.resize(buf_len, 0);
        self.fluid_surplus_consumer_counts.fill(0);
        self.fluid_surplus_distributed.resize(buf_len, 0);
        self.fluid_surplus_distributed.fill(0);

        // Step 1: Identify networks with surplus (cheap — iterates network map only)
        let mut any_surplus = false;
        for (nid, network_arc) in &self.fluid_networks {
            let network = network_arc.read().expect("network lock poisoned");
            let total_prod = network.total_production() as u64;
            let total_cons = network.online_consumption() as u64;
            if total_prod <= total_cons {
                continue;
            }

            let surplus_mb = total_prod - total_cons;
            let pool_available = network.pool_level() as u64;
            if surplus_mb == 0 || pool_available == 0 {
                continue;
            }

            // Store surplus temporarily (consumer count not known yet)
            self.fluid_surplus_per_consumer[nid.0 as usize] = surplus_mb.min(pool_available);
            any_surplus = true;
        }

        if !any_surplus {
            return;
        }

        // Step 2: Count consumers per network (only when surplus exists)
        for segment_arc in self.segments.values() {
            let segment = segment_arc.lock().expect("segment lock poisoned");
            segment.count_consumers_by_network(&mut self.fluid_surplus_consumer_counts);
        }

        // Step 3: Compute per-consumer share
        any_surplus = false;
        for nid in 0..buf_len {
            let total_surplus = self.fluid_surplus_per_consumer[nid];
            if total_surplus == 0 {
                continue;
            }
            let n = self.fluid_surplus_consumer_counts[nid];
            if n == 0 {
                self.fluid_surplus_per_consumer[nid] = 0;
                continue;
            }
            let per_consumer = total_surplus / n as u64;
            if per_consumer == 0 {
                self.fluid_surplus_per_consumer[nid] = 0;
                continue;
            }
            self.fluid_surplus_per_consumer[nid] = per_consumer;
            any_surplus = true;
        }

        if !any_surplus {
            return;
        }

        // Step 4: Distribute to consumers across all segments (fires wakes inline)
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            segment.distribute_surplus(
                &self.fluid_surplus_per_consumer,
                &mut self.fluid_surplus_distributed,
            );
        }

        // Step 5: Withdraw distributed amounts from pools (conservation)
        for (nid, network_arc) in &self.fluid_networks {
            let distributed = self.fluid_surplus_distributed[nid.0 as usize];
            if distributed > 0 {
                debug_assert!(
                    distributed <= FluidVolume::MAX as u64,
                    "surplus distributed ({distributed}) exceeds FluidVolume::MAX"
                );
                let amount = distributed.min(FluidVolume::MAX as u64) as FluidVolume;
                network_arc
                    .read()
                    .expect("network lock poisoned")
                    .withdraw(amount);
            }
        }
    }
}
