//! Fluid network APIs for the World orchestrator.
//!
//! Fluid network CRUD, attach/detach fluid buffers to networks,
//! passive sources, tank capacity, satisfaction queries, and
//! the deterministic fluid flow phase.
//!
//! Fluid networks live on segments (not on World). World maintains a reverse
//! index `fluid_network_segments` mapping each `FluidNetworkId` to the
//! `SegmentId` that owns it.

use crate::fluid::{
    FluidAttachResult, FluidConnectionMutationResult, FluidDetachResult,
    FluidDisconnectionMutationResult, FluidFlushResult, FluidNetwork, FluidNetworkError,
    FluidNetworkStats, FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
use crate::utils::soa_lifecycle::TombstonedArrays;
#[cfg(test)]
use factory_types::FluidType;
use factory_types::{
    FactoryFluidPort, FactoryRef, FluidConsumerId, FluidEntityId, FluidNetworkId, FluidNodeId,
    FluidProducerId, FluidRate, FluidTankId, FluidVolume, PassiveFluidSourceId, SegmentId,
};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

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
        FluidNetworkError::SegmentMismatch {
            factory_segment,
            network_segment,
        } => FluidNodeError::SegmentMismatch {
            segment_a: factory_segment,
            segment_b: network_segment,
        },
        FluidNetworkError::AlreadyAttached(id) => FluidNodeError::AlreadyAttached(id),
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
        FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => None,
    }
}

impl World {
    // =========================================================================
    // Fluid Network CRUD
    // =========================================================================

    /// Adds a fluid network with an auto-generated ID on the given segment.
    ///
    /// The network is created without a fluid type. The type is set lazily
    /// when the first consumer or producer buffer is attached.
    pub fn add_fluid_network(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<FluidNetworkId, FluidNodeError> {
        let segment_arc = self
            .segments
            .get(&segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let id = FluidNetworkId(self.next_fluid_network_id);
        self.next_fluid_network_id += 1;
        let mut network = FluidNetwork::new();
        network.set_segment_id(Some(segment_id));
        segment_arc
            .lock()
            .expect("segment lock poisoned")
            .insert_fluid_network(id, network);
        self.fluid_network_segments.insert(id, segment_id);
        Ok(id)
    }

    /// Inserts a fluid network with a specific ID (for client sync).
    pub fn insert_fluid_network(
        &mut self,
        id: FluidNetworkId,
        network: FluidNetwork,
        segment_id: SegmentId,
    ) -> Result<(), InsertError<FluidNetworkId>> {
        if self.fluid_network_segments.contains_key(&id) {
            return Err(InsertError { id });
        }
        let Some(segment_arc) = self.segments.get(&segment_id) else {
            return Err(InsertError { id });
        };
        self.next_fluid_network_id = self.next_fluid_network_id.max(id.0 + 1);
        segment_arc
            .lock()
            .expect("segment lock poisoned")
            .insert_fluid_network(id, network);
        self.fluid_network_segments.insert(id, segment_id);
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
        let Some(&seg_id) = self.fluid_network_segments.get(&id) else {
            return Ok(false);
        };
        if let Some(segment_arc) = self.segments.get(&seg_id) {
            segment_arc
                .lock()
                .expect("segment lock poisoned")
                .remove_fluid_network(id);
        }
        self.fluid_network_segments.remove(&id);
        Ok(true)
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.fluid_network_segments.len()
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
        let &seg_id = self
            .fluid_network_segments
            .get(&id)
            .ok_or(FluidNetworkError::NetworkNotFound(id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(id)
            .ok_or(FluidNetworkError::NetworkNotFound(id))?;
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
    /// The node is created in its own singleton network on the given segment.
    /// Returns both the node ID and the network ID.
    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeId, FluidNetworkId), FluidNodeError> {
        let segment_arc = self
            .segments
            .get(&segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let (node_id, network_id) = self
            .fluid_node_graph
            .add_node(&mut self.next_fluid_network_id);

        // Create the FluidNetwork object on the segment
        let mut network = FluidNetwork::new();
        network.set_segment_id(Some(segment_id));
        segment_arc
            .lock()
            .expect("segment lock poisoned")
            .insert_fluid_network(network_id, network);
        self.fluid_network_segments.insert(network_id, segment_id);

        Ok((node_id, network_id))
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
        // Determine which segment owns the old network
        let old_network_id = self
            .fluid_node_graph
            .network_for_node(node_id)
            .ok_or(FluidNodeError::NodeNotFound(node_id))?;
        let seg_id = self
            .fluid_network_segments
            .get(&old_network_id)
            .copied()
            .ok_or(FluidNodeError::SegmentNotFound)?;

        let mut result = self
            .fluid_node_graph
            .remove_node(node_id, &mut self.next_fluid_network_id)?;

        // If the removed node was a singleton (no adjacent nodes), remove its network
        if result.resulting_networks.is_empty() {
            if let Some(segment_arc) = self.segments.get(&seg_id) {
                segment_arc
                    .lock()
                    .expect("segment lock poisoned")
                    .remove_fluid_network(result.old_network);
            }
            self.fluid_network_segments.remove(&result.old_network);
        } else {
            // All resulting networks got new IDs from the graph — create
            // FluidNetwork objects for each and distribute pool proportionally.
            // All new networks go on the same segment as the original.
            {
                let segment_arc = self
                    .segments
                    .get(&seg_id)
                    .ok_or(FluidNodeError::SegmentNotFound)?;
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                for &network_id in &result.resulting_networks {
                    let mut network = FluidNetwork::new();
                    network.set_segment_id(Some(seg_id));
                    segment.insert_fluid_network(network_id, network);
                    self.fluid_network_segments.insert(network_id, seg_id);
                }
            }

            // Delivery counters are built per-segment in sync_fluid_entity_network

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
            if let Some(segment_arc) = self.segments.get(&seg_id) {
                segment_arc
                    .lock()
                    .expect("segment lock poisoned")
                    .remove_fluid_network(result.old_network);
            }
            self.fluid_network_segments.remove(&result.old_network);
        }

        Ok(result)
    }

    /// Connects two fluid nodes, potentially merging their networks.
    ///
    /// Validates fluid type compatibility: if both networks have a fluid type,
    /// they must match. If one or both are typeless, the connection is allowed.
    ///
    /// Both networks must be on the same segment.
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
            // Verify both are on the same segment
            let seg_a = self.fluid_network_segments.get(&network_a).copied();
            let seg_b = self.fluid_network_segments.get(&network_b).copied();
            if let (Some(sa), Some(sb)) = (seg_a, seg_b)
                && sa != sb
            {
                return Err(FluidNodeError::SegmentMismatch {
                    segment_a: sa,
                    segment_b: sb,
                });
            }

            // Check fluid type compatibility — lock the segment once
            let seg_id = seg_a.or(seg_b).ok_or(FluidNodeError::SegmentNotFound)?;
            let segment_arc = self
                .segments
                .get(&seg_id)
                .ok_or(FluidNodeError::SegmentNotFound)?;
            {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                let type_a = segment
                    .fluid_network(network_a)
                    .and_then(|n| n.fluid_type());
                let type_b = segment
                    .fluid_network(network_b)
                    .and_then(|n| n.fluid_type());

                if let (Some(ta), Some(tb)) = (type_a, type_b)
                    && ta != tb
                {
                    return Err(FluidNodeError::FluidTypeMismatch {
                        type_a: ta,
                        type_b: tb,
                    });
                }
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

            // Force satisfaction recalculation and wake fluid-blocked factories
            // in a single lock scope.
            if let Some(&seg_id) = self.fluid_network_segments.get(&result.resulting_network)
                && let Some(segment_arc) = self.segments.get(&seg_id)
            {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                if let Some(network) = segment.fluid_network_mut(result.resulting_network) {
                    network.flush_satisfaction();
                }
                // Wake fluid-blocked consumers if the merged network has fluid.
                let has_fluid = segment
                    .fluid_network(result.resulting_network)
                    .is_some_and(|net| net.total_production() > 0 || net.pool_level() > 0);
                if has_fluid {
                    segment.targeted_fluid_wake(result.resulting_network);
                }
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
        // Determine segment before the graph operation
        let old_network = self
            .fluid_node_graph
            .network_for_node(a)
            .ok_or(FluidNodeError::NodeNotFound(a))?;
        let seg_id = self
            .fluid_network_segments
            .get(&old_network)
            .copied()
            .ok_or(FluidNodeError::SegmentNotFound)?;

        let result =
            self.fluid_node_graph
                .disconnect_nodes(a, b, &mut self.next_fluid_network_id)?;

        let mut affected_factories_set = HashSet::new();

        if result.did_split() {
            // Create the new network object on the same segment (ID already allocated by graph)
            {
                let segment_arc = self
                    .segments
                    .get(&seg_id)
                    .ok_or(FluidNodeError::SegmentNotFound)?;
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                let mut network = FluidNetwork::new();
                network.set_segment_id(Some(seg_id));
                segment.insert_fluid_network(result.network_b, network);
                self.fluid_network_segments.insert(result.network_b, seg_id);
            }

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
            if let Some(segment_arc) = self.segments.get(&seg_id) {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                for &network_id in &[result.network_a, result.network_b] {
                    if let Some(network) = segment.fluid_network_mut(network_id) {
                        network.flush_satisfaction();
                    }
                }
            }

            // Wake fluid-blocked consumers on both halves — satisfaction on
            // network_b may have increased if it retained more production
            // than consumption after the split.
            for &network_id in &[result.network_a, result.network_b] {
                let has_fluid = self
                    .fluid_network_segments
                    .get(&network_id)
                    .copied()
                    .is_some_and(|sid| {
                        self.segments.get(&sid).is_some_and(|arc| {
                            let segment = arc.lock().expect("segment lock poisoned");
                            segment.fluid_network(network_id).is_some_and(|net| {
                                net.total_production() > 0 || net.pool_level() > 0
                            })
                        })
                    });
                if has_fluid
                    && let Some(&seg_id) = self.fluid_network_segments.get(&network_id)
                    && let Some(segment_arc) = self.segments.get(&seg_id)
                {
                    segment_arc
                        .lock()
                        .expect("segment lock poisoned")
                        .targeted_fluid_wake(network_id);
                }
            }
        }

        Ok(FluidDisconnectionMutationResult {
            disconnection: result,
            affected_factories: affected_factories_set.into_iter().collect(),
        })
    }

    /// Returns the total implicit pool capacity contributed by producer buffers
    /// attached to the given fluid nodes.
    ///
    /// Producer buffers contribute their `volume_per_cycle` as implicit capacity
    /// (added during `attach_fluid_output_to_network`). This must be included
    /// when computing capacity for network splits.
    fn total_producer_vpc_on_nodes(
        &self,
        segment: &Segment,
        nodes: &HashSet<FluidNodeId>,
    ) -> FluidVolume {
        let mut total: FluidVolume = 0;
        for &node in nodes {
            for entity in self.fluid_node_graph.entities_on_node(node) {
                if let FluidEntityId::FactoryOutput(factory_ref, idx) = entity {
                    let Ok(pid) = resolve_fluid_producer(segment, factory_ref.local, idx as usize)
                    else {
                        continue;
                    };
                    total += segment.fluid_buffers().producer_volume_per_cycle(pid) as FluidVolume;
                }
            }
        }
        total
    }

    /// Splits a fluid network after a 2-way disconnection.
    ///
    /// `network_a` keeps its identity (the same FluidNetwork object).
    /// `network_b` is freshly created (empty). Distributes pool contents
    /// proportionally based on tank capacity. Uses integer arithmetic for
    /// determinism.
    ///
    /// Both networks must be on the same segment.
    fn split_fluid_network(&mut self, network_a: FluidNetworkId, network_b: FluidNetworkId) {
        // Both networks are on the same segment
        let Some(&seg_id) = self.fluid_network_segments.get(&network_a) else {
            return;
        };
        let Some(segment_arc) = self.segments.get(&seg_id) else {
            return;
        };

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

        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Calculate passive source rates and producer VPC on each side
        let source_rate_a = segment.fluid_sources().total_rate_on_nodes(&nodes_a);
        let source_rate_b = segment.fluid_sources().total_rate_on_nodes(&nodes_b);
        let producer_vpc_a = self.total_producer_vpc_on_nodes(&segment, &nodes_a);
        let producer_vpc_b = self.total_producer_vpc_on_nodes(&segment, &nodes_b);

        // Calculate total capacity on each side (tanks + passive source + producer VPC)
        let tank_capacity_a = segment.fluid_tanks().total_capacity_on_nodes(&nodes_a)
            + source_rate_a
            + producer_vpc_a;
        let tank_capacity_b = segment.fluid_tanks().total_capacity_on_nodes(&nodes_b)
            + source_rate_b
            + producer_vpc_b;
        let total_tank_capacity = tank_capacity_a as u64 + tank_capacity_b as u64;

        // Get original network state
        let (pre_level, fluid_type) = {
            let Some(net_a) = segment.fluid_network(network_a) else {
                return;
            };
            (net_a.pool_level() as u64, net_a.fluid_type())
        };
        #[cfg(debug_assertions)]
        let pre_capacity = {
            let net_a = segment.fluid_network(network_a).unwrap();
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
        if let Some(net_a) = segment.fluid_network_mut(network_a) {
            net_a.remove_tank_capacity(tank_capacity_b);
            net_a.remove_passive_source(source_rate_b);
            net_a.set_pool_level(level_a as FluidVolume);
        }

        // Update network B (set up from scratch)
        if let Some(net_b) = segment.fluid_network_mut(network_b) {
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
            let net_a = segment.fluid_network(network_a).unwrap();
            let net_b = segment.fluid_network(network_b).unwrap();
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
    /// FluidNetwork objects inserted on the segment. The old network is NOT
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

        // All networks are on the same segment
        let Some(&seg_id) = self.fluid_network_segments.get(&old_network) else {
            return;
        };
        let Some(segment_arc) = self.segments.get(&seg_id) else {
            return;
        };

        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Read old network state
        let (pre_level, _pre_capacity, fluid_type) = {
            let Some(old) = segment.fluid_network(old_network) else {
                return;
            };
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
            let rate = segment.fluid_sources().total_rate_on_nodes(&nodes);
            let producer_vpc = self.total_producer_vpc_on_nodes(&segment, &nodes);
            let cap = segment.fluid_tanks().total_capacity_on_nodes(&nodes) as u64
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
            let Some(net) = segment.fluid_network_mut(net_id) else {
                continue;
            };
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
                .filter_map(|id| segment.fluid_network(*id))
                .map(|net| net.pool_level() as u64)
                .sum();
            let total_cap: FluidVolume = new_networks
                .iter()
                .filter_map(|id| segment.fluid_network(*id))
                .map(|net| net.pool_capacity())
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
        self.fluid_network_segments.keys().copied().collect()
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
                let delivered = segment.build_fluid_delivered_array();
                segment
                    .fluid_buffers_mut()
                    .sync_consumer_delivery(cid, &delivered);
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
            FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => {
                // No per-entity buffer to update
            }
        }
    }

    /// Transfers online production/consumption rates for a single entity
    /// from `old_network` to `new_network`.
    ///
    /// Only factory entities have online rates. The factory must be mid-cycle
    /// (online) for there to be any rate to transfer.
    ///
    /// Both old and new networks must be on the same segment.
    fn transfer_fluid_entity_online_rate(
        &self,
        entity: &FluidEntityId,
        old_network: FluidNetworkId,
        new_network: FluidNetworkId,
    ) {
        // Both networks are on the same segment
        let Some(&seg_id) = self.fluid_network_segments.get(&old_network) else {
            return;
        };

        match *entity {
            FluidEntityId::FactoryInput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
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
                    // If both networks are on this segment, mutate them directly
                    if factory_ref.segment == seg_id {
                        if let Some(old_net) = segment.fluid_network_mut(old_network) {
                            old_net.report_consumption_offline(rate);
                        }
                        if let Some(new_net) = segment.fluid_network_mut(new_network) {
                            new_net.report_consumption_online(rate);
                        }
                    }
                }
            }
            FluidEntityId::FactoryOutput(factory_ref, idx) => {
                let Some(segment_arc) = self.segments.get(&factory_ref.segment) else {
                    return;
                };
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                if !segment.factory_arrays().is_online(factory_ref.local) {
                    return;
                }
                let Some(rate) = segment
                    .factory_arrays()
                    .fluid_producer_rate(factory_ref.local, idx as usize)
                else {
                    return;
                };
                if rate > 0 && factory_ref.segment == seg_id {
                    if let Some(old_net) = segment.fluid_network_mut(old_network) {
                        old_net.report_production_offline(rate);
                    }
                    if let Some(new_net) = segment.fluid_network_mut(new_network) {
                        new_net.report_production_online(rate);
                    }
                }
            }
            FluidEntityId::Tank(..) | FluidEntityId::PassiveSource(..) => {
                // No online rates for non-factory entities
            }
        }
    }

    /// Transfers all online production/consumption rates from an absorbed
    /// network to the surviving network during a merge.
    ///
    /// Since all entities on the absorbed network move to the surviving network,
    /// we can transfer the entire counters at once instead of per-entity.
    ///
    /// Both networks must be on the same segment.
    fn transfer_fluid_online_rates_merge(&self, absorbed: FluidNetworkId, keep: FluidNetworkId) {
        // Both networks are on the same segment
        let Some(&seg_id) = self.fluid_network_segments.get(&keep) else {
            return;
        };
        let Some(segment_arc) = self.segments.get(&seg_id) else {
            return;
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Read absorbed network's raw counters, then apply to keep
        let (cons, prod) = {
            let Some(absorbed_net) = segment.fluid_network(absorbed) else {
                return;
            };
            (
                absorbed_net.online_consumption_raw(),
                absorbed_net.online_production_raw(),
            )
        };

        if let Some(keep_net) = segment.fluid_network_mut(keep) {
            if cons > 0 {
                keep_net.report_consumption_online(cons);
            }
            if prod > 0 {
                keep_net.report_production_online(prod);
            }
        }
    }

    /// Merges two fluid networks, absorbing the second into the first.
    ///
    /// Transfers pool level, capacity, production/consumption rates.
    /// Both networks must be on the same segment.
    fn merge_fluid_networks(&mut self, keep: FluidNetworkId, absorb: FluidNetworkId) {
        let Some(&seg_id) = self.fluid_network_segments.get(&keep) else {
            return;
        };
        let Some(segment_arc) = self.segments.get(&seg_id) else {
            return;
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Remove the absorbed network from the segment
        let Some(absorb_net) = segment.remove_fluid_network(absorb) else {
            return;
        };
        self.fluid_network_segments.remove(&absorb);

        let Some(keep_net) = segment.fluid_network_mut(keep) else {
            return;
        };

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

        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Add tank to storage
        let tank_id = segment.fluid_tanks_mut().add(capacity, node);

        // Register entity in node graph
        self.fluid_node_graph
            .attach_entity(FluidEntityId::Tank(seg_id, tank_id), node)?;

        // Add capacity to the network
        if let Some(network) = segment.fluid_network_mut(network_id) {
            network.add_tank_capacity(capacity);
        }

        Ok(tank_id)
    }

    /// Removes a tank from its fluid node.
    ///
    /// Returns the tank's capacity if it existed.
    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        let entity = FluidEntityId::Tank(segment_id, tank_id);
        let node = self
            .fluid_node_graph
            .node_for_entity(entity)
            .ok_or(FluidNodeError::EntityNotFound)?;
        let network_id = self.fluid_node_graph.network_for_node(node);

        let segment_arc = self
            .segments
            .get(&segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        // Get tank info before removal
        let capacity = segment
            .fluid_tanks()
            .capacity(tank_id)
            .ok_or(FluidNodeError::EntityNotFound)?;

        // Detach entity from node graph
        self.fluid_node_graph.detach_entity(entity)?;

        // Remove tank from storage
        segment.fluid_tanks_mut().remove(tank_id);

        // Remove capacity from the network
        if let Some(nid) = network_id
            && let Some(network) = segment.fluid_network_mut(nid)
        {
            network.remove_tank_capacity(capacity);
        }

        Ok(capacity)
    }

    /// Returns the capacity of a tank.
    pub fn tank_capacity(
        &self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Option<FluidVolume> {
        let segment_arc = self.segments.get(&segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().capacity(tank_id)
    }

    /// Returns the node a tank is attached to.
    pub fn tank_node(&self, segment_id: SegmentId, tank_id: FluidTankId) -> Option<FluidNodeId> {
        let segment_arc = self.segments.get(&segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().node(tank_id)
    }

    /// Returns total tank capacity attached to the given nodes on a segment.
    pub fn total_tank_capacity_on_nodes(
        &self,
        segment_id: SegmentId,
        nodes: &HashSet<FluidNodeId>,
    ) -> FluidVolume {
        let Some(segment_arc) = self.segments.get(&segment_id) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_tanks().total_capacity_on_nodes(nodes)
    }

    // =========================================================================
    // Fluid Passive Source Management
    // =========================================================================

    /// Creates a new passive fluid source with the given production rate on a segment.
    ///
    /// Starts unattached. Attach to a fluid node via [`attach_passive_fluid_source`].
    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        let segment_arc = self
            .segments
            .get(&segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        Ok(segment.fluid_sources_mut().add(rate))
    }

    /// Removes a passive fluid source. If attached, detaches from its node first.
    ///
    /// Returns the source's rate on success.
    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        let Some(segment_arc) = self.segments.get(&segment_id) else {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        if !segment.fluid_sources().is_valid(source_id) {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        }
        let rate = segment.fluid_sources().rate[source_id.idx()];
        let node_id = segment.fluid_sources().node[source_id.idx()];

        if !node_id.is_none() {
            // Detach entity from node graph
            let _ = self
                .fluid_node_graph
                .detach_entity(FluidEntityId::PassiveSource(segment_id, source_id));

            // Remove production rate and implicit capacity from the network
            if let Some(network_id) = self.fluid_node_graph.network_for_node(node_id)
                && let Some(network) = segment.fluid_network_mut(network_id)
            {
                network.remove_passive_source(rate);
                network.remove_tank_capacity(rate);
            }
        }

        // Remove source from storage
        segment.fluid_sources_mut().remove(source_id);

        Ok(rate)
    }

    /// Attaches a passive fluid source to a fluid node.
    ///
    /// The source's production rate is immediately applied to the node's network.
    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        let segment_arc = self
            .segments
            .get(&segment_id)
            .ok_or(FluidNodeError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        if !segment.fluid_sources().is_valid(source_id) {
            return Err(FluidNodeError::EntityNotFound);
        }
        let idx = source_id.idx();
        if !segment.fluid_sources().node[idx].is_none() {
            return Err(FluidNodeError::EntityAlreadyAttached);
        }
        let rate = segment.fluid_sources().rate[idx];

        // Verify node exists and get its network
        let network_id = self
            .fluid_node_graph
            .network_for_node(node)
            .ok_or(FluidNodeError::NodeNotFound(node))?;

        // Verify network is on the same segment as the source
        if let Some(&net_seg) = self.fluid_network_segments.get(&network_id)
            && net_seg != segment_id
        {
            return Err(FluidNodeError::SegmentMismatch {
                segment_a: segment_id,
                segment_b: net_seg,
            });
        }

        // Register entity in node graph
        self.fluid_node_graph
            .attach_entity(FluidEntityId::PassiveSource(segment_id, source_id), node)?;

        // Add production rate and implicit capacity to the network
        if let Some(network) = segment.fluid_network_mut(network_id) {
            network.add_passive_source(rate);
            network.add_tank_capacity(rate);
        }

        segment.fluid_sources_mut().node[idx] = node;
        Ok(())
    }

    /// Detaches a passive fluid source from its fluid node.
    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        let Some(segment_arc) = self.segments.get(&segment_id) else {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        };
        let mut segment = segment_arc.lock().expect("segment lock poisoned");

        if !segment.fluid_sources().is_valid(source_id) {
            return Err(PassiveFluidSourceError::SourceNotFound(source_id));
        }
        let idx = source_id.idx();
        let node_id = segment.fluid_sources().node[idx];
        if node_id.is_none() {
            return Err(PassiveFluidSourceError::NotAttached);
        }
        let rate = segment.fluid_sources().rate[idx];

        segment.fluid_sources_mut().node[idx] = FluidNodeId::NONE;

        // Detach entity from node graph
        let _ = self
            .fluid_node_graph
            .detach_entity(FluidEntityId::PassiveSource(segment_id, source_id));

        // Remove production rate and implicit capacity from the network
        if let Some(network_id) = self.fluid_node_graph.network_for_node(node_id)
            && let Some(network) = segment.fluid_network_mut(network_id)
        {
            network.remove_passive_source(rate);
            network.remove_tank_capacity(rate);
        }
        Ok(())
    }

    /// Returns the production rate of a passive fluid source.
    pub fn passive_source_rate(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidRate> {
        let segment_arc = self.segments.get(&segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().rate(source_id)
    }

    /// Returns the node a passive fluid source is attached to, or `None` if unattached.
    pub fn passive_source_node(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<FluidNodeId> {
        let segment_arc = self.segments.get(&segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().node(source_id)
    }

    /// Returns total passive production rate attached to the given nodes on a segment.
    pub fn total_passive_production_on_nodes(
        &self,
        segment_id: SegmentId,
        nodes: &HashSet<FluidNodeId>,
    ) -> FluidRate {
        let Some(segment_arc) = self.segments.get(&segment_id) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment.fluid_sources().total_rate_on_nodes(nodes)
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
        // Create implicit node for this factory port (on same segment as factory)
        let (implicit_node, _implicit_net) = self.add_fluid_node(factory.segment)?;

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
        // Create implicit node for this factory port (on same segment as factory)
        let (implicit_node, _implicit_net) = self.add_fluid_node(factory.segment)?;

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
    // Fluid Factory-to-Factory Port Connection (Public API)
    // =========================================================================

    /// Connect two factory fluid ports directly (factory-to-factory).
    ///
    /// Creates an implicit node for each port and connects them, merging their
    /// networks. Either port may be an input or output. The caller never manages
    /// the implicit nodes — they are cleaned up automatically on disconnect via
    /// the existing [`disconnect_fluid_input`] / [`disconnect_fluid_output`] methods.
    ///
    /// Returns the resulting network and affected factories (for cache sync).
    pub fn connect_factory_fluid_ports(
        &mut self,
        port_a: FactoryFluidPort,
        port_b: FactoryFluidPort,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        // Early reject cross-segment connections (fluid networks cannot span segments)
        if port_a.segment() != port_b.segment() {
            return Err(FluidNodeError::SegmentMismatch {
                segment_a: port_a.segment(),
                segment_b: port_b.segment(),
            });
        }

        // Step 1: Create implicit node for port A
        let (node_a, _net_a) = self.add_fluid_node(port_a.segment())?;

        // Step 2: Attach port A to node A
        if let Err(e) = self.attach_port_to_node(port_a, node_a) {
            let _ = self.remove_fluid_node(node_a);
            return Err(e);
        }

        // Step 3: Create implicit node for port B
        let (node_b, _net_b) = match self.add_fluid_node(port_b.segment()) {
            Ok(result) => result,
            Err(e) => {
                let _ = self.detach_port_from_node(port_a);
                let _ = self.remove_fluid_node(node_a);
                return Err(e);
            }
        };

        // Step 4: Attach port B to node B
        if let Err(e) = self.attach_port_to_node(port_b, node_b) {
            let _ = self.remove_fluid_node(node_b);
            let _ = self.detach_port_from_node(port_a);
            let _ = self.remove_fluid_node(node_a);
            return Err(e);
        }

        // Step 5: Connect implicit nodes (merges networks)
        match self.connect_fluid_nodes(node_a, node_b) {
            Ok(result) => Ok(result),
            Err(e) => {
                let _ = self.detach_port_from_node(port_b);
                let _ = self.remove_fluid_node(node_b);
                let _ = self.detach_port_from_node(port_a);
                let _ = self.remove_fluid_node(node_a);
                Err(e)
            }
        }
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

    /// Attach a factory fluid port to a node (dispatches to input or output).
    fn attach_port_to_node(
        &mut self,
        port: FactoryFluidPort,
        node: FluidNodeId,
    ) -> Result<FluidAttachResult, FluidNodeError> {
        match port {
            FactoryFluidPort::Input(factory, index) => {
                self.attach_fluid_input_to_node(factory, index as usize, node)
            }
            FactoryFluidPort::Output(factory, index) => {
                self.attach_fluid_output_to_node(factory, index as usize, node)
            }
        }
    }

    /// Detach a factory fluid port from its node (dispatches to input or output).
    fn detach_port_from_node(
        &mut self,
        port: FactoryFluidPort,
    ) -> Result<FluidDetachResult, FluidNodeError> {
        match port {
            FactoryFluidPort::Input(factory, index) => {
                self.detach_fluid_input_from_node(factory, index as usize)
            }
            FactoryFluidPort::Output(factory, index) => {
                self.detach_fluid_output_from_node(factory, index as usize)
            }
        }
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
        let Some(&seg_id) = self.fluid_network_segments.get(&network_id) else {
            return 0;
        };
        let Some(segment_arc) = self.segments.get(&seg_id) else {
            return 0;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        segment
            .fluid_network(network_id)
            .map(|n| n.satisfaction())
            .unwrap_or(0)
    }

    /// Returns a snapshot of all fluid network satisfactions, indexed by
    /// `FluidNetworkId`. Missing networks default to `FLUID_SCALE` (100%).
    ///
    /// Use with `Segment::set_fluid_satisfactions` for client-side cache sync.
    pub fn collect_fluid_network_satisfactions(&self) -> Vec<u64> {
        let max_id = self
            .fluid_network_segments
            .keys()
            .map(|id| id.0)
            .max()
            .unwrap_or(0);
        let mut satisfactions: Vec<u64> = vec![crate::fluid::FLUID_SCALE; max_id as usize + 1];
        for (&id, &seg_id) in &self.fluid_network_segments {
            if let Some(segment_arc) = self.segments.get(&seg_id) {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                if let Some(network) = segment.fluid_network(id) {
                    satisfactions[id.0 as usize] = network.satisfaction();
                }
            }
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
        let &seg_id = self.fluid_network_segments.get(&network_id)?;
        let segment_arc = self.segments.get(&seg_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment.fluid_network(network_id)?;
        Some((network.pool_level(), network.pool_capacity()))
    }

    /// Returns statistics for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_network_stats(&self, network_id: FluidNetworkId) -> Option<FluidNetworkStats> {
        let &seg_id = self.fluid_network_segments.get(&network_id)?;
        let segment_arc = self.segments.get(&seg_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment.fluid_network(network_id)?;
        Some(network.stats())
    }

    /// Returns whether passive sources on a fluid network are stalled.
    ///
    /// Passive sources stall when the pool is at capacity and passive production
    /// exceeds consumption. Returns `None` if the network doesn't exist.
    pub fn fluid_network_passive_stalled(&self, network_id: FluidNetworkId) -> Option<bool> {
        let &seg_id = self.fluid_network_segments.get(&network_id)?;
        let segment_arc = self.segments.get(&seg_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment.fluid_network(network_id)?;
        Some(network.passive_stalled())
    }

    /// Returns whether a passive fluid source is stalled.
    ///
    /// Looks up the source's node → network → stall flag.
    /// Returns `None` if the source or its network doesn't exist.
    pub fn passive_source_stalled(
        &self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Option<bool> {
        let segment_arc = self.segments.get(&segment_id)?;
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let node = segment.fluid_sources().node(source_id)?;
        let network_id = self.fluid_node_graph.network_for_node(node)?;
        let network = segment.fluid_network(network_id)?;
        Some(network.passive_stalled())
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
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;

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
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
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
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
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
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        network.add_tank_capacity(capacity);
        Ok(())
    }

    /// Removes tank capacity from a fluid network.
    pub fn remove_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Result<(), FluidNetworkError> {
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        network.remove_tank_capacity(capacity);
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
        let &seg_id = self
            .fluid_network_segments
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        let segment_arc = self
            .segments
            .get(&seg_id)
            .ok_or(FluidNetworkError::SegmentNotFound)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let network = segment
            .fluid_network_mut(network_id)
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        Ok(network.add_fluid(amount))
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
        // Verify network exists and is on the factory's segment
        let network_segment = self
            .fluid_network_segments
            .get(&network_id)
            .copied()
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        if network_segment != factory.segment {
            return Err(FluidNetworkError::SegmentMismatch {
                factory_segment: factory.segment,
                network_segment,
            });
        }

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().consumer_fluid_type(cid);
        {
            let network = segment
                .fluid_network_mut(network_id)
                .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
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
        let delivered = segment.build_fluid_delivered_array();
        if let Some(existing) = segment
            .fluid_buffers_mut()
            .attach_consumer(cid, network_id, &delivered)
        {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
            && let Some(network) = segment.fluid_network_mut(network_id)
        {
            network.report_consumption_online(rate);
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
            && let Some(network) = segment.fluid_network_mut(old_network)
        {
            network.report_consumption_offline(rate);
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
        // Verify network exists and is on the factory's segment
        let network_segment = self
            .fluid_network_segments
            .get(&network_id)
            .copied()
            .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
        if network_segment != factory.segment {
            return Err(FluidNetworkError::SegmentMismatch {
                factory_segment: factory.segment,
                network_segment,
            });
        }

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().expect("segment lock poisoned");
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Set network type on first attach, or validate match
        let buffer_fluid_type = segment.fluid_buffers().producer_fluid_type(pid);
        {
            let network = segment
                .fluid_network_mut(network_id)
                .ok_or(FluidNetworkError::NetworkNotFound(network_id))?;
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

        // Add implicit tank capacity from producer's vpc (producer buffer acts as pool extension)
        let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);
        if vpc > 0
            && let Some(network) = segment.fluid_network_mut(network_id)
        {
            network.add_tank_capacity(vpc as FluidVolume);
        }

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
            && let Some(network) = segment.fluid_network_mut(network_id)
        {
            network.report_production_online(rate);
        }

        Ok(FluidAttachResult {
            network: network_id,
        })
    }

    /// Detach a factory's fluid output buffer from its network.
    ///
    /// The buffer retains its current fluid level. Wake thresholds are cleared.
    /// If the factory is mid-cycle, reports production offline to the old network.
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

        // Remove implicit pool capacity from producer's vpc
        if vpc > 0
            && let Some(network) = segment.fluid_network_mut(old_network)
        {
            network.remove_tank_capacity(vpc as FluidVolume);
        }

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
            && let Some(network) = segment.fluid_network_mut(old_network)
        {
            network.report_production_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }
}
