//! World orchestration for multi-segment simulation.
//!
//! Contains the `World` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::DroneNetwork;
use crate::execution::{SegmentDependencyGraph, ThreadPool};
use crate::power::{
    ConnectionResult, DisconnectionResult, PowerNetwork, PowerNodeError, PowerNodeGraph,
};
#[cfg(test)]
use factory_types::TICK_NEVER;
use factory_types::{
    Coordinates, CrossSegmentEdgeId, DroneNetworkId, EnergyCostFn, FactoryId, GlobalStationId,
    ItemType, Power, PowerNetworkId, PowerNodeId, PoweredEntityId, SegmentId, Ticks, TimeCostFn,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use tracing::{info_span, trace_span};

use super::drone_coord::NetworkOutputs;
use super::segment::{Segment, WokenEntities};

// CollectedPending and NetworkOutputs structs are in drone_coord.rs

/// Error when inserting an entity with an ID that already exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsertError<T> {
    pub id: T,
}

impl<T: std::fmt::Debug> std::fmt::Display for InsertError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "entity with ID {:?} already exists", self.id)
    }
}

impl<T: std::fmt::Debug> std::error::Error for InsertError<T> {}

/// Error returned when adding a segment fails.
#[derive(Debug, Clone)]
pub enum AddSegmentError {
    /// Segment ID already exists (for insert_segment only).
    DuplicateId(SegmentId),
    /// A factory failed to attach to its power node.
    PowerNodeNotFound {
        factory_id: FactoryId,
        power_node_id: PowerNodeId,
    },
}

impl std::fmt::Display for AddSegmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddSegmentError::DuplicateId(id) => {
                write!(f, "segment with ID {:?} already exists", id)
            }
            AddSegmentError::PowerNodeNotFound {
                factory_id,
                power_node_id,
            } => {
                write!(
                    f,
                    "factory {:?} references non-existent power node {:?}",
                    factory_id, power_node_id
                )
            }
        }
    }
}

impl std::error::Error for AddSegmentError {}

/// The world contains all segments, power networks, and drone logistics.
///
/// Execution order per tick:
/// 1. Generate power from all networks
/// 2. Distribute power to segment-local buffers
/// 3. Run all segments (potentially in parallel waves)
///
/// Segments can be connected via cross-segment edges (belt connections).
/// Connected segments must run in dependency order (waves), while unconnected
/// segments can run fully in parallel.
///
/// Uses HashMap storage for sparse/non-contiguous IDs (supports client-side
/// sync with server-assigned IDs).
pub struct World {
    pub(super) segments: HashMap<SegmentId, Arc<Mutex<Segment>>>,
    pub(super) power_networks: HashMap<PowerNetworkId, Arc<RwLock<PowerNetwork>>>,
    pub(super) power_node_graph: PowerNodeGraph,

    // Drone logistics
    pub(super) drone_networks: HashMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    pub(super) current_tick: Ticks,

    // ID generation for auto-assignment (server use)
    next_segment_id: usize,
    next_power_network_id: usize,
    next_drone_network_id: usize,

    // Parallel execution
    pub(super) dependency_graph: SegmentDependencyGraph,
    /// Thread pool for parallel execution.
    pub(super) pool: ThreadPool,
}

impl World {
    /// Creates a new world with the specified number of worker threads.
    ///
    /// # Arguments
    /// * `thread_count` - Number of worker threads. 0 = auto-detect.
    pub fn new_with_threads(thread_count: usize) -> Self {
        let effective_count = if thread_count == 0 {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1)
        } else {
            thread_count
        };

        Self {
            segments: HashMap::new(),
            power_networks: HashMap::new(),
            power_node_graph: PowerNodeGraph::new(),
            drone_networks: HashMap::new(),
            current_tick: 0,
            next_segment_id: 0,
            next_power_network_id: 0,
            next_drone_network_id: 0,
            dependency_graph: SegmentDependencyGraph::new(),
            pool: ThreadPool::new(effective_count),
        }
    }

    /// Creates a new world with auto-detected parallelism.
    pub fn new() -> Self {
        Self::new_with_threads(0)
    }

    /// Creates a new world with sequential execution (single-threaded pool).
    pub fn new_sequential() -> Self {
        Self::new_with_threads(1)
    }

    /// Returns whether parallel execution is enabled (more than 1 thread).
    pub fn is_parallel(&self) -> bool {
        self.pool.thread_count() > 1
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.pool.thread_count()
    }

    /// Adds a segment to the world with an auto-generated ID and returns it.
    ///
    /// For server use where IDs are generated sequentially.
    ///
    /// # Errors
    ///
    /// Returns `AddSegmentError::PowerNodeNotFound` if any factory references
    /// a power node that doesn't exist in the world.
    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        let id = SegmentId::new(self.next_segment_id as u16, 0);
        self.next_segment_id += 1;
        self.insert_segment_internal(id, segment)?;
        Ok(id)
    }

    /// Inserts a segment with a specific ID (for client sync with server-assigned IDs).
    ///
    /// # Errors
    ///
    /// Returns `AddSegmentError::DuplicateId` if a segment with that ID already exists.
    /// Returns `AddSegmentError::PowerNodeNotFound` if any factory references
    /// a power node that doesn't exist in the world.
    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        if self.segments.contains_key(&id) {
            return Err(AddSegmentError::DuplicateId(id));
        }
        // Update next_segment_id to avoid future collisions
        self.next_segment_id = self.next_segment_id.max(id.idx() + 1);
        self.insert_segment_internal(id, segment)
    }

    /// Internal helper to insert a segment (shared by add_segment and insert_segment).
    fn insert_segment_internal(
        &mut self,
        id: SegmentId,
        mut segment: Segment,
    ) -> Result<(), AddSegmentError> {
        // Ensure the segment's internal ID matches the HashMap key
        segment.set_id(id);

        // Collect power node attachments and network registrations BEFORE inserting.
        // We use index-only factory IDs (generation 0) since these factories are freshly created.
        let mut to_attach = Vec::new();
        let mut to_register = Vec::new();
        for i in 0..segment.factory_arrays().len() {
            // Use generation 0 since factories are created with generation 0
            let factory_id = FactoryId::new(i as u32, 0);
            if let Some(config) = segment.factory_arrays().config(factory_id) {
                // If factory uses power_node_id, collect for attachment
                if let Some(node_id) = config.power_node_id {
                    to_attach.push((i, node_id, config.energy_per_tick));
                }
                // If factory uses network_id directly (legacy path), register as consumer
                else if config.energy_per_tick > 0
                    && let Some(network_id) = config.network_id
                {
                    to_register.push((network_id, config.energy_per_tick));
                }
            }
        }

        // Register power consumers for factories using legacy network_id
        for (network_id, energy_per_tick) in to_register {
            if let Some(network_arc) = self.power_networks.get(&network_id) {
                network_arc
                    .write()
                    .unwrap()
                    .register_consumer(energy_per_tick);
            }
        }

        // For factories using power_node_id:
        // 1. Set network_id directly on segment (before inserting, while we have mutable access)
        // 2. Register as power consumers
        // 3. Verify power nodes exist
        for (idx, node_id, energy_per_tick) in &to_attach {
            // Verify power node exists
            let Some(network_id) = self.power_node_graph.network_for_node(*node_id) else {
                return Err(AddSegmentError::PowerNodeNotFound {
                    factory_id: FactoryId::new(*idx as u32, 0),
                    power_node_id: *node_id,
                });
            };

            // Set network_id directly on segment's factory config
            let factory_id = FactoryId::new(*idx as u32, 0);
            segment
                .factory_arrays_mut()
                .set_factory_network(factory_id, Some(network_id));

            // Register as power consumer
            if *energy_per_tick > 0
                && let Some(network_arc) = self.power_networks.get(&network_id)
            {
                network_arc
                    .write()
                    .unwrap()
                    .register_consumer(*energy_per_tick);
            }
        }

        // Insert segment
        self.segments.insert(id, Arc::new(Mutex::new(segment)));
        self.dependency_graph.invalidate();

        // Register factories in power node graph (for later detach/query operations)
        // Use the segment's FactoryId (includes segment ID for global uniqueness in node graph)
        for (idx, node_id, _) in to_attach {
            let global_factory_id = FactoryId::new(idx as u32, id.index as u32);
            // attach_entity just registers the entity-to-node mapping, no sync needed
            // since we already set network_id above
            let _ = self
                .power_node_graph
                .attach_entity(PoweredEntityId::Factory(global_factory_id), node_id);
        }

        Ok(())
    }

    /// Adds a power network to the world with an auto-generated ID and returns it.
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId {
        let id = PowerNetworkId(self.next_power_network_id);
        self.next_power_network_id += 1;
        self.power_networks
            .insert(id, Arc::new(RwLock::new(network)));
        id
    }

    /// Inserts a power network with a specific ID (for client sync).
    pub fn insert_power_network(
        &mut self,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        if self.power_networks.contains_key(&id) {
            return Err(InsertError { id });
        }
        self.next_power_network_id = self.next_power_network_id.max(id.0 + 1);
        self.power_networks
            .insert(id, Arc::new(RwLock::new(network)));
        Ok(())
    }

    /// Returns an Arc to a segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.segments.get(&id).cloned()
    }

    /// Returns an Arc to a power network for locking.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<Arc<RwLock<PowerNetwork>>> {
        self.power_networks.get(&id).cloned()
    }

    /// Returns the number of segments in the world.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Returns the number of power networks in the world.
    pub fn power_network_count(&self) -> usize {
        self.power_networks.len()
    }

    // === Power Node Graph APIs ===

    /// Add a new power node. Returns the node ID.
    /// The node is created in its own singleton network.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        let node_id = self.power_node_graph.add_node();
        let network_id = self
            .power_node_graph
            .network_for_node(node_id)
            .expect("newly created node should have network");

        // Initialize the PowerNetwork object in the HashMap
        self.power_networks
            .entry(network_id)
            .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));

        node_id
    }

    /// Remove a power node and all its connections.
    /// Attached entities become unpowered. May cause network splits.
    pub fn remove_power_node(&mut self, node_id: PowerNodeId) -> Result<(), PowerNodeError> {
        self.power_node_graph.remove_node(node_id)
    }

    /// Connect two power nodes. If they were in different networks, the networks merge.
    /// Automatically updates all factory configs to reflect the merged network.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<ConnectionResult, PowerNodeError> {
        let result = self.power_node_graph.connect_nodes(a, b)?;

        // If networks merged, sync all factories from old network to new network
        if let Some(absorbed_network) = result.absorbed_network {
            self.sync_network_merge(absorbed_network, result.resulting_network);
        }

        Ok(result)
    }

    /// Disconnect two power nodes. May cause network to split.
    /// Automatically updates factory configs if networks split.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<DisconnectionResult, PowerNodeError> {
        let result = self.power_node_graph.disconnect_nodes(a, b)?;

        // If networks split, sync factories that moved to the new network
        if result.did_split() {
            // Get all entities that are now on network_b (the new network)
            let nodes_in_new_network = self.power_node_graph.nodes_in_network(result.network_b);
            for node_id in nodes_in_new_network {
                let entities = self.power_node_graph.entities_on_node(node_id);
                for entity in entities {
                    if let PoweredEntityId::Factory(factory_id) = entity {
                        self.sync_factory_network(factory_id, Some(result.network_b));
                    }
                }
            }
        }

        Ok(result)
    }

    /// Attach a powered entity (factory, fuel generator) to a power node.
    /// Entity joins whatever network the node belongs to.
    /// Automatically updates the factory config to reflect the new network.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.power_node_graph.attach_entity(entity, node)?;

        // Sync factory config to the node's network
        if let PoweredEntityId::Factory(factory_id) = entity {
            let network = self.power_node_graph.network_for_node(node);
            self.sync_factory_network(factory_id, network);
        }

        Ok(())
    }

    /// Detach entity from power. Entity becomes unpowered.
    /// Automatically updates the factory config to remove network assignment.
    pub fn detach_from_power(&mut self, entity: PoweredEntityId) -> Result<(), PowerNodeError> {
        self.power_node_graph.detach_entity(entity)?;

        // Sync factory config to unpowered
        if let PoweredEntityId::Factory(factory_id) = entity {
            self.sync_factory_network(factory_id, None);
        }

        Ok(())
    }

    /// Get which network a node currently belongs to.
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId> {
        self.power_node_graph.network_for_node(node)
    }

    /// Get which network an entity is currently on.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId> {
        self.power_node_graph.network_for_entity(entity)
    }

    /// Get all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> Vec<PowerNodeId> {
        self.power_node_graph.nodes_in_network(network)
    }

    /// Get all entities attached to a node.
    pub fn entities_on_node(&self, node: PowerNodeId) -> Vec<PoweredEntityId> {
        self.power_node_graph.entities_on_node(node)
    }

    // === Internal Sync Helpers ===

    /// Sync factory network assignments after a network merge.
    /// Updates all factories on old_network to point to new_network.
    fn sync_network_merge(&mut self, old_network: PowerNetworkId, new_network: PowerNetworkId) {
        for segment in self.segments.values() {
            let mut seg = segment.lock().unwrap();
            seg.factory_arrays_mut()
                .remap_power_network(old_network, new_network);
        }
    }

    /// Sync a single factory's network assignment.
    /// Used when attaching/detaching from power nodes.
    fn sync_factory_network(&mut self, factory_id: FactoryId, network: Option<PowerNetworkId>) {
        // Find which segment contains this factory
        for segment in self.segments.values() {
            let mut seg = segment.lock().unwrap();
            // Check if this segment has this factory
            if seg.factory_arrays().is_valid(factory_id) {
                seg.factory_arrays_mut()
                    .set_factory_network(factory_id, network);
                return;
            }
        }
    }

    /// Returns an iterator over all segment IDs.
    pub fn segment_ids(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.segments.keys().copied()
    }

    /// Returns true if a segment with this ID exists.
    pub fn has_segment(&self, id: SegmentId) -> bool {
        self.segments.contains_key(&id)
    }

    /// Returns the satisfaction ratio for a power network (0-1024, where 1024 = 100%).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.power_networks
            .get(&network_id)
            .map(|n| n.read().unwrap().satisfaction())
            .unwrap_or(crate::power::POWER_SCALE)
    }

    /// Returns the current power production for a network (constant + online fuel).
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks
            .get(&network_id)
            .map(|n| n.read().unwrap().total_production())
    }

    /// Returns the total power consumption for a network.
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks
            .get(&network_id)
            .map(|n| n.read().unwrap().total_consumption())
    }

    /// Returns the theoretical maximum capacity for a network (constant + theoretical fuel).
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks.get(&network_id).map(|n| {
            let network = n.read().unwrap();
            network.total_constant_production() + network.theoretical_fuel_capacity()
        })
    }

    /// Adds a constant generator to a power network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn add_constant_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<()> {
        self.power_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().add_constant_generator(output_per_tick))
    }

    /// Removes a constant generator from a power network.
    ///
    /// Returns `None` if the network doesn't exist, or `Some(false)` if no
    /// generator exists at this capacity tier.
    pub fn remove_constant_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<bool> {
        self.power_networks.get(&network_id).map(|n| {
            n.write()
                .unwrap()
                .remove_constant_generator(output_per_tick)
        })
    }

    /// Returns the total item count in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count(&self, segment_id: SegmentId, storage_idx: usize) -> Option<u32> {
        self.segment(segment_id)?
            .lock()
            .ok()?
            .storages()
            .get(storage_idx)
            .map(|s| s.total_item_count())
    }

    /// Returns the item count for a specific type in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count_by_type(
        &self,
        segment_id: SegmentId,
        storage_idx: usize,
        item_type: ItemType,
    ) -> Option<u32> {
        self.segment(segment_id)?
            .lock()
            .ok()?
            .storages()
            .get(storage_idx)
            .map(|s| s.item_count(item_type))
    }

    /// Returns the count of cross-segment edges with pending items.
    /// Used for debugging.
    pub fn cross_segment_transit_item_count(&self) -> usize {
        self.dependency_graph
            .edges()
            .filter(|e| e.has_pending_items())
            .count()
    }

    /// Returns the total number of cross-segment edges.
    /// Used for debugging.
    pub fn cross_segment_edge_count(&self) -> usize {
        self.dependency_graph.edges().count()
    }

    /// Wakes all factories on a power network across all segments when a network's
    /// satisfaction transitions from 0 to >0.
    fn broadcast_power_wake(&self, network_id: PowerNetworkId) {
        // Wake all factories on this network in each segment.
        for segment_arc in self.segments.values() {
            segment_arc
                .lock()
                .unwrap()
                .wake_factories_on_network(network_id);
        }
    }

    // -------------------------------------------------------------------------
    // Drone Logistics
    // -------------------------------------------------------------------------

    /// Adds a drone network to the world and returns its ID.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let id = DroneNetworkId(self.next_drone_network_id);
        self.next_drone_network_id += 1;
        self.drone_networks
            .insert(id, Arc::new(Mutex::new(DroneNetwork::new(id))));
        id
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    // === Cost Function Configuration ===

    /// Sets the energy cost function for a specific drone network.
    pub fn set_energy_cost_fn(&mut self, network: DroneNetworkId, cost_fn: EnergyCostFn) {
        if let Some(net) = self.drone_networks.get(&network) {
            net.lock().unwrap().set_energy_cost_fn(cost_fn);
        }
    }

    /// Sets the time cost function for a specific drone network.
    pub fn set_time_cost_fn(&mut self, network: DroneNetworkId, time_fn: TimeCostFn) {
        if let Some(net) = self.drone_networks.get(&network) {
            net.lock().unwrap().set_time_cost_fn(time_fn);
        }
    }

    /// Gets the energy cost function for a specific drone network.
    pub fn energy_cost_fn(&self, network: DroneNetworkId) -> Option<EnergyCostFn> {
        self.drone_networks
            .get(&network)
            .map(|net| net.lock().unwrap().energy_cost_fn())
    }

    /// Gets the time cost function for a specific drone network.
    pub fn time_cost_fn(&self, network: DroneNetworkId) -> Option<TimeCostFn> {
        self.drone_networks
            .get(&network)
            .map(|net| net.lock().unwrap().time_cost_fn())
    }

    /// Computes flight energy cost between two stations using configured cost function.
    ///
    /// Cross-dimension trips use warp mode, same-dimension trips use regular mode.
    /// Returns None if the network is not found or station coordinates are missing.
    pub fn flight_energy_cost(
        &self,
        network: DroneNetworkId,
        from: GlobalStationId,
        to: GlobalStationId,
    ) -> Option<u64> {
        let cost_fn = self.energy_cost_fn(network)?;
        let from_coords = self.station_coords(from)?;
        let to_coords = self.station_coords(to)?;
        let is_warp = !from_coords.same_dimension(&to_coords);
        Some(cost_fn(&from_coords, &to_coords, is_warp))
    }

    /// Computes flight time cost between two stations using configured time function.
    ///
    /// Cross-dimension trips use warp mode, same-dimension trips use regular mode.
    /// Returns None if the network is not found or station coordinates are missing.
    pub fn flight_time_cost(
        &self,
        network: DroneNetworkId,
        from: GlobalStationId,
        to: GlobalStationId,
    ) -> Option<u32> {
        let time_fn = self.time_cost_fn(network)?;
        let from_coords = self.station_coords(from)?;
        let to_coords = self.station_coords(to)?;
        let is_warp = !from_coords.same_dimension(&to_coords);
        Some(time_fn(&from_coords, &to_coords, is_warp))
    }

    // === Station Coordinates ===

    /// Sets the coordinates for a drone station.
    ///
    /// This is a convenience wrapper that delegates to the segment containing the station.
    pub fn set_station_coords(&mut self, station: GlobalStationId, coords: Coordinates) {
        if let Some(segment) = self.segments.get(&station.segment_id) {
            segment
                .lock()
                .unwrap()
                .set_station_coords(station.local_id, coords);
        }
    }

    /// Gets the coordinates of a drone station.
    ///
    /// Returns None if the segment or station doesn't exist.
    pub fn station_coords(&self, station: GlobalStationId) -> Option<Coordinates> {
        self.segments
            .get(&station.segment_id)?
            .lock()
            .unwrap()
            .station_coords(station.local_id)
    }

    /// Returns the current world tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // Cross-segment connection methods are in cross_segment.rs

    // -------------------------------------------------------------------------
    // Segment Mutation
    // -------------------------------------------------------------------------

    /// Mutates a segment using a closure that receives a mutable SegmentMutation handle.
    ///
    /// This is the primary way to modify segment topology at runtime. The closure
    /// receives a SegmentMutation handle that can be used to add or remove entities.
    /// Changes are applied atomically when the closure returns.
    ///
    /// # Returns
    /// - `Ok(CommitResult)` if the mutation was applied successfully
    /// - `Err(MutationError)` if the mutation failed (segment unchanged)
    /// - `None` if the segment ID is invalid
    ///
    /// # Example
    /// ```ignore
    /// let result = world.mutate_segment(segment_id, |mutation| {
    ///     let factory = mutation.add_factory(FactorySpec::simple(...));
    ///     let storage = mutation.add_storage(StorageSpec::new(100, 10));
    ///     mutation.add_edge(PendingEdgeSpec { ... });
    /// });
    /// ```
    pub fn mutate_segment<F>(
        &mut self,
        segment_id: SegmentId,
        f: F,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::MutationError>>
    where
        F: FnOnce(&mut super::mutation::SegmentMutation<'_>),
    {
        let segment_arc = self.segments.get(&segment_id)?.clone();
        let mut segment = segment_arc.lock().unwrap();
        let mut mutation = segment.begin_mutation();
        f(&mut mutation);
        let result = mutation.commit();

        // Process power generator removals
        if let Ok(ref commit_result) = result {
            for &(network_id, power_output) in &commit_result.power_generators_offline {
                if let Some(network_arc) = self.power_networks.get(&network_id) {
                    network_arc
                        .read()
                        .unwrap()
                        .report_capacity_offline(power_output);
                }
            }
        }

        Some(result)
    }

    /// Removes a segment from the world.
    ///
    /// This also:
    /// - Removes all cross-segment edges connected to this segment
    /// - Unregisters factory power consumers from power networks
    /// - Reports online power generators as going offline
    ///
    /// # Returns
    /// - `Some(items_lost)` containing any items that were in transit on removed edges
    /// - `None` if the segment ID is invalid
    pub fn remove_segment(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<Vec<crate::logistics::Stack>> {
        if !self.segments.contains_key(&segment_id) {
            return None;
        }

        // Collect items from cross-segment edges connected to this segment
        let mut lost_items = Vec::new();
        let mut edges_to_remove = Vec::new();

        for (idx, edge) in self.dependency_graph.edges().enumerate() {
            if edge.from_segment == segment_id || edge.to_segment == segment_id {
                edges_to_remove.push(CrossSegmentEdgeId(idx));
            }
        }

        // Remove edges and collect transit items (in reverse order to preserve indices)
        for edge_id in edges_to_remove.into_iter().rev() {
            if let Some(edge) = self.dependency_graph.edge_mut(edge_id) {
                lost_items.extend(edge.drain_items());
            }
            self.dependency_graph.remove_edge(edge_id);
        }

        // Unregister power consumers and report generators offline
        {
            let segment_arc = self.segments.get(&segment_id).unwrap();
            let segment = segment_arc.lock().unwrap();
            for i in 0..segment.factory_arrays().len() {
                let factory_id = FactoryId::new(i as u32, 0);
                if let Some(config) = segment.factory_arrays().config(factory_id) {
                    // Unregister power consumer
                    if config.energy_per_tick > 0
                        && let Some(network_id) = config.network_id
                        && let Some(network_arc) = self.power_networks.get(&network_id)
                    {
                        network_arc
                            .write()
                            .unwrap()
                            .unregister_consumer(config.energy_per_tick);
                    }
                    // Report power generator offline
                    if let Some(power_output) = config.power_output_per_tick
                        && let Some(network_id) = config.network_id
                        && segment.factory_arrays().is_online(factory_id)
                        && let Some(network_arc) = self.power_networks.get(&network_id)
                    {
                        network_arc
                            .read()
                            .unwrap()
                            .report_capacity_offline(power_output);
                    }
                }
            }
        }

        // Remove the segment from HashMap
        self.segments.remove(&segment_id);

        // Invalidate dependency graph (will be recomputed on next access)
        self.dependency_graph.invalidate();

        Some(lost_items)
    }

    /// Returns the number of execution waves.
    ///
    /// Segments in the same wave can run in parallel. Call after adding all
    /// segments and connections to get the final wave count.
    pub fn wave_count(&mut self) -> usize {
        let segment_ids: HashSet<SegmentId> = self.segments.keys().copied().collect();
        self.dependency_graph.ensure_computed(&segment_ids);
        self.dependency_graph.wave_count()
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /// Run the world for a single tick.
    ///
    /// Runs one tick of simulation.
    ///
    /// Execution order:
    /// 1. Power: Generate and distribute power to segments
    /// 2. Parallel phases (sequential for now, parallel-ready):
    ///    - Segments: drain incoming, run components, generate requests
    ///    - Drone Networks: process pending requests, advance flights
    /// 3. Sync barrier: swap outgoing -> pending queues
    ///
    /// Returns the woken entities for each segment, for client cache synchronization.
    pub fn run(&mut self) -> HashMap<SegmentId, WokenEntities> {
        let _tick_span = info_span!("world_tick", tick = self.current_tick).entered();

        // =====================================================================
        // PHASE 1: Power Generation & Satisfaction Calculation
        // =====================================================================
        {
            let _span = info_span!("power_phase").entered();
            self.update_power_networks();

            // Broadcast wake events for networks where power just became available (0 → >0)
            // Collect network IDs first to avoid borrow conflict
            let networks_to_wake: Vec<_> = self
                .power_networks
                .iter()
                .filter(|(_, n)| n.read().unwrap().satisfaction_just_became_available())
                .map(|(&id, _)| id)
                .collect();

            for network_id in networks_to_wake {
                self.broadcast_power_wake(network_id);
            }
        }

        // =====================================================================
        // PHASE 2: Segment + Drone Network Execution
        //
        // Parallel mode (current): Drone networks run first, then segments.
        //   - Drone networks process serially within a single job
        //   - Segments run in wave order (parallel within waves, serial across waves)
        //   - Station slots are NOT in segment execution_order; drone IPC uses queues
        //
        // =====================================================================
        let results = Arc::new(Mutex::new(HashMap::new()));
        let outputs = self.run_phase2_parallel(&results);

        // =====================================================================
        // PHASE 3: Sync Barrier
        // =====================================================================
        self.sync_drone_queues(outputs);

        self.current_tick = self.current_tick.wrapping_add(1);

        let _span = trace_span!("woken_results_extract").entered();
        Arc::try_unwrap(results)
            .expect("results should have single owner")
            .into_inner()
            .unwrap()
    }

    // collect_pending_from_segments, run_drone_networks_with_pending are in drone_coord.rs

    /// Runs Phase 2 with drone networks first, then segments.
    ///
    /// Execution model:
    /// - **Drone network phase**: Runs as a single pool job and completes before
    ///   segments (execute_batch waits for completion). Individual networks process
    ///   serially within that job.
    /// - **Segment phase**: Runs in wave order. Segments within a wave execute in
    ///   parallel via pool.execute_batch. Cross-segment edges create wave barriers.
    ///
    /// Station slots are NOT part of segment execution_order. Drone logistics are
    /// handled separately: segments drain incoming queues before running, and
    /// generate outgoing requests after running. The actual flight processing
    /// happens in the drone network phase.
    ///
    /// Woken entities from segment execution are collected into `results`.
    fn run_phase2_parallel(
        &mut self,
        results: &Arc<Mutex<HashMap<SegmentId, WokenEntities>>>,
    ) -> NetworkOutputs {
        let _span = info_span!("phase2_parallel").entered();

        // Pre-extract pending messages before parallel execution
        let collected = self.collect_pending_from_segments();

        // Collect data needed for segment execution
        // Build a Vec indexed by network ID (sparse IDs filled with defaults)
        let max_network_id = self.power_networks.keys().map(|id| id.0).max().unwrap_or(0);
        let mut satisfactions: Vec<u64> = vec![crate::power::POWER_SCALE; max_network_id + 1];
        for (&id, network) in &self.power_networks {
            satisfactions[id.0] = network.read().unwrap().satisfaction();
        }

        // Collect cumulative power delivered for exact power accounting
        let current_tick = self.current_tick;
        let mut power_delivered: Vec<u64> = vec![0; max_network_id + 1];
        for (&id, network) in &self.power_networks {
            power_delivered[id.0] = network.write().unwrap().power_delivered(current_tick);
        }

        // Clone Arcs for parallel access - collect in ID order for deterministic iteration
        let mut drone_network_entries: Vec<_> = self.drone_networks.iter().collect();
        drone_network_entries.sort_by_key(|(id, _)| id.0);
        let drone_networks: Vec<_> = drone_network_entries
            .into_iter()
            .map(|(_, arc)| arc.clone())
            .collect();

        // Run drone networks in parallel with segments using thread pool
        // We submit drone network work as a single batch job
        let drone_result = Arc::new(Mutex::new(None::<NetworkOutputs>));
        let drone_result_clone = Arc::clone(&drone_result);

        // Start drone network processing
        let drone_network_span = info_span!("drone_networks_phase").entered();
        self.pool.execute_batch(std::iter::once(move || {
            let result =
                Self::run_drone_networks_with_pending(&drone_networks, collected, current_tick);
            *drone_result_clone.lock().unwrap() = Some(result);
        }));
        drone_network_span.exit();

        // Run segment phase (this uses the pool internally for wave parallelism)
        self.run_segments_phase_parallel(&satisfactions, &power_delivered, results);

        // Return the drone network results
        Arc::try_unwrap(drone_result)
            .ok()
            .expect("drone result should be available")
            .into_inner()
            .unwrap()
            .expect("drone result should be set")
    }

    /// Runs the segment phase with parallel wave execution.
    ///
    /// Results are collected into `results` for each segment that runs.
    fn run_segments_phase_parallel(
        &mut self,
        satisfactions: &[u64],
        power_delivered: &[u64],
        results: &Arc<Mutex<HashMap<SegmentId, WokenEntities>>>,
    ) {
        let _span = tracing::info_span!("segments_phase_parallel").entered();

        // 1. Drain incoming messages from drone networks
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().unwrap();
            segment.drain_incoming_dispatches();
            segment.drain_incoming_pickups();
            segment.drain_incoming_cargo();
            segment.drain_drone_returns();
        }

        // 2. Run segments in wave order
        let segment_ids: HashSet<SegmentId> = self.segments.keys().copied().collect();
        self.dependency_graph.ensure_computed(&segment_ids);
        let waves: Vec<Vec<SegmentId>> = self.dependency_graph.waves().to_vec();

        for wave in waves {
            // Transfer items from previous waves
            self.transfer_cross_segment_items(&wave);

            // Run segments in wave using parallel execution
            if self.is_parallel() && wave.len() > 1 {
                self.run_wave_with_pool(&wave, satisfactions, power_delivered, results);
            } else {
                // Lock all networks for read access during segment execution
                let network_guards: Vec<_> = self
                    .power_networks
                    .values()
                    .map(|n| n.read().unwrap())
                    .collect();
                let network_refs: Vec<&PowerNetwork> =
                    network_guards.iter().map(|g| &**g).collect();

                for seg_id in &wave {
                    if let Some(segment_arc) = self.segments.get(seg_id) {
                        let mut segment = segment_arc.lock().unwrap();
                        let woken = Self::prepare_and_run_segment(
                            &mut segment,
                            satisfactions,
                            power_delivered,
                            &network_refs,
                        );
                        let _span = trace_span!("woken_results_insert", segment_id = seg_id.idx())
                            .entered();
                        results.lock().unwrap().insert(*seg_id, woken);
                    }
                }
            }

            // Collect outputs from this wave
            self.collect_cross_segment_outputs(&wave);
        }

        // 3. Generate outgoing messages
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().unwrap();
            segment.generate_demand_requests();
            segment.maybe_broadcast_capacity_updates();
        }
    }

    /// Runs a wave of segments in parallel using the thread pool.
    ///
    /// Each job takes read locks on all power networks for atomic fuel capacity
    /// updates. Since these are read locks, multiple segments can access the
    /// same network concurrently for atomic operations.
    ///
    /// Results are collected into `results` for each segment that runs.
    fn run_wave_with_pool(
        &self,
        wave: &[SegmentId],
        satisfactions: &[u64],
        power_delivered: &[u64],
        results: &Arc<Mutex<HashMap<SegmentId, WokenEntities>>>,
    ) {
        // Use Arc<[u64]> for O(1) cloning instead of O(n) Vec clones per job
        let satisfactions: Arc<[u64]> = satisfactions.into();
        let power_delivered: Arc<[u64]> = power_delivered.into();
        // Collect network Arcs for parallel access
        let networks: Vec<_> = self.power_networks.values().cloned().collect();

        let jobs: Vec<_> = wave
            .iter()
            .filter_map(|seg_id| self.segments.get(seg_id).map(|arc| (*seg_id, arc.clone())))
            .map(|(seg_id, segment_arc)| {
                let satisfactions = Arc::clone(&satisfactions);
                let power_delivered = Arc::clone(&power_delivered);
                let networks = networks.clone();
                let results = Arc::clone(results);
                move || {
                    // Each job takes read locks on all networks
                    let network_guards: Vec<_> =
                        networks.iter().map(|n| n.read().unwrap()).collect();
                    let network_refs: Vec<&PowerNetwork> =
                        network_guards.iter().map(|g| &**g).collect();

                    let mut segment = segment_arc.lock().unwrap();
                    let woken = Self::prepare_and_run_segment(
                        &mut segment,
                        &satisfactions,
                        &power_delivered,
                        &network_refs,
                    );
                    let _span =
                        trace_span!("woken_results_insert", segment_id = seg_id.idx()).entered();
                    results.lock().unwrap().insert(seg_id, woken);
                }
            })
            .collect();

        self.pool.execute_batch(jobs);
    }

    // sync_drone_queues is in drone_coord.rs

    /// Prepares and runs a single segment.
    ///
    /// Sets network satisfactions, fills station power buffers, emits wake events,
    /// and runs the segment's execution step.
    ///
    /// The `networks` slice contains shared references to power networks for
    /// atomic fuel capacity updates during factory execution.
    pub fn prepare_and_run_segment(
        segment: &mut Segment,
        satisfactions: &[u64],
        power_delivered: &[u64],
        networks: &[&PowerNetwork],
    ) -> WokenEntities {
        segment.set_network_satisfactions(satisfactions);
        segment.set_network_power_delivered(power_delivered);

        let woken = segment
            .power_buffers_mut()
            .fill_station_buffers(satisfactions);
        for consumer in woken {
            let crate::power::PowerConsumerType::Station(station_id) = consumer;
            segment.wake_station(station_id);
        }

        segment.run(networks)
    }

    // transfer_cross_segment_items and collect_cross_segment_outputs are in cross_segment.rs

    // -------------------------------------------------------------------------
    // Power Network Updates
    // -------------------------------------------------------------------------

    /// Updates all power networks for the current tick, optionally in parallel.
    ///
    /// When the thread pool is enabled and there are 2+ networks,
    /// uses the thread pool to parallelize updates across networks.
    fn update_power_networks(&self) {
        if self.power_networks.is_empty() {
            return;
        }

        let current_tick = self.current_tick;
        if self.is_parallel() && self.power_networks.len() >= 2 {
            self.update_power_networks_parallel(current_tick);
        } else {
            for network_arc in self.power_networks.values() {
                network_arc.write().unwrap().update(current_tick);
            }
        }
    }

    /// Parallel power network update using the thread pool.
    ///
    /// Each network is assigned to a worker thread via the pool.
    fn update_power_networks_parallel(&self, current_tick: Ticks) {
        let jobs: Vec<_> = self
            .power_networks
            .values()
            .map(|network_arc| {
                let network_arc = Arc::clone(network_arc);
                move || {
                    network_arc.write().unwrap().update(current_tick);
                }
            })
            .collect();

        self.pool.execute_batch(jobs);
    }
}

impl Default for World {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::station::StationConfig;
    use crate::execution::BufferedNodeId;
    use crate::logistics::{ConnectionBufferArrays, RouterArrays};
    use crate::power::PowerNetwork;
    use crate::production::FactoryArrays;
    use crate::production::factory::FactoryConfig;
    use crate::utils::{factories_only_segment, powered_source_factory, source_factory};
    use factory_types::{Coordinates, FactoryId, ItemBatch};

    #[test]
    fn world_runs_segment_without_power() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        source_factory(&mut factory_arrays, 1, 2, 1);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment).unwrap();
        // With atomic emit+start, a 1-tick cycle needs 2 ticks:
        // Tick 0: Start cycle, remaining = 1
        // Tick 1: Complete cycle, emit output
        world.run();
        world.run();

        // Check connection buffer for factory output
        let segment_lock = world.segment(segment_id).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        let output_buffer = segment
            .connection_buffers()
            .get(output_buffer_id)
            .unwrap()
            .as_output_item()
            .unwrap();
        assert_eq!(output_buffer.buffered_item_count(), 2);
    }

    #[test]
    fn world_runs_segment_with_power() {
        let mut world = World::new();

        // Create power network with enough power
        let mut network = PowerNetwork::new();
        network.add_constant_generator(200); // 200 J per tick
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment).unwrap();

        // With atomic emit+start, a 1-tick cycle needs 2 ticks:
        // Tick 0: Generate power, start cycle, remaining = 1
        // Tick 1: Complete cycle, emit output
        world.run();
        world.run();

        // Factory should have produced output (satisfaction = 100%)
        // Check connection buffer for factory output
        {
            let segment_lock = world.segment(segment_id).unwrap();
            let segment = segment_lock.lock().unwrap();
            let fid = FactoryId::new(0, 0);
            let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
            let output_buffer = segment
                .connection_buffers()
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(output_buffer.buffered_item_count(), 2);
        }

        // Verify network satisfaction is 100% (production >= consumption)
        assert_eq!(
            world.power_satisfaction(power_network_id),
            crate::power::POWER_SCALE
        );
    }

    #[test]
    fn factory_stalls_without_power() {
        let mut world = World::new();

        // Create power network with NO generators
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment).unwrap();

        // Run for 1 tick - no power, factory should stall
        world.run();

        // Factory should NOT have produced output (stalled due to no power)
        // Check connection buffer for factory output
        {
            let segment_lock = world.segment(segment_id).unwrap();
            let segment = segment_lock.lock().unwrap();
            let fid = FactoryId::new(0, 0);
            let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
            let output_buffer = segment
                .connection_buffers()
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(output_buffer.buffered_item_count(), 0);
        }
    }

    #[test]
    fn factory_wakes_when_power_becomes_available() {
        let mut world = World::new();

        // Create power network with NO generators initially
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        let mut buffers = ConnectionBufferArrays::new();

        // Allocate buffer for factory output
        let output_buffer_id = buffers.allocate_output_item(10, 1, None);

        factory_arrays.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                energy_per_tick: 100,
                power_node_id: None,
                network_id: Some(power_network_id),
                power_output_per_tick: None,
            },
            1,
        );

        // Set output buffer ID on factory
        let fid = FactoryId::new(0, 0);
        factory_arrays.set_output_buffer_ids(fid, vec![output_buffer_id]);

        let segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            buffers,
            vec![],
        );

        let segment_id = world.add_segment(segment).unwrap();

        // Run for 1 tick - no power, factory should stall (satisfaction = 0)
        world.run();

        // Helper to get output buffer item count
        let get_output_count = |world: &World| -> u16 {
            let seg = world.segment(segment_id).unwrap();
            let guard = seg.lock().unwrap();
            let buffer_ids = guard.factory_arrays().output_buffer_ids(fid);
            if let Some(&buf_id) = buffer_ids.first() {
                guard
                    .connection_buffers()
                    .get(buf_id)
                    .and_then(|b| b.as_output_item())
                    .map(|o| o.buffered_item_count())
                    .unwrap_or(0)
            } else {
                0
            }
        };

        // Factory should NOT have produced (no power)
        assert_eq!(get_output_count(&world), 0);

        // Factory should be sleeping (no scheduled wake, waiting for power)
        assert!(
            world
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .factory_arrays()
                .wake_at_tick(fid)
                == TICK_NEVER,
            "Factory should be sleeping when starved of power"
        );

        // Verify network satisfaction is 0% (no production)
        assert_eq!(
            world.power_satisfaction(power_network_id),
            0,
            "Network should have 0% satisfaction with no generators"
        );

        // Now add a generator to the power network
        world
            .power_network(power_network_id)
            .unwrap()
            .write()
            .unwrap()
            .add_constant_generator(200);

        // With atomic emit+start, a 1-tick cycle needs 2 ticks after power arrives:
        // Tick 2: Power available, factory wakes, starts cycle, remaining = 1
        // Tick 3: Complete cycle, emit output
        world.run();
        world.run();

        // Factory should have produced output (power arrived, factory woke)
        assert_eq!(
            get_output_count(&world),
            2,
            "Factory should produce after power becomes available"
        );

        // Verify network satisfaction is now 100%
        assert_eq!(
            world.power_satisfaction(power_network_id),
            crate::power::POWER_SCALE,
            "Network should have 100% satisfaction with generator"
        );
    }

    #[test]
    fn drone_logistics_end_to_end() {
        use crate::drone::station::StationSlotConfig;
        use crate::logistics::RouterArrays;
        use crate::production::FactoryArrays;
        use crate::world::segment::Segment;
        use factory_types::{DroneNetworkId, SegmentId, StationSlotId};

        let mut world = World::new();

        // Create power network for drone energy
        let mut power_network = PowerNetwork::new();
        power_network.add_constant_generator(1000);
        let power_network_id = world.add_power_network(power_network);

        // Create drone network
        let _drone_network_id = world.add_drone_network();

        // Create segment with ID 0
        let segment = Segment::with_id(
            SegmentId::new(0, 0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_id = world.add_segment(segment).unwrap();

        // Create supplier station at origin with items (using segment-local API)
        let supplier_config = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let supplier_global_id = world
            .segments
            .get(&segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .add_station(
                supplier_config,
                Coordinates::new(0.0, 0.0),
                DroneNetworkId(0),
                Some(power_network_id),
            );

        // Add items to supplier
        world
            .segments
            .get(&segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state_mut()
            .station_arrays_mut()
            .add_items(supplier_global_id.local_id, StationSlotId(0), 50);

        // Create demander station at (30, 40) - distance 50
        let demander_config = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let demander_global_id = world
            .segments
            .get(&segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .add_station(
                demander_config,
                Coordinates::new(30.0, 40.0),
                DroneNetworkId(0),
                Some(power_network_id),
            );

        // Initial state: demander has no items
        assert_eq!(
            world
                .segments
                .get(&segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .drone_state()
                .station_arrays()
                .slot_states()
                .item_count(demander_global_id.local_id.0 as usize, 0)
                .unwrap(),
            0
        );

        // Run world for several ticks to allow:
        // - Power distribution to stations
        // - Capacity broadcast (every 10 ticks)
        // - Trip scheduling (demander pulls from supplier via network)
        // - Flight there and back
        for _ in 0..30 {
            world.run();
        }

        // Demander should have received items
        let demander_items = world
            .segments
            .get(&segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state()
            .station_arrays()
            .slot_states()
            .item_count(demander_global_id.local_id.0 as usize, 0)
            .unwrap();
        assert!(
            demander_items > 0,
            "Demander should have received items via drone, but has {}",
            demander_items
        );

        // Supplier should have fewer items
        let supplier_items = world
            .segments
            .get(&segment_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state()
            .station_arrays()
            .slot_states()
            .item_count(supplier_global_id.local_id.0 as usize, 0)
            .unwrap();
        assert!(
            supplier_items < 50,
            "Supplier should have fewer items after shipping, but has {}",
            supplier_items
        );
    }

    #[test]
    fn segment_local_capacity_broadcasting() {
        use crate::drone::station::{StationConfig, StationSlotConfig};
        use crate::logistics::RouterArrays;
        use crate::production::FactoryArrays;
        use crate::world::segment::Segment;
        use factory_types::{DroneNetworkId, SegmentId};

        let mut world = World::new();

        // Create power network
        let mut power_network = PowerNetwork::new();
        power_network.add_constant_generator(1000);
        let power_network_id = world.add_power_network(power_network);

        // Create drone network
        let _drone_network_id = world.add_drone_network();

        // Create two segments (simulating parallel segments)
        let segment_0 = Segment::with_id(
            SegmentId::new(0, 0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        let segment_1 = Segment::with_id(
            SegmentId::new(1, 0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Add a supplier station to segment 0 using segment-local API
        let item_type = 42;
        let supplier_config =
            StationConfig::new(vec![StationSlotConfig::supply(item_type, 100, false)])
                .with_drones(2)
                .with_energy_buffer_capacity(1000);

        // Get mutable segment and add station
        let segments = &mut world.segments;
        let supplier_global_id = segments
            .get(&segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .add_station(
                supplier_config,
                Coordinates::new(10.0, 20.0),
                DroneNetworkId(0),
                Some(power_network_id),
            );

        // Add some items to the supplier slot
        segments
            .get(&segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state_mut()
            .station_arrays_mut()
            .add_items(
                supplier_global_id.local_id,
                factory_types::StationSlotId(0),
                50,
            );

        // Verify initial state: segment 1's cache should be empty
        assert!(
            segments
                .get(&segment_1_id)
                .unwrap()
                .lock()
                .unwrap()
                .drone_state()
                .drone_queues()
                .supplier_cache()
                .is_empty(),
            "Segment 1 cache should be empty initially"
        );

        // Run world for enough ticks to trigger capacity broadcast
        // (broadcast happens every CAPACITY_BROADCAST_INTERVAL ticks)
        for _ in 0..15 {
            world.run();
        }

        // Now segment 1's cache should have the supplier's capacity
        let segment_1_guard = world.segments.get(&segment_1_id).unwrap().lock().unwrap();
        let cache = segment_1_guard
            .drone_state()
            .drone_queues()
            .supplier_cache();

        // Try to find the supplier in segment 1's cache
        let demander_coords = Coordinates::new(50.0, 50.0);
        let found = cache.find_supplier(item_type, 1, demander_coords);

        assert!(
            found.is_some(),
            "Segment 1's cache should contain supplier from segment 0"
        );

        let (found_station, found_slot, capacity) = found.unwrap();
        assert_eq!(
            found_station.segment_id,
            SegmentId::new(0, 0),
            "Supplier should be from segment 0"
        );
        assert_eq!(
            found_station.local_id, supplier_global_id.local_id,
            "Should find the correct supplier"
        );
        assert_eq!(found_slot, factory_types::StationSlotId(0));
        assert_eq!(
            capacity.available, 50,
            "Cached capacity should match supplier items"
        );
    }

    #[test]
    fn cross_segment_item_transfer() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        let mut world = World::new();

        // Segment 0: Factory that produces item type 1
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        // Allocate connection buffers for factory
        let output_buffer_id = buffers_0.allocate_output_item(10, 1, None);

        let fid = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid, vec![output_buffer_id]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage to receive items
        let storage = Storage::new(100, u16::MAX);
        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect factory output (segment 0) to storage input (segment 1)
        let _edge_id = world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0, // output index 0
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0, // input index 0
            )
            .unwrap();

        // Verify wave computation: segment 1 depends on segment 0
        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // With atomic emit+start, a 1-tick cycle needs 2 ticks:
        // Tick 0: Factory starts, remaining = 1
        // Tick 1: Factory emits 5 items, 1 is delivered to storage (wave 0 runs before wave 1)
        world.run();
        world.run();

        // Factory output should have 4 items buffered (5 produced, 1 transferred)
        {
            let segment_lock = world.segment(segment_0_id).unwrap();
            let segment = segment_lock.lock().unwrap();
            let fid = FactoryId::new(0, 0);
            let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
            let output_buffer = segment
                .connection_buffers()
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(
                output_buffer.buffered_item_count(),
                4,
                "Factory output should have 4 items (5 produced, 1 transferred)"
            );
        }

        // Storage should have 1 item (cross-segment transfer via wave ordering)
        assert_eq!(
            world
                .segment(segment_1_id)
                .unwrap()
                .lock()
                .unwrap()
                .storages()[0]
                .total_item_count(),
            1,
            "Storage should have received 1 item via cross-segment transfer"
        );

        // Run more ticks to transfer remaining items
        for _ in 0..4 {
            world.run();
        }

        // After 5 ticks total: factory produces 5 items per tick = 25 items produced
        // Each tick transfers 1 item = 5 items transferred
        assert_eq!(
            world
                .segment(segment_1_id)
                .unwrap()
                .lock()
                .unwrap()
                .storages()[0]
                .total_item_count(),
            5,
            "Storage should have received 5 items after 5 ticks"
        );
    }

    #[test]
    fn independent_segments_run_in_same_wave() {
        let mut world = World::new();

        // Create two independent segments with factories
        let mut factory_arrays_0 = FactoryArrays::new();
        factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );

        let mut factory_arrays_1 = FactoryArrays::new();
        factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 2,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );

        world.add_segment(segment_0).unwrap();
        world.add_segment(segment_1).unwrap();

        // No cross-segment connections, should be one wave
        assert_eq!(
            world.wave_count(),
            1,
            "Independent segments should be in same wave"
        );
    }

    #[test]
    fn mutate_segment_adds_factory() {
        use crate::world::mutation::FactorySpec;

        let mut world = World::new();

        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_id = world.add_segment(segment).unwrap();

        // Initially empty
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .factory_arrays()
                .len(),
            0
        );

        // Add a factory via mutation API (source factory: no inputs, produces item_type 1, quantity 2)
        let result = world.mutate_segment(segment_id, |mutation| {
            mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                1,
                1,
                1,
            ));
        });

        assert!(result.is_some());
        assert!(result.unwrap().is_ok());

        // Now has one factory
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .factory_arrays()
                .len(),
            1
        );
    }

    #[test]
    fn mutate_segment_invalid_id_returns_none() {
        let mut world = World::new();

        // Try to mutate a non-existent segment
        let result = world.mutate_segment(SegmentId::new(999, 0), |_mutation| {});

        assert!(result.is_none());
    }

    #[test]
    fn remove_segment_removes_from_world() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        source_factory(&mut factory_arrays, 1, 2, 1);

        let segment = factories_only_segment(factory_arrays);
        let segment_id = world.add_segment(segment).unwrap();

        // Verify factory exists
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .lock()
                .unwrap()
                .factory_arrays()
                .len(),
            1
        );

        // Remove segment
        let lost_items = world.remove_segment(segment_id);
        assert!(lost_items.is_some());

        // Segment should no longer exist
        assert!(world.segment(segment_id).is_none());
        assert!(!world.has_segment(segment_id));
    }

    #[test]
    fn remove_segment_invalid_id_returns_none() {
        let mut world = World::new();

        let result = world.remove_segment(SegmentId::new(999, 0));
        assert!(result.is_none());
    }

    #[test]
    fn remove_segment_removes_cross_segment_edges() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        let mut world = World::new();

        // Segment 0: Factory that produces items
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();
        let output_buf = buffers_0.allocate_output_item(10, 1, None);
        let fid = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid, vec![output_buf]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage to receive items
        let storage = Storage::new(100, u16::MAX);
        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect factory output (segment 0) to storage input (segment 1)
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Verify edge exists
        assert_eq!(world.cross_segment_edge_count(), 1);
        assert_eq!(world.wave_count(), 2);

        // Remove segment 0
        world.remove_segment(segment_0_id);

        // Edge should be removed
        assert_eq!(world.cross_segment_edge_count(), 0);

        // Only one wave now (only segment 1 remains with content)
        assert_eq!(world.wave_count(), 1);
    }

    #[test]
    fn remove_segment_unregisters_power_consumers() {
        let mut world = World::new();

        // Create power network
        let mut network = PowerNetwork::new();
        network.add_constant_generator(200);
        let power_network_id = world.add_power_network(network);

        // Create segment with powered factory
        let mut factory_arrays = FactoryArrays::new();
        powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

        let segment = factories_only_segment(factory_arrays);
        let segment_id = world.add_segment(segment).unwrap();

        // With atomic emit+start, a 1-tick cycle needs 2 ticks:
        // Tick 0: Start cycle, remaining = 1
        // Tick 1: Complete cycle, emit output
        world.run();
        world.run();

        // Factory should have produced (power available)
        // Check connection buffer for factory output
        {
            let segment_lock = world.segment(segment_id).unwrap();
            let segment = segment_lock.lock().unwrap();
            let fid = FactoryId::new(0, 0);
            let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
            let output_buffer = segment
                .connection_buffers()
                .get(output_buffer_id)
                .unwrap()
                .as_output_item()
                .unwrap();
            assert_eq!(output_buffer.buffered_item_count(), 2);
        }

        // Remove segment
        world.remove_segment(segment_id);

        // World should still run without crashing
        world.run();
    }

    #[test]
    fn cross_segment_factory_to_factory() {
        // Segment 0: Source factory producing item type 1
        // Segment 1: Processor factory consuming type 1, producing type 2
        let mut world = World::new();

        // Segment 0: Source factory
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_id = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Processor factory (consumes type 1, produces type 2)
        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        let input_buffer_id = buffers_1.allocate_input_item(10, None);
        let output_buffer_id_1 = buffers_1.allocate_output_item(10, 1, None);
        let fid_processor = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_id]);
        factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_id_1]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect source factory output to processor factory input
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Verify wave computation
        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Run: source produces, then processor consumes and produces
        // Tick 0: Source starts cycle
        // Tick 1: Source emits 5 items, 1 transferred to processor input
        // Tick 2: Processor starts with input, source continues
        // Tick 3: Processor emits, source emits again
        for _ in 0..4 {
            world.run();
        }

        // Check processor output
        let segment_lock = world.segment(segment_1_id).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        let output_buffer = segment
            .connection_buffers()
            .get(output_buffer_id)
            .unwrap()
            .as_output_item()
            .unwrap();

        // Processor should have produced at least some type 2 items
        assert!(
            output_buffer.buffered_item_count() > 0,
            "Processor should have produced output"
        );
    }

    #[test]
    fn cross_segment_storage_to_factory() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Segment 0: Storage pre-filled with items
        // Segment 1: Sink factory consuming items
        let mut world = World::new();

        // Segment 0: Storage with items
        let mut storage = Storage::new(100, u16::MAX);
        // Pre-fill storage with 10 items of type 1
        storage.push(1, 10);

        let segment_0 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Sink factory that consumes type 1
        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        let input_buffer_id = buffers_1.allocate_input_item(10, None);
        let fid_sink = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_products: vec![],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_sink, vec![input_buffer_id]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect storage output to sink factory input
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Verify wave computation
        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Initial storage count
        let initial_count = world
            .segment(segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert_eq!(initial_count, 10, "Storage should start with 10 items");

        // Run several ticks - items should flow from storage to factory
        for _ in 0..5 {
            world.run();
        }

        // Storage should have fewer items
        let final_count = world
            .segment(segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert!(
            final_count < initial_count,
            "Storage should have transferred items to factory"
        );
    }

    #[test]
    fn cross_segment_storage_to_storage() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Segment 0: Storage pre-filled with items
        // Segment 1: Empty storage receiving items
        let mut world = World::new();

        // Segment 0: Source storage with items
        let mut source_storage = Storage::new(100, u16::MAX);
        source_storage.push(1, 20);

        let segment_0 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![source_storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Destination storage (empty)
        let dest_storage = Storage::new(100, u16::MAX);

        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![dest_storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect storage to storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Verify wave computation
        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Initial state
        assert_eq!(
            world
                .segment(segment_0_id)
                .unwrap()
                .lock()
                .unwrap()
                .storages()[0]
                .total_item_count(),
            20
        );
        assert_eq!(
            world
                .segment(segment_1_id)
                .unwrap()
                .lock()
                .unwrap()
                .storages()[0]
                .total_item_count(),
            0
        );

        // Run several ticks
        for _ in 0..10 {
            world.run();
        }

        // Destination should have received items
        let dest_count = world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert!(dest_count > 0, "Destination storage should have items");
    }

    #[test]
    fn cross_segment_multi_input_factory() {
        // Segment 0: Source factory producing type 1
        // Segment 1: Local source factory producing type 2 + dual-input processor
        let mut world = World::new();

        // Segment 0: Source factory for type 1
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_id = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Local source (type 2) + dual-input processor (needs types 1 AND 2)
        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        // Local source factory for type 2
        let local_output_buffer = buffers_1.allocate_output_item(10, 1, None);
        let fid_local_source = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_output_buffer_ids(fid_local_source, vec![local_output_buffer]);

        // Dual-input processor: needs type 1 (from cross-segment) and type 2 (local)
        let input_buffer_0 = buffers_1.allocate_input_item(10, None); // For type 1 (cross-segment)
        let input_buffer_1 = buffers_1.allocate_input_item(10, None); // For type 2 (local)
        let processor_output = buffers_1.allocate_output_item(10, 1, None);
        let fid_processor = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 1,
                    },
                ],
                output_products: vec![ItemBatch {
                    item_type: 3,
                    quantity: 1,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_0, input_buffer_1]);
        factory_arrays_1.set_output_buffer_ids(fid_processor, vec![processor_output]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect cross-segment: source (seg 0) output -> processor (seg 1) input 0
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(1, 0)), // Processor is factory 1 in segment 1
                0,                                             // input index 0 (for type 1)
            )
            .unwrap();

        // Note: Local source to processor would need internal belt connection,
        // but for simplicity we'll manually put items in input buffer 1

        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Run enough ticks for items to flow
        for _ in 0..6 {
            world.run();
        }

        // Check that the processor received cross-segment input
        let segment_lock = world.segment(segment_1_id).unwrap();
        let segment = segment_lock.lock().unwrap();
        let processor_fid = FactoryId::new(1, 0);
        let input_buffer_id = segment.factory_arrays().input_buffer_ids(processor_fid)[0];
        let input_buffer = segment
            .connection_buffers()
            .get(input_buffer_id)
            .unwrap()
            .as_input_item()
            .unwrap();

        // Processor should have received type 1 items from cross-segment
        assert!(
            input_buffer.buffered_item_count() > 0,
            "Processor should have received cross-segment input"
        );
    }

    #[test]
    fn cross_segment_diamond_dependency() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Diamond pattern:
        // Segment 0 (source) -> Segment 1, Segment 2 -> Segment 3 (sink)
        let mut world = World::new();

        // Segment 0: Source factory with 2 outputs
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_0 = buffers_0.allocate_output_item(10, 1, None);
        let output_buffer_1 = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 5,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 5,
                    },
                ],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0, output_buffer_1]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage receiving type 1
        let storage_1 = Storage::new(100, u16::MAX);
        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage_1],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Segment 2: Storage receiving type 2
        let storage_2 = Storage::new(100, u16::MAX);
        let segment_2 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage_2],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_2_id = world.add_segment(segment_2).unwrap();

        // Segment 3: Sink storage receiving from both segment 1 and 2
        let storage_3 = Storage::new(100, u16::MAX);
        let segment_3 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage_3],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_3_id = world.add_segment(segment_3).unwrap();

        // Connect: seg 0 output 0 -> seg 1 storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: seg 0 output 1 -> seg 2 storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                1,
                segment_2_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: seg 1 storage -> seg 3 storage
        world
            .connect_segments(
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_3_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: seg 2 storage -> seg 3 storage
        world
            .connect_segments(
                segment_2_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_3_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                1,
            )
            .unwrap();

        // Verify wave computation: 3 waves (0 -> 1,2 -> 3)
        assert_eq!(world.wave_count(), 3, "Diamond should have 3 waves");

        // Run enough ticks
        for _ in 0..10 {
            world.run();
        }

        // Segment 3 should have items from both paths
        let final_count = world
            .segment(segment_3_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert!(final_count > 0, "Sink should have items from diamond");
    }

    #[test]
    fn cross_segment_linear_chain() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Linear chain: Segment 0 (source) -> Segment 1 (processor) -> Segment 2 (storage)
        let mut world = World::new();

        // Segment 0: Source factory
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_0 = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Processor factory (type 1 -> type 2)
        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        let input_buffer_1 = buffers_1.allocate_input_item(10, None);
        let output_buffer_1 = buffers_1.allocate_output_item(10, 1, None);
        let fid_processor = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_1]);
        factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_1]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Segment 2: Destination storage
        let storage = Storage::new(100, u16::MAX);
        let segment_2 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_2_id = world.add_segment(segment_2).unwrap();

        // Connect: seg 0 -> seg 1
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: seg 1 -> seg 2
        world
            .connect_segments(
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_2_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Verify: 3 waves for linear chain
        assert_eq!(world.wave_count(), 3, "Linear chain should have 3 waves");

        // Run enough ticks for full propagation
        for _ in 0..10 {
            world.run();
        }

        // Storage should have type 2 items (processed through chain)
        let final_count = world
            .segment(segment_2_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert!(final_count > 0, "Storage should have items from chain");
    }

    #[test]
    fn cross_segment_fanout() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Fanout: Segment 0 (factory with 2 outputs) -> Segment 1, Segment 2
        let mut world = World::new();

        // Segment 0: Source factory with 2 outputs
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_0 = buffers_0.allocate_output_item(10, 1, None);
        let output_buffer_1 = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 3,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 3,
                    },
                ],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0, output_buffer_1]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage receiving output 0 (type 1)
        let storage_1 = Storage::new(100, u16::MAX);
        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage_1],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Segment 2: Storage receiving output 1 (type 2)
        let storage_2 = Storage::new(100, u16::MAX);
        let segment_2 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage_2],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_2_id = world.add_segment(segment_2).unwrap();

        // Connect: seg 0 output 0 -> seg 1 storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: seg 0 output 1 -> seg 2 storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                1,
                segment_2_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        // Both seg 1 and seg 2 depend on seg 0, should be 2 waves
        assert_eq!(world.wave_count(), 2, "Fanout should have 2 waves");

        // Run enough ticks
        for _ in 0..5 {
            world.run();
        }

        // Both storages should have items
        let count_1 = world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        let count_2 = world
            .segment(segment_2_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();

        assert!(count_1 > 0, "Storage 1 should have items from fanout");
        assert!(count_2 > 0, "Storage 2 should have items from fanout");
    }

    #[test]
    fn cross_segment_powered_factory() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Segment 0: Powered source factory
        // Segment 1: Storage receiving items
        let mut world = World::new();

        // Create power network with enough power
        let mut network = PowerNetwork::new();
        network.add_constant_generator(200); // 200 J per tick
        let power_network_id = world.add_power_network(network);

        // Segment 0: Powered source factory
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_id = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 100, // Requires power
                power_node_id: None,
                network_id: Some(power_network_id),
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage to receive items
        let storage = Storage::new(100, u16::MAX);
        let segment_1 = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![storage],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect factory output to storage
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
            )
            .unwrap();

        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Run several ticks - factory should produce with power
        for _ in 0..5 {
            world.run();
        }

        // Storage should have items (factory produced with power)
        let count = world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        assert!(
            count > 0,
            "Storage should have items from powered factory via cross-segment"
        );
    }

    #[test]
    fn cross_segment_wake_propagation() {
        // Segment 0: Source factory (slower cycle)
        // Segment 1: Processor factory that should wake when items arrive
        let mut world = World::new();

        // Segment 0: Source factory with 3-tick cycle
        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let output_buffer_id = buffers_0.allocate_output_item(10, 1, None);
        let fid_source = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            3, // 3-tick cycle
        );
        factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Processor factory waiting for input
        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        let input_buffer_id = buffers_1.allocate_input_item(10, None);
        let output_buffer_id_1 = buffers_1.allocate_output_item(10, 1, None);
        let fid_processor = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_id]);
        factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_id_1]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect source to processor
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Initially processor has no input
        {
            let segment_lock = world.segment(segment_1_id).unwrap();
            let segment = segment_lock.lock().unwrap();
            let fid = FactoryId::new(0, 0);
            let input_buffer_id = segment.factory_arrays().input_buffer_ids(fid)[0];
            let input_buffer = segment
                .connection_buffers()
                .get(input_buffer_id)
                .unwrap()
                .as_input_item()
                .unwrap();
            assert_eq!(input_buffer.buffered_item_count(), 0);
        }

        // Run enough ticks for source to complete cycle and transfer
        // 3-tick cycle + 1 tick for first emit = 4 ticks
        for _ in 0..5 {
            world.run();
        }

        // Processor should have received items and started processing
        let segment_lock = world.segment(segment_1_id).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);

        // Check either input has items OR output has items (meaning processor consumed + produced)
        let input_buffer_id = segment.factory_arrays().input_buffer_ids(fid)[0];
        let input_buffer = segment
            .connection_buffers()
            .get(input_buffer_id)
            .unwrap()
            .as_input_item()
            .unwrap();

        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        let output_buffer = segment
            .connection_buffers()
            .get(output_buffer_id)
            .unwrap()
            .as_output_item()
            .unwrap();

        let has_activity =
            input_buffer.buffered_item_count() > 0 || output_buffer.buffered_item_count() > 0;
        assert!(
            has_activity,
            "Processor should have woken and processed cross-segment input"
        );
    }

    #[test]
    fn cross_segment_bidirectional() {
        use crate::logistics::Storage;
        use factory_types::StorageId;

        // Bidirectional: Items flow in both directions between segments
        // Segment 0: Storage A (has type 1), Sink factory (consumes type 2)
        // Segment 1: Storage B (has type 2), Sink factory (consumes type 1)
        // Edges: Storage A -> Factory in Seg 1, Storage B -> Factory in Seg 0
        let mut world = World::new();

        // Segment 0: Storage with type 1, sink for type 2
        let mut storage_a = Storage::new(100, u16::MAX);
        storage_a.push(1, 10); // 10 items of type 1

        let mut factory_arrays_0 = FactoryArrays::new();
        let mut buffers_0 = ConnectionBufferArrays::new();

        let input_buffer_0 = buffers_0.allocate_input_item(10, None);
        let fid_sink_0 = factory_arrays_0.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                output_products: vec![],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_0.set_input_buffer_ids(fid_sink_0, vec![input_buffer_0]);

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![storage_a],
            buffers_0,
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0).unwrap();

        // Segment 1: Storage with type 2, sink for type 1
        let mut storage_b = Storage::new(100, u16::MAX);
        storage_b.push(2, 10); // 10 items of type 2

        let mut factory_arrays_1 = FactoryArrays::new();
        let mut buffers_1 = ConnectionBufferArrays::new();

        let input_buffer_1 = buffers_1.allocate_input_item(10, None);
        let fid_sink_1 = factory_arrays_1.add_from_config(
            FactoryConfig {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_products: vec![],
                energy_per_tick: 0,
                power_node_id: None,
                network_id: None,
                power_output_per_tick: None,
            },
            1,
        );
        factory_arrays_1.set_input_buffer_ids(fid_sink_1, vec![input_buffer_1]);

        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![storage_b],
            buffers_1,
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1).unwrap();

        // Connect: Storage A (seg 0) -> Sink factory (seg 1)
        world
            .connect_segments(
                segment_0_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_1_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Connect: Storage B (seg 1) -> Sink factory (seg 0)
        world
            .connect_segments(
                segment_1_id,
                BufferedNodeId::Storage(StorageId::new(0, 0)),
                0,
                segment_0_id,
                BufferedNodeId::Factory(FactoryId::new(0, 0)),
                0,
            )
            .unwrap();

        // Bidirectional creates a cycle in the dependency graph
        // With a cycle, wave computation may group both segments together or order them
        // The key test is that items flow correctly in both directions
        let wave_count = world.wave_count();
        assert!(
            wave_count >= 1,
            "Should have at least 1 wave, got {}",
            wave_count
        );

        // Record initial counts
        let initial_a = world
            .segment(segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        let initial_b = world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();

        // Run several ticks
        for _ in 0..10 {
            world.run();
        }

        // Both storages should have fewer items (consumed by opposite sink)
        let final_a = world
            .segment(segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();
        let final_b = world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count();

        assert!(
            final_a < initial_a,
            "Storage A should have items consumed (sent to seg 1)"
        );
        assert!(
            final_b < initial_b,
            "Storage B should have items consumed (sent to seg 0)"
        );
    }

    #[test]
    fn world_power_network_query_methods() {
        let mut world = World::new();

        // Create a power network with generators
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.add_constant_generator(200);
        let network_id = world.add_power_network(network);

        // Test query methods
        assert_eq!(world.production(network_id), Some(300));
        assert_eq!(world.consumption(network_id), Some(0));
        assert_eq!(world.capacity(network_id), Some(300));
        assert_eq!(
            world.power_satisfaction(network_id),
            crate::power::POWER_SCALE
        );
    }

    #[test]
    fn world_add_remove_constant_generator() {
        let mut world = World::new();

        // Create empty power network
        let network = PowerNetwork::new();
        let network_id = world.add_power_network(network);

        assert_eq!(world.production(network_id), Some(0));

        // Add a generator via World method
        world.add_constant_generator(network_id, 500);
        assert_eq!(world.production(network_id), Some(500));

        // Add another
        world.add_constant_generator(network_id, 500);
        assert_eq!(world.production(network_id), Some(1000));

        // Remove one
        assert_eq!(world.remove_constant_generator(network_id, 500), Some(true));
        assert_eq!(world.production(network_id), Some(500));

        // Try to remove non-existent
        assert_eq!(
            world.remove_constant_generator(network_id, 999),
            Some(false)
        );

        // Try on non-existent network
        let fake_network = PowerNetworkId(9999);
        assert_eq!(world.add_constant_generator(fake_network, 100), None);
    }

    #[test]
    fn factory_builder_with_power_node() {
        use crate::utils::builders::FactoryBuilder;

        let node_id = PowerNodeId(42);
        let builder =
            FactoryBuilder::processor(vec![(1, 2)], vec![(2, 1)], 10).with_power_node(50, node_id);

        // Check builder fields
        assert_eq!(builder.power_node_id, Some(node_id));
        assert_eq!(builder.energy_per_tick, 50);

        // Check that to_mutation_spec includes power_node_id
        let spec = builder.to_mutation_spec();
        assert_eq!(spec.power_node_id, Some(node_id));
        assert_eq!(spec.energy_per_tick, 50);
    }
}
