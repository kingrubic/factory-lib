//! World orchestration for multi-segment simulation.
//!
//! Contains the `World` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::DroneNetwork;
use crate::drone::transport::{TransportCostConfig, TransportCostConfigRegistry};
use crate::execution::ThreadPool;
use crate::fluid::{
    FactoryFluidBufferInfo, FluidAttachResult, FluidDetachResult, FluidNetwork, FluidNetworkError,
    FluidNetworkStats,
};
use crate::logistics::{
    MultiStack, ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, Stack,
    StackSizeConfig,
};
use crate::power::{
    EnergyBufferError, EnergyBufferInfo, NetworkStats, PowerAttachResult,
    PowerConnectionMutationResult, PowerDetachResult, PowerDisconnectionMutationResult,
    PowerNetwork, PowerNodeError, PowerNodeGraph,
};
use crate::production::factory::{FactoryBufferInfo, FactoryBufferPort, FactoryStatus};
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{
    Coordinates, DroneNetworkId, Energy, EnergyBufferId, FactoryId, FactoryRef, FluidConsumerId,
    FluidNetworkId, FluidProducerId, FluidRate, FluidType, FluidVolume, ItemType, Power,
    PowerNetworkId, PowerNodeId, PowerRole, PoweredEntityId, RouterRef, SegmentId,
    SlotLimitConfigId, StationRef, StorageRef, Ticks, TransportCostConfigId,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use tracing::{info_span, trace_span};

use super::drone_coord::NetworkOutputs;
use super::segment::{EntitiesToSync, Segment};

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

/// Internal tracking for an energy buffer.
struct EnergyBufferState {
    /// Maximum capacity (Joules).
    capacity: Energy,
    /// Current charge (Joules). `Some` when unattached (buffer owns its charge),
    /// `None` when attached (charge lives in the network's pool).
    charge: Option<Energy>,
    /// Power node this buffer is attached to, if any.
    node: Option<PowerNodeId>,
}

/// Computes a buffer's proportional share of the network pool.
///
/// `charge = pool_level * buffer_capacity / pool_capacity`
/// Uses u128 intermediate to avoid overflow for large capacities.
fn proportional_charge(network: &PowerNetwork, buffer_capacity: Energy) -> Energy {
    let pool_capacity = network.pool_capacity();
    if pool_capacity == 0 {
        return 0;
    }
    ((network.pool_level() as u128 * buffer_capacity as u128) / pool_capacity as u128) as Energy
}

/// Validates factory liveness and resolves a fluid consumer buffer ID for the
/// given input port index.
fn resolve_fluid_consumer(
    segment: &Segment,
    factory_local: FactoryId,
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
    factory_local: FactoryId,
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

/// The world contains all segments, power networks, and drone logistics.
///
/// Execution order per tick:
/// 1. Generate power from all networks
/// 2. Distribute power to segment-local buffers
/// 3. Run all segments (in parallel when thread pool is available)
///
/// Uses HashMap storage for sparse/non-contiguous IDs (supports client-side
/// sync with server-assigned IDs).
pub struct World {
    pub(super) segments: HashMap<SegmentId, Arc<Mutex<Segment>>>,
    /// Cached sorted set of segment IDs (updated on add/remove).
    /// BTreeSet provides deterministic iteration order without per-tick sorting.
    segment_ids_cache: BTreeSet<SegmentId>,
    pub(super) power_networks: HashMap<PowerNetworkId, Arc<RwLock<PowerNetwork>>>,
    pub(super) power_node_graph: PowerNodeGraph,

    // Energy buffers (batteries)
    energy_buffers: HashMap<EnergyBufferId, EnergyBufferState>,
    /// Reverse index: which buffers are attached to each power node.
    /// Kept in sync with `EnergyBufferState.node` on attach/detach.
    node_buffers: HashMap<PowerNodeId, Vec<EnergyBufferId>>,
    next_energy_buffer_id: u32,

    // Fluid networks
    pub(super) fluid_networks: HashMap<FluidNetworkId, Arc<RwLock<FluidNetwork>>>,

    // Drone logistics
    pub(super) drone_networks: HashMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    pub(super) current_tick: Ticks,

    /// Global output stack size configuration.
    ///
    /// Controls how many items are batched into a single stack when buffers
    /// and storages emit items onto belts. Individual entities can override
    /// this via a local `output_stack_size_override`.
    ///
    /// Owned directly by World. The sequential path passes `&self.stack_size_config`,
    /// the parallel path clones it into `Arc<StackSizeConfig>` for thread-safe sharing.
    stack_size_config: StackSizeConfig,

    /// Registry of slot limit configurations for storage tiers.
    ///
    /// Storages reference configs by `SlotLimitConfigId`. Multiple storages
    /// can share the same config (same tier). Modifying a config in the
    /// registry is instantly visible to all storages using that ID.
    slot_limit_registry: SlotLimitConfigRegistry,

    /// Registry of transport cost configurations for drone networks.
    ///
    /// Drone networks reference configs by `TransportCostConfigId`. Multiple
    /// networks can share the same config. Modifying a config in the registry
    /// is immediately visible to all networks using that ID on their next
    /// scheduling cycle.
    transport_cost_registry: TransportCostConfigRegistry,

    // Reusable scratch buffers for fluid flow phase (avoid per-tick allocation)
    fluid_drain_totals: Vec<u64>,
    fluid_drain_accepted: Vec<u64>,
    fluid_drain_remaining_total: Vec<u64>,

    // ID generation for auto-assignment (server use)
    next_segment: usize,
    next_power_network_id: u32,
    next_fluid_network_id: u32,
    next_drone_network_id: u32,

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
            segment_ids_cache: BTreeSet::new(),
            power_networks: HashMap::new(),
            power_node_graph: PowerNodeGraph::new(),
            energy_buffers: HashMap::new(),
            node_buffers: HashMap::new(),
            next_energy_buffer_id: 0,
            fluid_networks: HashMap::new(),
            drone_networks: HashMap::new(),
            current_tick: 0,
            stack_size_config: StackSizeConfig::default(),
            slot_limit_registry: SlotLimitConfigRegistry::with_unlimited().0,
            transport_cost_registry: TransportCostConfigRegistry::new(),
            fluid_drain_totals: Vec::new(),
            fluid_drain_accepted: Vec::new(),
            fluid_drain_remaining_total: Vec::new(),
            next_segment: 0,
            next_power_network_id: 0,
            next_fluid_network_id: 0,
            next_drone_network_id: 0,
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
        let id = SegmentId::new(self.next_segment as u16, 0);
        self.next_segment += 1;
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
        // Update next_segment to avoid future collisions
        self.next_segment = self.next_segment.max(id.idx() + 1);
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

        // Collect power node attachments BEFORE inserting.
        // We use index-only factory IDs (generation 0) since these factories are freshly created.
        // Note: We no longer statically register consumers - they register dynamically when
        // they start a production cycle (via report_consumer_online).
        let mut to_attach = Vec::new();
        for i in 0..segment.factory_arrays().len() {
            // Use generation 0 since factories are created with generation 0
            let factory_id = FactoryId::new(i as u32, 0);
            if let Some(config) = segment.factory_arrays().config(factory_id) {
                // If factory uses power_node_id, collect for attachment
                // Only attach if factory participates in power (consumes or produces)
                if let Some(node_id) = config.power_node_id {
                    debug_assert!(
                        config.power_role.participates(),
                        "Factory {} has power_node_id but doesn't consume or produce power",
                        i
                    );
                    if config.power_role.participates() {
                        to_attach.push((i, node_id));
                    }
                }
                // Legacy path: factories with network_id directly set don't need attachment,
                // they'll report online/offline dynamically during execution
            }
        }

        // For factories using power_node_id (that participate in power network):
        // 1. Verify power nodes exist
        // 2. Set network_id directly on segment (before inserting, while we have mutable access)
        // Note: Consumer registration happens dynamically when factories start cycles
        for (idx, node_id) in &to_attach {
            // Verify power node exists
            let Some(network_id) = self.power_node_graph.network_for_node(*node_id) else {
                return Err(AddSegmentError::PowerNodeNotFound {
                    factory_id: FactoryId::new(*idx as u32, 0),
                    power_node_id: *node_id,
                });
            };

            // Set network_id for power network participation (consumption or production)
            let factory_id = FactoryId::new(*idx as u32, 0);
            segment
                .factory_arrays_mut()
                .set_factory_network(factory_id, Some(network_id));
        }

        // Sync fluid consumer buffers so they don't backfill historical
        // fluid_delivered accumulated before this segment was added.
        let fluid_delivered = self.collect_fluid_delivered();
        segment.set_fluid_delivered(&fluid_delivered);
        for i in 0..segment.fluid_buffers().consumer_count() {
            let cid = FluidConsumerId(i as u32);
            if let Some(network_id) = segment.fluid_buffers().consumer_network_id(cid) {
                let delivered = fluid_delivered
                    .get(network_id.0 as usize)
                    .copied()
                    .unwrap_or(0);
                segment
                    .fluid_buffers_mut()
                    .set_consumer_last_observed_delivery(cid, delivered as u32);
            }
        }

        // Insert segment
        self.segments.insert(id, Arc::new(Mutex::new(segment)));
        self.segment_ids_cache.insert(id);

        // Register factories in power node graph (for later detach/query operations)
        // Use FactoryRef for O(1) segment lookup when syncing power network changes
        for (idx, node_id) in to_attach {
            let factory_ref = FactoryRef::new(id, FactoryId::new(idx as u32, 0));
            // attach_entity just registers the entity-to-node mapping, no sync needed
            // since we already set network_id above
            let _ = self
                .power_node_graph
                .attach_entity(PoweredEntityId::Factory(factory_ref), node_id);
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
        // Detach any energy buffers on this node before removal
        let network_id = self.power_node_graph.network_for_node(node_id);
        let buffers_on_node = self.node_buffers.remove(&node_id).unwrap_or_default();

        for buf_id in &buffers_on_node {
            let state = self.energy_buffers.get(buf_id).unwrap();
            let buf_capacity = state.capacity;

            let retained = network_id
                .and_then(|nid| self.power_networks.get(&nid))
                .map(|net| {
                    let mut net = net.write().unwrap();
                    let charge = proportional_charge(&net, buf_capacity);
                    net.remove_buffer_energy(charge);
                    net.remove_buffer_capacity(buf_capacity);
                    charge
                })
                .unwrap_or(0);

            let state = self.energy_buffers.get_mut(buf_id).unwrap();
            state.charge = Some(retained);
            state.node = None;
        }

        let removal = self.power_node_graph.remove_node(node_id)?;

        // Handle network splits: recompute_networks_for_components assigns NEW IDs
        // to ALL surviving components, so the old network ID is now orphaned.
        if !removal.resulting_networks.is_empty() {
            self.reconcile_node_removal_split(removal.old_network, &removal.resulting_networks);
        }

        Ok(())
    }

    /// Reconciles power state after a node removal causes the old network to be
    /// replaced by one or more new network IDs.
    ///
    /// The first resulting network inherits the old PowerNetwork object (re-keyed).
    /// Additional networks (from splits) get fresh PowerNetwork objects with their
    /// share of online consumption and buffer pools transferred from the heir.
    fn reconcile_node_removal_split(
        &mut self,
        old_network: PowerNetworkId,
        resulting_networks: &[PowerNetworkId],
    ) {
        let heir_network = resulting_networks[0];
        let split_networks = &resulting_networks[1..];

        // Re-key old PowerNetwork → heir
        if let Some(old_net) = self.power_networks.remove(&old_network) {
            self.power_networks.insert(heir_network, old_net);
        }

        // Remap all factories on the heir network (old_network → heir_network)
        for segment in self.segments.values() {
            let mut seg = segment.lock().unwrap();
            seg.factory_arrays_mut()
                .remap_power_network(old_network, heir_network);
        }

        // Handle each split-off component
        for &new_network in split_networks {
            // Create a fresh PowerNetwork for the split-off component
            self.power_networks
                .entry(new_network)
                .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));

            let mut online_consumption_moving: Power = 0;

            let nodes_in_new = self.power_node_graph.nodes_in_network(new_network);
            for node_id in &nodes_in_new {
                let entities = self.power_node_graph.entities_on_node(*node_id);
                for entity in entities {
                    let PoweredEntityId::Factory(factory_ref) = entity;
                    if let Some(energy) = self.get_factory_consumption(factory_ref)
                        && energy > 0
                        && self.is_factory_online(factory_ref)
                    {
                        online_consumption_moving += energy;
                    }
                    self.sync_factory_network(factory_ref, Some(new_network));
                }
            }

            // Transfer online consumption
            if online_consumption_moving > 0 {
                if let Some(old_net) = self.power_networks.get(&heir_network) {
                    old_net
                        .read()
                        .unwrap()
                        .report_consumer_offline(online_consumption_moving);
                }
                if let Some(new_net) = self.power_networks.get(&new_network) {
                    new_net
                        .read()
                        .unwrap()
                        .report_consumer_online(online_consumption_moving);
                }
            }

            // Transfer buffer pool shares for buffers on nodes that moved
            let nodes_set: HashSet<PowerNodeId> = nodes_in_new.into_iter().collect();
            let mut capacity_moving: Energy = 0;
            for &node_id in &nodes_set {
                if let Some(buf_ids) = self.node_buffers.get(&node_id) {
                    for &buf_id in buf_ids {
                        capacity_moving += self.energy_buffers[&buf_id].capacity;
                    }
                }
            }

            if capacity_moving > 0 {
                let charge_moving = self
                    .power_networks
                    .get(&heir_network)
                    .map(|n| {
                        let mut net = n.write().unwrap();
                        let charge = proportional_charge(&net, capacity_moving);
                        net.remove_buffer_energy(charge);
                        net.remove_buffer_capacity(capacity_moving);
                        charge
                    })
                    .unwrap_or(0);

                if let Some(new_net) = self.power_networks.get(&new_network) {
                    let mut net = new_net.write().unwrap();
                    net.add_buffer_capacity(capacity_moving);
                    net.add_buffer_energy(charge_moving);
                }
            }
        }
    }

    /// Connect two power nodes. If they were in different networks, the networks merge.
    /// Automatically updates all factory configs to reflect the merged network.
    /// Returns affected factories for client cache sync.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let result = self.power_node_graph.connect_nodes(a, b)?;

        // Collect affected factories before remapping their network IDs
        let mut affected_factories = Vec::new();
        if let Some(absorbed_network) = result.absorbed_network {
            for segment in self.segments.values() {
                let seg = segment.lock().unwrap();
                let segment_id = seg.id();
                for fid in seg.consumer_factories_on_networks(&[absorbed_network]) {
                    affected_factories.push(FactoryRef::new(segment_id, fid));
                }
            }
            self.sync_network_merge(absorbed_network, result.resulting_network);

            // Wake only the factories that moved from the absorbed network.
            // They may have been stalled at 0% and need to re-evaluate now
            // that they're on a powered network.  Skip the wake entirely when
            // the surviving network has no power — waking would be a no-op.
            let surviving_has_power = self
                .power_networks
                .get(&result.resulting_network)
                .is_some_and(|n| n.read().unwrap().satisfaction() > 0);
            if surviving_has_power {
                for factory_ref in &affected_factories {
                    if let Some(segment_arc) = self.segments.get(&factory_ref.segment) {
                        let mut seg = segment_arc.lock().unwrap();
                        let next_tick = seg.current_tick() + 1;
                        seg.factory_arrays_mut().wake(factory_ref.local, next_tick);
                    }
                }
            }
        }

        Ok(PowerConnectionMutationResult {
            connection: result,
            affected_factories,
        })
    }

    /// Disconnect two power nodes. May cause network to split.
    /// Automatically updates factory configs if networks split.
    /// Also transfers power consumption to the new network.
    /// Returns affected factories for client cache sync.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let result = self.power_node_graph.disconnect_nodes(a, b)?;

        let mut affected_factories = Vec::new();

        // If networks split, sync factories that moved to the new network
        // and transfer their online consumption to the new network
        if result.did_split() {
            let mut online_consumption_moving: Power = 0;

            // Get all entities that are now on network_b (the new network)
            let nodes_in_new_network = self.power_node_graph.nodes_in_network(result.network_b);
            for node_id in nodes_in_new_network {
                let entities = self.power_node_graph.entities_on_node(node_id);
                for entity in entities {
                    let PoweredEntityId::Factory(factory_ref) = entity;
                    // Track online consumption for mid-cycle factories moving to new network
                    if let Some(energy) = self.get_factory_consumption(factory_ref)
                        && energy > 0
                        && self.is_factory_online(factory_ref)
                    {
                        online_consumption_moving += energy;
                    }
                    self.sync_factory_network(factory_ref, Some(result.network_b));
                    affected_factories.push(factory_ref);
                }
            }

            // Transfer online consumption from old network (network_a) to new network (network_b)
            if online_consumption_moving > 0 {
                // Remove from old network
                if let Some(old_net) = self.power_networks.get(&result.network_a) {
                    old_net
                        .read()
                        .unwrap()
                        .report_consumer_offline(online_consumption_moving);
                }
                // Add to new network (create it if needed)
                self.power_networks
                    .entry(result.network_b)
                    .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));
                if let Some(new_net) = self.power_networks.get(&result.network_b) {
                    new_net
                        .read()
                        .unwrap()
                        .report_consumer_online(online_consumption_moving);
                }
            }

            // Transfer energy buffer pool shares for buffers on nodes that moved
            let nodes_in_new: HashSet<PowerNodeId> = self
                .power_node_graph
                .nodes_in_network(result.network_b)
                .into_iter()
                .collect();

            let mut capacity_moving: Energy = 0;
            for &node_id in &nodes_in_new {
                if let Some(buf_ids) = self.node_buffers.get(&node_id) {
                    for &buf_id in buf_ids {
                        capacity_moving += self.energy_buffers[&buf_id].capacity;
                    }
                }
            }

            if capacity_moving > 0 {
                let charge_moving = self
                    .power_networks
                    .get(&result.network_a)
                    .map(|n| {
                        let mut net = n.write().unwrap();
                        let charge = proportional_charge(&net, capacity_moving);
                        net.remove_buffer_energy(charge);
                        net.remove_buffer_capacity(capacity_moving);
                        charge
                    })
                    .unwrap_or(0);

                // Ensure new network exists and add pool share
                self.power_networks
                    .entry(result.network_b)
                    .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));
                if let Some(new_net) = self.power_networks.get(&result.network_b) {
                    let mut net = new_net.write().unwrap();
                    net.add_buffer_capacity(capacity_moving);
                    net.add_buffer_energy(charge_moving);
                }
            }
        }

        Ok(PowerDisconnectionMutationResult {
            disconnection: result,
            affected_factories,
        })
    }

    /// Attach a powered entity to a power node.
    /// Entity joins whatever network the node belongs to.
    /// Automatically updates the factory config to reflect the new network.
    ///
    /// # Errors
    ///
    /// Returns `PowerNotRequired` if the factory neither consumes nor produces power.
    /// Factories must have `energy_per_tick > 0` or `power_output_per_tick.is_some()`
    /// to be attached to power nodes.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        // Validate: factories must participate in power network (consume or produce)
        // Only reject if we can find the factory AND it doesn't participate.
        // If factory/segment doesn't exist, allow attachment (for testing/internal use).
        let PoweredEntityId::Factory(factory_ref) = entity;
        if self.factory_participates_in_power(factory_ref) == Some(false) {
            return Err(PowerNodeError::PowerNotRequired);
        }

        self.power_node_graph.attach_entity(entity, node)?;

        // Sync factory config to the node's network
        // Note: Consumer registration happens dynamically when factories start cycles
        let network = self.power_node_graph.network_for_node(node).unwrap();
        self.sync_factory_network(factory_ref, Some(network));

        Ok(PowerAttachResult { entity, network })
    }

    /// Detach entity from power. Entity becomes unpowered.
    /// Automatically updates the factory config to remove network assignment.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        // Get current network BEFORE detaching (for reporting offline)
        let previous_network = self.power_node_graph.network_for_entity(entity);

        self.power_node_graph.detach_entity(entity)?;

        // Sync factory config to unpowered and report offline if mid-cycle
        let PoweredEntityId::Factory(factory_ref) = entity;
        // Report offline if factory was mid-cycle
        if let (Some(network_id), Some(energy)) =
            (previous_network, self.get_factory_consumption(factory_ref))
            && energy > 0
            && self.is_factory_online(factory_ref)
            && let Some(network_arc) = self.power_networks.get(&network_id)
        {
            network_arc.read().unwrap().report_consumer_offline(energy);
        }

        self.sync_factory_network(factory_ref, None);

        Ok(PowerDetachResult {
            entity,
            previous_network,
        })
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
    /// Also transfers online power consumption from old network to new network.
    fn sync_network_merge(&mut self, old_network: PowerNetworkId, new_network: PowerNetworkId) {
        // Transfer online consumption from old network to new network
        // (only mid-cycle factories contribute to online_consumption)
        let old_online_consumption = self
            .power_networks
            .get(&old_network)
            .map(|n| n.read().unwrap().online_consumption())
            .unwrap_or(0);

        if old_online_consumption > 0 {
            // Add to new network
            if let Some(new_net) = self.power_networks.get(&new_network) {
                new_net
                    .read()
                    .unwrap()
                    .report_consumer_online(old_online_consumption);
            }
            // Remove from old network
            if let Some(old_net) = self.power_networks.get(&old_network) {
                old_net
                    .read()
                    .unwrap()
                    .report_consumer_offline(old_online_consumption);
            }
        }

        // Transfer energy buffer pool from old network to new network
        let (old_pool_level, old_pool_capacity) = self
            .power_networks
            .get(&old_network)
            .map(|n| {
                let net = n.read().unwrap();
                (net.pool_level(), net.pool_capacity())
            })
            .unwrap_or((0, 0));

        if old_pool_capacity > 0 {
            if let Some(new_net) = self.power_networks.get(&new_network) {
                let mut net = new_net.write().unwrap();
                net.add_buffer_capacity(old_pool_capacity);
                net.add_buffer_energy(old_pool_level);
            }
            if let Some(old_net) = self.power_networks.get(&old_network) {
                let mut net = old_net.write().unwrap();
                net.remove_buffer_energy(old_pool_level);
                net.remove_buffer_capacity(old_pool_capacity);
            }
        }

        // Remap factory configs
        for segment in self.segments.values() {
            let mut seg = segment.lock().unwrap();
            seg.factory_arrays_mut()
                .remap_power_network(old_network, new_network);
        }
    }

    /// Sync a single factory's network assignment.
    /// Used when attaching/detaching from power nodes.
    fn sync_factory_network(&mut self, factory_ref: FactoryRef, network: Option<PowerNetworkId>) {
        // Direct O(1) lookup using the segment ID from the FactoryRef
        if let Some(segment) = self.segments.get(&factory_ref.segment) {
            segment
                .lock()
                .unwrap()
                .factory_arrays_mut()
                .set_factory_network(factory_ref.local, network);
        }
    }

    /// Returns the power consumption per tick for a factory (consumers only).
    /// Returns None if the segment or factory doesn't exist, or if it's not a consumer.
    fn get_factory_consumption(&self, factory_ref: FactoryRef) -> Option<Power> {
        let segment = self.segments.get(&factory_ref.segment)?;
        let segment = segment.lock().ok()?;
        let config = segment.factory_arrays().config(factory_ref.local)?;
        match config.power_role {
            PowerRole::Consumer { watts } => Some(watts),
            _ => None,
        }
    }

    /// Returns whether a factory is currently mid-cycle (online).
    /// Returns false if the segment or factory doesn't exist.
    fn is_factory_online(&self, factory_ref: FactoryRef) -> bool {
        self.segments
            .get(&factory_ref.segment)
            .and_then(|s| s.lock().ok())
            .is_some_and(|seg| seg.factory_arrays().is_online(factory_ref.local))
    }

    /// Returns whether the factory participates in the power network.
    /// Returns `Some(true)` if factory consumes or produces power.
    /// Returns `Some(false)` if factory doesn't participate.
    /// Returns `None` if the factory/segment doesn't exist.
    fn factory_participates_in_power(&self, factory_ref: FactoryRef) -> Option<bool> {
        let segment = self.segments.get(&factory_ref.segment)?;
        let segment = segment.lock().ok()?;
        let config = segment.factory_arrays().config(factory_ref.local)?;
        Some(config.power_role.participates())
    }

    /// Returns an iterator over all segment IDs.
    pub fn segment_ids(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.segment_ids_cache.iter().copied()
    }

    /// Returns true if a segment with this ID exists.
    pub fn has_segment(&self, id: SegmentId) -> bool {
        self.segments.contains_key(&id)
    }

    /// Returns the satisfaction ratio for a power network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist. Factories without power requirements
    /// should skip this check entirely (they have no network_id).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.power_networks
            .get(&network_id)
            .map(|n| n.read().unwrap().satisfaction())
            .unwrap_or(0)
    }

    /// Returns the current power production for a network (passive + online fuel).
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

    /// Returns the theoretical maximum capacity for a network (passive + theoretical fuel).
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks.get(&network_id).map(|n| {
            let network = n.read().unwrap();
            network.passive_supply() + network.theoretical_fuel_supply()
        })
    }

    /// Returns statistics for a power network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn network_stats(&self, network_id: PowerNetworkId) -> Option<NetworkStats> {
        let network_arc = self.power_networks.get(&network_id)?;
        let network = network_arc.read().unwrap();

        Some(NetworkStats {
            satisfaction: network.satisfaction(),
            production: network.total_production(),
            consumption: network.total_consumption(),
            capacity: network.passive_supply() + network.theoretical_fuel_supply(),
            pool_level: network.pool_level(),
            pool_capacity: network.pool_capacity(),
        })
    }

    /// Returns network statistics for a power node.
    ///
    /// Convenience method that looks up the network for the node and returns
    /// its statistics. Returns `None` if the node doesn't exist.
    pub fn power_node_stats(&self, node_id: PowerNodeId) -> Option<NetworkStats> {
        let network_id = self.power_node_graph.network_for_node(node_id)?;
        self.network_stats(network_id)
    }

    // =========================================================================
    // Factory Query Methods
    // =========================================================================

    /// Returns per-buffer information for a factory's input and output connections.
    ///
    /// Each slot includes the item filter, current contents, and capacity.
    /// Convenience method that handles segment locking internally.
    /// Returns `None` if the segment or factory doesn't exist.
    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_buffer_info(factory.local)
    }

    /// Returns per-buffer information for a factory's fluid inputs and outputs.
    ///
    /// Each slot includes the fluid type, current level, capacity, volume per cycle,
    /// and attached network ID. Returns `None` if the segment or factory doesn't exist.
    pub fn factory_fluid_buffer_info(&self, factory: FactoryRef) -> Option<FactoryFluidBufferInfo> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_fluid_buffer_info(factory.local)
    }

    /// Returns the power network ID for a factory.
    ///
    /// Returns `None` if the segment/factory doesn't exist or factory is unpowered.
    pub fn factory_power_network(&self, factory: FactoryRef) -> Option<PowerNetworkId> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_power_network(factory.local)
    }

    /// Returns the power satisfaction for a factory.
    ///
    /// Returns `None` if segment/factory doesn't exist.
    /// Returns `POWER_SCALE` (100%) for unpowered factories.
    pub fn factory_satisfaction(&self, factory: FactoryRef) -> Option<u64> {
        Some(
            self.segment(factory.segment)?
                .lock()
                .ok()?
                .factory_satisfaction(factory.local),
        )
    }

    /// Returns the current status of a factory.
    ///
    /// Returns `None` if segment/factory doesn't exist.
    pub fn factory_status(&self, factory: FactoryRef) -> Option<FactoryStatus> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_status(factory.local)
    }

    /// Returns network stats for a factory's power network.
    ///
    /// Convenience method that navigates from factory to its network and returns stats.
    /// Returns `None` if segment/factory doesn't exist, factory is unpowered,
    /// or network doesn't exist.
    pub fn factory_network_stats(&self, factory: FactoryRef) -> Option<NetworkStats> {
        let network_id = self.factory_power_network(factory)?;
        self.network_stats(network_id)
    }

    /// Returns the actual joules delivered per tick to a factory.
    ///
    /// This differs from satisfaction: satisfaction is a ratio (0-1024),
    /// while power delivered is the absolute energy amount.
    /// Returns 0 for unpowered factories or if the segment doesn't exist.
    pub fn factory_power_delivered(&self, factory: FactoryRef) -> Option<u64> {
        Some(
            self.segment(factory.segment)?
                .lock()
                .ok()?
                .factory_power_delivered(factory.local),
        )
    }

    /// Returns the number of factories in a segment.
    pub fn factory_count(&self, segment: SegmentId) -> Option<usize> {
        Some(self.segment(segment)?.lock().ok()?.factory_count())
    }

    /// Returns the number of alive belts in a segment.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        Some(self.segment(segment)?.lock().ok()?.belt_count())
    }

    /// Returns the number of storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        Some(self.segment(segment)?.lock().ok()?.storage_count())
    }

    /// Returns the number of alive routers in a segment.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        Some(self.segment(segment)?.lock().ok()?.router_count())
    }

    /// Collects current power satisfaction values from all networks.
    ///
    /// Returns a `Vec<u64>` indexed by `PowerNetworkId`, suitable for passing to
    /// `Segment::set_network_satisfactions`. Networks that don't exist get
    /// `POWER_SCALE` (100%) as a default.
    pub fn collect_network_satisfactions(&self) -> Vec<u64> {
        let max_network_id = self.power_networks.keys().map(|id| id.0).max().unwrap_or(0);
        let mut satisfactions: Vec<u64> =
            vec![crate::power::POWER_SCALE; max_network_id as usize + 1];
        for (&id, network) in &self.power_networks {
            satisfactions[id.0 as usize] = network.read().unwrap().satisfaction();
        }
        satisfactions
    }

    /// Pushes a stack into a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index).
    /// Respects the buffer's item filter. Returns the number of items that could
    /// **not** fit (0 = fully accepted). The caller should treat the leftover as
    /// items returned to the player's hand.
    ///
    /// Returns `None` if the factory or segment doesn't exist, or the port index
    /// is out of range.
    pub fn factory_buffer_push(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Option<u16> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_buffer_push(factory.local, port, stack)
    }

    /// Pulls items from a factory's connection buffer.
    ///
    /// The buffer is identified by a [`FactoryBufferPort`] (input/output + port index).
    /// Returns the pulled `Stack`, or inner `None` if the buffer is empty.
    /// Returns outer `None` if the factory or segment doesn't exist, or the port
    /// index is out of range.
    pub fn factory_buffer_pull(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        count: u16,
    ) -> Option<Option<Stack>> {
        self.segment(factory.segment)?
            .lock()
            .ok()?
            .factory_buffer_pull(factory.local, port, count)
    }

    // =========================================================================
    // Router Query Methods
    // =========================================================================

    /// Returns connection topology info for a router.
    ///
    /// Returns `None` if the segment or router doesn't exist.
    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        self.segment(router.segment)?
            .lock()
            .ok()?
            .router_info(router.local)
    }

    // =========================================================================
    // Power Management
    // =========================================================================

    /// Adds a passive generator to a power network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn add_passive_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<()> {
        self.power_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().add_passive_generator(output_per_tick))
    }

    /// Removes a passive generator from a power network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn remove_passive_generator(
        &mut self,
        network_id: PowerNetworkId,
        output_per_tick: Power,
    ) -> Option<()> {
        self.power_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().remove_passive_generator(output_per_tick))
    }

    // =========================================================================
    // Energy Buffer Management
    // =========================================================================

    /// Creates a new energy buffer with the given capacity (Joules).
    ///
    /// The buffer starts empty (charge = 0) and unattached to any network.
    pub fn add_energy_buffer(&mut self, capacity: Energy) -> EnergyBufferId {
        let id = EnergyBufferId(self.next_energy_buffer_id);
        self.next_energy_buffer_id += 1;
        self.energy_buffers.insert(
            id,
            EnergyBufferState {
                capacity,
                charge: Some(0),
                node: None,
            },
        );
        id
    }

    /// Removes an energy buffer. If attached, detaches from its network first.
    ///
    /// Returns the buffer's final state, or `None` if not found.
    pub fn remove_energy_buffer(&mut self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        let state = self.energy_buffers.remove(&id)?;

        let (charge, network) = if let Some(node_id) = state.node {
            // Remove from reverse index
            if let Some(buf_ids) = self.node_buffers.get_mut(&node_id) {
                buf_ids.retain(|&b| b != id);
            }
            let network_id = self.power_node_graph.network_for_node(node_id);
            let charge = network_id
                .and_then(|nid| self.power_networks.get(&nid))
                .map(|net| {
                    let mut net = net.write().unwrap();
                    let proportional = proportional_charge(&net, state.capacity);
                    net.remove_buffer_energy(proportional);
                    net.remove_buffer_capacity(state.capacity);
                    proportional
                })
                .unwrap_or(0);
            (charge, network_id)
        } else {
            (state.charge.unwrap_or(0), None)
        };

        Some(EnergyBufferInfo {
            capacity: state.capacity,
            charge,
            node: state.node,
            network,
        })
    }

    /// Attaches an energy buffer to a power node.
    ///
    /// The buffer joins whatever network the node belongs to. Its capacity and
    /// current charge are added to the network's pool.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeId,
    ) -> Result<(), EnergyBufferError> {
        let state = self
            .energy_buffers
            .get(&id)
            .ok_or(EnergyBufferError::BufferNotFound(id))?;
        if state.node.is_some() {
            return Err(EnergyBufferError::AlreadyAttached);
        }
        let local_charge = state.charge.unwrap_or(0);
        let local_capacity = state.capacity;

        let network_id = self
            .power_node_graph
            .network_for_node(node)
            .ok_or(EnergyBufferError::NodeNotFound(node))?;
        let network_arc = self
            .power_networks
            .get(&network_id)
            .ok_or(EnergyBufferError::NodeNotFound(node))?;
        let mut net = network_arc.write().unwrap();

        net.add_buffer_capacity(local_capacity);
        net.add_buffer_energy(local_charge);
        drop(net);

        let state = self.energy_buffers.get_mut(&id).unwrap();
        state.charge = None; // Charge now lives in the network pool
        state.node = Some(node);
        self.node_buffers.entry(node).or_default().push(id);
        Ok(())
    }

    /// Detaches an energy buffer from its power node.
    ///
    /// The buffer retains a proportional share of the network's pool charge.
    /// Returns the retained charge, or `None` if the buffer doesn't exist or
    /// isn't attached.
    pub fn detach_energy_buffer(&mut self, id: EnergyBufferId) -> Option<Energy> {
        let state = self.energy_buffers.get_mut(&id)?;
        let node_id = state.node?;
        let buf_capacity = state.capacity;

        let network_id = self.power_node_graph.network_for_node(node_id)?;
        let network_arc = self.power_networks.get(&network_id)?;
        let mut net = network_arc.write().unwrap();

        let retained = proportional_charge(&net, buf_capacity);
        net.remove_buffer_energy(retained);
        net.remove_buffer_capacity(buf_capacity);
        drop(net);

        let state = self.energy_buffers.get_mut(&id).unwrap();
        state.charge = Some(retained);
        state.node = None;

        // Remove from reverse index
        if let Some(buf_ids) = self.node_buffers.get_mut(&node_id) {
            buf_ids.retain(|&b| b != id);
        }

        Some(retained)
    }

    /// Returns info about an energy buffer.
    ///
    /// If attached, charge is computed as the buffer's proportional share
    /// of the network's pool.
    pub fn energy_buffer_info(&self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        let state = self.energy_buffers.get(&id)?;

        let (charge, network) = if let Some(node_id) = state.node {
            let network_id = self.power_node_graph.network_for_node(node_id);
            let charge = network_id
                .and_then(|nid| self.power_networks.get(&nid))
                .map(|net| {
                    let net = net.read().unwrap();
                    proportional_charge(&net, state.capacity)
                })
                .unwrap_or(0);
            (charge, network_id)
        } else {
            (state.charge.unwrap_or(0), None)
        };

        Some(EnergyBufferInfo {
            capacity: state.capacity,
            charge,
            node: state.node,
            network,
        })
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(&self, id: EnergyBufferId) -> Option<Energy> {
        self.energy_buffer_info(id).map(|info| info.charge)
    }

    // =========================================================================
    // Fluid Network Management
    // =========================================================================

    /// Adds a fluid network for the given fluid type with an auto-generated ID.
    pub fn add_fluid_network(&mut self, fluid_type: FluidType) -> FluidNetworkId {
        let id = FluidNetworkId(self.next_fluid_network_id);
        self.next_fluid_network_id += 1;
        self.fluid_networks
            .insert(id, Arc::new(RwLock::new(FluidNetwork::new(fluid_type))));
        id
    }

    /// Inserts a fluid network with a specific ID (for client sync).
    pub fn insert_fluid_network(
        &mut self,
        id: FluidNetworkId,
        network: FluidNetwork,
    ) -> Result<(), InsertError<FluidNetworkId>> {
        if self.fluid_networks.contains_key(&id) {
            return Err(InsertError { id });
        }
        self.next_fluid_network_id = self.next_fluid_network_id.max(id.0 + 1);
        self.fluid_networks
            .insert(id, Arc::new(RwLock::new(network)));
        Ok(())
    }

    /// Removes a fluid network.
    ///
    /// Returns `true` if the network existed and was removed.
    pub fn remove_fluid_network(&mut self, id: FluidNetworkId) -> bool {
        self.fluid_networks.remove(&id).is_some()
    }

    /// Returns the number of fluid networks.
    pub fn fluid_network_count(&self) -> usize {
        self.fluid_networks.len()
    }

    /// Returns the satisfaction ratio for a fluid network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist.
    pub fn fluid_satisfaction(&self, network_id: FluidNetworkId) -> u64 {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.read().unwrap().satisfaction())
            .unwrap_or(0)
    }

    /// Returns the pool level and capacity for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_pool_level(
        &self,
        network_id: FluidNetworkId,
    ) -> Option<(FluidVolume, FluidVolume)> {
        let network_arc = self.fluid_networks.get(&network_id)?;
        let network = network_arc.read().unwrap();
        Some((network.pool_level(), network.pool_capacity()))
    }

    /// Returns statistics for a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn fluid_network_stats(&self, network_id: FluidNetworkId) -> Option<FluidNetworkStats> {
        let network_arc = self.fluid_networks.get(&network_id)?;
        Some(network_arc.read().unwrap().stats())
    }

    /// Adds a passive fluid source to a network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn add_passive_fluid_source(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Option<()> {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().add_passive_source(rate))
    }

    /// Removes a passive fluid source from a network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn remove_passive_fluid_source(
        &mut self,
        network_id: FluidNetworkId,
        rate: FluidRate,
    ) -> Option<()> {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().remove_passive_source(rate))
    }

    /// Adds tank capacity to a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn add_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Option<()> {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().add_tank_capacity(capacity))
    }

    /// Removes tank capacity from a fluid network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn remove_tank_capacity(
        &mut self,
        network_id: FluidNetworkId,
        capacity: FluidVolume,
    ) -> Option<()> {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().remove_tank_capacity(capacity))
    }

    /// Adds fluid directly to a network's pool (e.g., tank with initial contents).
    ///
    /// Clamped to pool capacity. Returns the amount actually added,
    /// or `None` if the network doesn't exist.
    pub fn add_fluid_to_pool(
        &mut self,
        network_id: FluidNetworkId,
        amount: FluidVolume,
    ) -> Option<FluidVolume> {
        self.fluid_networks
            .get(&network_id)
            .map(|n| n.write().unwrap().add_fluid(amount))
    }

    // === Fluid Network Attach / Detach ===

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
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        let network_fluid_type = network_arc.read().unwrap().fluid_type();

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().unwrap();
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Check buffer's fluid type matches
        let buffer_fluid_type = segment.fluid_buffers().consumer_fluid_type(cid);
        if buffer_fluid_type != network_fluid_type {
            return Err(FluidNetworkError::FluidTypeMismatch {
                buffer_type: buffer_fluid_type,
                network_type: network_fluid_type,
            });
        }

        // Attach the buffer
        let fluid_delivered = self.collect_fluid_delivered();
        if let Some(existing) =
            segment
                .fluid_buffers_mut()
                .attach_consumer(cid, network_id, &fluid_delivered)
        {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Sync factory config
        segment.factory_arrays_mut().set_fluid_input_network(
            factory.local,
            input_index,
            Some(network_id),
        );

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
        {
            network_arc.read().unwrap().report_consumption_online(rate);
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
        let mut segment = segment_arc.lock().unwrap();
        let cid = resolve_fluid_consumer(&segment, factory.local, input_index)?;

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_consumer(cid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        // Sync factory config
        segment
            .factory_arrays_mut()
            .set_fluid_input_network(factory.local, input_index, None);

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_consumer_rate(factory.local, input_index)
            && rate > 0
            && let Some(network_arc) = self.fluid_networks.get(&old_network)
        {
            network_arc.read().unwrap().report_consumption_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    /// Attach a factory's fluid output buffer to a network.
    ///
    /// Validates the factory exists, the port index is in range, the buffer is
    /// not already attached, and the network's fluid type matches the buffer's.
    /// If the factory is mid-cycle, reports production online to the network.
    pub fn attach_fluid_output_to_network(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        network_id: FluidNetworkId,
    ) -> Result<FluidAttachResult, FluidNetworkError> {
        let network_arc = self
            .fluid_networks
            .get(&network_id)
            .ok_or(FluidNetworkError::NetworkNotFound)?;
        let network_fluid_type = network_arc.read().unwrap().fluid_type();

        let segment_arc = self.fluid_segment(factory.segment)?;
        let mut segment = segment_arc.lock().unwrap();
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Check buffer's fluid type matches
        let buffer_fluid_type = segment.fluid_buffers().producer_fluid_type(pid);
        if buffer_fluid_type != network_fluid_type {
            return Err(FluidNetworkError::FluidTypeMismatch {
                buffer_type: buffer_fluid_type,
                network_type: network_fluid_type,
            });
        }

        // Attach the buffer
        if let Some(existing) = segment.fluid_buffers_mut().attach_producer(pid, network_id) {
            return Err(FluidNetworkError::AlreadyAttached(existing));
        }

        // Sync factory config
        segment.factory_arrays_mut().set_fluid_output_network(
            factory.local,
            output_index,
            Some(network_id),
        );

        // Report online if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
        {
            network_arc.read().unwrap().report_production_online(rate);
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
        let mut segment = segment_arc.lock().unwrap();
        let pid = resolve_fluid_producer(&segment, factory.local, output_index)?;

        // Detach the buffer
        let (old_network, level) = segment
            .fluid_buffers_mut()
            .detach_producer(pid)
            .ok_or(FluidNetworkError::AlreadyDetached)?;

        // Sync factory config
        segment
            .factory_arrays_mut()
            .set_fluid_output_network(factory.local, output_index, None);

        // Report offline if factory is mid-cycle
        if segment.factory_arrays().is_online(factory.local)
            && let Some(rate) = segment
                .factory_arrays()
                .fluid_producer_rate(factory.local, output_index)
            && rate > 0
            && let Some(network_arc) = self.fluid_networks.get(&old_network)
        {
            network_arc.read().unwrap().report_production_offline(rate);
        }

        Ok(FluidDetachResult {
            previous_network: old_network,
            retained_level: level,
        })
    }

    /// Collects current fluid satisfaction values from all networks.
    ///
    /// Returns a `Vec<u64>` indexed by `FluidNetworkId`, suitable for passing to
    /// `Segment::set_fluid_satisfactions`.
    fn collect_fluid_satisfactions(&self) -> Vec<u64> {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            return Vec::new();
        };
        let mut satisfactions = vec![crate::fluid::FLUID_SCALE; max_id as usize + 1];
        for (&id, network) in &self.fluid_networks {
            satisfactions[id.0 as usize] = network.read().unwrap().satisfaction();
        }
        satisfactions
    }

    /// Collects cumulative fluid delivered values from all networks.
    ///
    /// Returns a `Vec<u64>` indexed by `FluidNetworkId`, suitable for passing to
    /// `Segment::set_fluid_delivered`.
    fn collect_fluid_delivered(&self) -> Vec<u64> {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            return Vec::new();
        };
        let current_tick = self.current_tick;
        let mut delivered = vec![0u64; max_id as usize + 1];
        for (&id, network) in &self.fluid_networks {
            delivered[id.0 as usize] = network.read().unwrap().fluid_delivered(current_tick);
        }
        delivered
    }

    /// Collects per-network pool net drain rates (in FLUID_SCALE units).
    ///
    /// Returns a `Vec<u64>` indexed by `FluidNetworkId`, suitable for passing to
    /// `Segment::set_fluid_pool_drain_rates`.
    fn collect_fluid_pool_drain_rates(&self) -> Vec<u64> {
        let max_id = self.fluid_networks.keys().map(|id| id.0).max();
        let Some(max_id) = max_id else {
            return Vec::new();
        };
        let mut rates = vec![0u64; max_id as usize + 1];
        for (&id, network) in &self.fluid_networks {
            rates[id.0 as usize] = network.read().unwrap().pool_net_drain_rate();
        }
        rates
    }

    /// Wakes factories with active fluid wake thresholds on a given network
    /// across all segments.
    ///
    /// Only factories that previously declared a fluid deficit (and set a
    /// threshold) will be woken. Replaces the old blanket broadcast.
    fn targeted_fluid_wake(&self, network_id: FluidNetworkId) {
        for segment_arc in self.segments.values() {
            segment_arc.lock().unwrap().targeted_fluid_wake(network_id);
        }
    }

    /// Updates all fluid networks for the current tick.
    fn update_fluid_networks(&self) {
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
                        network_arc.write().unwrap().update(current_tick);
                    }
                })
                .collect();
            self.pool.execute_batch(jobs);
        } else {
            for network_arc in self.fluid_networks.values() {
                network_arc.write().unwrap().update(current_tick);
            }
        }
    }

    /// Returns the total item count in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storages()
            .get(storage.local.idx())
            .map(|s| s.total_item_count())
    }

    /// Returns the item count for a specific type in a storage.
    ///
    /// Convenience method to avoid verbose lock chains in tests.
    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storages()
            .get(storage.local.idx())
            .map(|s| s.item_count(item_type))
    }

    /// Returns full storage state including raw slot contents.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_info(storage.local)
    }

    /// Sets the extraction mode (FIFO or LIFO) for a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn set_storage_mode(
        &self,
        storage: StorageRef,
        mode: crate::logistics::StorageMode,
    ) -> Option<()> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .set_storage_mode(storage.local, mode)
    }

    /// Returns the slot limit config ID for a storage.
    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_slot_limit_config_id(storage.local)
    }

    /// Sets the slot limit config ID for a storage (e.g., for tier upgrades).
    pub fn set_storage_slot_limit_config_id(
        &self,
        storage: StorageRef,
        config_id: SlotLimitConfigId,
    ) -> Option<()> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .set_storage_slot_limit_config_id(storage.local, config_id)
    }

    /// Places a stack at a specific slot in a storage.
    ///
    /// Same-type merges up to stack limit; different-type swaps; appends to empty slots.
    /// Returns the displaced/overflow stack, or `None` if fully placed.
    ///
    /// Returns outer `None` if the segment or storage doesn't exist.
    pub fn storage_set_slot(
        &self,
        storage: StorageRef,
        index: usize,
        stack: Stack,
    ) -> Option<Option<Stack>> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_set_slot(storage.local, index, stack, &self.slot_limit_registry)
    }

    /// Removes and returns the stack at a specific slot in a storage.
    ///
    /// Returns outer `None` if the segment or storage doesn't exist.
    /// Returns inner `None` if the slot index is empty.
    pub fn storage_take_slot(&self, storage: StorageRef, index: usize) -> Option<Option<Stack>> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_take_slot(storage.local, index)
    }

    /// Moves a stack from one slot to another within a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_move_stack(
        &self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Option<Option<Stack>> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_move_stack(storage.local, from, to, &self.slot_limit_registry)
    }

    /// Splits items from one slot into another within a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_split_stack(
        &self,
        storage: StorageRef,
        from: usize,
        count: u16,
        to: usize,
    ) -> Option<Option<Stack>> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_split_stack(storage.local, from, count, to, &self.slot_limit_registry)
    }

    /// Pushes multiple stacks into a storage. Returns any stacks that could not fit.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_push_stacks(&self, storage: StorageRef, stacks: &[Stack]) -> Option<Vec<Stack>> {
        self.segment(storage.segment)?
            .lock()
            .ok()?
            .storage_push_stacks(storage.local, stacks, &self.slot_limit_registry)
    }

    /// Pulls items from a storage as stacks.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_pull(
        &self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Option<Vec<MultiStack>> {
        self.segment(storage.segment)?.lock().ok()?.storage_pull(
            storage.local,
            max_stacks,
            stack_size,
        )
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

    /// Adds a drone network with the given transport cost config and returns its ID.
    pub fn add_drone_network_with_config(
        &mut self,
        transport_cost_config_id: TransportCostConfigId,
    ) -> DroneNetworkId {
        let id = DroneNetworkId(self.next_drone_network_id);
        self.next_drone_network_id += 1;
        self.drone_networks.insert(
            id,
            Arc::new(Mutex::new(DroneNetwork::new(id, transport_cost_config_id))),
        );
        id
    }

    /// Adds a drone network with a default transport cost config.
    ///
    /// Registers a default `TransportCostConfig` in the registry and creates
    /// a network referencing it. Convenient for tests and simple setups.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let config_id = self
            .transport_cost_registry
            .add(TransportCostConfig::default());
        self.add_drone_network_with_config(config_id)
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    // === Transport Cost Configuration ===

    /// Registers a transport cost config and returns its ID.
    pub fn add_transport_cost_config(
        &mut self,
        config: TransportCostConfig,
    ) -> TransportCostConfigId {
        self.transport_cost_registry.add(config)
    }

    /// Replaces the transport cost config at the given ID.
    ///
    /// Returns `true` if the ID was valid, `false` otherwise.
    pub fn set_transport_cost_config(
        &mut self,
        id: TransportCostConfigId,
        config: TransportCostConfig,
    ) -> bool {
        self.transport_cost_registry.set(id, config)
    }

    /// Returns a reference to the transport cost config registry.
    pub fn transport_cost_registry(&self) -> &TransportCostConfigRegistry {
        &self.transport_cost_registry
    }

    // === Station Coordinates ===

    /// Sets the coordinates for a drone station.
    ///
    /// This is a convenience wrapper that delegates to the segment containing the station.
    pub fn set_station_coords(&mut self, station: StationRef, coords: Coordinates) {
        if let Some(segment) = self.segments.get(&station.segment) {
            segment
                .lock()
                .unwrap()
                .set_station_coords(station.local, coords);
        }
    }

    /// Gets the coordinates of a drone station.
    ///
    /// Returns None if the segment or station doesn't exist.
    pub fn station_coords(&self, station: StationRef) -> Option<Coordinates> {
        self.segments
            .get(&station.segment)?
            .lock()
            .unwrap()
            .station_coords(station.local)
    }

    /// Returns the current world tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Returns a reference to the stack size configuration.
    pub fn stack_size_config(&self) -> &StackSizeConfig {
        &self.stack_size_config
    }

    /// Replaces the stack size configuration.
    ///
    /// Avoids handing out `&mut StackSizeConfig` which would hold a `&mut World`
    /// borrow and block `run()` for the reference's lifetime.
    pub fn set_stack_size_config(&mut self, config: StackSizeConfig) {
        self.stack_size_config = config;
    }

    // -------------------------------------------------------------------------
    // Slot Limit Config Registry
    // -------------------------------------------------------------------------

    /// Returns the slot limit config registry (read-only).
    ///
    /// Config mutations use [`add_slot_limit_config`](Self::add_slot_limit_config)
    /// and [`set_slot_limit_config`](Self::set_slot_limit_config) instead of
    /// handing out `&mut` references, which would hold a `&mut World` borrow
    /// and block `run()` for the reference's lifetime.
    pub fn slot_limit_registry(&self) -> &SlotLimitConfigRegistry {
        &self.slot_limit_registry
    }

    /// Registers a new slot limit config and returns its ID.
    pub fn add_slot_limit_config(&mut self, config: SlotLimitConfig) -> SlotLimitConfigId {
        self.slot_limit_registry.add(config)
    }

    /// Returns a reference to a slot limit config by ID.
    pub fn slot_limit_config(&self, id: SlotLimitConfigId) -> Option<&SlotLimitConfig> {
        self.slot_limit_registry.try_get(id)
    }

    /// Replaces the slot limit config at `id`. Returns `true` if the ID was valid.
    pub fn set_slot_limit_config(
        &mut self,
        id: SlotLimitConfigId,
        config: SlotLimitConfig,
    ) -> bool {
        self.slot_limit_registry.set(id, config)
    }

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
    /// let result = world.mutate_segment(segment, |mutation| {
    ///     let factory = mutation.add_factory(FactorySpec::simple(...));
    ///     let storage = mutation.add_storage(StorageSpec::new(100, config_id));
    ///     mutation.add_edge(PendingEdgeSpec { ... });
    /// });
    /// ```
    pub fn mutate_segment<F>(
        &mut self,
        segment: SegmentId,
        f: F,
    ) -> Option<Result<super::mutation::CommitResult, super::mutation::MutationError>>
    where
        F: FnOnce(&mut super::mutation::SegmentMutation<'_>),
    {
        let segment_arc = self.segments.get(&segment)?.clone();
        let mut segment = segment_arc.lock().unwrap();
        let mut mutation = segment.begin_mutation();
        f(&mut mutation);
        let result = mutation.commit_with_registry(&self.slot_limit_registry);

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
            // Process fluid consumer/producer removals
            for &(network_id, rate) in &commit_result.fluid_consumers_offline {
                if let Some(network_arc) = self.fluid_networks.get(&network_id) {
                    network_arc.read().unwrap().report_consumption_offline(rate);
                }
            }
            for &(network_id, rate) in &commit_result.fluid_producers_offline {
                if let Some(network_arc) = self.fluid_networks.get(&network_id) {
                    network_arc.read().unwrap().report_production_offline(rate);
                }
            }
        }

        Some(result)
    }

    /// Removes a segment from the world.
    ///
    /// This also:
    /// - Unregisters factory power consumers from power networks
    /// - Reports online power generators as going offline
    ///
    /// Returns `true` if the segment was removed, `false` if it didn't exist.
    pub fn remove_segment(&mut self, segment: SegmentId) -> bool {
        if !self.segments.contains_key(&segment) {
            return false;
        }

        // Report power offline for mid-cycle factories (both consumers and producers)
        {
            let segment_arc = self.segments.get(&segment).unwrap();
            let segment = segment_arc.lock().unwrap();
            for i in 0..segment.factory_arrays().len() {
                let factory_id = FactoryId::new(i as u32, 0);
                if let Some(config) = segment.factory_arrays().config(factory_id)
                    && let Some(network_id) = config.network_id
                    && segment.factory_arrays().is_online(factory_id)
                    && let Some(network_arc) = self.power_networks.get(&network_id)
                {
                    // Report offline for mid-cycle factories
                    match config.power_role {
                        PowerRole::Producer { watts } => {
                            network_arc.read().unwrap().report_capacity_offline(watts);
                        }
                        PowerRole::Consumer { watts } => {
                            network_arc.read().unwrap().report_consumer_offline(watts);
                        }
                        PowerRole::None => {}
                    }
                }
            }
        }

        // Remove the segment from HashMap
        self.segments.remove(&segment);
        self.segment_ids_cache.remove(&segment);

        true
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
    /// Returns the entities to sync for each segment, for client cache synchronization.
    pub fn run(&mut self) -> HashMap<SegmentId, EntitiesToSync> {
        let _tick_span = info_span!("world_tick", tick = self.current_tick).entered();

        // =====================================================================
        // PHASE 1: Power Generation & Satisfaction Calculation
        // =====================================================================
        // Collect networks whose satisfaction changed (for cache sync)
        let networks_with_changed_satisfaction: Vec<_>;
        {
            let _span = info_span!("power_phase").entered();
            self.update_power_networks();

            // Broadcast wake events for networks where power satisfaction increased.
            // This allows mid-cycle factories to reschedule for earlier completion.
            let networks_to_wake: Vec<_> = self
                .power_networks
                .iter()
                .filter(|(_, n)| n.read().unwrap().satisfaction_increased())
                .map(|(&id, _)| id)
                .collect();

            for network_id in networks_to_wake {
                self.broadcast_power_wake(network_id);
            }

            // Collect networks with ANY satisfaction change (up or down) for cache sync.
            // This is separate from wake events - we need to sync the cache even when
            // satisfaction decreases, so the client renders correct progress bars.
            networks_with_changed_satisfaction = self
                .power_networks
                .iter()
                .filter(|(_, n)| n.read().unwrap().satisfaction_changed())
                .map(|(&id, _)| id)
                .collect();
        }

        // =====================================================================
        // PHASE 1b: Fluid Network Update & Satisfaction Calculation
        // =====================================================================
        {
            let _span = info_span!("fluid_phase").entered();
            self.update_fluid_networks();

            // Broadcast wake events for fluid networks where conditions improved.
            // - satisfaction_increased: wakes consumer-blocked factories (more fluid available)
            // - drain_rate_became_positive: wakes producer-blocked factories (consumers now draining)
            let fluid_networks_to_wake: Vec<_> = self
                .fluid_networks
                .iter()
                .filter(|(_, n)| {
                    let n = n.read().unwrap();
                    n.satisfaction_increased() || n.drain_rate_became_positive()
                })
                .map(|(&id, _)| id)
                .collect();

            for network_id in fluid_networks_to_wake {
                self.targeted_fluid_wake(network_id);
            }
        }

        // =====================================================================
        // PHASE 2: Segment + Drone Network Execution
        //
        // Parallel mode (current): Drone networks run first, then segments.
        //   - Drone networks process serially within a single job
        //   - All segments run in parallel via thread pool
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

        let _span = trace_span!("sync_results_extract").entered();
        let mut results = Arc::try_unwrap(results)
            .expect("results should have single owner")
            .into_inner()
            .unwrap();

        // Add satisfaction_changed_factories for networks whose satisfaction changed.
        // This allows clients to sync factory caches even if the factory didn't execute.
        if !networks_with_changed_satisfaction.is_empty() {
            for segment_arc in self.segments.values() {
                let segment = segment_arc.lock().unwrap();
                let segment_id = segment.id();
                let affected =
                    segment.consumer_factories_on_networks(&networks_with_changed_satisfaction);
                if !affected.is_empty() {
                    results
                        .entry(segment_id)
                        .or_default()
                        .satisfaction_changed_factories = affected;
                }
            }
        }

        results
    }

    // collect_pending_from_segments, run_drone_networks_with_pending are in drone_coord.rs

    /// Runs Phase 2 with drone networks first, then segments.
    ///
    /// Execution model:
    /// - **Drone network phase**: Runs as a single pool job and completes before
    ///   segments (execute_batch waits for completion). Individual networks process
    ///   serially within that job.
    /// - **Segment phase**: All segments execute in parallel via pool.execute_batch.
    ///
    /// Station slots are NOT part of segment execution_order. Drone logistics are
    /// handled separately: segments drain incoming queues before running, and
    /// generate outgoing requests after running. The actual flight processing
    /// happens in the drone network phase.
    ///
    /// Woken entities from segment execution are collected into `results`.
    fn run_phase2_parallel(
        &mut self,
        results: &Arc<Mutex<HashMap<SegmentId, EntitiesToSync>>>,
    ) -> NetworkOutputs {
        let _span = info_span!("phase2_parallel").entered();

        // Pre-extract pending messages before parallel execution
        let collected = self.collect_pending_from_segments();

        // Collect data needed for segment execution
        let satisfactions = self.collect_network_satisfactions();
        let max_network_id = self.power_networks.keys().map(|id| id.0).max().unwrap_or(0);

        // Collect cumulative power delivered for exact power accounting
        let current_tick = self.current_tick;
        let mut power_delivered: Vec<u64> = vec![0; max_network_id as usize + 1];
        for (&id, network) in &self.power_networks {
            power_delivered[id.0 as usize] = network.write().unwrap().power_delivered(current_tick);
        }

        // Clone Arcs for parallel access - collect in ID order for deterministic iteration
        let mut drone_network_entries: Vec<_> = self.drone_networks.iter().collect();
        drone_network_entries.sort_by_key(|(id, _)| id.0);
        let drone_networks: Vec<_> = drone_network_entries
            .into_iter()
            .map(|(_, arc)| arc.clone())
            .collect();

        // Clone transport cost registry for the drone network thread
        let transport_cost_registry = self.transport_cost_registry.clone();

        // Run drone networks in parallel with segments using thread pool
        // We submit drone network work as a single batch job
        let drone_result = Arc::new(Mutex::new(None::<NetworkOutputs>));
        let drone_result_clone = Arc::clone(&drone_result);

        // Start drone network processing
        let drone_network_span = info_span!("drone_networks_phase").entered();
        self.pool.execute_batch(std::iter::once(move || {
            let result = Self::run_drone_networks_with_pending(
                &drone_networks,
                collected,
                current_tick,
                &transport_cost_registry,
            );
            *drone_result_clone.lock().unwrap() = Some(result);
        }));
        drone_network_span.exit();

        // Run segment phase (uses the pool for parallel execution)
        self.run_segments_phase_parallel(&satisfactions, &power_delivered, results);

        // Return the drone network results
        Arc::try_unwrap(drone_result)
            .ok()
            .expect("drone result should be available")
            .into_inner()
            .unwrap()
            .expect("drone result should be set")
    }

    /// Runs all segments, using the thread pool for parallelism when available.
    ///
    /// Results are collected into `results` for each segment that runs.
    fn run_segments_phase_parallel(
        &mut self,
        satisfactions: &[u64],
        power_delivered: &[u64],
        results: &Arc<Mutex<HashMap<SegmentId, EntitiesToSync>>>,
    ) {
        let _span = tracing::info_span!("segments_phase_parallel").entered();

        // Collect fluid data once
        let fluid_satisfactions = self.collect_fluid_satisfactions();
        let fluid_delivered = self.collect_fluid_delivered();
        let fluid_pool_drain_rates = self.collect_fluid_pool_drain_rates();

        // 1. Drain incoming messages from drone networks
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().unwrap();
            segment.drain_incoming_dispatches();
            segment.drain_incoming_pickups();
            segment.drain_incoming_cargo();
            segment.drain_drone_returns();
        }

        // 2. Run all segments
        let all_segments: Vec<SegmentId> = self.segment_ids_cache.iter().copied().collect();

        if self.is_parallel() && all_segments.len() > 1 {
            self.run_wave_with_pool(
                &all_segments,
                satisfactions,
                power_delivered,
                &fluid_satisfactions,
                &fluid_delivered,
                &fluid_pool_drain_rates,
                results,
            );
        } else {
            // Lock all networks indexed by PowerNetworkId for correct O(1) lookup.
            // Factories use network_id.0 as an index into the networks slice,
            // so arbitrary HashMap iteration order would map to wrong networks.
            let dummy_power = PowerNetwork::new();
            let network_guards: Vec<_> = self
                .power_networks
                .iter()
                .map(|(&id, n)| (id.0 as usize, n.read().unwrap()))
                .collect();
            let max_idx = satisfactions.len();
            let mut network_refs: Vec<&PowerNetwork> = vec![&dummy_power; max_idx];
            for (id, guard) in &network_guards {
                if *id < max_idx {
                    network_refs[*id] = &**guard;
                }
            }

            // Lock all fluid networks indexed by FluidNetworkId
            let dummy_fluid = FluidNetwork::new(0);
            let fluid_guards: Vec<_> = self
                .fluid_networks
                .iter()
                .map(|(&id, n)| (id.0 as usize, n.read().unwrap()))
                .collect();
            let fluid_max_idx = fluid_satisfactions.len();
            let mut fluid_refs: Vec<&FluidNetwork> = vec![&dummy_fluid; fluid_max_idx];
            for (id, guard) in &fluid_guards {
                if *id < fluid_max_idx {
                    fluid_refs[*id] = &**guard;
                }
            }

            let slot_limit_registry = &self.slot_limit_registry;
            for seg_id in &all_segments {
                if let Some(segment_arc) = self.segments.get(seg_id) {
                    let mut segment = segment_arc.lock().unwrap();
                    let entities_to_sync = Self::prepare_and_run_segment(
                        &mut segment,
                        satisfactions,
                        power_delivered,
                        &network_refs,
                        &fluid_satisfactions,
                        &fluid_delivered,
                        &fluid_pool_drain_rates,
                        &fluid_refs,
                        &self.stack_size_config,
                        slot_limit_registry,
                    );
                    let _span =
                        trace_span!("sync_results_insert", segment = seg_id.idx()).entered();
                    results.lock().unwrap().insert(*seg_id, entities_to_sync);
                }
            }
        }

        // 2b. Fluid flow phase (sequential, deterministic)
        self.fluid_flow_phase();

        // 3. Generate outgoing messages
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().unwrap();
            segment.generate_demand_requests();
            segment.maybe_broadcast_capacity_updates();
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
    fn fluid_flow_phase(&mut self) {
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
                let segment = segment_arc.lock().unwrap();
                segment.sum_producer_levels_by_network(&mut self.fluid_drain_totals);
            }
        }

        // Step 2: Deposit aggregated totals to network pools, compute accepted.
        for nid in 0..buf_len {
            let total = self.fluid_drain_totals[nid];
            if total == 0 {
                continue;
            }
            let network_id = FluidNetworkId(nid as u32);
            if let Some(network_arc) = self.fluid_networks.get(&network_id) {
                let network = network_arc.read().unwrap();
                // Sum of u16 producer levels fits safely in u32 (FluidVolume).
                let overflow = network.deposit(total as FluidVolume) as u64;
                self.fluid_drain_accepted[nid] = total - overflow;
            }
            // If network doesn't exist, accepted stays 0 — no fluid is drained
            // from producers (fluid stays in buffers, matching old behavior).
            self.fluid_drain_remaining_total[nid] = total;
        }

        // Step 3: Proportional drain across all segments (deterministic order).
        for seg_id in &self.segment_ids_cache {
            if let Some(segment_arc) = self.segments.get(seg_id) {
                let mut segment = segment_arc.lock().unwrap();
                segment.apply_proportional_producer_drain(
                    &mut self.fluid_drain_accepted,
                    &mut self.fluid_drain_remaining_total,
                );
            }
        }
    }

    /// Runs segments in parallel using the thread pool.
    ///
    /// Each job takes read locks on all power networks for atomic fuel capacity
    /// updates. Since these are read locks, multiple segments can access the
    /// same network concurrently for atomic operations.
    ///
    /// Results are collected into `results` for each segment that runs.
    #[allow(clippy::too_many_arguments)]
    fn run_wave_with_pool(
        &self,
        wave: &[SegmentId],
        satisfactions: &[u64],
        power_delivered: &[u64],
        fluid_satisfactions: &[u64],
        fluid_delivered: &[u64],
        fluid_pool_drain_rates: &[u64],
        results: &Arc<Mutex<HashMap<SegmentId, EntitiesToSync>>>,
    ) {
        // Use Arc<[u64]> for O(1) cloning instead of O(n) Vec clones per job
        let satisfactions: Arc<[u64]> = satisfactions.into();
        let power_delivered: Arc<[u64]> = power_delivered.into();
        let fluid_satisfactions: Arc<[u64]> = fluid_satisfactions.into();
        let fluid_delivered: Arc<[u64]> = fluid_delivered.into();
        let fluid_pool_drain_rates: Arc<[u64]> = fluid_pool_drain_rates.into();
        let max_idx = satisfactions.len();
        let fluid_max_idx = fluid_satisfactions.len();
        // Collect network (id, Arc) pairs for index-correct parallel access.
        // Factories use network_id.0 as an index, so HashMap iteration order is wrong.
        let networks: Vec<_> = self
            .power_networks
            .iter()
            .map(|(&id, arc)| (id.0 as usize, arc.clone()))
            .collect();
        let fluid_nets: Vec<_> = self
            .fluid_networks
            .iter()
            .map(|(&id, arc)| (id.0 as usize, arc.clone()))
            .collect();

        let stack_size_config: Arc<StackSizeConfig> = Arc::new(self.stack_size_config.clone());
        let slot_limit_registry: Arc<SlotLimitConfigRegistry> =
            Arc::new(self.slot_limit_registry.clone());
        let jobs: Vec<_> = wave
            .iter()
            .filter_map(|seg_id| self.segments.get(seg_id).map(|arc| (*seg_id, arc.clone())))
            .map(|(seg_id, segment_arc)| {
                let satisfactions = Arc::clone(&satisfactions);
                let power_delivered = Arc::clone(&power_delivered);
                let fluid_satisfactions = Arc::clone(&fluid_satisfactions);
                let fluid_delivered = Arc::clone(&fluid_delivered);
                let fluid_pool_drain_rates = Arc::clone(&fluid_pool_drain_rates);
                let networks = networks.clone();
                let fluid_nets = fluid_nets.clone();
                let results = Arc::clone(results);
                let stack_size_config = Arc::clone(&stack_size_config);
                let slot_limit_registry = Arc::clone(&slot_limit_registry);
                move || {
                    // Lock all power networks indexed by PowerNetworkId for correct lookup
                    let dummy_power = PowerNetwork::new();
                    let network_guards: Vec<_> = networks
                        .iter()
                        .map(|(id, arc)| (*id, arc.read().unwrap()))
                        .collect();
                    let mut network_refs: Vec<&PowerNetwork> = vec![&dummy_power; max_idx];
                    for (id, guard) in &network_guards {
                        if *id < max_idx {
                            network_refs[*id] = &**guard;
                        }
                    }

                    // Lock all fluid networks indexed by FluidNetworkId
                    let dummy_fluid = FluidNetwork::new(0);
                    let fluid_guards: Vec<_> = fluid_nets
                        .iter()
                        .map(|(id, arc)| (*id, arc.read().unwrap()))
                        .collect();
                    let mut fluid_refs: Vec<&FluidNetwork> = vec![&dummy_fluid; fluid_max_idx];
                    for (id, guard) in &fluid_guards {
                        if *id < fluid_max_idx {
                            fluid_refs[*id] = &**guard;
                        }
                    }

                    let mut segment = segment_arc.lock().unwrap();
                    let entities_to_sync = Self::prepare_and_run_segment(
                        &mut segment,
                        &satisfactions,
                        &power_delivered,
                        &network_refs,
                        &fluid_satisfactions,
                        &fluid_delivered,
                        &fluid_pool_drain_rates,
                        &fluid_refs,
                        &stack_size_config,
                        &slot_limit_registry,
                    );
                    let _span =
                        trace_span!("sync_results_insert", segment = seg_id.idx()).entered();
                    results.lock().unwrap().insert(seg_id, entities_to_sync);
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
    ///
    /// The `fluid_networks` slice contains shared references to fluid networks for
    /// post-run online/offline reporting. Producer drain is handled separately
    /// in the deterministic `fluid_flow_phase`.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_and_run_segment(
        segment: &mut Segment,
        satisfactions: &[u64],
        power_delivered: &[u64],
        networks: &[&PowerNetwork],
        fluid_satisfactions: &[u64],
        fluid_delivered: &[u64],
        fluid_pool_drain_rates: &[u64],
        fluid_networks: &[&FluidNetwork],
        stack_size_config: &StackSizeConfig,
        slot_limit_registry: &SlotLimitConfigRegistry,
    ) -> EntitiesToSync {
        // Power setup
        segment.set_network_satisfactions(satisfactions);
        segment.set_network_power_delivered(power_delivered);

        let woken = segment
            .power_buffers_mut()
            .fill_station_buffers(satisfactions);
        for consumer in woken {
            let crate::power::PowerConsumerType::Station(station_id) = consumer;
            segment.wake_station(station_id);
        }

        // Fluid setup
        segment.set_fluid_satisfactions(fluid_satisfactions);
        segment.set_fluid_delivered(fluid_delivered);
        segment.set_fluid_pool_drain_rates(fluid_pool_drain_rates);

        // Run segment (consumer buffers are flushed lazily when factories wake)
        // Producer drain is handled in fluid_flow_phase after all segments run.
        let entities = segment.run(networks, stack_size_config, slot_limit_registry);

        // Process deferred fluid reports (online/offline)
        let fluid_reports = segment.drain_fluid_reports();
        for report in fluid_reports {
            if let Some(network) = fluid_networks.get(report.network_id.0 as usize) {
                use super::segment::FluidReportKind;
                match report.kind {
                    FluidReportKind::ConsumptionOnline => {
                        network.report_consumption_online(report.rate);
                    }
                    FluidReportKind::ConsumptionOffline => {
                        network.report_consumption_offline(report.rate);
                    }
                    FluidReportKind::ProductionOnline => {
                        network.report_production_online(report.rate);
                    }
                    FluidReportKind::ProductionOffline => {
                        network.report_production_offline(report.rate);
                    }
                }
            }
        }

        entities
    }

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
