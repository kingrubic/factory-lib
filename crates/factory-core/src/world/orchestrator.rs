//! World orchestration for multi-segment simulation.
//!
//! Contains the `World` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::config::{TransportCostConfig, TransportCostConfigRegistry};
use crate::drone::{DroneNetwork, StationInfo};
use crate::execution::ThreadPool;
use crate::fluid::{
    FactoryFluidBufferInfo, FluidNetwork, FluidNodeGraph, FluidTankArrays, PassiveFluidSourceArrays,
};
use crate::logistics::{
    MultiStack, ObservedStorageState, RouterInfo, SlotLimitConfig, SlotLimitConfigRegistry, Stack,
    StackSizeConfig,
};
use crate::power::{NetworkStats, PowerNetwork, PowerNodeGraph};
use crate::production::factory::{FactoryBufferInfo, FactoryBufferPort, FactoryStatus};
use crate::utils::WakeableArrays;
use crate::utils::dense_map::DenseMap;
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::soa_lifecycle::TombstonedArrays;
use factory_types::{
    ActivePowerBufferId, CompactEnergy, Coordinates, CyclicGeneratorId, DroneNetworkId,
    EnergyBufferId, FactoryId, FactoryRef, FluidEntityId, FluidNetworkId, FluidVolume, ItemType,
    PassiveConsumerId, PassiveGeneratorId, PowerNetworkId, PowerNodeId, PowerRole, PoweredEntityId,
    ResearchTypeId, RouterRef, SegmentId, SlotLimitConfigId, StationRef, StationSlotId, StorageRef,
    Ticks, TransportCostConfigId, TransportMode,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use tracing::info_span;

use super::drone_coord::NetworkOutputs;
use super::segment::Segment;

// CollectedPending and NetworkOutputs structs are in drone_coord.rs

/// Error for operations that address entities within segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentEntityError {
    /// The segment ID was not found.
    SegmentNotFound(SegmentId),
    /// The entity within the segment was not found (storage, factory, etc.).
    EntityNotFound,
}

impl std::fmt::Display for SegmentEntityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SegmentNotFound(id) => write!(f, "segment {:?} not found", id),
            Self::EntityNotFound => write!(f, "entity not found within segment"),
        }
    }
}

impl std::error::Error for SegmentEntityError {}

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
/// 3. Run all segments (in parallel when thread pool is available)
///
/// Uses HashMap storage for sparse/non-contiguous IDs (supports client-side
/// sync with server-assigned IDs).
pub struct World {
    pub(super) segments: HashMap<SegmentId, Arc<Mutex<Segment>>>,
    /// Cached sorted set of segment IDs (updated on add/remove).
    /// BTreeSet provides deterministic iteration order without per-tick sorting.
    pub(super) segment_ids_cache: BTreeSet<SegmentId>,
    pub(super) power_networks: DenseMap<PowerNetworkId, Arc<RwLock<PowerNetwork>>>,
    pub(super) power_node_graph: PowerNodeGraph,

    // Energy buffers (batteries) — SoA with tombstoning
    pub(super) energy_buffer_arrays: super::power_api::EnergyBufferArrays,
    /// Reverse index: which buffers are attached to each power node.
    pub(super) node_buffers: DenseMap<PowerNodeId, Vec<EnergyBufferId>>,

    // Passive consumers (always-on power drains for turrets, lights, etc.) — SoA with tombstoning
    pub(super) passive_consumer_arrays: super::power_api::PassiveConsumerArrays,
    pub(super) node_passive_consumers: DenseMap<PowerNodeId, Vec<PassiveConsumerId>>,

    // Active power buffers (charge from satisfaction, external drain API) — SoA with tombstoning
    pub(super) active_power_buffer_arrays: super::power_api::ActivePowerBufferArrays,
    pub(super) node_active_buffers: DenseMap<PowerNodeId, Vec<ActivePowerBufferId>>,

    // Passive generators (always-on power supply) — SoA with tombstoning
    pub(super) passive_generator_arrays: super::power_api::PassiveGeneratorArrays,
    pub(super) node_passive_generators: DenseMap<PowerNodeId, Vec<PassiveGeneratorId>>,

    // Cyclic generators (solar, wind, etc.) — SoA with tombstoning
    pub(super) cyclic_generator_arrays: super::power_api::CyclicGeneratorArrays,
    pub(super) node_cyclic_generators: DenseMap<PowerNodeId, Vec<CyclicGeneratorId>>,

    // Fluid networks
    pub(super) fluid_networks: DenseMap<FluidNetworkId, Arc<RwLock<FluidNetwork>>>,
    pub(super) fluid_node_graph: FluidNodeGraph,
    pub(super) fluid_tanks: FluidTankArrays,
    pub(super) fluid_sources: PassiveFluidSourceArrays,

    // Drone logistics
    pub(super) drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>,
    /// Cached mapping of drone network ID → transport cost config ID.
    /// Updated on network add and config change, avoiding per-tick mutex locks.
    network_config_ids: DenseMap<DroneNetworkId, TransportCostConfigId>,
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

    /// Accumulated research points across all segments and ticks.
    /// Merged from segment-local counters after each tick.
    /// Game code drains this via `drain_research()`.
    research_accumulator: DenseMap<ResearchTypeId, u64>,

    /// Per-research-type caps. When accumulated >= cap, factories producing
    /// that type are treated as output-blocked until the cap is raised or
    /// accumulated research is drained.
    research_caps: DenseMap<ResearchTypeId, u64>,

    /// Bitmap of blocked research type IDs (avoids per-tick allocation).
    /// 256 bits covers the full `ResearchTypeId` (u8) range.
    research_blocked_bitmap: PackedBitmap,

    // Reusable scratch buffers for fluid flow phase (avoid per-tick allocation)
    pub(super) fluid_drain_totals: Vec<u64>,
    pub(super) fluid_drain_accepted: Vec<u64>,
    pub(super) fluid_drain_remaining_total: Vec<u64>,

    // Reusable scratch buffers for surplus distribution phase
    pub(super) fluid_surplus_per_consumer: Vec<u64>,
    pub(super) fluid_surplus_consumer_counts: Vec<u32>,
    pub(super) fluid_surplus_distributed: Vec<u64>,

    // Reusable scratch buffers for per-tick fluid data collection
    pub(super) fluid_scratch_satisfactions: Vec<u64>,
    pub(super) fluid_scratch_delivered: Vec<u64>,
    pub(super) fluid_scratch_pool_drain_rates: Vec<u64>,

    // ID generation for auto-assignment (server use)
    next_segment: usize,
    pub(super) next_power_network_id: u32,
    pub(super) next_fluid_network_id: u32,
    next_drone_network_id: u32,

    /// Registered power cycles (solar, wind, etc.) indexed by `PowerCycleId.0`.
    pub(super) power_cycles: Vec<crate::power::PowerCycle>,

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
            power_networks: DenseMap::new(),
            power_node_graph: PowerNodeGraph::new(),
            energy_buffer_arrays: super::power_api::EnergyBufferArrays::new(),
            node_buffers: DenseMap::new(),
            passive_consumer_arrays: super::power_api::PassiveConsumerArrays::new(),
            node_passive_consumers: DenseMap::new(),
            active_power_buffer_arrays: super::power_api::ActivePowerBufferArrays::new(),
            node_active_buffers: DenseMap::new(),
            passive_generator_arrays: super::power_api::PassiveGeneratorArrays::new(),
            node_passive_generators: DenseMap::new(),
            cyclic_generator_arrays: super::power_api::CyclicGeneratorArrays::new(),
            node_cyclic_generators: DenseMap::new(),
            fluid_networks: DenseMap::new(),
            fluid_node_graph: FluidNodeGraph::new(),
            fluid_tanks: FluidTankArrays::new(),
            fluid_sources: PassiveFluidSourceArrays::new(),
            drone_networks: DenseMap::new(),
            network_config_ids: DenseMap::new(),
            current_tick: 0,
            stack_size_config: StackSizeConfig::default(),
            slot_limit_registry: SlotLimitConfigRegistry::with_unlimited().0,
            transport_cost_registry: TransportCostConfigRegistry::new(),
            research_accumulator: DenseMap::new(),
            research_caps: DenseMap::new(),
            research_blocked_bitmap: PackedBitmap::new(256),
            fluid_drain_totals: Vec::new(),
            fluid_drain_accepted: Vec::new(),
            fluid_drain_remaining_total: Vec::new(),
            fluid_surplus_per_consumer: Vec::new(),
            fluid_surplus_consumer_counts: Vec::new(),
            fluid_surplus_distributed: Vec::new(),
            fluid_scratch_satisfactions: Vec::new(),
            fluid_scratch_delivered: Vec::new(),
            fluid_scratch_pool_drain_rates: Vec::new(),
            next_segment: 0,
            next_power_network_id: 0,
            next_fluid_network_id: 0,
            next_drone_network_id: 0,
            power_cycles: Vec::new(),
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
                // Factories without power_node_id don't participate in the power
                // node graph. Their network_id (if any) is set directly for
                // segment-level tests that bypass World.
            }
        }

        // For factories using power_node_id (that participate in power network):
        // 1. Verify power nodes exist
        // 2. Set network_id directly on segment (before inserting, while we have mutable access)
        // 3. Register theoretical consumption/production in the network for stats reporting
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
            segment.set_factory_network(factory_id, Some(network_id));

            // Register theoretical consumption/production capacity in the network
            if let Some(config) = segment.factory_arrays().config(factory_id)
                && let Some(network_arc) = self.power_networks.get(network_id)
            {
                let mut net = network_arc.write().expect("network lock poisoned");
                match config.power_role {
                    PowerRole::Consumer { power } => net.register_consumer(power),
                    PowerRole::Producer { power } => net.register_fuel_generator(power),
                    PowerRole::None => {}
                }
            }
        }

        // Sync fluid consumer buffers so they don't backfill historical
        // fluid_delivered accumulated before this segment was added.
        // Also set network fluid types from buffer types (lazy typing).
        self.collect_fluid_delivered();
        segment.set_fluid_delivered(&self.fluid_scratch_delivered);
        {
            let mut alive_consumers = Vec::new();
            segment
                .fluid_buffers()
                .for_each_alive_consumer(|cid| alive_consumers.push(cid));
            for cid in alive_consumers {
                if let Some(network_id) = segment.fluid_buffers().consumer_network_id(cid) {
                    let delivered = self
                        .fluid_scratch_delivered
                        .get(network_id.0 as usize)
                        .copied()
                        .unwrap_or(0);
                    segment
                        .fluid_buffers_mut()
                        .set_consumer_last_observed_delivery(cid, delivered);

                    // Set network type from buffer (first attach wins, subsequent must match)
                    if let Some(network_arc) = self.fluid_networks.get(network_id) {
                        let buffer_type = segment.fluid_buffers().consumer_fluid_type(cid);
                        network_arc
                            .write()
                            .expect("network lock poisoned")
                            .set_fluid_type(buffer_type);
                    }
                }
            }
        }
        {
            let mut alive_producers = Vec::new();
            segment
                .fluid_buffers()
                .for_each_alive_producer(|pid| alive_producers.push(pid));
            for pid in alive_producers {
                if let Some(network_id) = segment.fluid_buffers().producer_network_id(pid)
                    && let Some(network_arc) = self.fluid_networks.get(network_id)
                {
                    let buffer_type = segment.fluid_buffers().producer_fluid_type(pid);
                    network_arc
                        .write()
                        .expect("network lock poisoned")
                        .set_fluid_type(buffer_type);
                }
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

    /// Returns an Arc to a segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.segments.get(&id).cloned()
    }

    /// Returns the number of segments in the world.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Returns an iterator over all segment IDs.
    pub fn segment_ids(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.segment_ids_cache.iter().copied()
    }

    /// Returns true if a segment with this ID exists.
    pub fn has_segment(&self, id: SegmentId) -> bool {
        self.segments.contains_key(&id)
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
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .factory_count(),
        )
    }

    /// Returns the number of alive belts in a segment.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .belt_count(),
        )
    }

    /// Returns the number of storages in a segment.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .storage_count(),
        )
    }

    /// Returns the number of alive routers in a segment.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segment(segment)?
                .lock()
                .expect("segment lock poisoned")
                .router_count(),
        )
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
    ) -> Result<u16, SegmentEntityError> {
        let seg = self
            .segment(factory.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(factory.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .factory_buffer_push(factory.local, port, stack)
            .ok_or(SegmentEntityError::EntityNotFound)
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
    ) -> Result<Option<Stack>, SegmentEntityError> {
        let seg = self
            .segment(factory.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(factory.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .factory_buffer_pull(factory.local, port, count)
            .ok_or(SegmentEntityError::EntityNotFound)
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
    // Storage Query & Manipulation
    // =========================================================================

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
    ) -> Result<(), SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .set_storage_mode(storage.local, mode)
            .ok_or(SegmentEntityError::EntityNotFound)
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
    ) -> Result<(), SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .set_storage_slot_limit_config_id(storage.local, config_id)
            .ok_or(SegmentEntityError::EntityNotFound)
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
    ) -> Result<Option<Stack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_set_slot(storage.local, index, stack, &self.slot_limit_registry)
            .ok_or(SegmentEntityError::EntityNotFound)
    }

    /// Removes and returns the stack at a specific slot in a storage.
    ///
    /// Returns outer `None` if the segment or storage doesn't exist.
    /// Returns inner `None` if the slot index is empty.
    pub fn storage_take_slot(
        &self,
        storage: StorageRef,
        index: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_take_slot(storage.local, index)
            .ok_or(SegmentEntityError::EntityNotFound)
    }

    /// Moves a stack from one slot to another within a storage.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_move_stack(
        &self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_move_stack(storage.local, from, to, &self.slot_limit_registry)
            .ok_or(SegmentEntityError::EntityNotFound)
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
    ) -> Result<Option<Stack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_split_stack(storage.local, from, count, to, &self.slot_limit_registry)
            .ok_or(SegmentEntityError::EntityNotFound)
    }

    /// Pushes multiple stacks into a storage. Returns any stacks that could not fit.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_push_stacks(
        &self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Result<Vec<Stack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_push_stacks(storage.local, stacks, &self.slot_limit_registry)
            .ok_or(SegmentEntityError::EntityNotFound)
    }

    /// Pulls items from a storage as stacks.
    ///
    /// Returns `None` if the segment or storage doesn't exist.
    pub fn storage_pull(
        &self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Result<Vec<MultiStack>, SegmentEntityError> {
        let seg = self
            .segment(storage.segment)
            .ok_or(SegmentEntityError::SegmentNotFound(storage.segment))?;
        let mut seg = seg.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation
            .storage_pull(storage.local, max_stacks, stack_size)
            .ok_or(SegmentEntityError::EntityNotFound)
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
        self.network_config_ids.insert(id, transport_cost_config_id);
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

    /// Sets the transport cost config ID for a drone network.
    ///
    /// This switches which config the network uses for cost calculations.
    /// Useful for upgrading a specific network to a faster config.
    ///
    /// # Panics
    ///
    /// Panics if the network ID is not found.
    pub fn set_drone_network_transport_cost_config(
        &mut self,
        network_id: DroneNetworkId,
        config_id: TransportCostConfigId,
    ) {
        self.drone_networks
            .get(network_id)
            .expect("drone network not found")
            .lock()
            .unwrap()
            .set_transport_cost_config_id(config_id);
        self.network_config_ids.insert(network_id, config_id);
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
            let mut seg = segment.lock().unwrap();
            let mut mutation = seg.begin_mutation();
            mutation.set_station_coords(station.local, coords);
        }
    }

    /// Sets the total drone count for a station.
    ///
    /// Adjusts available drones by the delta. Returns the previous total count.
    pub fn set_station_drone_count(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, crate::drone::DroneError> {
        let seg_arc = self
            .segments
            .get(&station.segment)
            .ok_or(crate::drone::DroneError::StationNotFound)?;
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation.set_station_drone_count(station.local, mode, count)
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

    /// Returns observed state of a station.
    pub fn station_info(&self, station: StationRef) -> Option<StationInfo> {
        self.segments
            .get(&station.segment)?
            .lock()
            .unwrap()
            .station_info(station.local)
    }

    /// Returns the number of stations in a segment.
    pub fn station_count(&self, segment: SegmentId) -> Option<usize> {
        Some(
            self.segments
                .get(&segment)?
                .lock()
                .unwrap()
                .drone_state()
                .station_arrays()
                .len(),
        )
    }

    /// Returns the current energy buffer level for a station.
    pub fn station_energy_level(&self, station: StationRef) -> Option<CompactEnergy> {
        self.segments
            .get(&station.segment)?
            .lock()
            .unwrap()
            .station_energy_level(station.local)
    }

    /// Returns (available, in_flight, total) drone counts for a station.
    pub fn station_drone_counts(
        &self,
        station: StationRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        self.segments
            .get(&station.segment)?
            .lock()
            .unwrap()
            .station_drone_counts(station.local, mode)
    }

    /// Adds items to a station slot. Returns new item count.
    /// Wakes the station so it can evaluate dispatch opportunities.
    pub fn station_slot_add_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        let seg = self.segments.get(&station.segment)?.clone();
        let mut seg = seg.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        mutation.station_slot_add_items(station.local, slot, quantity)
    }

    /// Removes items from a station slot. Returns number actually removed.
    /// Wakes the station so it can re-evaluate demand.
    pub fn station_slot_remove_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        let seg = self.segments.get(&station.segment)?.clone();
        let mut seg = seg.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        mutation.station_slot_remove_items(station.local, slot, quantity)
    }

    /// Increases drone count for a station. Returns new total. Wakes the station.
    pub fn add_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Option<u16> {
        let seg = self.segments.get(&station.segment)?.clone();
        let mut seg = seg.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        mutation.add_station_drones(station.local, mode, count)
    }

    /// Decreases drone count for a station. Returns new total.
    pub fn remove_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, crate::drone::DroneError> {
        let seg_arc = self
            .segments
            .get(&station.segment)
            .ok_or(crate::drone::DroneError::StationNotFound)?;
        let mut seg = seg_arc.lock().expect("segment lock poisoned");
        let mut mutation = seg.begin_mutation();
        mutation.remove_station_drones(station.local, mode, count)
    }

    /// Returns the current world tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // -------------------------------------------------------------------------
    // Research Accumulator
    // -------------------------------------------------------------------------

    /// Drains all accumulated research points, resetting the accumulator.
    ///
    /// Returns the accumulated points per research type since the last drain.
    /// If any drained types were at cap, wakes their factories.
    pub fn drain_research(&mut self) -> DenseMap<ResearchTypeId, u64> {
        // Collect types that were at cap before draining
        let mut types_to_wake: Vec<ResearchTypeId> = Vec::new();
        for (rt, &accumulated) in &self.research_accumulator {
            if let Some(&cap) = self.research_caps.get(rt)
                && accumulated >= cap
            {
                types_to_wake.push(rt);
            }
        }

        let drained = std::mem::take(&mut self.research_accumulator);

        // Wake factories for types that were at cap (now at 0)
        for rt in types_to_wake {
            self.wake_research_factories(rt);
        }

        drained
    }

    /// Returns the current accumulated research points without draining.
    pub fn research_accumulated(&self) -> &DenseMap<ResearchTypeId, u64> {
        &self.research_accumulator
    }

    /// Returns accumulated points for a specific research type.
    pub fn research_points(&self, research_type: ResearchTypeId) -> u64 {
        self.research_accumulator
            .get(research_type)
            .copied()
            .unwrap_or(0)
    }

    // -------------------------------------------------------------------------
    // Research Caps
    // -------------------------------------------------------------------------

    /// Sets a cap for a research type. When accumulated >= cap, factories
    /// producing that type are output-blocked until the cap is raised or
    /// accumulated research is drained.
    ///
    /// If the new cap is above accumulated, wakes factories for that type.
    pub fn set_research_cap(&mut self, rt: ResearchTypeId, cap: u64) {
        let accumulated = self.research_points(rt);
        let was_blocked = self
            .research_caps
            .get(rt)
            .is_some_and(|&old_cap| accumulated >= old_cap);
        self.research_caps.insert(rt, cap);
        let now_unblocked = accumulated < cap;
        if was_blocked && now_unblocked {
            self.wake_research_factories(rt);
        }
    }

    /// Removes a cap for a research type. If the type was blocked, wakes
    /// factories producing that type.
    pub fn remove_research_cap(&mut self, rt: ResearchTypeId) {
        let was_blocked = self.is_research_capped(rt);
        self.research_caps.remove(rt);
        if was_blocked {
            self.wake_research_factories(rt);
        }
    }

    /// Returns the cap for a research type, or None if uncapped.
    pub fn research_cap(&self, rt: ResearchTypeId) -> Option<u64> {
        self.research_caps.get(rt).copied()
    }

    /// Returns all research caps.
    pub fn research_caps(&self) -> &DenseMap<ResearchTypeId, u64> {
        &self.research_caps
    }

    /// Returns true if a research type is currently at or above its cap.
    pub fn is_research_capped(&self, rt: ResearchTypeId) -> bool {
        if let Some(&cap) = self.research_caps.get(rt) {
            self.research_points(rt) >= cap
        } else {
            false
        }
    }

    /// Wakes all factories across all segments that produce a specific research type.
    fn wake_research_factories(&mut self, rt: ResearchTypeId) {
        let _span = info_span!("wake_research_factories").entered();
        let next_tick = self.current_tick + 1;
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            for fid in segment.factory_arrays.alive_factories().collect::<Vec<_>>() {
                if segment.factory_arrays.config(fid).is_some_and(|c| {
                    c.research_contributions()
                        .iter()
                        .any(|contrib| contrib.research_type == rt)
                }) {
                    segment.factory_arrays.wake(fid, next_tick);
                }
            }
        }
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

        // Commit mutation while segment is locked, then drop the lock before
        // processing side effects (fluid node cleanup needs to lock segments).
        let result = {
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            let mut mutation = seg.begin_mutation();
            f(&mut mutation);
            mutation.commit(&self.slot_limit_registry)
        };

        // Resolve power_node_id for newly added factories (like insert_segment_internal does).
        // This sets network_id, registers theoretical capacity, and attaches to the node graph.
        if let Ok(ref commit_result) = result {
            let mut seg = segment_arc.lock().expect("segment lock poisoned");
            for &factory_id in commit_result.factory_id_map.values() {
                let power_info = seg.factory_arrays().config(factory_id).and_then(|config| {
                    let node_id = config.power_node_id?;
                    if config.power_role.participates() {
                        Some((node_id, config.power_role))
                    } else {
                        None
                    }
                });
                if let Some((node_id, power_role)) = power_info
                    && let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                {
                    seg.set_factory_network(factory_id, Some(network_id));
                    if let Some(network_arc) = self.power_networks.get(network_id) {
                        let mut net = network_arc.write().expect("network lock poisoned");
                        match power_role {
                            PowerRole::Consumer { power } => net.register_consumer(power),
                            PowerRole::Producer { power } => net.register_fuel_generator(power),
                            PowerRole::None => {}
                        }
                    }
                    let factory_ref = FactoryRef::new(segment, factory_id);
                    let _ = self
                        .power_node_graph
                        .attach_entity(PoweredEntityId::Factory(factory_ref), node_id);
                }
            }
            drop(seg);
        }

        // Process side effects (segment lock is released)
        if let Ok(ref commit_result) = result {
            for &(network_id, power_output) in &commit_result.power_generators_offline {
                if let Some(network_arc) = self.power_networks.get(network_id) {
                    network_arc
                        .read()
                        .expect("network lock poisoned")
                        .report_capacity_offline(power_output);
                }
            }
            for &(network_id, power) in &commit_result.power_consumers_offline {
                if let Some(network_arc) = self.power_networks.get(network_id) {
                    network_arc
                        .read()
                        .expect("network lock poisoned")
                        .report_consumer_offline(power);
                }
            }
            for &(network_id, power) in &commit_result.power_generators_removed {
                if let Some(network_arc) = self.power_networks.get(network_id) {
                    network_arc
                        .write()
                        .expect("network lock poisoned")
                        .unregister_fuel_generator(power);
                }
            }
            for &(network_id, power) in &commit_result.power_consumers_removed {
                if let Some(network_arc) = self.power_networks.get(network_id) {
                    network_arc
                        .write()
                        .expect("network lock poisoned")
                        .unregister_consumer(power);
                }
            }
            // Process fluid consumer/producer removals
            for &(network_id, rate) in &commit_result.fluid_consumers_offline {
                if let Some(network_arc) = self.fluid_networks.get(network_id) {
                    network_arc
                        .read()
                        .expect("network lock poisoned")
                        .report_consumption_offline(rate);
                }
            }
            for &(network_id, rate) in &commit_result.fluid_producers_offline {
                if let Some(network_arc) = self.fluid_networks.get(network_id) {
                    network_arc
                        .read()
                        .expect("network lock poisoned")
                        .report_production_offline(rate);
                }
            }
            // Remove producer implicit pool capacity
            for &(network_id, capacity) in &commit_result.fluid_producer_capacity_removed {
                if let Some(network_arc) = self.fluid_networks.get(network_id) {
                    network_arc
                        .write()
                        .expect("network lock poisoned")
                        .remove_tank_capacity(capacity);
                }
            }
            // Detach fluid entities from node graph and remove implicit nodes
            for &(factory_id, num_inputs, num_outputs) in
                &commit_result.fluid_port_factories_removed
            {
                let factory_ref = FactoryRef::new(segment, factory_id);
                for i in 0..num_inputs {
                    let entity = FluidEntityId::FactoryInput(factory_ref, i);
                    if let Some(node) = self.fluid_node_graph.node_for_entity(entity) {
                        let _ = self.fluid_node_graph.detach_entity(entity);
                        if self.fluid_node_graph.entities_on_node(node).is_empty() {
                            let _ = self.remove_fluid_node(node);
                        }
                    }
                }
                for i in 0..num_outputs {
                    let entity = FluidEntityId::FactoryOutput(factory_ref, i);
                    if let Some(node) = self.fluid_node_graph.node_for_entity(entity) {
                        let _ = self.fluid_node_graph.detach_entity(entity);
                        if self.fluid_node_graph.entities_on_node(node).is_empty() {
                            let _ = self.remove_fluid_node(node);
                        }
                    }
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

        // Unregister power for all factories in this segment
        {
            let segment_arc = self.segments.get(&segment).unwrap();
            let segment = segment_arc.lock().expect("segment lock poisoned");
            for i in 0..segment.factory_arrays().len() {
                let factory_id = FactoryId::new(i as u32, 0);
                if let Some(config) = segment.factory_arrays().config(factory_id)
                    && let Some(network_id) = config.network_id
                    && let Some(network_arc) = self.power_networks.get(network_id)
                {
                    // Unregister theoretical consumption/production and report
                    // offline for mid-cycle factories under a single write lock.
                    let is_online = segment.factory_arrays().is_online(factory_id);
                    let mut net = network_arc.write().expect("network lock poisoned");
                    match config.power_role {
                        PowerRole::Producer { power } => {
                            net.unregister_fuel_generator(power);
                            if is_online {
                                net.report_capacity_offline(power);
                            }
                        }
                        PowerRole::Consumer { power } => {
                            net.unregister_consumer(power);
                            if is_online {
                                net.report_consumer_offline(power);
                            }
                        }
                        PowerRole::None => {}
                    }
                }
            }

            // Report charging offline for station buffers (prevents phantom demand)
            for (network_id, charge_rate) in segment.power_buffers().online_charging_demand() {
                if let Some(network_arc) = self.power_networks.get(network_id) {
                    network_arc
                        .read()
                        .unwrap()
                        .report_consumer_offline(charge_rate);
                }
            }

            // Unregister fluid for all factories in this segment
            for i in 0..segment.factory_arrays().len() {
                let factory_id = FactoryId::new(i as u32, 0);
                let Some(config) = segment.factory_arrays().config(factory_id) else {
                    continue;
                };
                let is_online = segment.factory_arrays().is_online(factory_id);

                // Report consumer rates offline
                for (input_index, _) in config.fluid_inputs.iter().enumerate() {
                    let cid = segment.factory_arrays().fluid_consumer_ids(factory_id)[input_index];
                    if let Some(network_id) = segment.fluid_buffers().consumer_network_id(cid)
                        && is_online
                        && let Some(rate) = segment
                            .factory_arrays()
                            .fluid_consumer_rate(factory_id, input_index)
                        && rate > 0
                        && let Some(network_arc) = self.fluid_networks.get(network_id)
                    {
                        network_arc
                            .read()
                            .expect("network lock poisoned")
                            .report_consumption_offline(rate);
                    }
                }

                // Report producer rates offline and remove implicit pool capacity
                for (output_index, _) in config.fluid_outputs.iter().enumerate() {
                    let pid = segment.factory_arrays().fluid_producer_ids(factory_id)[output_index];
                    if let Some(network_id) = segment.fluid_buffers().producer_network_id(pid) {
                        // Remove implicit pool capacity (VPC)
                        let vpc = segment.fluid_buffers().producer_volume_per_cycle(pid);
                        if vpc > 0
                            && let Some(network_arc) = self.fluid_networks.get(network_id)
                        {
                            network_arc
                                .write()
                                .expect("network lock poisoned")
                                .remove_tank_capacity(vpc as FluidVolume);
                        }
                        // Report production offline if mid-cycle
                        if is_online
                            && let Some(rate) = segment
                                .factory_arrays()
                                .fluid_producer_rate(factory_id, output_index)
                            && rate > 0
                            && let Some(network_arc) = self.fluid_networks.get(network_id)
                        {
                            network_arc
                                .read()
                                .expect("network lock poisoned")
                                .report_production_offline(rate);
                        }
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
    /// After `run()`, per-tick sync bitmaps are available on each segment:
    /// - `executed_factories_bitmap()` / `executed_belts_bitmap()` / `executed_routers_bitmap()`
    /// - `satisfaction_changed_bitmap()` — factories with power or fluid satisfaction changes
    pub fn run(&mut self) {
        let _tick_span = info_span!("world_tick", tick = self.current_tick).entered();

        // Prepare per-tick sync bitmaps on all segments (clear + resize).
        // Must happen before the power/fluid phases, which set satisfaction_changed bits.
        for arc in self.segments.values() {
            arc.lock()
                .expect("segment lock poisoned")
                .prepare_sync_bitmaps();
        }

        // =====================================================================
        // PHASE 1: Power Generation & Satisfaction Calculation
        // =====================================================================
        // Single pass: wake factories on networks with increased satisfaction,
        // and set bits on each segment's satisfaction_changed bitmap for consumers
        // on networks with any change (for cache sync).
        {
            let _span = info_span!("power_phase").entered();

            // Update power cycles and collect multipliers
            let mut any_cycle_changed = false;
            for cycle in &mut self.power_cycles {
                cycle.update(self.current_tick);
                any_cycle_changed |= cycle.changed();
            }
            let cyclic_multipliers: Vec<u32> =
                self.power_cycles.iter().map(|c| c.multiplier()).collect();

            self.update_power_networks(&cyclic_multipliers, any_cycle_changed);

            let networks_to_wake: HashSet<_> = self
                .power_networks
                .iter()
                .filter(|(_, n)| {
                    n.read()
                        .expect("network lock poisoned")
                        .satisfaction_increased()
                })
                .map(|(id, _)| id)
                .collect();

            let networks_changed: HashSet<_> = self
                .power_networks
                .iter()
                .filter(|(_, n)| {
                    n.read()
                        .expect("network lock poisoned")
                        .satisfaction_changed()
                })
                .map(|(id, _)| id)
                .collect();

            if !networks_to_wake.is_empty() || !networks_changed.is_empty() {
                self.wake_and_collect_power_changes(&networks_to_wake, &networks_changed);
            }
        }

        // =====================================================================
        // PHASE 1a: Fill Active Power Buffers
        // =====================================================================
        if self.active_power_buffer_arrays.alive_count() > 0 {
            let _span = info_span!("fill_active_power_buffers").entered();
            self.fill_active_power_buffers();
        }
        self.sanity_check_power();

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
                    let n = n.read().expect("network lock poisoned");
                    n.satisfaction_increased() || n.drain_rate_became_positive()
                })
                .map(|(id, _)| id)
                .collect();

            for network_id in fluid_networks_to_wake {
                self.targeted_fluid_wake(network_id);
            }

            // Mark factories on networks with any satisfaction change (increase
            // or decrease) in the sync bitmap, so client caches resync fill rates
            // even for idle factories without wake thresholds.
            let fluid_networks_changed: Vec<_> = self
                .fluid_networks
                .iter()
                .filter(|(_, n)| {
                    n.read()
                        .expect("network lock poisoned")
                        .satisfaction_changed()
                })
                .map(|(id, _)| id)
                .collect();

            if !fluid_networks_changed.is_empty() {
                for segment_arc in self.segments.values() {
                    segment_arc
                        .lock()
                        .expect("segment lock poisoned")
                        .collect_fluid_satisfaction_changed(&fluid_networks_changed);
                }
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
        let outputs = self.run_phase2_parallel();

        // =====================================================================
        // PHASE 3: Sync Barrier
        // =====================================================================
        self.sync_drone_queues(outputs);

        self.current_tick = self.current_tick.wrapping_add(1);

        // Per-tick sync bitmaps are now available on each segment:
        // - sync_executed_factories / sync_executed_belts / sync_executed_routers
        //   (populated by drain_due_into during segment.run())
        // - sync_satisfaction_changed
        //   (populated by wake_and_collect_power_changes during Phase 1)
        //
        // Note: Both power and fluid satisfaction changes are tracked in the
        // sync_satisfaction_changed bitmap. Power changes are set by
        // wake_and_collect_power_changes (Phase 1); fluid changes are set by
        // collect_fluid_satisfaction_changed (Phase 1b).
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
    fn run_phase2_parallel(&mut self) -> NetworkOutputs {
        let _span = info_span!("phase2_parallel").entered();

        // Pre-extract pending messages before parallel execution
        let collected = self.collect_pending_from_segments();

        // Collect data needed for segment execution
        let satisfactions = self.collect_network_satisfactions();
        let max_network_id = self.power_networks.keys().map(|id| id.0).max().unwrap_or(0);

        // Collect cumulative power delivered for exact power accounting
        let current_tick = self.current_tick;
        let mut power_delivered: Vec<u64> = vec![0; max_network_id as usize + 1];
        for (id, network) in &self.power_networks {
            power_delivered[id.0 as usize] = network
                .write()
                .expect("network lock poisoned")
                .power_delivered(current_tick);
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
            *drone_result_clone.lock().expect("segment lock poisoned") = Some(result);
        }));
        drone_network_span.exit();

        // Run segment phase (uses the pool for parallel execution)
        self.run_segments_phase_parallel(&satisfactions, &power_delivered);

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
    /// Per-tick sync bitmaps are populated on each segment during execution.
    fn run_segments_phase_parallel(&mut self, satisfactions: &[u64], power_delivered: &[u64]) {
        let _span = tracing::info_span!("segments_phase_parallel").entered();

        // Collect fluid data once (into reusable scratch buffers)
        self.collect_fluid_satisfactions();
        self.collect_fluid_delivered();
        self.collect_fluid_pool_drain_rates();

        // Compute research blocked bitmap once per tick
        {
            let _span = info_span!("compute_research_blocked").entered();
            self.research_blocked_bitmap.clear();
            for (rt, &cap) in &self.research_caps {
                if self.research_accumulator.get(rt).copied().unwrap_or(0) >= cap {
                    self.research_blocked_bitmap.set(rt.0 as usize);
                }
            }
        }

        // Broadcast research blocked bitmap to all segments
        {
            let _span = info_span!("broadcast_research_blocked").entered();
            for segment_arc in self.segments.values() {
                segment_arc
                    .lock()
                    .unwrap()
                    .set_research_blocked(&self.research_blocked_bitmap);
            }
        }

        // 1. Drain incoming messages from drone networks
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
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
                &self.fluid_scratch_satisfactions,
                &self.fluid_scratch_delivered,
                &self.fluid_scratch_pool_drain_rates,
            );
        } else {
            // Lock all networks indexed by PowerNetworkId for correct O(1) lookup.
            // Factories use network_id.0 as an index into the networks slice,
            // so arbitrary HashMap iteration order would map to wrong networks.
            let dummy_power = PowerNetwork::new();
            let network_guards: Vec<_> = self
                .power_networks
                .iter()
                .map(|(id, n)| (id.0 as usize, n.read().expect("network lock poisoned")))
                .collect();
            let max_idx = satisfactions.len();
            let mut network_refs: Vec<&PowerNetwork> = vec![&dummy_power; max_idx];
            for (id, guard) in &network_guards {
                if *id < max_idx {
                    network_refs[*id] = &**guard;
                }
            }

            // Lock all fluid networks indexed by FluidNetworkId
            let dummy_fluid = FluidNetwork::new();
            let fluid_guards: Vec<_> = self
                .fluid_networks
                .iter()
                .map(|(id, n)| (id.0 as usize, n.read().expect("network lock poisoned")))
                .collect();
            let fluid_max_idx = self.fluid_scratch_satisfactions.len();
            let mut fluid_refs: Vec<&FluidNetwork> = vec![&dummy_fluid; fluid_max_idx];
            for (id, guard) in &fluid_guards {
                if *id < fluid_max_idx {
                    fluid_refs[*id] = &**guard;
                }
            }

            let slot_limit_registry = &self.slot_limit_registry;
            for seg_id in &all_segments {
                if let Some(segment_arc) = self.segments.get(seg_id) {
                    let mut segment = segment_arc.lock().expect("segment lock poisoned");
                    Self::prepare_and_run_segment(
                        &mut segment,
                        satisfactions,
                        power_delivered,
                        &network_refs,
                        &self.fluid_scratch_satisfactions,
                        &self.fluid_scratch_delivered,
                        &self.fluid_scratch_pool_drain_rates,
                        &fluid_refs,
                        &self.stack_size_config,
                        slot_limit_registry,
                    );
                }
            }
        }

        // 2b. Merge research counters from all segments
        {
            let _span = info_span!("merge_research_counters").entered();
            for segment_arc in self.segments.values() {
                let segment = segment_arc.lock().expect("segment lock poisoned");
                for (rt, &amount) in segment.research_counters() {
                    *self.research_accumulator.entry(rt).or_insert(0) += amount;
                }
            }
        }

        // 2c. Fluid flow phase (sequential, deterministic)
        self.fluid_flow_phase();

        // 2d. Distribute production surplus to consumer buffers (sequential)
        self.distribute_pool_surplus();

        // 3. Generate outgoing messages
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            segment
                .generate_demand_requests(&self.transport_cost_registry, &self.network_config_ids);
            segment.maybe_broadcast_capacity_updates();
        }
    }

    /// Runs segments in parallel using the thread pool.
    ///
    /// Each job takes read locks on all power networks for atomic fuel capacity
    /// updates. Since these are read locks, multiple segments can access the
    /// same network concurrently for atomic operations.
    ///
    /// Per-tick sync bitmaps are populated on each segment during execution.
    #[allow(clippy::too_many_arguments)]
    fn run_wave_with_pool(
        &self,
        wave: &[SegmentId],
        satisfactions: &[u64],
        power_delivered: &[u64],
        fluid_satisfactions: &[u64],
        fluid_delivered: &[u64],
        fluid_pool_drain_rates: &[u64],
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
            .map(|(id, arc)| (id.0 as usize, arc.clone()))
            .collect();
        let fluid_nets: Vec<_> = self
            .fluid_networks
            .iter()
            .map(|(id, arc)| (id.0 as usize, arc.clone()))
            .collect();

        let stack_size_config: Arc<StackSizeConfig> = Arc::new(self.stack_size_config.clone());
        let slot_limit_registry: Arc<SlotLimitConfigRegistry> =
            Arc::new(self.slot_limit_registry.clone());
        let jobs: Vec<_> = wave
            .iter()
            .filter_map(|seg_id| self.segments.get(seg_id).map(|arc| (*seg_id, arc.clone())))
            .map(|(_, segment_arc)| {
                let satisfactions = Arc::clone(&satisfactions);
                let power_delivered = Arc::clone(&power_delivered);
                let fluid_satisfactions = Arc::clone(&fluid_satisfactions);
                let fluid_delivered = Arc::clone(&fluid_delivered);
                let fluid_pool_drain_rates = Arc::clone(&fluid_pool_drain_rates);
                let networks = networks.clone();
                let fluid_nets = fluid_nets.clone();
                let stack_size_config = Arc::clone(&stack_size_config);
                let slot_limit_registry = Arc::clone(&slot_limit_registry);
                move || {
                    // Lock all power networks indexed by PowerNetworkId for correct lookup
                    let dummy_power = PowerNetwork::new();
                    let network_guards: Vec<_> = networks
                        .iter()
                        .map(|(id, arc)| (*id, arc.read().expect("network lock poisoned")))
                        .collect();
                    let mut network_refs: Vec<&PowerNetwork> = vec![&dummy_power; max_idx];
                    for (id, guard) in &network_guards {
                        if *id < max_idx {
                            network_refs[*id] = &**guard;
                        }
                    }

                    // Lock all fluid networks indexed by FluidNetworkId
                    let dummy_fluid = FluidNetwork::new();
                    let fluid_guards: Vec<_> = fluid_nets
                        .iter()
                        .map(|(id, arc)| (*id, arc.read().expect("network lock poisoned")))
                        .collect();
                    let mut fluid_refs: Vec<&FluidNetwork> = vec![&dummy_fluid; fluid_max_idx];
                    for (id, guard) in &fluid_guards {
                        if *id < fluid_max_idx {
                            fluid_refs[*id] = &**guard;
                        }
                    }

                    let mut segment = segment_arc.lock().expect("segment lock poisoned");
                    Self::prepare_and_run_segment(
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
    ) {
        // Power setup
        segment.set_network_satisfactions(satisfactions);
        segment.set_network_power_delivered(power_delivered);

        let woken = segment
            .power_buffers_mut()
            .fill_station_buffers(satisfactions, networks);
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
        // Per-tick sync bitmaps are populated during run().
        segment.run(networks, stack_size_config, slot_limit_registry);

        // Process deferred fluid reports (online/offline)
        for report in segment.fluid_reports() {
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
    }
}

// =========================================================================
// World Snapshot (Serialization / Deserialization)
// =========================================================================

impl World {
    /// Creates a serializable snapshot of the entire World state.
    ///
    /// Locks all `Arc<Mutex<T>>` / `Arc<RwLock<T>>` wrappers and clones
    /// their contents into owned values. Call during a sync barrier (no
    /// concurrent segment execution) for consistent state.
    pub fn snapshot(&self) -> super::snapshot::WorldSnapshot {
        let segments: Vec<_> = self
            .segment_ids_cache
            .iter()
            .map(|&id| {
                let seg = self.segments[&id].lock().unwrap().clone();
                (id, seg)
            })
            .collect();

        let power_networks: Vec<_> = self
            .power_networks
            .iter()
            .map(|(id, arc)| {
                let net = arc.read().unwrap().clone();
                (id, net)
            })
            .collect();

        let fluid_networks: Vec<_> = self
            .fluid_networks
            .iter()
            .map(|(id, arc)| {
                let net = arc.read().unwrap().clone();
                (id, net)
            })
            .collect();

        let drone_networks: Vec<_> = self
            .drone_networks
            .iter()
            .map(|(id, arc)| {
                let net = arc.lock().unwrap().clone();
                (id, net)
            })
            .collect();

        super::snapshot::WorldSnapshot {
            segments,
            power_networks,
            power_node_graph: self.power_node_graph.clone(),
            energy_buffer_arrays: self.energy_buffer_arrays.clone(),
            node_buffers: self.node_buffers.clone(),
            passive_consumer_arrays: self.passive_consumer_arrays.clone(),
            node_passive_consumers: self.node_passive_consumers.clone(),
            active_power_buffer_arrays: self.active_power_buffer_arrays.clone(),
            node_active_buffers: self.node_active_buffers.clone(),
            passive_generator_arrays: self.passive_generator_arrays.clone(),
            node_passive_generators: self.node_passive_generators.clone(),
            cyclic_generator_arrays: self.cyclic_generator_arrays.clone(),
            node_cyclic_generators: self.node_cyclic_generators.clone(),
            fluid_networks,
            fluid_node_graph: self.fluid_node_graph.clone(),
            fluid_tanks: self.fluid_tanks.clone(),
            fluid_sources: self.fluid_sources.clone(),
            drone_networks,
            current_tick: self.current_tick,
            stack_size_config: self.stack_size_config.clone(),
            slot_limit_registry: self.slot_limit_registry.clone(),
            transport_cost_registry: self.transport_cost_registry.clone(),
            research_accumulator: self.research_accumulator.clone(),
            research_caps: self.research_caps.clone(),
            research_blocked_bitmap: self.research_blocked_bitmap.clone(),
            power_cycles: self.power_cycles.clone(),
            next_segment: self.next_segment,
            next_power_network_id: self.next_power_network_id,
            next_fluid_network_id: self.next_fluid_network_id,
            next_drone_network_id: self.next_drone_network_id,
        }
    }

    /// Reconstructs a `World` from a deserialized snapshot.
    ///
    /// Wraps segments in `Arc<Mutex<_>>`, networks in `Arc<RwLock<_>>` /
    /// `Arc<Mutex<_>>`, and calls `rebuild_derived_state()` on each segment
    /// to reconstruct scratch/cache fields that were skipped during
    /// serialization.
    ///
    /// Uses sequential execution (single-threaded). Call
    /// [`World::set_thread_count`] afterwards if parallel execution is needed.
    pub fn from_snapshot(snapshot: super::snapshot::WorldSnapshot) -> Self {
        let mut segments = HashMap::new();
        let mut segment_ids_cache = BTreeSet::new();

        for (id, mut segment) in snapshot.segments {
            segment.rebuild_derived_state();
            segments.insert(id, Arc::new(Mutex::new(segment)));
            segment_ids_cache.insert(id);
        }

        let mut power_networks = DenseMap::new();
        for (id, network) in snapshot.power_networks {
            power_networks.insert(id, Arc::new(RwLock::new(network)));
        }

        let mut fluid_networks = DenseMap::new();
        for (id, network) in snapshot.fluid_networks {
            fluid_networks.insert(id, Arc::new(RwLock::new(network)));
        }

        let mut drone_networks = DenseMap::new();
        let mut network_config_ids = DenseMap::new();
        for (id, network) in snapshot.drone_networks {
            network_config_ids.insert(id, network.transport_cost_config_id());
            drone_networks.insert(id, Arc::new(Mutex::new(network)));
        }

        Self {
            segments,
            segment_ids_cache,
            power_networks,
            power_node_graph: snapshot.power_node_graph,
            energy_buffer_arrays: snapshot.energy_buffer_arrays,
            node_buffers: snapshot.node_buffers,
            passive_consumer_arrays: snapshot.passive_consumer_arrays,
            node_passive_consumers: snapshot.node_passive_consumers,
            active_power_buffer_arrays: snapshot.active_power_buffer_arrays,
            node_active_buffers: snapshot.node_active_buffers,
            passive_generator_arrays: snapshot.passive_generator_arrays,
            node_passive_generators: snapshot.node_passive_generators,
            cyclic_generator_arrays: snapshot.cyclic_generator_arrays,
            node_cyclic_generators: snapshot.node_cyclic_generators,
            fluid_networks,
            fluid_node_graph: snapshot.fluid_node_graph,
            fluid_tanks: snapshot.fluid_tanks,
            fluid_sources: snapshot.fluid_sources,
            drone_networks,
            network_config_ids,
            current_tick: snapshot.current_tick,
            stack_size_config: snapshot.stack_size_config,
            slot_limit_registry: snapshot.slot_limit_registry,
            transport_cost_registry: snapshot.transport_cost_registry,
            research_accumulator: snapshot.research_accumulator,
            research_caps: snapshot.research_caps,
            research_blocked_bitmap: snapshot.research_blocked_bitmap,
            fluid_drain_totals: Vec::new(),
            fluid_drain_accepted: Vec::new(),
            fluid_drain_remaining_total: Vec::new(),
            fluid_surplus_per_consumer: Vec::new(),
            fluid_surplus_consumer_counts: Vec::new(),
            fluid_surplus_distributed: Vec::new(),
            fluid_scratch_satisfactions: Vec::new(),
            fluid_scratch_delivered: Vec::new(),
            fluid_scratch_pool_drain_rates: Vec::new(),
            next_segment: snapshot.next_segment,
            next_power_network_id: snapshot.next_power_network_id,
            next_fluid_network_id: snapshot.next_fluid_network_id,
            next_drone_network_id: snapshot.next_drone_network_id,
            power_cycles: snapshot.power_cycles,
            pool: ThreadPool::new(1),
        }
    }
}

impl Default for World {
    fn default() -> Self {
        Self::new()
    }
}
