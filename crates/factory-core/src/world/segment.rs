use crate::drone::messages::{
    CapacityUpdate, DemandRequest, DispatchFailure, DispatchFailureReason,
};
use crate::drone::station::StationConfig;
use crate::drone::{DroneQueues, PendingRequest, SegmentStationArrays};
use crate::execution::{
    BatchExecutionMetrics, BatchGroup, BatchLayer, BatchLocation, BatchSchedule, BatchStep,
    BatchType, BufferedNodeId, ExecutionStep, LayerStep, SccBlock, partition_into_batches,
};
pub use crate::logistics::StorageId;
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::buffer::{BufferRef, ConnectionBufferArrays};
use crate::logistics::{
    Belt, BeltEndpoints, BeltId, BeltSleepArrays, RouterArrays, RouterId, Storage,
};
use crate::power::{PowerNetwork, PowerNetworkId, StationPowerBuffers};
use crate::production::{FactoryArrays, FactoryId};
use crate::world::graph::{GraphEdge, GraphNode};
pub use factory_types::NodeId;
use factory_types::{
    Coordinates, DroneNetworkId, GlobalStationId, ItemType, RequestId, SegmentId,
    SegmentLocalStationId, StationSlotId, Ticks,
};
use std::collections::{HashMap, HashSet};
use tracing::trace_span;

mod batch_exec;
mod graph_algorithms;
mod scalar_exec;
mod topology;
use graph_algorithms::{SccAnalysis, analyze_scc_dag, tarjan_scc};

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    /// This segment's ID (for GlobalStationId construction).
    id: SegmentId,
    /// Belts in this segment. Belts are AoS since it's a factorio-style implementation.
    pub(super) belts: Vec<Belt>,
    /// Storages in this segment.
    pub(super) storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    pub(super) router_arrays: RouterArrays,
    /// Segment-local power buffers for all power consumers.
    pub(super) power_buffers: StationPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    pub(super) factory_arrays: FactoryArrays,
    /// Unified connection buffer arrays for all belt endpoints.
    pub(super) connection_buffers: ConnectionBufferArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    pub(super) belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    pub(super) current_tick: Ticks,

    // === Execution Order ===
    /// Pre-computed topological execution order (sources first, sinks last).
    /// Used for building batch schedule.
    pub(super) execution_order: Vec<ExecutionStep>,
    /// If true, execution_order needs to be recomputed (topology changed).
    pub(super) order_dirty: bool,

    // === Segment-Local Drone Logistics (for parallel execution) ===
    /// Segment-local station storage (for parallel drone logistics).
    station_arrays: SegmentStationArrays,
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    pending_requests: HashMap<RequestId, PendingRequest>,

    // === Batch Execution ===
    /// Pre-computed batch schedule for grouping independent components.
    /// Rebuilt when topology changes (alongside execution_order).
    pub(super) batch_schedule: BatchSchedule,
    /// Accumulated metrics for batch execution (reset manually or per-run).
    pub(super) batch_metrics: BatchExecutionMetrics,
    /// Pre-computed upstream belts for each factory (edges where to.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    pub(super) factory_to_upstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed downstream belts for each factory (edges where from.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    pub(super) factory_to_downstream_belts: Vec<Vec<BeltId>>,

    // === Power Satisfaction ===
    /// Cached network satisfaction ratios (0-1024), indexed by PowerNetworkId.
    /// Updated by World before each run() call.
    pub(super) network_satisfactions: Vec<u64>,
    /// Cumulative power delivered per network at current tick.
    /// Indexed by PowerNetworkId. Updated by World before each run() call.
    pub(super) network_power_delivered: Vec<u64>,

    // === Unified Graph Representation ===
    /// Unified graph edges including router connections.
    /// This is the primary source of truth for topology; edges and router belt lists
    /// are derived caches.
    pub(super) graph_edges: Vec<GraphEdge>,
    /// Maps belt ID to graph edge index for O(1) lookup.
    pub(super) belt_to_graph_edge: HashMap<BeltId, usize>,
    /// Maps station slot to execution order index for O(1) wake bitmap lookup.
    pub(super) station_slot_to_order_index: HashMap<(GlobalStationId, StationSlotId), usize>,
    /// Precomputed input belts for each station slot (belts that feed into slot).
    pub(super) station_slot_input_belts: HashMap<(GlobalStationId, StationSlotId), Vec<BeltId>>,
    /// Precomputed output belts for each station slot (belts that slot feeds into).
    pub(super) station_slot_output_belts: HashMap<(GlobalStationId, StationSlotId), Vec<BeltId>>,

    // === Router Belt Endpoint Overrides ===
    /// Explicit source nodes for router input belts (from RouterEdgeSpec).
    /// Used when belts don't appear in regular edges.
    router_belt_sources: HashMap<BeltId, GraphNode>,
    /// Explicit destination nodes for router output belts (from RouterEdgeSpec).
    /// Used when belts don't appear in regular edges.
    router_belt_destinations: HashMap<BeltId, GraphNode>,

    // === Compiled Execution State ===
    /// State for compiled (mega-factory) execution mode.
    /// When Some, segment is in compiled mode and skips intermediate factory execution.
    compiled_state: Option<super::compiled_state::CompiledSegmentState>,
}

impl PartialEq for Segment {
    fn eq(&self, other: &Self) -> bool {
        // Compare core execution state (functionally identical)
        // Skip derived/cached data like indices, order, batch schedules, etc.
        // Note: We skip comparing id because two segments can be functionally
        // identical even with different IDs (used for determinism testing)

        // Core time
        self.current_tick == other.current_tick

            // Primary state: belts and storages
            && self.belts == other.belts
            && self.storages == other.storages

            // SoA execution state
            && self.factory_arrays == other.factory_arrays
            && self.router_arrays == other.router_arrays
            && self.belt_sleep_arrays == other.belt_sleep_arrays

            // Connection buffers (buffered items between components)
            && self.connection_buffers == other.connection_buffers

            // Power state
            && self.power_buffers == other.power_buffers
            && self.network_satisfactions == other.network_satisfactions
            && self.network_power_delivered == other.network_power_delivered

            // Drone logistics state
            && self.station_arrays == other.station_arrays
            && self.drone_queues == other.drone_queues
            && self.pending_requests == other.pending_requests

        // Note: We intentionally skip:
        // - execution_order, wake_bitmap, order_dirty (derived from topology)
        // - *_to_order_index maps (cached indices)
        // - batch_schedule, batch_metrics (execution optimization, not state)
        // - factory_to_upstream_belts, factory_to_downstream_belts (cached)
        // - graph_edges, belt_to_graph_edge (topology, should be same by construction)
        // - station_slot_* maps (cached topology)
        // - router_belt_sources, router_belt_destinations (cached topology)
        // - compiled_state (compilation is deterministic given same input state)
    }
}

impl Segment {
    /// Creates a new segment with an assigned ID.
    ///
    /// Factories and routers must be created with their respective arrays before calling this.
    /// The factory_arrays and router_arrays parameters should contain the execution state.
    ///
    /// The segment_id is used for constructing GlobalStationId when adding stations.
    pub fn with_id(
        segment_id: SegmentId,
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        connection_buffers: ConnectionBufferArrays,
        graph_edges: Vec<GraphEdge>,
    ) -> Self {
        // Build belt-to-graph-edge index
        let mut belt_to_graph_edge: HashMap<BeltId, usize> = HashMap::new();
        for (idx, edge) in graph_edges.iter().enumerate() {
            belt_to_graph_edge.insert(edge.belt, idx);
        }

        // Power buffers are used for stations only (factories use network satisfaction directly)
        let power_buffers = StationPowerBuffers::new();

        // Initialize belt sleep arrays from belt wake state
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for belt in &belts {
            belt_sleep_arrays.add_with_state(belt.wake_at_tick(), belt.last_computed_tick());
        }

        let mut segment = Self {
            id: segment_id,
            belts,
            storages,
            router_arrays,
            power_buffers,
            factory_arrays,
            connection_buffers,
            belt_sleep_arrays,
            current_tick: 0,
            // Execution order (will be computed below)
            execution_order: Vec::new(),
            order_dirty: true,
            // Segment-local drone logistics
            station_arrays: SegmentStationArrays::new(),
            drone_queues: DroneQueues::new(),
            pending_requests: HashMap::new(),
            // Batch execution (will be computed below alongside execution_order)
            batch_schedule: BatchSchedule::default(),
            batch_metrics: BatchExecutionMetrics::default(),
            // Factory-to-belt indices (will be computed below)
            factory_to_upstream_belts: Vec::new(),
            factory_to_downstream_belts: Vec::new(),
            // Power satisfaction (populated by World before run)
            network_satisfactions: Vec::new(),
            network_power_delivered: Vec::new(),
            // Unified graph representation
            graph_edges,
            belt_to_graph_edge,
            station_slot_to_order_index: HashMap::new(),
            station_slot_input_belts: HashMap::new(),
            station_slot_output_belts: HashMap::new(),
            // Router belt endpoint overrides (set via set_router_belt_endpoints)
            router_belt_sources: HashMap::new(),
            router_belt_destinations: HashMap::new(),
            // Compiled execution state (starts in interpreted mode)
            compiled_state: None,
        };

        // Build the initial execution order (also computes router belt membership)
        segment.recompute_execution_order();

        segment
    }

    /// Creates a new segment with a default ID of 0.
    ///
    /// For explicit segment IDs (needed for GlobalStationId construction), use `with_id`.
    pub fn new(
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        connection_buffers: ConnectionBufferArrays,
        graph_edges: Vec<GraphEdge>,
    ) -> Self {
        Self::with_id(
            SegmentId(0),
            belts,
            factory_arrays,
            router_arrays,
            storages,
            connection_buffers,
            graph_edges,
        )
    }

    /// Sets explicit source/destination nodes for router belts.
    ///
    /// This is used for belts created via RouterEdgeSpec where the non-router
    /// endpoint is known at build time but not discoverable from regular edges.
    /// After setting, triggers a rebuild of graph edges and execution order.
    pub fn set_router_belt_endpoints(
        &mut self,
        sources: HashMap<BeltId, GraphNode>,
        destinations: HashMap<BeltId, GraphNode>,
    ) {
        self.router_belt_sources = sources;
        self.router_belt_destinations = destinations;
        // Mark as dirty to trigger rebuild
        self.order_dirty = true;
        // Immediately rebuild (caller expects graph edges to be updated)
        self.recompute_execution_order();
    }

    /// Returns the number of factories in this segment.
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns a reference to the router arrays in this segment.
    pub fn router_arrays(&self) -> &RouterArrays {
        &self.router_arrays
    }

    /// Returns a mutable reference to the router arrays in this segment.
    pub fn router_arrays_mut(&mut self) -> &mut RouterArrays {
        &mut self.router_arrays
    }

    /// Returns a mutable reference to the connection buffer arrays.
    pub fn connection_buffers_mut(&mut self) -> &mut ConnectionBufferArrays {
        &mut self.connection_buffers
    }

    /// Returns a reference to the connection buffer arrays.
    pub fn connection_buffers(&self) -> &ConnectionBufferArrays {
        &self.connection_buffers
    }

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        &self.storages
    }

    /// Adds a storage container to the segment.
    ///
    /// Returns the StorageId for the newly added storage.
    /// This marks the execution order as dirty.
    pub fn add_storage(&mut self, storage: Storage) -> StorageId {
        let id = StorageId::new(self.storages.len() as u32, 0);
        self.storages.push(storage);
        self.order_dirty = true;
        id
    }

    /// Marks the execution order as dirty, requiring recomputation.
    ///
    /// This should be called after any topology changes (adding/removing nodes or edges).
    pub(crate) fn mark_order_dirty(&mut self) {
        self.order_dirty = true;
    }

    /// Begins a batched mutation transaction on this segment.
    ///
    /// Returns a mutation handle that can be used to queue additions and removals.
    /// Changes are applied atomically when `commit()` is called on the handle.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut mutation = segment.begin_mutation();
    /// let factory = mutation.add_factory(spec);
    /// let storage = mutation.add_storage(StorageSpec::new(100, 10));
    /// mutation.add_edge(PendingEdgeSpec { ... });
    /// let result = mutation.commit()?;
    /// ```
    pub fn begin_mutation(&mut self) -> super::mutation::SegmentMutation<'_> {
        super::mutation::SegmentMutation::new(self)
    }

    /// Returns a reference to the belts in this segment.
    pub fn belts(&self) -> &[Belt] {
        &self.belts
    }

    /// Returns a reference to the batch execution metrics.
    pub fn batch_metrics(&self) -> &BatchExecutionMetrics {
        &self.batch_metrics
    }

    /// Resets the batch execution metrics to zero.
    pub fn reset_batch_metrics(&mut self) {
        self.batch_metrics.reset();
    }

    /// Adds a standalone belt (for router use, without a connecting edge).
    /// Returns the belt ID.
    pub fn add_belt(&mut self, belt: Belt) -> BeltId {
        let belt_id = BeltId::new(self.belts.len() as u32, 0);
        // Extract wake state before moving belt
        let wake_at_tick = belt.wake_at_tick();
        let last_computed_tick = belt.last_computed_tick();
        self.belts.push(belt);
        self.belt_sleep_arrays
            .add_with_state(wake_at_tick, last_computed_tick);
        self.order_dirty = true;
        belt_id
    }

    /// Adds a GraphEdge for a belt that already exists in the segment.
    ///
    /// This is the preferred method for the graph-unified model, as it directly
    /// creates a GraphEdge without going through the legacy Edge type.
    pub fn add_graph_edge(&mut self, graph_edge: GraphEdge) {
        let belt_id = graph_edge.belt;
        self.belt_to_graph_edge
            .insert(belt_id, self.graph_edges.len());
        self.graph_edges.push(graph_edge);
        self.order_dirty = true;
    }

    /// Returns a mutable reference to the belts vector.
    /// Use with caution - prefer add_belt/add_edge for proper bookkeeping.
    pub fn belts_mut(&mut self) -> &mut Vec<Belt> {
        &mut self.belts
    }

    /// Returns this segment's ID.
    pub fn id(&self) -> SegmentId {
        self.id
    }

    /// Returns a reference to the segment-local station arrays.
    pub fn station_arrays(&self) -> &SegmentStationArrays {
        &self.station_arrays
    }

    /// Returns a mutable reference to the segment-local station arrays.
    pub fn station_arrays_mut(&mut self) -> &mut SegmentStationArrays {
        &mut self.station_arrays
    }

    /// Returns a reference to the drone queues for IPC.
    pub fn drone_queues(&self) -> &DroneQueues {
        &self.drone_queues
    }

    /// Returns a mutable reference to the drone queues for IPC.
    pub fn drone_queues_mut(&mut self) -> &mut DroneQueues {
        &mut self.drone_queues
    }

    /// Returns a reference to pending logistics requests.
    pub fn pending_requests(&self) -> &HashMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    // =========================================================================
    // Compiled Execution (Mega-Factory Mode)
    // =========================================================================

    /// Returns true if the segment is currently in compiled mode.
    pub fn is_compiled(&self) -> bool {
        self.compiled_state.is_some()
    }

    /// Returns the compiled state if in compiled mode.
    pub fn compiled_state(&self) -> Option<&super::compiled_state::CompiledSegmentState> {
        self.compiled_state.as_ref()
    }

    /// Checks if the segment can be compiled.
    ///
    /// Returns Ok(()) if eligible, or Err with validation errors if not.
    pub fn can_compile(&self) -> Result<(), Vec<super::validation::ValidationError>> {
        let eligibility = super::validation::validate_compilation_eligibility(self);
        if eligibility.is_eligible {
            Ok(())
        } else {
            Err(eligibility.errors)
        }
    }

    /// Compiles the segment for optimized execution.
    ///
    /// When compiled, intermediate factories are skipped while preserving
    /// externally observable behavior. Internal state is frozen.
    ///
    /// Returns Ok(()) on success, or Err with validation errors if compilation fails.
    pub fn compile(&mut self) -> Result<(), Vec<super::validation::ValidationError>> {
        // Already compiled?
        if self.is_compiled() {
            return Ok(());
        }

        // Validate eligibility
        let eligibility = super::validation::validate_compilation_eligibility(self);
        if !eligibility.is_eligible {
            return Err(eligibility.errors);
        }

        // Snapshot factory phases
        let factory_phases = super::validation::snapshot_factory_phases(self);

        // Snapshot router state
        let router_state = super::validation::snapshot_router_state(self);

        // Get current power delivered for phase restoration
        let power_delivered_at_compile = eligibility
            .power_network_id
            .and_then(|id| self.network_power_delivered.get(id.0).copied())
            .unwrap_or(0);

        // Create compiled state
        let compiled_state = super::compiled_state::CompiledSegmentState::new(
            eligibility.power_network_id,
            eligibility.source_factories,
            eligibility.exit_factories,
            eligibility.executed_factories,
            eligibility.intermediate_factories,
            self.current_tick,
            factory_phases,
            router_state,
            power_delivered_at_compile,
            eligibility.external_outputs,
            eligibility.external_inputs,
        );

        self.compiled_state = Some(compiled_state);
        Ok(())
    }

    /// Decompiles the segment back to interpreted mode.
    ///
    /// Restores factory phases and router state, then wakes all components
    /// for the next tick.
    pub fn decompile(&mut self, reason: super::compiled_state::DecompileReason) {
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        tracing::debug!(
            tick = self.current_tick,
            reason = %reason,
            "Decompiling segment"
        );

        // Restore factory phases with power-weighted progression
        let current_power_delivered = compiled
            .power_network_id
            .and_then(|id| self.network_power_delivered.get(id.0).copied())
            .unwrap_or(0);

        // Calculate elapsed power work since compilation
        let power_delta =
            current_power_delivered.saturating_sub(compiled.power_delivered_at_compile);

        // Restore factory remaining_ticks using power-weighted progression
        for (&fid, &snapshot_remaining) in &compiled.factory_phases {
            // For now, just restore the snapshot value
            // In a full implementation, we'd apply power_delta to calculate actual progress
            self.factory_arrays
                .set_remaining_ticks_in_cycle(fid, snapshot_remaining);

            // Wake factory for next tick
            self.factory_arrays.wake(fid, self.current_tick + 1);
        }

        // Restore router state
        for (&rid, snapshot) in &compiled.router_state {
            if self.router_arrays.is_valid(rid) {
                self.router_arrays.set_rr_indices(
                    rid,
                    snapshot.input_rr_index,
                    snapshot.output_rr_index,
                );
                // Wake router for next tick
                self.router_arrays.wake(rid, self.current_tick + 1);
            }
        }

        // Wake all belts for next tick
        for belt_idx in 0..self.belts.len() {
            self.belt_sleep_arrays
                .wake(BeltId::new(belt_idx as u32, 0), self.current_tick + 1);
        }

        // Mark execution order as potentially dirty since we're resuming interpreted mode
        self.order_dirty = true;

        // Suppress unused variable warning for power_delta
        let _ = power_delta;
    }

    // =========================================================================
    // Station Management (Segment-Local Drone Logistics)
    // =========================================================================

    /// Adds a station to this segment and returns its global ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the GlobalStationId for network communication
    pub fn add_station(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
        power_network_id: Option<PowerNetworkId>,
    ) -> GlobalStationId {
        // Register station as power consumer using the segment-local index
        let local_idx = self.station_arrays.len() as u32;
        let consumer_id = self.power_buffers.add_station_consumer(
            power_network_id,
            config.energy_buffer_capacity,
            SegmentLocalStationId(local_idx),
        );

        // Add to station arrays with segment ID for GlobalStationId construction
        let local_id =
            self.station_arrays
                .add(self.id, config, coordinates, network_id, consumer_id);

        GlobalStationId {
            segment_id: self.id,
            local_id,
        }
    }

    /// Generates a new unique request ID for this segment.
    ///
    /// Uses segment ID in high bits to ensure uniqueness across segments.
    fn next_request_id(&self) -> RequestId {
        // Use segment_id in high 16 bits, counter in low 48 bits
        let counter = self.pending_requests.len() as u64;
        let id = ((self.id.0 as u64) << 48) | (counter & 0xFFFF_FFFF_FFFF);
        RequestId(id)
    }

    // =========================================================================
    // Drone Logistics - Incoming Message Draining
    // =========================================================================

    /// Processes incoming cargo deliveries from the drone network.
    ///
    /// Called at the start of each tick to receive items from completed drone trips.
    /// Wakes the station when items arrive.
    pub fn drain_incoming_cargo(&mut self) {
        for cargo in self.drone_queues.drain_incoming_cargo() {
            // Only process cargo destined for this segment
            if cargo.dest_station.segment_id != self.id {
                continue;
            }

            let local_id = cargo.dest_station.local_id;
            self.station_arrays
                .add_items(local_id, cargo.dest_slot, cargo.quantity);

            // Wake station when items arrive
            self.station_arrays.wake(local_id);
        }
    }

    /// Processes cargo pickup notifications from the drone network.
    ///
    /// Called at the start of each tick to remove items from supplier stations
    /// when flights are scheduled. This decrements the supplier's inventory and
    /// immediately broadcasts updated capacity to prevent stale cache issues.
    pub fn drain_incoming_pickups(&mut self) {
        let current_tick = self.current_tick;

        // Collect pickups first to avoid borrow conflict with broadcast
        let pickups: Vec<_> = self.drone_queues.drain_incoming_pickups().collect();

        for pickup in pickups {
            // Only process pickups for this segment
            if pickup.supplier.segment_id != self.id {
                continue;
            }

            let local_id = pickup.supplier.local_id;
            self.station_arrays
                .remove_items(local_id, pickup.slot_id, pickup.quantity);

            // Immediately broadcast updated capacity for this slot to minimize cache staleness
            self.broadcast_slot_capacity(local_id, pickup.slot_id, pickup.item_type, current_tick);
        }
    }

    /// Broadcasts capacity for a single supply slot.
    ///
    /// Used for immediate capacity updates after pickups to minimize cache staleness.
    fn broadcast_slot_capacity(
        &mut self,
        station_id: SegmentLocalStationId,
        slot_id: StationSlotId,
        item_type: ItemType,
        tick: Ticks,
    ) {
        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        let available = self
            .station_arrays
            .slot_state(station_id, slot_id)
            .map(|s| s.available_to_supply())
            .unwrap_or(0);

        // Get station config for drone parameters and push_enabled
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        // Get slot config for push_enabled
        let push_enabled = config
            .slots
            .get(slot_id.0)
            .is_some_and(|s| s.is_push_enabled());

        let available_drones = self.station_arrays.available_drones(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = self.power_buffers.buffer_level(consumer_id);

        let available_warp_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, factory_types::TransportMode::Warp);

        let update = CapacityUpdate {
            supplier: GlobalStationId {
                segment_id: self.id,
                local_id: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
            network_id,
            tick,
            push_enabled,
            available_drones,
            available_warp_drones,
            available_energy,
            drone_speed: config.regular_drones.drone_speed,
            warp_drone_speed: config.warp_drones.drone_speed,
            energy_per_distance: config.regular_drones.energy_per_distance,
            warp_energy_cost: config.warp_energy_cost,
            warp_travel_ticks: config.warp_travel_ticks,
        };

        self.drone_queues.push_capacity_update(update);
    }

    /// Processes drone return notifications.
    ///
    /// Called at the start of each tick to return drones to their owner stations.
    /// Returns the correct drone type (Regular or Warp) based on transport_mode.
    /// Wakes the station when a drone becomes available.
    pub fn drain_drone_returns(&mut self) {
        for ret in self.drone_queues.drain_incoming_drone_returns() {
            // Only process returns for this segment
            if ret.owner_station.segment_id != self.id {
                continue;
            }

            let local_id = ret.owner_station.local_id;
            self.station_arrays
                .return_drone_for_mode(local_id, ret.transport_mode);

            // Wake station - drone now available for new trips
            self.station_arrays.wake(local_id);
        }
    }

    // =========================================================================
    // Drone Logistics - Demand Request Generation (Network-Controlled Dispatch)
    // =========================================================================

    /// Generates demand requests for all demanding stations.
    ///
    /// This does NOT dispatch drones - the network decides who dispatches
    /// and notifies via DispatchNotification.
    ///
    /// For each awake station with demand slots needing items:
    /// 1. Collects demand information (item type, quantity, min_batch)
    /// 2. Reports drone/energy availability (for PULL vs PUSH decision)
    /// 3. Submits DemandRequest to network
    pub fn generate_demand_requests(&mut self) {
        let current_tick = self.current_tick;

        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);

            if !self.station_arrays.is_awake(station_id) {
                continue;
            }

            self.process_station_demand_requests(station_id, current_tick);
        }
    }

    /// Processes demand slots for a single station, generating DemandRequests.
    fn process_station_demand_requests(&mut self, station_id: SegmentLocalStationId, tick: Ticks) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };
        // Regular drone config
        let energy_per_distance = config.regular_drones.energy_per_distance;
        let drone_speed = config.regular_drones.drone_speed;
        // Warp drone config
        let warp_drone_speed = config.warp_drones.drone_speed;
        let warp_energy_cost = config.warp_energy_cost;
        let warp_travel_ticks = config.warp_travel_ticks;

        let network_id = self.station_arrays.network_id(station_id);
        let demander_coords = self.station_arrays.coordinates(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);

        // Check drone availability for both modes
        let has_available_drone = self.station_arrays.available_drones(station_id) > 0;
        let has_available_warp_drone = self
            .station_arrays
            .available_drones_for_mode(station_id, factory_types::TransportMode::Warp)
            > 0;
        let available_energy = self.power_buffers.buffer_level(consumer_id);

        // Get demand slots needing items (with min_batch from slot config)
        let demand_info = self.collect_demand_slots_with_min_batch(station_id);

        for (slot_id, item_type, needed, min_batch) in demand_info {
            // Use local cache as optimization to skip obviously-doomed requests.
            // Use find_supplier_any_dimension to include cross-dimension suppliers
            // for warp transport when no same-dimension supplier is available.
            let has_potential_supplier = self
                .drone_queues
                .supplier_cache()
                .find_supplier_any_dimension(item_type, 1, demander_coords)
                .is_some();

            if !has_potential_supplier {
                continue; // No potential supplier in local cache
            }

            // Create demand request (NO drone dispatch, NO energy deduction)
            let request_id = self.next_request_id();

            let request = DemandRequest {
                request_id,
                network_id,
                demander: GlobalStationId {
                    segment_id: self.id,
                    local_id: station_id,
                },
                demander_slot: slot_id,
                demander_coords,
                item_type,
                quantity: needed,
                min_batch,
                tick,
                has_available_drone,
                has_available_warp_drone,
                drone_speed,
                warp_drone_speed,
                energy_per_distance,
                warp_energy_cost,
                warp_travel_ticks,
                available_energy,
            };

            // Track pending request for timeout/failure handling
            self.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    consumer_id,
                    submitted_at: tick,
                },
            );

            // Submit request to drone network
            self.drone_queues.push_demand_request(request);
        }
    }

    /// Collects demand slot information including min_batch for each slot.
    fn collect_demand_slots_with_min_batch(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, ItemType, u32, u32)> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            if let Some(state) = self.station_arrays.slot_state(station_id, slot_id) {
                let needed = state.space_needed(slot_config.capacity);
                if needed > 0 {
                    slots.push((slot_id, item_type, needed, slot_config.min_batch_size));
                }
            }
        }
        slots
    }

    /// Processes incoming dispatch notifications from the network.
    ///
    /// For each notification:
    /// - If this segment is the dispatcher, try to dispatch the drone
    /// - On success: deduct energy, dispatch drone
    /// - On failure: send DispatchFailure back to network
    pub fn drain_incoming_dispatches(&mut self) {
        // Collect dispatches to process (to avoid borrow issues)
        let dispatches: Vec<_> = self.drone_queues.drain_incoming_dispatches().collect();

        for dispatch in dispatches {
            // Only process dispatches for this segment
            if dispatch.dispatcher.segment_id != self.id {
                continue;
            }

            let station_id = dispatch.dispatcher.local_id;
            let consumer_id = self.station_arrays.power_consumer_id(station_id);

            // Try to dispatch drone - fail immediately if can't
            // Check availability for the specific transport mode requested
            let available = self
                .station_arrays
                .available_drones_for_mode(station_id, dispatch.transport_mode);
            if available == 0 {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::NoDroneAvailable,
                });
                continue;
            }

            if self.power_buffers.buffer_level(consumer_id) < dispatch.energy_cost {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::InsufficientEnergy,
                });
                continue;
            }

            // Execute dispatch: deduct energy and dispatch drone
            if !self
                .power_buffers
                .consume_amount(consumer_id, dispatch.energy_cost)
            {
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::InsufficientEnergy,
                });
                continue;
            }

            // Dispatch the correct drone type based on transport mode
            if !self
                .station_arrays
                .dispatch_drone_for_mode(station_id, dispatch.transport_mode)
            {
                // Failed to dispatch drone, refund energy
                self.power_buffers
                    .add_energy(consumer_id, dispatch.energy_cost);
                self.drone_queues.push_dispatch_failure(DispatchFailure {
                    request_id: dispatch.request_id,
                    reason: DispatchFailureReason::NoDroneAvailable,
                });
                continue;
            }

            // Dispatch successful - clear pending request tracking if demander is in this segment
            if dispatch.demander.segment_id == self.id {
                self.pending_requests.remove(&dispatch.request_id);
            }
        }
    }

    // =========================================================================
    // Drone Logistics - Capacity Broadcasting
    // =========================================================================

    /// Broadcasts capacity updates for supply slots (periodic, every N ticks).
    ///
    /// Suppliers advertise their available capacity so demanders can cache it locally.
    pub fn maybe_broadcast_capacity_updates(&mut self) {
        // Tick down the countdown each call
        self.drone_queues.tick_broadcast_countdown();

        if !self.drone_queues.should_broadcast_capacity() {
            return;
        }
        self.drone_queues.reset_broadcast_countdown();

        let current_tick = self.current_tick;

        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);
            self.broadcast_station_capacity(station_id, current_tick);
        }
    }

    /// Broadcasts capacity for a single station's supply slots.
    fn broadcast_station_capacity(&mut self, station_id: SegmentLocalStationId, tick: Ticks) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };

        let coordinates = self.station_arrays.coordinates(station_id);
        let network_id = self.station_arrays.network_id(station_id);

        // Station-level info (shared across all slots)
        let available_drones = self.station_arrays.available_drones(station_id);
        let available_warp_drones = self
            .station_arrays
            .available_drones_for_mode(station_id, factory_types::TransportMode::Warp);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        let available_energy = self.power_buffers.buffer_level(consumer_id);
        // Drone configs
        let drone_speed = config.regular_drones.drone_speed;
        let warp_drone_speed = config.warp_drones.drone_speed;
        let energy_per_distance = config.regular_drones.energy_per_distance;
        let warp_energy_cost = config.warp_energy_cost;
        let warp_travel_ticks = config.warp_travel_ticks;

        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-supply slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_supply() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            let available = self
                .station_arrays
                .slot_state(station_id, slot_id)
                .map(|s| s.available_to_supply())
                .unwrap_or(0);

            let update = CapacityUpdate {
                supplier: GlobalStationId {
                    segment_id: self.id,
                    local_id: station_id,
                },
                slot_id,
                item_type,
                available,
                coordinates,
                network_id,
                tick,
                push_enabled: slot_config.is_push_enabled(),
                available_drones,
                available_warp_drones,
                available_energy,
                drone_speed,
                warp_drone_speed,
                energy_per_distance,
                warp_energy_cost,
                warp_travel_ticks,
            };

            self.drone_queues.push_capacity_update(update);
        }
    }

    /// Runs this segment for a single tick using batched execution.
    ///
    /// Execution order:
    /// 1. Check if segment should run (O(1) skip check)
    /// 2. Recompute execution order if topology changed
    /// 3. Advance global tick counter
    /// 4. Process deferred wake events → set is_awake in SoA
    /// 5. Process pending wake events → set is_awake in SoA
    /// 6. Process factory timed wakes (drain_awake_factories sets is_awake)
    /// 7. Execute components in topological layers with batching
    ///
    /// The `networks` parameter allows power-generating factories to report
    /// online/offline transitions atomically during execution.
    pub fn run(&mut self, networks: &[&PowerNetwork]) {
        let _span = trace_span!("segment_run", segment_id = self.id.0).entered();

        if self.compiled_state.is_some() {
            // Run in compiled mode
            if let Some(reason) = self.run_compiled(networks) {
                // Need to decompile
                self.decompile(reason);
                // Continue with interpreted execution for this tick
                self.run_interpreted(networks);
            }
        } else {
            // Run in interpreted mode
            self.run_interpreted(networks);
        }
    }

    /// Compiled execution mode (optimized steady-state).
    ///
    /// In compiled mode, only executed factories run (sources, exits, power generators).
    /// Intermediate factories and routers are skipped; their state is frozen.
    ///
    /// External I/O is processed directly with storage (bypassing belts).
    ///
    /// Returns Some(reason) if decompilation is needed, None if execution succeeded.
    fn run_compiled(
        &mut self,
        networks: &[&PowerNetwork],
    ) -> Option<super::compiled_state::DecompileReason> {
        let _phase = tracing::trace_span!("run_compiled").entered();

        let compiled = self.compiled_state.as_ref()?;

        // 1. Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);

        // 2. Check power satisfaction
        let satisfaction = if let Some(network_id) = compiled.power_network_id {
            let sat = self
                .network_satisfactions
                .get(network_id.0)
                .copied()
                .unwrap_or(0);

            if sat == 0 {
                return Some(super::compiled_state::DecompileReason::NoPower);
            }
            sat
        } else {
            1024 // Full satisfaction if no power network
        };

        // Clone data needed for execution to avoid borrow issues
        let executed_factories: Vec<FactoryId> = compiled.executed_factories.clone();
        let external_outputs = compiled.external_outputs.clone();

        // Suppress unused variable warnings (networks used for power_delivered in future)
        let _ = networks;

        // 3. Execute each factory using power-scaled progression
        for &fid in &executed_factories {
            // Decrement remaining ticks (power scaling applied via satisfaction)
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);
            let ticks_to_advance = if satisfaction >= 1024 {
                1 // Full power or more
            } else if satisfaction > 0 {
                // Partial power - advance proportionally (may be 0 for low satisfaction)
                satisfaction / 1024
            } else {
                0
            };

            if remaining > 0 {
                let new_remaining = remaining.saturating_sub(ticks_to_advance.max(1));
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(fid, new_remaining);
            }

            // Check if factory completed a cycle
            let remaining = self.factory_arrays.remaining_ticks_in_cycle(fid);
            if remaining == 0 {
                // Factory completed - emit outputs directly to storage
                if let Some(outputs) = external_outputs.get(&fid) {
                    for output in outputs {
                        // Deposit items directly to storage using push()
                        // push() returns overflow count (items that didn't fit)
                        let storage = &mut self.storages[output.storage.idx()];
                        let _overflow = storage.push(output.item_type, output.quantity as u16);
                        // If storage overflows, items are lost in compiled mode
                        // TODO: Consider triggering decompile on overflow
                    }
                }

                // Start new cycle
                let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(fid);
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(fid, ticks_per_cycle);
            }
        }

        None
    }

    /// Interpreted execution mode (per-tick component execution).
    ///
    /// This is the original run() implementation, used when the segment
    /// is not compiled or has been decompiled.
    fn run_interpreted(&mut self, networks: &[&PowerNetwork]) {
        let _phase = tracing::trace_span!("run_interpreted").entered();
        // 1. Check if segment should run
        // (Skip this check for now - always run to maintain backward compatibility)

        // 2. Recompute execution order if topology changed
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // 3. Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);

        // 4. Collect components due to run this tick (clears their wake_at_tick)
        //    Work set is fixed at tick start - no mid-tick additions
        let due_factories = self.process_factory_timed_wakes();
        let due_belts = self.process_belt_timed_wakes();
        let due_routers = self.process_router_timed_wakes();

        // Track belt timed wakes for SIMD viability analysis
        self.batch_metrics.belts_timed_wakes += due_belts.len() as u64;

        // 5. Execute components using batched execution
        self.run_batched(networks, &due_factories, &due_belts, &due_routers);
    }

    fn collect_factory_belt_neighbors(&self, factory_id: FactoryId) -> (Vec<BeltId>, Vec<BeltId>) {
        let graph_node = GraphNode::Factory(factory_id);
        let mut upstream_belt_ids = Vec::new();
        let mut downstream_belt_ids = Vec::new();

        for edge in &self.graph_edges {
            if edge.to.node == graph_node {
                upstream_belt_ids.push(edge.belt);
            }
            if edge.from.node == graph_node {
                downstream_belt_ids.push(edge.belt);
            }
        }

        (upstream_belt_ids, downstream_belt_ids)
    }

    /// Wakes a graph node for a specific tick.
    ///
    /// Dispatches to the appropriate SoA arrays based on node type.
    fn wake_graph_node(&mut self, node: GraphNode, tick: Ticks) {
        match node {
            GraphNode::Factory(fid) => self.factory_arrays.wake(fid, tick),
            GraphNode::Storage(_) => {
                // Storages are passive - no wake state needed
            }
            GraphNode::Router(rid) => self.router_arrays.wake(rid, tick),
            GraphNode::StationSlot(_, _) => {
                // Station slots wake is handled separately
            }
        }
    }

    /// Wakes a station (marks as awake for current tick).
    ///
    /// Note: Station arrays still use the is_awake model (not yet migrated to wake_at_tick).
    pub fn wake_station(&mut self, station_id: SegmentLocalStationId) {
        self.station_arrays.wake(station_id);
    }

    /// Wakes all factories on a given power network for next tick.
    ///
    /// Called when a power network's satisfaction transitions from 0 to >0.
    pub fn wake_factories_on_network(&mut self, network_id: PowerNetworkId) {
        let next_tick = self.current_tick + 1;
        // Iterate over all factories and wake those on this network
        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId::new(i as u32, 0);
            // config() returns None for dead factories, so this check filters them out
            if let Some(config) = self.factory_arrays.config(fid)
                && config.network_id == Some(network_id)
            {
                self.factory_arrays.wake(fid, next_tick);
            }
        }
    }

    /// Process factory timed wakes using drain_due_factories.
    ///
    /// Returns factories with wake_at_tick <= current_tick.
    /// Uses O(n) scan over the wake_at_tick array.
    pub(super) fn process_factory_timed_wakes(&mut self) -> Vec<FactoryId> {
        let _span = trace_span!("process_factory_timed_wakes").entered();
        let current_tick = self.current_tick;
        self.factory_arrays.drain_due_factories(current_tick)
    }

    /// Process belt timed wakes using drain_due_belts.
    ///
    /// Returns belts with wake_at_tick <= current_tick.
    /// Uses O(n) linear scan over belt sleep state.
    pub(super) fn process_belt_timed_wakes(&mut self) -> Vec<BeltId> {
        let _span = trace_span!("process_belt_timed_wakes").entered();
        let current_tick = self.current_tick;
        self.belt_sleep_arrays.drain_due_belts(current_tick)
    }

    /// Process router timed wakes using drain_due_routers.
    ///
    /// Returns routers with wake_at_tick <= current_tick.
    /// Uses the wake wheel for O(k) performance in large segments.
    pub(super) fn process_router_timed_wakes(&mut self) -> Vec<RouterId> {
        let _span = trace_span!("process_router_timed_wakes").entered();
        let current_tick = self.current_tick;

        // drain_due_routers returns routers due to wake
        // Uses hybrid dispatch:
        // - n < ROUTER_WAKE_LIST_THRESHOLD: O(n) SoA scan
        // - n >= ROUTER_WAKE_LIST_THRESHOLD: O(k) wake wheel
        self.router_arrays.drain_due_routers(current_tick)
    }

    /// Returns a reference to the segment's power buffers.
    pub fn power_buffers(&self) -> &StationPowerBuffers {
        &self.power_buffers
    }

    /// Returns a mutable reference to the segment's power buffers.
    pub fn power_buffers_mut(&mut self) -> &mut StationPowerBuffers {
        &mut self.power_buffers
    }

    /// Sets the network satisfaction ratios for this segment.
    ///
    /// Called by World before each run() to cache satisfaction values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_satisfactions(&mut self, satisfactions: &[u64]) {
        self.network_satisfactions.clear();
        self.network_satisfactions.extend_from_slice(satisfactions);
    }

    /// Returns the satisfaction ratio for a factory's power network.
    ///
    /// Returns POWER_SCALE (100%) if the factory has no power requirement.
    /// A factory requires power only if `energy_per_tick > 0` AND it has a `network_id`.
    /// Fuel generators (energy_per_tick = 0, but with network_id to report power output)
    /// run at full speed regardless of network satisfaction.
    pub fn factory_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::power::POWER_SCALE;

        if let Some(config) = self.factory_arrays.config(factory_id)
            && config.energy_per_tick > 0
            && let Some(network_id) = config.network_id
        {
            return self
                .network_satisfactions
                .get(network_id.0)
                .copied()
                .unwrap_or(POWER_SCALE);
        }
        POWER_SCALE // No power requirement = 100% satisfied
    }

    /// Sets the network power_delivered values for this segment.
    ///
    /// Called by World before each run() to cache power accounting values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_power_delivered(&mut self, power_delivered: &[u64]) {
        self.network_power_delivered.clear();
        self.network_power_delivered
            .extend_from_slice(power_delivered);
    }

    /// Returns the cumulative power delivered for a factory's power network.
    ///
    /// Returns 0 if the factory has no power requirement.
    pub fn factory_power_delivered(&self, factory_id: FactoryId) -> u64 {
        if let Some(config) = self.factory_arrays.config(factory_id)
            && let Some(network_id) = config.network_id
        {
            return self
                .network_power_delivered
                .get(network_id.0)
                .copied()
                .unwrap_or(0);
        }
        0 // No power requirement = no power tracking
    }

    /// Returns a reference to the segment's factory arrays (SoA execution state).
    pub fn factory_arrays(&self) -> &FactoryArrays {
        &self.factory_arrays
    }

    /// Returns a mutable reference to the segment's factory arrays.
    pub fn factory_arrays_mut(&mut self) -> &mut FactoryArrays {
        &mut self.factory_arrays
    }

    /// Returns a reference to the segment's belt sleep arrays (SoA execution state).
    pub fn belt_sleep_arrays(&self) -> &BeltSleepArrays {
        &self.belt_sleep_arrays
    }

    /// Returns a mutable reference to the segment's belt sleep arrays.
    pub fn belt_sleep_arrays_mut(&mut self) -> &mut BeltSleepArrays {
        &mut self.belt_sleep_arrays
    }

    /// Returns the current simulation tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Sets the current tick. Used for deserialization.
    pub fn set_current_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
        // Sleep states are now serialized/deserialized, so components preserve their
        // exact state from serialization and will behave identically.
    }

    /// Check if belt has an input source (node outputs to belt).
    #[inline]
    pub fn belt_has_input(&self, belt_id: BeltId) -> bool {
        if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt_id)
            && let Some(graph_edge) = self.graph_edges.get(graph_edge_idx)
            && graph_edge.from.kind.is_output()
        {
            return true;
        }
        false
    }

    /// Check if belt has an output sink (belt outputs to node).
    #[inline]
    pub fn belt_has_output(&self, belt_id: BeltId) -> bool {
        if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt_id)
            && let Some(graph_edge) = self.graph_edges.get(graph_edge_idx)
            && graph_edge.to.kind.is_input()
        {
            return true;
        }
        false
    }

    // === Unified Graph Edge Methods ===

    /// Returns a reference to the graph edges.
    pub fn graph_edges(&self) -> &[GraphEdge] {
        &self.graph_edges
    }

    /// Returns a reference to the belt-to-graph-edge index map.
    #[cfg(test)]
    pub fn belt_to_graph_edge(&self) -> &HashMap<BeltId, usize> {
        &self.belt_to_graph_edge
    }

    // === Execution Order and Batch Schedule Methods ===

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    pub(super) fn recompute_execution_order(&mut self) {
        let _span = tracing::trace_span!("recompute_execution_order").entered();

        // Rebuild unified graph edges from current topology (edges + router arrays)
        self.build_graph_edges();

        // Refresh factory-to-belt indices (topology may have changed)
        self.compute_factory_belt_indices();

        // Refresh station slot adjacency (topology may have changed)
        self.derive_station_slot_adjacency();

        // Build adjacency list for the dependency graph
        // Vertices: all components (nodes, belts, routers)
        // Edges: dependency relationships (A -> B means A must run before B)
        let (graph, vertex_to_step, step_to_vertex) = self.build_dependency_graph();

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Single BFS traversal to compute both topological order and layer assignments
        let Some(analysis) = analyze_scc_dag(&graph, &sccs) else {
            // Empty graph - clear everything
            self.execution_order.clear();
            self.rebuild_station_slot_index();
            self.batch_schedule = BatchSchedule::default();
            self.order_dirty = false;
            return;
        };

        // Flatten SCCs using sorted order, sorting by ID within each SCC for determinism
        self.execution_order.clear();
        for &scc_idx in &analysis.sorted_sccs {
            let mut components: Vec<ExecutionStep> =
                sccs[scc_idx].iter().map(|&v| vertex_to_step[v]).collect();
            components.sort_by_key(|s| s.ordering_key());
            self.execution_order.extend(components);
        }

        // Build batch structure and get sorted execution order.
        let (batch_layers, scc_blocks, new_execution_order) =
            self.build_batch_schedule_structure(&sccs, &step_to_vertex, &analysis);

        // Apply the sorted execution order
        self.execution_order = new_execution_order;

        // Rebuild station slot index for O(1) lookup (must be after execution_order is set)
        self.rebuild_station_slot_index();

        // Build order_to_batch mapping (must be after execution_order is finalized)
        let order_to_batch =
            self.build_order_to_batch_mapping(&batch_layers, &scc_blocks, &step_to_vertex);

        // Assemble final batch schedule
        self.batch_schedule = BatchSchedule {
            layers: batch_layers,
            scc_blocks,
            order_to_batch,
        };

        self.order_dirty = false;
    }

    // === Batch Execution Schedule ===

    /// Builds the batch schedule structure using pre-computed SCC analysis.
    ///
    /// Uses the topological layers from SccAnalysis to group components and
    /// partitions them into batches that can execute together.
    ///
    /// Returns `(batch_layers, scc_blocks, new_execution_order)`.
    /// The new_execution_order is derived from sorted layer steps and aligns
    /// wake_bitmap indices with batch contiguity for optimal batching.
    ///
    /// Note: `order_to_batch` must be built AFTER applying the new execution order.
    fn build_batch_schedule_structure(
        &self,
        sccs: &[Vec<usize>],
        step_to_vertex: &HashMap<ExecutionStep, usize>,
        analysis: &SccAnalysis,
    ) -> (Vec<BatchLayer>, Vec<SccBlock>, Vec<ExecutionStep>) {
        if sccs.is_empty() {
            return (Vec::new(), Vec::new(), Vec::new());
        }

        // Use pre-computed mappings from single BFS traversal
        let vertex_to_scc = &analysis.vertex_to_scc;
        let scc_layers = &analysis.scc_layers;
        let num_layers = scc_layers.iter().copied().max().unwrap_or(0) + 1;

        // Group components by layer
        let mut layer_belts: Vec<Vec<BeltId>> = vec![vec![]; num_layers];
        let mut layer_routers: Vec<Vec<RouterId>> = vec![vec![]; num_layers];
        let mut layer_factories: Vec<Vec<FactoryId>> = vec![vec![]; num_layers];
        let mut layer_storages: Vec<Vec<StorageId>> = vec![vec![]; num_layers];
        let mut layer_step_order: Vec<Vec<LayerStep>> = vec![vec![]; num_layers];

        // Track which SCCs have been added as blocks
        let mut scc_to_block: HashMap<usize, usize> = HashMap::new();
        let mut scc_blocks: Vec<SccBlock> = Vec::new();
        // Temporary storage for SCC component IDs (for batching later)
        let mut scc_belts: Vec<Vec<BeltId>> = Vec::new();
        let mut scc_routers: Vec<Vec<RouterId>> = Vec::new();
        let mut scc_factories: Vec<Vec<FactoryId>> = Vec::new();
        let mut scc_step_order: Vec<Vec<ExecutionStep>> = Vec::new();

        for step in &self.execution_order {
            let Some(&vertex) = step_to_vertex.get(step) else {
                continue;
            };
            let scc_idx = vertex_to_scc[vertex];
            let layer_idx = scc_layers[scc_idx];

            // SCC with size > 1 becomes a single block in the layer
            if sccs[scc_idx].len() > 1 {
                let block_idx = *scc_to_block.entry(scc_idx).or_insert_with(|| {
                    let idx = scc_blocks.len();
                    scc_blocks.push(SccBlock::default());
                    scc_belts.push(Vec::new());
                    scc_routers.push(Vec::new());
                    scc_factories.push(Vec::new());
                    scc_step_order.push(Vec::new());
                    idx
                });

                // Collect component IDs for batching later
                scc_step_order[block_idx].push(*step);
                match step {
                    ExecutionStep::Belt(bid) => {
                        scc_belts[block_idx].push(*bid);
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        scc_routers[block_idx].push(*rid);
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        scc_factories[block_idx].push(*fid);
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => {
                        scc_blocks[block_idx].storages.push(*sid);
                    }
                    ExecutionStep::Node(GraphNode::StationSlot(..)) => {}
                }

                // Add SCC block reference to layer if not already there
                let layer_step = LayerStep::SccBlock(block_idx);
                if layer_step_order[layer_idx].last() != Some(&layer_step) {
                    layer_step_order[layer_idx].push(layer_step);
                }
                continue;
            }

            // Single-component SCC: add to layer for batching
            match step {
                ExecutionStep::Belt(bid) => layer_belts[layer_idx].push(*bid),
                ExecutionStep::Node(GraphNode::Router(rid)) => layer_routers[layer_idx].push(*rid),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    layer_factories[layer_idx].push(*fid)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => {
                    layer_storages[layer_idx].push(*sid)
                }
                ExecutionStep::Node(GraphNode::StationSlot(..)) => {}
            }
            layer_step_order[layer_idx].push(LayerStep::Scalar(*step));
        }

        // Build batches for SCC blocks (same approach as layers)
        // All components can batch together - racing is deterministic since components are sorted by ID
        for block_idx in 0..scc_blocks.len() {
            let belt_batches = partition_into_batches(
                &scc_belts[block_idx],
                &scc_belts[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &scc_routers[block_idx],
                &scc_routers[block_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent within SCC
            let factory_batches = if scc_factories[block_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(scc_factories[block_idx].clone())]
            };

            // Build lookup maps for sorting
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort SCC steps to group batchable components contiguously
            scc_step_order[block_idx].sort_by_key(|step| {
                Self::execution_step_sort_key(
                    step,
                    &belt_to_batch,
                    &factory_to_batch,
                    &router_to_batch,
                )
            });

            // Build SCC block steps (similar to build_layer_steps but simpler)
            let steps = self.build_scc_steps(
                &scc_step_order[block_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
            );

            scc_blocks[block_idx].belt_batches = belt_batches;
            scc_blocks[block_idx].factory_batches = factory_batches;
            scc_blocks[block_idx].router_batches = router_batches;
            scc_blocks[block_idx].steps = steps;
        }

        // Build batch layers
        // Layer step ordering: Components are reordered within each layer to maximize batching.
        // This changes execution order from the original topological sort but maintains determinism
        // since components are sorted by ID within each batch. SCC blocks execute at the end of each layer.
        let mut batch_layers = Vec::with_capacity(num_layers);
        for layer_idx in 0..num_layers {
            let belt_batches = partition_into_batches(
                &layer_belts[layer_idx],
                &layer_belts[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );
            let router_batches = partition_into_batches(
                &layer_routers[layer_idx],
                &layer_routers[layer_idx]
                    .iter()
                    .map(|&id| (id, HashSet::new()))
                    .collect(),
            );

            // Factories: assume all independent (no shared connections within a layer)
            let factory_batches = if layer_factories[layer_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(layer_factories[layer_idx].clone())]
            };

            // Build lookup maps for batch membership (needed for sorting)
            let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
            for (batch_idx, batch) in belt_batches.iter().enumerate() {
                for &bid in &batch.ids {
                    belt_to_batch.insert(bid, batch_idx);
                }
            }

            let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
            for (batch_idx, batch) in factory_batches.iter().enumerate() {
                for &fid in &batch.ids {
                    factory_to_batch.insert(fid, batch_idx);
                }
            }

            let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
            for (batch_idx, batch) in router_batches.iter().enumerate() {
                for &rid in &batch.ids {
                    router_to_batch.insert(rid, batch_idx);
                }
            }

            // Sort layer steps to group batchable components contiguously.
            // This enables batching even when execution_order interleaves different component types.
            layer_step_order[layer_idx].sort_by_key(|step| {
                Self::layer_step_sort_key(step, &belt_to_batch, &factory_to_batch, &router_to_batch)
            });

            // Convert LayerStep -> BatchStep
            let steps = self.build_layer_steps(
                &layer_step_order[layer_idx],
                &belt_batches,
                &factory_batches,
                &router_batches,
                &layer_storages[layer_idx],
            );

            batch_layers.push(BatchLayer {
                belt_batches,
                router_batches,
                factory_batches,
                storages: layer_storages[layer_idx].clone(),
                steps,
            });
        }

        // Build new execution_order from sorted layer/SCC steps.
        // This aligns wake_bitmap indices with batch contiguity for optimal batching.
        let mut new_execution_order = Vec::with_capacity(self.execution_order.len());

        for layer_steps in &layer_step_order {
            for step in layer_steps {
                match step {
                    LayerStep::Scalar(exec_step) => {
                        new_execution_order.push(*exec_step);
                    }
                    LayerStep::SccBlock(block_idx) => {
                        // Add all steps from the sorted SCC block
                        for scc_step in &scc_step_order[*block_idx] {
                            new_execution_order.push(*scc_step);
                        }
                    }
                }
            }
        }

        (batch_layers, scc_blocks, new_execution_order)
    }

    /// Computes a sort key for a LayerStep to group batchable components contiguously.
    ///
    /// Sort order: (ComponentType, BatchIndex, ComponentId)
    /// - Belts first (type 0), then Factories (1), Routers (2), Storages (3), StationSlots (4)
    /// - SCC blocks last (type 5)
    /// - Within each type, components are grouped by their batch index
    /// - Within each batch, components are sorted by ID for determinism
    fn layer_step_sort_key(
        step: &LayerStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            LayerStep::Scalar(exec) => match exec {
                ExecutionStep::Belt(bid) => {
                    let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                    (0, batch, bid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                    (1, batch, fid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                    (2, batch, rid.idx() as u64)
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
                ExecutionStep::Node(GraphNode::StationSlot(station_id, slot_idx)) => {
                    // Deterministic tie-breaker: combine segment, local station, and slot
                    let key = ((station_id.segment_id.0 as u64) << 48)
                        | ((station_id.local_id.0 as u64) << 32)
                        | (slot_idx.0 as u64);
                    (4, 0, key)
                }
            },
            LayerStep::SccBlock(idx) => (5, *idx, 0), // SCC blocks last
        }
    }

    /// Computes a sort key for an ExecutionStep (used for SCC internal batching).
    ///
    /// Same logic as `layer_step_sort_key` but operates on ExecutionStep directly.
    fn execution_step_sort_key(
        step: &ExecutionStep,
        belt_to_batch: &HashMap<BeltId, usize>,
        factory_to_batch: &HashMap<FactoryId, usize>,
        router_to_batch: &HashMap<RouterId, usize>,
    ) -> (u8, usize, u64) {
        match step {
            ExecutionStep::Belt(bid) => {
                let batch = belt_to_batch.get(bid).copied().unwrap_or(usize::MAX);
                (0, batch, bid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Factory(fid)) => {
                let batch = factory_to_batch.get(fid).copied().unwrap_or(usize::MAX);
                (1, batch, fid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Router(rid)) => {
                let batch = router_to_batch.get(rid).copied().unwrap_or(usize::MAX);
                (2, batch, rid.idx() as u64)
            }
            ExecutionStep::Node(GraphNode::Storage(sid)) => (3, 0, sid.idx() as u64),
            ExecutionStep::Node(GraphNode::StationSlot(station_id, slot_idx)) => {
                let key = ((station_id.segment_id.0 as u64) << 48)
                    | ((station_id.local_id.0 as u64) << 32)
                    | (slot_idx.0 as u64);
                (4, 0, key)
            }
        }
    }

    /// Builds batch steps for an SCC block from sorted execution steps.
    ///
    /// Similar to `build_layer_steps` but simpler - no nested SCC blocks.
    fn build_scc_steps(
        &self,
        order: &[ExecutionStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
    ) -> Vec<BatchStep> {
        // Build lookup maps
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // Classify steps
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),
            Factory(FactoryId, Option<usize>),
            Router(RouterId, Option<usize>),
            Storage(StorageId),
            Other,
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                ExecutionStep::Belt(bid) => StepKind::Belt(*bid, belt_to_batch.get(bid).copied()),
                ExecutionStep::Node(GraphNode::Factory(fid)) => {
                    StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                }
                ExecutionStep::Node(GraphNode::Router(rid)) => {
                    StepKind::Router(*rid, router_to_batch.get(rid).copied())
                }
                ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                ExecutionStep::Node(GraphNode::StationSlot(..)) => StepKind::Other,
            })
            .collect();

        // Find contiguous runs and emit batch steps
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::Other => {
                    i += 1;
                }
            }
        }

        steps
    }

    /// Converts LayerStep sequence into BatchStep sequence.
    ///
    /// Only batches **contiguous** runs of the same component type that belong
    /// to the same conflict-free batch. This preserves the stable order from
    /// execution_order - non-contiguous batch members are emitted as scalars.
    fn build_layer_steps(
        &self,
        order: &[LayerStep],
        belt_batches: &[BatchGroup<BeltId>],
        factory_batches: &[BatchGroup<FactoryId>],
        router_batches: &[BatchGroup<RouterId>],
        _storages: &[StorageId],
    ) -> Vec<BatchStep> {
        // Build lookup maps for batch membership
        let mut belt_to_batch: HashMap<BeltId, usize> = HashMap::new();
        for (batch_idx, batch) in belt_batches.iter().enumerate() {
            for &bid in &batch.ids {
                belt_to_batch.insert(bid, batch_idx);
            }
        }

        let mut factory_to_batch: HashMap<FactoryId, usize> = HashMap::new();
        for (batch_idx, batch) in factory_batches.iter().enumerate() {
            for &fid in &batch.ids {
                factory_to_batch.insert(fid, batch_idx);
            }
        }

        let mut router_to_batch: HashMap<RouterId, usize> = HashMap::new();
        for (batch_idx, batch) in router_batches.iter().enumerate() {
            for &rid in &batch.ids {
                router_to_batch.insert(rid, batch_idx);
            }
        }

        // First pass: identify contiguous runs and their batch membership
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum StepKind {
            Belt(BeltId, Option<usize>),       // (id, batch_idx)
            Factory(FactoryId, Option<usize>), // (id, batch_idx)
            Router(RouterId, Option<usize>),   // (id, batch_idx)
            Storage(StorageId),
            SccBlock(usize),
            Other,
        }

        let classified: Vec<StepKind> = order
            .iter()
            .map(|step| match step {
                LayerStep::Scalar(exec) => match exec {
                    ExecutionStep::Belt(bid) => {
                        StepKind::Belt(*bid, belt_to_batch.get(bid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Router(rid)) => {
                        StepKind::Router(*rid, router_to_batch.get(rid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Factory(fid)) => {
                        StepKind::Factory(*fid, factory_to_batch.get(fid).copied())
                    }
                    ExecutionStep::Node(GraphNode::Storage(sid)) => StepKind::Storage(*sid),
                    ExecutionStep::Node(GraphNode::StationSlot(..)) => StepKind::Other,
                },
                LayerStep::SccBlock(idx) => StepKind::SccBlock(*idx),
            })
            .collect();

        // Second pass: find contiguous runs of same batch and emit appropriately
        let mut steps = Vec::new();
        let mut i = 0;

        while i < classified.len() {
            match classified[i] {
                StepKind::Belt(bid, Some(batch_idx)) => {
                    // Look for contiguous belt steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![bid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Belt(next_bid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_bid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &belt_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::BeltBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Belt(bid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Belt(*bid)));
                            }
                        }
                    }
                }
                StepKind::Belt(bid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Belt(bid)));
                    i += 1;
                }
                StepKind::Factory(fid, Some(batch_idx)) => {
                    // Look for contiguous factory steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![fid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Factory(next_fid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_fid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &factory_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::FactoryBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Factory(fid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Factory(*fid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Factory(fid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(
                        fid,
                    ))));
                    i += 1;
                }
                StepKind::Router(rid, Some(batch_idx)) => {
                    // Look for contiguous router steps in the same batch
                    let run_start = i;
                    let mut run_ids = vec![rid];
                    i += 1;
                    while i < classified.len() {
                        if let StepKind::Router(next_rid, Some(next_batch)) = classified[i]
                            && next_batch == batch_idx
                        {
                            run_ids.push(next_rid);
                            i += 1;
                            continue;
                        }
                        break;
                    }

                    // Only emit as batch if we captured the entire batch contiguously
                    let batch = &router_batches[batch_idx];
                    if run_ids.len() == batch.ids.len() {
                        steps.push(BatchStep::RouterBatch(batch_idx));
                    } else {
                        // Emit as individual scalars to preserve order
                        for step in classified.iter().take(i).skip(run_start) {
                            if let StepKind::Router(rid, _) = step {
                                steps.push(BatchStep::Scalar(ExecutionStep::Node(
                                    GraphNode::Router(*rid),
                                )));
                            }
                        }
                    }
                }
                StepKind::Router(rid, None) => {
                    steps.push(BatchStep::Scalar(ExecutionStep::Node(GraphNode::Router(
                        rid,
                    ))));
                    i += 1;
                }
                StepKind::Storage(sid) => {
                    steps.push(BatchStep::Storage(sid));
                    i += 1;
                }
                StepKind::SccBlock(idx) => {
                    steps.push(BatchStep::SccBlock(idx));
                    i += 1;
                }
                StepKind::Other => {
                    // Skip station slots
                    i += 1;
                }
            }
        }

        steps
    }

    /// Builds the order_to_batch mapping from execution_order index to batch location.
    fn build_order_to_batch_mapping(
        &self,
        layers: &[BatchLayer],
        scc_blocks: &[SccBlock],
        _step_to_vertex: &HashMap<ExecutionStep, usize>,
    ) -> Vec<BatchLocation> {
        let mut order_to_batch = vec![BatchLocation::default(); self.execution_order.len()];

        // Build reverse lookup: step -> order index
        let mut step_to_order: HashMap<ExecutionStep, usize> = HashMap::new();
        for (idx, step) in self.execution_order.iter().enumerate() {
            step_to_order.insert(*step, idx);
        }

        // Map components in layers
        for (layer_idx, layer) in layers.iter().enumerate() {
            // Belt batches
            for (batch_idx, batch) in layer.belt_batches.iter().enumerate() {
                for (idx_in_batch, &bid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Belt(bid);
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Belt,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Factory batches
            for (batch_idx, batch) in layer.factory_batches.iter().enumerate() {
                for (idx_in_batch, &fid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Factory(fid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Factory,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Router batches
            for (batch_idx, batch) in layer.router_batches.iter().enumerate() {
                for (idx_in_batch, &rid) in batch.ids.iter().enumerate() {
                    let step = ExecutionStep::Node(GraphNode::Router(rid));
                    if let Some(&order_idx) = step_to_order.get(&step) {
                        order_to_batch[order_idx] = BatchLocation {
                            layer_idx,
                            batch_type: BatchType::Router,
                            batch_idx,
                            idx_in_batch,
                        };
                    }
                }
            }

            // Storages
            for (idx, &sid) in layer.storages.iter().enumerate() {
                let step = ExecutionStep::Node(GraphNode::Storage(sid));
                if let Some(&order_idx) = step_to_order.get(&step) {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx,
                        batch_type: BatchType::Storage,
                        batch_idx: idx,
                        idx_in_batch: 0,
                    };
                }
            }
        }

        // Map components in SCC blocks
        for (block_idx, block) in scc_blocks.iter().enumerate() {
            for (step_idx, batch_step) in block.steps.iter().enumerate() {
                if let BatchStep::Scalar(step) = batch_step
                    && let Some(&order_idx) = step_to_order.get(step)
                {
                    order_to_batch[order_idx] = BatchLocation {
                        layer_idx: usize::MAX, // SCC blocks don't have a single layer
                        batch_type: BatchType::LinearScc,
                        batch_idx: block_idx,
                        idx_in_batch: step_idx,
                    };
                }
            }
        }

        // Debug assertion: all entries should be mapped (no Unknown batch types)
        debug_assert!(
            order_to_batch
                .iter()
                .all(|loc| loc.batch_type != BatchType::Unknown),
            "build_order_to_batch_mapping: found unmapped entries in order_to_batch"
        );

        order_to_batch
    }

    /// Returns a reference to the batch schedule.
    pub fn batch_schedule(&self) -> &BatchSchedule {
        &self.batch_schedule
    }

    // === Cross-Segment Item Transfer Methods ===

    /// Accepts items from a cross-segment edge into an input connection.
    ///
    /// Called by World when transferring items from a source segment to this
    /// destination segment via a cross-segment edge.
    pub fn accept_cross_segment_input(
        &mut self,
        to_node: BufferedNodeId,
        to_input_idx: usize,
        stack: crate::logistics::Stack,
    ) {
        match to_node {
            BufferedNodeId::Factory(fid) => {
                let buffer_ids = self.factory_arrays.input_buffer_ids(fid);
                if let Some(&buffer_id) = buffer_ids.get(to_input_idx)
                    && let Some(buffer) = self.connection_buffers.get_mut(buffer_id)
                    && let Some(input_buffer) = buffer.as_input_item_mut()
                {
                    // Convert Stack to MultiStack for the buffer
                    let multi_stack = crate::logistics::MultiStack::from(stack);
                    if input_buffer.accept_stack(&multi_stack) {
                        // Wake the factory for next tick since it received input
                        self.factory_arrays.wake(fid, self.current_tick + 1);
                    }
                }
            }
            BufferedNodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.idx()) {
                    // Push items into storage
                    storage.push(stack.item_type, stack.item_count);
                }
            }
        }
    }

    /// Takes output from a node for transfer to another segment via a cross-segment edge.
    ///
    /// Called by World when collecting items from this source segment for transfer
    /// to a destination segment via a cross-segment edge.
    ///
    /// Returns `Some(stack)` if items were available, `None` otherwise.
    pub fn take_cross_segment_output(
        &mut self,
        from_node: BufferedNodeId,
        from_output_idx: usize,
    ) -> Option<crate::logistics::Stack> {
        match from_node {
            BufferedNodeId::Factory(fid) => {
                let buffer_ids = self.factory_arrays.output_buffer_ids(fid);
                if let Some(&buffer_id) = buffer_ids.get(from_output_idx)
                    && let Some(buffer) = self.connection_buffers.get_mut(buffer_id)
                    && let Some(output_buffer) = buffer.as_output_item_mut()
                    && let Some(multi_stack) = output_buffer.take_output_stack()
                {
                    // Convert MultiStack to Stack for cross-segment transfer
                    return Some(multi_stack.to_stack());
                }
                None
            }
            BufferedNodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.idx()) {
                    // Pull items from storage
                    let stack_size = 1;
                    let max_stacks = 1;
                    let stacks = storage.pull(max_stacks, stack_size);
                    if let Some(first) = stacks.into_iter().next() {
                        // Convert MultiStack to Stack for cross-segment transfer
                        return Some(first.to_stack());
                    }
                }
                None
            }
        }
    }
}

/// Gets endpoints for Storage -> Storage edge using split_at_mut.
fn storage_pair_endpoints<'a>(
    storages: &'a mut [Storage],
    from_id: StorageId,
    to_id: StorageId,
) -> BeltEndpoints<'a> {
    if from_id.idx() == to_id.idx() {
        // Same storage, can't borrow twice
        return BeltEndpoints {
            input: None,
            output: None,
        };
    }

    let (from_idx, to_idx) = (from_id.idx(), to_id.idx());
    if from_idx < to_idx {
        let (left, right) = storages.split_at_mut(to_idx);
        BeltEndpoints {
            input: left.get_mut(from_idx).map(|s| s as &mut dyn BeltSource),
            output: right.first_mut().map(|s| s as &mut dyn BeltSink),
        }
    } else {
        let (left, right) = storages.split_at_mut(from_idx);
        BeltEndpoints {
            input: right.first_mut().map(|s| s as &mut dyn BeltSource),
            output: left.get_mut(to_idx).map(|s| s as &mut dyn BeltSink),
        }
    }
}

// =============================================================================
// GraphEdge-based endpoint resolution (unified router support)
// =============================================================================

/// Simplified endpoint resolution using the shared buffer arrays.
///
/// This function resolves belt endpoints in ~15 lines instead of 200+ by using
/// the `BufferRef` stored in `GraphEdge.from_buffer` and `to_buffer`. All buffers
/// (except Storage which acts as direct source/sink) are looked up from the
/// `ConnectionBufferArrays`.
///
/// Storage nodes are special: they act as direct BeltSource/BeltSink without
/// a buffer wrapper, so they use `BufferRef::Storage(StorageId)`.
fn endpoints_for_graph_edge<'a>(
    edge: &GraphEdge,
    buffers: &'a mut ConnectionBufferArrays,
    storages: &'a mut [Storage],
) -> BeltEndpoints<'a> {
    match (edge.from_buffer, edge.to_buffer) {
        // Both in buffers - need safe pair access
        (BufferRef::Buffer(from_id), BufferRef::Buffer(to_id)) => {
            let (source, sink) = buffers.get_pair_mut(from_id, to_id);
            BeltEndpoints {
                input: source.map(|b| b as &mut dyn BeltSource),
                output: sink.map(|b| b as &mut dyn BeltSink),
            }
        }
        // Both storage - need safe pair access
        (BufferRef::Storage(from_id), BufferRef::Storage(to_id)) => {
            storage_pair_endpoints(storages, from_id, to_id)
        }
        // Buffer -> Storage - disjoint borrows
        (BufferRef::Buffer(from_id), BufferRef::Storage(to_id)) => BeltEndpoints {
            input: buffers.source_mut(from_id),
            output: storages
                .get_mut(to_id.idx())
                .map(|s| s as &mut dyn BeltSink),
        },
        // Storage -> Buffer - disjoint borrows
        (BufferRef::Storage(from_id), BufferRef::Buffer(to_id)) => BeltEndpoints {
            input: storages
                .get_mut(from_id.idx())
                .map(|s| s as &mut dyn BeltSource),
            output: buffers.sink_mut(to_id),
        },
    }
}

#[cfg(test)]
mod buffer_endpoint_tests {
    use super::*;
    use crate::logistics::{BufferRef, ConnectionBufferArrays, ConnectionBufferId, Storage};
    use crate::world::graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode};

    #[test]
    fn test_buffer_to_buffer_endpoints() {
        // Test that two buffers can be resolved via endpoints_for_graph_edge
        let mut buffers = ConnectionBufferArrays::new();
        let from_id = buffers.allocate_output_item(10, 1, None);
        let to_id = buffers.allocate_input_item(10, None);

        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Factory(FactoryId::new(1, 0));
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
            from_buffer: BufferRef::Buffer(from_id),
            to_buffer: BufferRef::Buffer(to_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages: Vec<Storage> = vec![];
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        assert!(endpoints.input.is_some(), "from_buffer should resolve");
        assert!(endpoints.output.is_some(), "to_buffer should resolve");
    }

    #[test]
    fn test_buffer_to_storage_endpoints() {
        // Test mixed buffer and storage endpoints
        let mut buffers = ConnectionBufferArrays::new();
        let from_id = buffers.allocate_output_item(10, 1, None);

        let storage_id = StorageId::new(0, 0);
        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Storage(storage_id);
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
            from_buffer: BufferRef::Buffer(from_id),
            to_buffer: BufferRef::Storage(storage_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages = vec![Storage::new(1000, 64)];
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        assert!(endpoints.input.is_some(), "buffer should resolve");
        assert!(endpoints.output.is_some(), "storage should resolve");
    }

    #[test]
    fn test_storage_to_buffer_endpoints() {
        // Test storage source to buffer sink
        let mut buffers = ConnectionBufferArrays::new();
        let to_id = buffers.allocate_input_item(10, None);

        let storage_id = StorageId::new(0, 0);
        let from_node = GraphNode::Storage(storage_id);
        let to_node = GraphNode::Factory(FactoryId::new(0, 0));
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
            from_buffer: BufferRef::Storage(storage_id),
            to_buffer: BufferRef::Buffer(to_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages = vec![Storage::new(1000, 64)];
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        assert!(endpoints.input.is_some(), "storage should resolve");
        assert!(endpoints.output.is_some(), "buffer should resolve");
    }

    #[test]
    fn test_storage_to_storage_endpoints() {
        // Test storage to storage (via split_at_mut internally)
        let buffers = ConnectionBufferArrays::new();

        let from_storage_id = StorageId::new(0, 0);
        let to_storage_id = StorageId::new(1, 0);
        let from_node = GraphNode::Storage(from_storage_id);
        let to_node = GraphNode::Storage(to_storage_id);
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
            from_buffer: BufferRef::Storage(from_storage_id),
            to_buffer: BufferRef::Storage(to_storage_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages = vec![Storage::new(1000, 64), Storage::new(1000, 64)];
        let mut buffers = buffers;
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        assert!(endpoints.input.is_some(), "from storage should resolve");
        assert!(endpoints.output.is_some(), "to storage should resolve");
    }

    #[test]
    fn test_router_buffer_endpoints() {
        // Test that router buffers resolve correctly
        let mut buffers = ConnectionBufferArrays::new();
        let from_id = buffers.allocate_output_stack();
        let to_id = buffers.allocate_input_stack();

        let from_node = GraphNode::Router(RouterId::new(0, 0));
        let to_node = GraphNode::Router(RouterId::new(1, 0));
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(
                from_node,
                GraphConnectionKind::RouterPriorityOutput,
                0,
            ),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::RouterPriorityInput, 0),
            from_buffer: BufferRef::Buffer(from_id),
            to_buffer: BufferRef::Buffer(to_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages: Vec<Storage> = vec![];
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        assert!(
            endpoints.input.is_some(),
            "router output buffer should resolve"
        );
        assert!(
            endpoints.output.is_some(),
            "router input buffer should resolve"
        );
    }

    #[test]
    fn test_invalid_buffer_id_returns_none() {
        // Test that invalid buffer IDs return None
        let mut buffers = ConnectionBufferArrays::new();
        let invalid_id = ConnectionBufferId::new(999, 0); // Non-existent

        let from_node = GraphNode::Factory(FactoryId::new(0, 0));
        let to_node = GraphNode::Factory(FactoryId::new(1, 0));
        let edge = GraphEdge {
            belt: BeltId::new(0, 0),
            from: GraphConnectionHandle::new(from_node, GraphConnectionKind::Output, 0),
            to: GraphConnectionHandle::new(to_node, GraphConnectionKind::Input, 0),
            from_buffer: BufferRef::Buffer(invalid_id),
            to_buffer: BufferRef::Buffer(invalid_id),
            wake_on_front_item: to_node,
            wake_on_back_space: from_node,
        };

        let mut storages: Vec<Storage> = vec![];
        let endpoints = endpoints_for_graph_edge(&edge, &mut buffers, &mut storages);

        // Invalid IDs should return None
        assert!(
            endpoints.input.is_none(),
            "invalid buffer ID should return None"
        );
        assert!(
            endpoints.output.is_none(),
            "invalid buffer ID should return None"
        );
    }
}
