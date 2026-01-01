use crate::drone::messages::{CapacityUpdate, LogisticsRequest, LogisticsResponse};
use crate::drone::station::StationConfig;
use crate::drone::{DroneQueues, PendingRequest, SegmentStationArrays};
use crate::execution::{
    BatchExecutionMetrics, BatchGroup, BatchLayer, BatchLocation, BatchSchedule, BatchStep,
    BatchType, ComponentId, ConnectionIdentity, ExecutionStep, LayerStep, SccBlock, WakeEvent,
    WakeQueue, partition_into_batches,
};
pub use crate::logistics::StorageId;
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::{
    Belt, BeltEndpoints, BeltId, BeltSleepArrays, RouterArrays, RouterId, Storage,
};
use crate::power::{PowerNetworkId, StationPowerBuffers};
use crate::production::{FactoryArrays, FactoryId};
use crate::utils::PackedBitmap;
use crate::world::graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode};
pub use factory_types::NodeId;
use factory_types::{
    Coordinates, DroneNetworkId, Energy, GlobalStationId, ItemType, RequestId, SegmentId,
    SegmentLocalStationId, StationSlotId, Ticks,
};
use std::collections::{HashMap, HashSet};
use tracing::trace_span;

/// Points at a specific connection slot on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionKind {
    Input,
    Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnectionHandle {
    pub node: NodeId,
    pub kind: ConnectionKind,
    pub index: usize,
}

/// An edge represents a belt connecting two node connections.
#[derive(Debug, Clone)]
pub struct Edge {
    pub belt: BeltId,
    pub from: ConnectionHandle,
    pub to: ConnectionHandle,
    /// Component to wake when items arrive at belt front (downstream consumer).
    pub wake_on_front_item: ComponentId,
    /// Component to wake when space opens at belt back (upstream producer).
    pub wake_on_back_space: ComponentId,
}

impl Edge {
    /// Creates a new edge with wake targets derived from connection handles.
    pub fn new(belt: BeltId, from: ConnectionHandle, to: ConnectionHandle) -> Self {
        Self {
            belt,
            from,
            to,
            wake_on_front_item: to.node.into(),
            wake_on_back_space: from.node.into(),
        }
    }
}

/// Validates that edges don't create duplicate connections to factory buffered connections.
///
/// Each factory input/output connection can only be connected to one belt.
/// Storage containers are exempt - they can have multiple input and output edges
/// since they act as buffers that can accept items from many sources.
///
/// # Panics
/// Panics if a factory connection is used by multiple edges.
pub fn validate_edge_connections(edges: &[Edge]) {
    let mut used_outputs: HashSet<(NodeId, usize)> = HashSet::new();
    let mut used_inputs: HashSet<(NodeId, usize)> = HashSet::new();

    for edge in edges {
        // Validate output connections (skip storage - it can have multiple outputs)
        if edge.from.kind == ConnectionKind::Output
            && let NodeId::Factory(_) = edge.from.node
        {
            let output_key = (edge.from.node, edge.from.index);
            assert!(
                used_outputs.insert(output_key),
                "Duplicate output connection: {:?} output index {} is connected to multiple belts. \
                 Each factory output can only be connected to one belt.",
                edge.from.node,
                edge.from.index
            );
        }
        // Storage outputs are allowed to have multiple edges (multiple belts can pull from storage)

        // Validate input connections (skip storage - it can have multiple inputs)
        if edge.to.kind == ConnectionKind::Input
            && let NodeId::Factory(_) = edge.to.node
        {
            let input_key = (edge.to.node, edge.to.index);
            assert!(
                used_inputs.insert(input_key),
                "Duplicate input connection: {:?} input index {} is connected to multiple belts. \
                 Each factory input can only be connected to one belt.",
                edge.to.node,
                edge.to.index
            );
        }
        // Storage inputs are allowed to have multiple edges (multiple belts can feed into storage)
    }
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    /// This segment's ID (for GlobalStationId construction).
    id: SegmentId,
    /// Belts in this segment. Belts are AoS since it's a factorio-style implementation.
    belts: Vec<Belt>,
    /// Storages in this segment.
    storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    pub(super) router_arrays: RouterArrays,
    edges: Vec<Edge>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    /// Segment-local power buffers for all power consumers.
    pub(super) power_buffers: StationPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    pub(super) factory_arrays: FactoryArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    pub(super) belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    pub(super) current_tick: Ticks,
    /// Wake event queue for lazy evaluation.
    wake_queue: WakeQueue,

    // === Execution Order and Wake Tracking ===
    /// Pre-computed topological execution order (sources first, sinks last).
    /// Used for building batch schedule and indexing into wake_bitmap.
    execution_order: Vec<ExecutionStep>,
    /// Wake bitmap indexed by position in execution_order.
    /// Uses packed u64 words for cache-efficient clearing and popcount.
    pub(super) wake_bitmap: PackedBitmap,
    /// If true, execution_order needs to be recomputed (topology changed).
    pub(super) order_dirty: bool,
    /// Maps BeltId.0 to index in execution_order for O(1) lookup.
    belt_to_order_index: Vec<usize>,
    /// Maps RouterId.0 to index in execution_order for O(1) lookup.
    router_to_order_index: Vec<usize>,
    /// Maps flattened NodeId to index in execution_order for O(1) lookup.
    /// Layout: [Factory(0), Factory(1), ..., Storage(0), Storage(1), ...]
    node_to_order_index: Vec<usize>,

    // === Segment-Local Drone Logistics (for parallel execution) ===
    /// Segment-local station storage (for parallel drone logistics).
    station_arrays: SegmentStationArrays,
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    pending_requests: HashMap<RequestId, PendingRequest>,

    // === Compiled Execution (Mega-Factory Mode) ===
    /// Compiled segment state (when segment is compiled into mega-factory mode).
    /// See [`compiled_segment`](super::compiled_segment) for compilation methods.
    pub(super) compiled_state: Option<crate::execution::CompiledSegmentState>,

    // === Batch Execution ===
    /// Pre-computed batch schedule for grouping independent components.
    /// Rebuilt when topology changes (alongside execution_order).
    batch_schedule: BatchSchedule,
    /// Belts that are inputs to routers (pre-computed for O(1) lookup).
    router_input_belts: HashSet<BeltId>,
    /// Belts that are outputs of routers (pre-computed for O(1) lookup).
    router_output_belts: HashSet<BeltId>,
    /// Mapping from input belt to the router that reads from it.
    /// Used for wake routing: when items arrive at front, wake the router.
    input_belt_to_router: HashMap<BeltId, RouterId>,
    /// Mapping from output belt to the router that writes to it.
    /// Used for wake routing: when space opens at back, wake the router.
    output_belt_to_router: HashMap<BeltId, RouterId>,
    /// Accumulated metrics for batch execution (reset manually or per-run).
    batch_metrics: BatchExecutionMetrics,
    /// Pre-computed upstream belts for each factory (edges where to.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    factory_to_upstream_belts: Vec<Vec<BeltId>>,
    /// Pre-computed downstream belts for each factory (edges where from.node == Factory(id)).
    /// Indexed by FactoryId.0 for O(1) lookup, replacing O(E) edge scans.
    factory_to_downstream_belts: Vec<Vec<BeltId>>,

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
    graph_edges: Vec<GraphEdge>,
    /// Maps belt ID to graph edge index for O(1) lookup.
    belt_to_graph_edge: HashMap<BeltId, usize>,
    /// Maps station slot to execution order index for O(1) wake bitmap lookup.
    station_slot_to_order_index: HashMap<(GlobalStationId, StationSlotId), usize>,
    /// Precomputed input belts for each station slot (belts that feed into slot).
    station_slot_input_belts: HashMap<(GlobalStationId, StationSlotId), Vec<BeltId>>,
    /// Precomputed output belts for each station slot (belts that slot feeds into).
    station_slot_output_belts: HashMap<(GlobalStationId, StationSlotId), Vec<BeltId>>,

    // === Router Belt Endpoint Overrides ===
    /// Explicit source nodes for router input belts (from RouterEdgeSpec).
    /// Used when belts don't appear in regular edges.
    router_belt_sources: HashMap<BeltId, GraphNode>,
    /// Explicit destination nodes for router output belts (from RouterEdgeSpec).
    /// Used when belts don't appear in regular edges.
    router_belt_destinations: HashMap<BeltId, GraphNode>,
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
        edges: Vec<Edge>,
    ) -> Self {
        let mut belt_to_edge: HashMap<BeltId, usize> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            belt_to_edge.insert(edge.belt, idx);
        }

        // Validate edge connections (factories can only have one belt per connection)
        validate_edge_connections(&edges);

        // Power buffers are used for stations only (factories use network satisfaction directly)
        let power_buffers = StationPowerBuffers::new();

        // Initialize belt sleep arrays from belt sleep states
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for belt in &belts {
            let ss = belt.sleep_state();
            belt_sleep_arrays.add_with_state(ss.is_awake, ss.wake_at_tick, ss.last_computed_tick);
        }

        let mut segment = Self {
            id: segment_id,
            belts,
            storages,
            router_arrays,
            edges,
            belt_to_edge,
            power_buffers,
            factory_arrays,
            belt_sleep_arrays,
            current_tick: 0,
            wake_queue: WakeQueue::new(),
            // Execution order (will be computed below)
            execution_order: Vec::new(),
            wake_bitmap: PackedBitmap::default(),
            order_dirty: true,
            belt_to_order_index: Vec::new(),
            router_to_order_index: Vec::new(),
            node_to_order_index: Vec::new(),
            // Segment-local drone logistics
            station_arrays: SegmentStationArrays::new(),
            drone_queues: DroneQueues::new(),
            pending_requests: HashMap::new(),
            // Compiled execution (not compiled by default)
            compiled_state: None,
            // Batch execution (will be computed below alongside execution_order)
            batch_schedule: BatchSchedule::default(),
            router_input_belts: HashSet::new(),
            router_output_belts: HashSet::new(),
            input_belt_to_router: HashMap::new(),
            output_belt_to_router: HashMap::new(),
            batch_metrics: BatchExecutionMetrics::default(),
            // Factory-to-belt indices (will be computed below)
            factory_to_upstream_belts: Vec::new(),
            factory_to_downstream_belts: Vec::new(),
            // Power satisfaction (populated by World before run)
            network_satisfactions: Vec::new(),
            network_power_delivered: Vec::new(),
            // Unified graph representation (will be built below)
            graph_edges: Vec::new(),
            belt_to_graph_edge: HashMap::new(),
            station_slot_to_order_index: HashMap::new(),
            station_slot_input_belts: HashMap::new(),
            station_slot_output_belts: HashMap::new(),
            // Router belt endpoint overrides (set via set_router_belt_endpoints)
            router_belt_sources: HashMap::new(),
            router_belt_destinations: HashMap::new(),
        };

        // Build unified graph edges from existing edges and router connections
        segment.build_graph_edges();

        // Build the initial execution order (also computes router belt membership)
        segment.recompute_execution_order();

        segment
    }

    /// Creates a new segment with a default ID of 0.
    ///
    /// This is a backward-compatible constructor for existing code.
    /// For explicit segment IDs (needed for GlobalStationId construction), use `with_id`.
    pub fn new(
        belts: Vec<Belt>,
        factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
    ) -> Self {
        Self::with_id(
            SegmentId(0),
            belts,
            factory_arrays,
            router_arrays,
            storages,
            edges,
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

    /// Returns a reference to the edges in this segment.
    pub fn edges(&self) -> &[Edge] {
        &self.edges
    }

    /// Returns a reference to the batch execution metrics.
    pub fn batch_metrics(&self) -> &BatchExecutionMetrics {
        &self.batch_metrics
    }

    /// Resets the batch execution metrics to zero.
    pub fn reset_batch_metrics(&mut self) {
        self.batch_metrics.reset();
    }

    /// Adds an edge to the segment, connecting a belt between two nodes.
    ///
    /// Validates that the new edge doesn't create a duplicate connection to a factory
    /// buffered connection (each factory input/output can only connect to one belt).
    /// Storage connections are exempt and can have multiple edges.
    ///
    /// # Panics
    /// Panics if the new edge would create a duplicate factory connection.
    pub fn add_edge(&mut self, belt: Belt, edge: Edge) {
        // Create a temporary vec with all edges including the new one to validate
        let mut all_edges = self.edges.clone();
        all_edges.push(edge.clone());
        validate_edge_connections(&all_edges);

        // Validation passed, add the belt and edge
        let belt_id = edge.belt;
        self.belts.push(belt);

        // Add belt sleep state
        let ss = self.belts.last().unwrap().sleep_state();
        self.belt_sleep_arrays
            .add_with_state(ss.is_awake, ss.wake_at_tick, ss.last_computed_tick);

        // Add edge and update mapping
        let edge_idx = self.edges.len();
        self.edges.push(edge);
        self.belt_to_edge.insert(belt_id, edge_idx);

        // Mark execution order as dirty
        self.order_dirty = true;
    }

    /// Adds a standalone belt (for router use, without a connecting edge).
    /// Returns the belt ID.
    pub fn add_belt(&mut self, belt: Belt) -> BeltId {
        let belt_id = BeltId::new(self.belts.len() as u32, 0);
        // Extract sleep state before moving belt
        let is_awake = belt.sleep_state().is_awake;
        let wake_at_tick = belt.sleep_state().wake_at_tick;
        let last_computed_tick = belt.sleep_state().last_computed_tick;
        self.belts.push(belt);
        self.belt_sleep_arrays
            .add_with_state(is_awake, wake_at_tick, last_computed_tick);
        self.order_dirty = true;
        belt_id
    }

    /// Adds an edge for a belt that already exists in the segment.
    pub fn add_edge_for_existing_belt(&mut self, edge: Edge) {
        // Validate against existing edges
        let mut all_edges = self.edges.clone();
        all_edges.push(edge.clone());
        validate_edge_connections(&all_edges);

        let belt_id = edge.belt;
        let edge_idx = self.edges.len();
        self.edges.push(edge);
        self.belt_to_edge.insert(belt_id, edge_idx);
        self.order_dirty = true;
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

    /// Returns a mutable reference to the edges vector.
    /// Use with caution - prefer add_edge for proper bookkeeping.
    pub fn edges_mut(&mut self) -> &mut Vec<Edge> {
        &mut self.edges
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
    // See `super::compiled_segment` for: validate(), compile(), decompile(),
    // is_compiled(), compiled_state(), run_compiled(), etc.
    // =========================================================================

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
        // Register station as power consumer (uses station ID as placeholder; will be updated)
        let consumer_id = self.power_buffers.add_station_consumer(
            power_network_id,
            config.energy_buffer_capacity,
            factory_types::StationId(self.station_arrays.len()),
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
        };

        self.drone_queues.push_capacity_update(update);
    }

    /// Processes drone return notifications.
    ///
    /// Called at the start of each tick to return drones to their owner stations.
    /// Wakes the station when a drone becomes available.
    pub fn drain_drone_returns(&mut self) {
        for ret in self.drone_queues.drain_incoming_drone_returns() {
            // Only process returns for this segment
            if ret.owner_station.segment_id != self.id {
                continue;
            }

            let local_id = ret.owner_station.local_id;
            self.station_arrays.return_drone(local_id);

            // Wake station - drone now available for new trips
            self.station_arrays.wake(local_id);
        }
    }

    /// Processes logistics responses (fulfilled/rejected) from the drone network.
    ///
    /// For fulfilled requests: removes from pending tracking.
    /// For rejected requests: refunds energy and returns drone.
    pub fn drain_incoming_responses(&mut self) {
        for response in self.drone_queues.drain_incoming_responses() {
            match response {
                LogisticsResponse::Fulfilled { request_id, .. } => {
                    // Request succeeded, remove from pending tracking
                    self.pending_requests.remove(&request_id);
                }
                LogisticsResponse::Rejected {
                    request_id,
                    energy_refund,
                    ..
                } => {
                    // Look up the pending request for safe handling
                    if let Some(pending) = self.pending_requests.remove(&request_id) {
                        // Refund energy to station
                        self.power_buffers
                            .add_energy(pending.consumer_id, energy_refund);
                        // Return drone
                        self.station_arrays.return_drone(pending.station_id);
                        // Wake station to retry
                        self.station_arrays.wake(pending.station_id);
                    }
                    // If request not found, it was already handled or expired - ignore
                }
            }
        }
    }

    // =========================================================================
    // Drone Logistics - Outgoing Request Generation
    // =========================================================================

    /// Generates logistics requests for all demanding stations.
    ///
    /// For each awake station with demand slots needing items:
    /// 1. Looks up a suitable supplier from the local cache
    /// 2. Checks energy availability and deducts cost
    /// 3. Dispatches a drone and submits a request
    pub fn generate_logistics_requests(&mut self) {
        let current_tick = self.current_tick;

        // Iterate over awake stations
        for station_idx in 0..self.station_arrays.len() {
            let station_id = SegmentLocalStationId(station_idx as u32);

            if !self.station_arrays.is_awake(station_id) {
                continue;
            }

            self.process_station_demands(station_id, current_tick);
        }
    }

    /// Processes demand slots for a single station.
    fn process_station_demands(&mut self, station_id: SegmentLocalStationId, tick: Ticks) {
        let Some(config) = self.station_arrays.config(station_id) else {
            return;
        };
        let energy_per_distance = config.energy_per_distance;
        let drone_speed = config.drone_speed;

        let network_id = self.station_arrays.network_id(station_id);
        let demander_coords = self.station_arrays.coordinates(station_id);
        let consumer_id = self.station_arrays.power_consumer_id(station_id);

        // Get demand slots needing items
        let demand_info: Vec<_> = self.collect_demand_slots(station_id);

        for (slot_id, item_type, needed) in demand_info {
            // Check if we have available drones
            if self.station_arrays.available_drones(station_id) == 0 {
                break; // No more drones available
            }

            // Use local cache as optimization to avoid submitting obviously-doomed requests.
            // The network will do the authoritative matching using its own cache.
            let supplier_info = self
                .drone_queues
                .supplier_cache()
                .find_supplier(item_type, 1, demander_coords)
                .map(|(_, _, cap)| cap.available);

            let Some(available) = supplier_info else {
                continue; // No suitable supplier in local cache
            };

            // Calculate WORST-CASE energy budget (max possible trip distance).
            // Network will refund excess after matching actual supplier.
            let max_energy_budget = self.calculate_max_trip_energy(station_id);

            // Check if we can afford worst-case trip
            if self.power_buffers.buffer_level(consumer_id) < max_energy_budget {
                // Mark as waiting for power
                self.power_buffers.mark_waiting_for_power(consumer_id);
                continue;
            }

            // Pre-pay max budget and dispatch drone
            if !self
                .power_buffers
                .consume_amount(consumer_id, max_energy_budget)
            {
                continue;
            }
            if !self.station_arrays.dispatch_drone(station_id) {
                // Failed to dispatch, refund energy
                self.power_buffers
                    .add_energy(consumer_id, max_energy_budget);
                continue;
            }

            // Create request (no target_supplier - network will match)
            let request_id = self.next_request_id();
            let quantity = needed.min(available);

            let request = LogisticsRequest {
                request_id,
                network_id,
                demander: GlobalStationId {
                    segment_id: self.id,
                    local_id: station_id,
                },
                demander_slot: slot_id,
                demander_coords,
                item_type,
                quantity,
                energy_budget: max_energy_budget,
                tick,
                energy_per_distance,
                drone_speed,
            };

            // Track pending request for rejection handling
            self.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    consumer_id,
                    submitted_at: tick,
                },
            );

            // Submit request to drone network
            self.drone_queues.push_request(request);
        }
    }

    /// Collects demand slot information for a station.
    fn collect_demand_slots(
        &self,
        station_id: SegmentLocalStationId,
    ) -> Vec<(StationSlotId, factory_types::ItemType, u32)> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx);
            if let Some(state) = self.station_arrays.slot_state(station_id, slot_id) {
                let needed = state.space_needed(slot_config.capacity);
                if needed > 0 {
                    slots.push((slot_id, slot_config.item_type, needed));
                }
            }
        }
        slots
    }

    /// Calculates the worst-case energy budget for a trip (using max trip distance).
    ///
    /// When submitting requests, segments pre-pay for worst-case energy.
    /// The network refunds the excess after matching the actual supplier.
    fn calculate_max_trip_energy(&self, station_id: SegmentLocalStationId) -> Energy {
        let Some(config) = self.station_arrays.config(station_id) else {
            return 0;
        };
        // Round-trip energy cost based on max trip distance
        let round_trip = config.max_trip_distance * 2.0;
        (round_trip as Energy) * config.energy_per_distance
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

        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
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
                item_type: slot_config.item_type,
                available,
                coordinates,
                network_id,
                tick,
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
    /// 4. Process deferred wake events → set bits in wake_bitmap
    /// 5. Process pending wake events → set bits in wake_bitmap
    /// 6. Process timed wakes for current_tick → set bits
    /// 7. Execute components in topological layers with batching
    /// 8. Clear wake_bitmap
    pub fn run(&mut self) {
        let _span = trace_span!("segment_run", segment_id = self.id.0).entered();

        // Check compilation state and dispatch accordingly
        if let Some(ref compiled) = self.compiled_state {
            if compiled.needs_decompilation() {
                // Soft mode: decompile and fall through to interpreted execution
                self.compiled_state = None;
            } else if compiled.is_interrupted() {
                // Hard mode: check if resumption conditions are now satisfied
                if self.check_resumption_conditions() {
                    // Resume compiled execution
                    if let Some(ref mut compiled) = self.compiled_state {
                        compiled.resume();
                    }
                    self.run_compiled();
                    return;
                }
                // Still interrupted, skip execution
                return;
            } else if compiled.is_running() {
                // Compiled mode: run compiled execution
                self.run_compiled();
                return;
            }
        }

        // Fall through to interpreted execution
        self.run_interpreted();
    }

    /// Interpreted execution mode (per-tick component execution).
    ///
    /// This is the original run() implementation, used when the segment
    /// is not compiled or has been decompiled.
    fn run_interpreted(&mut self) {
        let _phase = tracing::trace_span!("run_interpreted").entered();
        // 1. Check if segment should run
        // (Skip this check for now - always run to maintain backward compatibility)

        // 2. Recompute execution order if topology changed
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // 3. Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);

        // 4. Process deferred wake events for this tick
        self.wake_queue.process_deferred(self.current_tick);

        // 5. Process pending wake events → set bits in wake_bitmap
        let pending_wake_phase = tracing::trace_span!("process_pending_wakes").entered();
        let pending_events = self.wake_queue.drain_pending();
        for event in pending_events {
            self.handle_wake_event_to_bitmap(event);
        }
        pending_wake_phase.exit();

        // 6. Process timed wakes for current_tick → set bits in wake_bitmap
        self.wake_timed_components_to_bitmap();

        // 7. Execute components using batched execution
        self.run_batched();

        // 8. Clear wake_bitmap (fast packed clear)
        self.wake_bitmap.clear();
    }

    // =========================================================================
    // Batched Execution
    // =========================================================================

    /// Batched execution using layer-based batching.
    ///
    /// Executes components in topological layers, grouping independent components
    /// within each layer for cache-efficient batch processing.
    ///
    /// Assumes wake event processing (deferred → pending → timed) has already been done
    /// by run_interpreted() before this is called. This method only does layer execution
    /// with inter-layer wake event flushing.
    fn run_batched(&mut self) {
        let _span = tracing::trace_span!("run_batched").entered();
        let current_tick = self.current_tick;

        // Increment tick counter for metrics
        self.batch_metrics.ticks_executed += 1;

        // Layer-by-Layer Execution
        let num_layers = self.batch_schedule.layers.len();
        for layer_idx in 0..num_layers {
            self.execute_layer(layer_idx, current_tick);

            // After each layer, flush wake events to enable same-tick reactions
            self.flush_pending_wake_events_to_bitmap();
        }

        // wake_bitmap is cleared by run_interpreted after run_batched().
    }

    /// Flush pending wake events to bitmap (preserve queue order).
    pub(super) fn flush_pending_wake_events_to_bitmap(&mut self) {
        let _span = tracing::trace_span!("flush_pending_wake_events_to_bitmap").entered();
        for event in self.wake_queue.drain_pending() {
            self.handle_wake_event_to_bitmap(event);
        }
    }

    /// Execute all components in a single layer using stable step order.
    pub(super) fn execute_layer(&mut self, layer_idx: usize, current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_layer", layer_idx).entered();
        // Clone the layer to avoid borrow issues
        let layer = match self.batch_schedule.layers.get(layer_idx) {
            Some(l) => l.clone(),
            None => return,
        };

        for step in &layer.steps {
            self.execute_batch_step(step, current_tick, &layer);
            self.flush_pending_wake_events_to_bitmap();
        }
    }

    /// Execute a single batch step.
    fn execute_batch_step(&mut self, step: &BatchStep, current_tick: Ticks, layer: &BatchLayer) {
        let _span = tracing::trace_span!("execute_batch_step").entered();
        match *step {
            BatchStep::BeltBatch(idx) => {
                if let Some(batch) = layer.belt_batches.get(idx) {
                    self.execute_belt_batch_full(batch, current_tick);
                }
            }
            BatchStep::FactoryBatch(idx) => {
                if let Some(batch) = layer.factory_batches.get(idx) {
                    self.execute_factory_batch_full(batch, current_tick);
                }
            }
            BatchStep::RouterBatch(idx) => {
                if let Some(batch) = layer.router_batches.get(idx) {
                    self.execute_router_batch_full(batch, current_tick);
                }
            }
            BatchStep::Storage(sid) => self.execute_storage(sid, current_tick),
            BatchStep::Scalar(step) => self.run_step_scalar(step, current_tick),
            BatchStep::SccBlock(idx) => {
                if let Some(block) = self.batch_schedule.scc_blocks.get(idx).cloned() {
                    self.execute_scc_block(&block, current_tick);
                }
            }
        }
    }

    /// Execute an SCC block (cycle in dependency graph).
    fn execute_scc_block(&mut self, block: &SccBlock, current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_scc_block").entered();
        for step in &block.steps {
            match *step {
                BatchStep::BeltBatch(idx) => {
                    if let Some(batch) = block.belt_batches.get(idx) {
                        self.execute_belt_batch_full(batch, current_tick);
                    }
                }
                BatchStep::FactoryBatch(idx) => {
                    if let Some(batch) = block.factory_batches.get(idx) {
                        self.execute_factory_batch_full(batch, current_tick);
                    }
                }
                BatchStep::RouterBatch(idx) => {
                    if let Some(batch) = block.router_batches.get(idx) {
                        self.execute_router_batch_full(batch, current_tick);
                    }
                }
                BatchStep::Storage(sid) => self.execute_storage(sid, current_tick),
                BatchStep::Scalar(step) => {
                    self.batch_metrics.scc_components_total += 1;
                    self.batch_metrics.scc_components_scalar += 1;
                    self.run_step_scalar(step, current_tick);
                }
                BatchStep::SccBlock(_) => {} // Nested SCC blocks are not expected
            }
            self.flush_pending_wake_events_to_bitmap();
        }
    }

    /// Execute a belt batch with runtime classification.
    fn execute_belt_batch_full(&mut self, batch: &BatchGroup<BeltId>, current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_belt_batch_full").entered();
        // Filter to only awake belts (check bitmap)
        let awake_belts: Vec<BeltId> = batch
            .ids
            .iter()
            .copied()
            .filter(|&bid| {
                self.belt_order_index(bid)
                    .is_some_and(|idx| self.wake_bitmap.get(idx))
            })
            .collect();

        if awake_belts.is_empty() {
            return;
        }

        // === Phase 1: Classify using BeltSleepArrays::classify_batch() ===
        let classified = self.belt_sleep_arrays.classify_batch(
            &awake_belts,
            &self.belts,
            current_tick,
            |bid| self.belt_has_input(bid),
            |bid| self.belt_has_output(bid),
            |_bid| true, // For now, all are batchable (conflict detection done at schedule build)
        );

        // Record metrics
        self.batch_metrics.belts_empty +=
            (classified.empty_no_input.len() + classified.empty_with_input.len()) as u64;
        self.batch_metrics.belts_can_advance += classified.can_advance.len() as u64;
        self.batch_metrics.belts_endpoint_run += classified.needs_endpoint_run.len() as u64;
        self.batch_metrics.belts_needs_output += classified.needs_output.len() as u64;
        self.batch_metrics.belts_stalled += classified.stalled.len() as u64;
        self.batch_metrics.scalar_fallbacks += classified.scalar.len() as u64;

        // Track belt can_advance batch size (for SIMD viability analysis)
        let can_advance_len = classified.can_advance.len();
        if can_advance_len > 0 {
            self.batch_metrics.belts_can_advance_batch_size_sum += can_advance_len as u64;
            self.batch_metrics.belts_can_advance_batch_invocations += 1;
            self.batch_metrics.belts_can_advance_max_batch = self
                .batch_metrics
                .belts_can_advance_max_batch
                .max(can_advance_len as u64);
        }

        let batch_size = classified.can_advance.len()
            + classified.needs_endpoint_run.len()
            + classified.needs_output.len()
            + classified.empty_with_input.len();
        if batch_size > 0 {
            self.batch_metrics.batches_executed += 1;
            self.batch_metrics.total_batch_size += batch_size as u64;
            self.batch_metrics.max_batch_size = self.batch_metrics.max_batch_size.max(batch_size);
            if batch_size == 1 {
                self.batch_metrics.single_element_batches += 1;
            }
        }
        self.batch_metrics.components_executed += awake_belts.len() as u64;

        // === Phase 2: Execute by classification ===

        // 1. Empty belts with no input → batch set sleeping
        self.belt_sleep_arrays
            .set_sleeping_batch(&classified.empty_no_input, current_tick);

        // 2. Stalled belts → batch set sleeping
        self.belt_sleep_arrays
            .set_sleeping_batch(&classified.stalled, current_tick);

        // 3. Belts that can advance internally → batch advance
        let advance_results = self.execute_can_advance_batch(&classified.can_advance);
        self.belt_sleep_arrays
            .apply_advance_results(&advance_results, current_tick);

        // Emit wake events from advance results
        for (bid, result) in &advance_results {
            if result.item_newly_at_front {
                self.wake_queue.push(WakeEvent::ItemAtFront { belt: *bid });
                self.batch_metrics.wake_events_emitted += 1;
            }
            if result.space_newly_at_back {
                self.wake_queue.push(WakeEvent::SpaceAtBack { belt: *bid });
                self.batch_metrics.wake_events_emitted += 1;
            }
        }

        // 4. Empty belts with input → run full endpoint path for same-tick intake
        for &bid in &classified.empty_with_input {
            if let Some(order_idx) = self.belt_order_index(bid) {
                self.run_belt_scalar(bid, current_tick, order_idx);
            }
        }

        // 5. Belts that need full endpoint runs
        for &bid in &classified.needs_endpoint_run {
            if let Some(order_idx) = self.belt_order_index(bid) {
                self.run_belt_scalar(bid, current_tick, order_idx);
            }
        }

        // 6. Belts needing output drain
        for &bid in &classified.needs_output {
            if let Some(order_idx) = self.belt_order_index(bid) {
                self.run_belt_scalar(bid, current_tick, order_idx);
            }
        }

        // 7. Scalar belts → run individually
        for &bid in &classified.scalar {
            if let Some(order_idx) = self.belt_order_index(bid) {
                self.run_belt_scalar(bid, current_tick, order_idx);
            }
        }
    }

    /// Execute belts that can advance internally (no I/O needed).
    fn execute_can_advance_batch(
        &mut self,
        belt_ids: &[BeltId],
    ) -> Vec<(BeltId, crate::logistics::BeltAdvanceResult)> {
        use crate::logistics::BeltAdvanceResult;
        let mut results = Vec::with_capacity(belt_ids.len());

        for &bid in belt_ids {
            if let Some(belt) = self.belts.get_mut(bid.idx()) {
                let result: BeltAdvanceResult = belt.advance_internal(1);
                results.push((bid, result));
            }
        }

        results
    }

    /// Execute a factory batch with runtime classification.
    fn execute_factory_batch_full(&mut self, batch: &BatchGroup<FactoryId>, current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_factory_batch_full").entered();
        // Filter to only awake factories (check bitmap)
        let awake_factories: Vec<FactoryId> = batch
            .ids
            .iter()
            .copied()
            .filter(|&fid| {
                self.node_order_index(NodeId::Factory(fid))
                    .is_some_and(|idx| self.wake_bitmap.get(idx))
            })
            .collect();

        if awake_factories.is_empty() {
            return;
        }

        // === Phase 1: Classify using FactoryArrays::classify_batch() ===
        let classify_factories_span = tracing::trace_span!("classify_factories").entered();
        let classified =
            self.factory_arrays
                .classify_batch(&awake_factories, current_tick, |fid| {
                    self.factory_satisfaction(fid)
                });
        classify_factories_span.exit();

        // Record metrics
        self.batch_metrics.factories_mid_cycle += classified.mid_cycle.len() as u64;
        self.batch_metrics.factories_completing += classified.completing.len() as u64;
        self.batch_metrics.factories_starting += classified.starting.len() as u64;
        self.batch_metrics.factories_runnable += classified.runnable.len() as u64;
        self.batch_metrics.factories_io_blocked += classified.io_blocked.len() as u64;
        self.batch_metrics.factories_no_power += classified.no_power.len() as u64;
        self.batch_metrics.scalar_fallbacks +=
            (classified.runnable.len() + classified.io_blocked.len()) as u64;

        let batch_size =
            classified.mid_cycle.len() + classified.completing.len() + classified.starting.len();
        if batch_size > 0 {
            self.batch_metrics.batches_executed += 1;
            self.batch_metrics.total_batch_size += batch_size as u64;
            self.batch_metrics.max_batch_size = self.batch_metrics.max_batch_size.max(batch_size);
            if batch_size == 1 {
                self.batch_metrics.single_element_batches += 1;
            }
        }
        self.batch_metrics.components_executed += awake_factories.len() as u64;

        // === Phase 2: Execute by classification ===

        // 1. No power → batch clear awake flags
        self.factory_arrays.clear_awake_batch(&classified.no_power);

        // 2. Mid-cycle unblocked → batch decrement via FactoryArrays::run_mid_cycle_batch()
        let mid_cycle_result = self
            .factory_arrays
            .run_mid_cycle_batch(&classified.mid_cycle, current_tick);

        // Record SIMD path metrics
        if mid_cycle_result.simd_uniform {
            self.batch_metrics.simd_uniform_batches += 1;
            self.batch_metrics.simd_factories_processed +=
                mid_cycle_result.factories_processed as u64;
        } else if mid_cycle_result.simd_variable {
            self.batch_metrics.simd_variable_batches += 1;
            self.batch_metrics.simd_factories_processed +=
                mid_cycle_result.factories_processed as u64;
        } else if mid_cycle_result.factories_processed > 0 {
            self.batch_metrics.scalar_small_batches += 1;
            self.batch_metrics.scalar_factories_processed +=
                mid_cycle_result.factories_processed as u64;
        }

        // 3. Cycle completing → batch output emission via FactoryArrays::run_completing_batch()
        let completing_factories = self
            .factory_arrays
            .run_completing_batch(&classified.completing, current_tick);

        // 4. Cycle starting → batch input consumption via FactoryArrays::run_starting_batch()
        let starting_result = self
            .factory_arrays
            .run_starting_batch(&classified.starting, current_tick);

        // 5. Runnable (fast-forward) → run scalar
        for &fid in &classified.runnable {
            if let Some(order_idx) = self.node_order_index(NodeId::Factory(fid)) {
                self.run_node_scalar(NodeId::Factory(fid), current_tick, order_idx);
            }
        }

        // 6. I/O blocked → run scalar (may become unblocked mid-tick)
        for &fid in &classified.io_blocked {
            if let Some(order_idx) = self.node_order_index(NodeId::Factory(fid)) {
                self.run_node_scalar(NodeId::Factory(fid), current_tick, order_idx);
            }
        }

        // === Phase 3: Wake downstream for factories that produced ===
        let mut wake_targets: Vec<(ComponentId, usize)> = Vec::new();

        // Wake downstream belts for completing factories
        let queue_wake_downstream_belts_span =
            tracing::trace_span!("queue_wake_downstream_belts").entered();
        for fid in completing_factories {
            // Collect belt IDs first to avoid borrow conflict
            let downstream_belts: Vec<BeltId> = self.factory_downstream_belts(fid).to_vec();
            for downstream_belt in downstream_belts {
                // Always wake the belt's is_awake flag (preserves behavior for belts
                // without order_index during topology mutations)
                self.belt_sleep_arrays.wake(downstream_belt);

                let target = ComponentId::Belt(downstream_belt);
                // O(k) dedup via bitmap: only add if not already woken this tick
                if let Some(order_idx) = self.component_order_index(target)
                    && !self.wake_bitmap.get(order_idx)
                {
                    wake_targets.push((target, order_idx));
                }
                self.batch_metrics.wake_events_emitted += 1;
            }
        }

        // Wake downstream belts for immediate outputs from 1-tick starts
        for fid in starting_result.produced_immediate {
            let downstream_belts: Vec<BeltId> = self.factory_downstream_belts(fid).to_vec();
            for downstream_belt in downstream_belts {
                self.belt_sleep_arrays.wake(downstream_belt);

                let target = ComponentId::Belt(downstream_belt);
                if let Some(order_idx) = self.component_order_index(target)
                    && !self.wake_bitmap.get(order_idx)
                {
                    wake_targets.push((target, order_idx));
                }
                self.batch_metrics.wake_events_emitted += 1;
            }
        }
        queue_wake_downstream_belts_span.exit();

        // Wake upstream belts directly (skip queue - same tick processing)
        let queue_wake_upstream_belts_span =
            tracing::trace_span!("queue_wake_upstream_belts").entered();
        for fid in &starting_result.started {
            // Collect belt IDs first to avoid borrow conflict
            let upstream_belts: Vec<BeltId> = self.factory_upstream_belts(*fid).to_vec();
            for upstream_belt in upstream_belts {
                // Always wake the belt's is_awake flag (preserves behavior for belts
                // without order_index during topology mutations)
                self.belt_sleep_arrays.wake(upstream_belt);

                // Add to bitmap-based wake_targets if order_idx exists
                // O(k) dedup via bitmap: only add if not already woken this tick
                let target = ComponentId::Belt(upstream_belt);
                if let Some(order_idx) = self.component_order_index(target)
                    && !self.wake_bitmap.get(order_idx)
                {
                    wake_targets.push((target, order_idx));
                }
                self.batch_metrics.wake_events_emitted += 1;
            }
        }
        queue_wake_upstream_belts_span.exit();

        let do_wake_span = tracing::trace_span!("do_wake").entered();
        for (target, order_idx) in wake_targets {
            // Set bitmap bit (is_awake already set for upstream belts above,
            // but wake_component_with_flag handles downstream belts too)
            self.wake_component_with_flag(target);
            debug_assert!(self.wake_bitmap.get(order_idx));
            self.batch_metrics.wake_events_same_tick += 1;
        }
        do_wake_span.exit();
    }

    /// Execute a router batch with runtime classification.
    ///
    /// # Determinism Guarantees
    ///
    /// Router batching maintains determinism through several mechanisms:
    ///
    /// 1. **Conflict-free batching**: Routers in the same batch share no belts
    ///    (see `build_router_conflict_graph`). This means they can execute in
    ///    any order without affecting each other's belt state.
    ///
    /// 2. **Sorted batch IDs**: `BatchGroup::new()` sorts router IDs, ensuring
    ///    consistent iteration order across runs.
    ///
    /// 3. **Sorted wake targets**: Output belt wake events are sorted by belt ID
    ///    before application, ensuring consistent wake ordering.
    ///
    /// 4. **Contiguous-only batching**: Only contiguous runs of batch members
    ///    in `execution_order` are batched together (see `build_layer_steps`).
    ///    Non-contiguous members emit as scalars to preserve stable order.
    ///
    /// 5. **Round-robin state isolation**: Each router's RR indices are stored
    ///    in `RouterArrays` and only accessed by that router, so batch execution
    ///    order doesn't affect RR fairness within a router.
    fn execute_router_batch_full(&mut self, batch: &BatchGroup<RouterId>, _current_tick: Ticks) {
        let _span = tracing::trace_span!("execute_router_batch_full").entered();

        // Filter to only awake routers (check bitmap)
        let awake_routers: Vec<RouterId> = batch
            .ids
            .iter()
            .copied()
            .filter(|&rid| {
                self.router_order_index(rid)
                    .is_some_and(|idx| self.wake_bitmap.get(idx))
            })
            .collect();

        if awake_routers.is_empty() {
            return;
        }

        // === Phase 1: Classify using RouterArrays::classify_batch() ===
        let classified = self.router_arrays.classify_batch(
            &awake_routers,
            &self.belts,
            |_rid| true, // All routers in a batch are batchable by definition
        );

        // Record metrics
        self.batch_metrics.routers_has_work += classified.has_work.len() as u64;
        self.batch_metrics.routers_no_work += classified.no_work.len() as u64;
        self.batch_metrics.routers_scalar += classified.needs_scalar.len() as u64;

        let batch_size = classified.has_work.len();
        if batch_size > 0 {
            self.batch_metrics.batches_executed += 1;
            self.batch_metrics.total_batch_size += batch_size as u64;
            self.batch_metrics.max_batch_size = self.batch_metrics.max_batch_size.max(batch_size);
            if batch_size == 1 {
                self.batch_metrics.single_element_batches += 1;
            }
        }
        self.batch_metrics.components_executed += awake_routers.len() as u64;

        // === Phase 2: Execute by classification ===

        // 1. No work → batch clear awake flags
        self.router_arrays.clear_awake_batch(&classified.no_work);

        // 2. Has work → execute routers and collect wake targets
        let mut wake_targets: Vec<ComponentId> = Vec::new();

        for &rid in &classified.has_work {
            // Clear awake flag before running
            self.router_arrays.clear_awake(rid);

            // Collect output belt IDs for wake events
            let priority_output_belts: Vec<BeltId> =
                self.router_arrays.priority_output_belts(rid).to_vec();
            let rr_output_belts: Vec<BeltId> = self.router_arrays.rr_output_belts(rid).to_vec();

            // Run the router
            run_router_with_arrays(&mut self.router_arrays, rid, &mut self.belts);

            // Queue wake targets for output belts
            for belt_id in priority_output_belts.into_iter().chain(rr_output_belts) {
                wake_targets.push(ComponentId::Belt(belt_id));
            }
            self.batch_metrics.wake_events_emitted += 1;
        }

        // 3. Needs scalar → run scalar (shouldn't happen for non-SCC routers)
        for &rid in &classified.needs_scalar {
            if let Some(order_idx) = self.router_order_index(rid) {
                self.run_router_scalar(rid, order_idx);
            }
            self.batch_metrics.scalar_fallbacks += 1;
        }

        // === Phase 3: Wake downstream belts ===
        // Deduplicate wake targets
        wake_targets.sort_by_key(|c| match c {
            ComponentId::Belt(bid) => bid.idx(),
            _ => usize::MAX,
        });
        wake_targets.dedup();

        for target in wake_targets {
            self.wake_component_with_flag(target);
            self.batch_metrics.wake_events_same_tick += 1;
        }
    }

    /// Execute a storage.
    /// Storages are passive containers, but when they receive items,
    /// we need to wake downstream belts that pull from this storage.
    fn execute_storage(&mut self, storage_id: StorageId, _current_tick: Ticks) {
        self.batch_metrics.components_executed += 1;

        // Collect belt IDs that pull FROM this storage
        let node_id = NodeId::Storage(storage_id);
        let downstream_belts: Vec<BeltId> = self
            .edges
            .iter()
            .filter(|edge| edge.from.node == node_id && edge.from.kind == ConnectionKind::Output)
            .map(|edge| edge.belt)
            .collect();

        // Wake all downstream belts
        for belt_id in downstream_belts {
            if let Some(belt_idx) = self.belt_order_index(belt_id) {
                self.wake_in_bitmap(belt_idx);
            }
            self.belt_sleep_arrays.wake(belt_id);
        }
    }

    /// Scalar fallback for a single execution step.
    fn run_step_scalar(&mut self, step: ExecutionStep, current_tick: Ticks) {
        let _span = tracing::trace_span!("run_step_scalar").entered();
        let idx = match step {
            ExecutionStep::Node(graph_node) => self.graph_node_order_index(graph_node),
            ExecutionStep::Belt(belt_id) => self.belt_order_index(belt_id),
        };

        let idx = match idx {
            Some(i) => i,
            None => return,
        };

        if !self.wake_bitmap.get(idx) {
            return;
        }

        self.batch_metrics.components_executed += 1;
        self.batch_metrics.scalar_fallbacks += 1;

        match step {
            ExecutionStep::Node(graph_node) => {
                self.run_graph_node_scalar(graph_node, current_tick, idx)
            }
            ExecutionStep::Belt(belt_id) => self.run_belt_scalar(belt_id, current_tick, idx),
        }
    }

    /// Get order index for any component type.
    fn component_order_index(&self, component: ComponentId) -> Option<usize> {
        match component {
            ComponentId::Belt(bid) => self.belt_order_index(bid),
            ComponentId::Node(graph_node) => self.graph_node_order_index(graph_node),
        }
    }

    /// Get downstream belts from a factory (O(1) lookup via precomputed index).
    fn factory_downstream_belts(&self, factory_id: FactoryId) -> &[BeltId] {
        self.factory_to_downstream_belts
            .get(factory_id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Get upstream belts to a factory (O(1) lookup via precomputed index).
    fn factory_upstream_belts(&self, factory_id: FactoryId) -> &[BeltId] {
        self.factory_to_upstream_belts
            .get(factory_id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    // =========================================================================
    // Scalar Execution (fallback for batched execution)
    // =========================================================================

    /// Runs a single node (factory or storage) for scalar fallback.
    fn run_node_scalar(&mut self, node_id: NodeId, current_tick: Ticks, _order_idx: usize) {
        let _span = tracing::trace_span!("run_node_scalar").entered();
        match node_id {
            NodeId::Factory(factory_id) => {
                let _factory_span = tracing::trace_span!("run_factory_scalar").entered();
                // Check power satisfaction
                let satisfaction = self.factory_satisfaction(factory_id);
                if satisfaction == 0 {
                    // No power available - factory makes no progress
                    // Clear wake state so it waits for power wake event
                    self.factory_arrays.clear_awake(factory_id);
                    self.factory_arrays.clear_scheduled_wake(factory_id);
                    return;
                }

                // Collect wake targets from edges
                let (upstream_targets, downstream_belt_ids) =
                    self.collect_factory_wake_targets_with_belt_ids(factory_id);

                // Get power delivered for this factory's network
                let power_delivered = self.factory_power_delivered(factory_id);

                // Run the factory with satisfaction-based efficiency
                let produced = self.factory_arrays.run_lazy(
                    factory_id,
                    current_tick,
                    satisfaction,
                    power_delivered,
                    &mut self.wake_queue,
                    &upstream_targets,
                    &[], // We'll handle downstream wake via bitmap directly
                );

                // If produced items, wake downstream belts (same tick)
                // Must use wake_component_with_flag to set both is_awake and bitmap
                // so that batched execution's classify_batch sees them as awake
                if produced {
                    for belt_id in downstream_belt_ids {
                        self.wake_component_with_flag(ComponentId::Belt(belt_id));
                    }
                }
            }
            NodeId::Storage(_) => {
                let _storage_span = tracing::trace_span!("run_storage_scalar").entered();
                // Storages are passive containers, but when they receive items,
                // we need to wake downstream belts that pull from this storage.
                // This is triggered when the storage was woken (items arrived via a belt).
                // Collect belt IDs first to avoid borrow issues
                let downstream_belts: Vec<BeltId> = self
                    .edges
                    .iter()
                    .filter(|edge| {
                        edge.from.node == node_id && edge.from.kind == ConnectionKind::Output
                    })
                    .map(|edge| edge.belt)
                    .collect();

                // Wake all downstream belts
                for belt_id in downstream_belts {
                    if let Some(belt_idx) = self.belt_order_index(belt_id) {
                        self.wake_in_bitmap(belt_idx);
                    }
                    self.belt_sleep_arrays.wake(belt_id);
                }
            }
            NodeId::StationSlot(_, _) => {
                let _station_slot_span = tracing::trace_span!("run_station_slot_scalar").entered();
                // Station slots are handled at World level, not in segment execution
            }
            NodeId::Router(_) => {
                // Routers are executed separately via run_routers, not through run_node_scalar
            }
        }
    }

    /// Runs a single belt for scalar fallback.
    fn run_belt_scalar(&mut self, belt_id: BeltId, current_tick: Ticks, _order_idx: usize) {
        let _span = tracing::trace_span!("run_belt_scalar").entered();
        // Find the graph edge for this belt to get endpoints (using unified graph model)
        let graph_edge_idx = self.belt_to_graph_edge.get(&belt_id).copied();
        let graph_edge = graph_edge_idx.and_then(|idx| self.graph_edges.get(idx).cloned());

        let endpoints = if let Some(ref edge) = graph_edge {
            endpoints_for_graph_edge(
                edge,
                self.id,
                &mut self.factory_arrays,
                &mut self.storages,
                &mut self.station_arrays,
                &mut self.router_arrays,
            )
        } else {
            BeltEndpoints {
                input: None,
                output: None,
            }
        };

        // Get current sleep state from arrays
        let is_awake = self.belt_sleep_arrays.is_awake(belt_id);
        let wake_at_tick = self.belt_sleep_arrays.wake_at_tick(belt_id);

        // Run the belt with SoA method
        let belt = match self.belts.get_mut(belt_id.idx()) {
            Some(b) => b,
            None => return,
        };

        let result = belt.run_lazy_soa(
            1,
            endpoints,
            current_tick,
            &mut self.wake_queue,
            belt_id,
            is_awake,
            wake_at_tick,
        );

        // Update sleep arrays from result
        self.belt_sleep_arrays.set_awake(belt_id, result.is_awake);
        if let Some(wake_tick) = result.wake_at_tick {
            self.belt_sleep_arrays.schedule_wake(belt_id, wake_tick);
        } else {
            self.belt_sleep_arrays.clear_scheduled_wake(belt_id);
        }
        self.belt_sleep_arrays.mark_computed(belt_id, current_tick);

        // If transferred items, wake downstream component (same tick)
        if result.transferred
            && let Some(edge) = graph_edge
        {
            // Wake the destination node (set both is_awake flag and bitmap)
            // Station slots are handled at World level, so skip waking them here
            let component = match edge.to.node {
                GraphNode::Factory(fid) => Some(ComponentId::Node(GraphNode::Factory(fid))),
                GraphNode::Storage(sid) => Some(ComponentId::Node(GraphNode::Storage(sid))),
                GraphNode::StationSlot(_, _) => None, // Handled at World level
                GraphNode::Router(rid) => Some(ComponentId::Node(GraphNode::Router(rid))),
            };
            if let Some(comp) = component {
                self.wake_component_with_flag(comp);
            }
        }
    }

    /// Runs a single router for scalar fallback.
    fn run_router_scalar(&mut self, router_id: RouterId, _order_idx: usize) {
        let _span = tracing::trace_span!("run_router_scalar").entered();
        // Clear awake flag before running
        self.router_arrays.clear_awake(router_id);

        // Check if router uses the buffer model (graph-unified)
        if self.router_arrays.uses_buffer_model(router_id) {
            self.run_router_buffer_scalar(router_id);
        } else {
            self.run_router_belt_scalar(router_id);
        }
    }

    /// Runs a router using the buffer-based model (graph-unified).
    fn run_router_buffer_scalar(&mut self, router_id: RouterId) {
        // Check if there's any work to do
        if !self.router_arrays.any_input_buffer_has_item(router_id)
            || !self.router_arrays.any_output_buffer_has_space(router_id)
        {
            return;
        }

        // Collect downstream belt IDs before executing (to avoid borrow issues)
        let downstream_belts: Vec<BeltId> = self
            .graph_edges
            .iter()
            .filter_map(|edge| {
                if let GraphNode::Router(rid) = edge.from.node
                    && rid == router_id
                {
                    return Some(edge.belt);
                }
                None
            })
            .collect();

        // Execute buffer-based routing
        let routed = self.router_arrays.execute_buffer_routing(router_id);

        // If items were routed, wake downstream belts
        if routed {
            for belt_id in downstream_belts {
                self.wake_component_with_flag(ComponentId::Belt(belt_id));
            }
        }
    }

    /// Runs a router using the belt-borrowing model (legacy).
    fn run_router_belt_scalar(&mut self, router_id: RouterId) {
        // Check if there's any work to do
        if !self
            .router_arrays
            .any_input_has_front_item(router_id, &self.belts)
            || !self
                .router_arrays
                .any_output_has_back_space(router_id, &self.belts)
        {
            return;
        }

        // Collect output belt IDs before running (to avoid borrow issues)
        let priority_output_belts: Vec<BeltId> =
            self.router_arrays.priority_output_belts(router_id).to_vec();
        let rr_output_belts: Vec<BeltId> = self.router_arrays.rr_output_belts(router_id).to_vec();

        // Run the router
        run_router_with_arrays(&mut self.router_arrays, router_id, &mut self.belts);

        // Wake output belts (same tick)
        // Must use wake_component_with_flag to set both is_awake and bitmap
        // so that batched execution's classify_batch sees them as awake
        for belt_id in priority_output_belts {
            self.wake_component_with_flag(ComponentId::Belt(belt_id));
        }
        for belt_id in rr_output_belts {
            self.wake_component_with_flag(ComponentId::Belt(belt_id));
        }
    }

    /// Runs a single graph node for scalar fallback.
    /// Dispatches to the appropriate handler based on node type.
    fn run_graph_node_scalar(&mut self, node: GraphNode, current_tick: Ticks, order_idx: usize) {
        match node {
            GraphNode::Factory(fid) => {
                self.run_node_scalar(NodeId::Factory(fid), current_tick, order_idx)
            }
            GraphNode::Storage(sid) => {
                self.run_node_scalar(NodeId::Storage(sid), current_tick, order_idx)
            }
            GraphNode::StationSlot(g, s) => {
                self.run_node_scalar(NodeId::StationSlot(g, s), current_tick, order_idx)
            }
            GraphNode::Router(rid) => self.run_router_scalar(rid, order_idx),
        }
    }

    /// Collects wake targets and downstream belt IDs for a factory.
    fn collect_factory_wake_targets_with_belt_ids(
        &self,
        factory_id: FactoryId,
    ) -> (Vec<ComponentId>, Vec<BeltId>) {
        let node = NodeId::Factory(factory_id);
        let mut upstream_targets = Vec::new();
        let mut downstream_belt_ids = Vec::new();

        for edge in &self.edges {
            if edge.to.node == node {
                upstream_targets.push(ComponentId::Belt(edge.belt));
            }
            if edge.from.node == node {
                downstream_belt_ids.push(edge.belt);
            }
        }

        (upstream_targets, downstream_belt_ids)
    }

    /// Handles a wake event by setting bits in the wake bitmap.
    fn handle_wake_event_to_bitmap(&mut self, event: WakeEvent) {
        match event {
            WakeEvent::ItemsArrived { target } | WakeEvent::SpaceAvailable { target } => {
                self.wake_component_with_flag(target);
            }
            WakeEvent::ItemAtFront { belt } => {
                // Wake the node at the front of this belt (via edge or graph edge)
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_front_item;
                    self.wake_component_with_flag(target);
                } else if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt) {
                    // Use GraphEdge for buffer-model routers
                    let target = self.graph_edges[graph_edge_idx].wake_on_front_item;
                    self.wake_component_with_flag(target.into());
                }
                // Also wake any router that reads from this belt as input (legacy model)
                if let Some(&router_id) = self.input_belt_to_router.get(&belt) {
                    self.wake_component_with_flag(ComponentId::Node(GraphNode::Router(router_id)));
                }
            }
            WakeEvent::SpaceAtBack { belt } => {
                // Wake the node at the back of this belt (via edge or graph edge)
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_back_space;
                    self.wake_component_with_flag(target);
                } else if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt) {
                    // Use GraphEdge for buffer-model routers
                    let target = self.graph_edges[graph_edge_idx].wake_on_back_space;
                    self.wake_component_with_flag(target.into());
                }
                // Also wake any router that writes to this belt as output (legacy model)
                if let Some(&router_id) = self.output_belt_to_router.get(&belt) {
                    self.wake_component_with_flag(ComponentId::Node(GraphNode::Router(router_id)));
                }
            }
            WakeEvent::NetworkPowerRestored { network } => {
                // Wake all factories bound to this network
                for i in 0..self.factory_arrays.len() {
                    let factory_id = FactoryId::new(i as u32, 0);
                    if let Some(config) = self.factory_arrays.config(factory_id)
                        && config.network_id == Some(network)
                    {
                        self.wake_component_with_flag(ComponentId::Node(GraphNode::Factory(
                            factory_id,
                        )));
                    }
                }
            }
            // Station power events are handled at World level, not in segment
            WakeEvent::StationPowerAvailable { .. } => {}
        }
    }

    /// Wakes a component by setting both its is_awake flag AND the wake_bitmap bit.
    fn wake_component_with_flag(&mut self, component: ComponentId) {
        // Set the component's is_awake flag
        match component {
            ComponentId::Belt(id) => self.belt_sleep_arrays.wake(id),
            ComponentId::Node(graph_node) => match graph_node {
                GraphNode::Factory(id) => self.factory_arrays.wake(id),
                GraphNode::Router(id) => self.router_arrays.wake(id),
                GraphNode::Storage(_) => {}        // Storages are passive
                GraphNode::StationSlot(_, _) => {} // Handled at World level
            },
        }
        // Also set the wake_bitmap bit
        self.wake_component_in_bitmap(component);
    }

    /// Wakes a component in the wake bitmap.
    fn wake_component_in_bitmap(&mut self, component: ComponentId) {
        let idx = match component {
            ComponentId::Belt(id) => self.belt_order_index(id),
            ComponentId::Node(graph_node) => self.graph_node_order_index(graph_node),
        };
        if let Some(idx) = idx {
            self.wake_in_bitmap(idx);
        }
    }

    /// Wakes components based on lazy evaluation conditions:
    /// - is_awake (event-woken), OR
    /// - wake_at_tick <= current_tick (timed wake due)
    ///
    /// Sets bits in wake_bitmap. Component state is cleared by run_lazy/run methods.
    ///
    /// For factories, uses hybrid dispatch:
    /// - n ≤ WAKE_LIST_THRESHOLD: O(n) SoA scan (better cache locality)
    /// - n > WAKE_LIST_THRESHOLD: O(k) wake wheel (k = awake factories)
    fn wake_timed_components_to_bitmap(&mut self) {
        let _span = trace_span!("wake_timed_components_to_bitmap").entered();
        let current_tick = self.current_tick;

        // Wake factories based on lazy evaluation conditions
        let awake_factories = self.factory_arrays.drain_awake_factories(current_tick);
        for fid in awake_factories {
            if let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                self.wake_in_bitmap(idx);
            }
        }

        // Wake belts based on lazy evaluation conditions
        for i in 0..self.belt_sleep_arrays.len() {
            let bid = BeltId::new(i as u32, 0);
            let is_awake = self.belt_sleep_arrays.is_awake(bid);
            let wake_at_tick = self.belt_sleep_arrays.wake_at_tick(bid);

            let timed_wake = wake_at_tick.is_some_and(|t| t <= current_tick);
            let should_wake = is_awake || timed_wake;

            if should_wake && let Some(idx) = self.belt_order_index(bid) {
                self.wake_in_bitmap(idx);
                // Track wake source for metrics
                if timed_wake {
                    self.batch_metrics.belts_timed_wakes += 1;
                } else if is_awake {
                    self.batch_metrics.belts_event_wakes += 1;
                }
            }
        }

        // Wake routers (only is_awake flag, no timed wakes)
        for i in 0..self.router_arrays.len() {
            let rid = RouterId::new(i as u32, 0);
            if self.router_arrays.is_awake(rid)
                && let Some(idx) = self.router_order_index(rid)
            {
                self.wake_in_bitmap(idx);
            }
        }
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
    pub fn factory_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::power::POWER_SCALE;

        if let Some(config) = self.factory_arrays.config(factory_id)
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

    /// Returns a reference to the wake queue.
    pub fn wake_queue(&self) -> &WakeQueue {
        &self.wake_queue
    }

    /// Returns a mutable reference to the wake queue.
    pub fn wake_queue_mut(&mut self) -> &mut WakeQueue {
        &mut self.wake_queue
    }

    // === Router Belt Membership (Batch Classification Helpers) ===

    /// Pre-compute which belts are router inputs/outputs for O(1) lookup.
    ///
    /// Called at segment construction and when topology changes.
    fn compute_router_belt_membership(&mut self) {
        self.router_input_belts.clear();
        self.router_output_belts.clear();
        self.input_belt_to_router.clear();
        self.output_belt_to_router.clear();

        for router_idx in 0..self.router_arrays.len() {
            let rid = RouterId::new(router_idx as u32, 0);
            for bid in self.router_arrays.all_input_belts(rid) {
                self.router_input_belts.insert(bid);
                self.input_belt_to_router.insert(bid, rid);
            }
            for bid in self.router_arrays.all_output_belts(rid) {
                self.router_output_belts.insert(bid);
                self.output_belt_to_router.insert(bid, rid);
            }
        }
    }

    /// Check if belt is an input to any router.
    #[inline]
    pub fn belt_is_router_input(&self, belt_id: BeltId) -> bool {
        self.router_input_belts.contains(&belt_id)
    }

    /// Check if belt is an output of any router.
    #[inline]
    pub fn belt_is_router_output(&self, belt_id: BeltId) -> bool {
        self.router_output_belts.contains(&belt_id)
    }

    /// Check if belt has an input source (edge from node or router output).
    #[inline]
    pub fn belt_has_input(&self, belt_id: BeltId) -> bool {
        // Check if belt has an edge with a "from" connection (node outputs to belt)
        if let Some(&edge_idx) = self.belt_to_edge.get(&belt_id)
            && let Some(edge) = self.edges.get(edge_idx)
            && edge.from.kind == ConnectionKind::Output
        {
            return true;
        }
        // Check if belt is a router output (router feeds into belt) - legacy model
        if self.belt_is_router_output(belt_id) {
            return true;
        }
        // Check GraphEdge for buffer-model routers or unified graph
        if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt_id)
            && let Some(graph_edge) = self.graph_edges.get(graph_edge_idx)
            && graph_edge.from.kind.is_output()
        {
            return true;
        }
        false
    }

    /// Check if belt has an output sink (edge to node or router input).
    #[inline]
    pub fn belt_has_output(&self, belt_id: BeltId) -> bool {
        // Check if belt has an edge with a "to" connection (belt outputs to node)
        if let Some(&edge_idx) = self.belt_to_edge.get(&belt_id)
            && let Some(edge) = self.edges.get(edge_idx)
            && edge.to.kind == ConnectionKind::Input
        {
            return true;
        }
        // Check if belt is a router input (belt feeds into router) - legacy model
        if self.belt_is_router_input(belt_id) {
            return true;
        }
        // Check GraphEdge for buffer-model routers or unified graph
        if let Some(&graph_edge_idx) = self.belt_to_graph_edge.get(&belt_id)
            && let Some(graph_edge) = self.graph_edges.get(graph_edge_idx)
            && graph_edge.to.kind.is_input()
        {
            return true;
        }
        false
    }

    // === Unified Graph Edge Methods ===

    /// Builds the unified graph edges from existing edges and router belt lists.
    ///
    /// This is a one-time migration that converts the legacy Edge and RouterArrays
    /// representations into the unified GraphEdge format.
    ///
    /// If GraphEdges were explicitly added (via add_graph_edge) and there are no
    /// legacy edges to convert, preserve the existing GraphEdges.
    fn build_graph_edges(&mut self) {
        // Check if we should preserve existing GraphEdges:
        // - GraphEdges exist (added via add_graph_edge)
        // - No legacy edges to convert
        // - All routers use buffer-only model (no belt lists to derive from)
        let has_explicit_graph_edges = !self.graph_edges.is_empty();
        let has_legacy_edges = !self.edges.is_empty();
        let all_routers_buffer_only = (0..self.router_arrays.len()).all(|rid| {
            let router_id = RouterId::new(rid as u32, 0);
            self.router_arrays.uses_buffer_model(router_id)
        });

        if has_explicit_graph_edges && !has_legacy_edges && all_routers_buffer_only {
            // Preserve existing GraphEdges - they were explicitly added for buffer-mode routers
            return;
        }

        self.graph_edges.clear();
        self.belt_to_graph_edge.clear();

        // Convert existing edges (node-to-node connections)
        for edge in &self.edges {
            let from = GraphConnectionHandle::new(
                edge.from.node.into(),
                match edge.from.kind {
                    ConnectionKind::Input => GraphConnectionKind::Input,
                    ConnectionKind::Output => GraphConnectionKind::Output,
                },
                edge.from.index,
            );
            let to = GraphConnectionHandle::new(
                edge.to.node.into(),
                match edge.to.kind {
                    ConnectionKind::Input => GraphConnectionKind::Input,
                    ConnectionKind::Output => GraphConnectionKind::Output,
                },
                edge.to.index,
            );
            let graph_edge = GraphEdge::new(edge.belt, from, to);
            self.belt_to_graph_edge
                .insert(edge.belt, self.graph_edges.len());
            self.graph_edges.push(graph_edge);
        }

        // Convert router belt connections
        for rid in 0..self.router_arrays.len() {
            let router_id = RouterId::new(rid as u32, 0);
            let router_node = GraphNode::Router(router_id);

            // Priority input belts (belts that feed into router)
            for (idx, &belt_id) in self
                .router_arrays
                .priority_input_belts(router_id)
                .iter()
                .enumerate()
            {
                // Skip belts already added (prevents duplicates)
                if self.belt_to_graph_edge.contains_key(&belt_id) {
                    continue;
                }
                // Find the source of this belt from existing edges
                if let Some(source) = self.find_belt_source(belt_id) {
                    // Skip router→router edges (forbidden topology)
                    if source.is_router() {
                        tracing::warn!(
                            "Skipping forbidden router→router edge: belt {:?} from {:?} to {:?}",
                            belt_id,
                            source,
                            router_node
                        );
                        continue;
                    }
                    let from = GraphConnectionHandle::new(
                        source,
                        GraphConnectionKind::Output,
                        0, // Source output index (approximation)
                    );
                    let to = GraphConnectionHandle::new(
                        router_node,
                        GraphConnectionKind::RouterPriorityInput,
                        idx,
                    );
                    let graph_edge = GraphEdge::new(belt_id, from, to);
                    self.belt_to_graph_edge
                        .insert(belt_id, self.graph_edges.len());
                    self.graph_edges.push(graph_edge);
                }
            }

            // Round-robin input belts
            for (idx, &belt_id) in self
                .router_arrays
                .rr_input_belts(router_id)
                .iter()
                .enumerate()
            {
                // Skip belts already added (prevents duplicates)
                if self.belt_to_graph_edge.contains_key(&belt_id) {
                    continue;
                }
                if let Some(source) = self.find_belt_source(belt_id) {
                    // Skip router→router edges (forbidden topology)
                    if source.is_router() {
                        tracing::warn!(
                            "Skipping forbidden router→router edge: belt {:?} from {:?} to {:?}",
                            belt_id,
                            source,
                            router_node
                        );
                        continue;
                    }
                    let from = GraphConnectionHandle::new(source, GraphConnectionKind::Output, 0);
                    let to = GraphConnectionHandle::new(
                        router_node,
                        GraphConnectionKind::RouterRrInput,
                        idx,
                    );
                    let graph_edge = GraphEdge::new(belt_id, from, to);
                    self.belt_to_graph_edge
                        .insert(belt_id, self.graph_edges.len());
                    self.graph_edges.push(graph_edge);
                }
            }

            // Priority output belts (belts that router feeds into)
            for (idx, &belt_id) in self
                .router_arrays
                .priority_output_belts(router_id)
                .iter()
                .enumerate()
            {
                // Skip belts already added (prevents duplicates)
                if self.belt_to_graph_edge.contains_key(&belt_id) {
                    continue;
                }
                if let Some(dest) = self.find_belt_destination(belt_id) {
                    // Skip router→router edges (forbidden topology)
                    if dest.is_router() {
                        tracing::warn!(
                            "Skipping forbidden router→router edge: belt {:?} from {:?} to {:?}",
                            belt_id,
                            router_node,
                            dest
                        );
                        continue;
                    }
                    let from = GraphConnectionHandle::new(
                        router_node,
                        GraphConnectionKind::RouterPriorityOutput,
                        idx,
                    );
                    let to = GraphConnectionHandle::new(
                        dest,
                        GraphConnectionKind::Input,
                        0, // Destination input index (approximation)
                    );
                    let graph_edge = GraphEdge::new(belt_id, from, to);
                    self.belt_to_graph_edge
                        .insert(belt_id, self.graph_edges.len());
                    self.graph_edges.push(graph_edge);
                }
            }

            // Round-robin output belts
            for (idx, &belt_id) in self
                .router_arrays
                .rr_output_belts(router_id)
                .iter()
                .enumerate()
            {
                // Skip belts already added (prevents duplicates)
                if self.belt_to_graph_edge.contains_key(&belt_id) {
                    continue;
                }
                if let Some(dest) = self.find_belt_destination(belt_id) {
                    // Skip router→router edges (forbidden topology)
                    if dest.is_router() {
                        tracing::warn!(
                            "Skipping forbidden router→router edge: belt {:?} from {:?} to {:?}",
                            belt_id,
                            router_node,
                            dest
                        );
                        continue;
                    }
                    let from = GraphConnectionHandle::new(
                        router_node,
                        GraphConnectionKind::RouterRrOutput,
                        idx,
                    );
                    let to = GraphConnectionHandle::new(dest, GraphConnectionKind::Input, 0);
                    let graph_edge = GraphEdge::new(belt_id, from, to);
                    self.belt_to_graph_edge
                        .insert(belt_id, self.graph_edges.len());
                    self.graph_edges.push(graph_edge);
                }
            }
        }
    }

    /// Finds the source node for a belt by checking existing edges and endpoint overrides.
    fn find_belt_source(&self, belt_id: BeltId) -> Option<GraphNode> {
        // Check explicit endpoint overrides first (from RouterEdgeSpec)
        if let Some(&source) = self.router_belt_sources.get(&belt_id) {
            return Some(source);
        }
        // Check existing edges
        for edge in &self.edges {
            if edge.belt == belt_id {
                return Some(edge.from.node.into());
            }
        }
        // Check if belt is output of another router
        for rid in 0..self.router_arrays.len() {
            let router_id = RouterId::new(rid as u32, 0);
            if self
                .router_arrays
                .all_output_belts(router_id)
                .any(|b| b == belt_id)
            {
                return Some(GraphNode::Router(router_id));
            }
        }
        None
    }

    /// Finds the destination node for a belt by checking existing edges and endpoint overrides.
    fn find_belt_destination(&self, belt_id: BeltId) -> Option<GraphNode> {
        // Check explicit endpoint overrides first (from RouterEdgeSpec)
        if let Some(&dest) = self.router_belt_destinations.get(&belt_id) {
            return Some(dest);
        }
        // Check existing edges
        for edge in &self.edges {
            if edge.belt == belt_id {
                return Some(edge.to.node.into());
            }
        }
        // Check if belt is input to another router
        for rid in 0..self.router_arrays.len() {
            let router_id = RouterId::new(rid as u32, 0);
            if self
                .router_arrays
                .all_input_belts(router_id)
                .any(|b| b == belt_id)
            {
                return Some(GraphNode::Router(router_id));
            }
        }
        None
    }

    /// Returns a reference to the graph edges.
    pub fn graph_edges(&self) -> &[GraphEdge] {
        &self.graph_edges
    }

    // === Execution Order and Batch Schedule Methods ===

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    pub(super) fn recompute_execution_order(&mut self) {
        let _span = tracing::trace_span!("recompute_execution_order").entered();

        // Rebuild unified graph edges from current topology (edges + router arrays)
        self.build_graph_edges();

        // Refresh router belt membership (topology may have changed)
        self.compute_router_belt_membership();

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

        // Build condensation DAG and topologically sort
        let sorted_sccs = topological_sort_sccs(&graph, &sccs);

        // Flatten SCCs, sorting by ID within each SCC for determinism
        self.execution_order.clear();
        for scc_idx in sorted_sccs {
            let mut components: Vec<ExecutionStep> =
                sccs[scc_idx].iter().map(|&v| vertex_to_step[v]).collect();
            components.sort_by_key(|s| s.ordering_key());
            self.execution_order.extend(components);
        }

        // Rebuild index tables for O(1) lookup
        self.rebuild_index_tables();

        // Resize wake bitmap (clear and resize in one operation)
        self.wake_bitmap
            .clear_and_resize(self.execution_order.len());

        // Build batch schedule using the same SCCs
        self.batch_schedule = self.build_batch_schedule(&graph, &sccs, &step_to_vertex);

        self.order_dirty = false;
    }

    /// Converts a GraphNode to the corresponding ExecutionStep.
    ///
    /// With the unified ExecutionStep, this is now a simple wrapping.
    fn graph_node_to_execution_step(node: GraphNode) -> ExecutionStep {
        ExecutionStep::Node(node)
    }

    /// Builds the dependency graph over all components.
    /// Returns (adjacency list, vertex->step map, step->vertex map).
    fn build_dependency_graph(
        &self,
    ) -> (
        Vec<Vec<usize>>,
        Vec<ExecutionStep>,
        HashMap<ExecutionStep, usize>,
    ) {
        let mut step_to_vertex: HashMap<ExecutionStep, usize> = HashMap::new();
        let mut vertex_to_step: Vec<ExecutionStep> = Vec::new();

        // Add all components as vertices
        for i in 0..self.factory_arrays.len() {
            let step = ExecutionStep::Node(GraphNode::Factory(FactoryId::new(i as u32, 0)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.storages.len() {
            let step = ExecutionStep::Node(GraphNode::Storage(StorageId::new(i as u32, 0)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.belts.len() {
            let step = ExecutionStep::Belt(BeltId::new(i as u32, 0));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.router_arrays.len() {
            let step = ExecutionStep::Node(GraphNode::Router(RouterId::new(i as u32, 0)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }

        // Add station slots discovered from graph_edges (they're sparse, so scan edges)
        let mut seen_station_slots: HashSet<(GlobalStationId, StationSlotId)> = HashSet::new();
        for edge in &self.graph_edges {
            if let GraphNode::StationSlot(g, s) = edge.from.node
                && seen_station_slots.insert((g, s))
            {
                let step = ExecutionStep::Node(GraphNode::StationSlot(g, s));
                step_to_vertex.insert(step, vertex_to_step.len());
                vertex_to_step.push(step);
            }
            if let GraphNode::StationSlot(g, s) = edge.to.node
                && seen_station_slots.insert((g, s))
            {
                let step = ExecutionStep::Node(GraphNode::StationSlot(g, s));
                step_to_vertex.insert(step, vertex_to_step.len());
                vertex_to_step.push(step);
            }
        }

        let vertex_count = vertex_to_step.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); vertex_count];

        // Add dependency edges from unified graph_edges (single loop for all connections)
        for edge in &self.graph_edges {
            let belt_step = ExecutionStep::Belt(edge.belt);
            let Some(&belt_vertex) = step_to_vertex.get(&belt_step) else {
                continue;
            };

            // Source node → Belt (producer must run before its output belt transfers)
            let from_step = Self::graph_node_to_execution_step(edge.from.node);
            if let Some(&from_vertex) = step_to_vertex.get(&from_step) {
                graph[from_vertex].push(belt_vertex);
            }

            // Belt → Destination node (belt must transfer before consumer runs)
            let to_step = Self::graph_node_to_execution_step(edge.to.node);
            if let Some(&to_vertex) = step_to_vertex.get(&to_step) {
                graph[belt_vertex].push(to_vertex);
            }
        }

        (graph, vertex_to_step, step_to_vertex)
    }

    /// Rebuilds the index tables for O(1) lookup from component ID to execution order index.
    fn rebuild_index_tables(&mut self) {
        // Clear and resize index tables
        self.belt_to_order_index.clear();
        self.belt_to_order_index
            .resize(self.belts.len(), usize::MAX);

        self.router_to_order_index.clear();
        self.router_to_order_index
            .resize(self.router_arrays.len(), usize::MAX);

        // Node index table: factories first, then storages
        let node_count = self.factory_arrays.len() + self.storages.len();
        self.node_to_order_index.clear();
        self.node_to_order_index.resize(node_count, usize::MAX);

        // Station slot index table (uses HashMap for sparse station slots)
        self.station_slot_to_order_index.clear();

        // Build index tables
        for (idx, step) in self.execution_order.iter().enumerate() {
            match step {
                ExecutionStep::Belt(belt_id) => {
                    if belt_id.idx() < self.belt_to_order_index.len() {
                        self.belt_to_order_index[belt_id.idx()] = idx;
                    }
                }
                ExecutionStep::Node(graph_node) => match graph_node {
                    GraphNode::Router(router_id) => {
                        if router_id.idx() < self.router_to_order_index.len() {
                            self.router_to_order_index[router_id.idx()] = idx;
                        }
                    }
                    GraphNode::Factory(fid) => {
                        if fid.idx() < self.node_to_order_index.len() {
                            self.node_to_order_index[fid.idx()] = idx;
                        }
                    }
                    GraphNode::Storage(sid) => {
                        let flat_idx = self.factory_arrays.len() + sid.idx();
                        if flat_idx < self.node_to_order_index.len() {
                            self.node_to_order_index[flat_idx] = idx;
                        }
                    }
                    GraphNode::StationSlot(global_id, slot_id) => {
                        self.station_slot_to_order_index
                            .insert((*global_id, *slot_id), idx);
                    }
                },
            }
        }
    }

    /// Computes factory-to-belt indices for O(1) upstream/downstream belt lookup.
    ///
    /// Builds `factory_to_upstream_belts` and `factory_to_downstream_belts` from edges.
    /// Called during segment construction and when topology changes.
    fn compute_factory_belt_indices(&mut self) {
        let factory_count = self.factory_arrays.len();

        // Clear and resize
        self.factory_to_upstream_belts.clear();
        self.factory_to_upstream_belts
            .resize(factory_count, Vec::new());
        self.factory_to_downstream_belts.clear();
        self.factory_to_downstream_belts
            .resize(factory_count, Vec::new());

        // Populate from edges
        for edge in &self.edges {
            // Upstream: edge.to is the factory's input
            if let NodeId::Factory(fid) = edge.to.node
                && fid.idx() < factory_count
            {
                self.factory_to_upstream_belts[fid.idx()].push(edge.belt);
            }
            // Downstream: edge.from is the factory's output
            if let NodeId::Factory(fid) = edge.from.node
                && fid.idx() < factory_count
            {
                self.factory_to_downstream_belts[fid.idx()].push(edge.belt);
            }
        }
    }

    /// Derives station slot adjacency maps from graph_edges.
    ///
    /// Populates `station_slot_input_belts` and `station_slot_output_belts` for O(1)
    /// lookup of belts connected to each station slot. Only topology data is rebuilt;
    /// station slot runtime state is preserved.
    fn derive_station_slot_adjacency(&mut self) {
        self.station_slot_input_belts.clear();
        self.station_slot_output_belts.clear();

        for edge in &self.graph_edges {
            // Belt feeds INTO station slot (station slot is consumer)
            if let GraphNode::StationSlot(g, s) = edge.to.node {
                self.station_slot_input_belts
                    .entry((g, s))
                    .or_default()
                    .push(edge.belt);
            }
            // Station slot feeds OUT to belt (station slot is producer)
            if let GraphNode::StationSlot(g, s) = edge.from.node {
                self.station_slot_output_belts
                    .entry((g, s))
                    .or_default()
                    .push(edge.belt);
            }
        }
    }

    // === Batch Execution Schedule ===

    /// Builds the batch schedule using pre-computed SCCs from recompute_execution_order.
    ///
    /// This method computes topological layers from the SCC condensation DAG,
    /// builds conflict graphs for belts within each layer, and partitions
    /// components into batches that can execute together.
    fn build_batch_schedule(
        &self,
        graph: &[Vec<usize>],
        sccs: &[Vec<usize>],
        step_to_vertex: &HashMap<ExecutionStep, usize>,
    ) -> BatchSchedule {
        if sccs.is_empty() {
            return BatchSchedule::default();
        }

        // Build mapping from vertex to SCC index
        let mut vertex_to_scc = vec![0usize; graph.len()];
        for (scc_idx, scc) in sccs.iter().enumerate() {
            for &v in scc {
                vertex_to_scc[v] = scc_idx;
            }
        }

        // Compute layer index for each SCC
        let scc_layers = self.compute_scc_layers(sccs, graph, &vertex_to_scc);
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
                    idx
                });

                // Add step to SCC block
                scc_blocks[block_idx].steps.push(BatchStep::Scalar(*step));
                match step {
                    ExecutionStep::Belt(_) => {
                        // Will attempt batching later
                    }
                    ExecutionStep::Node(GraphNode::Router(_)) => {
                        // Routers in SCCs execute as scalars (no separate tracking needed)
                    }
                    ExecutionStep::Node(GraphNode::Factory(_)) => {
                        // Will attempt batching later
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

        // Build batch layers
        let mut batch_layers = Vec::with_capacity(num_layers);

        for layer_idx in 0..num_layers {
            // Build conflict graph for belts in this layer
            let belt_conflicts = self.build_belt_conflict_graph(&layer_belts[layer_idx]);
            let belt_batches = partition_into_batches(&layer_belts[layer_idx], &belt_conflicts);

            // Build conflict graph for routers in this layer
            let router_conflicts = self.build_router_conflict_graph(&layer_routers[layer_idx]);
            let router_batches =
                partition_into_batches(&layer_routers[layer_idx], &router_conflicts);

            // Factories: assume all independent (no shared connections within a layer)
            let factory_batches = if layer_factories[layer_idx].is_empty() {
                vec![]
            } else {
                vec![BatchGroup::new(layer_factories[layer_idx].clone())]
            };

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

        // Build order_to_batch mapping
        let order_to_batch =
            self.build_order_to_batch_mapping(&batch_layers, &scc_blocks, step_to_vertex);

        BatchSchedule {
            layers: batch_layers,
            scc_blocks,
            order_to_batch,
        }
    }

    /// Computes layer index for each SCC in the condensation DAG.
    ///
    /// Layer 0 contains SCCs with no incoming edges (sources).
    /// Layer N contains SCCs whose predecessors are all in layers 0..N-1.
    fn compute_scc_layers(
        &self,
        sccs: &[Vec<usize>],
        graph: &[Vec<usize>],
        vertex_to_scc: &[usize],
    ) -> Vec<usize> {
        let scc_count = sccs.len();
        if scc_count == 0 {
            return vec![];
        }

        // Build condensation DAG
        let mut dag: Vec<HashSet<usize>> = vec![HashSet::new(); scc_count];
        for (u, edges) in graph.iter().enumerate() {
            let su = vertex_to_scc[u];
            for &v in edges {
                let sv = vertex_to_scc[v];
                if su != sv {
                    dag[su].insert(sv);
                }
            }
        }

        // Build predecessor list
        let mut preds: Vec<Vec<usize>> = vec![Vec::new(); scc_count];
        for (u, outs) in dag.iter().enumerate() {
            for &v in outs {
                preds[v].push(u);
            }
        }

        // Compute layers via longest path (topological order)
        let mut layer = vec![0usize; scc_count];
        let mut in_degree = vec![0usize; scc_count];

        for outs in &dag {
            for &v in outs {
                in_degree[v] += 1;
            }
        }

        // Process in topological order using Kahn's algorithm
        let mut queue: Vec<usize> = (0..scc_count).filter(|&i| in_degree[i] == 0).collect();
        queue.sort_by_key(|&scc_idx| sccs[scc_idx].iter().min().copied().unwrap_or(usize::MAX));

        let mut idx = 0;
        while idx < queue.len() {
            let s = queue[idx];
            idx += 1;

            // Layer is 1 + max of predecessor layers
            if let Some(max_pred) = preds[s].iter().map(|&p| layer[p]).max() {
                layer[s] = max_pred + 1;
            }

            // Add successors with no remaining predecessors
            for &v in &dag[s] {
                in_degree[v] -= 1;
                if in_degree[v] == 0 {
                    queue.push(v);
                }
            }
        }

        layer
    }

    /// Builds conflict graph for belts within a layer.
    ///
    /// Two belts conflict if:
    /// - They share a sink (same destination node + port)
    /// - They share a source (same source node + port)
    /// - They contend on the same router (both are inputs or both are outputs)
    fn build_belt_conflict_graph(&self, belt_ids: &[BeltId]) -> HashMap<BeltId, HashSet<BeltId>> {
        let mut conflicts: HashMap<BeltId, HashSet<BeltId>> = HashMap::new();

        // Initialize empty conflict sets
        for &bid in belt_ids {
            conflicts.insert(bid, HashSet::new());
        }

        if belt_ids.is_empty() {
            return conflicts;
        }

        // Find belts that share sinks/sources
        let mut connection_to_belts: HashMap<ConnectionIdentity, Vec<BeltId>> = HashMap::new();

        for &bid in belt_ids {
            if let Some(&edge_idx) = self.belt_to_edge.get(&bid)
                && let Some(edge) = self.edges.get(edge_idx)
            {
                // Source connection
                let source_conn = ConnectionIdentity {
                    node: edge.from.node,
                    connection_index: edge.from.index,
                    is_input: false,
                };
                connection_to_belts
                    .entry(source_conn)
                    .or_default()
                    .push(bid);

                // Sink connection
                let sink_conn = ConnectionIdentity {
                    node: edge.to.node,
                    connection_index: edge.to.index,
                    is_input: true,
                };
                connection_to_belts.entry(sink_conn).or_default().push(bid);
            }
        }

        // Belts sharing a connection conflict
        for belts in connection_to_belts.values() {
            for i in 0..belts.len() {
                for j in (i + 1)..belts.len() {
                    if let Some(set) = conflicts.get_mut(&belts[i]) {
                        set.insert(belts[j]);
                    }
                    if let Some(set) = conflicts.get_mut(&belts[j]) {
                        set.insert(belts[i]);
                    }
                }
            }
        }

        // Find belts that contend on routers
        let belt_id_set: HashSet<BeltId> = belt_ids.iter().copied().collect();

        for router_idx in 0..self.router_arrays.len() {
            let rid = RouterId::new(router_idx as u32, 0);

            // Input belts of this router that are in our layer
            let input_belts: Vec<BeltId> = self
                .router_arrays
                .all_input_belts(rid)
                .filter(|b| belt_id_set.contains(b))
                .collect();

            // Output belts of this router that are in our layer
            let output_belts: Vec<BeltId> = self
                .router_arrays
                .all_output_belts(rid)
                .filter(|b| belt_id_set.contains(b))
                .collect();

            // All input belts conflict with each other
            for i in 0..input_belts.len() {
                for j in (i + 1)..input_belts.len() {
                    if let Some(set) = conflicts.get_mut(&input_belts[i]) {
                        set.insert(input_belts[j]);
                    }
                    if let Some(set) = conflicts.get_mut(&input_belts[j]) {
                        set.insert(input_belts[i]);
                    }
                }
            }

            // All output belts conflict with each other
            for i in 0..output_belts.len() {
                for j in (i + 1)..output_belts.len() {
                    if let Some(set) = conflicts.get_mut(&output_belts[i]) {
                        set.insert(output_belts[j]);
                    }
                    if let Some(set) = conflicts.get_mut(&output_belts[j]) {
                        set.insert(output_belts[i]);
                    }
                }
            }
        }

        conflicts
    }

    /// Builds conflict graph for routers within a layer.
    ///
    /// Two routers conflict if they share ANY belt (input or output). This ensures
    /// that routers in the same batch never contend for the same belt, which is
    /// critical for determinism: if two routers could read from/write to the same
    /// belt, their execution order would affect the final state.
    ///
    /// The conflict graph is used by `partition_into_batches` to group routers
    /// into conflict-free batches via greedy graph coloring.
    fn build_router_conflict_graph(
        &self,
        router_ids: &[RouterId],
    ) -> HashMap<RouterId, HashSet<RouterId>> {
        let mut conflicts: HashMap<RouterId, HashSet<RouterId>> = HashMap::new();

        // Initialize empty conflict sets
        for &rid in router_ids {
            conflicts.insert(rid, HashSet::new());
        }

        if router_ids.len() <= 1 {
            return conflicts;
        }

        // Build belt -> routers mapping
        let mut belt_to_routers: HashMap<BeltId, Vec<RouterId>> = HashMap::new();

        for &rid in router_ids {
            // Add all input belts
            for belt_id in self.router_arrays.all_input_belts(rid) {
                belt_to_routers.entry(belt_id).or_default().push(rid);
            }
            // Add all output belts
            for belt_id in self.router_arrays.all_output_belts(rid) {
                belt_to_routers.entry(belt_id).or_default().push(rid);
            }
        }

        // Routers sharing a belt conflict
        for routers in belt_to_routers.values() {
            for i in 0..routers.len() {
                for j in (i + 1)..routers.len() {
                    if let Some(set) = conflicts.get_mut(&routers[i]) {
                        set.insert(routers[j]);
                    }
                    if let Some(set) = conflicts.get_mut(&routers[j]) {
                        set.insert(routers[i]);
                    }
                }
            }
        }

        conflicts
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

    /// Returns the execution order index for a belt.
    #[inline]
    pub(super) fn belt_order_index(&self, belt_id: BeltId) -> Option<usize> {
        self.belt_to_order_index
            .get(belt_id.idx())
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a router.
    #[inline]
    pub(super) fn router_order_index(&self, router_id: RouterId) -> Option<usize> {
        self.router_to_order_index
            .get(router_id.idx())
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a node.
    #[inline]
    pub(super) fn node_order_index(&self, node_id: NodeId) -> Option<usize> {
        let flat_idx = match node_id {
            NodeId::Factory(fid) => Some(fid.idx()),
            NodeId::Storage(sid) => Some(self.factory_arrays.len() + sid.idx()),
            NodeId::StationSlot(_, _) => None, // Not indexed segment-locally
            NodeId::Router(rid) => return self.router_order_index(rid),
        };
        flat_idx.and_then(|idx| {
            self.node_to_order_index
                .get(idx)
                .copied()
                .filter(|&i| i != usize::MAX)
        })
    }

    /// Returns the execution order index for a graph node (unified representation).
    #[inline]
    fn graph_node_order_index(&self, node: GraphNode) -> Option<usize> {
        match node {
            GraphNode::Factory(fid) => self.node_order_index(NodeId::Factory(fid)),
            GraphNode::Storage(sid) => self.node_order_index(NodeId::Storage(sid)),
            GraphNode::StationSlot(g, s) => self.station_slot_to_order_index.get(&(g, s)).copied(),
            GraphNode::Router(rid) => self.router_order_index(rid),
        }
    }

    /// Wakes a component in the wake bitmap by its execution order index.
    #[inline]
    fn wake_in_bitmap(&mut self, idx: usize) {
        if idx < self.wake_bitmap.len() {
            self.wake_bitmap.set(idx);
        }
    }

    // === Cross-Segment Item Transfer Methods ===

    /// Accepts items from a cross-segment edge into an input connection.
    ///
    /// Called by World when transferring items from a source segment to this
    /// destination segment via a cross-segment edge.
    pub fn accept_cross_segment_input(
        &mut self,
        to_node: NodeId,
        to_input_idx: usize,
        stack: crate::logistics::Stack,
    ) {
        match to_node {
            NodeId::Factory(fid) => {
                if let Some(conn) = self.factory_arrays.input_connection_mut(fid, to_input_idx) {
                    // Try to accept the stack into the input connection
                    if conn.accept_stack(&stack) {
                        // Wake the factory since it received input
                        self.factory_arrays.wake(fid);
                    }
                }
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.idx()) {
                    // Push items into storage
                    // Note: Storage::push takes u16, so cap multiplicity and use saturating ops
                    let multiplicity = u16::try_from(stack.multiplicity.max(1)).unwrap_or(u16::MAX);
                    let total_items = stack.item_count.saturating_mul(multiplicity);
                    storage.push(stack.item_type, total_items);
                }
            }
            // Station slots use drone logistics, not belt cross-segment connections
            NodeId::StationSlot(_, _) => {}
            // Routers use buffer-based connections (to be implemented in Phase 2)
            NodeId::Router(_) => {}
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
        from_node: NodeId,
        from_output_idx: usize,
    ) -> Option<crate::logistics::Stack> {
        match from_node {
            NodeId::Factory(fid) => {
                if let Some(conn) = self
                    .factory_arrays
                    .output_connection_mut(fid, from_output_idx)
                {
                    // Try to take a single stack from the output connection
                    if let Some(stack) = conn.take_output_stack() {
                        return Some(stack);
                    }
                }
                None
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.idx()) {
                    // Pull items from storage
                    let stack_size = 1;
                    let max_stacks = 1;
                    let stacks = storage.pull(max_stacks, stack_size);
                    if let Some(first) = stacks.into_iter().next() {
                        return Some(first);
                    }
                }
                None
            }
            // Station slots use drone logistics, not belt cross-segment connections
            NodeId::StationSlot(_, _) => None,
            // Routers use buffer-based connections (to be implemented in Phase 2)
            NodeId::Router(_) => None,
        }
    }
}

/// Tarjan's strongly connected components algorithm.
/// Returns a list of SCCs, where each SCC is a list of vertex indices.
fn tarjan_scc(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = graph.len();
    let mut index_counter = 0;
    let mut stack = Vec::new();
    let mut on_stack = vec![false; n];
    let mut index = vec![usize::MAX; n];
    let mut lowlink = vec![usize::MAX; n];
    let mut sccs = Vec::new();

    #[allow(clippy::too_many_arguments)]
    fn strongconnect(
        v: usize,
        graph: &[Vec<usize>],
        index_counter: &mut usize,
        stack: &mut Vec<usize>,
        on_stack: &mut [bool],
        index: &mut [usize],
        lowlink: &mut [usize],
        sccs: &mut Vec<Vec<usize>>,
    ) {
        index[v] = *index_counter;
        lowlink[v] = *index_counter;
        *index_counter += 1;
        stack.push(v);
        on_stack[v] = true;

        for &w in &graph[v] {
            if index[w] == usize::MAX {
                // Successor w has not yet been visited; recurse on it
                strongconnect(
                    w,
                    graph,
                    index_counter,
                    stack,
                    on_stack,
                    index,
                    lowlink,
                    sccs,
                );
                lowlink[v] = lowlink[v].min(lowlink[w]);
            } else if on_stack[w] {
                // Successor w is on stack and hence in the current SCC
                lowlink[v] = lowlink[v].min(index[w]);
            }
        }

        // If v is a root node, pop the stack and generate an SCC
        if lowlink[v] == index[v] {
            let mut scc = Vec::new();
            loop {
                let w = stack.pop().unwrap();
                on_stack[w] = false;
                scc.push(w);
                if w == v {
                    break;
                }
            }
            sccs.push(scc);
        }
    }

    for v in 0..n {
        if index[v] == usize::MAX {
            strongconnect(
                v,
                graph,
                &mut index_counter,
                &mut stack,
                &mut on_stack,
                &mut index,
                &mut lowlink,
                &mut sccs,
            );
        }
    }

    sccs
}

/// Topologically sorts SCCs and returns indices in execution order.
fn topological_sort_sccs(graph: &[Vec<usize>], sccs: &[Vec<usize>]) -> Vec<usize> {
    if sccs.is_empty() {
        return Vec::new();
    }

    // Build mapping from vertex to SCC index
    let mut vertex_to_scc = vec![0usize; graph.len()];
    for (scc_idx, scc) in sccs.iter().enumerate() {
        for &v in scc {
            vertex_to_scc[v] = scc_idx;
        }
    }

    // Build condensation DAG (edges between SCCs)
    let scc_count = sccs.len();
    let mut condensation: Vec<HashSet<usize>> = vec![HashSet::new(); scc_count];
    let mut in_degree = vec![0usize; scc_count];

    for (v, neighbors) in graph.iter().enumerate() {
        let v_scc = vertex_to_scc[v];
        for &w in neighbors {
            let w_scc = vertex_to_scc[w];
            if v_scc != w_scc && !condensation[v_scc].contains(&w_scc) {
                condensation[v_scc].insert(w_scc);
                in_degree[w_scc] += 1;
            }
        }
    }

    // Kahn's algorithm for topological sort using VecDeque
    use std::collections::VecDeque;

    let mut queue: VecDeque<usize> = (0..scc_count).filter(|&i| in_degree[i] == 0).collect();
    // Sort initially by first vertex for determinism
    let mut queue_vec: Vec<usize> = queue.drain(..).collect();
    queue_vec.sort_by_key(|&scc_idx| sccs[scc_idx].iter().min().copied().unwrap_or(usize::MAX));
    queue = queue_vec.into_iter().collect();

    let mut result = Vec::with_capacity(scc_count);

    while let Some(scc_idx) = queue.pop_front() {
        result.push(scc_idx);

        // Collect neighbors and sort for determinism
        let mut neighbors: Vec<usize> = condensation[scc_idx].iter().copied().collect();
        neighbors.sort_by_key(|&neighbor_scc| {
            sccs[neighbor_scc]
                .iter()
                .min()
                .copied()
                .unwrap_or(usize::MAX)
        });

        for neighbor_scc in neighbors {
            in_degree[neighbor_scc] -= 1;
            if in_degree[neighbor_scc] == 0 {
                // Insert in sorted position for determinism
                let insert_pos = queue
                    .iter()
                    .position(|&q_scc| {
                        sccs[q_scc].iter().min().copied().unwrap_or(usize::MAX)
                            > sccs[neighbor_scc]
                                .iter()
                                .min()
                                .copied()
                                .unwrap_or(usize::MAX)
                    })
                    .unwrap_or(queue.len());
                queue.insert(insert_pos, neighbor_scc);
            }
        }
    }

    result
}

/// Runs a router by borrowing belt references from the belts vec.
/// Updates the round-robin indices in the router arrays after execution.
fn run_router_with_arrays(router_arrays: &mut RouterArrays, id: RouterId, belts: &mut [Belt]) {
    // Tag each belt index with its destination category
    #[derive(Clone, Copy)]
    enum Category {
        PriorityInput,
        RrInput,
        PriorityOutput,
        RrOutput,
    }

    // Collect all valid belt indices with their categories
    let belts_len = belts.len();
    let mut indexed: Vec<(usize, Category)> = Vec::new();

    for belt_id in router_arrays.priority_input_belts(id) {
        let idx = belt_id.idx();
        if idx < belts_len {
            indexed.push((idx, Category::PriorityInput));
        }
    }
    for belt_id in router_arrays.rr_input_belts(id) {
        let idx = belt_id.idx();
        if idx < belts_len {
            indexed.push((idx, Category::RrInput));
        }
    }
    for belt_id in router_arrays.priority_output_belts(id) {
        let idx = belt_id.idx();
        if idx < belts_len {
            indexed.push((idx, Category::PriorityOutput));
        }
    }
    for belt_id in router_arrays.rr_output_belts(id) {
        let idx = belt_id.idx();
        if idx < belts_len {
            indexed.push((idx, Category::RrOutput));
        }
    }

    // Sort by index to enable safe split_at_mut partitioning
    indexed.sort_by_key(|&(idx, _)| idx);

    // Verify uniqueness (belt can't appear in multiple categories)
    debug_assert!(
        indexed.windows(2).all(|w| w[0].0 != w[1].0),
        "belt indices must be distinct across all router input/output lists"
    );

    // Collect mutable references using split_at_mut
    let mut priority_inputs: Vec<&mut Belt> = Vec::new();
    let mut rr_inputs: Vec<&mut Belt> = Vec::new();
    let mut priority_outputs: Vec<&mut Belt> = Vec::new();
    let mut rr_outputs: Vec<&mut Belt> = Vec::new();

    let mut remaining = belts;
    let mut offset = 0;

    for (idx, category) in indexed {
        let local_idx = idx - offset;
        let (left, right) = remaining.split_at_mut(local_idx + 1);
        let belt_ref = &mut left[local_idx];

        match category {
            Category::PriorityInput => priority_inputs.push(belt_ref),
            Category::RrInput => rr_inputs.push(belt_ref),
            Category::PriorityOutput => priority_outputs.push(belt_ref),
            Category::RrOutput => rr_outputs.push(belt_ref),
        }

        remaining = right;
        offset = idx + 1;
    }

    // Execute routing directly through RouterArrays
    router_arrays.execute_routing(
        id,
        &mut priority_inputs,
        &mut rr_inputs,
        &mut priority_outputs,
        &mut rr_outputs,
    );
}

/// Represents a source endpoint (outputs items to belt).
#[allow(dead_code)] // Router variant will be used when buffer infrastructure is added
enum SourceKind {
    Factory(FactoryId, usize),
    Storage(StorageId),
    StationSlot(SegmentLocalStationId, StationSlotId),
    Router(RouterId, usize),
}

/// Represents a sink endpoint (receives items from belt).
#[allow(dead_code)] // Router variant will be used when buffer infrastructure is added
enum SinkKind {
    Factory(FactoryId, usize),
    Storage(StorageId),
    StationSlot(SegmentLocalStationId, StationSlotId),
    Router(RouterId, usize),
}

// =============================================================================
// GraphEdge-based endpoint types (for unified router support)
// =============================================================================

/// Represents a source endpoint in the graph-unified model.
/// Includes router port type information for proper buffer access.
#[allow(dead_code)] // Used in endpoints_for_graph_edge, wired up in Phase 3
enum GraphSourceKind {
    Factory(FactoryId, usize),
    Storage(StorageId),
    StationSlot(SegmentLocalStationId, StationSlotId),
    /// Router output buffer source.
    /// `is_priority`: true for priority output, false for round-robin output.
    RouterOutput {
        id: RouterId,
        is_priority: bool,
        index: usize,
    },
}

/// Represents a sink endpoint in the graph-unified model.
/// Includes router port type information for proper buffer access.
#[allow(dead_code)] // Used in endpoints_for_graph_edge, wired up in Phase 3
enum GraphSinkKind {
    Factory(FactoryId, usize),
    Storage(StorageId),
    StationSlot(SegmentLocalStationId, StationSlotId),
    /// Router input buffer sink.
    /// `is_priority`: true for priority input, false for round-robin input.
    RouterInput {
        id: RouterId,
        is_priority: bool,
        index: usize,
    },
}

/// Classifies an edge's source connection into a SourceKind.
/// Returns None if the connection is from a different segment's station slot.
#[allow(dead_code)] // Used in tests
fn classify_source(conn: &ConnectionHandle, segment_id: SegmentId) -> Option<SourceKind> {
    if conn.kind != ConnectionKind::Output {
        return None;
    }
    match &conn.node {
        NodeId::Factory(id) => Some(SourceKind::Factory(*id, conn.index)),
        NodeId::Storage(id) => Some(SourceKind::Storage(*id)),
        NodeId::StationSlot(global_id, slot_id) => {
            // Only handle station slots from this segment
            if global_id.segment_id == segment_id {
                Some(SourceKind::StationSlot(global_id.local_id, *slot_id))
            } else {
                None // Cross-segment station slot, handled at World level
            }
        }
        NodeId::Router(id) => Some(SourceKind::Router(*id, conn.index)),
    }
}

/// Classifies an edge's sink connection into a SinkKind.
/// Returns None if the connection is to a different segment's station slot.
#[allow(dead_code)] // Used in tests
fn classify_sink(conn: &ConnectionHandle, segment_id: SegmentId) -> Option<SinkKind> {
    if conn.kind != ConnectionKind::Input {
        return None;
    }
    match &conn.node {
        NodeId::Factory(id) => Some(SinkKind::Factory(*id, conn.index)),
        NodeId::Storage(id) => Some(SinkKind::Storage(*id)),
        NodeId::StationSlot(global_id, slot_id) => {
            // Only handle station slots from this segment
            if global_id.segment_id == segment_id {
                Some(SinkKind::StationSlot(global_id.local_id, *slot_id))
            } else {
                None // Cross-segment station slot, handled at World level
            }
        }
        NodeId::Router(id) => Some(SinkKind::Router(*id, conn.index)),
    }
}

/// Classifies a GraphEdge's source connection into a GraphSourceKind.
/// Returns None if the connection is from a different segment's station slot.
#[allow(dead_code)] // Used in endpoints_for_graph_edge, wired up in Phase 3
fn classify_graph_source(
    conn: &GraphConnectionHandle,
    segment_id: SegmentId,
) -> Option<GraphSourceKind> {
    // Source must be an output-side connection
    if !conn.kind.is_output() {
        return None;
    }
    match &conn.node {
        GraphNode::Factory(id) => Some(GraphSourceKind::Factory(*id, conn.index)),
        GraphNode::Storage(id) => Some(GraphSourceKind::Storage(*id)),
        GraphNode::StationSlot(global_id, slot_id) => {
            if global_id.segment_id == segment_id {
                Some(GraphSourceKind::StationSlot(global_id.local_id, *slot_id))
            } else {
                None // Cross-segment station slot, handled at World level
            }
        }
        GraphNode::Router(id) => {
            let is_priority = matches!(conn.kind, GraphConnectionKind::RouterPriorityOutput);
            Some(GraphSourceKind::RouterOutput {
                id: *id,
                is_priority,
                index: conn.index,
            })
        }
    }
}

/// Classifies a GraphEdge's sink connection into a GraphSinkKind.
/// Returns None if the connection is to a different segment's station slot.
#[allow(dead_code)] // Used in endpoints_for_graph_edge, wired up in Phase 3
fn classify_graph_sink(
    conn: &GraphConnectionHandle,
    segment_id: SegmentId,
) -> Option<GraphSinkKind> {
    // Sink must be an input-side connection
    if !conn.kind.is_input() {
        return None;
    }
    match &conn.node {
        GraphNode::Factory(id) => Some(GraphSinkKind::Factory(*id, conn.index)),
        GraphNode::Storage(id) => Some(GraphSinkKind::Storage(*id)),
        GraphNode::StationSlot(global_id, slot_id) => {
            if global_id.segment_id == segment_id {
                Some(GraphSinkKind::StationSlot(global_id.local_id, *slot_id))
            } else {
                None // Cross-segment station slot, handled at World level
            }
        }
        GraphNode::Router(id) => {
            let is_priority = matches!(conn.kind, GraphConnectionKind::RouterPriorityInput);
            Some(GraphSinkKind::RouterInput {
                id: *id,
                is_priority,
                index: conn.index,
            })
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

/// Helper to build endpoints for a belt based on connected nodes inside this segment.
///
/// Uses N×N explicit match (9 cases for 3 source types × 3 sink types).
/// We classify source/sink first, then match on all pairs. Same-type pairs
/// (Factory-Factory, Storage-Storage, Station-Station) use specialized
/// `*_pair_mut` methods for safe borrowing from the same collection.
#[allow(dead_code)] // Legacy Edge-based API, being replaced by endpoints_for_graph_edge
fn endpoints_for_edge<'a>(
    edge: &Edge,
    segment_id: SegmentId,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
) -> BeltEndpoints<'a> {
    // Classify source and sink
    let source = classify_source(&edge.from, segment_id);
    let sink = classify_sink(&edge.to, segment_id);

    // Handle partial edges (router-managed endpoints)
    match (source, sink) {
        (None, None) => BeltEndpoints {
            input: None,
            output: None,
        },
        (Some(src), None) => {
            // Only source is valid - create input endpoint only
            let input = match src {
                SourceKind::Factory(id, idx) => factory_arrays
                    .output_connection_mut(id, idx)
                    .map(|c| c as &mut dyn BeltSource),
                SourceKind::Storage(id) => {
                    storages.get_mut(id.idx()).map(|s| s as &mut dyn BeltSource)
                }
                SourceKind::StationSlot(station, slot) => station_arrays
                    .slot_output_connection_mut(station, slot)
                    .map(|c| c as &mut dyn BeltSource),
                // Router buffers will be added in Phase 2
                SourceKind::Router(_, _) => None,
            };
            BeltEndpoints {
                input,
                output: None,
            }
        }
        (None, Some(snk)) => {
            // Only sink is valid - create output endpoint only
            let output = match snk {
                SinkKind::Factory(id, idx) => factory_arrays
                    .input_connection_mut(id, idx)
                    .map(|c| c as &mut dyn BeltSink),
                SinkKind::Storage(id) => storages.get_mut(id.idx()).map(|s| s as &mut dyn BeltSink),
                SinkKind::StationSlot(station, slot) => station_arrays
                    .slot_input_connection_mut(station, slot)
                    .map(|c| c as &mut dyn BeltSink),
                // Router buffers will be added in Phase 2
                SinkKind::Router(_, _) => None,
            };
            BeltEndpoints {
                input: None,
                output,
            }
        }
        (Some(source), Some(sink)) => {
            // Both valid - use existing logic
            endpoints_for_edge_both(source, sink, factory_arrays, storages, station_arrays)
        }
    }
}

/// Helper for edges with both source and sink valid.
/// Handles same-type pairs with specialized borrowing.
#[allow(dead_code)] // Legacy Edge-based API, being replaced by endpoints_for_graph_edge
fn endpoints_for_edge_both<'a>(
    source: SourceKind,
    sink: SinkKind,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
) -> BeltEndpoints<'a> {
    // Handle each pair type explicitly for safe borrowing
    match (source, sink) {
        // === Same-type pairs: use specialized *_pair_mut methods ===

        // Factory -> Factory
        (SourceKind::Factory(from_id, from_idx), SinkKind::Factory(to_id, to_idx)) => {
            let (output_conn, input_conn) =
                factory_arrays.connection_pair_mut(from_id, from_idx, to_id, to_idx);
            BeltEndpoints {
                input: output_conn.map(|c| c as &mut dyn BeltSource),
                output: input_conn.map(|c| c as &mut dyn BeltSink),
            }
        }
        // Storage -> Storage
        (SourceKind::Storage(from_id), SinkKind::Storage(to_id)) => {
            storage_pair_endpoints(storages, from_id, to_id)
        }
        // StationSlot -> StationSlot
        (
            SourceKind::StationSlot(from_station, from_slot),
            SinkKind::StationSlot(to_station, to_slot),
        ) => {
            let (output_conn, input_conn) = station_arrays.slot_connection_pair_mut(
                from_station,
                from_slot,
                to_station,
                to_slot,
            );
            BeltEndpoints {
                input: output_conn.map(|c| c as &mut dyn BeltSource),
                output: input_conn.map(|c| c as &mut dyn BeltSink),
            }
        }

        // === Cross-type pairs: borrows are disjoint by construction ===

        // Factory -> Storage
        (SourceKind::Factory(from_id, from_idx), SinkKind::Storage(to_id)) => BeltEndpoints {
            input: factory_arrays
                .output_connection_mut(from_id, from_idx)
                .map(|c| c as &mut dyn BeltSource),
            output: storages
                .get_mut(to_id.idx())
                .map(|s| s as &mut dyn BeltSink),
        },
        // Factory -> StationSlot
        (SourceKind::Factory(from_id, from_idx), SinkKind::StationSlot(to_station, to_slot)) => {
            BeltEndpoints {
                input: factory_arrays
                    .output_connection_mut(from_id, from_idx)
                    .map(|c| c as &mut dyn BeltSource),
                output: station_arrays
                    .slot_input_connection_mut(to_station, to_slot)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // Storage -> Factory
        (SourceKind::Storage(from_id), SinkKind::Factory(to_id, to_idx)) => BeltEndpoints {
            input: storages
                .get_mut(from_id.idx())
                .map(|s| s as &mut dyn BeltSource),
            output: factory_arrays
                .input_connection_mut(to_id, to_idx)
                .map(|c| c as &mut dyn BeltSink),
        },
        // Storage -> StationSlot
        (SourceKind::Storage(from_id), SinkKind::StationSlot(to_station, to_slot)) => {
            BeltEndpoints {
                input: storages
                    .get_mut(from_id.idx())
                    .map(|s| s as &mut dyn BeltSource),
                output: station_arrays
                    .slot_input_connection_mut(to_station, to_slot)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // StationSlot -> Factory
        (SourceKind::StationSlot(from_station, from_slot), SinkKind::Factory(to_id, to_idx)) => {
            BeltEndpoints {
                input: station_arrays
                    .slot_output_connection_mut(from_station, from_slot)
                    .map(|c| c as &mut dyn BeltSource),
                output: factory_arrays
                    .input_connection_mut(to_id, to_idx)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // StationSlot -> Storage
        (SourceKind::StationSlot(from_station, from_slot), SinkKind::Storage(to_id)) => {
            BeltEndpoints {
                input: station_arrays
                    .slot_output_connection_mut(from_station, from_slot)
                    .map(|c| c as &mut dyn BeltSource),
                output: storages
                    .get_mut(to_id.idx())
                    .map(|s| s as &mut dyn BeltSink),
            }
        }

        // === Router pairs: buffer infrastructure to be added in Phase 2 ===
        // For now, return None endpoints since router buffers don't exist yet
        (SourceKind::Router(_, _), _) | (_, SinkKind::Router(_, _)) => BeltEndpoints {
            input: None,
            output: None,
        },
    }
}

// =============================================================================
// GraphEdge-based endpoint resolution (unified router support)
// =============================================================================

/// Helper to build endpoints for a belt based on GraphEdge connections.
///
/// This function provides full router buffer support by using GraphConnectionHandle
/// which includes router port type information (priority vs round-robin).
///
/// Unlike `endpoints_for_edge` which uses the legacy Edge type, this function
/// works with the unified GraphEdge model where routers are first-class nodes.
#[allow(dead_code)] // Will be wired into execution path in Phase 3
fn endpoints_for_graph_edge<'a>(
    edge: &GraphEdge,
    segment_id: SegmentId,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> BeltEndpoints<'a> {
    let source = classify_graph_source(&edge.from, segment_id);
    let sink = classify_graph_sink(&edge.to, segment_id);

    match (source, sink) {
        (None, None) => BeltEndpoints {
            input: None,
            output: None,
        },
        (Some(src), None) => {
            let input =
                get_graph_source(src, factory_arrays, storages, station_arrays, router_arrays);
            BeltEndpoints {
                input,
                output: None,
            }
        }
        (None, Some(snk)) => {
            let output =
                get_graph_sink(snk, factory_arrays, storages, station_arrays, router_arrays);
            BeltEndpoints {
                input: None,
                output,
            }
        }
        (Some(source), Some(sink)) => endpoints_for_graph_edge_both(
            source,
            sink,
            factory_arrays,
            storages,
            station_arrays,
            router_arrays,
        ),
    }
}

/// Gets a BeltSource reference for a graph source kind.
#[allow(dead_code)] // Helper for endpoints_for_graph_edge
fn get_graph_source<'a>(
    source: GraphSourceKind,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> Option<&'a mut dyn BeltSource> {
    match source {
        GraphSourceKind::Factory(id, idx) => factory_arrays
            .output_connection_mut(id, idx)
            .map(|c| c as &mut dyn BeltSource),
        GraphSourceKind::Storage(id) => {
            storages.get_mut(id.idx()).map(|s| s as &mut dyn BeltSource)
        }
        GraphSourceKind::StationSlot(station, slot) => station_arrays
            .slot_output_connection_mut(station, slot)
            .map(|c| c as &mut dyn BeltSource),
        GraphSourceKind::RouterOutput {
            id,
            is_priority,
            index,
        } => {
            // Get the connection ID from the router's output connection list
            let conn_id = if is_priority {
                router_arrays
                    .priority_output_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_output_connections(id).get(index).copied()
            };
            conn_id.and_then(|cid| {
                router_arrays
                    .output_buffers_mut()
                    .buffer_mut(cid)
                    .map(|b| b as &mut dyn BeltSource)
            })
        }
    }
}

/// Gets a BeltSink reference for a graph sink kind.
#[allow(dead_code)] // Helper for endpoints_for_graph_edge
fn get_graph_sink<'a>(
    sink: GraphSinkKind,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> Option<&'a mut dyn BeltSink> {
    match sink {
        GraphSinkKind::Factory(id, idx) => factory_arrays
            .input_connection_mut(id, idx)
            .map(|c| c as &mut dyn BeltSink),
        GraphSinkKind::Storage(id) => storages.get_mut(id.idx()).map(|s| s as &mut dyn BeltSink),
        GraphSinkKind::StationSlot(station, slot) => station_arrays
            .slot_input_connection_mut(station, slot)
            .map(|c| c as &mut dyn BeltSink),
        GraphSinkKind::RouterInput {
            id,
            is_priority,
            index,
        } => {
            // Get the connection ID from the router's input connection list
            let conn_id = if is_priority {
                router_arrays
                    .priority_input_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_input_connections(id).get(index).copied()
            };
            conn_id.and_then(|cid| {
                router_arrays
                    .input_buffers_mut()
                    .buffer_mut(cid)
                    .map(|b| b as &mut dyn BeltSink)
            })
        }
    }
}

/// Helper for GraphEdge endpoints with both source and sink valid.
#[allow(dead_code)] // Helper for endpoints_for_graph_edge
fn endpoints_for_graph_edge_both<'a>(
    source: GraphSourceKind,
    sink: GraphSinkKind,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
    station_arrays: &'a mut SegmentStationArrays,
    router_arrays: &'a mut RouterArrays,
) -> BeltEndpoints<'a> {
    // Handle each pair type explicitly for safe borrowing
    match (source, sink) {
        // === Same-type pairs: use specialized methods ===

        // Factory -> Factory
        (GraphSourceKind::Factory(from_id, from_idx), GraphSinkKind::Factory(to_id, to_idx)) => {
            let (output_conn, input_conn) =
                factory_arrays.connection_pair_mut(from_id, from_idx, to_id, to_idx);
            BeltEndpoints {
                input: output_conn.map(|c| c as &mut dyn BeltSource),
                output: input_conn.map(|c| c as &mut dyn BeltSink),
            }
        }
        // Storage -> Storage
        (GraphSourceKind::Storage(from_id), GraphSinkKind::Storage(to_id)) => {
            storage_pair_endpoints(storages, from_id, to_id)
        }
        // StationSlot -> StationSlot
        (
            GraphSourceKind::StationSlot(from_station, from_slot),
            GraphSinkKind::StationSlot(to_station, to_slot),
        ) => {
            let (output_conn, input_conn) = station_arrays.slot_connection_pair_mut(
                from_station,
                from_slot,
                to_station,
                to_slot,
            );
            BeltEndpoints {
                input: output_conn.map(|c| c as &mut dyn BeltSource),
                output: input_conn.map(|c| c as &mut dyn BeltSink),
            }
        }
        // Router -> Router (output buffer -> input buffer, using buffers_mut for disjoint borrow)
        (
            GraphSourceKind::RouterOutput {
                id: from_id,
                is_priority: from_priority,
                index: from_idx,
            },
            GraphSinkKind::RouterInput {
                id: to_id,
                is_priority: to_priority,
                index: to_idx,
            },
        ) => {
            // Get connection IDs first
            let from_conn_id = if from_priority {
                router_arrays
                    .priority_output_connections(from_id)
                    .get(from_idx)
                    .copied()
            } else {
                router_arrays
                    .rr_output_connections(from_id)
                    .get(from_idx)
                    .copied()
            };
            let to_conn_id = if to_priority {
                router_arrays
                    .priority_input_connections(to_id)
                    .get(to_idx)
                    .copied()
            } else {
                router_arrays
                    .rr_input_connections(to_id)
                    .get(to_idx)
                    .copied()
            };

            // Use buffers_mut to get both buffer arrays at once
            let (input_buffers, output_buffers) = router_arrays.buffers_mut();
            let input = from_conn_id.and_then(|cid| {
                output_buffers
                    .buffer_mut(cid)
                    .map(|b| b as &mut dyn BeltSource)
            });
            let output = to_conn_id.and_then(|cid| {
                input_buffers
                    .buffer_mut(cid)
                    .map(|b| b as &mut dyn BeltSink)
            });
            BeltEndpoints { input, output }
        }

        // === Cross-type pairs: borrows are disjoint by construction ===

        // Factory -> Storage
        (GraphSourceKind::Factory(from_id, from_idx), GraphSinkKind::Storage(to_id)) => {
            BeltEndpoints {
                input: factory_arrays
                    .output_connection_mut(from_id, from_idx)
                    .map(|c| c as &mut dyn BeltSource),
                output: storages
                    .get_mut(to_id.idx())
                    .map(|s| s as &mut dyn BeltSink),
            }
        }
        // Factory -> StationSlot
        (
            GraphSourceKind::Factory(from_id, from_idx),
            GraphSinkKind::StationSlot(to_station, to_slot),
        ) => BeltEndpoints {
            input: factory_arrays
                .output_connection_mut(from_id, from_idx)
                .map(|c| c as &mut dyn BeltSource),
            output: station_arrays
                .slot_input_connection_mut(to_station, to_slot)
                .map(|c| c as &mut dyn BeltSink),
        },
        // Factory -> RouterInput
        (
            GraphSourceKind::Factory(from_id, from_idx),
            GraphSinkKind::RouterInput {
                id,
                is_priority,
                index,
            },
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_input_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_input_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: factory_arrays
                    .output_connection_mut(from_id, from_idx)
                    .map(|c| c as &mut dyn BeltSource),
                output: conn_id.and_then(|cid| {
                    router_arrays
                        .input_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSink)
                }),
            }
        }
        // Storage -> Factory
        (GraphSourceKind::Storage(from_id), GraphSinkKind::Factory(to_id, to_idx)) => {
            BeltEndpoints {
                input: storages
                    .get_mut(from_id.idx())
                    .map(|s| s as &mut dyn BeltSource),
                output: factory_arrays
                    .input_connection_mut(to_id, to_idx)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // Storage -> StationSlot
        (GraphSourceKind::Storage(from_id), GraphSinkKind::StationSlot(to_station, to_slot)) => {
            BeltEndpoints {
                input: storages
                    .get_mut(from_id.idx())
                    .map(|s| s as &mut dyn BeltSource),
                output: station_arrays
                    .slot_input_connection_mut(to_station, to_slot)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // Storage -> RouterInput
        (
            GraphSourceKind::Storage(from_id),
            GraphSinkKind::RouterInput {
                id,
                is_priority,
                index,
            },
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_input_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_input_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: storages
                    .get_mut(from_id.idx())
                    .map(|s| s as &mut dyn BeltSource),
                output: conn_id.and_then(|cid| {
                    router_arrays
                        .input_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSink)
                }),
            }
        }
        // StationSlot -> Factory
        (
            GraphSourceKind::StationSlot(from_station, from_slot),
            GraphSinkKind::Factory(to_id, to_idx),
        ) => BeltEndpoints {
            input: station_arrays
                .slot_output_connection_mut(from_station, from_slot)
                .map(|c| c as &mut dyn BeltSource),
            output: factory_arrays
                .input_connection_mut(to_id, to_idx)
                .map(|c| c as &mut dyn BeltSink),
        },
        // StationSlot -> Storage
        (GraphSourceKind::StationSlot(from_station, from_slot), GraphSinkKind::Storage(to_id)) => {
            BeltEndpoints {
                input: station_arrays
                    .slot_output_connection_mut(from_station, from_slot)
                    .map(|c| c as &mut dyn BeltSource),
                output: storages
                    .get_mut(to_id.idx())
                    .map(|s| s as &mut dyn BeltSink),
            }
        }
        // StationSlot -> RouterInput
        (
            GraphSourceKind::StationSlot(from_station, from_slot),
            GraphSinkKind::RouterInput {
                id,
                is_priority,
                index,
            },
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_input_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_input_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: station_arrays
                    .slot_output_connection_mut(from_station, from_slot)
                    .map(|c| c as &mut dyn BeltSource),
                output: conn_id.and_then(|cid| {
                    router_arrays
                        .input_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSink)
                }),
            }
        }
        // RouterOutput -> Factory
        (
            GraphSourceKind::RouterOutput {
                id,
                is_priority,
                index,
            },
            GraphSinkKind::Factory(to_id, to_idx),
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_output_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_output_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: conn_id.and_then(|cid| {
                    router_arrays
                        .output_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSource)
                }),
                output: factory_arrays
                    .input_connection_mut(to_id, to_idx)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
        // RouterOutput -> Storage
        (
            GraphSourceKind::RouterOutput {
                id,
                is_priority,
                index,
            },
            GraphSinkKind::Storage(to_id),
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_output_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_output_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: conn_id.and_then(|cid| {
                    router_arrays
                        .output_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSource)
                }),
                output: storages
                    .get_mut(to_id.idx())
                    .map(|s| s as &mut dyn BeltSink),
            }
        }
        // RouterOutput -> StationSlot
        (
            GraphSourceKind::RouterOutput {
                id,
                is_priority,
                index,
            },
            GraphSinkKind::StationSlot(to_station, to_slot),
        ) => {
            let conn_id = if is_priority {
                router_arrays
                    .priority_output_connections(id)
                    .get(index)
                    .copied()
            } else {
                router_arrays.rr_output_connections(id).get(index).copied()
            };
            BeltEndpoints {
                input: conn_id.and_then(|cid| {
                    router_arrays
                        .output_buffers_mut()
                        .buffer_mut(cid)
                        .map(|b| b as &mut dyn BeltSource)
                }),
                output: station_arrays
                    .slot_input_connection_mut(to_station, to_slot)
                    .map(|c| c as &mut dyn BeltSink),
            }
        }
    }
}

#[cfg(test)]
mod station_slot_belt_tests {
    use super::*;
    use crate::drone::station::{StationConfig, StationSlotConfig};
    use crate::logistics::{Belt, BufferedInputConnection, BufferedOutputConnection};
    use crate::production::{FactoryArrays, FactoryCoreParams};
    use factory_types::ItemBatch;

    /// Helper to create a station slot config with input connection.
    fn demand_slot_with_input(item_type: ItemType, capacity: u32) -> StationSlotConfig {
        StationSlotConfig::demand(item_type, capacity)
            .with_input_connection(BufferedInputConnection::new(10, None))
    }

    /// Helper to create a station slot config with output connection.
    fn supply_slot_with_output(item_type: ItemType, capacity: u32) -> StationSlotConfig {
        StationSlotConfig::supply(item_type, capacity, false)
            .with_output_connection(BufferedOutputConnection::new(10, 1, None))
    }

    #[test]
    fn test_factory_to_station_slot_endpoints() {
        // Create a segment with a factory and a station
        let mut factory_arrays = FactoryArrays::new();
        let factory_id = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        let station_config = StationConfig::new(vec![
            demand_slot_with_input(1, 100), // Slot 0: receives item type 1
        ]);

        let segment_id = SegmentId(0);
        let mut segment = Segment::with_id(
            segment_id,
            vec![Belt::new(1000, 128)],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![], // edges added below
        );

        // Add station
        let global_station_id = segment.add_station(
            station_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Create edge from factory output to station slot input
        let edge = Edge::new(
            BeltId::new(0, 0),
            ConnectionHandle {
                node: NodeId::Factory(factory_id),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::StationSlot(global_station_id, StationSlotId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        );

        // Test that endpoints are correctly resolved
        let endpoints = endpoints_for_edge(
            &edge,
            segment_id,
            &mut segment.factory_arrays,
            &mut segment.storages,
            &mut segment.station_arrays,
        );

        // Both endpoints should be Some (factory has output, station has input connection)
        assert!(endpoints.input.is_some(), "factory output should be Some");
        assert!(
            endpoints.output.is_some(),
            "station slot input should be Some"
        );
    }

    #[test]
    fn test_station_slot_to_storage_endpoints() {
        // Create a segment with a station and storage
        let station_config = StationConfig::new(vec![
            supply_slot_with_output(1, 100), // Slot 0: supplies item type 1
        ]);

        let segment_id = SegmentId(0);
        let mut segment = Segment::with_id(
            segment_id,
            vec![Belt::new(1000, 128)],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![Storage::new(1000, 64)], // Storage 0
            vec![],
        );

        // Add station
        let global_station_id = segment.add_station(
            station_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Create edge from station slot output to storage input
        let edge = Edge::new(
            BeltId::new(0, 0),
            ConnectionHandle {
                node: NodeId::StationSlot(global_station_id, StationSlotId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId::new(0, 0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        );

        // Test that endpoints are correctly resolved
        let endpoints = endpoints_for_edge(
            &edge,
            segment_id,
            &mut segment.factory_arrays,
            &mut segment.storages,
            &mut segment.station_arrays,
        );

        assert!(
            endpoints.input.is_some(),
            "station slot output should be Some"
        );
        assert!(endpoints.output.is_some(), "storage input should be Some");
    }

    #[test]
    fn test_station_slot_to_station_slot_same_station() {
        // Create a station with two slots connected by a belt
        let station_config = StationConfig::new(vec![
            supply_slot_with_output(1, 100), // Slot 0: supplies item type 1
            demand_slot_with_input(1, 100),  // Slot 1: receives item type 1
        ]);

        let segment_id = SegmentId(0);
        let mut segment = Segment::with_id(
            segment_id,
            vec![Belt::new(1000, 128)],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );

        // Add station
        let global_station_id = segment.add_station(
            station_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Create edge from slot 0 output to slot 1 input (same station)
        let edge = Edge::new(
            BeltId::new(0, 0),
            ConnectionHandle {
                node: NodeId::StationSlot(global_station_id, StationSlotId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::StationSlot(global_station_id, StationSlotId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        );

        // Test that endpoints are correctly resolved (uses split_at_mut internally)
        let endpoints = endpoints_for_edge(
            &edge,
            segment_id,
            &mut segment.factory_arrays,
            &mut segment.storages,
            &mut segment.station_arrays,
        );

        assert!(endpoints.input.is_some(), "slot 0 output should be Some");
        assert!(endpoints.output.is_some(), "slot 1 input should be Some");
    }

    #[test]
    fn test_station_slot_to_station_slot_different_stations() {
        // Create two stations connected by a belt
        let station_config_0 = StationConfig::new(vec![
            supply_slot_with_output(1, 100), // Slot 0: supplies item type 1
        ]);
        let station_config_1 = StationConfig::new(vec![
            demand_slot_with_input(1, 100), // Slot 0: receives item type 1
        ]);

        let segment_id = SegmentId(0);
        let mut segment = Segment::with_id(
            segment_id,
            vec![Belt::new(1000, 128)],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );

        // Add stations
        let station_0 = segment.add_station(
            station_config_0,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );
        let station_1 = segment.add_station(
            station_config_1,
            Coordinates::new(10.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Create edge from station 0 slot 0 to station 1 slot 0
        let edge = Edge::new(
            BeltId::new(0, 0),
            ConnectionHandle {
                node: NodeId::StationSlot(station_0, StationSlotId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::StationSlot(station_1, StationSlotId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        );

        // Test that endpoints are correctly resolved (uses split_at_mut on configs)
        let endpoints = endpoints_for_edge(
            &edge,
            segment_id,
            &mut segment.factory_arrays,
            &mut segment.storages,
            &mut segment.station_arrays,
        );

        assert!(
            endpoints.input.is_some(),
            "station 0 slot output should be Some"
        );
        assert!(
            endpoints.output.is_some(),
            "station 1 slot input should be Some"
        );
    }

    #[test]
    fn test_cross_segment_station_slot_returns_none() {
        // Create a segment, but edge references a different segment's station
        let segment_id = SegmentId(0);
        let other_segment_id = SegmentId(1);

        let mut segment = Segment::with_id(
            segment_id,
            vec![Belt::new(1000, 128)],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![Storage::new(1000, 64)],
            vec![],
        );

        // Create a GlobalStationId from a different segment
        let foreign_station_id = GlobalStationId {
            segment_id: other_segment_id,
            local_id: SegmentLocalStationId(0),
        };

        // Edge from foreign station slot to local storage
        let edge = Edge::new(
            BeltId::new(0, 0),
            ConnectionHandle {
                node: NodeId::StationSlot(foreign_station_id, StationSlotId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId::new(0, 0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        );

        // Should return None for the station slot (from different segment)
        let endpoints = endpoints_for_edge(
            &edge,
            segment_id,
            &mut segment.factory_arrays,
            &mut segment.storages,
            &mut segment.station_arrays,
        );

        // Input should be None (cross-segment station), output doesn't matter
        assert!(
            endpoints.input.is_none(),
            "cross-segment station slot should return None"
        );
    }
}
