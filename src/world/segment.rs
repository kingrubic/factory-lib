use crate::drone::messages::{CapacityUpdate, LogisticsRequest, LogisticsResponse};
use crate::drone::station::StationConfig;
use crate::drone::{DroneQueues, PendingRequest, SegmentStationArrays};
use crate::execution::{ComponentId, ExecutionStep, WakeEvent, WakeQueue};
pub use crate::logistics::StorageId;
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::{
    Belt, BeltEndpoints, BeltId, BeltSleepArrays, Router, RouterArrays, RouterId, Storage,
};
use crate::power::{PowerNetworkId, StationPowerBuffers};
use crate::production::{FactoryArrays, FactoryId, WAKE_LIST_THRESHOLD};
use crate::types::{
    Coordinates, DroneNetworkId, Energy, GlobalStationId, ItemType, RequestId, SegmentId,
    SegmentLocalStationId, StationSlotId, Ticks,
};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Nodes that can participate in a segment execution graph.
/// Note: Routers are not nodes - they operate directly on belts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    /// Station slot for drone logistics (world-level, belt transfers handled by World).
    StationSlot(crate::types::StationId, crate::types::StationSlotId),
}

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

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    /// This segment's ID (for GlobalStationId construction).
    id: SegmentId,
    belts: Vec<Belt>,
    /// Storages in this segment.
    storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    router_arrays: RouterArrays,
    edges: Vec<Edge>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    /// Segment-local power buffers for all power consumers.
    pub(super) power_buffers: StationPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    pub(super) factory_arrays: FactoryArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    pub(super) current_tick: Ticks,
    /// Wake event queue for lazy evaluation.
    wake_queue: WakeQueue,

    // === Linear Execution Order ===
    /// Pre-computed topological execution order (sources first, sinks last).
    execution_order: Vec<ExecutionStep>,
    /// Wake bitmap indexed by position in execution_order.
    wake_bitmap: Vec<bool>,
    /// If true, execution_order needs to be recomputed (topology changed).
    order_dirty: bool,
    /// Maps BeltId.0 to index in execution_order for O(1) lookup.
    belt_to_order_index: Vec<usize>,
    /// Maps RouterId.0 to index in execution_order for O(1) lookup.
    router_to_order_index: Vec<usize>,
    /// Maps flattened NodeId to index in execution_order for O(1) lookup.
    /// Layout: [Factory(0), Factory(1), ..., Storage(0), Storage(1), ...]
    node_to_order_index: Vec<usize>,
    /// Sparse set of ticks with scheduled work (for O(1) segment skip check).
    scheduled_wake_ticks: BTreeSet<Ticks>,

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

    // === Power Satisfaction ===
    /// Cached network satisfaction ratios (0-1024), indexed by PowerNetworkId.
    /// Updated by World before each run() call.
    pub(super) network_satisfactions: Vec<u64>,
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
            // Linear execution order (will be computed below)
            execution_order: Vec::new(),
            wake_bitmap: Vec::new(),
            order_dirty: true,
            belt_to_order_index: Vec::new(),
            router_to_order_index: Vec::new(),
            node_to_order_index: Vec::new(),
            scheduled_wake_ticks: BTreeSet::new(),
            // Segment-local drone logistics
            station_arrays: SegmentStationArrays::new(),
            drone_queues: DroneQueues::new(),
            pending_requests: HashMap::new(),
            // Compiled execution (not compiled by default)
            compiled_state: None,
            // Power satisfaction (populated by World before run)
            network_satisfactions: Vec::new(),
        };

        // Build the initial execution order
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

    /// Returns the number of factories in this segment.
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns a reference to the router arrays in this segment.
    pub fn router_arrays(&self) -> &RouterArrays {
        &self.router_arrays
    }

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        &self.storages
    }

    /// Returns a reference to the belts in this segment.
    pub fn belts(&self) -> &[Belt] {
        &self.belts
    }

    /// Returns a reference to the edges in this segment.
    pub fn edges(&self) -> &[Edge] {
        &self.edges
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
            crate::types::StationId(self.station_arrays.len()),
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
    ) -> Vec<(StationSlotId, crate::types::ItemType, u32)> {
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

    /// Calculates energy cost for a drone trip (round-trip distance).
    /// Note: Currently unused but kept for future network-side energy calculation after matching.
    #[allow(dead_code)]
    fn calculate_trip_energy(
        &self,
        station_id: SegmentLocalStationId,
        one_way_distance: f32,
    ) -> Energy {
        let Some(config) = self.station_arrays.config(station_id) else {
            return 0;
        };
        // Round-trip energy cost
        let round_trip = one_way_distance * 2.0;
        (round_trip as Energy) * config.energy_per_distance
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

    /// Runs this segment for a single tick using linear execution order.
    ///
    /// Execution order:
    /// 1. Check if segment should run (O(1) skip check)
    /// 2. Recompute execution order if topology changed
    /// 3. Advance global tick counter
    /// 4. Process deferred wake events → set bits in wake_bitmap
    /// 5. Process pending wake events → set bits in wake_bitmap
    /// 6. Process timed wakes for current_tick → set bits
    /// 7. Linear walk through execution_order, running awake components
    /// 8. Clear wake_bitmap
    pub fn run(&mut self) {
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
        let pending_events = self.wake_queue.drain_pending();
        for event in pending_events {
            self.handle_wake_event_to_bitmap(event);
        }

        // 6. Process timed wakes for current_tick → set bits in wake_bitmap
        self.wake_timed_components_to_bitmap();

        // Remove processed tick from scheduled wakes
        self.scheduled_wake_ticks.remove(&self.current_tick);

        // 7. Linear walk through execution_order
        self.run_linear();

        // 8. Clear wake_bitmap
        self.wake_bitmap.fill(false);
    }

    /// Linear walk through execution_order, running each awake component.
    /// Components wake their downstream when they produce/transfer items.
    fn run_linear(&mut self) {
        let current_tick = self.current_tick;

        for idx in 0..self.execution_order.len() {
            if !self.wake_bitmap[idx] {
                continue;
            }

            match self.execution_order[idx] {
                ExecutionStep::Node(node_id) => {
                    self.run_node_linear(node_id, current_tick, idx);
                }
                ExecutionStep::Belt(belt_id) => {
                    self.run_belt_linear(belt_id, current_tick, idx);
                }
                ExecutionStep::Router(router_id) => {
                    self.run_router_linear(router_id, idx);
                }
            }
        }
    }

    /// Runs a node (factory or storage) in the linear walk.
    fn run_node_linear(&mut self, node_id: NodeId, current_tick: Ticks, _order_idx: usize) {
        match node_id {
            NodeId::Factory(factory_id) => {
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

                // Run the factory with satisfaction-based efficiency
                // TODO: Pass satisfaction to run_lazy for brownout scaling
                let produced = self.factory_arrays.run_lazy(
                    factory_id,
                    current_tick,
                    &mut self.wake_queue,
                    &upstream_targets,
                    &[], // We'll handle downstream wake via bitmap directly
                );

                // If produced items, wake downstream belts in bitmap (same tick)
                if produced {
                    for belt_id in downstream_belt_ids {
                        if let Some(belt_idx) = self.belt_order_index(belt_id) {
                            self.wake_in_bitmap(belt_idx);
                        }
                    }
                }
            }
            NodeId::Storage(_) => {
                // Storages are passive containers, no action needed
            }
            NodeId::StationSlot(_, _) => {
                // Station slots are handled at World level, not in segment execution
            }
        }
    }

    /// Runs a belt in the linear walk.
    fn run_belt_linear(&mut self, belt_id: BeltId, current_tick: Ticks, _order_idx: usize) {
        // Find the edge for this belt to get endpoints
        let edge_idx = self.belt_to_edge.get(&belt_id).copied();
        let edge = edge_idx.and_then(|idx| self.edges.get(idx).cloned());

        let endpoints = if let Some(ref edge) = edge {
            endpoints_for_edge(edge, &mut self.factory_arrays, &mut self.storages)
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
        let belt = match self.belts.get_mut(belt_id.0) {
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
            && let Some(edge) = edge
        {
            // Wake the destination node (set both is_awake flag and bitmap)
            // Station slots are handled at World level, so skip waking them here
            let component = match edge.to.node {
                NodeId::Factory(fid) => Some(ComponentId::Factory(fid)),
                NodeId::Storage(sid) => Some(ComponentId::Storage(sid)),
                NodeId::StationSlot(_, _) => None, // Handled at World level
            };
            if let Some(comp) = component {
                self.wake_component_with_flag(comp);
            }
        }
    }

    /// Runs a router in the linear walk.
    fn run_router_linear(&mut self, router_id: RouterId, _order_idx: usize) {
        // Clear awake flag before running
        self.router_arrays.clear_awake(router_id);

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
        for belt_id in priority_output_belts {
            if let Some(belt_idx) = self.belt_order_index(belt_id) {
                self.wake_in_bitmap(belt_idx);
            }
        }
        for belt_id in rr_output_belts {
            if let Some(belt_idx) = self.belt_order_index(belt_id) {
                self.wake_in_bitmap(belt_idx);
            }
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
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_front_item;
                    self.wake_component_with_flag(target);
                }
            }
            WakeEvent::SpaceAtBack { belt } => {
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_back_space;
                    self.wake_component_with_flag(target);
                }
            }
            WakeEvent::NetworkPowerRestored { network } => {
                // Wake all factories bound to this network
                for i in 0..self.factory_arrays.len() {
                    let factory_id = FactoryId(i);
                    if let Some(config) = self.factory_arrays.config(factory_id)
                        && config.network_id == Some(network)
                    {
                        self.wake_component_with_flag(ComponentId::Factory(factory_id));
                    }
                }
            }
            // Drone logistics events are handled at World level, not in segment
            WakeEvent::DroneArrived { .. }
            | WakeEvent::DroneReturned { .. }
            | WakeEvent::StationSlotSpaceAvailable { .. }
            | WakeEvent::StationPowerAvailable { .. } => {}
        }
    }

    /// Wakes a component by setting both its is_awake flag AND the wake_bitmap bit.
    fn wake_component_with_flag(&mut self, component: ComponentId) {
        // Set the component's is_awake flag
        match component {
            ComponentId::Factory(id) => self.factory_arrays.wake(id),
            ComponentId::Belt(id) => self.belt_sleep_arrays.wake(id),
            ComponentId::Router(id) => self.router_arrays.wake(id),
            ComponentId::Storage(_) => {}        // Storages are passive
            ComponentId::StationSlot(_, _) => {} // Handled at World level
        }
        // Also set the wake_bitmap bit
        self.wake_component_in_bitmap(component);
    }

    /// Wakes a component in the wake bitmap.
    fn wake_component_in_bitmap(&mut self, component: ComponentId) {
        let idx = match component {
            ComponentId::Factory(id) => self.node_order_index(NodeId::Factory(id)),
            ComponentId::Belt(id) => self.belt_order_index(id),
            ComponentId::Router(id) => self.router_order_index(id),
            ComponentId::Storage(id) => self.node_order_index(NodeId::Storage(id)),
            ComponentId::StationSlot(station_id, slot_id) => {
                self.node_order_index(NodeId::StationSlot(station_id, slot_id))
            }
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
        let current_tick = self.current_tick;

        // Wake factories based on lazy evaluation conditions
        if self.factory_arrays.len() <= WAKE_LIST_THRESHOLD {
            // Small segment: O(n) scan with good cache locality
            for i in 0..self.factory_arrays.len() {
                let fid = FactoryId(i);
                let sleep_state = self.factory_arrays.sleep_state(fid);

                let should_wake = sleep_state.is_awake
                    || sleep_state.wake_at_tick.is_some_and(|t| t <= current_tick);

                if should_wake && let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                    self.wake_in_bitmap(idx);
                }
            }
        } else {
            // Large segment: O(k) via wake wheel
            let awake_factories = self.factory_arrays.drain_awake_factories(current_tick);
            for fid in awake_factories {
                if let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                    self.wake_in_bitmap(idx);
                }
            }
        }

        // Wake belts based on lazy evaluation conditions
        for i in 0..self.belt_sleep_arrays.len() {
            let bid = BeltId(i);
            let is_awake = self.belt_sleep_arrays.is_awake(bid);
            let wake_at_tick = self.belt_sleep_arrays.wake_at_tick(bid);

            let should_wake = is_awake || wake_at_tick.is_some_and(|t| t <= current_tick);

            if should_wake && let Some(idx) = self.belt_order_index(bid) {
                self.wake_in_bitmap(idx);
            }
        }

        // Wake routers (only is_awake flag, no timed wakes)
        for i in 0..self.router_arrays.len() {
            let rid = RouterId(i);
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

    // === Linear Execution Order Methods ===

    /// Recomputes the execution order based on the current topology.
    /// Uses Tarjan's SCC algorithm to handle cycles, then topologically sorts.
    fn recompute_execution_order(&mut self) {
        // Build adjacency list for the dependency graph
        // Vertices: all components (nodes, belts, routers)
        // Edges: dependency relationships (A -> B means A must run before B)
        let (graph, vertex_to_step) = self.build_dependency_graph();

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

        // Resize wake bitmap
        self.wake_bitmap.clear();
        self.wake_bitmap.resize(self.execution_order.len(), false);

        self.order_dirty = false;
    }

    /// Builds the dependency graph over all components.
    /// Returns (adjacency list, vertex->step map).
    fn build_dependency_graph(&self) -> (Vec<Vec<usize>>, Vec<ExecutionStep>) {
        let mut step_to_vertex: HashMap<ExecutionStep, usize> = HashMap::new();
        let mut vertex_to_step: Vec<ExecutionStep> = Vec::new();

        // Add all components as vertices
        for i in 0..self.factory_arrays.len() {
            let step = ExecutionStep::Node(NodeId::Factory(FactoryId(i)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.storages.len() {
            let step = ExecutionStep::Node(NodeId::Storage(StorageId(i)));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.belts.len() {
            let step = ExecutionStep::Belt(BeltId(i));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }
        for i in 0..self.router_arrays.len() {
            let step = ExecutionStep::Router(RouterId(i));
            step_to_vertex.insert(step, vertex_to_step.len());
            vertex_to_step.push(step);
        }

        let vertex_count = vertex_to_step.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); vertex_count];

        // Add dependency edges from edges (belt connections)
        for edge in &self.edges {
            let belt_step = ExecutionStep::Belt(edge.belt);
            let belt_vertex = step_to_vertex[&belt_step];

            // Source node → Belt (producer must run before its output belt transfers)
            let from_node_step = ExecutionStep::Node(edge.from.node);
            if let Some(&from_vertex) = step_to_vertex.get(&from_node_step) {
                graph[from_vertex].push(belt_vertex);
            }

            // Belt → Destination node (belt must transfer before consumer runs)
            let to_node_step = ExecutionStep::Node(edge.to.node);
            if let Some(&to_vertex) = step_to_vertex.get(&to_node_step) {
                graph[belt_vertex].push(to_vertex);
            }
        }

        // Add router dependencies
        // Router reads from input belt fronts, writes to output belt backs
        // So: input belts → Router → output belts
        for i in 0..self.router_arrays.len() {
            let router_id = RouterId(i);
            let router_step = ExecutionStep::Router(router_id);
            let router_vertex = step_to_vertex[&router_step];

            // Input belts → Router
            for &belt_id in self.router_arrays.priority_input_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[belt_vertex].push(router_vertex);
                }
            }
            for &belt_id in self.router_arrays.rr_input_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[belt_vertex].push(router_vertex);
                }
            }

            // Router → Output belts
            for &belt_id in self.router_arrays.priority_output_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[router_vertex].push(belt_vertex);
                }
            }
            for &belt_id in self.router_arrays.rr_output_belts(router_id) {
                let belt_step = ExecutionStep::Belt(belt_id);
                if let Some(&belt_vertex) = step_to_vertex.get(&belt_step) {
                    graph[router_vertex].push(belt_vertex);
                }
            }
        }

        (graph, vertex_to_step)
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

        // Build index tables
        for (idx, step) in self.execution_order.iter().enumerate() {
            match step {
                ExecutionStep::Belt(belt_id) => {
                    if belt_id.0 < self.belt_to_order_index.len() {
                        self.belt_to_order_index[belt_id.0] = idx;
                    }
                }
                ExecutionStep::Router(router_id) => {
                    if router_id.0 < self.router_to_order_index.len() {
                        self.router_to_order_index[router_id.0] = idx;
                    }
                }
                ExecutionStep::Node(node_id) => {
                    let flat_idx = match node_id {
                        NodeId::Factory(fid) => Some(fid.0),
                        NodeId::Storage(sid) => Some(self.factory_arrays.len() + sid.0),
                        NodeId::StationSlot(_, _) => None, // Not indexed segment-locally
                    };
                    if let Some(flat_idx) = flat_idx
                        && flat_idx < self.node_to_order_index.len()
                    {
                        self.node_to_order_index[flat_idx] = idx;
                    }
                }
            }
        }
    }

    /// Returns the execution order index for a belt.
    #[inline]
    fn belt_order_index(&self, belt_id: BeltId) -> Option<usize> {
        self.belt_to_order_index
            .get(belt_id.0)
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a router.
    #[inline]
    fn router_order_index(&self, router_id: RouterId) -> Option<usize> {
        self.router_to_order_index
            .get(router_id.0)
            .copied()
            .filter(|&idx| idx != usize::MAX)
    }

    /// Returns the execution order index for a node.
    #[inline]
    fn node_order_index(&self, node_id: NodeId) -> Option<usize> {
        let flat_idx = match node_id {
            NodeId::Factory(fid) => Some(fid.0),
            NodeId::Storage(sid) => Some(self.factory_arrays.len() + sid.0),
            NodeId::StationSlot(_, _) => None, // Not indexed segment-locally
        };
        flat_idx.and_then(|idx| {
            self.node_to_order_index
                .get(idx)
                .copied()
                .filter(|&i| i != usize::MAX)
        })
    }

    /// Wakes a component in the wake bitmap by its execution order index.
    #[inline]
    fn wake_in_bitmap(&mut self, idx: usize) {
        if let Some(bit) = self.wake_bitmap.get_mut(idx) {
            *bit = true;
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
        use crate::logistics::buffered_connection::Connection;

        match to_node {
            NodeId::Factory(fid) => {
                if let Some(conn) = self.factory_arrays.input_connection_mut(fid, to_input_idx) {
                    // Try to accept the stack into the input connection
                    if Connection::accept_stack(conn, &stack) {
                        // Wake the factory since it received input
                        self.factory_arrays.wake(fid);
                    }
                }
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.0) {
                    // Push items into storage
                    // Note: Storage::push takes u16, so cap multiplicity and use saturating ops
                    let multiplicity = u16::try_from(stack.multiplicity.max(1)).unwrap_or(u16::MAX);
                    let total_items = stack.item_count.saturating_mul(multiplicity);
                    storage.push(stack.item_type, total_items);
                }
            }
            // Station slots use drone logistics, not belt cross-segment connections
            NodeId::StationSlot(_, _) => {}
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
                    // Try to take a batch from the output connection
                    if let Some(batch) = conn.take_output_batch(1) {
                        // Prefer full_stack, fall back to partial_stack
                        return batch.full_stack.or(batch.partial_stack);
                    }
                }
                None
            }
            NodeId::Storage(sid) => {
                if let Some(storage) = self.storages.get_mut(sid.0) {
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

    for &BeltId(idx) in router_arrays.priority_input_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityInput));
        }
    }
    for &BeltId(idx) in router_arrays.rr_input_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::RrInput));
        }
    }
    for &BeltId(idx) in router_arrays.priority_output_belts(id) {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityOutput));
        }
    }
    for &BeltId(idx) in router_arrays.rr_output_belts(id) {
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

    // Get current RR indices
    let (input_rr_idx, output_rr_idx) = router_arrays.rr_indices(id);

    // Create and run the router
    let mut router = Router::new_with_indices(
        priority_inputs,
        rr_inputs,
        priority_outputs,
        rr_outputs,
        input_rr_idx,
        output_rr_idx,
    );
    router.run();

    // Update the round-robin indices in the router arrays
    let (input_idx, output_idx) = router.rr_indices();
    router_arrays.set_rr_indices(id, input_idx, output_idx);
}

/// Helper to build endpoints for a belt based on connected nodes inside this segment.
/// Handles all combinations of factory/storage for from/to nodes.
fn endpoints_for_edge<'a>(
    edge: &Edge,
    factory_arrays: &'a mut FactoryArrays,
    storages: &'a mut [Storage],
) -> BeltEndpoints<'a> {
    match (&edge.from.node, &edge.to.node) {
        // Factory -> Factory: use connection_pair_mut to safely borrow both
        (NodeId::Factory(from_id), NodeId::Factory(to_id)) => {
            // Only get connections if the edge kinds match expected directions
            if edge.from.kind == ConnectionKind::Output && edge.to.kind == ConnectionKind::Input {
                let (output_conn, input_conn) = factory_arrays.connection_pair_mut(
                    *from_id,
                    edge.from.index,
                    *to_id,
                    edge.to.index,
                );
                BeltEndpoints {
                    input: output_conn.map(|c| c as &mut dyn BeltSource),
                    output: input_conn.map(|c| c as &mut dyn BeltSink),
                }
            } else {
                BeltEndpoints {
                    input: None,
                    output: None,
                }
            }
        }
        // Factory -> Storage
        (NodeId::Factory(from_id), NodeId::Storage(to_id)) => {
            let input = if edge.from.kind == ConnectionKind::Output {
                factory_arrays
                    .output_connection_mut(*from_id, edge.from.index)
                    .map(|c| c as &mut dyn BeltSource)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                storages.get_mut(to_id.0).map(|s| s as &mut dyn BeltSink)
            } else {
                None
            };
            BeltEndpoints { input, output }
        }
        // Storage -> Factory
        (NodeId::Storage(from_id), NodeId::Factory(to_id)) => {
            let input = if edge.from.kind == ConnectionKind::Output {
                storages
                    .get_mut(from_id.0)
                    .map(|s| s as &mut dyn BeltSource)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                factory_arrays
                    .input_connection_mut(*to_id, edge.to.index)
                    .map(|c| c as &mut dyn BeltSink)
            } else {
                None
            };
            BeltEndpoints { input, output }
        }
        // Storage -> Storage: need to borrow different parts of storages
        (NodeId::Storage(from_id), NodeId::Storage(to_id)) => {
            if from_id.0 == to_id.0 {
                // Same storage, can't borrow twice
                BeltEndpoints {
                    input: None,
                    output: None,
                }
            } else {
                // Use split_at_mut to safely get two mutable references
                let (from_idx, to_idx) = (from_id.0, to_id.0);
                if from_idx < to_idx {
                    let (left, right) = storages.split_at_mut(to_idx);
                    let input = if edge.from.kind == ConnectionKind::Output {
                        left.get_mut(from_idx).map(|s| s as &mut dyn BeltSource)
                    } else {
                        None
                    };
                    let output = if edge.to.kind == ConnectionKind::Input {
                        right.first_mut().map(|s| s as &mut dyn BeltSink)
                    } else {
                        None
                    };
                    BeltEndpoints { input, output }
                } else {
                    let (left, right) = storages.split_at_mut(from_idx);
                    let output = if edge.to.kind == ConnectionKind::Input {
                        left.get_mut(to_idx).map(|s| s as &mut dyn BeltSink)
                    } else {
                        None
                    };
                    let input = if edge.from.kind == ConnectionKind::Output {
                        right.first_mut().map(|s| s as &mut dyn BeltSource)
                    } else {
                        None
                    };
                    BeltEndpoints { input, output }
                }
            }
        }
        // Station slots: belt transfers handled at World level, not in segment
        // Return None endpoints so the belt just moves items internally
        (NodeId::StationSlot(_, _), _) | (_, NodeId::StationSlot(_, _)) => BeltEndpoints {
            input: None,
            output: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
    use crate::production::{FactoryArrays, FactoryCoreParams};
    use crate::types::ITEM_SIZE;
    use crate::types::ItemBatch;

    #[test]
    fn run_single_factory_produces_outputs() {
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![], // no inputs required
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 2,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        segment.run();

        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(0))[0].buffered_item_count(),
            2
        );
    }

    #[test]
    fn factory_to_belt_to_storage_sink_is_storage() {
        let belts = vec![Belt::new(ITEM_SIZE, 1)];
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![crate::types::ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![crate::types::ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });
        // Prefill input so one cycle can run.
        factory_arrays
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(1, 1);

        let storage = Storage::new(10, u16::MAX);

        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let segment = Segment::new(
            belts,
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            edges,
        );

        // Run once to produce into factory output buffer, then advance the belt far enough
        // for the stack to reach the storage.
        let mut segment = segment;
        segment.run();
        for _ in 0..ITEM_SIZE {
            segment.run();
        }

        assert_eq!(segment.storages()[0].total_item_count(), 1);
        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(0))[0].buffered_item_count(),
            0
        );
    }

    #[test]
    fn tree_factories_produce_after_multiple_ticks() {
        let mut factory_arrays = FactoryArrays::new();
        let mut belts = Vec::new();
        let mut edges = Vec::new();

        // Bottom layer: four factories that each consume two inputs to produce a unique output.
        for i in 0..4 {
            let input_a = 1 + i * 2;
            let input_b = 2 + i * 2;
            let output = 9 + i;
            factory_arrays.add_factory(FactoryCoreParams {
                input_requirements: vec![
                    ItemBatch {
                        item_type: input_a as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: input_b as u16,
                        quantity: 1,
                    },
                ],
                input_connections: vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                output_products: vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            });
        }

        // Mid layer: two factories combining bottom outputs.
        for i in 0..2 {
            let output = 13 + i;
            factory_arrays.add_factory(FactoryCoreParams {
                input_requirements: vec![
                    ItemBatch {
                        item_type: (9 + i * 2) as u16,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: (10 + i * 2) as u16,
                        quantity: 1,
                    },
                ],
                input_connections: vec![
                    BufferedInputConnection::new(10, None),
                    BufferedInputConnection::new(10, None),
                ],
                output_products: vec![ItemBatch {
                    item_type: output as u16,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            });
        }

        // Top layer: one factory combining mid outputs.
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: 13,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: 14,
                    quantity: 1,
                },
            ],
            input_connections: vec![
                BufferedInputConnection::new(10, None),
                BufferedInputConnection::new(10, None),
            ],
            output_products: vec![ItemBatch {
                item_type: 15,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        // Prefill bottom layer inputs with one item each.
        for i in 0..4 {
            let base = 1 + i * 2;
            let fid = FactoryId(i);
            factory_arrays
                .input_connection_mut(fid, 0)
                .unwrap()
                .inc_item_count(base as u16, 1);
            factory_arrays
                .input_connection_mut(fid, 1)
                .unwrap()
                .inc_item_count((base + 1) as u16, 1);
        }

        // Belts from bottom outputs to mid inputs.
        for i in 0..4 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_SIZE, ITEM_SIZE));
            let from_factory = FactoryId(i);
            let to_factory = FactoryId(4 + (i / 2));
            let to_input_index = i % 2;
            edges.push(Edge::new(
                belt_id,
                ConnectionHandle {
                    node: NodeId::Factory(from_factory),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(to_factory),
                    kind: ConnectionKind::Input,
                    index: to_input_index,
                },
            ));
        }

        // Belts from mid outputs to top inputs.
        for i in 0..2 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_SIZE, ITEM_SIZE));
            edges.push(Edge::new(
                belt_id,
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(4 + i)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(6)),
                    kind: ConnectionKind::Input,
                    index: i,
                },
            ));
        }

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        for _ in 0..4 {
            segment.run();
        }

        assert_eq!(
            segment.factory_arrays().output_connections(FactoryId(6))[0].buffered_item_count(),
            1
        );
    }

    #[test]
    fn factory_mid_cycle_sleeps_until_completion() {
        // Factory with 5-tick cycle should sleep during mid-cycle
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 5,
        });
        // Force factory to start awake
        factory_arrays.wake(fid);

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Tick 1: Factory starts cycle
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 4);
        // Factory should have scheduled wake at tick 5
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(5),
            "Factory should schedule wake at tick 5"
        );

        // Tick 2-4: Factory sleeps (remaining_ticks_in_cycle stays at 4 while sleeping)
        for i in 2..=4 {
            segment.run();
            // With lazy evaluation, remaining_ticks_in_cycle is NOT decremented while sleeping
            // It only updates when the factory actually runs
            assert_eq!(
                segment.factory_arrays().remaining_ticks_in_cycle(fid),
                4,
                "tick {}: remaining should stay at 4 while sleeping",
                i
            );
            // Factory is still sleeping
            assert!(
                !segment.factory_arrays().sleep_state(fid).is_awake,
                "tick {}: factory should not be awake",
                i
            );
        }

        // Tick 5: Factory wakes, completes cycle, emits output
        eprintln!("Before tick 5: exec_order={:?}", segment.execution_order);
        eprintln!(
            "Before tick 5: wake_bitmap len={}",
            segment.wake_bitmap.len()
        );
        eprintln!("Before tick 5: current_tick={}", segment.current_tick);
        eprintln!(
            "Before tick 5: factory sleep_state={:?}",
            segment.factory_arrays().sleep_state(fid)
        );
        segment.run();
        eprintln!(
            "After tick 5: remaining={}, wake_at_tick={:?}",
            segment.factory_arrays().remaining_ticks_in_cycle(fid),
            segment.factory_arrays().sleep_state(fid).wake_at_tick
        );
        assert_eq!(
            segment.factory_arrays().remaining_ticks_in_cycle(fid),
            0,
            "After wake, remaining should be 0"
        );
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1,
            "Factory should have produced output"
        );
    }

    #[test]
    fn belt_idle_sleeps_and_wakes_on_input() {
        use crate::logistics::Belt;

        // Create an empty belt
        let belt = Belt::new(ITEM_SIZE, 1);

        // Factory produces items onto the belt
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let storage = Storage::new(10, u16::MAX);

        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![storage],
            edges,
        );

        // Initially belt is empty, should be sleeping after first tick (no work)
        segment.run();
        // Belt received items from factory output, should now be awake
        assert!(
            !segment.belts()[0].is_empty(),
            "Belt should have items after factory produced"
        );

        // Run more ticks to let items traverse
        for _ in 0..ITEM_SIZE {
            segment.run();
        }

        // Storage should have received the item
        assert!(segment.storages()[0].total_item_count() >= 1);
    }

    #[test]
    fn timed_wake_is_one_shot() {
        // Factory with 3-tick cycle to test one-shot timed wake
        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 3,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Tick 1: Factory starts cycle, schedules wake at tick 3
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 2);
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(3)
        );

        // Tick 2: Factory sleeping
        segment.run();

        // Tick 3: Factory wakes (timed wake fires)
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 0);
        // Original timed wake at tick 3 should be cleared (one-shot behavior).
        // A NEW wake at tick 4 is scheduled so factory can try starting a new cycle.
        assert_ne!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(3),
            "Original wake_at_tick=3 should be cleared after firing (one-shot)"
        );
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            Some(4),
            "Factory should schedule wake for next tick to try new cycle"
        );
        // is_awake should be false after processing
        assert!(
            !segment.factory_arrays().sleep_state(fid).is_awake,
            "is_awake should be cleared after processing"
        );

        // Output should be produced
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1
        );
    }

    #[test]
    fn deferred_wake_delivers_at_correct_tick() {
        use crate::execution::WakeEvent;

        let mut factory_arrays = FactoryArrays::new();
        let fid = factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Factory can't start (no inputs), put it to sleep
        segment.run();
        assert_eq!(segment.factory_arrays().remaining_ticks_in_cycle(fid), 0);
        assert!(
            segment.factory_arrays().output_connections(fid)[0].is_empty(),
            "No output without inputs"
        );

        // Schedule a deferred wake for tick 5
        segment.wake_queue_mut().push_deferred(
            5,
            WakeEvent::ItemsArrived {
                target: ComponentId::Factory(FactoryId(0)),
            },
        );

        // Also add items so factory can run when woken
        segment
            .factory_arrays_mut()
            .input_connection_mut(fid, 0)
            .unwrap()
            .inc_item_count(1, 1);

        // Run ticks 2-4: deferred wake not yet delivered
        for tick in 2..=4 {
            segment.run();
            assert!(
                segment.factory_arrays().output_connections(fid)[0].is_empty(),
                "tick {}: factory should not have run yet",
                tick
            );
        }

        // Tick 5: deferred wake delivered, factory runs
        segment.run();
        assert_eq!(
            segment.factory_arrays().output_connections(fid)[0].buffered_item_count(),
            1,
            "Factory should have produced after deferred wake"
        );
    }

    #[test]
    fn pickup_triggers_immediate_capacity_broadcast() {
        use crate::drone::messages::CargoPickup;
        use crate::drone::station::{StationConfig, StationSlotConfig};
        use crate::types::{Coordinates, DroneNetworkId, StationSlotId};

        // Create segment with a supplier station
        let mut segment = Segment::with_id(
            SegmentId(0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );

        // Add a supplier station with 100 items
        let supplier_config =
            StationConfig::new(vec![StationSlotConfig::supply(42, 200, false)]).with_drones(1);
        let supplier_id = segment.add_station(
            supplier_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            None,
        );

        // Add items to the supplier
        segment
            .station_arrays_mut()
            .add_items(supplier_id.local_id, StationSlotId(0), 100);

        // Verify initial state - no outgoing capacity updates
        assert!(
            segment.drone_queues().get_outgoing_capacity().is_empty(),
            "Should have no outgoing capacity updates initially"
        );

        // Push a pickup notification to the incoming queue
        let pickup = CargoPickup {
            supplier: supplier_id,
            slot_id: StationSlotId(0),
            item_type: 42,
            quantity: 30,
        };
        segment.drone_queues_mut().push_pickup(pickup);

        // Swap buffers to make the pickup available for reading
        segment.drone_queues_mut().swap_buffers();

        // Process the pickup
        segment.drain_incoming_pickups();

        // Verify that an immediate capacity broadcast was pushed
        let updates = segment.drone_queues().get_outgoing_capacity();
        assert_eq!(
            updates.len(),
            1,
            "Should have one capacity update after pickup"
        );

        let update = &updates[0];
        assert_eq!(update.supplier, supplier_id);
        assert_eq!(update.slot_id, StationSlotId(0));
        assert_eq!(update.item_type, 42);
        assert_eq!(
            update.available, 70,
            "Should broadcast reduced capacity (100 - 30 = 70)"
        );
    }

    #[test]
    fn segment_compilation_basic() {
        use crate::execution::CompilationMode;

        // Create a simple valid segment: Factory0 -> Belt -> Factory1
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0: produces item type 1 (10 ticks per cycle, 5 items per cycle)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        // Factory 1: consumes item type 1 (15 ticks per cycle, 5 items per cycle)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
            output_products: vec![],
            output_connections: vec![],
            ticks_per_cycle: 15,
        });

        let belt = Belt::new(1000, 128);
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            edges,
        );

        // Initially not compiled
        assert!(
            !segment.is_compiled(),
            "Segment should not be compiled initially"
        );

        // Compile the segment
        let result = segment.compile(CompilationMode::Soft);
        assert!(result.is_ok(), "Compilation should succeed");

        // Now compiled
        assert!(segment.is_compiled(), "Segment should be compiled");

        // Check source and dest nodes were identified correctly
        let compiled = segment.compiled_state().unwrap();
        // Factory 0 has no internal inputs, so it's a source node
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be a source node"
        );
        // Factory 1 has no internal outputs, so it's a dest node
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should be a dest node"
        );

        // Run a few ticks in compiled mode
        for _ in 0..5 {
            segment.run();
        }

        // Should still be compiled and running
        let compiled = segment.compiled_state().unwrap();
        assert!(compiled.is_running(), "Segment should still be running");

        // Decompile
        segment.decompile();
        assert!(
            !segment.is_compiled(),
            "Segment should not be compiled after decompile"
        );
    }

    #[test]
    fn segment_compilation_rejects_invalid() {
        use crate::execution::CompilationMode;

        // Create a cycle-only segment (no sources or dests)
        let mut factory_arrays = FactoryArrays::new();

        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![2]))],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 10,
        });

        let belts = vec![Belt::new(1000, 128), Belt::new(1000, 128)];
        let edges = vec![
            Edge::new(
                BeltId(0),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
            Edge::new(
                BeltId(1),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
        ];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compilation should fail (cycle-only)
        let result = segment.compile(CompilationMode::Soft);
        assert!(
            result.is_err(),
            "Compilation should fail for cycle-only segment"
        );
        assert!(!segment.is_compiled(), "Segment should not be compiled");
    }

    #[test]
    fn compiled_segment_uses_single_network_satisfaction() {
        use crate::execution::CompilationMode;
        use crate::power::{POWER_SCALE, PowerNetworkId};
        use crate::production::FactoryPowerParams;

        // Create a 3-factory chain: Source -> Intermediate -> Dest
        // All three are on the same power network.
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): produces item type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (intermediate): consumes type 1, produces type 2
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 200,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 2 (dest): consumes type 2
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![2]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 150,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128), Belt::new(1000, 128)];
        let edges = vec![
            Edge::new(
                BeltId(0),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(0)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
            Edge::new(
                BeltId(1),
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(1)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                ConnectionHandle {
                    node: NodeId::Factory(FactoryId(2)),
                    kind: ConnectionKind::Input,
                    index: 0,
                },
            ),
        ];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment
        let result = segment.compile(CompilationMode::Soft);
        assert!(result.is_ok(), "Compilation should succeed");

        // Verify source/dest identification
        let compiled = segment.compiled_state().unwrap();
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be source"
        );
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(2))),
            "Factory 2 should be dest"
        );
        // Factory 1 is intermediate (neither source nor dest)
        assert!(
            !compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should NOT be source"
        );
        assert!(
            !compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should NOT be dest"
        );

        // Verify the compiled state has the correct network ID
        assert_eq!(
            compiled.network_id,
            Some(power_network_id),
            "Compiled state should have the network ID"
        );

        // Set satisfaction to 100% and run
        segment.set_network_satisfactions(&[POWER_SCALE]);
        let initial_tick = segment.current_tick();
        segment.run();

        // Tick should have advanced (power available via satisfaction)
        assert_eq!(
            segment.current_tick(),
            initial_tick + 1,
            "Tick should advance with full satisfaction"
        );
    }

    #[test]
    fn compiled_segment_only_source_consumes_dest_emits() {
        use crate::execution::CompilationMode;

        // Create Source -> Dest chain (simple case for testing I/O behavior)
        // Source produces items, Dest consumes and emits final output
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0 (source): pure producer, no inputs needed
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 3,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: 1, // Quick cycle for testing
        });

        // Factory 1 (dest): consumes type 1, produces type 2 (final output)
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 3,
            }],
            input_connections: vec![BufferedInputConnection::new(20, Some(vec![1]))],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: 1,
        });

        // Fast belt to satisfy throughput validation
        // Belt::new(length, speed) - need speed >= 3 * ITEM_SIZE (3 * 128 = 384) for 3 items/tick
        let belts = vec![Belt::new(1000, 512)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile
        let result = segment.compile(CompilationMode::Soft);
        assert!(
            result.is_ok(),
            "Compilation should succeed: {:?}",
            result.err()
        );

        // Verify source/dest identification
        let compiled = segment.compiled_state().unwrap();
        assert!(
            compiled
                .source_nodes
                .contains(&NodeId::Factory(FactoryId(0))),
            "Factory 0 should be source"
        );
        assert!(
            compiled.dest_nodes.contains(&NodeId::Factory(FactoryId(1))),
            "Factory 1 should be dest"
        );

        // Run one tick in compiled mode
        segment.run();

        // Source's internal output should NOT have emitted (absorbed by compiled segment)
        // In compiled mode, source factories skip their internal output emission
        let source_output = &segment.factory_arrays().output_connections(FactoryId(0))[0];
        assert_eq!(
            source_output.buffered_item_count(),
            0,
            "Source's internal output should not emit in compiled mode"
        );

        // Dest's internal input should be empty (not fed by belts in compiled mode)
        let dest_input = &segment.factory_arrays().input_connections(FactoryId(1))[0];
        assert_eq!(
            dest_input.buffered_item_count(),
            0,
            "Dest's internal input should be empty (not fed in compiled mode)"
        );

        // Dest should have emitted to its external output
        // In compiled mode, dest factories emit outputs without checking inputs
        let dest_output = &segment.factory_arrays().output_connections(FactoryId(1))[0];
        assert_eq!(
            dest_output.buffered_item_count(),
            5, // Dest produces 5 items
            "Dest should have emitted 5 items to external output"
        );
    }

    #[test]
    fn hard_mode_resumes_when_input_condition_met() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a simple segment with source factory that needs external input
        let mut factory_arrays = FactoryArrays::new();

        // Source factory: consumes 5 of item type 1, produces 5 of item type 2
        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(20, None)],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        });

        let edges = vec![];
        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment in hard mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Hard,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
            None,
        ));

        // Simulate interruption due to missing input
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::MissingInput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 1,
                    needed: 5,
                    available: 0,
                },
                10,
            );
        }

        // Verify segment is interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should be interrupted"
        );

        // Run - should still be interrupted (no items)
        segment.run();
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should still be interrupted"
        );

        // Add items to the input connection
        segment
            .factory_arrays
            .input_connection_mut(FactoryId(0), 0)
            .unwrap()
            .inc_item_count(1, 5);

        // Run - should resume
        segment.run();

        // Should no longer be interrupted (resumed to running)
        assert!(
            segment.compiled_state.as_ref().unwrap().is_running(),
            "Should have resumed to running state"
        );
    }

    #[test]
    fn hard_mode_resumes_when_output_condition_met() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::BufferedOutputConnection;
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a segment with dest factory that has blocked output
        let mut factory_arrays = FactoryArrays::new();

        // Dest factory: produces 5 of item type 2
        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Compile in hard mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Hard,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
            None,
        ));

        // Fill the output buffer to cause a blocked output condition
        segment
            .factory_arrays
            .output_connection_mut(FactoryId(0), 0)
            .unwrap()
            .inc_item_count(2, 10); // Fill to capacity

        // Simulate interruption due to blocked output
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::BlockedOutput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 2,
                    blocked: 5,
                },
                10,
            );
        }

        // Verify segment is interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should be interrupted"
        );

        // Run - should still be interrupted (output full)
        segment.run();
        assert!(
            segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Should still be interrupted with full output"
        );

        // Clear the output buffer to make space
        segment
            .factory_arrays
            .output_connection_mut(FactoryId(0), 0)
            .unwrap()
            .dec_item_count(10);

        // Run - should resume
        segment.run();

        // Should no longer be interrupted
        assert!(
            segment.compiled_state.as_ref().unwrap().is_running(),
            "Should have resumed to running state"
        );
    }

    #[test]
    fn soft_mode_decompiles_on_interruption() {
        use crate::execution::{CompilationMode, InterruptionReason};
        use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;

        // Create a simple segment
        let mut factory_arrays = FactoryArrays::new();

        factory_arrays.add_factory(FactoryCoreParams {
            ticks_per_cycle: 10,
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(20, None)],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        });

        let mut segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        // Compile in soft mode
        segment.compiled_state = Some(crate::execution::CompiledSegmentState::new(
            CompilationMode::Soft,
            vec![NodeId::Factory(FactoryId(0))],
            vec![NodeId::Factory(FactoryId(0))],
            None,
        ));

        // Simulate interruption (soft mode should mark for decompilation)
        if let Some(ref mut compiled) = segment.compiled_state {
            compiled.interrupt(
                InterruptionReason::MissingInput {
                    node: NodeId::Factory(FactoryId(0)),
                    conn_idx: 0,
                    item_type: 1,
                    needed: 5,
                    available: 0,
                },
                10,
            );
        }

        // Verify it's marked for decompilation (not interrupted)
        assert!(
            segment
                .compiled_state
                .as_ref()
                .unwrap()
                .needs_decompilation(),
            "Soft mode should mark for decompilation"
        );
        assert!(
            !segment.compiled_state.as_ref().unwrap().is_interrupted(),
            "Soft mode should not be interrupted"
        );

        // Run - should decompile and run interpreted
        segment.run();

        // Should no longer be compiled
        assert!(
            segment.compiled_state.is_none(),
            "Should have decompiled after soft mode interruption"
        );
    }

    #[test]
    fn compiled_segment_pauses_when_satisfaction_zero() {
        use crate::execution::CompilationMode;
        use crate::power::{POWER_SCALE, PowerNetworkId};
        use crate::production::FactoryPowerParams;

        // Create a simple source -> dest chain, both on same power network
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): produces item type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (dest): consumes type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 5,
            },
            FactoryPowerParams {
                energy_per_tick: 150,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment in hard mode
        let result = segment.compile(CompilationMode::Hard);
        assert!(result.is_ok(), "Compilation should succeed");
        assert!(segment.compiled_state().is_some(), "Should be compiled");

        // Initial tick counter
        let initial_tick = segment.current_tick();

        // Set network satisfaction to 0 (no power)
        segment.set_network_satisfactions(&[0]);

        // Run the segment - should pause (no tick advancement)
        segment.run();

        assert!(
            segment.compiled_state().is_some(),
            "Should still be compiled"
        );
        assert_eq!(
            segment.current_tick(),
            initial_tick,
            "Tick should not advance when satisfaction is 0"
        );

        // Run again with 0 satisfaction - should still be paused
        segment.run();
        assert_eq!(
            segment.current_tick(),
            initial_tick,
            "Tick should still not advance"
        );

        // Now set satisfaction to 100%
        segment.set_network_satisfactions(&[POWER_SCALE]);

        // Run the segment - should execute
        segment.run();

        assert!(
            segment.compiled_state().is_some(),
            "Should still be compiled after power restored"
        );
        assert_eq!(
            segment.current_tick(),
            initial_tick + 1,
            "Tick should have advanced after satisfaction restored"
        );
    }

    #[test]
    fn compiled_segment_brownout_slows_production() {
        use crate::execution::CompilationMode;
        use crate::power::{POWER_SCALE, PowerNetworkId};
        use crate::production::FactoryPowerParams;

        // Create a simple source -> dest chain
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): 10-tick cycle, no inputs needed
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 10,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (dest): consumes type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 10,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment
        segment.compile(CompilationMode::Hard).unwrap();

        // Start dest factory mid-cycle (remaining = 8 ticks)
        let current = segment.current_tick();
        segment
            .factory_arrays_mut()
            .set_remaining_ticks_in_cycle(FactoryId(1), 8);
        segment
            .factory_arrays_mut()
            .mark_computed(FactoryId(1), current);

        // Run at 100% power - should reduce remaining by 1 each tick
        segment.set_network_satisfactions(&[POWER_SCALE]);
        segment.run();
        assert_eq!(
            segment
                .factory_arrays()
                .remaining_ticks_in_cycle(FactoryId(1)),
            7,
            "At 100% power, remaining should decrease by 1"
        );

        // Now run at 50% power (512/1024)
        segment.set_network_satisfactions(&[POWER_SCALE / 2]);
        let remaining_before = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId(1));
        segment.run();
        segment.run(); // Two ticks at 50% = 1 effective tick

        // After 2 ticks at 50%, should have progressed ~1 tick
        // (elapsed=1 * satisfaction=512) >> 10 = 0 per tick (truncated)
        // But after 2 ticks: (elapsed=2 * 512) >> 10 = 1
        // However, each run() only sees elapsed=1, so we accumulate fractional loss
        // This tests the current behavior: each tick applies scaling independently
        let remaining_after = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId(1));
        assert!(
            remaining_after >= remaining_before - 1,
            "At 50% power, factory should progress slower (remaining: {} -> {})",
            remaining_before,
            remaining_after
        );
    }

    #[test]
    fn compiled_segment_brownout_quarter_power() {
        use crate::execution::CompilationMode;
        use crate::power::{POWER_SCALE, PowerNetworkId};
        use crate::production::FactoryPowerParams;

        // Create a simple source -> dest chain
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source): produces item type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 10,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (dest): consumes type 1
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 10,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        // Compile the segment
        segment.compile(CompilationMode::Hard).unwrap();

        // Start dest factory mid-cycle (remaining = 8 ticks)
        let current = segment.current_tick();
        segment
            .factory_arrays_mut()
            .set_remaining_ticks_in_cycle(FactoryId(1), 8);
        segment
            .factory_arrays_mut()
            .mark_computed(FactoryId(1), current);

        // At 25% power (256/1024), effective_ticks = (1 * 256) >> 10 = 0 per tick
        // Need 4 ticks to accumulate 1 effective tick of progress
        segment.set_network_satisfactions(&[POWER_SCALE / 4]);
        let remaining_before = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId(1));

        // Run 4 ticks at 25% power
        for _ in 0..4 {
            segment.run();
        }

        let remaining_after = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId(1));

        // At 25% power, 4 world ticks = 1 effective tick (due to per-tick truncation)
        // Each tick: (1 * 256) >> 10 = 0, so no progress per individual tick
        // This demonstrates the truncation behavior of the current implementation
        assert!(
            remaining_after >= remaining_before - 1,
            "At 25% power over 4 ticks, should progress at most 1 effective tick"
        );
    }

    #[test]
    fn compiled_segment_brownout_with_elapsed_time() {
        use crate::execution::CompilationMode;
        use crate::power::{POWER_SCALE, PowerNetworkId};
        use crate::production::FactoryPowerParams;

        // This test verifies brownout scaling when factories have been sleeping
        // and wake up with multiple elapsed ticks.
        let mut factory_arrays = FactoryArrays::new();
        let power_network_id = PowerNetworkId(0);

        // Factory 0 (source)
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 20,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        // Factory 1 (dest)
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
                output_products: vec![],
                output_connections: vec![],
                ticks_per_cycle: 20,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let belts = vec![Belt::new(1000, 128)];
        let edges = vec![Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        )];

        let mut segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);
        segment.compile(CompilationMode::Hard).unwrap();

        // Set up: dest factory mid-cycle with remaining=16, last_computed far in past
        segment
            .factory_arrays_mut()
            .set_remaining_ticks_in_cycle(FactoryId(1), 16);
        // Mark computed at tick 0
        segment.factory_arrays_mut().mark_computed(FactoryId(1), 0);

        // Advance segment time to simulate elapsed time
        // Run 10 ticks at full power to advance current_tick
        segment.set_network_satisfactions(&[POWER_SCALE]);
        for _ in 0..10 {
            segment.run();
        }

        // Now the dest factory has elapsed=10 ticks since last_computed=0
        // At 50% power: effective_ticks = (10 * 512) >> 10 = 5
        // So remaining should go from 16 to 16-5=11
        segment.factory_arrays_mut().mark_computed(FactoryId(1), 0); // Reset to simulate sleep
        segment
            .factory_arrays_mut()
            .set_remaining_ticks_in_cycle(FactoryId(1), 16);

        segment.set_network_satisfactions(&[POWER_SCALE / 2]);
        segment.run();

        let remaining = segment
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId(1));

        // elapsed = 11 (current_tick=11 - last_computed=0)
        // effective_ticks = (11 * 512) >> 10 = 5
        // remaining = 16 - 5 = 11
        assert_eq!(
            remaining, 11,
            "With elapsed=11 at 50% power, effective_ticks should be 5, remaining should be 11"
        );
    }
}
