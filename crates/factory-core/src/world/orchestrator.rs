//! World orchestration for multi-segment simulation.
//!
//! Contains the `World` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::DroneNetwork;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn,
};
use crate::execution::{
    BufferedNodeId, CrossSegmentEdge, CrossSegmentEdgeId, SegmentDependencyGraph, ThreadPool,
};
use crate::power::{PowerNetwork, PowerNetworkId};
use factory_types::{DroneNetworkId, SegmentId, Ticks};
use std::sync::{Arc, Mutex, RwLock};
use tracing::info_span;

use super::segment::Segment;
use crate::world::graph::GraphNode;

/// Pending messages collected from segments before parallel execution.
///
/// Pre-extracting these allows the segment phase and drone network phase
/// to run concurrently without contending on segment access.
struct CollectedPending {
    capacity: Vec<CapacityUpdate>,
    demand_requests: Vec<DemandRequest>,
    dispatch_failures: Vec<DispatchFailure>,
}

/// Collected outputs from drone network processing.
///
/// Used to defer pushing messages to segments until the sync barrier,
/// enabling lock-free double-buffered queue design.
#[derive(Default)]
struct NetworkOutputs {
    /// Pending capacity updates collected from segments (for network processing).
    pending_capacity: Vec<CapacityUpdate>,
    /// Pending demand requests collected from segments.
    pending_demand_requests: Vec<DemandRequest>,
    /// Pending dispatch failures from segments.
    pending_dispatch_failures: Vec<DispatchFailure>,
    /// Pickups from networks to route to supplier segments.
    pickups: Vec<(SegmentId, CargoPickup)>,
    /// Cargo deliveries from networks to route to destination segments.
    cargo: Vec<(SegmentId, CargoDelivery)>,
    /// Drone returns from networks to route to owner segments.
    returns: Vec<(SegmentId, DroneReturn)>,
    /// Dispatch notifications from networks to route to dispatcher segments.
    dispatches: Vec<(SegmentId, DispatchNotification)>,
}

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
pub struct World {
    segments: Vec<Arc<Mutex<Segment>>>,
    power_networks: Vec<Arc<RwLock<PowerNetwork>>>,

    // Drone logistics
    drone_networks: Vec<Arc<Mutex<DroneNetwork>>>,
    current_tick: Ticks,

    // Parallel execution
    dependency_graph: SegmentDependencyGraph,
    /// Thread pool for parallel execution.
    pool: ThreadPool,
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
            segments: Vec::new(),
            power_networks: Vec::new(),
            drone_networks: Vec::new(),
            current_tick: 0,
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

    /// Adds a segment to the world and returns its ID.
    pub fn add_segment(&mut self, segment: Segment) -> SegmentId {
        // Register factory power consumption with networks
        for i in 0..segment.factory_arrays().len() {
            let factory_id = crate::production::FactoryId::new(i as u32, 0);
            if let Some(config) = segment.factory_arrays().config(factory_id)
                && config.energy_per_tick > 0
                && let Some(network_id) = config.network_id
                && let Some(network_arc) = self.power_networks.get(network_id.0)
            {
                network_arc
                    .write()
                    .unwrap()
                    .register_consumer(config.energy_per_tick);
            }
        }

        let id = SegmentId(self.segments.len());
        self.segments.push(Arc::new(Mutex::new(segment)));
        id
    }

    /// Adds a power network to the world and returns its ID.
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId {
        let id = PowerNetworkId(self.power_networks.len());
        self.power_networks.push(Arc::new(RwLock::new(network)));
        id
    }

    /// Returns an Arc to a segment for locking.
    pub fn segment(&self, id: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        self.segments.get(id.0).cloned()
    }

    /// Returns an Arc to a power network for locking.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<Arc<RwLock<PowerNetwork>>> {
        self.power_networks.get(id.0).cloned()
    }

    /// Returns the number of segments in the world.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Returns the number of power networks in the world.
    pub fn power_network_count(&self) -> usize {
        self.power_networks.len()
    }

    /// Returns the satisfaction ratio for a power network (0-1024, where 1024 = 100%).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.power_networks
            .get(network_id.0)
            .map(|n| n.read().unwrap().satisfaction())
            .unwrap_or(crate::power::POWER_SCALE)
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
        for segment_arc in &self.segments {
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
        let id = DroneNetworkId(self.drone_networks.len());
        self.drone_networks
            .push(Arc::new(Mutex::new(DroneNetwork::new(id))));
        id
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    /// Returns the current world tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // -------------------------------------------------------------------------
    // Cross-Segment Connections
    // -------------------------------------------------------------------------

    /// Connects a node output in one segment to a node input in another segment.
    ///
    /// This creates a belt-like dependency between segments: items produced at
    /// the source node will be transferred to the destination node. The destination
    /// segment must run after the source segment (wave ordering).
    ///
    /// Only [`BufferedNodeId`] endpoints (Factory, Storage) can participate in
    /// cross-segment edges because they have buffered connections that can
    /// accept/emit stacks. Routers and StationSlots are rejected at compile time.
    ///
    /// Returns the edge ID for later disconnection.
    pub fn connect_segments(
        &mut self,
        from_segment: SegmentId,
        from_node: BufferedNodeId,
        from_output_idx: usize,
        to_segment: SegmentId,
        to_node: BufferedNodeId,
        to_input_idx: usize,
    ) -> CrossSegmentEdgeId {
        // Skip validation for storage nodes - they can have multiple connections
        let from_is_factory = matches!(from_node, BufferedNodeId::Factory(_));
        let to_is_factory = matches!(to_node, BufferedNodeId::Factory(_));

        // Convert to NodeId for GraphNode comparison
        let from_node_id: factory_types::NodeId = from_node.into();
        let to_node_id: factory_types::NodeId = to_node.into();

        // Validate: the output is not already used by an internal edge in the source segment
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory && let Some(segment_arc) = self.segments.get(from_segment.0) {
            let segment = segment_arc.lock().unwrap();
            let from_graph_node: GraphNode = from_node_id.into();
            for edge in segment.graph_edges() {
                if edge.from.kind.is_output()
                    && edge.from.node == from_graph_node
                    && edge.from.index == from_output_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} output index {} is already \
                         connected to an internal belt in segment {:?}. Each factory output \
                         can only be connected to one belt (internal or cross-segment).",
                        from_node, from_output_idx, from_segment
                    );
                }
            }
        }

        // Validate: the input is not already used by an internal edge in the destination segment
        // (only for factory inputs - storage can have multiple inputs)
        if to_is_factory && let Some(segment_arc) = self.segments.get(to_segment.0) {
            let segment = segment_arc.lock().unwrap();
            let to_graph_node: GraphNode = to_node_id.into();
            for edge in segment.graph_edges() {
                if edge.to.kind.is_input()
                    && edge.to.node == to_graph_node
                    && edge.to.index == to_input_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} input index {} is already \
                         connected to an internal belt in segment {:?}. Each factory input \
                         can only be connected to one belt (internal or cross-segment).",
                        to_node, to_input_idx, to_segment
                    );
                }
            }
        }

        // Validate: the output is not already used by another cross-segment edge
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory {
            for existing_edge in self.dependency_graph.edges() {
                if existing_edge.from_segment == from_segment
                    && existing_edge.from_node == from_node
                    && existing_edge.from_output_idx == from_output_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} output index {} in segment {:?} \
                         is already connected to another cross-segment edge. Each factory output \
                         can only be connected to one belt (internal or cross-segment).",
                        from_node, from_output_idx, from_segment
                    );
                }
            }
        }

        // Validate: the input is not already used by another cross-segment edge
        // (only for factory inputs - storage can have multiple inputs)
        if to_is_factory {
            for existing_edge in self.dependency_graph.edges() {
                if existing_edge.to_segment == to_segment
                    && existing_edge.to_node == to_node
                    && existing_edge.to_input_idx == to_input_idx
                {
                    panic!(
                        "Cannot create cross-segment edge: {:?} input index {} in segment {:?} \
                         is already connected to another cross-segment edge. Each factory input \
                         can only be connected to one belt (internal or cross-segment).",
                        to_node, to_input_idx, to_segment
                    );
                }
            }
        }

        // If destination is a factory, ensure it has an input buffer allocated
        // for the specified input index
        if to_is_factory
            && let BufferedNodeId::Factory(fid) = to_node
            && let Some(segment_arc) = self.segments.get(to_segment.0)
        {
            let mut segment = segment_arc.lock().unwrap();

            // Get current input buffer count
            let current_input_count = segment.factory_arrays().input_buffer_ids(fid).len();

            // Allocate input buffers up to and including the required index
            if to_input_idx >= current_input_count {
                let buffers_needed = to_input_idx - current_input_count + 1;
                for _ in 0..buffers_needed {
                    // Allocate input buffer with default capacity (100 items, no filter)
                    let buffer_id = segment
                        .connection_buffers_mut()
                        .allocate_input_item(100, None);
                    segment
                        .factory_arrays_mut()
                        .add_input_buffer_id(fid, buffer_id);
                }
            }
        }

        let edge = CrossSegmentEdge::new(
            from_segment,
            to_segment,
            from_node,
            from_output_idx,
            to_node,
            to_input_idx,
        );
        self.dependency_graph.add_edge(edge)
    }

    /// Disconnects a cross-segment edge.
    ///
    /// Note: This invalidates edge IDs for edges added after the removed edge.
    pub fn disconnect_segments(&mut self, edge_id: CrossSegmentEdgeId) {
        self.dependency_graph.remove_edge(edge_id);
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
        let segment_arc = self.segments.get(segment_id.0)?.clone();
        let mut segment = segment_arc.lock().unwrap();
        let mut mutation = segment.begin_mutation();
        f(&mut mutation);
        let result = mutation.commit();

        // Process power generator removals
        if let Ok(ref commit_result) = result {
            for &(network_id, power_output) in &commit_result.power_generators_offline {
                if let Some(network_arc) = self.power_networks.get(network_id.0) {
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
    /// - Invalidates the segment ID (future lookups will return None)
    ///
    /// # Warning
    /// After removal, the segment slot is replaced with an empty segment.
    /// This preserves segment ID stability for other segments.
    ///
    /// # Returns
    /// - `Some(items_lost)` containing any items that were in transit on removed edges
    /// - `None` if the segment ID is invalid
    pub fn remove_segment(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<Vec<crate::logistics::Stack>> {
        if segment_id.0 >= self.segments.len() {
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
            let segment = self.segments[segment_id.0].lock().unwrap();
            for i in 0..segment.factory_arrays().len() {
                let factory_id = crate::production::FactoryId::new(i as u32, 0);
                if let Some(config) = segment.factory_arrays().config(factory_id) {
                    // Unregister power consumer
                    if config.energy_per_tick > 0
                        && let Some(network_id) = config.network_id
                        && let Some(network_arc) = self.power_networks.get(network_id.0)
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
                        && let Some(network_arc) = self.power_networks.get(network_id.0)
                    {
                        network_arc
                            .read()
                            .unwrap()
                            .report_capacity_offline(power_output);
                    }
                }
            }
        }

        // Replace with empty segment (preserves ID stability)
        let empty_segment = Segment::with_id(
            segment_id,
            vec![],
            crate::production::FactoryArrays::new(),
            crate::logistics::RouterArrays::new(),
            vec![],
            crate::logistics::ConnectionBufferArrays::new(),
            vec![],
        );
        self.segments[segment_id.0] = Arc::new(Mutex::new(empty_segment));

        // Invalidate dependency graph (will be recomputed on next access)
        self.dependency_graph.invalidate();

        Some(lost_items)
    }

    /// Returns the number of execution waves.
    ///
    /// Segments in the same wave can run in parallel. Call after adding all
    /// segments and connections to get the final wave count.
    pub fn wave_count(&mut self) -> usize {
        self.dependency_graph.ensure_computed(self.segments.len());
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
    pub fn run(&mut self) {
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
                .enumerate()
                .filter(|(_, n)| n.read().unwrap().satisfaction_just_became_available())
                .map(|(idx, _)| PowerNetworkId(idx))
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
        let outputs = self.run_phase2_parallel();

        // =====================================================================
        // PHASE 3: Sync Barrier
        // =====================================================================
        self.sync_drone_queues(outputs);

        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Collects pending messages from all segments' drone queues.
    ///
    /// This pre-drains the pending buffers before the parallel phase,
    /// eliminating contention between segment and network threads.
    fn collect_pending_from_segments(&self) -> CollectedPending {
        let mut collected = CollectedPending {
            capacity: Vec::new(),
            demand_requests: Vec::new(),
            dispatch_failures: Vec::new(),
        };
        for segment_arc in &self.segments {
            let mut segment = segment_arc.lock().unwrap();
            collected
                .capacity
                .extend(segment.drone_queues_mut().drain_pending_capacity());
            collected
                .demand_requests
                .extend(segment.drone_queues_mut().drain_pending_demand_requests());
            collected
                .dispatch_failures
                .extend(segment.drone_queues_mut().drain_pending_dispatch_failures());
        }
        collected
    }

    /// Processes drone networks using pre-collected pending data.
    ///
    /// This variant does not access segments, enabling parallel execution
    /// with the segment phase.
    fn run_drone_networks_with_pending(
        drone_networks: &[Arc<Mutex<DroneNetwork>>],
        collected: CollectedPending,
        current_tick: Ticks,
    ) -> NetworkOutputs {
        let mut outputs = NetworkOutputs {
            pending_capacity: collected.capacity,
            pending_demand_requests: collected.demand_requests,
            pending_dispatch_failures: collected.dispatch_failures,
            ..Default::default()
        };

        for (network_idx, network_arc) in drone_networks.iter().enumerate() {
            let network_id = DroneNetworkId(network_idx);

            // Filter messages for this network
            let network_capacity: Vec<_> = outputs
                .pending_capacity
                .iter()
                .filter(|u| u.network_id == network_id)
                .cloned()
                .collect();
            let network_demand_requests: Vec<_> = outputs
                .pending_demand_requests
                .iter()
                .filter(|r| r.network_id == network_id)
                .cloned()
                .collect();
            let network_failures = outputs.pending_dispatch_failures.to_vec();

            let mut network = network_arc.lock().unwrap();

            // Handle dispatch failures from previous tick - re-schedule failed demands
            network.handle_dispatch_failures(&network_failures);

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Ingest demand requests and run scheduling
            network.ingest_demand_requests(&network_demand_requests);
            let (dispatches, new_pickups) = network.schedule_trips();
            outputs.dispatches.extend(dispatches);
            outputs.pickups.extend(new_pickups);

            // Advance flights and collect deliveries/returns
            let (cargo_deliveries, drone_returns) = network.advance_flights(current_tick);

            outputs.cargo.extend(cargo_deliveries);
            outputs.returns.extend(drone_returns);
        }

        outputs
    }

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
    fn run_phase2_parallel(&mut self) -> NetworkOutputs {
        let _span = info_span!("phase2_parallel").entered();

        // Pre-extract pending messages before parallel execution
        let collected = self.collect_pending_from_segments();

        // Collect data needed for segment execution
        let satisfactions: Vec<u64> = self
            .power_networks
            .iter()
            .map(|n| n.read().unwrap().satisfaction())
            .collect();

        // Collect cumulative power delivered for exact power accounting
        let current_tick = self.current_tick;
        let power_delivered: Vec<u64> = self
            .power_networks
            .iter()
            .map(|n| n.write().unwrap().power_delivered(current_tick))
            .collect();

        // Clone Arcs for parallel access
        let drone_networks: Vec<_> = self.drone_networks.to_vec();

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
        self.run_segments_phase_parallel(&satisfactions, &power_delivered);

        // Return the drone network results
        Arc::try_unwrap(drone_result)
            .ok()
            .expect("drone result should be available")
            .into_inner()
            .unwrap()
            .expect("drone result should be set")
    }

    /// Runs the segment phase with parallel wave execution.
    fn run_segments_phase_parallel(&mut self, satisfactions: &[u64], power_delivered: &[u64]) {
        let _span = tracing::info_span!("segments_phase_parallel").entered();

        // 1. Drain incoming messages from drone networks
        for segment_arc in &self.segments {
            let mut segment = segment_arc.lock().unwrap();
            segment.drain_incoming_dispatches();
            segment.drain_incoming_pickups();
            segment.drain_incoming_cargo();
            segment.drain_drone_returns();
        }

        // 2. Run segments in wave order
        self.dependency_graph.ensure_computed(self.segments.len());
        let waves: Vec<Vec<SegmentId>> = self.dependency_graph.waves().to_vec();

        for wave in waves {
            // Transfer items from previous waves
            self.transfer_cross_segment_items(&wave);

            // Run segments in wave using parallel execution
            if self.is_parallel() && wave.len() > 1 {
                self.run_wave_with_pool(&wave, satisfactions, power_delivered);
            } else {
                // Lock all networks for read access during segment execution
                let network_guards: Vec<_> = self
                    .power_networks
                    .iter()
                    .map(|n| n.read().unwrap())
                    .collect();
                let network_refs: Vec<&PowerNetwork> =
                    network_guards.iter().map(|g| &**g).collect();

                for seg_id in &wave {
                    if let Some(segment_arc) = self.segments.get(seg_id.0) {
                        let mut segment = segment_arc.lock().unwrap();
                        Self::prepare_and_run_segment(
                            &mut segment,
                            satisfactions,
                            power_delivered,
                            &network_refs,
                        );
                    }
                }
            }

            // Collect outputs from this wave
            self.collect_cross_segment_outputs(&wave);
        }

        // 3. Generate outgoing messages
        for segment_arc in &self.segments {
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
    fn run_wave_with_pool(
        &self,
        wave: &[SegmentId],
        satisfactions: &[u64],
        power_delivered: &[u64],
    ) {
        let satisfactions = satisfactions.to_vec();
        let power_delivered = power_delivered.to_vec();
        let networks = self.power_networks.clone();

        let jobs: Vec<_> = wave
            .iter()
            .filter_map(|seg_id| self.segments.get(seg_id.0).cloned())
            .map(|segment_arc| {
                let satisfactions = satisfactions.clone();
                let power_delivered = power_delivered.clone();
                let networks = networks.clone();
                move || {
                    // Each job takes read locks on all networks
                    let network_guards: Vec<_> =
                        networks.iter().map(|n| n.read().unwrap()).collect();
                    let network_refs: Vec<&PowerNetwork> =
                        network_guards.iter().map(|g| &**g).collect();

                    let mut segment = segment_arc.lock().unwrap();
                    Self::prepare_and_run_segment(
                        &mut segment,
                        &satisfactions,
                        &power_delivered,
                        &network_refs,
                    );
                }
            })
            .collect();

        self.pool.execute_batch(jobs);
    }

    /// Syncs drone queues at the barrier between phases.
    ///
    /// 1. Pushes network outputs to segment write buffers
    /// 2. Collects all capacity broadcasts from segments
    /// 3. Distributes capacity updates to all segment caches
    /// 4. Swaps all buffers for next tick
    fn sync_drone_queues(&self, outputs: NetworkOutputs) {
        let _span = info_span!("sync_phase").entered();

        // Push network outputs to segment write buffers
        for (segment_id, pickup) in outputs.pickups {
            if let Some(segment_arc) = self.segments.get(segment_id.0) {
                segment_arc
                    .lock()
                    .unwrap()
                    .drone_queues_mut()
                    .push_pickup(pickup);
            }
        }
        for (segment_id, cargo) in outputs.cargo {
            if let Some(segment_arc) = self.segments.get(segment_id.0) {
                segment_arc
                    .lock()
                    .unwrap()
                    .drone_queues_mut()
                    .push_cargo(cargo);
            }
        }
        for (segment_id, drone_return) in outputs.returns {
            if let Some(segment_arc) = self.segments.get(segment_id.0) {
                segment_arc
                    .lock()
                    .unwrap()
                    .drone_queues_mut()
                    .push_drone_return(drone_return);
            }
        }
        // NEW: Route dispatch notifications to dispatcher segments
        for (segment_id, dispatch) in outputs.dispatches {
            if let Some(segment_arc) = self.segments.get(segment_id.0) {
                segment_arc
                    .lock()
                    .unwrap()
                    .drone_queues_mut()
                    .push_dispatch(dispatch);
            }
        }

        // Collect all capacity updates that were broadcast this tick
        let mut all_capacity_updates: Vec<CapacityUpdate> = Vec::new();
        for segment_arc in &self.segments {
            all_capacity_updates.extend(
                segment_arc
                    .lock()
                    .unwrap()
                    .drone_queues_mut()
                    .get_outgoing_capacity(),
            );
        }

        // Broadcast capacity to all segment caches
        let current_tick = self.current_tick;
        for segment_arc in &self.segments {
            segment_arc
                .lock()
                .unwrap()
                .drone_queues_mut()
                .supplier_cache_mut()
                .apply_updates(&all_capacity_updates, current_tick);
        }

        // Swap all buffers for next tick's processing
        for segment_arc in &self.segments {
            segment_arc
                .lock()
                .unwrap()
                .drone_queues_mut()
                .swap_buffers();
        }
    }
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
    ) {
        segment.set_network_satisfactions(satisfactions);
        segment.set_network_power_delivered(power_delivered);

        let woken = segment
            .power_buffers_mut()
            .fill_station_buffers(satisfactions);
        for consumer in woken {
            let crate::power::PowerConsumerType::Station(station_id) = consumer;
            segment.wake_station(station_id);
        }

        segment.run(networks);
    }

    /// Transfers items from cross-segment edge buffers to destination segments.
    fn transfer_cross_segment_items(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the destination is in the current wave
        let edge_count = self.dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            // Check if this edge's destination is in the current wave
            let (to_segment, to_node, to_input_idx) = {
                let Some(edge) = self.dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.to_segment) {
                    continue;
                }
                (edge.to_segment, edge.to_node, edge.to_input_idx)
            };

            // Drain items from edge buffer and deliver to destination segment
            if let Some(edge) = self.dependency_graph.edge_mut(edge_id) {
                let items: Vec<_> = edge.drain_items().collect();

                if let Some(segment_arc) = self.segments.get(to_segment.0) {
                    let mut segment = segment_arc.lock().unwrap();
                    for stack in items {
                        segment.accept_cross_segment_input(to_node, to_input_idx, stack);
                    }
                }
            }
        }
    }

    /// Collects outputs from source segments and buffers them in cross-segment edges.
    fn collect_cross_segment_outputs(&mut self, wave_segments: &[SegmentId]) {
        // Find edges where the source is in the current wave
        let edge_count = self.dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            // Check if this edge's source is in the current wave
            let (from_segment, from_node, from_output_idx) = {
                let Some(edge) = self.dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.from_segment) {
                    continue;
                }
                (edge.from_segment, edge.from_node, edge.from_output_idx)
            };

            // Take output from source segment and buffer in edge
            if let Some(segment_arc) = self.segments.get(from_segment.0) {
                let mut segment = segment_arc.lock().unwrap();
                if let Some(stack) = segment.take_cross_segment_output(from_node, from_output_idx)
                    && let Some(edge) = self.dependency_graph.edge_mut(edge_id)
                {
                    edge.push_items(stack);
                }
            }
        }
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
            for network_arc in &self.power_networks {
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
            .iter()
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
    use crate::logistics::{ConnectionBufferArrays, RouterArrays};
    use crate::power::PowerNetwork;
    use crate::production::factory::FactoryConfig;
    use crate::production::{FactoryArrays, FactoryId};
    use crate::utils::test::{factories_only_segment, powered_source_factory, source_factory};
    use factory_types::{Coordinates, ItemBatch};

    #[test]
    fn world_runs_segment_without_power() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        source_factory(&mut factory_arrays, 1, 2, 1);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment);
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

        let segment_id = world.add_segment(segment);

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

        let segment_id = world.add_segment(segment);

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

        let segment_id = world.add_segment(segment);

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
                .is_none(),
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
            SegmentId(0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_id = world.add_segment(segment);

        // Create supplier station at origin with items (using segment-local API)
        let supplier_config = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let supplier_global_id = world.segments[segment_id.0].lock().unwrap().add_station(
            supplier_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Add items to supplier
        world.segments[segment_id.0]
            .lock()
            .unwrap()
            .station_arrays_mut()
            .add_items(supplier_global_id.local_id, StationSlotId(0), 50);

        // Create demander station at (30, 40) - distance 50
        // Set max_trip_distance to 100 (covers round-trip of 100) so energy budget = 200
        let demander_config = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000)
            .with_max_trip_distance(100.0);
        let demander_global_id = world.segments[segment_id.0].lock().unwrap().add_station(
            demander_config,
            Coordinates::new(30.0, 40.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Initial state: demander has no items
        assert_eq!(
            world.segments[segment_id.0]
                .lock()
                .unwrap()
                .station_arrays()
                .slot_state(demander_global_id.local_id, StationSlotId(0))
                .unwrap()
                .item_count,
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
        let demander_items = world.segments[segment_id.0]
            .lock()
            .unwrap()
            .station_arrays()
            .slot_state(demander_global_id.local_id, StationSlotId(0))
            .unwrap()
            .item_count;
        assert!(
            demander_items > 0,
            "Demander should have received items via drone, but has {}",
            demander_items
        );

        // Supplier should have fewer items
        let supplier_items = world.segments[segment_id.0]
            .lock()
            .unwrap()
            .station_arrays()
            .slot_state(supplier_global_id.local_id, StationSlotId(0))
            .unwrap()
            .item_count;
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
            SegmentId(0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0);

        let segment_1 = Segment::with_id(
            SegmentId(1),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            ConnectionBufferArrays::new(),
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1);

        // Add a supplier station to segment 0 using segment-local API
        let item_type = 42;
        let supplier_config =
            StationConfig::new(vec![StationSlotConfig::supply(item_type, 100, false)])
                .with_drones(2)
                .with_energy_buffer_capacity(1000);

        // Get mutable segment and add station
        let segments = &mut world.segments;
        let supplier_global_id = segments[segment_0_id.0].lock().unwrap().add_station(
            supplier_config,
            Coordinates::new(10.0, 20.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Add some items to the supplier slot
        segments[segment_0_id.0]
            .lock()
            .unwrap()
            .station_arrays_mut()
            .add_items(
                supplier_global_id.local_id,
                factory_types::StationSlotId(0),
                50,
            );

        // Verify initial state: segment 1's cache should be empty
        assert!(
            segments[segment_1_id.0]
                .lock()
                .unwrap()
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
        let segment_1_guard = world.segments[segment_1_id.0].lock().unwrap();
        let cache = segment_1_guard.drone_queues().supplier_cache();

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
            SegmentId(0),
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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect factory output (segment 0) to storage input (segment 1)
        let _edge_id = world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0, // output index 0
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0, // input index 0
        );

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

        world.add_segment(segment_0);
        world.add_segment(segment_1);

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
        let segment_id = world.add_segment(segment);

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
        let result = world.mutate_segment(SegmentId(999), |_mutation| {});

        assert!(result.is_none());
    }

    #[test]
    fn remove_segment_clears_segment() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        source_factory(&mut factory_arrays, 1, 2, 1);

        let segment = factories_only_segment(factory_arrays);
        let segment_id = world.add_segment(segment);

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

        // Segment should now be empty (replaced with empty segment)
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
    }

    #[test]
    fn remove_segment_invalid_id_returns_none() {
        let mut world = World::new();

        let result = world.remove_segment(SegmentId(999));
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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect factory output (segment 0) to storage input (segment 1)
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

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
        let segment_id = world.add_segment(segment);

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect source factory output to processor factory input
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect storage output to sink factory input
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect storage to storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect cross-segment: source (seg 0) output -> processor (seg 1) input 0
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(1, 0)), // Processor is factory 1 in segment 1
            0,                                             // input index 0 (for type 1)
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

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
        let segment_2_id = world.add_segment(segment_2);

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
        let segment_3_id = world.add_segment(segment_3);

        // Connect: seg 0 output 0 -> seg 1 storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

        // Connect: seg 0 output 1 -> seg 2 storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            1,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

        // Connect: seg 1 storage -> seg 3 storage
        world.connect_segments(
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_3_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

        // Connect: seg 2 storage -> seg 3 storage
        world.connect_segments(
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_3_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            1,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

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
        let segment_2_id = world.add_segment(segment_2);

        // Connect: seg 0 -> seg 1
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

        // Connect: seg 1 -> seg 2
        world.connect_segments(
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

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
        let segment_2_id = world.add_segment(segment_2);

        // Connect: seg 0 output 0 -> seg 1 storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

        // Connect: seg 0 output 1 -> seg 2 storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            1,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect factory output to storage
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect source to processor
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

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
        let segment_0_id = world.add_segment(segment_0);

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
        let segment_1_id = world.add_segment(segment_1);

        // Connect: Storage A (seg 0) -> Sink factory (seg 1)
        world.connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

        // Connect: Storage B (seg 1) -> Sink factory (seg 0)
        world.connect_segments(
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        );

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
}
