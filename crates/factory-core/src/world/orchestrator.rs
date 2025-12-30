//! World orchestration for multi-segment simulation.
//!
//! Contains the `World` struct that coordinates segments, power networks,
//! and drone logistics into a coherent simulation tick.

use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DroneReturn, LogisticsRequest, LogisticsResponse,
};
use crate::drone::station::StationConfig;
use crate::drone::{DroneNetwork, StationArrays};
use crate::execution::{CrossSegmentEdge, CrossSegmentEdgeId, SegmentDependencyGraph, ThreadPool};
use crate::power::{PowerNetwork, PowerNetworkId};
use factory_types::{Coordinates, DroneNetworkId, SegmentId, StationId, Ticks};
use tracing::info_span;

use super::segment::{ConnectionKind, Segment};

/// Pending messages collected from segments before parallel execution.
///
/// Pre-extracting these allows the segment phase and drone network phase
/// to run concurrently without contending on segment access.
struct CollectedPending {
    requests: Vec<LogisticsRequest>,
    capacity: Vec<CapacityUpdate>,
}

/// Collected outputs from drone network processing.
///
/// Used to defer pushing messages to segments until the sync barrier,
/// enabling lock-free double-buffered queue design.
#[derive(Default)]
struct NetworkOutputs {
    /// Pending requests collected from segments (for network processing).
    pending_requests: Vec<LogisticsRequest>,
    /// Pending capacity updates collected from segments (for network processing).
    pending_capacity: Vec<CapacityUpdate>,
    /// Responses from networks to route back to demander segments.
    responses: Vec<(SegmentId, LogisticsResponse)>,
    /// Pickups from networks to route to supplier segments.
    pickups: Vec<(SegmentId, CargoPickup)>,
    /// Cargo deliveries from networks to route to destination segments.
    cargo: Vec<(SegmentId, CargoDelivery)>,
    /// Drone returns from networks to route to owner segments.
    returns: Vec<(SegmentId, DroneReturn)>,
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
    segments: Vec<Segment>,
    power_networks: Vec<PowerNetwork>,

    // Drone logistics
    drone_networks: Vec<DroneNetwork>,
    station_arrays: StationArrays,
    current_tick: Ticks,

    // Parallel execution
    dependency_graph: SegmentDependencyGraph,
    /// Thread pool for parallel execution. None = sequential execution.
    pool: Option<ThreadPool>,
}

impl World {
    /// Creates a new world with the specified number of worker threads.
    ///
    /// # Arguments
    /// * `thread_count` - Number of worker threads. 0 = auto-detect, 1 = sequential (no pool).
    pub fn new_with_threads(thread_count: usize) -> Self {
        let effective_count = if thread_count == 0 {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1)
        } else {
            thread_count
        };

        let pool = if effective_count > 1 {
            Some(ThreadPool::new(effective_count))
        } else {
            None
        };

        Self {
            segments: Vec::new(),
            power_networks: Vec::new(),
            drone_networks: Vec::new(),
            station_arrays: StationArrays::new(),
            current_tick: 0,
            dependency_graph: SegmentDependencyGraph::new(),
            pool,
        }
    }

    /// Creates a new world with auto-detected parallelism.
    pub fn new() -> Self {
        Self::new_with_threads(0)
    }

    /// Creates a new world with sequential execution (no thread pool).
    pub fn new_sequential() -> Self {
        Self::new_with_threads(1)
    }

    /// Returns whether parallel execution is enabled.
    pub fn is_parallel(&self) -> bool {
        self.pool.is_some()
    }

    /// Returns the number of worker threads, or 1 if sequential.
    pub fn thread_count(&self) -> usize {
        self.pool.as_ref().map(|p| p.thread_count()).unwrap_or(1)
    }

    /// Adds a segment to the world and returns its ID.
    pub fn add_segment(&mut self, segment: Segment) -> SegmentId {
        // Register factory power consumption with networks
        for i in 0..segment.factory_arrays().len() {
            let factory_id = crate::production::FactoryId(i);
            if let Some(config) = segment.factory_arrays().config(factory_id)
                && config.energy_per_tick > 0
                && let Some(network_id) = config.network_id
                && let Some(network) = self.power_networks.get_mut(network_id.0)
            {
                network.register_consumer(config.energy_per_tick);
            }
        }

        let id = SegmentId(self.segments.len());
        self.segments.push(segment);
        id
    }

    /// Adds a power network to the world and returns its ID.
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId {
        let id = PowerNetworkId(self.power_networks.len());
        self.power_networks.push(network);
        id
    }

    /// Returns a reference to a segment.
    pub fn segment(&self, id: SegmentId) -> Option<&Segment> {
        self.segments.get(id.0)
    }

    /// Returns a mutable reference to a power network.
    pub fn power_network_mut(&mut self, id: PowerNetworkId) -> Option<&mut PowerNetwork> {
        self.power_networks.get_mut(id.0)
    }

    /// Returns a reference to a power network.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<&PowerNetwork> {
        self.power_networks.get(id.0)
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
            .map(|n| n.satisfaction())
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

    /// Broadcasts power wake event to all segments when a network's satisfaction
    /// transitions from 0 to >0.
    fn broadcast_power_wake(&mut self, network_id: PowerNetworkId) {
        use crate::execution::WakeEvent;

        // Push a single NetworkPowerRestored event to each segment.
        // The segment will wake all factories bound to this network.
        for segment in &mut self.segments {
            segment
                .wake_queue_mut()
                .push(WakeEvent::NetworkPowerRestored {
                    network: network_id,
                });
        }
    }

    // -------------------------------------------------------------------------
    // Drone Logistics
    // -------------------------------------------------------------------------

    /// Adds a drone network to the world and returns its ID.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let id = DroneNetworkId(self.drone_networks.len());
        self.drone_networks.push(DroneNetwork::new(id));
        id
    }

    /// Adds a logistics station to the world and returns its ID.
    pub fn add_station(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
    ) -> StationId {
        self.station_arrays.add(config, coordinates, network_id)
    }

    /// Sets the power network for a station.
    pub fn set_station_power_network(&mut self, station_id: StationId, network_id: PowerNetworkId) {
        self.station_arrays
            .set_power_network(station_id, network_id);
    }

    /// Binds a station to a segment for belt integration.
    /// Also registers the station as a power consumer in the segment's power buffers.
    pub fn bind_station_to_segment(&mut self, station_id: StationId, segment_id: SegmentId) {
        self.station_arrays.bind_to_segment(station_id, segment_id);

        // Register the station as a power consumer in the segment's power buffers
        if let Some(segment) = self.segments.get_mut(segment_id.0) {
            let power_network_id = self.station_arrays.power_network_id(station_id);
            let buffer_capacity = self
                .station_arrays
                .config(station_id)
                .map(|c| c.energy_buffer_capacity)
                .unwrap_or(0);

            let consumer_id = segment.power_buffers_mut().add_station_consumer(
                power_network_id,
                buffer_capacity,
                station_id,
            );
            self.station_arrays
                .set_power_consumer_id(station_id, consumer_id);
        }
    }

    /// Returns a reference to the station arrays.
    pub fn station_arrays(&self) -> &StationArrays {
        &self.station_arrays
    }

    /// Returns a mutable reference to the station arrays.
    pub fn station_arrays_mut(&mut self) -> &mut StationArrays {
        &mut self.station_arrays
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
    /// Returns the edge ID for later disconnection.
    pub fn connect_segments(
        &mut self,
        from_segment: SegmentId,
        from_node: factory_types::NodeId,
        from_output_idx: usize,
        to_segment: SegmentId,
        to_node: factory_types::NodeId,
        to_input_idx: usize,
    ) -> CrossSegmentEdgeId {
        // Skip validation for storage nodes - they can have multiple connections
        let from_is_factory = matches!(from_node, factory_types::NodeId::Factory(_));
        let to_is_factory = matches!(to_node, factory_types::NodeId::Factory(_));

        // Validate: the output is not already used by an internal edge in the source segment
        // (only for factory outputs - storage can have multiple outputs)
        if from_is_factory && let Some(segment) = self.segments.get(from_segment.0) {
            for edge in segment.edges() {
                if edge.from.kind == ConnectionKind::Output
                    && edge.from.node == from_node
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
        if to_is_factory && let Some(segment) = self.segments.get(to_segment.0) {
            for edge in segment.edges() {
                if edge.to.kind == ConnectionKind::Input
                    && edge.to.node == to_node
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
            self.generate_power_networks();

            // Broadcast wake events for networks where power just became available (0 → >0)
            // Collect network IDs first to avoid borrow conflict
            let networks_to_wake: Vec<_> = self
                .power_networks
                .iter()
                .enumerate()
                .filter(|(_, n)| n.satisfaction_just_became_available())
                .map(|(idx, _)| PowerNetworkId(idx))
                .collect();

            for network_id in networks_to_wake {
                self.broadcast_power_wake(network_id);
            }
        }

        // =====================================================================
        // PHASE 2: Parallel Execution
        // Segments and drone networks can run concurrently with thread pool
        // =====================================================================
        let outputs = if self.pool.is_some() {
            self.run_phase2_parallel()
        } else {
            self.run_segments_phase();
            self.run_drone_networks_phase()
        };

        // =====================================================================
        // PHASE 3: Sync Barrier
        // =====================================================================
        self.sync_drone_queues(outputs);

        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Runs the segment phase of execution.
    ///
    /// This includes:
    /// 1. Draining incoming drone logistics messages (from previous tick's network processing)
    /// 2. Running all segments in wave order
    /// 3. Generating outgoing requests and capacity broadcasts
    fn run_segments_phase(&mut self) {
        let _span = info_span!("segments_phase").entered();

        // 1. Drain incoming messages from drone networks (results of N-1 processing)
        for segment in &mut self.segments {
            segment.drain_incoming_pickups();
            segment.drain_incoming_cargo();
            segment.drain_drone_returns();
            segment.drain_incoming_responses();
        }

        // 2. Run segment logic in wave order
        self.run_segments_in_waves();

        // 3. Generate outgoing messages (for N+1 processing)
        for segment in &mut self.segments {
            segment.generate_logistics_requests();
            segment.maybe_broadcast_capacity_updates();
        }
    }

    /// Runs the drone networks phase of execution.
    ///
    /// Processes PENDING messages (from tick N-1, not current tick's outgoing).
    /// Returns collected outputs to be pushed at the sync barrier.
    /// This allows parallel execution with segments.
    fn run_drone_networks_phase(&mut self) -> NetworkOutputs {
        let _span = info_span!("drone_networks_phase").entered();

        let mut outputs = NetworkOutputs::default();

        // Collect pending messages from all segments
        for segment in &mut self.segments {
            outputs
                .pending_requests
                .extend(segment.drone_queues_mut().drain_pending_requests());
            outputs
                .pending_capacity
                .extend(segment.drone_queues_mut().drain_pending_capacity());
        }

        // Process each drone network
        for (network_idx, network) in self.drone_networks.iter_mut().enumerate() {
            let _network_span = info_span!("drone_network_run", network_id = network_idx).entered();

            let network_id = DroneNetworkId(network_idx);

            // Filter messages for this network
            let network_capacity: Vec<_> = outputs
                .pending_capacity
                .iter()
                .filter(|u| u.network_id == network_id)
                .cloned()
                .collect();
            let network_requests: Vec<_> = outputs
                .pending_requests
                .iter()
                .filter(|r| r.network_id == network_id)
                .cloned()
                .collect();

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Process requests and collect responses/pickups
            let (responses, pickups) = network.process_requests(&network_requests);
            outputs.responses.extend(responses);
            outputs.pickups.extend(pickups);

            // Advance flights and collect deliveries/returns
            let (cargo_deliveries, drone_returns) = network.advance_flights(self.current_tick);

            outputs.cargo.extend(cargo_deliveries);
            outputs.returns.extend(drone_returns);
        }

        outputs
    }

    /// Collects pending messages from all segments' drone queues.
    ///
    /// This pre-drains the pending buffers before the parallel phase,
    /// eliminating contention between segment and network threads.
    fn collect_pending_from_segments(&mut self) -> CollectedPending {
        let mut collected = CollectedPending {
            requests: Vec::new(),
            capacity: Vec::new(),
        };
        for segment in &mut self.segments {
            collected
                .requests
                .extend(segment.drone_queues_mut().drain_pending_requests());
            collected
                .capacity
                .extend(segment.drone_queues_mut().drain_pending_capacity());
        }
        collected
    }

    /// Processes drone networks using pre-collected pending data.
    ///
    /// This variant does not access segments, enabling parallel execution
    /// with the segment phase.
    fn run_drone_networks_with_pending(
        drone_networks: &mut [DroneNetwork],
        collected: CollectedPending,
        current_tick: Ticks,
    ) -> NetworkOutputs {
        let mut outputs = NetworkOutputs {
            pending_requests: collected.requests,
            pending_capacity: collected.capacity,
            ..Default::default()
        };

        for (network_idx, network) in drone_networks.iter_mut().enumerate() {
            let network_id = DroneNetworkId(network_idx);

            // Filter messages for this network
            let network_capacity: Vec<_> = outputs
                .pending_capacity
                .iter()
                .filter(|u| u.network_id == network_id)
                .cloned()
                .collect();
            let network_requests: Vec<_> = outputs
                .pending_requests
                .iter()
                .filter(|r| r.network_id == network_id)
                .cloned()
                .collect();

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Process requests and collect responses/pickups
            let (responses, pickups) = network.process_requests(&network_requests);
            outputs.responses.extend(responses);
            outputs.pickups.extend(pickups);

            // Advance flights and collect deliveries/returns
            let (cargo_deliveries, drone_returns) = network.advance_flights(current_tick);

            outputs.cargo.extend(cargo_deliveries);
            outputs.returns.extend(drone_returns);
        }

        outputs
    }

    /// Runs Phase 2 with segments and drone networks executing concurrently.
    ///
    /// Uses `std::thread::scope` to safely parallelize:
    /// - Thread A: Segment phase (drain incoming, run waves, generate outgoing)
    /// - Thread B: Drone network phase (process pending, advance flights)
    fn run_phase2_parallel(&mut self) -> NetworkOutputs {
        let _span = info_span!("phase2_parallel").entered();

        // Pre-extract pending messages before splitting borrows
        let collected = self.collect_pending_from_segments();

        // Collect data needed for segment execution
        let satisfactions: Vec<u64> = self
            .power_networks
            .iter()
            .map(|n| n.satisfaction())
            .collect();

        // Split World into disjoint mutable borrows
        let segments = &mut self.segments;
        let dependency_graph = &mut self.dependency_graph;
        let drone_networks = &mut self.drone_networks;
        let current_tick = self.current_tick;
        let thread_count = self.pool.as_ref().map(|p| p.thread_count()).unwrap_or(1);

        std::thread::scope(|scope| {
            // Thread A: Segment phase
            let segment_handle = scope.spawn(|| {
                let _span = info_span!("segments_phase").entered();

                // 1. Drain incoming messages from drone networks
                for segment in segments.iter_mut() {
                    segment.drain_incoming_pickups();
                    segment.drain_incoming_cargo();
                    segment.drain_drone_returns();
                    segment.drain_incoming_responses();
                }

                // 2. Run segments in wave order
                dependency_graph.ensure_computed(segments.len());
                let waves: Vec<Vec<SegmentId>> = dependency_graph.waves().to_vec();

                for wave in waves {
                    // Transfer items from previous waves
                    Self::transfer_cross_segment_items_inline(segments, dependency_graph, &wave);

                    // Run segments in wave (use thread count for parallel decision)
                    if thread_count > 1 && wave.len() > 1 {
                        Self::run_wave_parallel_inline(
                            segments,
                            &wave,
                            &satisfactions,
                            thread_count,
                        );
                    } else {
                        for seg_id in &wave {
                            if let Some(segment) = segments.get_mut(seg_id.0) {
                                Self::prepare_and_run_segment(segment, &satisfactions);
                            }
                        }
                    }

                    // Collect outputs from this wave
                    Self::collect_cross_segment_outputs_inline(segments, dependency_graph, &wave);
                }

                // 3. Generate outgoing messages
                for segment in segments.iter_mut() {
                    segment.generate_logistics_requests();
                    segment.maybe_broadcast_capacity_updates();
                }
            });

            // Thread B: Drone network phase
            let network_handle = scope.spawn(|| {
                let _span = info_span!("drone_networks_phase").entered();
                Self::run_drone_networks_with_pending(drone_networks, collected, current_tick)
            });

            // Wait for segment thread (drone thread returns the outputs)
            segment_handle.join().expect("segment thread panicked");
            network_handle.join().expect("network thread panicked")
        })
    }

    /// Inline version of transfer_cross_segment_items for use within parallel scope.
    fn transfer_cross_segment_items_inline(
        segments: &mut [Segment],
        dependency_graph: &mut SegmentDependencyGraph,
        wave_segments: &[SegmentId],
    ) {
        let edge_count = dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            let (to_segment, to_node, to_input_idx) = {
                let Some(edge) = dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.to_segment) {
                    continue;
                }
                (edge.to_segment, edge.to_node, edge.to_input_idx)
            };

            // Drain items from edge buffer and deliver to destination segment
            if let Some(edge) = dependency_graph.edge_mut(edge_id) {
                let items: Vec<_> = edge.drain_items().collect();

                if let Some(segment) = segments.get_mut(to_segment.0) {
                    for stack in items {
                        segment.accept_cross_segment_input(to_node, to_input_idx, stack);
                    }
                }
            }
        }
    }

    /// Inline version of collect_cross_segment_outputs for use within parallel scope.
    fn collect_cross_segment_outputs_inline(
        segments: &mut [Segment],
        dependency_graph: &mut SegmentDependencyGraph,
        wave_segments: &[SegmentId],
    ) {
        let edge_count = dependency_graph.edges().count();

        for edge_idx in 0..edge_count {
            let edge_id = CrossSegmentEdgeId(edge_idx);

            let (from_segment, from_node, from_output_idx) = {
                let Some(edge) = dependency_graph.edge(edge_id) else {
                    continue;
                };
                if !wave_segments.contains(&edge.from_segment) {
                    continue;
                }
                (edge.from_segment, edge.from_node, edge.from_output_idx)
            };

            if let Some(segment) = segments.get_mut(from_segment.0)
                && let Some(stack) = segment.take_cross_segment_output(from_node, from_output_idx)
                && let Some(edge) = dependency_graph.edge_mut(edge_id)
            {
                edge.push_items(stack);
            }
        }
    }

    /// Inline version of run_wave_parallel for use within parallel scope.
    fn run_wave_parallel_inline(
        segments: &mut [Segment],
        wave: &[SegmentId],
        satisfactions: &[u64],
        thread_count: usize,
    ) {
        let mut sorted_indices: Vec<usize> = wave.iter().map(|id| id.0).collect();
        sorted_indices.sort_unstable();

        let valid_indices: Vec<usize> = sorted_indices
            .into_iter()
            .filter(|&idx| idx < segments.len())
            .collect();

        if valid_indices.is_empty() {
            return;
        }

        let mut segment_refs: Vec<&mut Segment> = Vec::with_capacity(valid_indices.len());
        {
            let mut remaining: &mut [Segment] = segments;
            let mut offset = 0;

            for idx in &valid_indices {
                let local_idx = idx - offset;
                let (left, right) = remaining.split_at_mut(local_idx + 1);
                segment_refs.push(&mut left[local_idx]);
                remaining = right;
                offset = idx + 1;
            }
        }

        let effective_threads = thread_count.min(segment_refs.len());
        let chunk_size = segment_refs.len().div_ceil(effective_threads);

        std::thread::scope(|scope| {
            for chunk in segment_refs.chunks_mut(chunk_size) {
                scope.spawn(|| {
                    for segment in chunk {
                        Self::prepare_and_run_segment(segment, satisfactions);
                    }
                });
            }
        });
    }

    /// Syncs drone queues at the barrier between phases.
    ///
    /// 1. Pushes network outputs to segment write buffers
    /// 2. Collects all capacity broadcasts from segments
    /// 3. Distributes capacity updates to all segment caches
    /// 4. Swaps all buffers for next tick
    fn sync_drone_queues(&mut self, outputs: NetworkOutputs) {
        let _span = info_span!("sync_phase").entered();

        // Push network outputs to segment write buffers
        for (segment_id, response) in outputs.responses {
            if let Some(segment) = self.segments.get_mut(segment_id.0) {
                segment.drone_queues_mut().push_response(response);
            }
        }
        for (segment_id, pickup) in outputs.pickups {
            if let Some(segment) = self.segments.get_mut(segment_id.0) {
                segment.drone_queues_mut().push_pickup(pickup);
            }
        }
        for (segment_id, cargo) in outputs.cargo {
            if let Some(segment) = self.segments.get_mut(segment_id.0) {
                segment.drone_queues_mut().push_cargo(cargo);
            }
        }
        for (segment_id, drone_return) in outputs.returns {
            if let Some(segment) = self.segments.get_mut(segment_id.0) {
                segment.drone_queues_mut().push_drone_return(drone_return);
            }
        }

        // Collect all capacity updates that were broadcast this tick
        let mut all_capacity_updates: Vec<CapacityUpdate> = Vec::new();
        for segment in &mut self.segments {
            all_capacity_updates.extend(segment.drone_queues_mut().get_outgoing_capacity());
        }

        // Broadcast capacity to all segment caches
        let current_tick = self.current_tick;
        for segment in &mut self.segments {
            segment
                .drone_queues_mut()
                .supplier_cache_mut()
                .apply_updates(&all_capacity_updates, current_tick);
        }

        // Swap all buffers for next tick's processing
        for segment in &mut self.segments {
            segment.drone_queues_mut().swap_buffers();
        }
    }

    /// Runs all segments in wave order, handling cross-segment item transfers.
    ///
    /// Each wave is a set of segments that can run in parallel (no dependencies
    /// between them). Between waves, items are transferred from source segments
    /// to destination segments via cross-segment edges.
    fn run_segments_in_waves(&mut self) {
        // Ensure wave computation is up to date
        self.dependency_graph.ensure_computed(self.segments.len());

        // Collect network satisfactions (indexed by network ID)
        let satisfactions: Vec<u64> = self
            .power_networks
            .iter()
            .map(|n| n.satisfaction())
            .collect();

        // Get waves (cloned to avoid borrow issues)
        let waves: Vec<Vec<SegmentId>> = self.dependency_graph.waves().to_vec();

        for (wave_idx, wave) in waves.into_iter().enumerate() {
            let _wave_span = info_span!(
                "wave_execution",
                wave = wave_idx,
                segment_count = wave.len()
            )
            .entered();

            // 1. Transfer items from previous waves via cross-segment edges
            self.transfer_cross_segment_items(&wave);

            // 2. Run all segments in this wave
            if self.is_parallel() && wave.len() > 1 {
                self.run_wave_parallel(&wave, &satisfactions);
            } else {
                self.run_wave_sequential(&wave, &satisfactions);
            }

            // 3. Collect output from source segments for cross-segment edges
            self.collect_cross_segment_outputs(&wave);
        }
    }

    /// Prepares and runs a single segment.
    ///
    /// Sets network satisfactions, fills station power buffers, emits wake events,
    /// and runs the segment's execution step.
    pub fn prepare_and_run_segment(segment: &mut Segment, satisfactions: &[u64]) {
        segment.set_network_satisfactions(satisfactions);

        let woken = segment
            .power_buffers_mut()
            .fill_station_buffers(satisfactions);
        for consumer in woken {
            let crate::power::PowerConsumerType::Station(station_id) = consumer;
            segment
                .wake_queue_mut()
                .push(crate::execution::WakeEvent::StationPowerAvailable {
                    station: station_id,
                });
        }

        segment.run();
    }

    /// Runs a wave of segments sequentially.
    fn run_wave_sequential(&mut self, wave: &[SegmentId], satisfactions: &[u64]) {
        for seg_id in wave {
            if let Some(segment) = self.segments.get_mut(seg_id.0) {
                Self::prepare_and_run_segment(segment, satisfactions);
            }
        }
    }

    /// Runs a wave of segments in parallel using `std::thread::scope`.
    ///
    /// Segments are sorted by index to enable safe `split_at_mut` partitioning,
    /// then chunked across available threads.
    fn run_wave_parallel(&mut self, wave: &[SegmentId], satisfactions: &[u64]) {
        // Get thread count before borrowing segments
        let pool_thread_count = self.thread_count();

        // Sort segment indices for split_at_mut partitioning
        let mut sorted_indices: Vec<usize> = wave.iter().map(|id| id.0).collect();
        sorted_indices.sort_unstable();

        // Filter to valid indices only
        let valid_indices: Vec<usize> = sorted_indices
            .into_iter()
            .filter(|&idx| idx < self.segments.len())
            .collect();

        if valid_indices.is_empty() {
            return;
        }

        // Extract mutable segment references using split_at_mut pattern
        let mut segment_refs: Vec<&mut Segment> = Vec::with_capacity(valid_indices.len());
        {
            let mut remaining: &mut [Segment] = &mut self.segments;
            let mut offset = 0;

            for idx in &valid_indices {
                let local_idx = idx - offset;
                let (left, right) = remaining.split_at_mut(local_idx + 1);
                segment_refs.push(&mut left[local_idx]);
                remaining = right;
                offset = idx + 1;
            }
        }

        // Chunk and spawn threads
        let thread_count = pool_thread_count.min(segment_refs.len());
        let chunk_size = segment_refs.len().div_ceil(thread_count);

        std::thread::scope(|scope| {
            for chunk in segment_refs.chunks_mut(chunk_size) {
                scope.spawn(|| {
                    for segment in chunk {
                        Self::prepare_and_run_segment(segment, satisfactions);
                    }
                });
            }
        });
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

                if let Some(segment) = self.segments.get_mut(to_segment.0) {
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
            if let Some(segment) = self.segments.get_mut(from_segment.0)
                && let Some(stack) = segment.take_cross_segment_output(from_node, from_output_idx)
                && let Some(edge) = self.dependency_graph.edge_mut(edge_id)
            {
                edge.push_items(stack);
            }
        }
    }

    // -------------------------------------------------------------------------
    // Parallel Power Generation
    // -------------------------------------------------------------------------

    /// Generates power for all networks, optionally in parallel.
    ///
    /// When the thread pool is enabled and there are 2+ networks,
    /// uses `std::thread::scope` to parallelize generation across networks.
    fn generate_power_networks(&mut self) {
        if self.power_networks.is_empty() {
            return;
        }

        if self.is_parallel() && self.power_networks.len() >= 2 {
            self.generate_power_networks_parallel();
        } else {
            for network in &mut self.power_networks {
                network.generate(1);
            }
        }
    }

    /// Parallel power generation using `std::thread::scope`.
    ///
    /// Each network is assigned to a thread; threads are automatically joined
    /// when the scope exits. Networks are chunked to respect thread count limits.
    fn generate_power_networks_parallel(&mut self) {
        let thread_count = self.thread_count();
        let networks = &mut self.power_networks;

        std::thread::scope(|s| {
            if networks.len() <= thread_count {
                // One thread per network
                for network in networks.iter_mut() {
                    s.spawn(move || {
                        network.generate(1);
                    });
                }
            } else {
                // Chunk networks across available threads
                let chunk_size = networks.len().div_ceil(thread_count);
                for chunk in networks.chunks_mut(chunk_size) {
                    s.spawn(move || {
                        for network in chunk {
                            network.generate(1);
                        }
                    });
                }
            }
        });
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
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection, RouterArrays};
    use crate::power::{ConstantGeneratorConfig, PowerNetwork};
    use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
    use crate::utils::test::{factories_only_segment, powered_source_factory, source_factory};
    use factory_types::ItemBatch;

    #[test]
    fn world_runs_segment_without_power() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        source_factory(&mut factory_arrays, 1, 2, 1);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment);
        world.run();

        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            2
        );
    }

    #[test]
    fn world_runs_segment_with_power() {
        let mut world = World::new();

        // Create power network with enough power
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 200, // 200 J per tick
        });
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

        let segment = factories_only_segment(factory_arrays);

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - should generate power, calculate satisfaction, then run factory
        world.run();

        // Factory should have produced output (satisfaction = 100%)
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            2
        );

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
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            0
        );
    }

    #[test]
    fn factory_wakes_when_power_becomes_available() {
        let mut world = World::new();

        // Create power network with NO generators initially
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                network_id: power_network_id,
            },
        );

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - no power, factory should stall (satisfaction = 0)
        world.run();

        // Factory should NOT have produced (no power)
        let fid = FactoryId(0);
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(fid)[0]
                .buffered_item_count(),
            0
        );

        // Factory should be sleeping (not awake, waiting for power)
        assert!(
            !world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .sleep_state(fid)
                .is_awake,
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
            .power_network_mut(power_network_id)
            .unwrap()
            .add_constant_generator(ConstantGeneratorConfig {
                output_per_tick: 200,
            });

        // Run another tick - power should be available, factory should wake and produce
        // (satisfaction transitions from 0 to 100%, triggering broadcast wake)
        world.run();

        // Factory should have produced output (power arrived, factory woke)
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(fid)[0]
                .buffered_item_count(),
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
        power_network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 1000,
        });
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
            vec![],
        );
        let segment_id = world.add_segment(segment);

        // Create supplier station at origin with items (using segment-local API)
        let supplier_config = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let supplier_global_id = world.segments[segment_id.0].add_station(
            supplier_config,
            Coordinates::new(0.0, 0.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Add items to supplier
        world.segments[segment_id.0].station_arrays_mut().add_items(
            supplier_global_id.local_id,
            StationSlotId(0),
            50,
        );

        // Create demander station at (30, 40) - distance 50
        // Set max_trip_distance to 100 (covers round-trip of 100) so energy budget = 200
        let demander_config = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000)
            .with_max_trip_distance(100.0);
        let demander_global_id = world.segments[segment_id.0].add_station(
            demander_config,
            Coordinates::new(30.0, 40.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Initial state: demander has no items
        assert_eq!(
            world.segments[segment_id.0]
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
        power_network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 1000,
        });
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
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0);

        let segment_1 = Segment::with_id(
            SegmentId(1),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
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
        let supplier_global_id = segments[segment_0_id.0].add_station(
            supplier_config,
            Coordinates::new(10.0, 20.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Add some items to the supplier slot
        segments[segment_0_id.0].station_arrays_mut().add_items(
            supplier_global_id.local_id,
            factory_types::StationSlotId(0),
            50,
        );

        // Verify initial state: segment 1's cache should be empty
        assert!(
            segments[segment_1_id.0]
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
        let cache = world.segments[segment_1_id.0]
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
        use factory_types::{NodeId, StorageId};

        let mut world = World::new();

        // Segment 0: Factory that produces item type 1
        let mut factory_arrays_0 = FactoryArrays::new();
        factory_arrays_0.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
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
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1);

        // Connect factory output (segment 0) to storage input (segment 1)
        let _edge_id = world.connect_segments(
            segment_0_id,
            NodeId::Factory(FactoryId(0)),
            0, // output index 0
            segment_1_id,
            NodeId::Storage(StorageId(0)),
            0, // input index 0
        );

        // Verify wave computation: segment 1 depends on segment 0
        assert_eq!(world.wave_count(), 2, "Should have 2 waves");

        // Run first tick: factory produces 5 items, 1 is delivered same-tick to storage
        world.run();

        // Factory output should have 4 items buffered (5 produced, 1 transferred)
        assert_eq!(
            world
                .segment(segment_0_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            4,
            "Factory output should have 4 items (5 produced, 1 transferred)"
        );

        // Storage should have 1 item (same-tick delivery)
        assert_eq!(
            world.segment(segment_1_id).unwrap().storages()[0].total_item_count(),
            1,
            "Storage should have received 1 item same-tick"
        );

        // Run more ticks to transfer remaining items
        for _ in 0..4 {
            world.run();
        }

        // After 5 ticks total: factory produces 5 items per tick = 25 items produced
        // Each tick transfers 1 item = 5 items transferred
        assert_eq!(
            world.segment(segment_1_id).unwrap().storages()[0].total_item_count(),
            5,
            "Storage should have received 5 items after 5 ticks"
        );
    }

    #[test]
    fn independent_segments_run_in_same_wave() {
        let mut world = World::new();

        // Create two independent segments with factories
        let mut factory_arrays_0 = FactoryArrays::new();
        factory_arrays_0.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let mut factory_arrays_1 = FactoryArrays::new();
        factory_arrays_1.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 2,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let segment_0 = Segment::new(
            vec![],
            factory_arrays_0,
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let segment_1 = Segment::new(
            vec![],
            factory_arrays_1,
            RouterArrays::new(),
            vec![],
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
}
