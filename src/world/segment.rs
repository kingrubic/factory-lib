use crate::logistics::{Belt, BeltEndpoints, BeltId, Router, RouterArrays, RouterId, Storage};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryId};
use crate::scheduling::{ComponentId, ExecutionStep, WakeEvent, WakeQueue};
use crate::types::{Energy, Runnable, Ticks};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Identifier for storage within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StorageId(pub usize);

/// Identifier for a power consumer within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentConsumerId(pub usize);

/// Type of power consumer (for wake event routing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerConsumerType {
    /// Factory with fixed per-tick consumption.
    Factory(FactoryId),
    /// Station with variable consumption (per-trip energy).
    Station(crate::types::StationId),
}

/// Segment-local energy storage for power consumers.
/// Data layout is SIMD-friendly with parallel arrays.
#[derive(Default)]
pub struct SegmentPowerBuffers {
    /// Current energy in each consumer's buffer (Joules).
    energy_buffers: Vec<Energy>,
    /// Maximum capacity per consumer.
    energy_capacities: Vec<Energy>,
    /// Energy consumed per tick when running (0 for variable consumers like stations).
    energy_per_tick: Vec<Energy>,
    /// Which power network each consumer belongs to (None = no power).
    network_ids: Vec<Option<PowerNetworkId>>,
    /// Consumer type (factory or station) for wake event routing.
    consumer_types: Vec<PowerConsumerType>,
    /// Tracks which consumers are waiting for power (couldn't consume last tick).
    waiting_for_power: Vec<bool>,
}

impl SegmentPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            energy_per_tick: Vec::new(),
            network_ids: Vec::new(),
            consumer_types: Vec::new(),
            waiting_for_power: Vec::new(),
        }
    }

    /// Registers a factory as a power consumer and returns its segment-local ID.
    pub fn add_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        energy_per_tick: Energy,
        factory_id: FactoryId,
    ) -> SegmentConsumerId {
        let id = SegmentConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.energy_per_tick.push(energy_per_tick);
        self.network_ids.push(network_id);
        self.consumer_types
            .push(PowerConsumerType::Factory(factory_id));
        self.waiting_for_power.push(false);
        id
    }

    /// Registers a station as a power consumer with variable consumption.
    /// Stations don't have per-tick consumption; they consume energy per trip.
    pub fn add_station_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        station_id: crate::types::StationId,
    ) -> SegmentConsumerId {
        let id = SegmentConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.energy_per_tick.push(0); // Variable consumption, not per-tick
        self.network_ids.push(network_id);
        self.consumer_types
            .push(PowerConsumerType::Station(station_id));
        self.waiting_for_power.push(false);
        id
    }

    /// Check if consumer has enough energy for a single tick.
    pub fn can_consume(&self, id: SegmentConsumerId) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        let required = self.energy_per_tick[idx];
        self.energy_buffers[idx] >= required
    }

    /// Consume energy from a consumer's buffer for a single tick. Returns true if powered.
    pub fn consume(&mut self, id: SegmentConsumerId) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }

        let per_tick = self.energy_per_tick[idx];
        if per_tick == 0 {
            return true; // No power requirement
        }

        let available = self.energy_buffers[idx];

        if available >= per_tick {
            self.energy_buffers[idx] -= per_tick;
            // Consumer is no longer waiting for power
            self.waiting_for_power[idx] = false;
            true
        } else {
            // Not enough energy - stall completely
            false
        }
    }

    /// Marks a consumer as waiting for power (will be woken when power arrives).
    pub fn mark_waiting_for_power(&mut self, id: SegmentConsumerId) {
        if let Some(waiting) = self.waiting_for_power.get_mut(id.0) {
            *waiting = true;
        }
    }

    /// Returns true if a consumer is waiting for power.
    pub fn is_waiting_for_power(&self, id: SegmentConsumerId) -> bool {
        self.waiting_for_power.get(id.0).copied().unwrap_or(false)
    }

    /// Returns the factory ID for a consumer (if it's a factory).
    pub fn factory_for_consumer(&self, id: SegmentConsumerId) -> Option<FactoryId> {
        match self.consumer_types.get(id.0)? {
            PowerConsumerType::Factory(fid) => Some(*fid),
            PowerConsumerType::Station(_) => None,
        }
    }

    /// Returns the consumer type for a consumer.
    pub fn consumer_type(&self, id: SegmentConsumerId) -> Option<PowerConsumerType> {
        self.consumer_types.get(id.0).copied()
    }

    /// Consume a variable amount of energy from a consumer's buffer.
    /// Used for station trip costs. Returns true if successful.
    pub fn consume_amount(&mut self, id: SegmentConsumerId, amount: Energy) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        if self.energy_buffers[idx] >= amount {
            self.energy_buffers[idx] -= amount;
            self.waiting_for_power[idx] = false;
            true
        } else {
            false
        }
    }

    /// Add energy to a consumer's buffer (for direct charging).
    pub fn add_energy(&mut self, id: SegmentConsumerId, amount: Energy) {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return;
        }
        let capacity = self.energy_capacities[idx];
        self.energy_buffers[idx] = (self.energy_buffers[idx] + amount).min(capacity);
    }

    /// Calculate total demand for a specific network.
    pub fn demand_for_network(&self, network_id: PowerNetworkId) -> Energy {
        let mut total = 0;
        for i in 0..self.network_ids.len() {
            if self.network_ids[i] == Some(network_id) {
                let space = self.energy_capacities[i].saturating_sub(self.energy_buffers[i]);
                total += space;
            }
        }
        total
    }

    /// Fill buffers for a specific network with proportional share.
    /// Returns consumers that were waiting for power and now have enough to run.
    pub fn fill_from_network(
        &mut self,
        network_id: PowerNetworkId,
        available_energy: Energy,
        total_demand: Energy,
    ) -> Vec<PowerConsumerType> {
        let mut woken_consumers = Vec::new();

        if total_demand == 0 || available_energy == 0 {
            return woken_consumers;
        }

        for i in 0..self.network_ids.len() {
            if self.network_ids[i] == Some(network_id) {
                let was_waiting = self.waiting_for_power[i];
                let could_consume_before = self.energy_buffers[i] >= self.energy_per_tick[i];

                let space = self.energy_capacities[i].saturating_sub(self.energy_buffers[i]);
                if space == 0 {
                    continue;
                }

                if available_energy >= total_demand {
                    // Enough power: fill completely
                    self.energy_buffers[i] += space;
                } else {
                    // Not enough: distribute proportionally
                    let share = (available_energy * space) / total_demand;
                    self.energy_buffers[i] += share;
                }

                // Check if this consumer was waiting and now has enough power
                // For factories: check per_tick consumption
                // For stations: any energy means they can potentially run
                let can_consume_now = if self.energy_per_tick[i] > 0 {
                    self.energy_buffers[i] >= self.energy_per_tick[i]
                } else {
                    self.energy_buffers[i] > 0
                };
                if was_waiting && !could_consume_before && can_consume_now {
                    woken_consumers.push(self.consumer_types[i]);
                }
            }
        }

        woken_consumers
    }

    /// Returns the current buffer level for a consumer.
    pub fn buffer_level(&self, id: SegmentConsumerId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }
}

/// SoA storage for belt sleep/wake state.
/// Indexed by BeltId.0 (dense indices within segment).
#[derive(Debug, Default)]
pub struct BeltSleepArrays {
    // === HOT PATH ===
    /// SleepState.is_awake - checked every tick
    is_awake: Vec<bool>,
    /// SleepState.wake_at_tick - checked during wake_timed_components
    wake_at_tick: Vec<Option<Ticks>>,

    // === WARM PATH ===
    /// SleepState.last_computed_tick - for lazy observation
    last_computed_tick: Vec<Ticks>,
}

impl BeltSleepArrays {
    /// Creates a new empty belt sleep arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of belts tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no belts.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a belt's sleep state (starts awake).
    pub fn add(&mut self) {
        self.is_awake.push(true);
        self.wake_at_tick.push(None);
        self.last_computed_tick.push(0);
    }

    /// Adds a belt with initial state (for deserialization).
    pub fn add_with_state(
        &mut self,
        is_awake: bool,
        wake_at_tick: Option<Ticks>,
        last_computed_tick: Ticks,
    ) {
        self.is_awake.push(is_awake);
        self.wake_at_tick.push(wake_at_tick);
        self.last_computed_tick.push(last_computed_tick);
    }

    /// Returns whether a belt is awake.
    #[inline]
    pub fn is_awake(&self, id: BeltId) -> bool {
        self.is_awake.get(id.0).copied().unwrap_or(false)
    }

    /// Sets whether a belt is awake.
    #[inline]
    pub fn set_awake(&mut self, id: BeltId, awake: bool) {
        if let Some(slot) = self.is_awake.get_mut(id.0) {
            *slot = awake;
        }
    }

    /// Wakes a belt.
    #[inline]
    pub fn wake(&mut self, id: BeltId) {
        self.set_awake(id, true);
    }

    /// Clears the awake flag for a belt.
    #[inline]
    pub fn clear_awake(&mut self, id: BeltId) {
        self.set_awake(id, false);
    }

    /// Returns the wake_at_tick for a belt.
    #[inline]
    pub fn wake_at_tick(&self, id: BeltId) -> Option<Ticks> {
        self.wake_at_tick.get(id.0).copied().flatten()
    }

    /// Schedules a timed wake for a belt.
    #[inline]
    pub fn schedule_wake(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = Some(tick);
        }
    }

    /// Clears a scheduled wake for a belt.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: BeltId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.0) {
            *slot = None;
        }
    }

    /// Returns the last computed tick for a belt.
    #[inline]
    pub fn last_computed_tick(&self, id: BeltId) -> Ticks {
        self.last_computed_tick.get(id.0).copied().unwrap_or(0)
    }

    /// Marks a belt as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.0) {
            *slot = tick;
        }
    }
}

/// Nodes that can participate in a segment execution graph.
/// Note: Routers are not nodes - they operate directly on belts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    /// Station slot for drone logistics (world-level, belt transfers handled by World).
    StationSlot(crate::types::StationId, crate::types::StationSlotId),
}

/// A sink can be either a node (factory/storage) or an edge (belt).
/// Edge sinks are useful for belts that lead to external systems or represent
/// terminal points where items leave the segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkId {
    /// A node sink (factory or storage).
    Node(NodeId),
    /// An edge sink (belt). The usize is the index into the edges vector.
    Edge(usize),
}

impl From<NodeId> for SinkId {
    fn from(node: NodeId) -> Self {
        SinkId::Node(node)
    }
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

/// Tracks sinks (boundary elements) that terminate this segment DAG.
/// Sinks can be either nodes (factories/storages) or edges (belts).
#[derive(Debug, Default, Clone)]
pub struct SegmentSinks {
    pub sinks: Vec<SinkId>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    belts: Vec<Belt>,
    /// Storages in this segment.
    storages: Vec<Storage>,
    /// SoA router execution state (parallel arrays for hot-path performance).
    router_arrays: RouterArrays,
    edges: Vec<Edge>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    sinks: SegmentSinks,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    factory_arrays: FactoryArrays,
    /// SoA belt sleep/wake state (parallel arrays for hot-path performance).
    belt_sleep_arrays: BeltSleepArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    current_tick: Ticks,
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
}

impl Segment {
    /// Creates a new segment.
    ///
    /// Factories and routers must be created with their respective arrays before calling this.
    /// The factory_arrays and router_arrays parameters should contain the execution state.
    pub fn new(
        belts: Vec<Belt>,
        mut factory_arrays: FactoryArrays,
        router_arrays: RouterArrays,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
        sinks: SegmentSinks,
    ) -> Self {
        let mut belt_to_edge: HashMap<BeltId, usize> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            belt_to_edge.insert(edge.belt, idx);
        }

        // Auto-register powered factories with segment-local power buffers
        let mut power_buffers = SegmentPowerBuffers::new();

        for i in 0..factory_arrays.len() {
            let id = FactoryId(i);
            // Get power config from arrays
            if let Some(config) = factory_arrays.config(id)
                && config.energy_per_tick > 0
            {
                let consumer_id = power_buffers.add_consumer(
                    config.network_id,
                    config.energy_buffer_capacity,
                    config.energy_per_tick,
                    id,
                );
                factory_arrays.set_power_consumer(id, consumer_id);
            }
        }

        // Initialize belt sleep arrays from belt sleep states
        let mut belt_sleep_arrays = BeltSleepArrays::new();
        for belt in &belts {
            let ss = belt.sleep_state();
            belt_sleep_arrays.add_with_state(ss.is_awake, ss.wake_at_tick, ss.last_computed_tick);
        }

        let mut segment = Self {
            belts,
            storages,
            router_arrays,
            edges,
            belt_to_edge,
            sinks,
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
        };

        // Build the initial execution order
        segment.recompute_execution_order();

        segment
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
                // Check power requirement
                let consumer_id = self.factory_arrays.power_consumer_id(factory_id);
                if let Some(cid) = consumer_id
                    && !self.power_buffers.consume(cid)
                {
                    self.power_buffers.mark_waiting_for_power(cid);
                    self.factory_arrays.clear_awake(factory_id);
                    self.factory_arrays.clear_scheduled_wake(factory_id);
                    return;
                }

                // Collect wake targets from edges
                let (upstream_targets, downstream_belt_ids) =
                    self.collect_factory_wake_targets_with_belt_ids(factory_id);

                // Run the factory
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
            WakeEvent::PowerAvailable { factory } => {
                self.wake_component_with_flag(ComponentId::Factory(factory));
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
    fn wake_timed_components_to_bitmap(&mut self) {
        let current_tick = self.current_tick;

        // Wake factories based on lazy evaluation conditions
        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId(i);
            let sleep_state = self.factory_arrays.sleep_state(fid);

            let should_wake =
                sleep_state.is_awake || sleep_state.wake_at_tick.is_some_and(|t| t <= current_tick);

            if should_wake && let Some(idx) = self.node_order_index(NodeId::Factory(fid)) {
                self.wake_in_bitmap(idx);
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

    /// Returns the sinks (nodes or edges) designated as terminal points for this segment.
    pub fn sinks(&self) -> &[SinkId] {
        &self.sinks.sinks
    }

    /// Returns only the node sinks for this segment (for backward compatibility).
    pub fn sink_nodes(&self) -> Vec<NodeId> {
        self.sinks
            .sinks
            .iter()
            .filter_map(|s| match s {
                SinkId::Node(node) => Some(*node),
                SinkId::Edge(_) => None,
            })
            .collect()
    }

    /// Returns a reference to the segment's power buffers.
    pub fn power_buffers(&self) -> &SegmentPowerBuffers {
        &self.power_buffers
    }

    /// Returns a mutable reference to the segment's power buffers.
    pub fn power_buffers_mut(&mut self) -> &mut SegmentPowerBuffers {
        &mut self.power_buffers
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
        let (graph, step_to_vertex, vertex_to_step) = self.build_dependency_graph();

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

        // Suppress unused variable warnings for now
        let _ = step_to_vertex;
    }

    /// Builds the dependency graph over all components.
    /// Returns (adjacency list, step->vertex map, vertex->step map).
    fn build_dependency_graph(
        &self,
    ) -> (
        Vec<Vec<usize>>,
        HashMap<ExecutionStep, usize>,
        Vec<ExecutionStep>,
    ) {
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

        (graph, step_to_vertex, vertex_to_step)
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
                    input: output_conn.map(Into::into),
                    output: input_conn.map(Into::into),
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
                    .map(Into::into)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                storages.get_mut(to_id.0).map(Into::into)
            } else {
                None
            };
            BeltEndpoints { input, output }
        }
        // Storage -> Factory
        (NodeId::Storage(from_id), NodeId::Factory(to_id)) => {
            let input = if edge.from.kind == ConnectionKind::Output {
                storages.get_mut(from_id.0).map(Into::into)
            } else {
                None
            };
            let output = if edge.to.kind == ConnectionKind::Input {
                factory_arrays
                    .input_connection_mut(*to_id, edge.to.index)
                    .map(Into::into)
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
                        left.get_mut(from_idx).map(Into::into)
                    } else {
                        None
                    };
                    let output = if edge.to.kind == ConnectionKind::Input {
                        right.first_mut().map(Into::into)
                    } else {
                        None
                    };
                    BeltEndpoints { input, output }
                } else {
                    let (left, right) = storages.split_at_mut(from_idx);
                    let output = if edge.to.kind == ConnectionKind::Input {
                        left.get_mut(to_idx).map(Into::into)
                    } else {
                        None
                    };
                    let input = if edge.from.kind == ConnectionKind::Output {
                        right.first_mut().map(Into::into)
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

        let mut segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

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
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Storage(StorageId(0)))],
            },
        );

        let sinks = segment.sink_nodes();
        assert_eq!(sinks, vec![NodeId::Storage(StorageId(0))]);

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

        let mut segment = Segment::new(
            belts,
            factory_arrays,
            RouterArrays::new(),
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(6)))],
            },
        );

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

        let mut segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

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
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Storage(StorageId(0)))],
            },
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

        let mut segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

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
        use crate::scheduling::WakeEvent;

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

        let mut segment = Segment::new(
            vec![],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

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
}
