use crate::logistics::{Belt, BeltEndpoints, Router, Storage};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryId};
use crate::scheduling::{ComponentId, SleepState, WakeEvent, WakeQueue};
use crate::types::{Energy, Runnable, Ticks};
use std::collections::{HashMap, HashSet};

/// Identifiers used by a segment to address its internal components.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BeltId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StorageId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouterId(pub usize);

/// Configuration for a router that operates directly on belts.
/// Stores belt indices and round-robin state. During execution, a temporary
/// `Router` is constructed with borrowed belt references.
#[derive(Debug, Clone)]
pub struct RouterConfig {
    /// Belt indices for priority inputs (processed first, in order).
    pub priority_input_belts: Vec<BeltId>,
    /// Belt indices for round-robin inputs.
    pub rr_input_belts: Vec<BeltId>,
    /// Belt indices for priority outputs (filled first, in order).
    pub priority_output_belts: Vec<BeltId>,
    /// Belt indices for round-robin outputs.
    pub rr_output_belts: Vec<BeltId>,
    /// Current round-robin index for inputs (persistent across ticks).
    input_rr_index: usize,
    /// Current round-robin index for outputs (persistent across ticks).
    output_rr_index: usize,
    /// Lazy evaluation state.
    sleep_state: SleepState,
}

impl RouterConfig {
    pub fn new(
        priority_input_belts: Vec<BeltId>,
        rr_input_belts: Vec<BeltId>,
        priority_output_belts: Vec<BeltId>,
        rr_output_belts: Vec<BeltId>,
    ) -> Self {
        Self {
            priority_input_belts,
            rr_input_belts,
            priority_output_belts,
            rr_output_belts,
            input_rr_index: 0,
            output_rr_index: 0,
            sleep_state: SleepState::new(),
        }
    }

    /// Creates a router config with specified round-robin indices. Used for deserialization.
    pub fn with_rr_indices(
        priority_input_belts: Vec<BeltId>,
        rr_input_belts: Vec<BeltId>,
        priority_output_belts: Vec<BeltId>,
        rr_output_belts: Vec<BeltId>,
        input_rr_index: usize,
        output_rr_index: usize,
    ) -> Self {
        Self {
            priority_input_belts,
            rr_input_belts,
            priority_output_belts,
            rr_output_belts,
            input_rr_index,
            output_rr_index,
            sleep_state: SleepState::new(),
        }
    }

    /// Returns the current round-robin indices (input, output).
    pub fn rr_indices(&self) -> (usize, usize) {
        (self.input_rr_index, self.output_rr_index)
    }

    /// Returns the sleep state for this router.
    pub fn sleep_state(&self) -> &SleepState {
        &self.sleep_state
    }

    /// Returns mutable access to the sleep state.
    pub fn sleep_state_mut(&mut self) -> &mut SleepState {
        &mut self.sleep_state
    }

    /// Sets the sleep state. Used for deserialization.
    pub fn set_sleep_state(&mut self, state: SleepState) {
        self.sleep_state = state;
    }

    /// Returns true if any input belt has an item at its front.
    pub fn any_input_has_front_item(&self, belts: &[Belt]) -> bool {
        let check_belt = |id: &BeltId| -> bool {
            belts
                .get(id.0)
                .is_some_and(|b| b.peek_front_stack().is_some())
        };

        self.priority_input_belts.iter().any(check_belt)
            || self.rr_input_belts.iter().any(check_belt)
    }

    /// Returns true if any output belt has space at its back.
    pub fn any_output_has_back_space(&self, belts: &[Belt]) -> bool {
        use crate::types::ITEM_SIZE;

        let check_belt = |id: &BeltId| -> bool {
            belts
                .get(id.0)
                .is_some_and(|b| b.empty_space_back() >= ITEM_SIZE)
        };

        self.priority_output_belts.iter().any(check_belt)
            || self.rr_output_belts.iter().any(check_belt)
    }
}

/// Identifier for a power consumer within a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentConsumerId(pub usize);

/// Segment-local energy storage for power consumers.
/// Data layout is SIMD-friendly with parallel arrays.
#[derive(Default)]
pub struct SegmentPowerBuffers {
    /// Current energy in each consumer's buffer (Joules).
    energy_buffers: Vec<Energy>,
    /// Maximum capacity per consumer.
    energy_capacities: Vec<Energy>,
    /// Energy consumed per tick when running.
    energy_per_tick: Vec<Energy>,
    /// Which power network each consumer belongs to (None = no power).
    network_ids: Vec<Option<PowerNetworkId>>,
    /// Mapping from consumer ID to factory ID (for wake events).
    consumer_to_factory: Vec<FactoryId>,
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
            consumer_to_factory: Vec::new(),
            waiting_for_power: Vec::new(),
        }
    }

    /// Registers a consumer and returns its segment-local ID.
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
        self.consumer_to_factory.push(factory_id);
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

    /// Returns the factory ID for a consumer.
    pub fn factory_for_consumer(&self, id: SegmentConsumerId) -> Option<FactoryId> {
        self.consumer_to_factory.get(id.0).copied()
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
    /// Returns factory IDs that were waiting for power and now have enough to run.
    pub fn fill_from_network(
        &mut self,
        network_id: PowerNetworkId,
        available_energy: Energy,
        total_demand: Energy,
    ) -> Vec<FactoryId> {
        let mut woken_factories = Vec::new();

        if total_demand == 0 || available_energy == 0 {
            return woken_factories;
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
                let can_consume_now = self.energy_buffers[i] >= self.energy_per_tick[i];
                if was_waiting && !could_consume_before && can_consume_now {
                    woken_factories.push(self.consumer_to_factory[i]);
                }
            }
        }

        woken_factories
    }

    /// Returns the current buffer level for a consumer.
    pub fn buffer_level(&self, id: SegmentConsumerId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }
}

/// Nodes that can participate in a segment execution graph.
/// Note: Routers are not nodes - they operate directly on belts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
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

/// Tracks sinks (boundary nodes) that terminate this segment DAG.
#[derive(Debug, Default, Clone)]
pub struct SegmentSinks {
    pub sinks: Vec<NodeId>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    belts: Vec<Belt>,
    /// Storages in this segment.
    storages: Vec<Storage>,
    /// Router configurations - routers operate directly on belts, not via edges.
    router_configs: Vec<RouterConfig>,
    edges: Vec<Edge>,
    incoming_edges_by_node: HashMap<NodeId, Vec<usize>>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    sinks: SegmentSinks,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
    /// SoA factory execution state (parallel arrays for hot-path performance).
    factory_arrays: FactoryArrays,
    /// Current simulation tick (for lazy evaluation scheduling).
    current_tick: Ticks,
    /// Wake event queue for lazy evaluation.
    wake_queue: WakeQueue,
}

impl Segment {
    /// Creates a new segment.
    ///
    /// Factories must be created with their FactoryArrays before calling this.
    /// The factory_arrays parameter should contain the execution state for all factories.
    pub fn new(
        belts: Vec<Belt>,
        mut factory_arrays: FactoryArrays,
        router_configs: Vec<RouterConfig>,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
        sinks: SegmentSinks,
    ) -> Self {
        let mut incoming_edges_by_node: HashMap<NodeId, Vec<usize>> = HashMap::new();
        let mut belt_to_edge: HashMap<BeltId, usize> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            incoming_edges_by_node
                .entry(edge.to.node)
                .or_default()
                .push(idx);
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

        Self {
            belts,
            storages,
            router_configs,
            edges,
            incoming_edges_by_node,
            belt_to_edge,
            sinks,
            power_buffers,
            factory_arrays,
            current_tick: 0,
            wake_queue: WakeQueue::new(),
        }
    }

    /// Returns the number of factories in this segment.
    pub fn factory_count(&self) -> usize {
        self.factory_arrays.len()
    }

    /// Returns a reference to the router configs in this segment.
    pub fn router_configs(&self) -> &[RouterConfig] {
        &self.router_configs
    }

    #[cfg(test)]
    fn storages_mut(&mut self) -> &mut [Storage] {
        &mut self.storages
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

    /// Runs this segment for a single tick using lazy evaluation.
    ///
    /// Execution order:
    /// 1. Advance global tick counter
    /// 2. Process deferred wake events for this tick
    /// 3. Process pending wake events → mark components awake
    /// 4. Auto-wake components whose wake_at_tick == current_tick
    /// 5. Run routers (only awake ones)
    /// 6. Run node graph (belts and factories, respecting sleep state)
    pub fn run(&mut self) {
        // 1. Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);

        // 2. Process deferred wake events for this tick
        self.wake_queue.process_deferred(self.current_tick);

        // 3. Process pending wake events → mark components awake
        let pending_events = self.wake_queue.drain_pending();
        for event in pending_events {
            self.handle_wake_event(event);
        }

        // 4. Auto-wake components whose wake_at_tick <= current_tick
        self.wake_timed_components();

        // 5. Run all routers (with lazy check)
        self.run_routers();

        // 6. Run node graph
        let mut visited = HashSet::new();
        for sink in self.sinks.sinks.clone() {
            self.run_node(sink, &mut visited);
        }
    }

    /// Runs all routers, constructing temporary Router instances with borrowed belt refs.
    /// Only runs routers that are awake and have work to do.
    fn run_routers(&mut self) {
        for config in &mut self.router_configs {
            // Quick sleep check - only run if awake
            if !config.sleep_state.is_awake {
                continue;
            }

            // Clear awake flag before running
            config.sleep_state.clear_awake();

            // Check if there's any work to do
            if !config.any_input_has_front_item(&self.belts)
                || !config.any_output_has_back_space(&self.belts)
            {
                continue;
            }

            run_router_with_belts(config, &mut self.belts);
        }
    }

    fn run_node(&mut self, node: NodeId, visited: &mut HashSet<NodeId>) {
        if visited.contains(&node) {
            return;
        }
        visited.insert(node);

        let edge_indices = self
            .incoming_edges_by_node
            .get(&node)
            .cloned()
            .unwrap_or_default();

        let current_tick = self.current_tick;

        for edge_idx in edge_indices {
            let edge = self.edges[edge_idx].clone();
            self.run_node(edge.from.node, visited);

            // Run the belt with lazy execution
            let belt_id = edge.belt;
            let endpoints = endpoints_for_edge(&edge, &mut self.factory_arrays, &mut self.storages);
            if let Some(belt) = self.belts.get_mut(belt_id.0) {
                belt.run_lazy(1, endpoints, current_tick, &mut self.wake_queue, belt_id);
            }
        }

        match node {
            NodeId::Factory(factory_id) => {
                self.run_factory_lazy(factory_id);
            }
            NodeId::Storage(_) => {}
        }
    }

    /// Runs a factory with lazy execution, respecting power requirements and sleep state.
    fn run_factory_lazy(&mut self, factory_id: FactoryId) {
        let current_tick = self.current_tick;

        // Get consumer ID from factory arrays
        let consumer_id = self.factory_arrays.power_consumer_id(factory_id);

        // Note: We don't skip factories based on sleep state here because items might
        // have been delivered to their input buffers during this same tick by upstream
        // belts. Wake events are only processed at the start of the NEXT tick, so we
        // can't rely on them for same-tick coordination. Instead, the factory's
        // run_lazy method will check if it has work to do internally.

        // Check power requirement
        if let Some(cid) = consumer_id
            && !self.power_buffers.consume(cid)
        {
            // No power - mark factory as waiting for power and sleep
            self.power_buffers.mark_waiting_for_power(cid);

            // Clear the factory's wake state so it sleeps until power arrives
            self.factory_arrays.clear_awake(factory_id);
            self.factory_arrays.clear_scheduled_wake(factory_id);
            return;
        }

        // Collect wake targets from edges
        let (upstream_targets, downstream_targets) = self.collect_factory_wake_targets(factory_id);

        // Run the factory with lazy execution using FactoryArrays directly
        self.factory_arrays.run_lazy(
            factory_id,
            current_tick,
            &mut self.wake_queue,
            &upstream_targets,
            &downstream_targets,
        );
    }

    /// Collects wake targets for a factory based on its connected edges.
    fn collect_factory_wake_targets(
        &self,
        factory_id: FactoryId,
    ) -> (Vec<ComponentId>, Vec<ComponentId>) {
        let node = NodeId::Factory(factory_id);
        let mut upstream_targets = Vec::new();
        let mut downstream_targets = Vec::new();

        for edge in &self.edges {
            // If this factory is the "to" node (downstream consumer), the belt is upstream
            if edge.to.node == node {
                upstream_targets.push(ComponentId::Belt(edge.belt));
            }
            // If this factory is the "from" node (upstream producer), the belt is downstream
            if edge.from.node == node {
                downstream_targets.push(ComponentId::Belt(edge.belt));
            }
        }

        (upstream_targets, downstream_targets)
    }

    /// Returns the nodes designated as sinks for this segment.
    pub fn sink_nodes(&self) -> Vec<NodeId> {
        self.sinks.sinks.clone()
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

    /// Handles a wake event by marking the target component as awake.
    fn handle_wake_event(&mut self, event: WakeEvent) {
        match event {
            WakeEvent::ItemsArrived { target } | WakeEvent::SpaceAvailable { target } => {
                self.wake_component(target);
            }
            WakeEvent::ItemAtFront { belt } => {
                // O(1) lookup via belt_to_edge index
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_front_item;
                    self.wake_component(target);
                }
            }
            WakeEvent::SpaceAtBack { belt } => {
                // O(1) lookup via belt_to_edge index
                if let Some(&edge_idx) = self.belt_to_edge.get(&belt) {
                    let target = self.edges[edge_idx].wake_on_back_space;
                    self.wake_component(target);
                }
            }
            WakeEvent::PowerAvailable { factory } => {
                // Wake the factory that now has power
                self.wake_component(ComponentId::Factory(factory));
            }
        }
    }

    /// Wakes a specific component by its ID.
    fn wake_component(&mut self, component: ComponentId) {
        match component {
            ComponentId::Factory(id) => {
                // Factory sleep state is in FactoryArrays
                self.factory_arrays.wake(id);
            }
            ComponentId::Belt(id) => {
                if let Some(belt) = self.belts.get_mut(id.0) {
                    belt.sleep_state_mut().wake();
                }
            }
            ComponentId::Router(id) => {
                if let Some(router) = self.router_configs.get_mut(id.0) {
                    router.sleep_state_mut().wake();
                }
            }
            ComponentId::Storage(_) => {
                // Storages don't have sleep state (passive containers)
            }
        }
    }

    /// Wakes components that have scheduled wake times matching the current tick.
    /// Timed wakes are one-shot: the wake_at_tick is cleared after firing.
    fn wake_timed_components(&mut self) {
        let current = self.current_tick;

        // Wake factories using SoA arrays for cache-efficient scanning
        // This touches only wake_at_tick and is_awake arrays (~4 bytes/factory)
        // instead of loading full Factory structs (~120+ bytes each)
        self.factory_arrays.wake_timed(current);

        // Wake belts
        for belt in &mut self.belts {
            if belt
                .sleep_state()
                .wake_at_tick
                .is_some_and(|t| t <= current)
            {
                let state = belt.sleep_state_mut();
                state.wake();
                state.clear_scheduled_wake(); // One-shot: clear after firing
            }
        }

        // Routers don't have timed wakes (they only wake on events)
    }
}

/// Runs a router by borrowing belt references from the belts vec.
/// Updates the round-robin indices in the config after execution.
fn run_router_with_belts(config: &mut RouterConfig, belts: &mut [Belt]) {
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

    for &BeltId(idx) in &config.priority_input_belts {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityInput));
        }
    }
    for &BeltId(idx) in &config.rr_input_belts {
        if idx < belts_len {
            indexed.push((idx, Category::RrInput));
        }
    }
    for &BeltId(idx) in &config.priority_output_belts {
        if idx < belts_len {
            indexed.push((idx, Category::PriorityOutput));
        }
    }
    for &BeltId(idx) in &config.rr_output_belts {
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

    // Create and run the router
    let mut router = Router::new_with_indices(
        priority_inputs,
        rr_inputs,
        priority_outputs,
        rr_outputs,
        config.input_rr_index,
        config.output_rr_index,
    );
    router.run();

    // Update the round-robin indices in the config
    let (input_idx, output_idx) = router.rr_indices();
    config.input_rr_index = input_idx;
    config.output_rr_index = output_idx;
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
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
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
            vec![],
            vec![storage],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Storage(StorageId(0))],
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

        assert_eq!(segment.storages_mut()[0].total_item_count(), 1);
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
            vec![],
            vec![],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(6))],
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
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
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
        segment.run();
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
            vec![],
            vec![storage],
            edges,
            SegmentSinks {
                sinks: vec![NodeId::Storage(StorageId(0))],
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
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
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
        // wake_at_tick should be cleared (one-shot)
        assert_eq!(
            segment.factory_arrays().sleep_state(fid).wake_at_tick,
            None,
            "wake_at_tick should be cleared after firing (one-shot)"
        );
        // is_awake should also be false after processing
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
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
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
