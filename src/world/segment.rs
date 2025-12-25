use crate::logistics::belt::{BeltInputEndpoint, BeltOutputEndpoint};
use crate::logistics::{Belt, BeltEndpoints, Router, Storage};
use crate::power::PowerNetworkId;
use crate::production::{Factory, Ticks};
use crate::scheduling::{ComponentId, SleepState, WakeEvent, WakeQueue};
use crate::types::{Energy, Runnable};
use std::collections::{HashMap, HashSet};

/// Identifiers used by a segment to address its internal components.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BeltId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactoryId(pub usize);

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
        use crate::types::ITEM_WIDTH;

        let check_belt = |id: &BeltId| -> bool {
            belts
                .get(id.0)
                .is_some_and(|b| b.empty_space_back() >= ITEM_WIDTH)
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

/// Index into the NodeArrays vec for each node type.
const NODE_TYPE_FACTORY: usize = 0;
const NODE_TYPE_STORAGE: usize = 1;

impl NodeId {
    fn type_index(&self) -> usize {
        match self {
            NodeId::Factory(_) => NODE_TYPE_FACTORY,
            NodeId::Storage(_) => NODE_TYPE_STORAGE,
        }
    }

    fn inner_index(&self) -> usize {
        match self {
            NodeId::Factory(id) => id.0,
            NodeId::Storage(id) => id.0,
        }
    }
}

/// Heterogeneous node storage that allows safe mutable access to two different node types.
enum NodeArray {
    Factories(Vec<Factory>),
    Storages(Vec<Storage>),
}

impl NodeArray {
    fn as_factories_mut(&mut self) -> Option<&mut [Factory]> {
        match self {
            NodeArray::Factories(v) => Some(v.as_mut_slice()),
            _ => None,
        }
    }

    #[cfg(test)]
    fn as_storages_mut(&mut self) -> Option<&mut [Storage]> {
        match self {
            NodeArray::Storages(v) => Some(v.as_mut_slice()),
            _ => None,
        }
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

/// Tracks sinks (boundary nodes) that terminate this segment DAG.
#[derive(Debug, Default, Clone)]
pub struct SegmentSinks {
    pub sinks: Vec<NodeId>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    belts: Vec<Belt>,
    /// Node arrays ordered by type index: [Factories, Storages]
    node_arrays: Vec<NodeArray>,
    /// Router configurations - routers operate directly on belts, not via edges.
    router_configs: Vec<RouterConfig>,
    edges: Vec<Edge>,
    incoming_edges_by_node: HashMap<NodeId, Vec<usize>>,
    /// Maps belt IDs to edge indices for O(1) wake event routing.
    belt_to_edge: HashMap<BeltId, usize>,
    sinks: SegmentSinks,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
    /// Current simulation tick (for lazy evaluation scheduling).
    current_tick: Ticks,
    /// Wake event queue for lazy evaluation.
    wake_queue: WakeQueue,
}

impl Segment {
    pub fn new(
        belts: Vec<Belt>,
        mut factories: Vec<Factory>,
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
        for (factory_idx, factory) in factories.iter_mut().enumerate() {
            if factory.energy_per_tick() > 0 {
                let consumer_id = power_buffers.add_consumer(
                    factory.network_id(),
                    factory.energy_buffer_capacity(),
                    factory.energy_per_tick(),
                    FactoryId(factory_idx),
                );
                factory.set_power_consumer(consumer_id);
            }
        }

        // Order must match NODE_TYPE_* constants
        let node_arrays = vec![
            NodeArray::Factories(factories),
            NodeArray::Storages(storages),
        ];

        Self {
            belts,
            node_arrays,
            router_configs,
            edges,
            incoming_edges_by_node,
            belt_to_edge,
            sinks,
            power_buffers,
            current_tick: 0,
            wake_queue: WakeQueue::new(),
        }
    }

    pub fn factories_mut(&mut self) -> &mut [Factory] {
        self.node_arrays[NODE_TYPE_FACTORY]
            .as_factories_mut()
            .unwrap()
    }

    /// Returns a reference to the factories in this segment.
    pub fn factories(&self) -> &[Factory] {
        match &self.node_arrays[NODE_TYPE_FACTORY] {
            NodeArray::Factories(v) => v.as_slice(),
            _ => unreachable!(),
        }
    }

    /// Returns a reference to the router configs in this segment.
    pub fn router_configs(&self) -> &[RouterConfig] {
        &self.router_configs
    }

    #[cfg(test)]
    fn storages_mut(&mut self) -> &mut [Storage] {
        self.node_arrays[NODE_TYPE_STORAGE]
            .as_storages_mut()
            .unwrap()
    }

    /// Returns a reference to the storages in this segment.
    pub fn storages(&self) -> &[Storage] {
        match &self.node_arrays[NODE_TYPE_STORAGE] {
            NodeArray::Storages(v) => v.as_slice(),
            _ => unreachable!(),
        }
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
            let endpoints = endpoints_for_edge(&edge, &mut self.node_arrays);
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

        // Get consumer ID first (using immutable borrow)
        let consumer_id = {
            let factories = self.factories();
            match factories.get(factory_id.0) {
                Some(f) => f.power_consumer_id(),
                None => return,
            }
        };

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
            if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                factory.sleep_state_mut().clear_awake();
                factory.sleep_state_mut().clear_scheduled_wake();
            }
            return;
        }

        // Collect wake targets from edges
        let (upstream_targets, downstream_targets) = self.collect_factory_wake_targets(factory_id);

        // Run the factory with lazy execution
        // We need to use raw pointer access to avoid borrow conflicts
        let factories_ptr = self.node_arrays[NODE_TYPE_FACTORY]
            .as_factories_mut()
            .unwrap()
            .as_mut_ptr();

        // SAFETY: We've verified the factory exists above, and we're not aliasing
        let factory = unsafe { &mut *factories_ptr.add(factory_id.0) };
        factory.run_lazy(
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
                if let Some(factory) = self.factories_mut().get_mut(id.0) {
                    factory.sleep_state_mut().wake();
                }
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

        // Wake factories
        for factory in self.factories_mut() {
            if factory
                .sleep_state()
                .wake_at_tick
                .is_some_and(|t| t <= current)
            {
                let state = factory.sleep_state_mut();
                state.wake();
                state.clear_scheduled_wake(); // One-shot: clear after firing
            }
        }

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
    // Create the router with borrowed belt references
    // We use unsafe here to work around the borrow checker since we know the indices are valid
    // and we're careful about aliasing (inputs and outputs should be disjoint sets)
    let mut priority_inputs: Vec<&mut Belt> = Vec::new();
    let mut rr_inputs: Vec<&mut Belt> = Vec::new();
    let mut priority_outputs: Vec<&mut Belt> = Vec::new();
    let mut rr_outputs: Vec<&mut Belt> = Vec::new();

    // We need to use raw pointers to work around Rust's borrow rules
    // This is safe as long as no belt is referenced more than once
    let belts_ptr = belts.as_mut_ptr();
    let belts_len = belts.len();

    for id in &config.priority_input_belts {
        if id.0 < belts_len {
            // SAFETY: We assume belt indices are unique across all input/output lists
            priority_inputs.push(unsafe { &mut *belts_ptr.add(id.0) });
        }
    }
    for id in &config.rr_input_belts {
        if id.0 < belts_len {
            rr_inputs.push(unsafe { &mut *belts_ptr.add(id.0) });
        }
    }
    for id in &config.priority_output_belts {
        if id.0 < belts_len {
            priority_outputs.push(unsafe { &mut *belts_ptr.add(id.0) });
        }
    }
    for id in &config.rr_output_belts {
        if id.0 < belts_len {
            rr_outputs.push(unsafe { &mut *belts_ptr.add(id.0) });
        }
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
fn endpoints_for_edge<'a>(edge: &Edge, node_arrays: &'a mut [NodeArray]) -> BeltEndpoints<'a> {
    let from_type = edge.from.node.type_index();
    let to_type = edge.to.node.type_index();
    let from_idx = edge.from.node.inner_index();
    let to_idx = edge.to.node.inner_index();

    if from_type == to_type {
        // Same type: use borrow_two_mut on the inner slice
        let array = &mut node_arrays[from_type];
        return match array {
            NodeArray::Factories(factories) => {
                let (from_f, to_f) = borrow_two_mut(factories, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_factory_output(from_f, &edge.from),
                    output: get_factory_input(to_f, &edge.to),
                }
            }
            NodeArray::Storages(storages) => {
                let (from_s, to_s) = borrow_two_mut(storages, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_storage_output(from_s, &edge.from),
                    output: get_storage_input(to_s, &edge.to),
                }
            }
        };
    }

    // Different types: split node_arrays to get independent mutable access
    let (first_type, second_type) = if from_type < to_type {
        (from_type, to_type)
    } else {
        (to_type, from_type)
    };

    let (left, right) = node_arrays.split_at_mut(first_type + 1);
    let first_array = &mut left[first_type];
    let second_array = &mut right[second_type - first_type - 1];

    let (from_array, to_array) = if from_type < to_type {
        (first_array, second_array)
    } else {
        (second_array, first_array)
    };

    let input = get_input_endpoint(from_array, from_idx, &edge.from);
    let output = get_output_endpoint(to_array, to_idx, &edge.to);

    BeltEndpoints { input, output }
}

fn get_input_endpoint<'a>(
    array: &'a mut NodeArray,
    idx: usize,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    match array {
        NodeArray::Factories(f) => f.get_mut(idx).and_then(|f| get_factory_output(f, handle)),
        NodeArray::Storages(s) => s.get_mut(idx).and_then(|s| get_storage_output(s, handle)),
    }
}

fn get_output_endpoint<'a>(
    array: &'a mut NodeArray,
    idx: usize,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    match array {
        NodeArray::Factories(f) => f.get_mut(idx).and_then(|f| get_factory_input(f, handle)),
        NodeArray::Storages(s) => s.get_mut(idx).and_then(|s| get_storage_input(s, handle)),
    }
}

fn get_factory_output<'a>(
    factory: &'a mut Factory,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        factory.output_connection_mut(handle.index).map(Into::into)
    } else {
        None
    }
}

fn get_factory_input<'a>(
    factory: &'a mut Factory,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        factory.input_connection_mut(handle.index).map(Into::into)
    } else {
        None
    }
}

fn get_storage_output<'a>(
    storage: &'a mut Storage,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        Some(storage.into())
    } else {
        None
    }
}

fn get_storage_input<'a>(
    storage: &'a mut Storage,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        Some(storage.into())
    } else {
        None
    }
}

fn borrow_two_mut<T>(slice: &mut [T], a: usize, b: usize) -> Option<(&mut T, &mut T)> {
    if a == b || a >= slice.len() || b >= slice.len() {
        return None;
    }

    let (first_idx, second_idx) = if a < b { (a, b) } else { (b, a) };
    let (left, right) = slice.split_at_mut(first_idx + 1);
    let first = &mut left[first_idx];
    let second = &mut right[second_idx - first_idx - 1];

    if a < b {
        Some((first, second))
    } else {
        Some((second, first))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
    use crate::production::FactoryCoreParams;
    use crate::types::ITEM_WIDTH;
    use crate::types::ItemBatch;

    #[test]
    fn run_single_factory_produces_outputs() {
        let factory = Factory::new(FactoryCoreParams {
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
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        segment.run();

        assert_eq!(
            segment.factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            2
        );
    }

    #[test]
    fn factory_to_belt_to_storage_sink_is_storage() {
        let belts = vec![Belt::new(ITEM_WIDTH, 1)];
        let mut factory = Factory::new(FactoryCoreParams {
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
        factory
            .input_connection_mut(0)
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
            vec![factory],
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
        for _ in 0..ITEM_WIDTH {
            segment.run();
        }

        assert_eq!(segment.storages_mut()[0].total_item_count(), 1);
        assert_eq!(
            segment.factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            0
        );
    }

    #[test]
    fn tree_factories_produce_after_multiple_ticks() {
        let mut factories = Vec::new();
        let mut belts = Vec::new();
        let mut edges = Vec::new();

        // Bottom layer: four factories that each consume two inputs to produce a unique output.
        for i in 0..4 {
            let input_a = 1 + i * 2;
            let input_b = 2 + i * 2;
            let output = 9 + i;
            factories.push(Factory::new(FactoryCoreParams {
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
            }));
        }

        // Mid layer: two factories combining bottom outputs.
        for i in 0..2 {
            let output = 13 + i;
            factories.push(Factory::new(FactoryCoreParams {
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
            }));
        }

        // Top layer: one factory combining mid outputs.
        factories.push(Factory::new(FactoryCoreParams {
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
        }));

        // Prefill bottom layer inputs with one item each.
        for (i, factory) in factories.iter_mut().take(4).enumerate() {
            let base = 1 + i * 2;
            factory
                .input_connection_mut(0)
                .unwrap()
                .inc_item_count(base as u16, 1);
            factory
                .input_connection_mut(1)
                .unwrap()
                .inc_item_count((base + 1) as u16, 1);
        }

        // Belts from bottom outputs to mid inputs.
        for i in 0..4 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_WIDTH, ITEM_WIDTH));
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
            belts.push(Belt::new(ITEM_WIDTH, ITEM_WIDTH));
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
            factories,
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
            segment.factories_mut()[6]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            1
        );
    }

    #[test]
    fn factory_mid_cycle_sleeps_until_completion() {
        // Factory with 5-tick cycle should sleep during mid-cycle
        let mut factory = Factory::new(FactoryCoreParams {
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
        factory.sleep_state_mut().wake();

        let mut segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        // Tick 1: Factory starts cycle
        segment.run();
        assert_eq!(segment.factories()[0].remaining_ticks_in_cycle(), 4);
        // Factory should have scheduled wake at tick 5
        assert_eq!(
            segment.factories()[0].sleep_state().wake_at_tick,
            Some(5),
            "Factory should schedule wake at tick 5"
        );

        // Tick 2-4: Factory sleeps (remaining_ticks_in_cycle stays at 4 while sleeping)
        for i in 2..=4 {
            segment.run();
            // With lazy evaluation, remaining_ticks_in_cycle is NOT decremented while sleeping
            // It only updates when the factory actually runs
            assert_eq!(
                segment.factories()[0].remaining_ticks_in_cycle(),
                4,
                "tick {}: remaining should stay at 4 while sleeping",
                i
            );
            // Factory is still sleeping
            assert!(
                !segment.factories()[0].sleep_state().is_awake,
                "tick {}: factory should not be awake",
                i
            );
        }

        // Tick 5: Factory wakes, completes cycle, emits output
        segment.run();
        assert_eq!(
            segment.factories()[0].remaining_ticks_in_cycle(),
            0,
            "After wake, remaining should be 0"
        );
        assert_eq!(
            segment.factories()[0].output_connections()[0].buffered_item_count(),
            1,
            "Factory should have produced output"
        );
    }

    #[test]
    fn belt_idle_sleeps_and_wakes_on_input() {
        use crate::logistics::Belt;

        // Create an empty belt
        let belt = Belt::new(ITEM_WIDTH, 1);

        // Factory produces items onto the belt
        let factory = Factory::new(FactoryCoreParams {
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
            vec![factory],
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
        for _ in 0..ITEM_WIDTH {
            segment.run();
        }

        // Storage should have received the item
        assert!(segment.storages()[0].total_item_count() >= 1);
    }

    #[test]
    fn timed_wake_is_one_shot() {
        // Factory with 3-tick cycle to test one-shot timed wake
        let factory = Factory::new(FactoryCoreParams {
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
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        // Tick 1: Factory starts cycle, schedules wake at tick 3
        segment.run();
        assert_eq!(segment.factories()[0].remaining_ticks_in_cycle(), 2);
        assert_eq!(segment.factories()[0].sleep_state().wake_at_tick, Some(3));

        // Tick 2: Factory sleeping
        segment.run();

        // Tick 3: Factory wakes (timed wake fires)
        segment.run();
        assert_eq!(segment.factories()[0].remaining_ticks_in_cycle(), 0);
        // wake_at_tick should be cleared (one-shot)
        assert_eq!(
            segment.factories()[0].sleep_state().wake_at_tick,
            None,
            "wake_at_tick should be cleared after firing (one-shot)"
        );
        // is_awake should also be false after processing
        assert!(
            !segment.factories()[0].sleep_state().is_awake,
            "is_awake should be cleared after processing"
        );

        // Output should be produced
        assert_eq!(
            segment.factories()[0].output_connections()[0].buffered_item_count(),
            1
        );
    }

    #[test]
    fn deferred_wake_delivers_at_correct_tick() {
        use crate::scheduling::WakeEvent;

        let factory = Factory::new(FactoryCoreParams {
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
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        // Factory can't start (no inputs), put it to sleep
        segment.run();
        assert_eq!(segment.factories()[0].remaining_ticks_in_cycle(), 0);
        assert!(
            segment.factories()[0].output_connections()[0].is_empty(),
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
        segment.factories_mut()[0]
            .input_connection_mut(0)
            .unwrap()
            .inc_item_count(1, 1);

        // Run ticks 2-4: deferred wake not yet delivered
        for tick in 2..=4 {
            segment.run();
            assert!(
                segment.factories()[0].output_connections()[0].is_empty(),
                "tick {}: factory should not have run yet",
                tick
            );
        }

        // Tick 5: deferred wake delivered, factory runs
        segment.run();
        assert_eq!(
            segment.factories()[0].output_connections()[0].buffered_item_count(),
            1,
            "Factory should have produced after deferred wake"
        );
    }
}
