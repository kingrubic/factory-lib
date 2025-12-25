use crate::logistics::belt::{BeltInputEndpoint, BeltOutputEndpoint};
use crate::logistics::buffered_connection::Connection;
use crate::logistics::{Belt, BeltEndpoints, BufferedSplitter, Storage};
use crate::power::PowerNetworkId;
use crate::production::Factory;
use crate::types::{Energy, Runnable, Ticks};
use std::collections::{HashMap, HashSet};

/// Identifiers used by a segment to address its internal components.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BeltId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FactoryId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StorageId(pub usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SplitterId(pub usize);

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
}

impl SegmentPowerBuffers {
    pub fn new() -> Self {
        Self {
            energy_buffers: Vec::new(),
            energy_capacities: Vec::new(),
            energy_per_tick: Vec::new(),
            network_ids: Vec::new(),
        }
    }

    /// Registers a consumer and returns its segment-local ID.
    pub fn add_consumer(
        &mut self,
        network_id: Option<PowerNetworkId>,
        buffer_capacity: Energy,
        energy_per_tick: Energy,
    ) -> SegmentConsumerId {
        let id = SegmentConsumerId(self.energy_buffers.len());
        self.energy_buffers.push(0);
        self.energy_capacities.push(buffer_capacity);
        self.energy_per_tick.push(energy_per_tick);
        self.network_ids.push(network_id);
        id
    }

    /// Check if consumer has enough energy for the given ticks.
    pub fn can_consume(&self, id: SegmentConsumerId, ticks: Ticks) -> bool {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return false;
        }
        let required = self.energy_per_tick[idx] * ticks as u64;
        self.energy_buffers[idx] >= required
    }

    /// Consume energy from a consumer's buffer. Returns actual ticks powered.
    pub fn consume(&mut self, id: SegmentConsumerId, ticks: Ticks) -> Ticks {
        let idx = id.0;
        if idx >= self.energy_buffers.len() {
            return 0;
        }

        let per_tick = self.energy_per_tick[idx];
        if per_tick == 0 {
            return ticks; // No power requirement
        }

        let required = per_tick * ticks as u64;
        let available = self.energy_buffers[idx];

        if available >= required {
            self.energy_buffers[idx] -= required;
            ticks
        } else {
            // Not enough energy - stall completely
            0
        }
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
    pub fn fill_from_network(
        &mut self,
        network_id: PowerNetworkId,
        available_energy: Energy,
        total_demand: Energy,
    ) {
        if total_demand == 0 || available_energy == 0 {
            return;
        }

        for i in 0..self.network_ids.len() {
            if self.network_ids[i] == Some(network_id) {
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
            }
        }
    }

    /// Returns the current buffer level for a consumer.
    pub fn buffer_level(&self, id: SegmentConsumerId) -> Energy {
        self.energy_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Compute the maximum number of ticks that can be safely batched
    /// based on energy consumption rates.
    ///
    /// Returns Ticks::MAX if no consumers have power requirements.
    pub fn safe_horizon(&self) -> Ticks {
        let mut horizon = Ticks::MAX;

        for i in 0..self.energy_buffers.len() {
            if self.energy_per_tick[i] > 0 {
                let ticks = (self.energy_buffers[i] / self.energy_per_tick[i]) as Ticks;
                if ticks > 0 {
                    horizon = horizon.min(ticks);
                }
            }
        }

        horizon
    }
}

/// Parallel arrays for horizon computation across many buffers.
/// Memory layout enables SIMD min-reduction operations.
///
/// This structure collects buffer state from across the segment
/// into contiguous arrays that can be processed with vectorized
/// operations.
#[derive(Debug, Default)]
pub struct BufferHorizonData {
    /// Current fill level of each buffer (items or energy)
    pub levels: Vec<u32>,
    /// Capacity of each buffer
    pub capacities: Vec<u32>,
    /// Max rate (items/energy per tick) for each buffer
    pub rates: Vec<u32>,
    /// Direction: true = being filled (check overflow), false = being drained (check underflow)
    pub filling: Vec<bool>,
}

impl BufferHorizonData {
    /// Create a new empty BufferHorizonData.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create with pre-allocated capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            levels: Vec::with_capacity(capacity),
            capacities: Vec::with_capacity(capacity),
            rates: Vec::with_capacity(capacity),
            filling: Vec::with_capacity(capacity),
        }
    }

    /// Add a buffer entry for horizon computation.
    pub fn push(&mut self, level: u32, capacity: u32, rate: u32, filling: bool) {
        self.levels.push(level);
        self.capacities.push(capacity);
        self.rates.push(rate);
        self.filling.push(filling);
    }

    /// Clear all entries while retaining allocated capacity.
    pub fn clear(&mut self) {
        self.levels.clear();
        self.capacities.clear();
        self.rates.clear();
        self.filling.clear();
    }

    /// Compute horizon for all buffers, return minimum.
    /// This inner loop is designed to be SIMD-friendly.
    pub fn compute_min_horizon(&self) -> Ticks {
        let mut min_horizon = Ticks::MAX;

        for i in 0..self.levels.len() {
            let horizon = if self.filling[i] {
                // Filling: headroom / rate
                let headroom = self.capacities[i].saturating_sub(self.levels[i]);
                if self.rates[i] > 0 && headroom > 0 {
                    headroom / self.rates[i]
                } else if headroom == 0 {
                    0 // Already at capacity
                } else {
                    u32::MAX
                }
            } else {
                // Draining: level / rate
                if self.rates[i] > 0 && self.levels[i] > 0 {
                    self.levels[i] / self.rates[i]
                } else if self.levels[i] == 0 {
                    0 // Already empty
                } else {
                    u32::MAX
                }
            };
            min_horizon = min_horizon.min(horizon as Ticks);
        }

        min_horizon
    }

    /// Returns the number of buffer entries.
    pub fn len(&self) -> usize {
        self.levels.len()
    }

    /// Returns true if there are no buffer entries.
    pub fn is_empty(&self) -> bool {
        self.levels.is_empty()
    }
}

/// Nodes that can participate in a segment execution graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeId {
    Factory(FactoryId),
    Splitter(SplitterId),
    Storage(StorageId),
}

/// Index into the NodeArrays vec for each node type.
const NODE_TYPE_FACTORY: usize = 0;
const NODE_TYPE_SPLITTER: usize = 1;
const NODE_TYPE_STORAGE: usize = 2;

impl NodeId {
    fn type_index(&self) -> usize {
        match self {
            NodeId::Factory(_) => NODE_TYPE_FACTORY,
            NodeId::Splitter(_) => NODE_TYPE_SPLITTER,
            NodeId::Storage(_) => NODE_TYPE_STORAGE,
        }
    }

    fn inner_index(&self) -> usize {
        match self {
            NodeId::Factory(id) => id.0,
            NodeId::Splitter(id) => id.0,
            NodeId::Storage(id) => id.0,
        }
    }
}

/// Heterogeneous node storage that allows safe mutable access to two different node types.
enum NodeArray {
    Factories(Vec<Factory>),
    Splitters(Vec<BufferedSplitter>),
    Storages(Vec<Storage>),
}

impl NodeArray {
    fn as_factories_mut(&mut self) -> Option<&mut [Factory]> {
        match self {
            NodeArray::Factories(v) => Some(v.as_mut_slice()),
            _ => None,
        }
    }

    fn as_splitters_mut(&mut self) -> Option<&mut [BufferedSplitter]> {
        match self {
            NodeArray::Splitters(v) => Some(v.as_mut_slice()),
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
}

/// Tracks sinks (boundary nodes) that terminate this segment DAG.
#[derive(Debug, Default, Clone)]
pub struct SegmentSinks {
    pub sinks: Vec<NodeId>,
}

/// A segment of the factory that can execute independently given borrowed boundary buffers.
pub struct Segment {
    belts: Vec<Belt>,
    /// Node arrays ordered by type index: [Factories, Splitters, Storages]
    node_arrays: Vec<NodeArray>,
    edges: Vec<Edge>,
    incoming_edges_by_node: HashMap<NodeId, Vec<usize>>,
    sinks: SegmentSinks,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
}

impl Segment {
    pub fn new(
        belts: Vec<Belt>,
        mut factories: Vec<Factory>,
        splitters: Vec<BufferedSplitter>,
        storages: Vec<Storage>,
        edges: Vec<Edge>,
        sinks: SegmentSinks,
    ) -> Self {
        let mut incoming_edges_by_node: HashMap<NodeId, Vec<usize>> = HashMap::new();
        for (idx, edge) in edges.iter().enumerate() {
            incoming_edges_by_node
                .entry(edge.to.node)
                .or_default()
                .push(idx);
        }

        // Auto-register powered factories with segment-local power buffers
        let mut power_buffers = SegmentPowerBuffers::new();
        for factory in &mut factories {
            if factory.energy_per_tick() > 0 {
                let consumer_id = power_buffers.add_consumer(
                    factory.network_id(),
                    factory.energy_buffer_capacity(),
                    factory.energy_per_tick(),
                );
                factory.set_power_consumer(consumer_id);
            }
        }

        // Order must match NODE_TYPE_* constants
        let node_arrays = vec![
            NodeArray::Factories(factories),
            NodeArray::Splitters(splitters),
            NodeArray::Storages(storages),
        ];

        Self {
            belts,
            node_arrays,
            edges,
            incoming_edges_by_node,
            sinks,
            power_buffers,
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

    fn splitters_mut(&mut self) -> &mut [BufferedSplitter] {
        self.node_arrays[NODE_TYPE_SPLITTER]
            .as_splitters_mut()
            .unwrap()
    }

    /// Returns a reference to the splitters in this segment.
    pub fn splitters(&self) -> &[BufferedSplitter] {
        match &self.node_arrays[NODE_TYPE_SPLITTER] {
            NodeArray::Splitters(v) => v.as_slice(),
            _ => unreachable!(),
        }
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

    /// Runs this segment for `ticks`, borrowing belt endpoints from connected nodes.
    ///
    /// Execution order: BFS from sinks to sources (downstream consumers run before upstream producers).
    /// For each node, we first run the node itself, then run the belts feeding into it.
    /// This ensures consumers drain their input buffers before producers fill them.
    pub fn run(&mut self, ticks: Ticks) {
        use std::collections::VecDeque;

        let mut visited = HashSet::new();
        let mut queue: VecDeque<NodeId> = VecDeque::new();

        // Start BFS from all sink nodes
        for sink in self.sinks.sinks.clone() {
            if !visited.contains(&sink) {
                visited.insert(sink);
                queue.push_back(sink);
            }
        }

        // BFS: process nodes level by level, downstream before upstream
        while let Some(node) = queue.pop_front() {
            // 1. Run the node itself first (consumer processes before producer feeds it)
            self.execute_node(node, ticks);

            // 2. Get incoming edges (belts feeding INTO this node)
            let edge_indices = self
                .incoming_edges_by_node
                .get(&node)
                .cloned()
                .unwrap_or_default();

            // 3. Run the belts and queue upstream nodes
            for edge_idx in edge_indices {
                let edge = self.edges[edge_idx].clone();

                // Run the belt connecting upstream to this node
                let endpoints = endpoints_for_edge(&edge, &mut self.node_arrays);
                if let Some(belt) = self.belts.get_mut(edge.belt.0) {
                    belt.run_with_endpoints(ticks, endpoints);
                }

                // Queue the upstream node if not visited
                let upstream_node = edge.from.node;
                if !visited.contains(&upstream_node) {
                    visited.insert(upstream_node);
                    queue.push_back(upstream_node);
                }
            }
        }
    }

    /// Execute a single node (factory, splitter, or storage).
    fn execute_node(&mut self, node: NodeId, ticks: Ticks) {
        match node {
            NodeId::Factory(factory_id) => {
                // Get consumer ID first to avoid borrow conflicts
                let consumer_id = self
                    .factories_mut()
                    .get(factory_id.0)
                    .and_then(|f| f.power_consumer_id());

                if let Some(cid) = consumer_id {
                    // Check power first
                    let powered_ticks = self.power_buffers.consume(cid, ticks);
                    if powered_ticks > 0 {
                        // Then run factory
                        if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                            factory.run(powered_ticks);
                        }
                    }
                    // Factory stalls (does not run) if powered_ticks == 0
                } else {
                    // No power requirement - run normally
                    if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                        factory.run(ticks);
                    }
                }
            }
            NodeId::Splitter(splitter_id) => {
                if let Some(splitter) = self.splitters_mut().get_mut(splitter_id.0) {
                    splitter.run(ticks);
                }
            }
            NodeId::Storage(_) => {}
        }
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

    /// Compute the minimum safe horizon across all nodes in this segment.
    ///
    /// The safe horizon is the maximum number of ticks that can be batched
    /// while maintaining determinism (no buffer underflow).
    ///
    /// Note: We only care about underflow (buffers emptying), never overflow,
    /// since the graph processes from producers to consumers and overflow is
    /// handled by components correctly no-oping.
    pub fn compute_safe_horizon(&self) -> Ticks {
        let mut horizon = Ticks::MAX;

        // Query factories
        if let NodeArray::Factories(factories) = &self.node_arrays[NODE_TYPE_FACTORY] {
            for factory in factories {
                horizon = horizon.min(factory.safe_horizon());
            }
        }

        // Query splitters
        if let NodeArray::Splitters(splitters) = &self.node_arrays[NODE_TYPE_SPLITTER] {
            for splitter in splitters {
                horizon = horizon.min(splitter.safe_horizon());
            }
        }

        // Query power buffers (can stall factories)
        horizon = horizon.min(self.power_buffers.safe_horizon());

        // Query belts with their source connection info
        // Each belt's horizon depends on when its source buffer could empty
        for edge in &self.edges {
            let belt_idx = edge.belt.0;
            if let Some(belt) = self.belts.get(belt_idx) {
                let source_horizon = self.get_source_ticks_until_empty(&edge.from);
                horizon = horizon.min(belt.safe_horizon_with_source(source_horizon));
            }
        }

        horizon.max(1)
    }

    /// Get the ticks until the source connection buffer empties.
    fn get_source_ticks_until_empty(&self, handle: &ConnectionHandle) -> Option<Ticks> {
        // Source connections are output connections (they output to the belt)
        if handle.kind != ConnectionKind::Output {
            return None;
        }

        match handle.node {
            NodeId::Factory(factory_id) => {
                if let NodeArray::Factories(factories) = &self.node_arrays[NODE_TYPE_FACTORY] {
                    factories
                        .get(factory_id.0)
                        .and_then(|f| f.output_connections().get(handle.index))
                        .map(|conn| conn.ticks_until_empty())
                } else {
                    None
                }
            }
            NodeId::Splitter(splitter_id) => {
                if let NodeArray::Splitters(splitters) = &self.node_arrays[NODE_TYPE_SPLITTER] {
                    splitters.get(splitter_id.0).and_then(|s| {
                        // Splitter outputs: first priority_outputs, then rr_outputs
                        let prio_len = s.priority_output_len();
                        if handle.index < prio_len {
                            s.priority_output(handle.index)
                        } else {
                            s.rr_output(handle.index - prio_len)
                        }
                        .map(|conn| conn.ticks_until_empty())
                    })
                } else {
                    None
                }
            }
            NodeId::Storage(_) => {
                // Storages don't have buffered output connections in the same way
                None
            }
        }
    }

    /// Execute the segment with automatic batching.
    ///
    /// This computes the safe horizon and runs in batches, recomputing
    /// the horizon after each batch as buffer states change.
    pub fn run_batched(&mut self, mut remaining: Ticks) {
        while remaining > 0 {
            // Recompute horizon each iteration (buffer states change)
            let batch = self.compute_safe_horizon().min(remaining);
            self.run(batch);
            remaining -= batch;
        }
    }

    /// Execute a single batch up to the safe horizon.
    pub fn run_batched_once(&mut self, batch: Ticks) -> Ticks {
        let batch = self.compute_safe_horizon().min(batch);
        self.run(batch);
        batch
    }

    /// Build a BufferHorizonData structure from the segment's buffers.
    ///
    /// This collects buffer state into contiguous arrays suitable for
    /// SIMD-accelerated horizon computation.
    pub fn build_horizon_data(&self) -> BufferHorizonData {
        let mut data = BufferHorizonData::new();

        // Collect from factories
        if let NodeArray::Factories(factories) = &self.node_arrays[NODE_TYPE_FACTORY] {
            for factory in factories {
                // Input connections (being drained by factory)
                for conn in factory.input_connections() {
                    data.push(
                        conn.buffered_item_count() as u32,
                        conn.item_limit() as u32,
                        conn.max_rate() as u32,
                        false, // Factory drains inputs
                    );
                }
                // Output connections (being filled by factory)
                for conn in factory.output_connections() {
                    data.push(
                        conn.buffered_item_count() as u32,
                        conn.item_limit() as u32,
                        conn.max_rate() as u32,
                        true, // Factory fills outputs
                    );
                }
            }
        }

        // Collect from power buffers
        for i in 0..self.power_buffers.energy_buffers.len() {
            if self.power_buffers.energy_per_tick[i] > 0 {
                data.push(
                    self.power_buffers.energy_buffers[i] as u32,
                    self.power_buffers.energy_capacities[i] as u32,
                    self.power_buffers.energy_per_tick[i] as u32,
                    false, // Power is consumed (drained)
                );
            }
        }

        data
    }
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
            NodeArray::Splitters(splitters) => {
                let (from_s, to_s) = borrow_two_mut(splitters, from_idx, to_idx).unwrap();
                BeltEndpoints {
                    input: get_splitter_output(from_s, &edge.from),
                    output: get_splitter_input(to_s, &edge.to),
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
        NodeArray::Splitters(s) => s.get_mut(idx).and_then(|s| get_splitter_output(s, handle)),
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
        NodeArray::Splitters(s) => s.get_mut(idx).and_then(|s| get_splitter_input(s, handle)),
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

fn get_splitter_output<'a>(
    splitter: &'a mut BufferedSplitter,
    handle: &ConnectionHandle,
) -> Option<BeltInputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Output {
        splitter_output_endpoint_by_index(splitter, handle.index)
    } else {
        None
    }
}

fn get_splitter_input<'a>(
    splitter: &'a mut BufferedSplitter,
    handle: &ConnectionHandle,
) -> Option<BeltOutputEndpoint<'a>> {
    if handle.kind == ConnectionKind::Input {
        splitter_input_endpoint_by_index(splitter, handle.index)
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

fn splitter_output_endpoint_by_index<'a>(
    splitter: &'a mut BufferedSplitter,
    index: usize,
) -> Option<crate::logistics::belt::BeltInputEndpoint<'a>> {
    let priority_len = splitter.priority_output_len();
    if index < priority_len {
        return splitter.priority_output_mut(index).map(Into::into);
    }

    let rr_index = index - priority_len;
    if rr_index < splitter.rr_output_len() {
        return splitter.rr_output_mut(rr_index).map(Into::into);
    }

    None
}

fn splitter_input_endpoint_by_index<'a>(
    splitter: &'a mut BufferedSplitter,
    index: usize,
) -> Option<crate::logistics::belt::BeltOutputEndpoint<'a>> {
    let priority_len = splitter.priority_input_len();
    if index < priority_len {
        return splitter.priority_input_mut(index).map(Into::into);
    }

    let rr_index = index - priority_len;
    if rr_index < splitter.rr_input_len() {
        return splitter.rr_input_mut(rr_index).map(Into::into);
    }

    None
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

        segment.run(1);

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

        let edges = vec![Edge {
            belt: BeltId(0),
            from: ConnectionHandle {
                node: NodeId::Factory(FactoryId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            to: ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        }];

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

        // With consumer-first execution order, items take an extra tick to propagate:
        // - Tick 1: Storage (no-op), Belt (empty), Factory produces into output buffer
        // - Tick 2+: Storage (no-op), Belt pulls from factory and moves items, Factory stalls
        //
        // Belt has length ITEM_WIDTH and speed 1, so items need ITEM_WIDTH ticks to traverse.
        // Total: 1 tick (factory produces) + 1 tick (belt pulls) + ITEM_WIDTH ticks (belt traversal)
        // But belt pull and traversal happen together, so: 1 + ITEM_WIDTH + 1 ticks
        let mut segment = segment;
        segment.run(1); // Factory produces
        segment.run(1); // Belt pulls from factory
        segment.run(Ticks::try_from(ITEM_WIDTH).expect("ITEM_WIDTH fits in Ticks")); // Belt moves to storage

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
            edges.push(Edge {
                belt: belt_id,
                from: ConnectionHandle {
                    node: NodeId::Factory(from_factory),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(to_factory),
                    kind: ConnectionKind::Input,
                    index: to_input_index,
                },
            });
        }

        // Belts from mid outputs to top inputs.
        for i in 0..2 {
            let belt_id = BeltId(belts.len());
            belts.push(Belt::new(ITEM_WIDTH, ITEM_WIDTH));
            edges.push(Edge {
                belt: belt_id,
                from: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(4 + i)),
                    kind: ConnectionKind::Output,
                    index: 0,
                },
                to: ConnectionHandle {
                    node: NodeId::Factory(FactoryId(6)),
                    kind: ConnectionKind::Input,
                    index: i,
                },
            });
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

        // With consumer-first (BFS) execution order from sinks:
        // The execution visits: Top (sink) → belts to top → Mid factories → belts to mid → Bottom factories
        //
        // For items to flow bottom → mid → top:
        // - Tick 1: All nodes execute in BFS order. Bottom produces into output buffers.
        // - Tick 2: Belts bottom→mid pull and deliver. Bottom stalls (no input).
        // - Tick 3: Mid consumes (has input now) and produces into output buffers.
        // - Tick 4: Belts mid→top pull and deliver.
        // - Tick 5: Top consumes (has input now) and produces.
        //
        // With fast belts (speed=ITEM_WIDTH), items traverse in 1 tick of belt run.
        // Need 5 ticks minimum for 3-layer propagation.
        for _ in 0..7 {
            segment.run(1);
        }

        assert_eq!(
            segment.factories_mut()[6]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            1
        );
    }
}
