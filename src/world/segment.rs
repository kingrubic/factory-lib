use crate::logistics::belt::{BeltInputEndpoint, BeltOutputEndpoint};
use crate::logistics::{Belt, BeltEndpoints, Router, Storage};
use crate::power::PowerNetworkId;
use crate::production::Factory;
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
        }
    }

    /// Returns the current round-robin indices (input, output).
    pub fn rr_indices(&self) -> (usize, usize) {
        (self.input_rr_index, self.output_rr_index)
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
            true
        } else {
            // Not enough energy - stall completely
            false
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
    sinks: SegmentSinks,
    /// Segment-local power buffers for all power consumers.
    power_buffers: SegmentPowerBuffers,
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
            NodeArray::Storages(storages),
        ];

        Self {
            belts,
            node_arrays,
            router_configs,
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

    /// Runs this segment for a single tick.
    ///
    /// Execution order:
    /// 1. Run routers (they operate directly on belt heads/tails)
    /// 2. Run the node graph (belts with endpoints, factories)
    pub fn run(&mut self) {
        // Phase 1: Run all routers
        self.run_routers();

        // Phase 2: Run node graph
        let mut visited = HashSet::new();
        for sink in self.sinks.sinks.clone() {
            self.run_node(sink, &mut visited);
        }
    }

    /// Runs all routers, constructing temporary Router instances with borrowed belt refs.
    fn run_routers(&mut self) {
        for config in &mut self.router_configs {
            // We need to borrow belts for the router. Since routers operate on
            // belt heads (for input) and tails (for output), we need to be careful
            // about which belts are used.
            //
            // For now, we run routers one at a time. Each router gets exclusive
            // access to its referenced belts during its run.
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

        for edge_idx in edge_indices {
            let edge = self.edges[edge_idx].clone();
            self.run_node(edge.from.node, visited);
            let endpoints = endpoints_for_edge(&edge, &mut self.node_arrays);
            if let Some(belt) = self.belts.get_mut(edge.belt.0) {
                belt.run_with_endpoints(1, endpoints);
            }
        }

        match node {
            NodeId::Factory(factory_id) => {
                // Get consumer ID first to avoid borrow conflicts
                let consumer_id = self
                    .factories_mut()
                    .get(factory_id.0)
                    .and_then(|f| f.power_consumer_id());

                if let Some(cid) = consumer_id {
                    // Check power first
                    if self.power_buffers.consume(cid) {
                        // Then run factory
                        if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                            factory.run();
                        }
                    }
                    // Factory stalls (does not run) if not powered
                } else {
                    // No power requirement - run normally
                    if let Some(factory) = self.factories_mut().get_mut(factory_id.0) {
                        factory.run();
                    }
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
}
