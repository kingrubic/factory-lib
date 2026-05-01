//! Validation module for segment compilation eligibility.
//!
//! This module provides tools to determine whether a segment is eligible for
//! compilation - replacing per-tick component execution with aggregated
//! "mega-factory" execution.

use std::collections::{BTreeMap, HashMap, HashSet};

use factory_types::{BeltId, FactoryId, ItemType, PowerNetworkId, RouterId, StorageId, Ticks};

use crate::utils::TombstonedArrays;

use super::graph::GraphNode;
use super::segment::NodeId;
use crate::logistics::config::SlotLimitConfigRegistry;

// =============================================================================
// Throughput Rate (Rational Representation)
// =============================================================================

/// Throughput rate represented as a rational number for precision.
///
/// Rates are expressed as `items / per_ticks` to avoid floating point errors
/// when comparing factory production/consumption rates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ThroughputRate {
    /// Number of items.
    pub items: u64,
    /// Number of ticks for those items.
    pub per_ticks: u64,
}

impl ThroughputRate {
    /// Creates a new throughput rate.
    pub fn new(items: u64, per_ticks: u64) -> Self {
        Self { items, per_ticks }
    }

    /// Creates a rate of zero items.
    pub fn zero() -> Self {
        Self {
            items: 0,
            per_ticks: 1,
        }
    }

    /// Creates a rate from items per single tick.
    pub fn items_per_tick(items: u64) -> Self {
        Self {
            items,
            per_ticks: 1,
        }
    }

    /// Returns true if this rate can satisfy the required rate.
    /// Compares: self >= other using cross-multiplication to avoid floats.
    pub fn can_satisfy(&self, other: &Self) -> bool {
        if other.items == 0 {
            return true;
        }
        if self.per_ticks == 0 || other.per_ticks == 0 {
            return false;
        }
        // a/b >= c/d iff a*d >= c*b
        self.items * other.per_ticks >= other.items * self.per_ticks
    }

    /// Adds two rates, finding a common denominator.
    /// Uses saturating arithmetic to avoid overflow for large rates.
    pub fn add(&self, other: &Self) -> Self {
        if self.items == 0 {
            return *other;
        }
        if other.items == 0 {
            return *self;
        }
        // Simplify both rates first to reduce overflow risk
        let a = self.simplify();
        let b = other.simplify();

        // a/b + c/d = (a*d + c*b) / (b*d)
        // Use checked arithmetic and fall back to simplified approximation
        let new_per_ticks = match a.per_ticks.checked_mul(b.per_ticks) {
            Some(v) => v,
            None => {
                // Overflow: use approximation by keeping per_ticks reasonable
                let scale = (a.per_ticks.max(b.per_ticks) / 1000).max(1);
                let scaled_a = Self {
                    items: a.items,
                    per_ticks: a.per_ticks / scale,
                };
                let scaled_b = Self {
                    items: b.items,
                    per_ticks: b.per_ticks / scale,
                };
                return scaled_a.add(&scaled_b);
            }
        };

        let term1 = a.items.saturating_mul(b.per_ticks);
        let term2 = b.items.saturating_mul(a.per_ticks);
        let new_items = term1.saturating_add(term2);

        Self {
            items: new_items,
            per_ticks: new_per_ticks,
        }
        .simplify()
    }

    /// Returns the minimum of two rates.
    pub fn min(&self, other: &Self) -> Self {
        if self.can_satisfy(other) {
            *other
        } else {
            *self
        }
    }

    /// Simplifies the rate by dividing by GCD.
    pub fn simplify(&self) -> Self {
        if self.items == 0 || self.per_ticks == 0 {
            return *self;
        }
        let g = gcd(self.items, self.per_ticks);
        Self {
            items: self.items / g,
            per_ticks: self.per_ticks / g,
        }
    }
}

impl std::fmt::Display for ThroughputRate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.per_ticks == 1 {
            write!(f, "{} items/tick", self.items)
        } else {
            write!(f, "{} items/{} ticks", self.items, self.per_ticks)
        }
    }
}

/// Computes the greatest common divisor using Euclidean algorithm.
pub fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Computes the least common multiple of two values.
pub fn lcm(a: u64, b: u64) -> u64 {
    if a == 0 || b == 0 {
        0
    } else {
        (a / gcd(a, b)) * b
    }
}

// =============================================================================
// Validation Result and Errors
// =============================================================================

/// Result of segment validation for compilation eligibility.
#[derive(Debug, Clone)]
pub struct ValidationResult {
    /// Whether the segment is valid for compilation.
    pub is_valid: bool,
    /// Detected source nodes (no intra-segment inputs).
    pub source_nodes: Vec<NodeId>,
    /// Detected destination nodes (no intra-segment outputs).
    pub dest_nodes: Vec<NodeId>,
    /// Validation errors (prevent compilation).
    pub errors: Vec<ValidationError>,
    /// Validation warnings (non-fatal, informational).
    pub warnings: Vec<ValidationWarning>,
}

impl ValidationResult {
    /// Creates a new empty validation result (invalid until proven valid).
    pub fn new() -> Self {
        Self {
            is_valid: false,
            source_nodes: Vec::new(),
            dest_nodes: Vec::new(),
            errors: Vec::new(),
            warnings: Vec::new(),
        }
    }
}

impl Default for ValidationResult {
    fn default() -> Self {
        Self::new()
    }
}

/// Errors that prevent segment compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    /// Segment contains only cycles with no source nodes.
    NoSourceNodes {
        /// SCCs that form pure cycles (each SCC is a list of nodes).
        cycle_sccs: Vec<Vec<NodeId>>,
    },
    /// Segment contains only cycles with no destination nodes.
    NoDestNodes {
        /// SCCs that form pure cycles.
        cycle_sccs: Vec<Vec<NodeId>>,
    },
    /// Factory has insufficient input connections for its requirements.
    InsufficientInputConnections {
        factory: FactoryId,
        /// Required inputs by item type.
        required: Vec<(ItemType, u32)>,
        /// Available inputs by item type.
        available: Vec<(ItemType, u32)>,
    },
    /// Factory has insufficient output connections for its products.
    InsufficientOutputConnections {
        factory: FactoryId,
        /// Products that need output paths.
        products: Vec<(ItemType, u32)>,
        /// Available output capacity by item type.
        available: Vec<(ItemType, u32)>,
    },
    /// Belt speed is insufficient for required throughput.
    BeltSpeedInsufficient {
        belt: BeltId,
        /// Required throughput.
        required: ThroughputRate,
        /// Belt's actual capacity.
        capacity: ThroughputRate,
    },
    /// Upstream production is insufficient to feed downstream consumption.
    ProductionDeficit {
        /// The consuming node.
        consumer: NodeId,
        /// Item type that is short.
        item_type: ItemType,
        /// Required rate.
        required: ThroughputRate,
        /// Available upstream production rate.
        available: ThroughputRate,
    },
    /// Router is a throughput bottleneck.
    RouterBottleneck {
        router: RouterId,
        /// Total input belt capacity.
        input_capacity: ThroughputRate,
        /// Total output belt capacity.
        output_capacity: ThroughputRate,
        /// Required throughput from upstream.
        required_throughput: ThroughputRate,
    },
    /// Router input belt is overloaded by upstream production.
    RouterInputOverflow {
        router: RouterId,
        belt: BeltId,
        /// Rate from upstream producer.
        upstream_rate: ThroughputRate,
        /// Belt's capacity.
        belt_capacity: ThroughputRate,
    },
    /// Compiled segment contains factories on multiple power networks.
    /// All factories in a compiled segment must be on the same power network.
    MultipleNetworksInCompiledSegment {
        /// The distinct network IDs found in the segment.
        network_ids: Vec<PowerNetworkId>,
    },
    /// Compiled segment contains factories with fluid requirements.
    /// Fluid factories are not yet supported in compiled mode.
    FluidFactoriesInCompiledSegment {
        /// Factories that have fluid inputs or outputs.
        factories: Vec<FactoryId>,
    },
    /// Exit factory is not ready for compilation.
    /// Exit factories must either be mid-cycle OR have sufficient input items buffered.
    /// This prevents compiled mode from "creating items from nothing".
    ExitFactoryNotReady {
        /// The factory that isn't ready.
        factory: FactoryId,
        /// Input requirements that aren't satisfied (item_type, needed, available).
        missing_inputs: Vec<(ItemType, u16, u16)>,
    },
    /// Executed factory has both external (storage) and internal
    /// (belt/factory/router) edges on the same side.
    ///
    /// Compiled mode requires each executed factory's I/O to be all-external
    /// or all-internal per side, so that recipe quantities map unambiguously
    /// to draining/filling external storage. Mixed I/O is under-determined:
    /// the recipe doesn't carry a per-edge quantity split, so we'd have to
    /// either over-attribute (today's bug) or invent a rule.
    MixedExternalInternalIO {
        /// The factory with mixed I/O.
        factory: FactoryId,
        /// `true` if the mix is on the input side, `false` for output side.
        on_input_side: bool,
    },
    /// Two or more external storage edges feed the same input slot of an
    /// executed factory (or drain from the same output slot). The mapping
    /// from recipe item to storage is ambiguous.
    AmbiguousExternalIO {
        /// The factory with the conflict.
        factory: FactoryId,
        /// Slot index on the factory.
        slot_index: usize,
        /// `true` if the conflict is on the input side, `false` for output side.
        on_input_side: bool,
    },
    /// A graph edge references a factory slot index that doesn't exist in the
    /// recipe (e.g., edge into input slot 3 on a factory whose recipe has only
    /// two input requirements). Without this check, the I/O map silently drops
    /// the edge and compiled mode runs the factory ignoring a real connection.
    OutOfRangeFactorySlot {
        /// The factory with the out-of-range slot.
        factory: FactoryId,
        /// The slot index on the factory that the edge points at.
        slot_index: usize,
        /// `true` if the slot is on the input side, `false` for output side.
        on_input_side: bool,
    },
}

/// Warnings that do not prevent compilation but indicate potential issues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationWarning {
    /// Belt has more capacity than needed (oversized).
    OversizedBelt {
        belt: BeltId,
        used_capacity: ThroughputRate,
        total_capacity: ThroughputRate,
    },
    /// Node has no downstream consumers (dead-end output).
    DeadEndOutput { node: NodeId, output_index: usize },
    /// Node has no upstream producers (external input expected).
    ExternalInputRequired { node: NodeId, input_index: usize },
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSourceNodes { cycle_sccs } => {
                write!(
                    f,
                    "segment has no source nodes; {} cycle(s) found",
                    cycle_sccs.len()
                )
            }
            Self::NoDestNodes { cycle_sccs } => {
                write!(
                    f,
                    "segment has no destination nodes; {} cycle(s) found",
                    cycle_sccs.len()
                )
            }
            Self::InsufficientInputConnections {
                factory,
                required,
                available,
            } => {
                write!(
                    f,
                    "factory {:?} has insufficient input connections: required {:?}, available {:?}",
                    factory, required, available
                )
            }
            Self::InsufficientOutputConnections {
                factory,
                products,
                available,
            } => {
                write!(
                    f,
                    "factory {:?} has insufficient output connections: products {:?}, available {:?}",
                    factory, products, available
                )
            }
            Self::BeltSpeedInsufficient {
                belt,
                required,
                capacity,
            } => {
                write!(
                    f,
                    "belt {:?} speed insufficient: requires {}, capacity {}",
                    belt, required, capacity
                )
            }
            Self::ProductionDeficit {
                consumer,
                item_type,
                required,
                available,
            } => {
                write!(
                    f,
                    "production deficit at {:?}: item {} requires {}, available {}",
                    consumer, item_type, required, available
                )
            }
            Self::RouterBottleneck {
                router,
                input_capacity,
                output_capacity,
                required_throughput,
            } => {
                write!(
                    f,
                    "router {:?} bottleneck: input {}, output {}, required {}",
                    router, input_capacity, output_capacity, required_throughput
                )
            }
            Self::RouterInputOverflow {
                router,
                belt,
                upstream_rate,
                belt_capacity,
            } => {
                write!(
                    f,
                    "router {:?} input overflow on belt {:?}: upstream {}, belt capacity {}",
                    router, belt, upstream_rate, belt_capacity
                )
            }
            Self::MultipleNetworksInCompiledSegment { network_ids } => {
                write!(
                    f,
                    "compiled segment contains factories on {} different power networks",
                    network_ids.len()
                )
            }
            Self::FluidFactoriesInCompiledSegment { factories } => {
                write!(
                    f,
                    "compiled segment contains {} fluid factory(ies); fluid is not yet supported in compiled mode",
                    factories.len()
                )
            }
            Self::ExitFactoryNotReady {
                factory,
                missing_inputs,
            } => {
                write!(
                    f,
                    "exit factory {:?} not ready: {} input type(s) missing",
                    factory,
                    missing_inputs.len()
                )
            }
            Self::MixedExternalInternalIO {
                factory,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} has both external (storage) and internal edges on the {} side; \
                     compiled mode requires all-external or all-internal per side",
                    factory,
                    if *on_input_side { "input" } else { "output" }
                )
            }
            Self::AmbiguousExternalIO {
                factory,
                slot_index,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} {} slot {} has multiple external storage edges; \
                     mapping recipe item to storage is ambiguous",
                    factory,
                    if *on_input_side { "input" } else { "output" },
                    slot_index
                )
            }
            Self::OutOfRangeFactorySlot {
                factory,
                slot_index,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} has a graph edge into {} slot {} but its recipe \
                     does not declare that slot",
                    factory,
                    if *on_input_side { "input" } else { "output" },
                    slot_index
                )
            }
        }
    }
}

impl std::error::Error for ValidationError {}

impl std::fmt::Display for ValidationWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OversizedBelt {
                belt,
                used_capacity,
                total_capacity,
            } => {
                write!(
                    f,
                    "belt {:?} oversized: using {}, capacity {}",
                    belt, used_capacity, total_capacity
                )
            }
            Self::DeadEndOutput { node, output_index } => {
                write!(
                    f,
                    "node {:?} output {} has no downstream consumers",
                    node, output_index
                )
            }
            Self::ExternalInputRequired { node, input_index } => {
                write!(
                    f,
                    "node {:?} input {} has no upstream producers",
                    node, input_index
                )
            }
        }
    }
}

// =============================================================================
// Flow Graph Types
// =============================================================================

// Note: GraphNode has been replaced by GraphNode from universe/graph.rs
// which provides a unified representation for all node types including routers.

/// An edge in the flow graph (belt connecting two graph nodes).
#[derive(Debug, Clone)]
pub struct FlowEdge {
    /// The belt this edge represents.
    pub belt: BeltId,
    /// Source graph node.
    pub from: GraphNode,
    /// Destination graph node.
    pub to: GraphNode,
    /// Throughput capacity of the belt (items per tick).
    pub throughput_capacity: ThroughputRate,
}

/// Complete flow graph for validation.
///
/// This graph includes routers as nodes, enabling throughput
/// analysis across M:N manifolds and multi-layer router chains.
#[derive(Debug, Clone, Default)]
pub struct FlowGraph {
    /// All nodes in the flow graph.
    nodes: Vec<GraphNode>,
    /// All edges in the flow graph.
    edges: Vec<FlowEdge>,
    /// Production rate per node per item type.
    node_production: HashMap<GraphNode, HashMap<ItemType, ThroughputRate>>,
    /// Consumption rate per node per item type.
    node_consumption: HashMap<GraphNode, HashMap<ItemType, ThroughputRate>>,
    /// Set of nodes for O(1) lookup.
    node_set: HashSet<GraphNode>,
}

impl FlowGraph {
    /// Creates a new empty flow graph.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a node to the flow graph.
    pub fn add_node(&mut self, node: GraphNode) {
        if self.node_set.insert(node) {
            self.nodes.push(node);
        }
    }

    /// Adds an edge to the flow graph.
    pub fn add_edge(&mut self, edge: FlowEdge) {
        self.edges.push(edge);
    }

    /// Sets the production rate for a node and item type.
    pub fn set_production(&mut self, node: GraphNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_production
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Sets the consumption rate for a node and item type.
    pub fn set_consumption(&mut self, node: GraphNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_consumption
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Returns all nodes in the flow graph.
    pub fn nodes(&self) -> &[GraphNode] {
        &self.nodes
    }

    /// Returns all edges in the flow graph.
    pub fn edges(&self) -> &[FlowEdge] {
        &self.edges
    }

    /// Returns the production rates for a node.
    pub fn production(&self, node: GraphNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_production.get(&node)
    }

    /// Returns the consumption rates for a node.
    pub fn consumption(&self, node: GraphNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_consumption.get(&node)
    }

    /// Returns all edges originating from a given node.
    pub fn outgoing_edges(&self, node: GraphNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.from == node)
    }

    /// Returns all edges targeting a given node.
    pub fn incoming_edges(&self, node: GraphNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.to == node)
    }

    /// Computes which nodes have intra-segment inputs.
    pub fn nodes_with_inputs(&self) -> HashSet<GraphNode> {
        self.edges.iter().map(|e| e.to).collect()
    }

    /// Computes which nodes have intra-segment outputs.
    pub fn nodes_with_outputs(&self) -> HashSet<GraphNode> {
        self.edges.iter().map(|e| e.from).collect()
    }

    /// Returns source nodes (nodes with no intra-segment inputs).
    /// Only returns actual nodes, not routers.
    pub fn source_nodes(&self) -> Vec<NodeId> {
        let has_input = self.nodes_with_inputs();
        self.nodes
            .iter()
            .filter(|&&node| !node.is_router() && !has_input.contains(&node))
            .map(|&node| node.to_node_id())
            .collect()
    }

    /// Returns destination nodes (nodes with no intra-segment outputs).
    /// Only returns actual nodes, not routers.
    pub fn dest_nodes(&self) -> Vec<NodeId> {
        let has_output = self.nodes_with_outputs();
        self.nodes
            .iter()
            .filter(|&&node| !node.is_router() && !has_output.contains(&node))
            .map(|&node| node.to_node_id())
            .collect()
    }

    /// Computes strongly connected components that form cycles.
    ///
    /// Returns SCCs that contain:
    /// - More than one node (multi-node cycle), or
    /// - A single node with a self-loop
    ///
    /// Only NodeId entries are returned; routers are excluded from the result.
    pub fn compute_cycle_sccs(&self) -> Vec<Vec<NodeId>> {
        if self.nodes.is_empty() {
            return Vec::new();
        }

        // Build node index mapping
        let mut node_to_idx: HashMap<GraphNode, usize> = HashMap::new();
        for (idx, &node) in self.nodes.iter().enumerate() {
            node_to_idx.insert(node, idx);
        }

        // Build adjacency list
        let n = self.nodes.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut has_self_loop: Vec<bool> = vec![false; n];

        for edge in &self.edges {
            if let (Some(&from_idx), Some(&to_idx)) =
                (node_to_idx.get(&edge.from), node_to_idx.get(&edge.to))
            {
                if from_idx == to_idx {
                    has_self_loop[from_idx] = true;
                } else {
                    graph[from_idx].push(to_idx);
                }
            }
        }

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Filter to cycle SCCs and convert back to NodeIds
        sccs.into_iter()
            .filter(|scc| {
                // Multi-node SCC is always a cycle
                if scc.len() > 1 {
                    return true;
                }
                // Single-node SCC is a cycle only if it has a self-loop
                scc.len() == 1 && has_self_loop[scc[0]]
            })
            .map(|scc| {
                scc.into_iter()
                    .filter(|&idx| !self.nodes[idx].is_router())
                    .map(|idx| self.nodes[idx].to_node_id())
                    .collect()
            })
            .filter(|scc: &Vec<NodeId>| !scc.is_empty())
            .collect()
    }
}

// =============================================================================
// Tarjan's Strongly Connected Components Algorithm
// =============================================================================

/// Tarjan's strongly connected components algorithm.
/// Returns a list of SCCs, where each SCC is a list of vertex indices.
fn tarjan_scc(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = graph.len();
    let mut state = TarjanState {
        graph,
        index_counter: 0,
        stack: Vec::new(),
        on_stack: vec![false; n],
        index: vec![usize::MAX; n],
        lowlink: vec![usize::MAX; n],
        sccs: Vec::new(),
    };

    for v in 0..n {
        if state.index[v] == usize::MAX {
            state.strongconnect(v);
        }
    }

    state.sccs
}

struct TarjanState<'a> {
    graph: &'a [Vec<usize>],
    index_counter: usize,
    stack: Vec<usize>,
    on_stack: Vec<bool>,
    index: Vec<usize>,
    lowlink: Vec<usize>,
    sccs: Vec<Vec<usize>>,
}

impl TarjanState<'_> {
    fn strongconnect(&mut self, v: usize) {
        self.index[v] = self.index_counter;
        self.lowlink[v] = self.index_counter;
        self.index_counter += 1;
        self.stack.push(v);
        self.on_stack[v] = true;

        for i in 0..self.graph[v].len() {
            let w = self.graph[v][i];
            if self.index[w] == usize::MAX {
                self.strongconnect(w);
                self.lowlink[v] = self.lowlink[v].min(self.lowlink[w]);
            } else if self.on_stack[w] {
                self.lowlink[v] = self.lowlink[v].min(self.index[w]);
            }
        }

        if self.lowlink[v] == self.index[v] {
            let mut scc = Vec::new();
            loop {
                let w = self.stack.pop().unwrap();
                self.on_stack[w] = false;
                scc.push(w);
                if w == v {
                    break;
                }
            }
            self.sccs.push(scc);
        }
    }
}

// =============================================================================
// Flow Graph Construction
// =============================================================================

use super::segment::Segment;
use factory_types::ITEM_SIZE;

impl FlowGraph {
    /// Builds a flow graph from a segment.
    ///
    /// This constructs a graph that includes:
    /// - All factories and storages as nodes
    /// - All routers as pseudo-nodes
    /// - Edges from the segment's edge list (direct node-to-node connections)
    /// - Edges inferred from router belt configurations
    pub fn build(segment: &Segment) -> Self {
        let mut graph = FlowGraph::new();

        // 1. Add all factories as nodes
        for fid in 0..segment.factory_arrays().len() {
            let node = GraphNode::Factory(FactoryId::new(fid as u16));
            graph.add_node(node);

            // Set production and consumption rates
            if let Some(config) = segment.factory_arrays().config(FactoryId::new(fid as u16)) {
                let ticks_per_cycle = segment
                    .factory_arrays()
                    .ticks_per_cycle(FactoryId::new(fid as u16));
                if ticks_per_cycle > 0 {
                    // Production rates
                    for product in config.output_products() {
                        graph.set_production(
                            node,
                            product.item_type,
                            ThroughputRate::new(product.quantity as u64, ticks_per_cycle as u64),
                        );
                    }
                    // Consumption rates
                    for input in config.input_requirements() {
                        graph.set_consumption(
                            node,
                            input.item_type,
                            ThroughputRate::new(input.quantity as u64, ticks_per_cycle as u64),
                        );
                    }
                }
            }
        }

        // 2. Add all live storages as nodes
        for sid in 0..segment.storage_arrays().len() {
            let id = StorageId::new(sid as u16);
            if segment.storage_arrays().is_valid(id) {
                graph.add_node(GraphNode::Storage(id));
            }
        }

        // 3. Add all routers as pseudo-nodes
        for rid in 0..segment.router_arrays().len() {
            graph.add_node(GraphNode::Router(RouterId::new(rid as u16)));
        }

        // 4. Add edges from the segment's graph edge list
        // Skip dangling edges (edges without both endpoints) as they don't contribute to flow
        for graph_edge in segment.graph_edges() {
            if let (Some(from), Some(to)) = (&graph_edge.from, &graph_edge.to) {
                let capacity = compute_belt_capacity(segment, graph_edge.belt);
                graph.add_edge(FlowEdge {
                    belt: graph_edge.belt,
                    from: from.node(),
                    to: to.node(),
                    throughput_capacity: capacity,
                });
            }
        }

        graph
    }
}

/// Computes the throughput capacity of a belt (items per tick).
fn compute_belt_capacity(segment: &Segment, belt_id: BeltId) -> ThroughputRate {
    if let Some(belt) = segment.belts().get(belt_id.idx()) {
        let items_per_tick = belt.speed() as u64 / ITEM_SIZE as u64;
        ThroughputRate::items_per_tick(items_per_tick)
    } else {
        ThroughputRate::zero()
    }
}

// =============================================================================
// LCM Calculation for Factory Cycles
// =============================================================================

/// Computes the LCM of all factory cycle times.
pub fn compute_lcm_cycle(ticks_per_cycle: impl Iterator<Item = u16>) -> Ticks {
    // Widen to u64 for intermediate LCM computation to avoid overflow,
    // then saturate back to Ticks (u32).
    let result = ticks_per_cycle.fold(
        1u64,
        |acc, tpc| if tpc > 0 { lcm(acc, tpc as u64) } else { acc },
    );
    result.min(Ticks::MAX as u64) as Ticks
}

// =============================================================================
// Throughput Validation
// =============================================================================

impl FlowGraph {
    /// Validates belt throughput: each belt must have capacity >= required throughput.
    ///
    /// For each edge, the belt's capacity must be >= the production rate of
    /// all upstream producers that flow through this belt.
    pub fn validate_belt_throughput(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        for edge in &self.edges {
            // For a belt from A to B, the required throughput is the production
            // rate of A (for items that flow to B) divided proportionally across
            // A's output edges.
            //
            // Simplified approach: if source has production, all of it flows through
            // this belt (conservative - could be split across multiple outputs).
            let upstream_rate = self.total_production_at(edge.from);

            if !edge.throughput_capacity.can_satisfy(&upstream_rate) {
                errors.push(ValidationError::BeltSpeedInsufficient {
                    belt: edge.belt,
                    required: upstream_rate,
                    capacity: edge.throughput_capacity,
                });
            }
        }

        errors
    }

    /// Validates router throughput: each router must have sufficient I/O capacity.
    ///
    /// For each router:
    /// - Sum all input belt capacities
    /// - Sum all output belt capacities
    /// - Sum all upstream production flowing into the router
    /// - Verify: upstream_production <= min(input_capacity, output_capacity)
    pub fn validate_router_throughput(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        // Collect routers
        for &node in &self.nodes {
            if let GraphNode::Router(router_id) = node {
                let router_node = GraphNode::Router(router_id);

                // Sum input belt capacities
                let input_capacity = self
                    .incoming_edges(router_node)
                    .map(|e| e.throughput_capacity)
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate));

                // Sum output belt capacities
                let output_capacity = self
                    .outgoing_edges(router_node)
                    .map(|e| e.throughput_capacity)
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate));

                // Sum upstream production (items flowing into this router)
                let upstream_production = self.compute_incoming_throughput(router_node);

                // Router capacity is the minimum of input and output
                let router_capacity = input_capacity.min(&output_capacity);

                if !router_capacity.can_satisfy(&upstream_production) {
                    errors.push(ValidationError::RouterBottleneck {
                        router: router_id,
                        input_capacity,
                        output_capacity,
                        required_throughput: upstream_production,
                    });
                }
            }
        }

        errors
    }

    /// Validates production balance: each consumer must have sufficient upstream supply.
    ///
    /// For each consuming node, traces upstream through the flow graph (including
    /// through routers) to sum all producer rates and verify >= consumption rate.
    pub fn validate_production_balance(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        // For each node that consumes items
        for &node in &self.nodes {
            // Only check non-router nodes for production deficits
            if !node.is_router()
                && let Some(consumption) = self.node_consumption.get(&node)
            {
                let node_id = node.to_node_id();
                for (&item_type, &required_rate) in consumption {
                    // Trace upstream to find total production of this item type
                    let available = self.trace_upstream_production(node, item_type);

                    if !available.can_satisfy(&required_rate) {
                        errors.push(ValidationError::ProductionDeficit {
                            consumer: node_id,
                            item_type,
                            required: required_rate,
                            available,
                        });
                    }
                }
            }
        }

        errors
    }

    /// Computes total production rate at a node (sum across all item types).
    fn total_production_at(&self, node: GraphNode) -> ThroughputRate {
        self.node_production
            .get(&node)
            .map(|rates| {
                rates
                    .values()
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(rate))
            })
            .unwrap_or_else(ThroughputRate::zero)
    }

    /// Computes incoming throughput to a node (sum of upstream production).
    fn compute_incoming_throughput(&self, node: GraphNode) -> ThroughputRate {
        self.incoming_edges(node)
            .map(|e| self.total_production_at(e.from))
            .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate))
    }

    /// Traces upstream from a node to find total production of a specific item type.
    ///
    /// This recursively follows incoming edges, passing through routers,
    /// to sum all production of the given item type.
    fn trace_upstream_production(&self, node: GraphNode, item_type: ItemType) -> ThroughputRate {
        let mut visited = HashSet::new();
        self.trace_upstream_production_inner(node, item_type, &mut visited)
    }

    fn trace_upstream_production_inner(
        &self,
        node: GraphNode,
        item_type: ItemType,
        visited: &mut HashSet<GraphNode>,
    ) -> ThroughputRate {
        if !visited.insert(node) {
            // Already visited (cycle detection)
            return ThroughputRate::zero();
        }

        let mut total = ThroughputRate::zero();

        // Check if this node produces the item
        if let Some(production) = self.node_production.get(&node)
            && let Some(&rate) = production.get(&item_type)
        {
            total = total.add(&rate);
        }

        // Trace through incoming edges
        for edge in self.incoming_edges(node).collect::<Vec<_>>() {
            let upstream = self.trace_upstream_production_inner(edge.from, item_type, visited);
            total = total.add(&upstream);
        }

        total
    }
}

/// Validates a segment's throughput characteristics.
///
/// This performs all throughput-related validation:
/// - Belt capacity vs. required throughput
/// - Router bottleneck detection
/// - Production/consumption balance
pub fn validate_throughput(graph: &FlowGraph) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    errors.extend(graph.validate_belt_throughput());
    errors.extend(graph.validate_router_throughput());
    errors.extend(graph.validate_production_balance());
    errors
}

// =============================================================================
// Compilation Eligibility Validation
// =============================================================================

use super::compiled_state::{ExternalInput, ExternalOutput};

/// Result of compilation eligibility validation.
#[derive(Debug, Clone)]
pub struct CompilationEligibility {
    /// Whether the segment is eligible for compilation.
    pub is_eligible: bool,
    /// Errors that prevent compilation.
    pub errors: Vec<ValidationError>,
    /// Source factories (no intra-segment inputs).
    pub source_factories: Vec<FactoryId>,
    /// Exit factories (no intra-segment outputs).
    pub exit_factories: Vec<FactoryId>,
    /// All factories that would execute during compiled mode.
    pub executed_factories: Vec<FactoryId>,
    /// Intermediate factories that would be skipped.
    pub intermediate_factories: Vec<FactoryId>,
    /// Power network ID (if all factories are on the same network).
    pub power_network_id: Option<PowerNetworkId>,
    /// External outputs: factory outputs that connect to storage.
    pub external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>>,
    /// External inputs: factory inputs that connect from storage.
    pub external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>>,
}

impl CompilationEligibility {
    /// Creates a new eligibility result indicating failure.
    pub fn ineligible(errors: Vec<ValidationError>) -> Self {
        Self {
            is_eligible: false,
            errors,
            source_factories: Vec::new(),
            exit_factories: Vec::new(),
            executed_factories: Vec::new(),
            intermediate_factories: Vec::new(),
            power_network_id: None,
            external_outputs: BTreeMap::new(),
            external_inputs: BTreeMap::new(),
        }
    }

    /// Creates a new eligibility result indicating success.
    pub fn eligible(
        source_factories: Vec<FactoryId>,
        exit_factories: Vec<FactoryId>,
        executed_factories: Vec<FactoryId>,
        intermediate_factories: Vec<FactoryId>,
        power_network_id: Option<PowerNetworkId>,
        external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>>,
        external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>>,
    ) -> Self {
        Self {
            is_eligible: true,
            errors: Vec::new(),
            source_factories,
            exit_factories,
            executed_factories,
            intermediate_factories,
            power_network_id,
            external_outputs,
            external_inputs,
        }
    }
}

/// Validates whether a segment is eligible for compilation.
///
/// Compilation requirements:
/// 1. Single power network - all powered factories must be on the same network
/// 2. Balanced throughput - production/consumption rates must balance
/// 3. Factory readiness - executed factories must be able to start/continue cycles
///
/// Returns eligibility result with source/exit/executed factory classifications.
pub fn validate_compilation_eligibility(
    segment: &Segment,
    slot_limit_registry: &SlotLimitConfigRegistry,
) -> CompilationEligibility {
    let mut errors = Vec::new();

    // Build flow graph for analysis
    let flow_graph = FlowGraph::build(segment);

    // 1. Check single power network
    let power_network_id = validate_single_power_network(segment);
    if let Err(ref network_ids) = power_network_id {
        errors.push(ValidationError::MultipleNetworksInCompiledSegment {
            network_ids: network_ids.clone(),
        });
    }

    // 1b. Reject fluid factories (not yet supported in compiled mode)
    {
        let mut fluid_factories = Vec::new();
        for fid_idx in 0..segment.factory_arrays().len() {
            let fid = FactoryId::new(fid_idx as u16);
            if let Some(config) = segment.factory_arrays().config(fid)
                && (!config.fluid_inputs.is_empty() || !config.fluid_outputs.is_empty())
            {
                fluid_factories.push(fid);
            }
        }
        if !fluid_factories.is_empty() {
            errors.push(ValidationError::FluidFactoriesInCompiledSegment {
                factories: fluid_factories,
            });
        }
    }

    // 2. Check throughput balance
    errors.extend(validate_throughput(&flow_graph));

    // 3. Identify factory classifications
    let source_nodes = flow_graph.source_nodes();
    let dest_nodes = flow_graph.dest_nodes();

    // Extract factory IDs from NodeIds
    let source_factories: Vec<FactoryId> = source_nodes
        .iter()
        .filter_map(|node| match node {
            NodeId::Factory(fid) => Some(*fid),
            _ => None,
        })
        .collect();

    let exit_factories: Vec<FactoryId> = dest_nodes
        .iter()
        .filter_map(|node| match node {
            NodeId::Factory(fid) => Some(*fid),
            _ => None,
        })
        .collect();

    // Executed factories = sources + exits + power generators
    let mut executed_set: HashSet<FactoryId> = HashSet::new();
    executed_set.extend(source_factories.iter().copied());
    executed_set.extend(exit_factories.iter().copied());

    // Add power generators to executed set
    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        if let Some(config) = segment.factory_arrays().config(fid)
            && config.power_role.is_producer()
        {
            executed_set.insert(fid);
        }
    }

    // `executed_factories` is iterated every tick by `run_compiled` and
    // accesses parallel SoA arrays in `factory_arrays` (remaining_ticks,
    // configs, etc.). Sort by index for (a) deterministic iteration order
    // — `HashSet` is non-deterministic — and (b) cache-friendly sequential
    // access to those arrays.
    let mut executed_factories: Vec<FactoryId> = executed_set.iter().copied().collect();
    executed_factories.sort_by_key(|f| f.idx());

    // Intermediate factories = all factories - executed factories.
    // Ordered by construction (0..n).
    let intermediate_factories: Vec<FactoryId> = (0..segment.factory_arrays().len())
        .map(|i| FactoryId::new(i as u16))
        .filter(|fid| !executed_set.contains(fid))
        .collect();

    // 4. Check factory readiness (executed factories must be able to run)
    errors.extend(validate_factory_readiness(
        segment,
        &executed_factories,
        slot_limit_registry,
    ));

    // 5. Validate external/internal I/O classification + build the I/O maps
    //    in one pass. Detects two structural problems before they can violate
    //    conservation in `run_compiled`:
    //      - mixed external+internal edges on the same side of an executed
    //        factory (under-determined recipe-quantity attribution);
    //      - multiple external storage edges feeding the same factory slot
    //        (ambiguous storage→recipe-item mapping).
    //    `StationSlot` edges are treated as internal here: compiled mode does
    //    not yet drain/fill drone station slots, so a station-fed executed
    //    factory must be all-internal on that side or the segment is rejected.
    let (io_errors, external_outputs, external_inputs) =
        validate_and_build_external_io(segment, &executed_set);
    errors.extend(io_errors);

    if !errors.is_empty() {
        return CompilationEligibility::ineligible(errors);
    }

    // Extract the power network ID from the result (already reported error above if Err)
    let network_id = power_network_id.unwrap_or_default();

    CompilationEligibility::eligible(
        source_factories,
        exit_factories,
        executed_factories,
        intermediate_factories,
        network_id,
        external_outputs,
        external_inputs,
    )
}

/// Validates I/O classification and builds external I/O maps in one pass.
///
/// For each executed factory, walks the segment's graph edges and:
///   - emits `MixedExternalInternalIO` if the factory has both external
///     (storage) and internal (factory/router/station-slot/dangling) edges
///     on the same side;
///   - emits `AmbiguousExternalIO` if two or more external storage edges
///     feed the same factory slot;
///   - otherwise records each external storage edge in the I/O map keyed by
///     factory and recipe slot index, so each recipe input/output gets
///     exactly one storage attribution.
#[allow(clippy::type_complexity)] // local helper; tuple shape is the natural return.
fn validate_and_build_external_io(
    segment: &Segment,
    executed_set: &HashSet<FactoryId>,
) -> (
    Vec<ValidationError>,
    BTreeMap<FactoryId, Vec<ExternalOutput>>,
    BTreeMap<FactoryId, Vec<ExternalInput>>,
) {
    // `BTreeMap` instead of `HashMap` everywhere here so iteration is by
    // key order — deterministic across processes — without an explicit
    // `.sort()` step. The N is tiny (one entry per executed factory; one
    // entry per slot index per factory), so log-N lookup vs O(1) is a wash.
    #[derive(Default)]
    struct SlotMapping {
        /// slot index → external storages feeding this input slot
        input_external: BTreeMap<usize, Vec<StorageId>>,
        /// slot index → external storages drained by this output slot
        output_external: BTreeMap<usize, Vec<StorageId>>,
        has_internal_inputs: bool,
        has_internal_outputs: bool,
    }

    let mut per_factory: BTreeMap<FactoryId, SlotMapping> = BTreeMap::new();

    // Walk every graph edge and classify each side independently. Dangling
    // endpoints (`Some, None` and `None, Some`) count as internal-side I/O on
    // whichever endpoint touches an executed factory: a "connected to nothing"
    // upstream/downstream is not external storage and the recipe-quantity
    // attribution is under-determined, just like a true internal edge.
    for edge in segment.graph_edges() {
        // Input side: edge points TO an executed factory's input slot.
        if let Some(to) = &edge.to
            && let GraphNode::Factory(fid) = to.node()
            && executed_set.contains(&fid)
            && to.kind().is_input()
        {
            let entry = per_factory.entry(fid).or_default();
            match edge.from.as_ref().map(|f| f.node()) {
                Some(GraphNode::Storage(sid)) => {
                    entry
                        .input_external
                        .entry(to.index())
                        .or_default()
                        .push(sid);
                }
                // Internal: factory / router / station-slot, OR dangling source.
                _ => {
                    entry.has_internal_inputs = true;
                }
            }
        }

        // Output side: edge points FROM an executed factory's output slot.
        if let Some(from) = &edge.from
            && let GraphNode::Factory(fid) = from.node()
            && executed_set.contains(&fid)
            && from.kind().is_output()
        {
            let entry = per_factory.entry(fid).or_default();
            match edge.to.as_ref().map(|t| t.node()) {
                Some(GraphNode::Storage(sid)) => {
                    entry
                        .output_external
                        .entry(from.index())
                        .or_default()
                        .push(sid);
                }
                // Internal: factory / router / station-slot, OR dangling sink.
                _ => {
                    entry.has_internal_outputs = true;
                }
            }
        }
    }

    let mut errors = Vec::new();
    let mut external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>> = BTreeMap::new();
    let mut external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>> = BTreeMap::new();

    // BTreeMap iteration is in key (FactoryId) order — naturally stable
    // for error reporting without an explicit sort.
    for (fid, mapping) in &per_factory {
        let fid = *fid;

        // Mixed I/O check: any external + any internal on the same side
        if !mapping.input_external.is_empty() && mapping.has_internal_inputs {
            errors.push(ValidationError::MixedExternalInternalIO {
                factory: fid,
                on_input_side: true,
            });
        }
        if !mapping.output_external.is_empty() && mapping.has_internal_outputs {
            errors.push(ValidationError::MixedExternalInternalIO {
                factory: fid,
                on_input_side: false,
            });
        }

        // Ambiguous-slot check (BTreeMap iterates by slot_index — sorted)
        for (&slot_index, storages) in &mapping.input_external {
            if storages.len() > 1 {
                errors.push(ValidationError::AmbiguousExternalIO {
                    factory: fid,
                    slot_index,
                    on_input_side: true,
                });
            }
        }
        for (&slot_index, storages) in &mapping.output_external {
            if storages.len() > 1 {
                errors.push(ValidationError::AmbiguousExternalIO {
                    factory: fid,
                    slot_index,
                    on_input_side: false,
                });
            }
        }

        // Build the I/O maps, range-checking the slot index against the
        // recipe. An out-of-range slot is an error rather than a silent
        // drop — silently ignoring the edge would let compiled mode run
        // the factory while a real graph connection went unaccounted for.
        let Some(config) = segment.factory_arrays().config(fid) else {
            continue;
        };

        for (&slot_index, storages) in &mapping.input_external {
            if storages.len() != 1 {
                continue;
            }
            let Some(input_req) = config.input_requirements().get(slot_index) else {
                errors.push(ValidationError::OutOfRangeFactorySlot {
                    factory: fid,
                    slot_index,
                    on_input_side: true,
                });
                continue;
            };
            external_inputs.entry(fid).or_default().push(ExternalInput {
                storage: storages[0],
                item_type: input_req.item_type,
                quantity: input_req.quantity,
            });
        }
        for (&slot_index, storages) in &mapping.output_external {
            if storages.len() != 1 {
                continue;
            }
            let Some(product) = config.output_products().get(slot_index) else {
                errors.push(ValidationError::OutOfRangeFactorySlot {
                    factory: fid,
                    slot_index,
                    on_input_side: false,
                });
                continue;
            };
            external_outputs
                .entry(fid)
                .or_default()
                .push(ExternalOutput {
                    storage: storages[0],
                    item_type: product.item_type,
                    quantity: product.quantity,
                });
        }
    }

    (errors, external_outputs, external_inputs)
}

/// Validates that all powered factories are on the same power network.
///
/// Returns Ok(Some(network_id)) if all on same network,
/// Ok(None) if no powered factories,
/// Err(network_ids) if multiple networks found.
fn validate_single_power_network(
    segment: &Segment,
) -> Result<Option<PowerNetworkId>, Vec<PowerNetworkId>> {
    let mut network_ids: HashSet<PowerNetworkId> = HashSet::new();

    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        if let Some(config) = segment.factory_arrays().config(fid)
            && let Some(network_id) = config.network_id
        {
            network_ids.insert(network_id);
        }
    }

    match network_ids.len() {
        0 => Ok(None),
        1 => Ok(network_ids.into_iter().next()),
        _ => Err(network_ids.into_iter().collect()),
    }
}

/// Validates that executed factories are ready for compiled execution.
///
/// Each executed factory must either:
/// - Be mid-cycle (remaining_ticks > 0), OR
/// - Be able to start a new cycle (using can_start_cycle check)
///
/// **Compile-time-only check.** This is asked once at compile and the answer
/// is then thrown away — exit factories explicitly skip the input check at
/// runtime (the user's rule: their inputs are intra-segment intermediate
/// flow, trusted by the throughput validator). Source factories' external
/// input availability is rechecked dynamically inside `run_compiled` and
/// surfaces as `DecompileReason::SourceInputDepleted`. Don't refactor this
/// helper into a runtime check expecting it to gate per-cycle execution; the
/// runtime path is intentionally different.
fn validate_factory_readiness(
    segment: &Segment,
    executed_factories: &[FactoryId],
    slot_limit_registry: &SlotLimitConfigRegistry,
) -> Vec<ValidationError> {
    let mut errors = Vec::new();

    for &fid in executed_factories {
        let remaining = segment.factory_arrays().remaining_ticks_in_cycle(fid);

        // If mid-cycle, factory is ready
        if remaining > 0 {
            continue;
        }

        // Otherwise, check if factory can start a cycle
        if let Some(config) = segment.factory_arrays().config(fid) {
            // can_start_cycle returns true if all inputs are satisfied
            let slot_limit_config =
                slot_limit_registry.get(segment.factory_arrays().slot_limit_config_id(fid));
            let can_start = segment.factory_arrays().can_start_cycle(
                fid,
                config.input_requirements(),
                config.output_products(),
                segment.connection_buffers(),
                slot_limit_config,
            );

            if !can_start {
                // Factory cannot start - report requirements as missing
                let missing_inputs: Vec<(ItemType, u16, u16)> = config
                    .input_requirements()
                    .iter()
                    .map(|req| (req.item_type, req.quantity, 0u16))
                    .collect();

                if !missing_inputs.is_empty() {
                    errors.push(ValidationError::ExitFactoryNotReady {
                        factory: fid,
                        missing_inputs,
                    });
                }
            }
        }
    }

    errors
}
