//! Validation module for segment compilation eligibility.
//!
//! This module provides tools to determine whether a segment is eligible for
//! compilation - replacing per-tick component execution with aggregated
//! "mega-factory" execution.

use std::collections::{HashMap, HashSet};

use crate::logistics::{BeltId, RouterId};
use crate::production::FactoryId;
use factory_types::{ItemType, Ticks};

use super::segment::NodeId;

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
        network_ids: Vec<crate::power::PowerNetworkId>,
    },
    /// Exit factory is not ready for compilation.
    /// Exit factories must either be mid-cycle OR have sufficient input items buffered.
    /// This prevents compiled mode from "creating items from nothing".
    ExitFactoryNotReady {
        /// The factory that isn't ready.
        factory: crate::production::FactoryId,
        /// Input requirements that aren't satisfied (item_type, needed, available).
        missing_inputs: Vec<(ItemType, u32, u32)>,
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

// =============================================================================
// Flow Graph Types
// =============================================================================

/// Extended node type for flow graph analysis.
///
/// This includes routers as pseudo-nodes for throughput validation,
/// even though they're not part of the regular `NodeId` enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FlowNode {
    /// A regular node (Factory, Storage, StationSlot).
    Node(NodeId),
    /// A router treated as a pseudo-node for flow analysis.
    Router(RouterId),
}

impl From<NodeId> for FlowNode {
    fn from(node: NodeId) -> Self {
        FlowNode::Node(node)
    }
}

impl From<RouterId> for FlowNode {
    fn from(router: RouterId) -> Self {
        FlowNode::Router(router)
    }
}

/// An edge in the flow graph (belt connecting two flow nodes).
#[derive(Debug, Clone)]
pub struct FlowEdge {
    /// The belt this edge represents.
    pub belt: BeltId,
    /// Source flow node.
    pub from: FlowNode,
    /// Destination flow node.
    pub to: FlowNode,
    /// Throughput capacity of the belt (items per tick).
    pub throughput_capacity: ThroughputRate,
}

/// Complete flow graph for validation.
///
/// This graph includes routers as pseudo-nodes, enabling throughput
/// analysis across M:N manifolds and multi-layer router chains.
#[derive(Debug, Clone, Default)]
pub struct FlowGraph {
    /// All nodes in the flow graph.
    nodes: Vec<FlowNode>,
    /// All edges in the flow graph.
    edges: Vec<FlowEdge>,
    /// Production rate per node per item type.
    node_production: HashMap<FlowNode, HashMap<ItemType, ThroughputRate>>,
    /// Consumption rate per node per item type.
    node_consumption: HashMap<FlowNode, HashMap<ItemType, ThroughputRate>>,
    /// Set of nodes for O(1) lookup.
    node_set: HashSet<FlowNode>,
}

impl FlowGraph {
    /// Creates a new empty flow graph.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a node to the flow graph.
    pub fn add_node(&mut self, node: FlowNode) {
        if self.node_set.insert(node) {
            self.nodes.push(node);
        }
    }

    /// Adds an edge to the flow graph.
    pub fn add_edge(&mut self, edge: FlowEdge) {
        self.edges.push(edge);
    }

    /// Sets the production rate for a node and item type.
    pub fn set_production(&mut self, node: FlowNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_production
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Sets the consumption rate for a node and item type.
    pub fn set_consumption(&mut self, node: FlowNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_consumption
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Returns all nodes in the flow graph.
    pub fn nodes(&self) -> &[FlowNode] {
        &self.nodes
    }

    /// Returns all edges in the flow graph.
    pub fn edges(&self) -> &[FlowEdge] {
        &self.edges
    }

    /// Returns the production rates for a node.
    pub fn production(&self, node: FlowNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_production.get(&node)
    }

    /// Returns the consumption rates for a node.
    pub fn consumption(&self, node: FlowNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_consumption.get(&node)
    }

    /// Returns all edges originating from a given node.
    pub fn outgoing_edges(&self, node: FlowNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.from == node)
    }

    /// Returns all edges targeting a given node.
    pub fn incoming_edges(&self, node: FlowNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.to == node)
    }

    /// Computes which nodes have intra-segment inputs.
    pub fn nodes_with_inputs(&self) -> HashSet<FlowNode> {
        self.edges.iter().map(|e| e.to).collect()
    }

    /// Computes which nodes have intra-segment outputs.
    pub fn nodes_with_outputs(&self) -> HashSet<FlowNode> {
        self.edges.iter().map(|e| e.from).collect()
    }

    /// Returns source nodes (nodes with no intra-segment inputs).
    /// Only returns actual nodes, not routers.
    pub fn source_nodes(&self) -> Vec<NodeId> {
        let has_input = self.nodes_with_inputs();
        self.nodes
            .iter()
            .filter_map(|&node| {
                if let FlowNode::Node(node_id) = node
                    && !has_input.contains(&node)
                {
                    return Some(node_id);
                }
                None
            })
            .collect()
    }

    /// Returns destination nodes (nodes with no intra-segment outputs).
    /// Only returns actual nodes, not routers.
    pub fn dest_nodes(&self) -> Vec<NodeId> {
        let has_output = self.nodes_with_outputs();
        self.nodes
            .iter()
            .filter_map(|&node| {
                if let FlowNode::Node(node_id) = node
                    && !has_output.contains(&node)
                {
                    return Some(node_id);
                }
                None
            })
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
        let mut node_to_idx: HashMap<FlowNode, usize> = HashMap::new();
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
                    .filter_map(|idx| {
                        if let FlowNode::Node(node_id) = self.nodes[idx] {
                            Some(node_id)
                        } else {
                            None
                        }
                    })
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
                lowlink[v] = lowlink[v].min(index[w]);
            }
        }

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

// =============================================================================
// Flow Graph Construction
// =============================================================================

use super::segment::{Segment, StorageId};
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
            let node = FlowNode::Node(NodeId::Factory(FactoryId(fid)));
            graph.add_node(node);

            // Set production and consumption rates
            if let Some(config) = segment.factory_arrays().config(FactoryId(fid)) {
                let ticks_per_cycle = segment.factory_arrays().ticks_per_cycle(FactoryId(fid));
                if ticks_per_cycle > 0 {
                    // Production rates
                    for product in &config.output_products {
                        graph.set_production(
                            node,
                            product.item_type,
                            ThroughputRate::new(product.quantity as u64, ticks_per_cycle),
                        );
                    }
                    // Consumption rates
                    for input in &config.input_requirements {
                        graph.set_consumption(
                            node,
                            input.item_type,
                            ThroughputRate::new(input.quantity as u64, ticks_per_cycle),
                        );
                    }
                }
            }
        }

        // 2. Add all storages as nodes
        for sid in 0..segment.storages().len() {
            graph.add_node(FlowNode::Node(NodeId::Storage(StorageId(sid))));
        }

        // 3. Add all routers as pseudo-nodes
        for rid in 0..segment.router_arrays().len() {
            graph.add_node(FlowNode::Router(RouterId(rid)));
        }

        // Build helper data structures for belt source/dest lookup
        let belt_sources = build_belt_source_map(segment);
        let belt_dests = build_belt_dest_map(segment);

        // 4. Add edges from the segment's edge list (direct node-to-node)
        for edge in segment.edges() {
            let capacity = compute_belt_capacity(segment, edge.belt);
            graph.add_edge(FlowEdge {
                belt: edge.belt,
                from: FlowNode::Node(edge.from.node),
                to: FlowNode::Node(edge.to.node),
                throughput_capacity: capacity,
            });
        }

        // 5. Add edges for router connections
        for rid in 0..segment.router_arrays().len() {
            let router_id = RouterId(rid);
            let router_node = FlowNode::Router(router_id);

            // Input belts: find their source and create edge -> Router
            for belt_id in segment.router_arrays().all_input_belts(router_id) {
                if let Some(source) = belt_sources.get(&belt_id) {
                    let capacity = compute_belt_capacity(segment, belt_id);
                    graph.add_edge(FlowEdge {
                        belt: belt_id,
                        from: *source,
                        to: router_node,
                        throughput_capacity: capacity,
                    });
                }
            }

            // Output belts: find their dest and create Router -> edge
            for belt_id in segment.router_arrays().all_output_belts(router_id) {
                if let Some(dest) = belt_dests.get(&belt_id) {
                    let capacity = compute_belt_capacity(segment, belt_id);
                    graph.add_edge(FlowEdge {
                        belt: belt_id,
                        from: router_node,
                        to: *dest,
                        throughput_capacity: capacity,
                    });
                }
            }
        }

        graph
    }
}

/// Builds a map from belt ID to its source FlowNode.
///
/// Sources are found by:
/// 1. Checking the segment's edge list (where edge.from.node is the source)
/// 2. Checking router output belts (where the router is the source)
fn build_belt_source_map(segment: &Segment) -> HashMap<BeltId, FlowNode> {
    let mut map = HashMap::new();

    // From edge list: belt's source is the edge's from node
    for edge in segment.edges() {
        map.insert(edge.belt, FlowNode::Node(edge.from.node));
    }

    // From router outputs: if a belt is in a router's output list, router is the source
    for rid in 0..segment.router_arrays().len() {
        let router_id = RouterId(rid);
        for belt_id in segment.router_arrays().all_output_belts(router_id) {
            map.insert(belt_id, FlowNode::Router(router_id));
        }
    }

    map
}

/// Builds a map from belt ID to its destination FlowNode.
///
/// Destinations are found by:
/// 1. Checking the segment's edge list (where edge.to.node is the dest)
/// 2. Checking router input belts (where the router is the dest)
fn build_belt_dest_map(segment: &Segment) -> HashMap<BeltId, FlowNode> {
    let mut map = HashMap::new();

    // From edge list: belt's dest is the edge's to node
    for edge in segment.edges() {
        map.insert(edge.belt, FlowNode::Node(edge.to.node));
    }

    // From router inputs: if a belt is in a router's input list, router is the dest
    for rid in 0..segment.router_arrays().len() {
        let router_id = RouterId(rid);
        for belt_id in segment.router_arrays().all_input_belts(router_id) {
            map.insert(belt_id, FlowNode::Router(router_id));
        }
    }

    map
}

/// Computes the throughput capacity of a belt (items per tick).
fn compute_belt_capacity(segment: &Segment, belt_id: BeltId) -> ThroughputRate {
    if let Some(belt) = segment.belts().get(belt_id.0) {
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
pub fn compute_lcm_cycle(ticks_per_cycle: impl Iterator<Item = Ticks>) -> Ticks {
    ticks_per_cycle.fold(1, |acc, tpc| if tpc > 0 { lcm(acc, tpc) } else { acc })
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
            if let FlowNode::Router(router_id) = node {
                let router_node = FlowNode::Router(router_id);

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
            if let FlowNode::Node(node_id) = node
                && let Some(consumption) = self.node_consumption.get(&node)
            {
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
    fn total_production_at(&self, node: FlowNode) -> ThroughputRate {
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
    fn compute_incoming_throughput(&self, node: FlowNode) -> ThroughputRate {
        self.incoming_edges(node)
            .map(|e| self.total_production_at(e.from))
            .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate))
    }

    /// Traces upstream from a node to find total production of a specific item type.
    ///
    /// This recursively follows incoming edges, passing through routers,
    /// to sum all production of the given item type.
    fn trace_upstream_production(&self, node: FlowNode, item_type: ItemType) -> ThroughputRate {
        let mut visited = HashSet::new();
        self.trace_upstream_production_inner(node, item_type, &mut visited)
    }

    fn trace_upstream_production_inner(
        &self,
        node: FlowNode,
        item_type: ItemType,
        visited: &mut HashSet<FlowNode>,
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
