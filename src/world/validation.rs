//! Validation module for segment compilation eligibility.
//!
//! This module provides tools to determine whether a segment is eligible for
//! compilation - replacing per-tick component execution with aggregated
//! "mega-factory" execution.

use std::collections::{HashMap, HashSet};

use crate::logistics::{BeltId, RouterId};
use crate::production::FactoryId;
use crate::types::{ItemType, Ticks};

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
    pub fn add(&self, other: &Self) -> Self {
        if self.items == 0 {
            return *other;
        }
        if other.items == 0 {
            return *self;
        }
        // a/b + c/d = (a*d + c*b) / (b*d)
        let new_per_ticks = self.per_ticks * other.per_ticks;
        let new_items = self.items * other.per_ticks + other.items * self.per_ticks;
        Self {
            items: new_items,
            per_ticks: new_per_ticks,
        }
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
use crate::types::ITEM_SIZE;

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

/// Finds what FlowNode feeds into a belt (could be Node or Router).
#[allow(dead_code)]
pub fn find_belt_source(segment: &Segment, belt_id: BeltId) -> Option<FlowNode> {
    // Check edges first (Node sources)
    for edge in segment.edges() {
        if edge.belt == belt_id {
            return Some(FlowNode::Node(edge.from.node));
        }
    }
    // Check router outputs (Router sources)
    for rid in 0..segment.router_arrays().len() {
        let router_id = RouterId(rid);
        for output_belt in segment.router_arrays().all_output_belts(router_id) {
            if output_belt == belt_id {
                return Some(FlowNode::Router(router_id));
            }
        }
    }
    None
}

/// Finds what FlowNode a belt feeds into (could be Node or Router).
#[allow(dead_code)]
pub fn find_belt_dest(segment: &Segment, belt_id: BeltId) -> Option<FlowNode> {
    // Check edges first (Node destinations)
    for edge in segment.edges() {
        if edge.belt == belt_id {
            return Some(FlowNode::Node(edge.to.node));
        }
    }
    // Check router inputs (Router destinations)
    for rid in 0..segment.router_arrays().len() {
        let router_id = RouterId(rid);
        for input_belt in segment.router_arrays().all_input_belts(router_id) {
            if input_belt == belt_id {
                return Some(FlowNode::Router(router_id));
            }
        }
    }
    None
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throughput_rate_can_satisfy() {
        let rate_10_per_5 = ThroughputRate::new(10, 5); // 2 items/tick
        let rate_4_per_2 = ThroughputRate::new(4, 2); // 2 items/tick
        let rate_3_per_1 = ThroughputRate::new(3, 1); // 3 items/tick

        assert!(rate_10_per_5.can_satisfy(&rate_4_per_2)); // 2 >= 2
        assert!(!rate_10_per_5.can_satisfy(&rate_3_per_1)); // 2 < 3
        assert!(rate_3_per_1.can_satisfy(&rate_10_per_5)); // 3 >= 2
    }

    #[test]
    fn throughput_rate_add() {
        let rate_a = ThroughputRate::new(2, 3); // 2/3 items/tick
        let rate_b = ThroughputRate::new(1, 2); // 1/2 items/tick
        let sum = rate_a.add(&rate_b);

        // 2/3 + 1/2 = 4/6 + 3/6 = 7/6
        assert_eq!(sum.items, 7);
        assert_eq!(sum.per_ticks, 6);
    }

    #[test]
    fn gcd_and_lcm() {
        assert_eq!(gcd(12, 8), 4);
        assert_eq!(gcd(17, 13), 1);
        assert_eq!(lcm(4, 6), 12);
        assert_eq!(lcm(3, 5), 15);
    }

    #[test]
    fn flow_graph_source_dest_detection() {
        let mut graph = FlowGraph::new();

        let factory1 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let factory2 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let router = FlowNode::Router(RouterId(0));
        let factory3 = FlowNode::Node(NodeId::Factory(FactoryId(2)));

        graph.add_node(factory1);
        graph.add_node(factory2);
        graph.add_node(router);
        graph.add_node(factory3);

        // F1 -> Router, F2 -> Router, Router -> F3
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: factory1,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: factory2,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: router,
            to: factory3,
            throughput_capacity: ThroughputRate::items_per_tick(20),
        });

        let sources = graph.source_nodes();
        let dests = graph.dest_nodes();

        // F1 and F2 are sources (no inputs)
        assert_eq!(sources.len(), 2);
        assert!(sources.contains(&NodeId::Factory(FactoryId(0))));
        assert!(sources.contains(&NodeId::Factory(FactoryId(1))));

        // F3 is destination (no outputs)
        assert_eq!(dests.len(), 1);
        assert!(dests.contains(&NodeId::Factory(FactoryId(2))));
    }

    #[test]
    fn segment_validation_detects_sources_and_dests() {
        use crate::logistics::{
            Belt, BufferedInputConnection, BufferedOutputConnection, RouterArrays,
        };
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;
        use crate::world::segment::{ConnectionHandle, ConnectionKind, Edge, Segment};

        // Create a simple segment: Factory0 -> Belt0 -> Factory1
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0: produces item type 1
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

        // Factory 1: consumes item type 1
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 5,
            }],
            input_connections: vec![BufferedInputConnection::new(10, Some(vec![1]))],
            output_products: vec![],
            output_connections: vec![],
            ticks_per_cycle: 10,
        });

        // Belt from Factory0 output to Factory1 input
        let belt = Belt::new(1000, 128); // length 1000, speed 128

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

        let segment = Segment::new(
            vec![belt],
            factory_arrays,
            RouterArrays::new(),
            vec![],
            edges,
        );

        let result = segment.validate();

        // Factory0 is a source (no inputs)
        assert!(result.source_nodes.contains(&NodeId::Factory(FactoryId(0))));
        // Factory1 is a destination (no outputs)
        assert!(result.dest_nodes.contains(&NodeId::Factory(FactoryId(1))));
        // Should be valid (has sources and dests)
        assert!(result.is_valid, "Segment should be valid");
        assert!(result.errors.is_empty(), "Should have no errors");
    }

    #[test]
    fn segment_validation_rejects_cycle_only() {
        use crate::logistics::{
            Belt, BufferedInputConnection, BufferedOutputConnection, RouterArrays,
        };
        use crate::production::{FactoryArrays, FactoryCoreParams};
        use crate::types::ItemBatch;
        use crate::world::segment::{ConnectionHandle, ConnectionKind, Edge, Segment};

        // Create a cycle: Factory0 -> Factory1 -> Factory0
        let mut factory_arrays = FactoryArrays::new();

        // Factory 0: produces item 1, consumes item 2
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

        // Factory 1: produces item 2, consumes item 1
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

        // Belt 0: Factory0 -> Factory1
        // Belt 1: Factory1 -> Factory0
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

        let segment = Segment::new(belts, factory_arrays, RouterArrays::new(), vec![], edges);

        let result = segment.validate();

        // No sources or dests (it's a pure cycle)
        assert!(result.source_nodes.is_empty(), "Should have no sources");
        assert!(result.dest_nodes.is_empty(), "Should have no dests");
        // Should be invalid
        assert!(!result.is_valid, "Cycle-only segment should be invalid");
        assert!(!result.errors.is_empty(), "Should have errors");
    }

    #[test]
    fn validates_belt_throughput_insufficient() {
        // Create a scenario where belt speed < production rate
        let mut graph = FlowGraph::new();

        let producer = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let consumer = FlowNode::Node(NodeId::Factory(FactoryId(1)));

        graph.add_node(producer);
        graph.add_node(consumer);

        // Producer makes 10 items per tick
        graph.set_production(producer, 1, ThroughputRate::items_per_tick(10));
        graph.set_consumption(consumer, 1, ThroughputRate::items_per_tick(10));

        // Belt can only handle 5 items per tick
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer,
            to: consumer,
            throughput_capacity: ThroughputRate::items_per_tick(5),
        });

        let errors = graph.validate_belt_throughput();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            ValidationError::BeltSpeedInsufficient { belt, .. } if *belt == BeltId(0)
        ));
    }

    #[test]
    fn validates_production_balance() {
        // Create a scenario where production < consumption
        let mut graph = FlowGraph::new();

        let producer = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let consumer = FlowNode::Node(NodeId::Factory(FactoryId(1)));

        graph.add_node(producer);
        graph.add_node(consumer);

        // Producer makes 5 items per 10 ticks
        graph.set_production(producer, 1, ThroughputRate::new(5, 10));
        // Consumer needs 10 items per 10 ticks
        graph.set_consumption(consumer, 1, ThroughputRate::new(10, 10));

        // Belt connection
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer,
            to: consumer,
            throughput_capacity: ThroughputRate::items_per_tick(100), // plenty of capacity
        });

        let errors = graph.validate_production_balance();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            ValidationError::ProductionDeficit { consumer: c, item_type: 1, .. }
                if *c == NodeId::Factory(FactoryId(1))
        ));
    }

    #[test]
    fn validates_router_bottleneck() {
        // Create a scenario where router is a bottleneck
        let mut graph = FlowGraph::new();

        let producer1 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let producer2 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let router = FlowNode::Router(RouterId(0));
        let consumer = FlowNode::Node(NodeId::Factory(FactoryId(2)));

        graph.add_node(producer1);
        graph.add_node(producer2);
        graph.add_node(router);
        graph.add_node(consumer);

        // Both producers make 10 items per tick = 20 total
        graph.set_production(producer1, 1, ThroughputRate::items_per_tick(10));
        graph.set_production(producer2, 1, ThroughputRate::items_per_tick(10));
        graph.set_consumption(consumer, 1, ThroughputRate::items_per_tick(20));

        // Input belts can handle 10 each
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer1,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: producer2,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Output belt can only handle 15 (bottleneck!)
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: router,
            to: consumer,
            throughput_capacity: ThroughputRate::items_per_tick(15),
        });

        let errors = graph.validate_router_throughput();
        assert_eq!(errors.len(), 1);
        assert!(matches!(
            &errors[0],
            ValidationError::RouterBottleneck { router: r, .. } if *r == RouterId(0)
        ));
    }

    #[test]
    fn validates_production_through_router() {
        // Create M:N manifold pattern through a router
        let mut graph = FlowGraph::new();

        let producer1 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let producer2 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let router = FlowNode::Router(RouterId(0));
        let consumer = FlowNode::Node(NodeId::Factory(FactoryId(2)));

        graph.add_node(producer1);
        graph.add_node(producer2);
        graph.add_node(router);
        graph.add_node(consumer);

        // Producers make 5 items each per tick = 10 total
        graph.set_production(producer1, 1, ThroughputRate::items_per_tick(5));
        graph.set_production(producer2, 1, ThroughputRate::items_per_tick(5));
        // Consumer needs 10 per tick (exactly matches)
        graph.set_consumption(consumer, 1, ThroughputRate::items_per_tick(10));

        // Belts with enough capacity
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer1,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: producer2,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: router,
            to: consumer,
            throughput_capacity: ThroughputRate::items_per_tick(20),
        });

        // Should trace production through the router
        let available =
            graph.trace_upstream_production(FlowNode::Node(NodeId::Factory(FactoryId(2))), 1);
        assert!(
            available.can_satisfy(&ThroughputRate::items_per_tick(10)),
            "Should trace 10 items/tick through router"
        );

        // No production balance errors
        let errors = graph.validate_production_balance();
        assert!(
            errors.is_empty(),
            "Should have no production balance errors"
        );
    }

    #[test]
    fn compute_cycle_sccs_detects_simple_cycle() {
        // Create a simple 2-node cycle: F0 -> F1 -> F0
        let mut graph = FlowGraph::new();

        let factory0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let factory1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));

        graph.add_node(factory0);
        graph.add_node(factory1);

        // F0 -> F1
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: factory0,
            to: factory1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        // F1 -> F0 (creates cycle)
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: factory1,
            to: factory0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        let sccs = graph.compute_cycle_sccs();

        // Should detect one SCC containing both factories
        assert_eq!(sccs.len(), 1, "Should find exactly one cycle SCC");
        assert_eq!(sccs[0].len(), 2, "SCC should contain 2 nodes");
        assert!(sccs[0].contains(&NodeId::Factory(FactoryId(0))));
        assert!(sccs[0].contains(&NodeId::Factory(FactoryId(1))));
    }

    #[test]
    fn compute_cycle_sccs_no_cycles() {
        // Create a DAG: F0 -> F1 -> F2 (no cycles)
        let mut graph = FlowGraph::new();

        let factory0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let factory1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let factory2 = FlowNode::Node(NodeId::Factory(FactoryId(2)));

        graph.add_node(factory0);
        graph.add_node(factory1);
        graph.add_node(factory2);

        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: factory0,
            to: factory1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: factory1,
            to: factory2,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        let sccs = graph.compute_cycle_sccs();

        // No cycles, so no SCCs with size > 1 or self-loops
        assert!(sccs.is_empty(), "Should find no cycle SCCs in a DAG");
    }

    #[test]
    fn compute_cycle_sccs_self_loop() {
        // Create a self-loop: F0 -> F0
        let mut graph = FlowGraph::new();

        let factory0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        graph.add_node(factory0);

        // Self-loop
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: factory0,
            to: factory0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        let sccs = graph.compute_cycle_sccs();

        // Should detect the self-loop as a cycle
        assert_eq!(sccs.len(), 1, "Should find one cycle SCC (self-loop)");
        assert_eq!(sccs[0].len(), 1, "Self-loop SCC should contain 1 node");
        assert!(sccs[0].contains(&NodeId::Factory(FactoryId(0))));
    }

    #[test]
    fn compute_cycle_sccs_multiple_cycles() {
        // Create two separate cycles:
        // Cycle 1: F0 -> F1 -> F0
        // Cycle 2: F2 -> F3 -> F2
        let mut graph = FlowGraph::new();

        let f0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let f1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let f2 = FlowNode::Node(NodeId::Factory(FactoryId(2)));
        let f3 = FlowNode::Node(NodeId::Factory(FactoryId(3)));

        graph.add_node(f0);
        graph.add_node(f1);
        graph.add_node(f2);
        graph.add_node(f3);

        // Cycle 1
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: f0,
            to: f1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: f1,
            to: f0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Cycle 2
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: f2,
            to: f3,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(3),
            from: f3,
            to: f2,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        let sccs = graph.compute_cycle_sccs();

        // Should find two separate cycle SCCs
        assert_eq!(sccs.len(), 2, "Should find exactly 2 cycle SCCs");
        for scc in &sccs {
            assert_eq!(scc.len(), 2, "Each SCC should contain 2 nodes");
        }
    }

    #[test]
    fn compute_cycle_sccs_excludes_routers() {
        // Create a cycle with a router in the middle: F0 -> Router -> F1 -> F0
        // The SCC should only include NodeIds, not the router
        let mut graph = FlowGraph::new();

        let f0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let f1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let router = FlowNode::Router(RouterId(0));

        graph.add_node(f0);
        graph.add_node(router);
        graph.add_node(f1);

        // F0 -> Router -> F1 -> F0
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: f0,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: router,
            to: f1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: f1,
            to: f0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        let sccs = graph.compute_cycle_sccs();

        // Should find one SCC but only containing the factory nodes
        assert_eq!(sccs.len(), 1, "Should find one cycle SCC");
        // Only 2 nodes because router is excluded
        assert_eq!(sccs[0].len(), 2, "SCC should only contain factory nodes");
        assert!(sccs[0].contains(&NodeId::Factory(FactoryId(0))));
        assert!(sccs[0].contains(&NodeId::Factory(FactoryId(1))));
    }

    #[test]
    fn validates_mn_manifold_2_producers_2_consumers() {
        // True M:N manifold: 2 producers -> 1 router -> 2 consumers
        //
        // Producer0 (5/tick) ──┐     ┌── Consumer0 (5/tick)
        //                      ├──R──┤
        // Producer1 (5/tick) ──┘     └── Consumer1 (5/tick)
        let mut graph = FlowGraph::new();

        let producer0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let producer1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let router = FlowNode::Router(RouterId(0));
        let consumer0 = FlowNode::Node(NodeId::Factory(FactoryId(2)));
        let consumer1 = FlowNode::Node(NodeId::Factory(FactoryId(3)));

        graph.add_node(producer0);
        graph.add_node(producer1);
        graph.add_node(router);
        graph.add_node(consumer0);
        graph.add_node(consumer1);

        // Each producer makes 5 items per tick (10 total)
        graph.set_production(producer0, 1, ThroughputRate::items_per_tick(5));
        graph.set_production(producer1, 1, ThroughputRate::items_per_tick(5));

        // Each consumer needs 5 items per tick (10 total, matches production)
        graph.set_consumption(consumer0, 1, ThroughputRate::items_per_tick(5));
        graph.set_consumption(consumer1, 1, ThroughputRate::items_per_tick(5));

        // Input belts: producers -> router
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer0,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: producer1,
            to: router,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Output belts: router -> consumers
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: router,
            to: consumer0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(3),
            from: router,
            to: consumer1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Verify production traces through router to both consumers
        let available_to_consumer0 = graph.trace_upstream_production(consumer0, 1);
        let available_to_consumer1 = graph.trace_upstream_production(consumer1, 1);

        assert!(
            available_to_consumer0.can_satisfy(&ThroughputRate::items_per_tick(5)),
            "Consumer0 should see 10 items/tick upstream (producers through router)"
        );
        assert!(
            available_to_consumer1.can_satisfy(&ThroughputRate::items_per_tick(5)),
            "Consumer1 should see 10 items/tick upstream (producers through router)"
        );

        // No production balance errors
        let balance_errors = graph.validate_production_balance();
        assert!(
            balance_errors.is_empty(),
            "M:N manifold should have balanced production: {:?}",
            balance_errors
        );

        // No router bottleneck
        let router_errors = graph.validate_router_throughput();
        assert!(
            router_errors.is_empty(),
            "Router should not be a bottleneck: {:?}",
            router_errors
        );
    }

    #[test]
    fn validates_mn_manifold_chained_routers() {
        // Multi-layer router chain: 3 producers -> R0 -> R1 -> 2 consumers
        //
        // Producer0 (4/tick) ──┐          ┌── Consumer0 (6/tick)
        // Producer1 (4/tick) ──┼── R0 ── R1 ──┤
        // Producer2 (4/tick) ──┘          └── Consumer1 (6/tick)
        let mut graph = FlowGraph::new();

        let producer0 = FlowNode::Node(NodeId::Factory(FactoryId(0)));
        let producer1 = FlowNode::Node(NodeId::Factory(FactoryId(1)));
        let producer2 = FlowNode::Node(NodeId::Factory(FactoryId(2)));
        let router0 = FlowNode::Router(RouterId(0));
        let router1 = FlowNode::Router(RouterId(1));
        let consumer0 = FlowNode::Node(NodeId::Factory(FactoryId(3)));
        let consumer1 = FlowNode::Node(NodeId::Factory(FactoryId(4)));

        graph.add_node(producer0);
        graph.add_node(producer1);
        graph.add_node(producer2);
        graph.add_node(router0);
        graph.add_node(router1);
        graph.add_node(consumer0);
        graph.add_node(consumer1);

        // Each producer makes 4 items per tick (12 total)
        graph.set_production(producer0, 1, ThroughputRate::items_per_tick(4));
        graph.set_production(producer1, 1, ThroughputRate::items_per_tick(4));
        graph.set_production(producer2, 1, ThroughputRate::items_per_tick(4));

        // Each consumer needs 6 items per tick (12 total, matches production)
        graph.set_consumption(consumer0, 1, ThroughputRate::items_per_tick(6));
        graph.set_consumption(consumer1, 1, ThroughputRate::items_per_tick(6));

        // Input belts: producers -> router0
        graph.add_edge(FlowEdge {
            belt: BeltId(0),
            from: producer0,
            to: router0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(1),
            from: producer1,
            to: router0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(2),
            from: producer2,
            to: router0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Chain belt: router0 -> router1
        graph.add_edge(FlowEdge {
            belt: BeltId(3),
            from: router0,
            to: router1,
            throughput_capacity: ThroughputRate::items_per_tick(15),
        });

        // Output belts: router1 -> consumers
        graph.add_edge(FlowEdge {
            belt: BeltId(4),
            from: router1,
            to: consumer0,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });
        graph.add_edge(FlowEdge {
            belt: BeltId(5),
            from: router1,
            to: consumer1,
            throughput_capacity: ThroughputRate::items_per_tick(10),
        });

        // Verify production traces through router chain to both consumers
        let available_to_consumer0 = graph.trace_upstream_production(consumer0, 1);
        let available_to_consumer1 = graph.trace_upstream_production(consumer1, 1);

        assert!(
            available_to_consumer0.can_satisfy(&ThroughputRate::items_per_tick(6)),
            "Consumer0 should see 12 items/tick upstream through router chain"
        );
        assert!(
            available_to_consumer1.can_satisfy(&ThroughputRate::items_per_tick(6)),
            "Consumer1 should see 12 items/tick upstream through router chain"
        );

        // No production balance errors
        let balance_errors = graph.validate_production_balance();
        assert!(
            balance_errors.is_empty(),
            "Chained router manifold should have balanced production: {:?}",
            balance_errors
        );

        // No router bottleneck at either router
        let router_errors = graph.validate_router_throughput();
        assert!(
            router_errors.is_empty(),
            "Neither router should be a bottleneck: {:?}",
            router_errors
        );
    }
}
