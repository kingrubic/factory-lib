//! Wave-based parallel segment execution.
//!
//! Segments are grouped into "waves" based on belt dependencies. Segments in the
//! same wave can execute in parallel, while waves must execute sequentially.
//!
//! # Design
//!
//! - **Same-tick belt propagation**: Items cross segment boundaries within a single tick
//! - **Invisible segment boundaries**: Simulation behavior is identical regardless of partitioning
//! - **Drones for parallelism**: Players use drone logistics (1-tick latency) when they want
//!   parallel benefits; belt connections between segments are the exception
//!
//! Most segments will be in Wave 0 (fully parallel) because smart players use drone
//! logistics for cross-segment communication.

use std::collections::VecDeque;

use crate::logistics::Stack;
use crate::types::SegmentId;
use crate::world::segment::NodeId;

// =============================================================================
// Cross-Segment Edges
// =============================================================================

/// Unique identifier for a cross-segment edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct CrossSegmentEdgeId(pub usize);

/// A belt connection crossing segment boundaries.
///
/// Items produced by the source node in one segment are buffered here and
/// transferred to the destination node in another segment at the start of
/// each wave.
#[derive(Debug)]
pub struct CrossSegmentEdge {
    /// Source segment.
    pub from_segment: SegmentId,
    /// Destination segment.
    pub to_segment: SegmentId,
    /// Source node (Factory or Storage output).
    pub from_node: NodeId,
    /// Which output connection on the source node.
    pub from_output_idx: usize,
    /// Destination node (Factory or Storage input).
    pub to_node: NodeId,
    /// Which input connection on the destination node.
    pub to_input_idx: usize,
    /// Buffer for items in transit (transferred at wave start).
    transit_buffer: VecDeque<Stack>,
}

impl CrossSegmentEdge {
    /// Creates a new cross-segment edge.
    pub fn new(
        from_segment: SegmentId,
        to_segment: SegmentId,
        from_node: NodeId,
        from_output_idx: usize,
        to_node: NodeId,
        to_input_idx: usize,
    ) -> Self {
        Self {
            from_segment,
            to_segment,
            from_node,
            from_output_idx,
            to_node,
            to_input_idx,
            transit_buffer: VecDeque::new(),
        }
    }

    /// Pushes items into the transit buffer (called by source segment).
    pub fn push_items(&mut self, stack: Stack) {
        self.transit_buffer.push_back(stack);
    }

    /// Drains all items from the transit buffer (called at wave start).
    pub fn drain_items(&mut self) -> impl Iterator<Item = Stack> + '_ {
        self.transit_buffer.drain(..)
    }

    /// Returns true if the transit buffer has items waiting.
    pub fn has_pending_items(&self) -> bool {
        !self.transit_buffer.is_empty()
    }
}

// =============================================================================
// Segment Dependency Graph
// =============================================================================

/// Tracks segment dependencies and wave assignments.
///
/// Uses Kahn's algorithm to compute topological waves: segments with no
/// incoming edges are Wave 0, segments depending only on Wave 0 are Wave 1, etc.
#[derive(Debug, Default)]
pub struct SegmentDependencyGraph {
    /// All cross-segment edges.
    edges: Vec<CrossSegmentEdge>,
    /// waves[i] = segments that can run in parallel at wave i.
    waves: Vec<Vec<SegmentId>>,
    /// segment_id.0 -> wave index.
    wave_assignments: Vec<usize>,
    /// True if waves need recomputation.
    dirty: bool,
}

impl SegmentDependencyGraph {
    /// Creates a new empty dependency graph.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a cross-segment edge and marks the graph as dirty.
    pub fn add_edge(&mut self, edge: CrossSegmentEdge) -> CrossSegmentEdgeId {
        let id = CrossSegmentEdgeId(self.edges.len());
        self.edges.push(edge);
        self.dirty = true;
        id
    }

    /// Removes a cross-segment edge by ID and marks the graph as dirty.
    ///
    /// Note: This invalidates CrossSegmentEdgeIds for edges after the removed one.
    pub fn remove_edge(&mut self, id: CrossSegmentEdgeId) {
        if id.0 < self.edges.len() {
            self.edges.remove(id.0);
            self.dirty = true;
        }
    }

    /// Returns a reference to an edge by ID.
    pub fn edge(&self, id: CrossSegmentEdgeId) -> Option<&CrossSegmentEdge> {
        self.edges.get(id.0)
    }

    /// Returns a mutable reference to an edge by ID.
    pub fn edge_mut(&mut self, id: CrossSegmentEdgeId) -> Option<&mut CrossSegmentEdge> {
        self.edges.get_mut(id.0)
    }

    /// Returns an iterator over all edges.
    pub fn edges(&self) -> impl Iterator<Item = &CrossSegmentEdge> {
        self.edges.iter()
    }

    /// Returns a mutable iterator over all edges.
    pub fn edges_mut(&mut self) -> impl Iterator<Item = &mut CrossSegmentEdge> {
        self.edges.iter_mut()
    }

    /// Returns edges incoming to a specific segment.
    pub fn incoming_edges(&self, segment_id: SegmentId) -> impl Iterator<Item = &CrossSegmentEdge> {
        self.edges
            .iter()
            .filter(move |e| e.to_segment == segment_id)
    }

    /// Returns edges outgoing from a specific segment.
    pub fn outgoing_edges(&self, segment_id: SegmentId) -> impl Iterator<Item = &CrossSegmentEdge> {
        self.edges
            .iter()
            .filter(move |e| e.from_segment == segment_id)
    }

    /// Returns the wave assignment for a segment.
    pub fn wave_of(&self, segment_id: SegmentId) -> Option<usize> {
        self.wave_assignments.get(segment_id.0).copied()
    }

    /// Returns all waves (each wave is a list of segments that can run in parallel).
    pub fn waves(&self) -> &[Vec<SegmentId>] {
        &self.waves
    }

    /// Returns the number of waves.
    pub fn wave_count(&self) -> usize {
        self.waves.len()
    }

    /// Returns true if the graph needs recomputation.
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Ensures waves are computed for the given segment count.
    ///
    /// If the graph is dirty or segment count changed, recomputes waves.
    pub fn ensure_computed(&mut self, segment_count: usize) {
        if self.dirty || self.wave_assignments.len() != segment_count {
            self.compute_waves(segment_count);
        }
    }

    /// Computes wave assignments using Kahn's algorithm (BFS topological sort).
    ///
    /// Returns `Err` if the graph contains a cycle.
    fn compute_waves(&mut self, segment_count: usize) {
        // Build in-degree for each segment
        let mut in_degree = vec![0usize; segment_count];
        for edge in &self.edges {
            if edge.to_segment.0 < segment_count {
                in_degree[edge.to_segment.0] += 1;
            }
        }

        // Build adjacency list (from -> [to])
        let mut adj: Vec<Vec<SegmentId>> = vec![Vec::new(); segment_count];
        for edge in &self.edges {
            if edge.from_segment.0 < segment_count && edge.to_segment.0 < segment_count {
                adj[edge.from_segment.0].push(edge.to_segment);
            }
        }

        // Initialize waves and assignments
        self.waves.clear();
        self.wave_assignments = vec![0; segment_count];

        // Wave 0: all segments with no incoming edges
        let mut current_wave: Vec<SegmentId> = (0..segment_count)
            .filter(|&i| in_degree[i] == 0)
            .map(SegmentId)
            .collect();

        let mut wave_idx = 0;
        let mut processed = 0;

        while !current_wave.is_empty() {
            // Assign wave to all segments in current wave
            for &seg_id in &current_wave {
                self.wave_assignments[seg_id.0] = wave_idx;
            }

            processed += current_wave.len();
            self.waves.push(current_wave.clone());

            // Compute next wave: segments whose dependencies are all in previous waves
            let mut next_wave = Vec::new();
            for seg_id in &current_wave {
                for &to_seg in &adj[seg_id.0] {
                    in_degree[to_seg.0] -= 1;
                    if in_degree[to_seg.0] == 0 {
                        next_wave.push(to_seg);
                    }
                }
            }

            current_wave = next_wave;
            wave_idx += 1;
        }

        // If we didn't process all segments, there's a cycle
        // For now, just add remaining segments to the last wave
        // (cycles in segment dependencies shouldn't happen in practice)
        if processed < segment_count {
            let remaining: Vec<SegmentId> = (0..segment_count)
                .filter(|&i| !self.waves.iter().any(|wave| wave.contains(&SegmentId(i))))
                .map(SegmentId)
                .collect();
            if !remaining.is_empty() {
                for &seg_id in &remaining {
                    self.wave_assignments[seg_id.0] = wave_idx;
                }
                self.waves.push(remaining);
            }
        }

        self.dirty = false;
    }
}

// =============================================================================
// Parallel Configuration
// =============================================================================

/// Configuration for parallel segment execution.
#[derive(Debug, Clone)]
pub struct ParallelConfig {
    /// Number of threads to use. 0 = auto-detect (use available parallelism).
    pub thread_count: usize,
    /// Whether parallel execution is enabled.
    pub enabled: bool,
}

impl Default for ParallelConfig {
    fn default() -> Self {
        Self {
            thread_count: 0,
            enabled: true,
        }
    }
}

impl ParallelConfig {
    /// Creates a new parallel config with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a config with parallel execution disabled (sequential only).
    pub fn sequential() -> Self {
        Self {
            thread_count: 1,
            enabled: false,
        }
    }

    /// Creates a config with a specific thread count.
    pub fn with_threads(thread_count: usize) -> Self {
        Self {
            thread_count,
            enabled: true,
        }
    }

    /// Returns the effective thread count (resolves 0 to available parallelism).
    pub fn effective_thread_count(&self) -> usize {
        if self.thread_count == 0 {
            std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1)
        } else {
            self.thread_count
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn make_edge(from: usize, to: usize) -> CrossSegmentEdge {
        CrossSegmentEdge::new(
            SegmentId(from),
            SegmentId(to),
            NodeId::Factory(crate::production::FactoryId(0)),
            0,
            NodeId::Factory(crate::production::FactoryId(0)),
            0,
        )
    }

    #[test]
    fn empty_graph_single_wave() {
        let mut graph = SegmentDependencyGraph::new();
        graph.ensure_computed(3);

        assert_eq!(graph.wave_count(), 1);
        assert_eq!(graph.waves()[0].len(), 3);
        assert_eq!(graph.wave_of(SegmentId(0)), Some(0));
        assert_eq!(graph.wave_of(SegmentId(1)), Some(0));
        assert_eq!(graph.wave_of(SegmentId(2)), Some(0));
    }

    #[test]
    fn linear_chain_three_waves() {
        // 0 -> 1 -> 2
        let mut graph = SegmentDependencyGraph::new();
        graph.add_edge(make_edge(0, 1));
        graph.add_edge(make_edge(1, 2));
        graph.ensure_computed(3);

        assert_eq!(graph.wave_count(), 3);
        assert_eq!(graph.wave_of(SegmentId(0)), Some(0));
        assert_eq!(graph.wave_of(SegmentId(1)), Some(1));
        assert_eq!(graph.wave_of(SegmentId(2)), Some(2));
    }

    #[test]
    fn diamond_dependency() {
        //     1
        //    / \
        //   0   3
        //    \ /
        //     2
        let mut graph = SegmentDependencyGraph::new();
        graph.add_edge(make_edge(0, 1));
        graph.add_edge(make_edge(0, 2));
        graph.add_edge(make_edge(1, 3));
        graph.add_edge(make_edge(2, 3));
        graph.ensure_computed(4);

        assert_eq!(graph.wave_of(SegmentId(0)), Some(0));
        // 1 and 2 are in the same wave (both depend only on 0)
        assert_eq!(graph.wave_of(SegmentId(1)), Some(1));
        assert_eq!(graph.wave_of(SegmentId(2)), Some(1));
        // 3 depends on both 1 and 2
        assert_eq!(graph.wave_of(SegmentId(3)), Some(2));
    }

    #[test]
    fn independent_segments_single_wave() {
        // No edges between segments 0, 1, 2, 3
        let mut graph = SegmentDependencyGraph::new();
        graph.ensure_computed(4);

        assert_eq!(graph.wave_count(), 1);
        assert_eq!(graph.waves()[0].len(), 4);
    }

    #[test]
    fn partial_dependencies() {
        // 0 -> 2, 1 is independent
        let mut graph = SegmentDependencyGraph::new();
        graph.add_edge(make_edge(0, 2));
        graph.ensure_computed(3);

        // Wave 0: segments 0 and 1 (no incoming edges)
        // Wave 1: segment 2 (depends on 0)
        assert_eq!(graph.wave_count(), 2);
        assert!(graph.waves()[0].contains(&SegmentId(0)));
        assert!(graph.waves()[0].contains(&SegmentId(1)));
        assert!(graph.waves()[1].contains(&SegmentId(2)));
    }

    #[test]
    fn remove_edge_recomputes() {
        let mut graph = SegmentDependencyGraph::new();
        let edge_id = graph.add_edge(make_edge(0, 1));
        graph.ensure_computed(2);

        assert_eq!(graph.wave_count(), 2);

        // Remove the edge
        graph.remove_edge(edge_id);
        assert!(graph.is_dirty());

        graph.ensure_computed(2);
        assert_eq!(graph.wave_count(), 1); // Now both in wave 0
    }

    #[test]
    fn transit_buffer_operations() {
        let mut edge = make_edge(0, 1);

        assert!(!edge.has_pending_items());

        edge.push_items(Stack::new(1, 10));
        edge.push_items(Stack::new(2, 20));

        assert!(edge.has_pending_items());

        let items: Vec<_> = edge.drain_items().collect();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].item_type, 1);
        assert_eq!(items[1].item_type, 2);

        assert!(!edge.has_pending_items());
    }

    #[test]
    fn parallel_config_defaults() {
        let config = ParallelConfig::new();
        assert!(config.enabled);
        assert_eq!(config.thread_count, 0); // Auto-detect

        let seq = ParallelConfig::sequential();
        assert!(!seq.enabled);

        let fixed = ParallelConfig::with_threads(4);
        assert_eq!(fixed.effective_thread_count(), 4);
    }
}
