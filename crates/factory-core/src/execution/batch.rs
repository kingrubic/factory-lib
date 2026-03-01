//! Batch execution infrastructure for grouping independent components.
//!
//! This module provides data structures and algorithms for:
//! - Grouping components into batches at segment construction time
//! - Partitioning components into batches using greedy graph coloring
//! - Organizing execution into topological layers

use crate::execution::ExecutionStep;
use factory_types::{BeltId, FactoryId, RouterId, SegmentLocalStationId, StationSlotId, StorageId};
use std::collections::{HashMap, HashSet};

/// Classification for batch execution (set at runtime each tick).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BatchClassification {
    #[default]
    Pending,
    /// Can be batched with others of same classification
    Batchable,
    /// Must execute in linear order (SCC, complex I/O)
    Scalar,
    /// Skip execution this tick
    Skip,
}

/// A group of components that can execute together (no data dependencies).
#[derive(Debug, Clone)]
pub struct BatchGroup<T> {
    /// Component IDs in this batch (sorted for determinism)
    pub ids: Vec<T>,
    /// Runtime classification (updated each tick)
    pub classification: BatchClassification,
}

impl<T: Ord + Copy> BatchGroup<T> {
    /// Creates a new batch group with sorted IDs.
    pub fn new(mut ids: Vec<T>) -> Self {
        ids.sort();
        Self {
            ids,
            classification: BatchClassification::Pending,
        }
    }

    /// Creates a singleton batch (single component, scalar execution).
    pub fn singleton(id: T) -> Self {
        Self {
            ids: vec![id],
            classification: BatchClassification::Scalar,
        }
    }
}

/// One topological layer of the dependency graph.
#[derive(Debug, Clone, Default)]
pub struct BatchLayer {
    /// Belt batches in this layer (independent belts grouped together)
    pub belt_batches: Vec<BatchGroup<BeltId>>,
    /// Router batches in this layer (independent routers grouped together)
    pub router_batches: Vec<BatchGroup<RouterId>>,
    /// Factory batches in this layer (independent factories grouped together)
    pub factory_batches: Vec<BatchGroup<FactoryId>>,
    /// Storage IDs in this layer
    pub storages: Vec<StorageId>,
    /// Station slot IDs in this layer (segment-local station + slot pairs)
    pub station_slots: Vec<(SegmentLocalStationId, StationSlotId)>,
    /// Stable execution order for this layer (mix of batches + scalars)
    pub steps: Vec<BatchStep>,
}

/// Ordered step within a layer or SCC block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchStep {
    /// Execute a single scalar step in stable order.
    Scalar(ExecutionStep),
    /// Execute a precomputed belt batch by index.
    BeltBatch(usize),
    /// Execute a precomputed factory batch by index.
    FactoryBatch(usize),
    /// Execute a precomputed router batch by index.
    RouterBatch(usize),
    /// Execute a storage (passive, but tracked for completeness).
    Storage(StorageId),
    /// Execute a station slot (buffer drain/fill + wake propagation).
    StationSlot(SegmentLocalStationId, StationSlotId),
    /// Execute an SCC block by index.
    SccBlock(usize),
}

/// Intermediate step order before batches are assembled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerStep {
    Scalar(ExecutionStep),
    SccBlock(usize),
}

/// SCC block with a stable order and internal batching.
///
/// SCCs (strongly connected components) represent cycles in the dependency graph.
/// We assign a stable linear order derived from `execution_order` and group
/// components of the same type into batches.
#[derive(Debug, Clone, Default)]
pub struct SccBlock {
    /// Stable order (derived from execution_order) for determinism
    pub steps: Vec<BatchStep>,
    pub belt_batches: Vec<BatchGroup<BeltId>>,
    pub factory_batches: Vec<BatchGroup<FactoryId>>,
    pub router_batches: Vec<BatchGroup<RouterId>>,
    pub storages: Vec<StorageId>,
    pub station_slots: Vec<(SegmentLocalStationId, StationSlotId)>,
}

/// Pre-computed batch schedule for a segment.
#[derive(Debug, Clone, Default)]
pub struct BatchSchedule {
    /// Ordered layers from the dependency graph
    pub layers: Vec<BatchLayer>,
    /// SCC blocks (size > 1) with stable ordering
    pub scc_blocks: Vec<SccBlock>,
    /// Mapping from execution_order index to batch location
    pub order_to_batch: Vec<BatchLocation>,
}

/// Location of a component in the batch schedule.
#[derive(Debug, Clone, Copy, Default)]
pub struct BatchLocation {
    pub layer_idx: usize,
    pub batch_type: BatchType,
    pub batch_idx: usize,
    pub idx_in_batch: usize,
}

/// Type of batch a component belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BatchType {
    /// Sentinel value for unmapped components.
    /// If this appears after batch schedule is built, it indicates a bug.
    #[default]
    Unknown,
    Belt,
    Router,
    Factory,
    Storage,
    /// Station slot for drone logistics
    StationSlot,
    /// Component is in an SCC that runs linearly
    LinearScc,
}

/// Partitions components into batches using greedy graph coloring.
///
/// IDs are processed in sorted order for determinism. With empty conflict sets,
/// all components are placed in a single batch.
pub fn partition_into_batches<T: Eq + std::hash::Hash + Copy + Ord>(
    ids: &[T],
    conflicts: &HashMap<T, HashSet<T>>,
) -> Vec<BatchGroup<T>> {
    if ids.is_empty() {
        return vec![];
    }

    // Sort for determinism
    let mut sorted_ids: Vec<T> = ids.to_vec();
    sorted_ids.sort();

    let empty_set = HashSet::new();
    let mut batches: Vec<Vec<T>> = vec![];

    for id in sorted_ids {
        let conflict_set = conflicts.get(&id).unwrap_or(&empty_set);

        // Find first batch with no conflicts
        let batch_idx = batches
            .iter()
            .enumerate()
            .find(|(_, batch)| !batch.iter().any(|b| conflict_set.contains(b)))
            .map(|(idx, _)| idx);

        match batch_idx {
            Some(idx) => {
                batches[idx].push(id);
            }
            None => {
                batches.push(vec![id]);
            }
        }
    }

    batches.into_iter().map(BatchGroup::new).collect()
}

/// Metrics collected during batch execution for performance analysis.
#[derive(Debug, Default, Clone)]
pub struct BatchExecutionMetrics {
    // Execution counts
    pub ticks_executed: u64,
    pub components_executed: u64,
    pub batches_executed: u64,
    pub scalar_fallbacks: u64,

    // Batch size distribution
    pub total_batch_size: u64, // Sum of all batch sizes (for avg calculation)
    pub max_batch_size: usize,
    pub single_element_batches: u64, // Batches of size 1 (overhead > benefit)

    // Classification breakdown (factories)
    pub factories_mid_cycle: u64,
    pub factories_emitted: u64,
    pub factories_starting: u64,
    pub factories_io_blocked: u64,
    pub factories_no_power: u64,

    // Classification breakdown (belts)
    pub belts_can_advance: u64,
    pub belts_endpoint_run: u64,
    pub belts_needs_output: u64,
    pub belts_empty: u64,
    pub belts_stalled: u64,

    // Belt fast-path tracking (for batch optimization viability)
    /// Belts where distance <= empty_space_front (pure arithmetic, SIMD-batchable)
    pub belts_freely_flowing: u64,
    /// Belts where distance > empty_space_front (group merging required, scalar)
    pub belts_group_colliding: u64,

    // Belt batch size tracking (for SIMD viability analysis)
    /// Sum of can_advance batch sizes across all invocations (for avg calculation)
    pub belts_can_advance_batch_size_sum: u64,
    /// Number of times execute_can_advance_batch was called with non-empty batch
    pub belts_can_advance_batch_invocations: u64,
    /// Maximum observed can_advance batch size in a single invocation
    pub belts_can_advance_max_batch: u64,
    /// Number of timed belt wakes processed this tick
    pub belts_timed_wakes: u64,
    /// Number of event-based belt wakes processed this tick
    pub belts_event_wakes: u64,

    // Classification breakdown (routers)
    pub routers_has_work: u64,
    pub routers_no_work: u64,
    pub routers_scalar: u64,

    // SCC handling
    pub scc_components_total: u64,
    pub scc_components_batched: u64,
    pub scc_components_scalar: u64,

    // Wake events
    pub wake_events_emitted: u64,

    // SIMD path tracking (for mid-cycle batches)
    pub simd_uniform_batches: u64, // Times SIMD uniform path was taken (>= 8 factories, full power)
    pub simd_variable_batches: u64, // Times SIMD variable path was taken (>= 8 factories, any power)
    pub scalar_small_batches: u64,  // Times scalar path was taken (< 8 factories)
    pub simd_factories_processed: u64, // Total factories processed via SIMD path
    pub scalar_factories_processed: u64, // Total factories processed via scalar path
}

impl BatchExecutionMetrics {
    /// Average batch size across all batches executed.
    pub fn avg_batch_size(&self) -> f64 {
        if self.batches_executed == 0 {
            0.0
        } else {
            self.total_batch_size as f64 / self.batches_executed as f64
        }
    }

    /// Fraction of components that fell back to scalar execution.
    pub fn scalar_fallback_rate(&self) -> f64 {
        if self.components_executed == 0 {
            0.0
        } else {
            self.scalar_fallbacks as f64 / self.components_executed as f64
        }
    }

    /// Fraction of SCC components that were batched (vs scalar).
    pub fn scc_batch_rate(&self) -> f64 {
        if self.scc_components_total == 0 {
            0.0
        } else {
            self.scc_components_batched as f64 / self.scc_components_total as f64
        }
    }

    /// Average belt can_advance batch size across all invocations.
    /// Returns 0.0 if no batches were executed.
    pub fn avg_belt_can_advance_batch_size(&self) -> f64 {
        if self.belts_can_advance_batch_invocations == 0 {
            0.0
        } else {
            self.belts_can_advance_batch_size_sum as f64
                / self.belts_can_advance_batch_invocations as f64
        }
    }

    /// Fraction of can_advance belts that are freely flowing (SIMD-batchable).
    /// Returns 0.0 if no belts have been classified.
    pub fn belt_freely_flowing_rate(&self) -> f64 {
        let total = self.belts_freely_flowing + self.belts_group_colliding;
        if total == 0 {
            0.0
        } else {
            self.belts_freely_flowing as f64 / total as f64
        }
    }

    /// Resets all metrics to zero.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partition_independent() {
        // All independent → one batch
        let ids = vec![1, 2, 3, 4, 5];
        let conflicts: HashMap<i32, HashSet<i32>> =
            ids.iter().map(|&id| (id, HashSet::new())).collect();

        let batches = partition_into_batches(&ids, &conflicts);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].ids.len(), 5);
    }

    #[test]
    fn test_partition_all_conflict() {
        // All conflict → N batches
        let ids = vec![1, 2, 3];
        let mut conflicts: HashMap<i32, HashSet<i32>> = HashMap::new();
        conflicts.insert(1, [2, 3].into_iter().collect());
        conflicts.insert(2, [1, 3].into_iter().collect());
        conflicts.insert(3, [1, 2].into_iter().collect());

        let batches = partition_into_batches(&ids, &conflicts);
        assert_eq!(batches.len(), 3);
    }

    #[test]
    fn test_partition_partial_conflicts() {
        // Partial conflicts: 1-2 conflict, 3-4 conflict, but 1-3, 1-4, 2-3, 2-4 don't
        let ids = vec![1, 2, 3, 4];
        let mut conflicts: HashMap<i32, HashSet<i32>> = HashMap::new();
        conflicts.insert(1, [2].into_iter().collect());
        conflicts.insert(2, [1].into_iter().collect());
        conflicts.insert(3, [4].into_iter().collect());
        conflicts.insert(4, [3].into_iter().collect());

        let batches = partition_into_batches(&ids, &conflicts);
        // Should get 2 batches: [1, 3] and [2, 4] (or similar grouping)
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].ids.len(), 2);
        assert_eq!(batches[1].ids.len(), 2);
    }

    #[test]
    fn test_partition_empty() {
        let ids: Vec<i32> = vec![];
        let conflicts: HashMap<i32, HashSet<i32>> = HashMap::new();

        let batches = partition_into_batches(&ids, &conflicts);
        assert!(batches.is_empty());
    }

    #[test]
    fn test_batch_group_sorted() {
        let group = BatchGroup::new(vec![5, 2, 8, 1, 3]);
        assert_eq!(group.ids, vec![1, 2, 3, 5, 8]);
    }

    #[test]
    fn test_batch_group_singleton() {
        let group = BatchGroup::singleton(42);
        assert_eq!(group.ids, vec![42]);
        assert_eq!(group.classification, BatchClassification::Scalar);
    }
}
