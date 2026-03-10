//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Builders for tests and examples (production code should use World APIs)
//! - `metrics`: Batch execution metrics printing for benchmarks
//! - `packed_bitmap`: Cache-efficient packed bitmap using `Vec<u64>`
//! - `batch_ops`: Batch operations on scatter-gathered SoA arrays
//! - `soa_lifecycle`: Traits for SoA tombstone and wake/sleep management

pub mod batch_ops;
pub mod builders;
pub mod dense_map;
pub mod flat_vec_map;
pub mod metrics;
pub(crate) mod node_graph;
pub mod packed_bitmap;
pub mod soa_lifecycle;
pub(crate) mod soa_macros;

// Re-export SoA lifecycle traits
pub use soa_lifecycle::{GenerationalId, TombstonedArrays, WakeableArrays};

// Re-export builder types
pub use builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterBuilder, RouterPortKind, SegmentBuilder,
};

// Re-export standalone test helpers
pub use builders::{
    // Factory creation shortcuts
    chain_segment,
    create_power_network,
    edge_factory_to_factory,
    edge_factory_to_storage,
    edge_storage_to_factory,
    empty_segment,
    factories_only_segment,
    fast_belt,
    fuel_generator,
    long_belt,
    powered_sink_factory,
    powered_source_factory,
    processor_factory,
    processor_factory_dual_input,
    sink_factory,
    source_factory,
    source_factory_dual_output,
    source_to_storage_segment,
    standard_belt,
    storage_to_sink_segment,
};

pub use dense_map::DenseMap;
pub use flat_vec_map::FlatVecMap;
pub use metrics::print_batch_metrics;
pub use packed_bitmap::PackedBitmap;

/// Batch fill values at the given indices with a constant value.
///
/// The fill is applied as: `array[idx] = fill_value`
///
/// Out-of-bounds indices are silently skipped.
#[inline]
pub fn batch_fill<T: Copy>(array: &mut [T], indices: &[usize], fill_value: T) {
    for &idx in indices {
        if let Some(val) = array.get_mut(idx) {
            *val = fill_value;
        }
    }
}

#[cfg(test)]
mod batch_fill_tests {
    use super::*;

    #[test]
    fn test_batch_fill_basic() {
        let mut arr = vec![10u32, 20, 30, 40, 50];
        let indices = vec![1, 3];
        batch_fill(&mut arr, &indices, 999);
        assert_eq!(arr, vec![10, 999, 30, 999, 50]);
    }

    #[test]
    fn test_batch_fill_sparse() {
        let mut arr = vec![0u32; 10];
        let indices = vec![0, 2, 4, 6, 8];
        batch_fill(&mut arr, &indices, 42);
        assert_eq!(arr, vec![42, 0, 42, 0, 42, 0, 42, 0, 42, 0]);
    }
}
