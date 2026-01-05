//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Production-ready builders for constructing segments from compact descriptions
//! - `metrics`: Batch execution metrics printing for benchmarks
//! - `packed_bitmap`: Cache-efficient packed bitmap using `Vec<u64>`
//! - `simd`: Portable SIMD wrappers for batch operations (AVX2 on x86_64)
//! - `wake_wheel`: Timing wheel for O(k) wake scheduling (preserved for future use)
//! - `test`: Test-only helpers for common test patterns (behind `#[cfg(test)]`)

pub mod builders;
pub mod metrics;
pub mod packed_bitmap;
pub mod simd;
pub mod wake_wheel;

#[cfg(test)]
pub mod test;

pub use builders::{
    EdgeSpec, FactoryBuilder, NodeSpec, RouterBuilder, RouterConnectionKind, RouterEdgeSpec,
    RouterPort, SegmentBuilder,
};

/// Deprecated alias for `FactoryBuilder`. Use `FactoryBuilder` instead.
#[deprecated(since = "0.1.0", note = "Renamed to FactoryBuilder")]
pub type FactorySpec = FactoryBuilder;

/// Deprecated alias for `RouterBuilder`. Use `RouterBuilder` instead.
#[deprecated(since = "0.1.0", note = "Renamed to RouterBuilder")]
pub type RouterSpec = RouterBuilder;
pub use metrics::print_batch_metrics;
pub use packed_bitmap::PackedBitmap;
pub use simd::{batch_decrement_u64, batch_decrement_u64_variable};

/// Batch fill u64 values at the given indices with a constant value.
///
/// The fill is applied as: `array[idx] = fill_value`
///
/// Out-of-bounds indices are silently skipped.
#[inline]
pub fn batch_fill_u64(array: &mut [u64], indices: &[usize], fill_value: u64) {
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
        let mut arr = vec![10, 20, 30, 40, 50];
        let indices = vec![1, 3];
        batch_fill_u64(&mut arr, &indices, 999);
        assert_eq!(arr, vec![10, 999, 30, 999, 50]);
    }

    #[test]
    fn test_batch_fill_sparse() {
        let mut arr = vec![0u64; 10];
        let indices = vec![0, 2, 4, 6, 8];
        batch_fill_u64(&mut arr, &indices, 42);
        assert_eq!(arr, vec![42, 0, 42, 0, 42, 0, 42, 0, 42, 0]);
    }
}
