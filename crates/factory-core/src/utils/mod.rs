//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Production-ready builders for constructing segments from compact descriptions
//! - `packed_bitmap`: Cache-efficient packed bitmap using `Vec<u64>`
//! - `simd`: Portable SIMD wrappers for batch operations (AVX2 on x86_64)
//! - `wake_wheel`: Timing wheel for O(k) wake scheduling (preserved for future use)
//! - `test`: Test-only helpers for common test patterns (behind `#[cfg(test)]`)

pub mod builders;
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
pub use packed_bitmap::PackedBitmap;
pub use simd::{batch_decrement_u64, batch_decrement_u64_variable};
