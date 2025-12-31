//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Production-ready builders for constructing segments from compact descriptions
//! - `packed_bitmap`: Cache-efficient packed bitmap using `Vec<u64>`
//! - `simd`: Portable SIMD wrappers for batch operations (AVX2 on x86_64)
//! - `test`: Test-only helpers for common test patterns (behind `#[cfg(test)]`)

pub mod builders;
pub mod packed_bitmap;
pub mod simd;

#[cfg(test)]
pub mod test;

pub use builders::{EdgeSpec, FactorySpec, NodeSpec, RouterSpec, SegmentBuilder};
pub use packed_bitmap::PackedBitmap;
pub use simd::{batch_decrement_u64, batch_decrement_u64_variable};
