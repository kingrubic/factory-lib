//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Production-ready builders for constructing segments from compact descriptions
//! - `packed_bitmap`: Cache-efficient packed bitmap using `Vec<u64>`
//! - `test`: Test-only helpers for common test patterns (behind `#[cfg(test)]`)

pub mod builders;
pub mod packed_bitmap;

#[cfg(test)]
pub mod test;

pub use builders::{EdgeSpec, FactorySpec, NodeSpec, RouterSpec, SegmentBuilder};
pub use packed_bitmap::PackedBitmap;
