//! Utility builders and helpers for factory/segment construction.
//!
//! This module provides:
//! - `builders`: Production-ready builders for constructing segments from compact descriptions
//! - `test`: Test-only helpers for common test patterns (behind `#[cfg(test)]`)

pub mod builders;

#[cfg(test)]
pub mod test;

pub use builders::{EdgeSpec, FactorySpec, NodeSpec, RouterSpec, SegmentBuilder};
