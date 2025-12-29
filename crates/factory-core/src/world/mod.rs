//! World and Segment simulation types for factory-core.
//!
//! Contains the World orchestrator and Segment struct, which both
//! client and server execute identically for deterministic simulation.

pub mod compiled_segment;
mod orchestrator;
pub mod segment;
pub mod serde;
pub mod validation;

pub use orchestrator::World;
pub use segment::{ConnectionHandle, ConnectionKind, Edge, Segment};
pub use validation::{FlowGraph, ValidationError, ValidationResult, ValidationWarning};
