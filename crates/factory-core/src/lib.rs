//! Core simulation types for factory-lib.
//!
//! This crate contains the deterministic simulation logic that both client and server
//! execute identically: segments, logistics, production, power, and execution primitives.

/// Drone logistics system for point-to-point item transport between stations.
pub mod drone;
/// Execution scheduling primitives (lazy evaluation, compiled execution).
pub mod execution;
/// Fluid network system with conservation-based pool mechanics.
pub mod fluid;
/// Core logistics primitives (belts, routers, storage, connections).
pub mod logistics;
/// Power generation and distribution system.
pub mod power;
/// Production systems (factories).
pub mod production;
/// Utility builders and test helpers.
pub mod utils;
/// World and Segment simulation (self-contained execution units).
pub mod world;

// Re-export factory-types for convenience
pub use factory_types;

#[cfg(test)]
mod tests;
