// SPDX-License-Identifier: GPL-3.0-only
/// Drone logistics system for point-to-point item transport between stations.
pub mod drone;
/// Execution scheduling and parallelism primitives.
pub mod execution;
/// Provides logistics data structures used to model belts and item stacks.
pub mod logistics;
/// Power generation and distribution system.
pub mod power;
/// Production systems such as factories.
pub mod production;
/// Shared primitive types.
pub mod types;
/// Utility builders and test helpers.
pub mod utils;
/// World simulation primitives (segments, world state).
pub mod world;
