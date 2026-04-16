//! Execution scheduling primitives.
//!
//! - **Lazy evaluation**: Components skip execution when idle via wake scheduling.
//!   Components schedule wakes for future ticks - all wakes are deferred, no same-tick wakes.
//! - **Thread pool**: Thread count configuration via `ThreadPool`.
//! - **Batch execution**: Group independent components for cache-efficient
//!   execution via `BatchSchedule` and topological layers.

mod batch;
mod lazy;
mod thread_pool;

// Batch execution infrastructure (public for introspection)
pub use batch::{
    BatchClassification, BatchExecutionMetrics, BatchGroup, BatchLayer, BatchLocation,
    BatchSchedule, BatchStep, BatchType, SccBlock,
};

// Internal batch execution (crate-only)
pub(crate) use batch::{LayerStep, partition_into_batches};

// Lazy evaluation (sleep/wake system)
pub use lazy::ExecutionStep;

// Thread pool configuration for parallel execution
pub use thread_pool::{SimulationPool, ThreadPool};
