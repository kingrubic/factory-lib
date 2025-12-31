//! Execution scheduling primitives.
//!
//! - **Lazy evaluation**: Components skip execution when idle via `SleepState`,
//!   `WakeEvent`, and `WakeQueue`. Wake on events or scheduled ticks.
//! - **Wave-based execution**: Cross-segment dependencies and parallel wave
//!   computation via `SegmentDependencyGraph`.
//! - **Thread pool**: Thread count configuration via `ThreadPool`.
//! - **Compiled execution**: Replace per-tick component execution with
//!   simplified edge-node execution for optimized segments.
//! - **Batch execution**: Group independent components for cache-efficient
//!   execution via `BatchSchedule` and topological layers.

mod batch;
mod compiled;
mod lazy;
mod thread_pool;
mod waves;

// Batch execution infrastructure
pub use batch::{
    BatchClassification, BatchExecutionMetrics, BatchGroup, BatchLayer, BatchLocation,
    BatchSchedule, BatchStep, BatchType, ConnectionIdentity, LayerStep, SccBlock,
    partition_into_batches,
};

// Compiled segment execution
pub use compiled::{
    CompilationMode, CompiledExecutionState, CompiledSegmentState, InterruptionReason,
};

// Lazy evaluation (sleep/wake system)
pub use lazy::{ComponentId, ExecutionStep, SleepState, WakeEvent, WakeQueue};

// Thread pool configuration for parallel execution
pub use thread_pool::ThreadPool;

// Wave-based parallel execution
pub use factory_types::CrossSegmentEdgeId;
pub use waves::{CrossSegmentEdge, SegmentDependencyGraph};
