//! Execution scheduling and parallelism primitives.
//!
//! - **Lazy evaluation**: Components skip execution when idle via `SleepState`,
//!   `WakeEvent`, and `WakeQueue`. Wake on events or scheduled ticks.
//! - **Wave-based execution**: Cross-segment dependencies and parallel wave
//!   computation via `SegmentDependencyGraph` and `ParallelConfig`.
//! - **Compiled execution**: Replace per-tick component execution with
//!   simplified edge-node execution for optimized segments.

mod compiled;
mod lazy;
mod waves;

// Compiled segment execution
pub use compiled::{
    CompilationMode, CompiledExecutionState, CompiledSegmentState, InterruptionReason,
};

// Lazy evaluation (sleep/wake system)
pub use lazy::{ComponentId, ExecutionStep, SleepState, WakeEvent, WakeQueue};

// Wave-based parallel execution
pub use waves::{CrossSegmentEdge, ParallelConfig, SegmentDependencyGraph};

// Re-export ID types from factory-types for convenience
pub use crate::types::CrossSegmentEdgeId;
