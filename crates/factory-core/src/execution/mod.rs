//! Execution scheduling primitives.
//!
//! - **Lazy evaluation**: Components skip execution when idle via `SleepState`,
//!   `WakeEvent`, and `WakeQueue`. Wake on events or scheduled ticks.
//! - **Wave-based execution**: Cross-segment dependencies and parallel wave
//!   computation via `SegmentDependencyGraph`.
//! - **Thread pool**: Persistent work-stealing thread pool via `ThreadPool`.
//! - **Compiled execution**: Replace per-tick component execution with
//!   simplified edge-node execution for optimized segments.

mod compiled;
mod lazy;
mod thread_pool;
mod waves;

// Compiled segment execution
pub use compiled::{
    CompilationMode, CompiledExecutionState, CompiledSegmentState, InterruptionReason,
};

// Lazy evaluation (sleep/wake system)
pub use lazy::{ComponentId, ExecutionStep, SleepState, WakeEvent, WakeQueue};

// Thread pool for parallel execution
pub use thread_pool::{ThreadPool, WorkItem};

// Wave-based parallel execution
pub use factory_types::CrossSegmentEdgeId;
pub use waves::{CrossSegmentEdge, SegmentDependencyGraph};
