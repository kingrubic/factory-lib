//! Execution scheduling and parallelism primitives.
//!
//! - **Lazy evaluation**: Components skip execution when idle via `SleepState`,
//!   `WakeEvent`, and `WakeQueue`. Wake on events or scheduled ticks.
//! - **Wave-based execution**: Cross-segment dependencies and parallel wave
//!   computation via `SegmentDependencyGraph` and `ParallelConfig`.

mod lazy;
mod waves;

// Lazy evaluation (sleep/wake system)
pub use lazy::{ComponentId, ExecutionStep, SleepState, WakeEvent, WakeQueue};

// Wave-based parallel execution
pub use waves::{CrossSegmentEdge, CrossSegmentEdgeId, ParallelConfig, SegmentDependencyGraph};
