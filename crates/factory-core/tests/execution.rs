//! Integration tests for execution scheduling.

#[path = "common/mod.rs"]
mod common;

mod execution {
    mod batch_scheduling;
    mod compiled_mode;
    mod parallel_visit;
    mod stress_test;
}
