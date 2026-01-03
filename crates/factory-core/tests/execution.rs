//! Integration tests for execution scheduling and compilation.

#[path = "common/mod.rs"]
mod common;

mod execution {
    mod batch_scheduling;
    mod compiled_mode;
    mod dense_connections;
    mod determinism;
}
