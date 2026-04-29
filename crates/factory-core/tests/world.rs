//! Integration tests for Universe orchestration.

#[path = "common/mod.rs"]
mod common;

mod world {
    mod complex_integration;
    mod determinism;
    mod fluid;
    mod mutation_integration;
    mod orchestrator;
    mod snapshot;
    mod station_management;
}
