//! Integration tests for World orchestration.

#[path = "common/mod.rs"]
mod common;

mod world {
    mod complex_integration;
    mod fluid;
    mod orchestrator;
    mod snapshot;
}
