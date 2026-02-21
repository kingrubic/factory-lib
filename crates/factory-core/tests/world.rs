//! Integration tests for World orchestration and cross-segment logistics.

#[path = "common/mod.rs"]
mod common;

mod world {
    mod cross_segment;
    mod fluid;
    mod orchestrator;
}
