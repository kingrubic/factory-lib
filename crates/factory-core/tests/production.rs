//! Integration tests for production chains and factory execution.

#[path = "common/mod.rs"]
mod common;

mod production {
    mod buffer_access;
    mod factory_arrays;
    mod parallel_execution;
    mod recipe_change;
    mod research;
    mod simple_chain;
    mod streaming_pipeline;
    mod stress_test;
    mod wake_gap;
}
