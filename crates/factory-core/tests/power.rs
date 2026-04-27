//! Integration tests for power generation and consumption.
//!
//! These tests verify power bootstrap scenarios where fuel generators
//! enable factories to run.

#[path = "common/mod.rs"]
mod common;

mod power {
    mod active_power_buffer;
    mod energy_buffers;
    mod fuel_bootstrap;
    mod node_graph_tests;
    mod partial_satisfaction;
    mod passive_consumer;
    mod satisfaction_reschedule;
    mod satisfaction_sync;
    mod station_demand;
    // Tests assert against client-cache-tracking bitmap state, which
    // doesn't exist in server-only builds.
    #[cfg(feature = "client-cache-tracking")]
    mod topology_dirty_marks;
    mod topology_with_execution;
}
