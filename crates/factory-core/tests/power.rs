//! Integration tests for power generation and consumption.
//!
//! These tests verify power bootstrap scenarios where fuel generators
//! enable factories to run.

#[path = "common/mod.rs"]
mod common;

mod power {
    mod brownout;
    mod fuel_bootstrap;
    mod node_graph_tests;
    mod partial_satisfaction;
    mod satisfaction_reschedule;
}
