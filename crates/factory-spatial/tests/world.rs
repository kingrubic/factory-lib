//! Integration tests for Universe orchestration that depend on the
//! spatial driver — drone networks, `state_hash`, cross-tier save,
//! station coordinates, client-mirror mode, etc. (relocated from
//! `factory-core/tests/world/` by GH #112).

#[path = "common/mod.rs"]
mod common;

mod world {
    mod complex_integration;
    mod determinism;
    mod orchestrator;
    mod snapshot;
    mod station_management;
}
