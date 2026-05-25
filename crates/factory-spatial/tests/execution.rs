//! Integration tests for execution scheduling that depend on the
//! spatial driver (relocated from `factory-core/tests/execution/` by
//! GH #112).

#[path = "common/mod.rs"]
mod common;

mod execution {
    mod determinism;
}
