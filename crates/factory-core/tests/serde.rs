//! Integration tests for YAML serialization/deserialization.

#[path = "common/mod.rs"]
mod common;

mod serde {
    mod roundtrip;
    mod state_preservation;
    mod validation;
}
