//! Shared test utilities for integration tests.
//!
//! This module provides common helpers used across integration test files.
//! Factory and belt helpers have been moved to `factory_core::utils`.

#![allow(dead_code)]
#![allow(unused_imports)]

mod assertions;
mod segments;

pub use assertions::*;
pub use segments::*;
