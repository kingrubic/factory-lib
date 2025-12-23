//! Power generation and distribution system.
//!
//! This module provides power networks that distribute energy from generators
//! to consumers (factories). The system supports both constant generators
//! (like solar panels) and fuel-based generators that consume items.

pub mod generator;
pub mod network;

pub use generator::{ConstantGenerator, FuelGenerator};
pub use network::{GeneratorId, PowerNetwork, PowerNetworkId};
