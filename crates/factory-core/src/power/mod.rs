//! Power generation and distribution system.
//!
//! This module provides power networks that distribute energy from generators
//! to consumers (factories). The system supports both constant generators
//! (like solar panels) and fuel-based generators that consume items.
//!
//! Fuel generators use lazy evaluation: they sleep when their buffer is full
//! or when no fuel is available, and wake only when BOTH conditions are met:
//! the buffer needs refilling AND fuel is available.

pub mod buffers;
pub mod generator;
pub mod network;

pub use buffers::{PowerConsumerType, StationPowerBuffers};
pub use generator::{ConstantGeneratorConfig, FuelGeneratorConfig, GeneratorArrays};
pub use network::{POWER_SCALE, POWER_SHIFT, PowerNetwork};

// Re-export ID types from factory-types for convenience
pub use factory_types::{ConstantGeneratorId, FuelGeneratorId, PowerConsumerId, PowerNetworkId};
