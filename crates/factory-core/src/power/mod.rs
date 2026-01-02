//! Power generation and distribution system.
//!
//! This module provides power networks that distribute energy from generators
//! to consumers (factories).
//!
//! # Generator Types
//!
//! **Constant generators** produce power continuously. They're tracked by capacity
//! tier (e.g., "3 generators at 100W, 2 at 500W") for efficient bookkeeping.
//!
//! **Fuel generators** are factories with `power_output_per_tick`. They report
//! online/offline status atomically when starting/ending cycles. The network
//! tracks their theoretical max capacity separately from current online capacity.

pub mod buffers;
pub mod network;

pub use buffers::{PowerConsumerType, StationPowerBuffers};
pub use network::{POWER_SCALE, POWER_SHIFT, PowerNetwork};

// Re-export ID types from factory-types for convenience
pub use factory_types::{PowerConsumerId, PowerNetworkId};
