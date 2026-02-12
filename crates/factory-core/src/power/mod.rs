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
pub mod node_graph;

pub use buffers::{PowerConsumerType, StationPowerBuffers};
pub use network::{POWER_SCALE, POWER_SHIFT, PowerNetwork};
pub use node_graph::{ConnectionResult, DisconnectionResult, PowerNodeError, PowerNodeGraph};

use factory_types::{FactoryRef, Power, PowerNetworkId, PoweredEntityId};

/// Result of attaching a powered entity to a power node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowerAttachResult {
    /// The entity that was attached.
    pub entity: PoweredEntityId,
    /// The network the entity joined.
    pub network: PowerNetworkId,
}

/// Result of detaching a powered entity from power.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowerDetachResult {
    /// The entity that was detached.
    pub entity: PoweredEntityId,
    /// The network the entity was on before detaching, if any.
    pub previous_network: Option<PowerNetworkId>,
}

/// Result of connecting two power nodes, including affected factories for cache sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowerConnectionMutationResult {
    /// The underlying connection result (network topology change).
    pub connection: ConnectionResult,
    /// Factories affected by the network merge (were on the absorbed network).
    pub affected_factories: Vec<FactoryRef>,
}

/// Result of disconnecting two power nodes, including affected factories for cache sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowerDisconnectionMutationResult {
    /// The underlying disconnection result (network topology change).
    pub disconnection: DisconnectionResult,
    /// Factories affected by the network split (moved to the new network).
    pub affected_factories: Vec<FactoryRef>,
}

/// Statistics for a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetworkStats {
    /// Satisfaction ratio (0-1024, where 1024 = 100%).
    pub satisfaction: u64,
    /// Current production (constant + online fuel generators).
    pub production: Power,
    /// Total consumption from all registered consumers.
    pub consumption: Power,
    /// Theoretical max capacity (constant + all fuel generator capacity).
    pub capacity: Power,
}

impl NetworkStats {
    /// Returns satisfaction as a percentage (0.0 to 1.0).
    pub fn satisfaction_percent(&self) -> f32 {
        self.satisfaction as f32 / POWER_SCALE as f32
    }

    /// Returns true if the network has full power (satisfaction >= 100%).
    pub fn is_full_power(&self) -> bool {
        self.satisfaction >= POWER_SCALE
    }

    /// Returns the production deficit (consumption - production), or 0 if surplus.
    pub fn deficit(&self) -> Power {
        self.consumption.saturating_sub(self.production)
    }

    /// Returns the production surplus (production - consumption), or 0 if deficit.
    pub fn surplus(&self) -> Power {
        self.production.saturating_sub(self.consumption)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn satisfaction_percent_at_full_power() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE,
            production: 100,
            consumption: 100,
            capacity: 100,
        };
        assert!((stats.satisfaction_percent() - 1.0).abs() < f32::EPSILON);
    }

    #[test]
    fn satisfaction_percent_at_half_power() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE / 2,
            production: 50,
            consumption: 100,
            capacity: 100,
        };
        assert!((stats.satisfaction_percent() - 0.5).abs() < f32::EPSILON);
    }

    #[test]
    fn is_full_power_when_satisfied() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE,
            production: 100,
            consumption: 100,
            capacity: 100,
        };
        assert!(stats.is_full_power());
    }

    #[test]
    fn is_not_full_power_when_undersatisfied() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE - 1,
            production: 99,
            consumption: 100,
            capacity: 100,
        };
        assert!(!stats.is_full_power());
    }

    #[test]
    fn deficit_when_consumption_exceeds_production() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE / 2,
            production: 50,
            consumption: 100,
            capacity: 100,
        };
        assert_eq!(stats.deficit(), 50);
        assert_eq!(stats.surplus(), 0);
    }

    #[test]
    fn surplus_when_production_exceeds_consumption() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE,
            production: 150,
            consumption: 100,
            capacity: 200,
        };
        assert_eq!(stats.deficit(), 0);
        assert_eq!(stats.surplus(), 50);
    }
}
