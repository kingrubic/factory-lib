//! Power generation and distribution system.
//!
//! This module provides power networks that distribute energy from generators
//! to consumers (factories).
//!
//! # Generator Types
//!
//! **Passive generators** produce power continuously. Their supply is added on
//! registration and subtracted on removal — no per-tick execution required.
//!
//! **Fuel generators** are factories with `power_output_per_tick`. They report
//! online/offline status atomically when starting/ending cycles. The network
//! tracks their theoretical supply separately from current online capacity.

pub mod buffers;
pub mod cycle;
pub mod network;
pub mod node_graph;
pub mod power_buffer;

pub use buffers::{PowerConsumerType, StationPowerBuffers};
pub use cycle::{PowerCycle, PowerCycleId};
pub use network::{POWER_SCALE, POWER_SHIFT, PowerNetwork};
pub use node_graph::{
    ConnectionResult, DisconnectionResult, NodeRemovalResult, PowerNetAlloc, PowerNodeError,
    PowerNodeGraph,
};
pub use power_buffer::{DisplacedNetwork, PowerBufferArrays};

use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, Energy, EnergyBufferId, FactoryRef,
    PassiveConsumerId, PassiveGeneratorId, Power, PowerNetworkId, PowerNodeId, PoweredEntityId,
    WorldId,
};

/// Error types for energy buffer operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EnergyBufferError {
    /// The buffer ID does not exist.
    BufferNotFound(EnergyBufferId),
    /// The power node does not exist.
    NodeNotFound(PowerNodeId),
    /// The buffer is already attached to a power node.
    AlreadyAttached,
    /// The buffer is not attached to any power node.
    NotAttached,
    /// The supplied `PowerNodeRef` belongs to a different world than the
    /// facade. Returned by world-scoped facade methods (`WorldMut`) when the
    /// node's `world` field doesn't match.
    CrossWorld {
        handle_world: WorldId,
        facade_world: WorldId,
    },
}

impl std::fmt::Display for EnergyBufferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EnergyBufferError::BufferNotFound(id) => {
                write!(f, "energy buffer {:?} not found", id)
            }
            EnergyBufferError::NodeNotFound(id) => {
                write!(f, "power node {:?} not found", id)
            }
            EnergyBufferError::AlreadyAttached => {
                write!(f, "energy buffer is already attached to a power node")
            }
            EnergyBufferError::NotAttached => {
                write!(f, "energy buffer is not attached to any power node")
            }
            EnergyBufferError::CrossWorld {
                handle_world,
                facade_world,
            } => write!(
                f,
                "power node belongs to world {} but facade is scoped to world {}",
                handle_world.0, facade_world.0
            ),
        }
    }
}

impl std::error::Error for EnergyBufferError {}

/// Error types for passive consumer operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassiveConsumerError {
    /// The consumer ID does not exist.
    ConsumerNotFound(PassiveConsumerId),
    /// The consumer is not attached to any power node.
    NotAttached,
}

impl std::fmt::Display for PassiveConsumerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConsumerNotFound(id) => write!(f, "passive consumer {:?} not found", id),
            Self::NotAttached => {
                write!(f, "passive consumer is not attached to any power node")
            }
        }
    }
}

impl std::error::Error for PassiveConsumerError {}

/// Error types for passive generator operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassiveGeneratorError {
    /// The generator ID does not exist.
    GeneratorNotFound(PassiveGeneratorId),
    /// The generator is not attached to any power node.
    NotAttached,
}

impl std::fmt::Display for PassiveGeneratorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GeneratorNotFound(id) => write!(f, "passive generator {:?} not found", id),
            Self::NotAttached => {
                write!(f, "passive generator is not attached to any power node")
            }
        }
    }
}

impl std::error::Error for PassiveGeneratorError {}

/// Error types for active power buffer operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivePowerBufferError {
    /// The buffer ID does not exist.
    BufferNotFound(ActivePowerBufferId),
    /// The buffer is not attached to any power node.
    NotAttached,
    /// Insufficient charge to drain the requested amount.
    InsufficientCharge {
        available: CompactEnergy,
        requested: CompactEnergy,
    },
}

impl std::fmt::Display for ActivePowerBufferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BufferNotFound(id) => write!(f, "active power buffer {:?} not found", id),
            Self::NotAttached => {
                write!(f, "active power buffer is not attached to any power node")
            }
            Self::InsufficientCharge {
                available,
                requested,
            } => write!(
                f,
                "insufficient charge: {available} available, {requested} requested"
            ),
        }
    }
}

impl std::error::Error for ActivePowerBufferError {}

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

/// Information about an energy buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnergyBufferInfo {
    /// Maximum energy capacity (Joules).
    pub capacity: CompactEnergy,
    /// Current charge level (Joules).
    pub charge: CompactEnergy,
    /// Power node this buffer is attached to, if any.
    pub node: Option<PowerNodeId>,
    /// Network this buffer is on (derived from node), if any.
    pub network: Option<PowerNetworkId>,
}

/// Information about a passive consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PassiveConsumerInfo {
    /// Current consumption rate (J/tick).
    pub power: CompactPower,
    /// Power node this consumer is attached to, if any.
    pub node: Option<PowerNodeId>,
    /// Network this consumer is on (derived from node), if any.
    pub network: Option<PowerNetworkId>,
}

/// Information about an active power buffer.
///
/// Unlike energy buffers (which contribute charge to the network pool),
/// active power buffers own their charge locally and charge from network
/// satisfaction each tick. External code drains them via the API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivePowerBufferInfo {
    /// Maximum energy capacity (Joules).
    pub capacity: CompactEnergy,
    /// Charge rate (J/tick at 100% satisfaction).
    pub charge_rate: CompactPower,
    /// Current charge level (Joules).
    pub charge: CompactEnergy,
    /// Power node this buffer is attached to, if any.
    pub node: Option<PowerNodeId>,
    /// Network this buffer is on (derived from node), if any.
    pub network: Option<PowerNetworkId>,
    /// Current network satisfaction ratio (0-1024, where 1024 = 100%).
    /// Zero if unattached.
    pub satisfaction: u64,
}

/// Statistics for a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetworkStats {
    /// Satisfaction ratio (0-1024, where 1024 = 100%).
    pub satisfaction: u64,
    /// Current production (passive + online fuel + effective cyclic).
    pub production: Power,
    /// Total consumption from all registered consumers (factory + passive).
    pub consumption: Power,
    /// Always-on consumption from passive consumers.
    pub passive_consumption: Power,
    /// Theoretical max capacity (passive + all fuel generator supply + cyclic peak).
    pub capacity: Power,
    /// Total peak cyclic supply across all cycles.
    pub cyclic_supply: Power,
    /// Current effective cyclic production (peak × intensity / POWER_SCALE for each cycle).
    pub cyclic_production: Power,
    /// Current energy pool level from attached buffers (Joules).
    pub pool_level: Energy,
    /// Maximum energy pool capacity from attached buffers (Joules).
    pub pool_capacity: Energy,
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
            passive_consumption: 0,
            capacity: 100,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
        };
        assert!((stats.satisfaction_percent() - 1.0).abs() < f32::EPSILON);
    }

    #[test]
    fn satisfaction_percent_at_half_power() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE / 2,
            production: 50,
            consumption: 100,
            passive_consumption: 0,
            capacity: 100,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
        };
        assert!((stats.satisfaction_percent() - 0.5).abs() < f32::EPSILON);
    }

    #[test]
    fn is_full_power_when_satisfied() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE,
            production: 100,
            consumption: 100,
            passive_consumption: 0,
            capacity: 100,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
        };
        assert!(stats.is_full_power());
    }

    #[test]
    fn is_not_full_power_when_undersatisfied() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE - 1,
            production: 99,
            consumption: 100,
            passive_consumption: 0,
            capacity: 100,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
        };
        assert!(!stats.is_full_power());
    }

    #[test]
    fn deficit_when_consumption_exceeds_production() {
        let stats = NetworkStats {
            satisfaction: POWER_SCALE / 2,
            production: 50,
            consumption: 100,
            passive_consumption: 0,
            capacity: 100,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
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
            passive_consumption: 0,
            capacity: 200,
            cyclic_supply: 0,
            cyclic_production: 0,
            pool_level: 0,
            pool_capacity: 0,
        };
        assert_eq!(stats.deficit(), 0);
        assert_eq!(stats.surplus(), 50);
    }
}
