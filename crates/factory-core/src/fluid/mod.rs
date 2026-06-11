//! Fluid network system with conservation-based pool mechanics.
//!
//! This module provides fluid networks that distribute fluid from producers
//! to consumers via a shared pool. Unlike power networks, fluids are conserved:
//! the network pool tracks total fluid volume that accumulates and depletes.
//!
//! # Architecture
//!
//! - [`FluidNetwork`](crate::fluid::network::FluidNetwork): Core network with pool, satisfaction ratios, and lazy eval.
//! - [`FluidBuffers`](crate::fluid::buffers::FluidBuffers): Segment-local SoA buffers for factory fluid I/O.
//! - [`FluidNodeGraph`](crate::fluid::node_graph::FluidNodeGraph): Abstract topology graph for fluid pipe networks.

pub mod buffers;
pub mod network;
pub mod node_graph;
pub mod sources;
pub mod tanks;

pub use buffers::{
    FactoryFluidBufferInfo, FluidBufferSlotInfo, FluidBuffers, FluidConsumerBufferArrays,
    FluidProducerBufferArrays,
};
pub use network::{FLUID_SCALE, FluidNetwork, FluidNetworkStats, FluidRegime};
pub use node_graph::{
    FluidConnectionResult, FluidDisconnectionResult, FluidNetAlloc, FluidNodeError, FluidNodeGraph,
    FluidNodeRemovalResult,
};
// FluidConnectionMutationResult and FluidDisconnectionMutationResult are defined
// below and re-exported from this module directly.
pub use sources::{PassiveFluidSourceArrays, PassiveFluidSourceError};
pub use tanks::FluidTankArrays;

use factory_types::{FactoryRef, FluidNetworkId, FluidType, FluidVolume, SegmentId};

/// Error types for fluid network operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FluidNetworkError {
    SegmentNotFound,
    /// Segment belongs to a different world than the facade. Returned by
    /// world-scoped facade methods to distinguish cross-world from
    /// "segment unknown to the universe".
    CrossWorld {
        segment: SegmentId,
        facade_world: factory_types::WorldId,
    },
    /// Factory ID is invalid (tombstoned or out of range).
    FactoryNotFound,
    PortIndexOutOfRange,
    NetworkNotFound(FluidNetworkId),
    /// Buffer's fluid type doesn't match the target network's fluid type.
    FluidTypeMismatch {
        buffer_type: FluidType,
        network_type: FluidType,
    },
    /// Factory's segment doesn't match the network's owning segment.
    SegmentMismatch {
        factory_segment: SegmentId,
        network_segment: SegmentId,
    },
    /// Buffer is already attached to a network. Detach first.
    AlreadyAttached(FluidNetworkId),
    /// Buffer is not attached to any network.
    AlreadyDetached,
    /// Cannot flush: network has online production or consumption.
    NetworkInUse,
}

impl std::fmt::Display for FluidNetworkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SegmentNotFound => write!(f, "segment not found"),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
            Self::FactoryNotFound => write!(f, "factory not found"),
            Self::PortIndexOutOfRange => write!(f, "port index out of range"),
            Self::NetworkNotFound(id) => write!(f, "fluid network {:?} not found", id),
            Self::FluidTypeMismatch {
                buffer_type,
                network_type,
            } => {
                write!(
                    f,
                    "fluid type mismatch: buffer type {buffer_type}, network type {network_type}"
                )
            }
            Self::SegmentMismatch {
                factory_segment,
                network_segment,
            } => {
                write!(
                    f,
                    "segment mismatch: factory on {factory_segment:?}, network on {network_segment:?}"
                )
            }
            Self::AlreadyAttached(id) => {
                write!(f, "buffer already attached to network {:?}", id)
            }
            Self::AlreadyDetached => write!(f, "buffer is not attached to any network"),
            Self::NetworkInUse => write!(
                f,
                "cannot flush: network has online production or consumption"
            ),
        }
    }
}

impl std::error::Error for FluidNetworkError {}

/// Result of attaching a fluid buffer to a network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidAttachResult {
    pub network: FluidNetworkId,
}

/// Result of detaching a fluid buffer from a network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidDetachResult {
    pub previous_network: FluidNetworkId,
    /// Fluid level retained in the buffer after detach.
    pub retained_level: u16,
}

/// Result of connecting two fluid nodes, including affected factories for cache sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidConnectionMutationResult {
    /// The underlying connection result (network topology change).
    pub connection: FluidConnectionResult,
    /// Factories affected by the network merge (were on the absorbed network).
    pub affected_factories: Vec<FactoryRef>,
}

/// Result of disconnecting two fluid nodes, including affected factories for cache sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidDisconnectionMutationResult {
    /// The underlying disconnection result (network topology change).
    pub disconnection: FluidDisconnectionResult,
    /// Factories affected by the network split (moved to the new network).
    pub affected_factories: Vec<FactoryRef>,
}

/// Result of flushing a fluid network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FluidFlushResult {
    /// The fluid type the network carried before flush, or `None` if untyped.
    pub fluid_type: Option<FluidType>,
    /// The volume of fluid that was in the pool (mB).
    pub volume: FluidVolume,
}

/// Converts a per-cycle volume into a scaled per-tick rate for network accounting.
///
/// Returns `ceil(volume_per_cycle * FLUID_SCALE / ticks_per_cycle)` (scaled mB/tick),
/// or 0 if either input is zero. The FLUID_SCALE factor (1024) preserves
/// fractional precision — e.g., 100 mB / 60 ticks → 1707 (≈ 1.667 × 1024).
///
/// Uses ceiling division so that any nonzero demand registers at least 1 scaled
/// unit. Without this, very slow rates (e.g., 1 mB / 2000 ticks) would truncate
/// to 0, making the network blind to that consumer's demand.
///
/// The network stores all rates in these scaled units and uses a fractional
/// accumulator in `update_pool` to convert back to whole mB losslessly.
pub fn fluid_rate_per_tick(volume_per_cycle: u64, ticks_per_cycle: u64) -> u64 {
    if volume_per_cycle == 0 || ticks_per_cycle == 0 {
        return 0;
    }
    (volume_per_cycle * FLUID_SCALE).div_ceil(ticks_per_cycle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_rate_returns_nonzero() {
        // 1 mB / 2000 ticks: integer division would truncate to 0; ceil keeps it nonzero.
        assert_eq!(fluid_rate_per_tick(1, 2000), 1);
    }

    #[test]
    fn exact_rate_unchanged() {
        // 100 mB / 60 ticks = 1706.67 → ceil = 1707
        assert_eq!(fluid_rate_per_tick(100, 60), 1707);
    }

    #[test]
    fn evenly_divisible_rate() {
        // 1 mB / 1 tick = 1024 (exact, no rounding needed)
        assert_eq!(fluid_rate_per_tick(1, 1), FLUID_SCALE);
    }

    #[test]
    fn zero_inputs_still_zero() {
        assert_eq!(fluid_rate_per_tick(0, 60), 0);
        assert_eq!(fluid_rate_per_tick(100, 0), 0);
        assert_eq!(fluid_rate_per_tick(0, 0), 0);
    }
}
