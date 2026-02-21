//! Fluid network system with conservation-based pool mechanics.
//!
//! This module provides fluid networks that distribute fluid from producers
//! to consumers via a shared pool. Unlike power networks, fluids are conserved:
//! the network pool tracks total fluid volume that accumulates and depletes.
//!
//! # Architecture
//!
//! - [`FluidNetwork`]: Core network with pool, satisfaction ratios, and lazy eval.
//! - [`FluidBufferArrays`]: Segment-local SoA buffers for factory fluid I/O.

pub mod buffers;
pub mod network;

pub use buffers::FluidBufferArrays;
pub use network::{FLUID_SCALE, FluidNetwork, FluidNetworkStats, FluidRegime};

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
        // 1 mB / 2000 ticks: previously truncated to 0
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
