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
/// Returns `volume_per_cycle * FLUID_SCALE / ticks_per_cycle` (scaled mB/tick),
/// or 0 if either input is zero. The FLUID_SCALE factor (1024) preserves
/// fractional precision — e.g., 100 mB / 60 ticks → 1706 (≈ 1.667 × 1024).
///
/// The network stores all rates in these scaled units and uses a fractional
/// accumulator in `update_pool` to convert back to whole mB losslessly.
pub fn fluid_rate_per_tick(volume_per_cycle: u64, ticks_per_cycle: u64) -> u64 {
    if volume_per_cycle == 0 || ticks_per_cycle == 0 {
        return 0;
    }
    volume_per_cycle * FLUID_SCALE / ticks_per_cycle
}
