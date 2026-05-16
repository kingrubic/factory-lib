//! Core simulation types for factory-lib.
//!
//! This crate contains the deterministic simulation logic that both client and server
//! execute identically: segments, logistics, production, power, and execution primitives.
//!
//! # Single-`unsafe` policy
//!
//! `factory-core` forbids `unsafe` crate-wide via `#![deny(unsafe_code)]`, with a
//! single `#[allow(unsafe_code)]` opt-out on
//! [`execution::SimulationPool::run_per_worker`] (implemented by
//! [`execution::ThreadPool`]). That one `unsafe` block transmutes a
//! non-`'static` closure reference so it can be handed to persistent worker
//! threads; the soundness argument is spelled out in the SAFETY comment there.
//! Any new `unsafe` requires explicit justification in review.

#![deny(unsafe_code)]

/// Drone logistics system for point-to-point item transport between stations.
pub mod drone;
/// Execution scheduling primitives (lazy evaluation, compiled execution).
pub mod execution;
/// Fluid network system with conservation-based pool mechanics.
pub mod fluid;
/// Core logistics primitives (belts, routers, storage, connections).
pub mod logistics;
/// Power generation and distribution system.
pub mod power;
/// Production systems (factories).
pub mod production;
/// Utility builders and test helpers.
pub mod utils;
/// Universe and Segment simulation (self-contained execution units).
pub mod world;

// Re-export factory-types for convenience
pub use factory_types;
// Re-export factory-spatial-types (the geometry leaf — factory-spatial
// extraction Step 4b) so downstream `factory_core::factory_spatial_types::…`
// paths keep resolving symmetrically with `factory_core::factory_types`.
pub use factory_spatial_types;

use crate::world::Universe;
use factory_types::Ticks;

/// Cadence at which `ServerTick` broadcasts a per-universe [`Universe::state_hash`]
/// for client-side desync detection.
///
/// Clients compare their locally-computed `state_hash` to the broadcast; a
/// mismatch triggers a client-initiated resync. 32 ticks = 1 second at 32
/// TPS, which bounds detection latency without paying the full-snapshot
/// hash cost on every tick. Tuning knob, not a protocol constant —
/// changing it is backwards-compatible.
///
/// See gh #67 for the incremental (Merkle-style) hash optimisation that
/// will eventually make per-tick hashing cheap enough to drop this
/// cadence to 1.
///
/// [`Universe::state_hash`]: crate::world::Universe::state_hash
pub const CHECKSUM_INTERVAL_TICKS: Ticks = 32;

/// Owns a `Universe`. The single point of `Universe` ownership for every deployment
/// mode — `NetworkedClient`, `DedicatedServer`, and `ListenHost` all hold exactly
/// one `SimHost` and borrow `&mut Universe` from it through transient view wrappers
/// so that only one subsystem can mutate the universe at a time (enforced at compile
/// time, not via locks).
pub struct SimHost {
    universe: Universe,
}

impl SimHost {
    pub fn new(universe: Universe) -> Self {
        Self { universe }
    }

    pub fn universe(&self) -> &Universe {
        &self.universe
    }

    pub fn universe_mut(&mut self) -> &mut Universe {
        &mut self.universe
    }
}

// Compile-time Send + Sync assertions for the types that the
// concurrent-mode wrapper in `factory-client` / `factory-host` will hold
// across thread boundaries (sim thread + render thread). These are
// const-evaluated, so a regression that breaks `Send` / `Sync` fails the
// build before any wrapper code touches them.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SimHost>();
    assert_send_sync::<world::Universe>();
    assert_send_sync::<world::segment::Segment>();
    assert_send_sync::<utils::CacheTracking>();
};

#[cfg(test)]
mod tests;
