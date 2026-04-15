//! Core simulation types for factory-lib.
//!
//! This crate contains the deterministic simulation logic that both client and server
//! execute identically: segments, logistics, production, power, and execution primitives.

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
/// World and Segment simulation (self-contained execution units).
pub mod world;

// Re-export factory-types for convenience
pub use factory_types;

use crate::world::World;
use factory_types::Ticks;

/// Cadence at which `ServerTick` broadcasts a per-world [`World::state_hash`]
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
/// [`World::state_hash`]: crate::world::World::state_hash
pub const CHECKSUM_INTERVAL_TICKS: Ticks = 32;

/// Owns a `World`. The single point of `World` ownership for every deployment
/// mode — `NetworkedClient`, `DedicatedServer`, and `ListenHost` all hold exactly
/// one `SimHost` and borrow `&mut World` from it through transient view wrappers
/// so that only one subsystem can mutate the world at a time (enforced at compile
/// time, not via locks).
pub struct SimHost {
    world: World,
}

impl SimHost {
    pub fn new(world: World) -> Self {
        Self { world }
    }

    pub fn world(&self) -> &World {
        &self.world
    }

    pub fn world_mut(&mut self) -> &mut World {
        &mut self.world
    }
}

#[cfg(test)]
mod tests;
