//! Spatial primitive types for factory-lib.
//!
//! The leaf "types" crate of the factory-spatial extraction (Step 4b):
//! world/local coordinates and global position, relocated **verbatim**
//! out of `factory-types` so the spatial layer owns its own primitives
//! without `factory-core` gaining a `factory-spatial` (driver) edge.
//!
//! These types are determinism-inert: no `Ord`, never used as a
//! map key or ordering input, never read by the closed core tick.
//! Their rkyv archived layout is byte-identical to the former
//! `factory_types::*` definitions (same fields, order, derives, and the
//! shared workspace `rkyv` version), so save/state hashes are unchanged
//! by the relocation.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// Position of a `World` within the Universe coordinate space.
///
/// Worlds are at discrete integer positions. Cross-World drone distance uses
/// this as the outer frame; the inner-frame position of a station within its
/// world is stored as [`LocalCoords`] and the pair is wrapped in
/// [`GlobalPosition`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct WorldCoords {
    pub x: i32,
    pub y: i32,
    pub z: i32,
}

impl WorldCoords {
    /// Creates WorldCoords at the given integer position.
    pub const fn new(x: i32, y: i32, z: i32) -> Self {
        Self { x, y, z }
    }

    /// Euclidean distance between two world positions.
    pub fn distance_to(&self, other: &Self) -> f32 {
        let dx = (other.x - self.x) as f64;
        let dy = (other.y - self.y) as f64;
        let dz = (other.z - self.z) as f64;
        (dx * dx + dy * dy + dz * dz).sqrt() as f32
    }
}

/// An entity's position within its owning [`World`](WorldCoords).
///
/// Same reference frame for any two stations in the same world. Not comparable
/// to a station in another world without going through [`GlobalPosition`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct LocalCoords {
    pub x: i32,
    pub y: i32,
    pub z: i32,
}

impl LocalCoords {
    /// 2D local coordinates at z=0.
    pub const fn new(x: i32, y: i32) -> Self {
        Self { x, y, z: 0 }
    }

    /// 3D local coordinates.
    pub const fn new_3d(x: i32, y: i32, z: i32) -> Self {
        Self { x, y, z }
    }

    /// Euclidean distance between two points in the same local frame.
    pub fn distance_to(&self, other: &Self) -> f32 {
        let dx = (self.x - other.x) as f64;
        let dy = (self.y - other.y) as f64;
        let dz = (self.z - other.z) as f64;
        (dx * dx + dy * dy + dz * dz).sqrt() as f32
    }

    /// Manhattan distance between two points in the same local frame.
    pub fn linear_distance_to(&self, other: &Self) -> f32 {
        let dx = (self.x - other.x).unsigned_abs() as u64;
        let dy = (self.y - other.y).unsigned_abs() as u64;
        let dz = (self.z - other.z).unsigned_abs() as u64;
        (dx + dy + dz) as f32
    }
}

/// Fully qualified position in the Universe: `(world, local)`.
///
/// Two positions are in the same drone-transport reference frame iff their
/// [`WorldCoords`] are equal; otherwise transport is `TransportMode::Global`
/// and distance is measured between the two worlds.
///
/// Moving the validation into the type system means the ambiguity in the old
/// `Coordinates` struct — which carried both local and global fields flat and
/// silently swapped frames mid-computation — is not expressible anymore.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct GlobalPosition {
    pub world: WorldCoords,
    pub local: LocalCoords,
}

impl GlobalPosition {
    pub const fn new(world: WorldCoords, local: LocalCoords) -> Self {
        Self { world, local }
    }

    /// Convenience: position at the origin world, 2D local.
    pub const fn at_origin(x: i32, y: i32) -> Self {
        Self {
            world: WorldCoords::new(0, 0, 0),
            local: LocalCoords::new(x, y),
        }
    }

    /// Convenience: position at the origin world, 3D local.
    pub const fn at_origin_3d(x: i32, y: i32, z: i32) -> Self {
        Self {
            world: WorldCoords::new(0, 0, 0),
            local: LocalCoords::new_3d(x, y, z),
        }
    }

    /// True when both positions are in the same world.
    pub fn same_world(&self, other: &Self) -> bool {
        self.world == other.world
    }

    /// Euclidean local distance, or `None` if the positions are in different
    /// worlds (the frames aren't comparable).
    pub fn local_distance_to(&self, other: &Self) -> Option<f32> {
        if !self.same_world(other) {
            return None;
        }
        Some(self.local.distance_to(&other.local))
    }

    /// Manhattan local distance, or `None` if the positions are in different
    /// worlds.
    pub fn linear_local_distance_to(&self, other: &Self) -> Option<f32> {
        if !self.same_world(other) {
            return None;
        }
        Some(self.local.linear_distance_to(&other.local))
    }

    /// Distance between the two owning worlds, always defined.
    pub fn world_distance_to(&self, other: &Self) -> f32 {
        self.world.distance_to(&other.world)
    }
}

/// World-level spatial identity.
///
/// Step 4b wraps the in-memory `World.coords`; future world-scoped
/// spatial data (the plan's "Spatial owns coords/WorldGeometry") lands
/// here. rkyv-derived for symmetry, but **not** a serialized field in
/// Step 4b — `WorldSnapshot` keeps `coords: WorldCoords` and the
/// snapshot/restore paths map through [`WorldGeometry::coords`], so the
/// serialized form (and every `state_hash`) is byte-identical to
/// pre-4b.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct WorldGeometry {
    pub coords: WorldCoords,
}

impl WorldGeometry {
    /// Wraps a world's [`WorldCoords`].
    pub const fn new(coords: WorldCoords) -> Self {
        Self { coords }
    }
}

/// Per-mode drone-fleet configuration — `{drone_count: u16}`.
///
/// Relocated from `factory-core/src/drone/config.rs` by Phase 7a-iii of
/// the closed-core boundary (the conservation invariant
/// `available + in_flight == drone_count` is consumer-domain: only the
/// spatial scheduler reads it). Placed in `factory-spatial-types` (leaf
/// crate) so the `factory-core` `StationSpec` wire-op carrier can name
/// it cross-crate without a `factory-core → factory-spatial` normal-dep
/// edge — matches the existing `GlobalPosition` precedent.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct DroneModeConfig {
    /// Number of drones in this fleet.
    pub drone_count: u16,
}

impl DroneModeConfig {
    /// Creates a new drone mode configuration.
    pub const fn new(drone_count: u16) -> Self {
        Self { drone_count }
    }
}

/// IPC message types for queue-based drone logistics (relocated
/// **verbatim** out of `factory-core`'s `drone::messages` in the
/// factory-spatial extraction Step 5c-i-a — leaf-only deps, same
/// pattern as the Step 4b geometry move; rkyv layout is crate-path-
/// independent so save/state hashes are unchanged by the relocation).
pub mod messages;
pub use messages::*;
