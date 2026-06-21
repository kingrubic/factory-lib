//! Spatial primitive types for factory-lib.
//!
//! The leaf "types" crate of the spatial layer: world/local coordinates
//! and global position. Keeping these in a leaf crate lets the spatial
//! layer own its own primitives — and lets `factory-core` name them —
//! without `factory-core` gaining a `factory-spatial` (driver) edge.
//!
//! The coordinate *storage* (`i32` fields) is determinism-inert — no `Ord`,
//! never a map key, never read by the closed-core tick. The *distance metric*
//! IS determinism-critical, though: it is a lockstep ordering input (the drone
//! supplier sort) and feeds hashed + wired trip costs, so it returns a
//! deterministic fixed-point [`Fixed`], NOT `f32` (whose `sqrt`/`ceil` are not
//! bit-identical across platforms).

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

pub mod fixed;
pub use fixed::{FRAC_BITS, Fixed};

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

    /// Euclidean distance between two world positions (deterministic
    /// fixed-point; the 3-D inter-world / interplanetary frame).
    pub fn distance_to(&self, other: &Self) -> Fixed {
        Fixed::hypot3(
            other.x as i64 - self.x as i64,
            other.y as i64 - self.y as i64,
            other.z as i64 - self.z as i64,
        )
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
}

impl LocalCoords {
    /// 2-D local coordinates. The within-world frame is 2-D: local drones fly
    /// fixed-altitude over the surface, so routing ignores elevation
    /// (elevation, if ever added, is a separate sampled layer — see
    /// `docs/plans/spatial-substrate-187.md`).
    pub const fn new(x: i32, y: i32) -> Self {
        Self { x, y }
    }

    /// Euclidean distance between two points in the same local frame
    /// (deterministic fixed-point, 2-D).
    pub fn distance_to(&self, other: &Self) -> Fixed {
        Fixed::hypot2(
            other.x as i64 - self.x as i64,
            other.y as i64 - self.y as i64,
        )
    }

    /// Manhattan distance between two points in the same local frame
    /// (deterministic fixed-point; whole units, exact).
    pub fn linear_distance_to(&self, other: &Self) -> Fixed {
        let dx = (other.x as i64 - self.x as i64).abs();
        let dy = (other.y as i64 - self.y as i64).abs();
        Fixed::from_int(dx + dy)
    }
}

/// Fully qualified position in the Universe: `(world, local)`.
///
/// Two positions are in the same drone-transport reference frame iff their
/// [`WorldCoords`] are equal; otherwise transport is `TransportMode::Global`
/// and distance is measured between the two worlds.
///
/// Keeping the two frames as distinct typed fields (rather than flat
/// coordinate fields side by side) makes silently mixing frames
/// mid-computation inexpressible.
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

    /// True when both positions are in the same world.
    pub fn same_world(&self, other: &Self) -> bool {
        self.world == other.world
    }

    /// Euclidean local distance, or `None` if the positions are in different
    /// worlds (the frames aren't comparable). Deterministic fixed-point.
    pub fn local_distance_to(&self, other: &Self) -> Option<Fixed> {
        if !self.same_world(other) {
            return None;
        }
        Some(self.local.distance_to(&other.local))
    }

    /// Manhattan local distance, or `None` if the positions are in different
    /// worlds. Deterministic fixed-point.
    pub fn linear_local_distance_to(&self, other: &Self) -> Option<Fixed> {
        if !self.same_world(other) {
            return None;
        }
        Some(self.local.linear_distance_to(&other.local))
    }

    /// Distance between the two owning worlds, always defined. Deterministic
    /// fixed-point.
    pub fn world_distance_to(&self, other: &Self) -> Fixed {
        self.world.distance_to(&other.world)
    }
}

/// World-level spatial identity.
///
/// Wraps a world's in-memory coordinates (`World.geometry`); future
/// world-scoped spatial data lands here. rkyv-derived for symmetry, but
/// **not** itself a serialized field — `WorldSnapshot` carries
/// `coords: WorldCoords` and the snapshot/restore paths map through
/// [`WorldGeometry::coords`].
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
/// Consumer-domain data: the conservation invariant
/// `available + in_flight == drone_count` is read only by the spatial
/// scheduler, never by the closed core. Lives in this leaf crate so the
/// `factory-core` `StationSpec` wire-op carrier can name it cross-crate
/// without a `factory-core → factory-spatial` normal-dep edge — same
/// pattern as [`GlobalPosition`].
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

/// IPC message types for queue-based drone logistics — kept in this
/// leaf crate so the closed core can name the drone/spatial wire enums
/// without a spatial dep.
pub mod messages;
pub use messages::*;
