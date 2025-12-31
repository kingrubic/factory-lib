//! Shared primitive types used across the factory library.
//!
//! This crate contains all ID types and primitive definitions that define
//! the wire format for network communication.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

// =============================================================================
// Primitive Type Aliases
// =============================================================================

/// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/// Energy measured in Joules (J).
pub type Energy = u64;

/// Power measured in Watts (W) = Joules per tick in simulation terms.
pub type Power = u64;

/// Number of simulation ticks.
pub type Ticks = u64;

/// The size of a single item in world units.
/// This value should remain a power of two for performance reasons.
pub const ITEM_SIZE: u32 = 128;

// =============================================================================
// Item Types
// =============================================================================

/// A batch of items of a specific type and quantity. Not tied to a belt or storage unit.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct ItemBatch {
    pub item_type: ItemType,
    pub quantity: u32,
}

// =============================================================================
// World and Segment IDs
// =============================================================================

/// Unique identifier for a segment within the world.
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
pub struct SegmentId(pub usize);

// =============================================================================
// Logistics IDs
// =============================================================================

/// Unique identifier for a belt within a segment.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct BeltId(pub usize);

/// Unique identifier for a router within a segment.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct RouterId(pub usize);

/// Unique identifier for a storage within a segment.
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
pub struct StorageId(pub usize);

// =============================================================================
// Production IDs
// =============================================================================

/// Unique identifier for a factory within a segment.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct FactoryId(pub usize);

// =============================================================================
// Node IDs (for segment topology)
// =============================================================================

/// Identifies a node in a segment's topology graph.
/// Nodes are either factories or storages that connect via belts.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    /// Station slot for drone logistics.
    /// Uses GlobalStationId (segment_id + local_id) so segments can handle belt transfers locally.
    StationSlot(GlobalStationId, StationSlotId),
}

// =============================================================================
// Power IDs
// =============================================================================

/// Unique identifier for a power network.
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
pub struct PowerNetworkId(pub usize);

/// Unique identifier for a power consumer within a segment.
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
pub struct PowerConsumerId(pub usize);

/// Unique identifier for a constant generator within a power network.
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
pub struct ConstantGeneratorId(pub usize);

/// Unique identifier for a fuel generator within a power network.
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
pub struct FuelGeneratorId(pub usize);

// =============================================================================
// Drone Logistics IDs
// =============================================================================

/// Unique identifier for a logistics station (world-level).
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
pub struct StationId(pub usize);

/// Segment-local station identifier (compact storage).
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
pub struct SegmentLocalStationId(pub u32);

/// Globally unique station identifier combining segment and local ID.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct GlobalStationId {
    pub segment_id: SegmentId,
    pub local_id: SegmentLocalStationId,
}

/// Request identifier for tracking pending logistics requests.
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
pub struct RequestId(pub u64);

/// Unique identifier for a drone logistics network.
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
pub struct DroneNetworkId(pub usize);

/// Unique identifier for an in-flight drone.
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
pub struct FlightId(pub usize);

/// Unique identifier for a slot within a logistics station.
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
pub struct StationSlotId(pub usize);

// =============================================================================
// Execution IDs
// =============================================================================

/// Unique identifier for a cross-segment edge.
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
pub struct CrossSegmentEdgeId(pub usize);

// =============================================================================
// Spatial Types
// =============================================================================

/// 2D coordinates for station positioning and distance calculation.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
pub struct Coordinates {
    pub x: f32,
    pub y: f32,
}

impl Coordinates {
    /// Creates new coordinates at the given position.
    pub fn new(x: f32, y: f32) -> Self {
        Self { x, y }
    }

    /// Calculates Euclidean distance to another point.
    pub fn distance_to(&self, other: &Coordinates) -> f32 {
        let dx = self.x - other.x;
        let dy = self.y - other.y;
        (dx * dx + dy * dy).sqrt()
    }
}
