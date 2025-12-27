//! Shared primitive types used across the factory library.

// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/// Energy measured in Joules (J).
pub type Energy = u64;

/// Power measured in Watts (W) = Joules per tick in simulation terms.
pub type Power = u64;

/// Number of simulation ticks.
pub type Ticks = u64;

/*
 * The size of a single item in world units.
 * This value should remain a power of two for performance reasons.
 */
pub const ITEM_SIZE: u32 = 128;

/**
 * A batch of items of a specific type and quantity. Not tied to a belt or storage unit.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ItemBatch {
    pub item_type: ItemType,
    pub quantity: u32,
}

// =============================================================================
// World and Segment Types
// =============================================================================

/// Unique identifier for a segment within the world.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SegmentId(pub usize);

// =============================================================================
// Drone Logistics Types
// =============================================================================

/// Unique identifier for a logistics station (world-level).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct StationId(pub usize);

/// Segment-local station identifier (compact storage).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SegmentLocalStationId(pub u32);

/// Globally unique station identifier combining segment and local ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GlobalStationId {
    pub segment_id: SegmentId,
    pub local_id: SegmentLocalStationId,
}

/// Request identifier for tracking pending logistics requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct RequestId(pub u64);

/// Unique identifier for a drone logistics network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct DroneNetworkId(pub usize);

/// Unique identifier for an in-flight drone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct FlightId(pub usize);

/// Unique identifier for a slot within a logistics station.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct StationSlotId(pub usize);

/// 2D coordinates for station positioning and distance calculation.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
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
