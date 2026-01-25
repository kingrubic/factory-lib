//! Shared primitive types used across the factory library.
//!
//! This crate contains all ID types and primitive definitions that define
//! the wire format for network communication.
//!
//! ## ID Scope Conventions
//!
//! This crate uses two naming conventions for identifiers:
//!
//! - **`*Id`**: Either segment-local (e.g., `FactoryId`, `BeltId`) or globally unique
//!   (e.g., `PowerNetworkId`). Check the doc comment for scope.
//! - **`*Ref`**: Always a cross-segment reference containing `{ segment: SegmentId, local: *Id }`.
//!   Examples: `FactoryRef`, `StationRef`.
//!
//! Segment-local IDs are only valid within their segment's arrays. Use the corresponding
//! `*Ref` type when referencing entities across segment boundaries.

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

/// Sentinel value indicating no wake is scheduled.
/// Using u64::MAX allows simple comparison: `wake_at_tick <= current_tick` works correctly
/// since no real tick will ever equal u64::MAX.
pub const TICK_NEVER: Ticks = Ticks::MAX;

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
///
/// Uses generational indexing for stale segment detection:
/// - `index`: Slot index (0-65535)
/// - `generation`: Incremented on slot reuse to detect stale IDs
///
/// This allows segment IDs to be reused after deletion while still detecting
/// stale references.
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
pub struct SegmentId {
    /// Slot index for segment storage.
    pub index: u16,
    /// Generation counter for stale ID detection.
    pub generation: u16,
}

impl SegmentId {
    /// Creates a new segment ID with the given index and generation.
    #[inline]
    pub const fn new(index: u16, generation: u16) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array/map indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

// =============================================================================
// Logistics IDs (Segment-Local - require SegmentId for cross-segment use)
// =============================================================================

/// Unique identifier for a belt within a segment.
///
/// Uses generational indexing for stable IDs across removals:
/// - `index`: Slot index into belt arrays
/// - `generation`: Incremented on slot reuse to detect stale IDs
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
pub struct BeltId {
    /// Slot index into belt arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl BeltId {
    /// Creates a new belt ID with the given index and generation.
    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

/// Unique identifier for a router within a segment.
///
/// Uses generational indexing for stable IDs across removals:
/// - `index`: Slot index into router arrays
/// - `generation`: Incremented on slot reuse to detect stale IDs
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
pub struct RouterId {
    /// Slot index into router arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl RouterId {
    /// Creates a new router ID with the given index and generation.
    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

/// Unique identifier for a storage within a segment.
///
/// Uses generational indexing for stable IDs across removals:
/// - `index`: Slot index into storage arrays
/// - `generation`: Incremented on slot reuse to detect stale IDs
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
pub struct StorageId {
    /// Slot index into storage arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl StorageId {
    /// Creates a new storage ID with the given index and generation.
    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

// =============================================================================
// Production IDs (Segment-Local)
// =============================================================================

/// Unique identifier for a factory within a segment.
///
/// Uses generational indexing for stable IDs across removals:
/// - `index`: Slot index into SoA arrays
/// - `generation`: Incremented on slot reuse to detect stale IDs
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
pub struct FactoryId {
    /// Slot index into SoA arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl FactoryId {
    /// Creates a new factory ID with the given index and generation.
    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

// =============================================================================
// Cross-Segment Reference Types
// =============================================================================

/// Reference to a factory in a specific segment.
///
/// Used by world-level systems (power networks, drone networks) that need to
/// reference entities across segment boundaries. Segment-internal code uses
/// the simpler `FactoryId` directly.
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
pub struct FactoryRef {
    pub segment: SegmentId,
    pub local: FactoryId,
}

impl FactoryRef {
    /// Creates a new factory reference.
    #[inline]
    pub const fn new(segment: SegmentId, local: FactoryId) -> Self {
        Self { segment, local }
    }
}

/// Reference to a storage in a specific segment.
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
pub struct StorageRef {
    pub segment: SegmentId,
    pub local: StorageId,
}

impl StorageRef {
    /// Creates a new storage reference.
    #[inline]
    pub const fn new(segment: SegmentId, local: StorageId) -> Self {
        Self { segment, local }
    }
}

/// Reference to a belt in a specific segment.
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
pub struct BeltRef {
    pub segment: SegmentId,
    pub local: BeltId,
}

impl BeltRef {
    /// Creates a new belt reference.
    #[inline]
    pub const fn new(segment: SegmentId, local: BeltId) -> Self {
        Self { segment, local }
    }
}

/// Reference to a router in a specific segment.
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
pub struct RouterRef {
    pub segment: SegmentId,
    pub local: RouterId,
}

impl RouterRef {
    /// Creates a new router reference.
    #[inline]
    pub const fn new(segment: SegmentId, local: RouterId) -> Self {
        Self { segment, local }
    }
}

// =============================================================================
// Node IDs (for segment topology)
// =============================================================================

/// Identifies a node in a segment's topology graph.
/// Nodes are factories, storages, routers, or station slots that connect via belts.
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
    /// Station slot for drone logistics (segment-local belt connections).
    ///
    /// Uses segment-local station ID since station slots only participate in
    /// belt topology within their containing segment. Cross-segment station
    /// coordination uses [`StationRef`] directly in drone messages.
    StationSlot(SegmentLocalStationId, StationSlotId),
    /// Router for item distribution between belts.
    Router(RouterId),
}

// =============================================================================
// Power IDs (Globally Unique - no segment qualifier needed)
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

/// Globally unique identifier for a power node (abstract connection point in power graph).
///
/// Unlike segment-scoped IDs (e.g., [`FactoryId`], [`BeltId`]), this ID is globally unique
/// and does not require a [`SegmentId`] qualifier. It doesn't follow the `*Ref` naming
/// convention because power nodes exist outside the segment hierarchy - they're managed
/// by the world-level `PowerNodeGraph`.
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
pub struct PowerNodeId(pub usize);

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
// Power Role
// =============================================================================

/// Defines how a factory interacts with the power network.
///
/// # Variants
///
/// - `None`: Factory does not participate in power (unpowered).
/// - `Consumer`: Factory consumes power from the network while running.
///   Registered once when added; watts count toward network's `total_consumption`.
/// - `Producer`: Factory produces power for the network while running (fuel generator).
///   Reports watts online/offline during cycles; affects `online_fuel_capacity`.
///
/// # Network Calculation
///
/// The power network calculates satisfaction as:
/// `satisfaction = (constant + online_fuel) << 10 / total_consumption` (0-1024 scale)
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
pub enum PowerRole {
    /// Factory does not participate in power (unpowered).
    #[default]
    None,
    /// Factory consumes power from the network while running.
    ///
    /// The `watts` value is registered once when the factory is added to a segment.
    /// It counts toward the network's `total_consumption` for satisfaction calculation.
    Consumer {
        /// Power consumption rate in watts.
        watts: Power,
    },
    /// Factory produces power for the network while running (fuel generator).
    ///
    /// The `watts` value is reported online when a cycle starts and offline when
    /// the factory stalls or goes idle. Only online capacity contributes to satisfaction.
    Producer {
        /// Power production rate in watts.
        watts: Power,
    },
}

impl PowerRole {
    /// Returns true if this factory consumes power.
    #[inline]
    pub const fn is_consumer(&self) -> bool {
        matches!(self, PowerRole::Consumer { .. })
    }

    /// Returns true if this factory produces power.
    #[inline]
    pub const fn is_producer(&self) -> bool {
        matches!(self, PowerRole::Producer { .. })
    }

    /// Returns true if this factory participates in power (consumer or producer).
    #[inline]
    pub const fn participates(&self) -> bool {
        !matches!(self, PowerRole::None)
    }

    /// Returns the watts value for consumers or producers, or 0 for unpowered.
    #[inline]
    pub const fn watts(&self) -> Power {
        match self {
            PowerRole::None => 0,
            PowerRole::Consumer { watts } | PowerRole::Producer { watts } => *watts,
        }
    }

    /// Creates a consumer power role.
    #[inline]
    pub const fn consumer(watts: Power) -> Self {
        PowerRole::Consumer { watts }
    }

    /// Creates a producer power role.
    #[inline]
    pub const fn producer(watts: Power) -> Self {
        PowerRole::Producer { watts }
    }
}

/// Reference to a powered entity that can be attached to a power node.
///
/// Uses cross-segment references (`FactoryRef`) so that the segment containing
/// the entity is known, enabling O(1) lookup instead of iterating all segments.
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
pub enum PoweredEntityId {
    Factory(FactoryRef),
    FuelGenerator(FuelGeneratorId),
}

// =============================================================================
// Drone Logistics IDs (Mixed - see individual types)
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

/// Reference to a station in a specific segment.
///
/// Used by world-level systems (drone networks) that need to reference
/// stations across segment boundaries. Segment-internal code uses
/// `SegmentLocalStationId` directly.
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
pub struct StationRef {
    pub segment: SegmentId,
    pub local: SegmentLocalStationId,
}

impl StationRef {
    /// Creates a new station reference.
    #[inline]
    pub const fn new(segment: SegmentId, local: SegmentLocalStationId) -> Self {
        Self { segment, local }
    }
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

/// Globally unique identifier for a station slot.
/// Combines station identity with slot index for self-contained slot references.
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
pub struct GlobalSlotId {
    pub station_id: StationId,
    pub slot_index: u32,
}

impl GlobalSlotId {
    /// Creates a new global slot ID.
    #[inline]
    pub const fn new(station_id: StationId, slot_index: u32) -> Self {
        Self {
            station_id,
            slot_index,
        }
    }

    /// Returns the slot index as a StationSlotId.
    #[inline]
    pub const fn slot_id(&self) -> StationSlotId {
        StationSlotId(self.slot_index as usize)
    }
}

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

/// 3D coordinates within a specific dimension.
///
/// Regular drones can only travel within the same dimension, while Warp drones
/// can cross dimensions via explicit warp links.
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
    pub z: f32,
    /// Dimension identifier. 0 = default/home dimension.
    pub dimension: u16,
}

impl Coordinates {
    /// Creates new 2D coordinates at the given position in the default dimension (z=0).
    pub fn new(x: f32, y: f32) -> Self {
        Self {
            x,
            y,
            z: 0.0,
            dimension: 0,
        }
    }

    /// Creates new 3D coordinates at the given position in the default dimension.
    pub fn new_3d(x: f32, y: f32, z: f32) -> Self {
        Self {
            x,
            y,
            z,
            dimension: 0,
        }
    }

    /// Creates new 2D coordinates at the given position in a specific dimension (z=0).
    pub fn with_dimension(x: f32, y: f32, dimension: u16) -> Self {
        Self {
            x,
            y,
            z: 0.0,
            dimension,
        }
    }

    /// Creates new 3D coordinates at the given position in a specific dimension.
    pub fn with_dimension_3d(x: f32, y: f32, z: f32, dimension: u16) -> Self {
        Self { x, y, z, dimension }
    }

    /// Returns true if both coordinates are in the same dimension.
    pub fn same_dimension(&self, other: &Coordinates) -> bool {
        self.dimension == other.dimension
    }

    /// Calculates Euclidean distance to another point within the same dimension.
    ///
    /// Returns `None` if the coordinates are in different dimensions,
    /// since regular distance is undefined across dimensions.
    pub fn distance_to(&self, other: &Coordinates) -> Option<f32> {
        if !self.same_dimension(other) {
            return None;
        }
        let dx = self.x - other.x;
        let dy = self.y - other.y;
        let dz = self.z - other.z;
        Some((dx * dx + dy * dy + dz * dz).sqrt())
    }

    /// Calculates linear (Manhattan) distance to another point within the same dimension.
    ///
    /// Returns `None` if the coordinates are in different dimensions,
    /// since regular distance is undefined across dimensions.
    pub fn linear_distance_to(&self, other: &Coordinates) -> Option<f32> {
        if !self.same_dimension(other) {
            return None;
        }
        let dx = (self.x - other.x).abs();
        let dy = (self.y - other.y).abs();
        let dz = (self.z - other.z).abs();
        Some(dx + dy + dz)
    }
}

// =============================================================================
// Cost Functions
// =============================================================================

/// Energy cost calculation for drone flights.
///
/// Takes source and destination coordinates and whether the flight uses a warp link.
/// Returns energy cost in joules.
pub type EnergyCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy;

/// Time cost calculation for drone flights (in ticks).
///
/// Takes source and destination coordinates and whether the flight uses a warp link.
/// Returns flight duration in ticks.
pub type TimeCostFn = fn(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32;

/// Default energy cost function: linear distance-based.
///
/// - Warp flights: Fixed cost of 1000 energy
/// - Regular flights: Linear distance * 100 energy per unit
/// - Cross-dimension regular flights: Impossible (returns Energy::MAX)
pub fn default_energy_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy {
    if is_warp {
        1000 // Fixed warp cost
    } else if !from.same_dimension(to) {
        Energy::MAX // Impossible without warp
    } else {
        // Use linear_distance_to, default to 0 if None (shouldn't happen in same dimension)
        let distance = from.linear_distance_to(to).unwrap_or(0.0);
        (distance * 100.0) as Energy
    }
}

/// Default time cost function: euclidean distance-based.
///
/// - Warp flights: Fixed duration of 10 ticks (not instant)
/// - Regular flights: Euclidean distance / 10 (10 units per tick drone speed)
/// - Cross-dimension regular flights: Impossible (returns u32::MAX)
pub fn default_time_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32 {
    if is_warp {
        10 // Warp takes 10 ticks (not instant)
    } else if !from.same_dimension(to) {
        u32::MAX // Impossible without warp
    } else {
        // Use distance_to, default to 0 if None (shouldn't happen in same dimension)
        let distance = from.distance_to(to).unwrap_or(0.0);
        (distance / 10.0).ceil() as u32 // 10 units per tick speed
    }
}

// =============================================================================
// Transport Mode
// =============================================================================

/// Transport mode for drone trips.
///
/// - **Regular**: Same-dimension only, linear energy cost based on distance.
/// - **Warp**: Can cross dimensions (or expensive same-dimension shortcut), fixed energy cost.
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
pub enum TransportMode {
    /// Regular transport: same-dimension only, linear energy cost.
    #[default]
    Regular,
    /// Warp transport: any dimension, fixed energy cost.
    Warp,
}
