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
// ID Type Macros
// =============================================================================

/// Defines a generational ID type with u32 index and generation fields.
///
/// Generates:
/// - Struct with `index: u32` and `generation: u32` fields (pub)
/// - `new(index, generation)` constructor
/// - `idx()` method returning `usize`
/// - `generation()` method returning `u32`
///
/// # Usage
///
/// ```ignore
/// define_generational_id!(BeltId);
/// define_generational_id!(FactoryId, ord);  // Also derives PartialOrd, Ord
/// ```
macro_rules! define_generational_id {
    ($name:ident) => {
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
        pub struct $name {
            /// Slot index into arrays.
            pub index: u32,
            /// Generation counter for stale ID detection.
            pub generation: u32,
        }

        impl $name {
            /// Creates a new ID with the given index and generation.
            #[inline]
            pub const fn new(index: u32, generation: u32) -> Self {
                Self { index, generation }
            }

            /// Returns the slot index as usize for array indexing.
            #[inline]
            pub const fn idx(&self) -> usize {
                self.index as usize
            }

            /// Returns the generation counter.
            #[inline]
            pub const fn generation(&self) -> u32 {
                self.generation
            }
        }
    };
    ($name:ident, ord) => {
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
        pub struct $name {
            /// Slot index into arrays.
            pub index: u32,
            /// Generation counter for stale ID detection.
            pub generation: u32,
        }

        impl $name {
            /// Creates a new ID with the given index and generation.
            #[inline]
            pub const fn new(index: u32, generation: u32) -> Self {
                Self { index, generation }
            }

            /// Returns the slot index as usize for array indexing.
            #[inline]
            pub const fn idx(&self) -> usize {
                self.index as usize
            }

            /// Returns the generation counter.
            #[inline]
            pub const fn generation(&self) -> u32 {
                self.generation
            }
        }
    };
}

/// Defines a simple wrapper ID type (newtype pattern).
///
/// Generates a tuple struct with derives for serialization.
///
/// # Usage
///
/// ```ignore
/// define_simple_id!(PowerNetworkId, usize);
/// define_simple_id!(RequestId, u64);
/// ```
macro_rules! define_simple_id {
    ($name:ident, $inner:ty) => {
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
        pub struct $name(pub $inner);
    };
}

/// Defines a cross-segment reference type.
///
/// Generates a struct with `segment: SegmentId` and `local: $local` fields.
///
/// # Usage
///
/// ```ignore
/// define_ref_type!(FactoryRef, FactoryId);
/// define_ref_type!(StationRef, SegmentLocalStationId);
/// ```
macro_rules! define_ref_type {
    ($name:ident, $local:ty) => {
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
        pub struct $name {
            pub segment: SegmentId,
            pub local: $local,
        }

        impl $name {
            /// Creates a new cross-segment reference.
            #[inline]
            pub const fn new(segment: SegmentId, local: $local) -> Self {
                Self { segment, local }
            }
        }
    };
}

// =============================================================================
// Primitive Type Aliases
// =============================================================================

/// An item type is represented by a simple integer identifier.
pub type ItemType = u16;

/// Energy measured in Joules (J).
pub type Energy = u64;

/// Power measured in Watts (W).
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

define_generational_id!(BeltId, ord);

define_generational_id!(RouterId, ord);

define_generational_id!(StorageId);

// =============================================================================
// Production IDs (Segment-Local)
// =============================================================================

define_generational_id!(FactoryId, ord);

// =============================================================================
// Cross-Segment Reference Types
// =============================================================================

define_ref_type!(FactoryRef, FactoryId);
define_ref_type!(StorageRef, StorageId);
define_ref_type!(BeltRef, BeltId);
define_ref_type!(RouterRef, RouterId);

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
// Config IDs (Globally Unique - shared across segments)
// =============================================================================

define_simple_id!(SlotLimitConfigId, usize);

impl SlotLimitConfigId {
    /// Sentinel value for storages not associated with a registry.
    ///
    /// Used by `SegmentBuilder` convenience methods in tests where no registry
    /// is needed. Looking up this ID in a registry will always return `None`.
    pub const UNREGISTERED: Self = Self(usize::MAX);
}

// =============================================================================
// Power IDs (Globally Unique - no segment qualifier needed)
// =============================================================================

define_simple_id!(PowerNetworkId, usize);
define_simple_id!(PowerNodeId, usize);
define_simple_id!(PowerConsumerId, usize);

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
}

// =============================================================================
// Drone Logistics IDs (Mixed - see individual types)
// =============================================================================

define_simple_id!(StationId, usize);
define_simple_id!(SegmentLocalStationId, u32);
define_ref_type!(StationRef, SegmentLocalStationId);
define_simple_id!(RequestId, u64);
define_simple_id!(DroneNetworkId, usize);
define_simple_id!(FlightId, usize);
define_simple_id!(StationSlotId, usize);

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

define_simple_id!(CrossSegmentEdgeId, usize);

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
