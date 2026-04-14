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

/// Trait for ID types that can be used as keys in dense Vec-backed maps.
///
/// Implemented by `define_simple_id!` types where the inner value is a
/// small integer usable as a direct index into a [`Vec`]-backed container.
/// "Dense" here means the expected allocation pattern packs live values
/// contiguously near index 0 — not that ids are monotonic. Slots are
/// reused via `DenseMap::allocate`'s min-first free list (see #71 in
/// factory-core), and `DenseMap::compact_tail` relies on that packing to
/// reclaim trailing memory. Ids are therefore *not* monotonic; a freed id
/// can be reissued to a new value.
///
/// # Contract
///
/// - `to_index` / `from_index` form a bijection on valid (non-sentinel)
///   values. Round-tripping any id through the pair must return the same
///   id.
/// - Each implementing type must define a sentinel `NONE` value (by
///   convention `inner::MAX`) reserved as an Option-free tombstone. The
///   sentinel must never be passed to `from_index` or inserted into a
///   `DenseMap` — doing so would require allocating a Vec of `inner::MAX`
///   length.
///
/// # ABA is not protected
///
/// `DenseId` carries no generation — slot reuse means a freed id and a
/// later-allocated id can share the same bit pattern. Callers that need
/// ABA detection must pair the id with a per-slot generation sidecar (see
/// `factory-core::world::ref_validation` and umbrella #72) or use a
/// generational SoA container.
pub trait DenseId: Copy {
    fn to_index(self) -> usize;
    fn from_index(idx: usize) -> Self;
}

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
/// define_generational_id!(FactoryId, u16);
///
/// All variants derive `PartialOrd`/`Ord` so the IDs can be used as
/// `BTreeMap` keys, which is required for deterministic iteration in
/// lockstep multiplayer.
/// ```
// TODO(#84): delete this macro once the `GenerationalId` trait is removed.
#[allow(unused_macros)]
macro_rules! define_generational_id {
    ($name:ident) => {
        define_generational_id!($name, u32);
    };
    ($name:ident, ord) => {
        define_generational_id!($name, u32, ord);
    };
    ($name:ident, $inner:ty) => {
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
        #[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
        pub struct $name {
            /// Slot index into arrays.
            pub index: $inner,
            /// Generation counter for stale ID detection.
            pub generation: $inner,
        }

        impl $name {
            /// Creates a new ID with the given index and generation.
            #[inline]
            pub const fn new(index: $inner, generation: $inner) -> Self {
                Self { index, generation }
            }

            /// Returns the slot index as usize for array indexing.
            #[inline]
            pub const fn idx(&self) -> usize {
                self.index as usize
            }

            /// Returns the generation counter.
            #[inline]
            pub const fn generation(&self) -> $inner {
                self.generation
            }

            /// Sentinel value representing "no ID" / "not assigned".
            pub const NONE: Self = Self {
                index: <$inner>::MAX,
                generation: <$inner>::MAX,
            };

            /// Returns `true` if this is the sentinel "none" value.
            #[inline]
            pub const fn is_none(self) -> bool {
                self.index == <$inner>::MAX
            }

            /// Converts to `Option`, returning `None` for the sentinel value.
            #[inline]
            pub const fn to_option(self) -> Option<Self> {
                if self.is_none() { None } else { Some(self) }
            }
        }

        impl $crate::DenseId for $name {
            #[inline]
            fn to_index(self) -> usize {
                self.index as usize
            }

            #[inline]
            fn from_index(idx: usize) -> Self {
                Self {
                    index: idx as $inner,
                    generation: 0,
                }
            }
        }
    };
    ($name:ident, $inner:ty, ord) => {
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
        #[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
        pub struct $name {
            /// Slot index into arrays.
            pub index: $inner,
            /// Generation counter for stale ID detection.
            pub generation: $inner,
        }

        impl $name {
            /// Creates a new ID with the given index and generation.
            #[inline]
            pub const fn new(index: $inner, generation: $inner) -> Self {
                Self { index, generation }
            }

            /// Returns the slot index as usize for array indexing.
            #[inline]
            pub const fn idx(&self) -> usize {
                self.index as usize
            }

            /// Returns the generation counter.
            #[inline]
            pub const fn generation(&self) -> $inner {
                self.generation
            }

            /// Sentinel value representing "no ID" / "not assigned".
            pub const NONE: Self = Self {
                index: <$inner>::MAX,
                generation: <$inner>::MAX,
            };

            /// Returns `true` if this is the sentinel "none" value.
            #[inline]
            pub const fn is_none(self) -> bool {
                self.index == <$inner>::MAX
            }

            /// Converts to `Option`, returning `None` for the sentinel value.
            #[inline]
            pub const fn to_option(self) -> Option<Self> {
                if self.is_none() { None } else { Some(self) }
            }
        }

        impl $crate::DenseId for $name {
            #[inline]
            fn to_index(self) -> usize {
                self.index as usize
            }

            #[inline]
            fn from_index(idx: usize) -> Self {
                Self {
                    index: idx as $inner,
                    generation: 0,
                }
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
/// define_simple_id!(FlightId, u32);
/// ```
macro_rules! define_simple_id {
    ($name:ident, $inner:ty) => {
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
        #[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
        pub struct $name(pub $inner);

        impl $name {
            /// Sentinel value representing "no ID" / "not assigned".
            pub const NONE: Self = Self(<$inner>::MAX);

            /// Returns `true` if this is the sentinel "none" value.
            #[inline]
            pub const fn is_none(self) -> bool {
                self.0 == <$inner>::MAX
            }

            /// Converts to `Option`, returning `None` for the sentinel value.
            #[inline]
            pub const fn to_option(self) -> Option<Self> {
                if self.is_none() { None } else { Some(self) }
            }
        }

        impl DenseId for $name {
            #[inline]
            fn to_index(self) -> usize {
                self.0 as usize
            }
            #[inline]
            fn from_index(idx: usize) -> Self {
                debug_assert!(idx <= <$inner>::MAX as usize, "DenseId index overflow");
                Self(idx as $inner)
            }
        }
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
/// define_ref_type!(StationRef, StationId);
/// ```
macro_rules! define_ref_type {
    ($name:ident, $local:ty) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Serialize,
            Deserialize,
            Archive,
            RkyvDeserialize,
            RkyvSerialize,
        )]
        #[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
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

/// Energy in Joules (J).
///
/// Internal unit: 1 energy = 1 Joule. A [`Power`] value of `P` adds `P` Joules
/// per tick, so at 32 TPS a power of 1 delivers 32 J/s (= 32 SI Watts).
///
/// Used for network-level aggregation where per-entity values may sum beyond u32::MAX.
/// See [`CompactEnergy`] for per-entity storage.
pub type Energy = u64;

/// Compact energy for per-entity SoA arrays (Joules, u32).
///
/// Same unit as [`Energy`] but uses u32 for cache efficiency in
/// per-entity SoA arrays. Max ~4.29 billion J per entity.
/// The wider [`Energy`] (u64) is used for network-level operations
/// where individual values can sum beyond u32::MAX.
pub type CompactEnergy = u32;

/// Power in Joules per tick (J/tick).
///
/// Internal unit: 1 power = 1 J/tick. To convert to SI Watts for display:
/// `watts = power * ticks_per_second`. Used for network-level aggregation;
/// see [`CompactPower`] for per-entity storage.
pub type Power = u64;

/// Compact power for per-entity SoA arrays (J/tick, u32).
///
/// Same unit as [`Power`] but uses u32 for cache efficiency in
/// per-entity SoA arrays. Max ~4.29 billion J/tick per entity.
/// The wider [`Power`] (u64) is used for network-level operations.
pub type CompactPower = u32;

/// Fractional energy accumulator for power charging (always in `[0, POWER_SCALE)`).
///
/// Tracks sub-unit remainder from `charge_rate * satisfaction / POWER_SCALE`
/// across ticks, preventing truncation dead zones. Since `POWER_SCALE` = 1024,
/// the maximum remainder is 1023 which fits comfortably in u16.
pub type PowerRemainder = u16;

/// Number of simulation ticks.
///
/// u32 supports ~4.29 billion ticks = ~4.25 years at 32 TPS.
pub type Ticks = u32;

/// Sentinel value indicating no wake is scheduled.
/// Using u32::MAX allows simple comparison: `wake_at_tick <= current_tick` works correctly
/// since no real tick will ever equal u32::MAX.
pub const TICK_NEVER: Ticks = Ticks::MAX;

/// Belt movement speed in distance units per tick.
///
/// Constrained to `1..=ITEM_SIZE` (128), so u8 is sufficient.
pub type BeltSpeed = u8;

/// Belt distance in world units.
///
/// Max belt = 65535 distance units = ~511 items (at ITEM_SIZE=128).
pub type BeltDistance = u16;

/// The size of a single item in world units.
/// This value should remain a power of two for performance reasons.
pub const ITEM_SIZE: u16 = 128;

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
    pub quantity: u16,
}

/// A recipe-level fluid requirement: which fluid and how much per cycle.
///
/// Infrastructure fields (buffer capacity, network_id) live on the buffer
/// itself, set via `resize_fluid_buffers`. This type carries only the
/// recipe-specific information.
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
pub struct FluidBatch {
    pub fluid_type: FluidType,
    pub volume_per_cycle: CompactFluidVolume,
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
#[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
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

    /// Sentinel value representing "no segment" / "not assigned".
    pub const NONE: Self = Self {
        index: u16::MAX,
        generation: u16::MAX,
    };

    /// Returns `true` if this is the sentinel "none" value.
    #[inline]
    pub const fn is_none(self) -> bool {
        self.index == u16::MAX
    }

    /// Converts to `Option`, returning `None` for the sentinel value.
    #[inline]
    pub const fn to_option(self) -> Option<Self> {
        if self.is_none() { None } else { Some(self) }
    }
}

// =============================================================================
// Logistics IDs (Segment-Local - require SegmentId for cross-segment use)
// =============================================================================

define_simple_id!(BeltId, u16);

impl BeltId {
    /// Creates a new belt ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedBeltRef`, which
    /// compares a claimed generation against the per-slot sidecar inside
    /// `BeltSleepArrays`. See #80.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(RouterId, u16);

impl RouterId {
    /// Creates a new router ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedRouterRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `RouterArrays`. See #79.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(StorageId, u16);

impl StorageId {
    /// Creates a new storage ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedStorageRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `StorageArrays`. See #77.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(ConnectionBufferId, u16);

impl ConnectionBufferId {
    /// Creates a new connection buffer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedConnectionBufferRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `ConnectionBufferArrays`. See #78.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

// =============================================================================
// Production IDs (Segment-Local)
// =============================================================================

define_simple_id!(FactoryId, u16);

impl FactoryId {
    /// Creates a new factory ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedFactoryRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `FactoryArrays`. See #81.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

// =============================================================================
// Cross-Segment Reference Types
// =============================================================================

define_ref_type!(FactoryRef, FactoryId);
define_ref_type!(StorageRef, StorageId);
define_ref_type!(BeltRef, BeltId);
define_ref_type!(RouterRef, RouterId);
define_ref_type!(ConnectionBufferRef, ConnectionBufferId);
define_ref_type!(FluidTankRef, FluidTankId);
define_ref_type!(PassiveFluidSourceRef, PassiveFluidSourceId);
define_ref_type!(PowerConsumerRef, PowerConsumerId);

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
#[rkyv(derive(Hash, PartialEq, Eq))]
pub enum NodeId {
    Factory(FactoryId),
    Storage(StorageId),
    /// Station slot for drone logistics (segment-local belt connections).
    ///
    /// Uses segment-local station ID since station slots only participate in
    /// belt topology within their containing segment. Cross-segment station
    /// coordination uses [`StationRef`] directly in drone messages.
    StationSlot(StationId, StationSlotId),
    /// Router for item distribution between belts.
    Router(RouterId),
}

// =============================================================================
// Config IDs (Globally Unique - shared across segments)
// =============================================================================

define_simple_id!(SlotLimitConfigId, u32);

// =============================================================================
// Power IDs (Globally Unique - no segment qualifier needed)
// =============================================================================

define_simple_id!(PowerNetworkId, u32);

impl PowerNetworkId {
    /// Creates a new power network ID at the given slot index.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(PowerNodeId, u32);

impl PowerNodeId {
    /// Creates a new power node ID at the given slot index.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(PowerConsumerId, u16);

impl PowerConsumerId {
    /// Creates a new power consumer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedPowerConsumerRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `StationPowerBuffers`. See #82.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(EnergyBufferId, u32);
define_simple_id!(PassiveConsumerId, u32);
define_simple_id!(ActivePowerBufferId, u32);
define_simple_id!(PassiveGeneratorId, u32);
define_simple_id!(CyclicGeneratorId, u32);

impl EnergyBufferId {
    /// Creates a new energy buffer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedEnergyBufferRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `EnergyBufferArrays`. See #83.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

impl PassiveConsumerId {
    /// Creates a new passive consumer ID at the given slot index.
    ///
    /// Narrow id — no generation field. See
    /// `factory-core::world::ref_validation::ValidatedPassiveConsumerRef`.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

impl ActivePowerBufferId {
    /// Creates a new active power buffer ID at the given slot index.
    ///
    /// Narrow id — no generation field. See
    /// `factory-core::world::ref_validation::ValidatedActivePowerBufferRef`.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

impl PassiveGeneratorId {
    /// Creates a new passive generator ID at the given slot index.
    ///
    /// Narrow id — no generation field. See
    /// `factory-core::world::ref_validation::ValidatedPassiveGeneratorRef`.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

impl CyclicGeneratorId {
    /// Creates a new cyclic generator ID at the given slot index.
    ///
    /// Narrow id — no generation field. See
    /// `factory-core::world::ref_validation::ValidatedCyclicGeneratorRef`.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

// =============================================================================
// Power Role
// =============================================================================

/// Defines how a factory interacts with the power network.
///
/// # Variants
///
/// - `None`: Factory does not participate in power (unpowered).
/// - `Consumer`: Factory consumes power from the network while running.
///   Registered once when added; rate counts toward network's `total_consumption`.
/// - `Producer`: Factory produces power for the network while running (fuel generator).
///   Reports rate online/offline during cycles; affects `online_fuel_capacity`.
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
    /// The `power` value is registered once when the factory is added to a segment.
    /// It counts toward the network's `total_consumption` for satisfaction calculation.
    Consumer {
        /// Power consumption rate (J/tick).
        power: Power,
    },
    /// Factory produces power for the network while running (fuel generator).
    ///
    /// The `power` value is reported online when a cycle starts and offline when
    /// the factory stalls or goes idle. Only online capacity contributes to satisfaction.
    Producer {
        /// Power production rate (J/tick).
        power: Power,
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

    /// Returns the power rate (J/tick) for consumers or producers, or 0 for unpowered.
    #[inline]
    pub const fn power(&self) -> Power {
        match self {
            PowerRole::None => 0,
            PowerRole::Consumer { power } | PowerRole::Producer { power } => *power,
        }
    }

    /// Creates a consumer power role.
    #[inline]
    pub const fn consumer(power: Power) -> Self {
        PowerRole::Consumer { power }
    }

    /// Creates a producer power role.
    #[inline]
    pub const fn producer(power: Power) -> Self {
        PowerRole::Producer { power }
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
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
#[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
pub enum PoweredEntityId {
    Factory(FactoryRef),
}

// =============================================================================
// Fluid IDs (Segment-Local - use FluidNodeRef/FluidNetworkRef for cross-segment references)
// =============================================================================

/// Volume of fluid measured in millibuckets (mB). 1000 mB = 1 bucket.
/// u32 gives a max of ~4.29 billion mB (~4.29 million buckets).
pub type FluidVolume = u32;

/// Compact fluid volume for per-factory SoA buffers (millibuckets, u16).
///
/// Same unit as [`FluidVolume`] but uses u16 for cache efficiency in
/// per-entity SoA arrays. Max ~65 535 mB (~65.5 buckets per buffer).
/// The wider [`FluidVolume`] (u32) is used for network-level pool
/// operations where individual buffer values can sum beyond u16::MAX.
pub type CompactFluidVolume = u16;

/// Fluid flow rate in millibuckets per tick (mB/tick).
pub type FluidRate = u32;

/// A fluid type identifier (parallel to [`ItemType`] for solid items).
pub type FluidType = u16;

define_simple_id!(FluidNetworkId, u16);
define_simple_id!(FluidNodeId, u16);
define_ref_type!(FluidNodeRef, FluidNodeId);
define_ref_type!(FluidNetworkRef, FluidNetworkId);
define_simple_id!(FluidTankId, u16);

impl FluidTankId {
    /// Creates a new fluid tank ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedFluidTankRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `FluidTankArrays`. See #82.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(PassiveFluidSourceId, u16);

impl PassiveFluidSourceId {
    /// Creates a new passive fluid source ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedPassiveFluidSourceRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `PassiveFluidSourceArrays`. See #82.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(FluidConsumerId, u16);

impl FluidConsumerId {
    /// Creates a new fluid consumer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedFluidConsumerRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `FluidConsumerBufferArrays`. See #90.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(FluidProducerId, u16);

impl FluidProducerId {
    /// Creates a new fluid producer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedFluidProducerRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `FluidProducerBufferArrays`. See #90.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_ref_type!(FluidConsumerRef, FluidConsumerId);
define_ref_type!(FluidProducerRef, FluidProducerId);

/// A factory's fluid requirement for one input or output slot.
///
/// Specifies the fluid type, volume consumed/produced per cycle,
/// and local buffer capacity. Network attachment is a separate operation
/// via `connect_fluid_input` / `connect_fluid_output`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvDeserialize, RkyvSerialize,
)]
pub struct FluidRequirement {
    pub fluid_type: FluidType,
    pub volume_per_cycle: CompactFluidVolume,
    pub buffer_capacity: CompactFluidVolume,
}

/// Reference to an entity that can be attached to a fluid node.
///
/// Used for tracking which entities are connected to fluid network topology.
/// Factory ports reference specific input/output buffer indices.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
#[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
pub enum FluidEntityId {
    /// Factory fluid input port (consumer buffer).
    FactoryInput(FactoryId, u8),
    /// Factory fluid output port (producer buffer).
    FactoryOutput(FactoryId, u8),
    /// Tank providing pool capacity.
    Tank(FluidTankId),
    /// Passive fluid source (pump).
    PassiveSource(PassiveFluidSourceId),
}

/// Identifies a factory's fluid port for direct factory-to-factory connections.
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
#[rkyv(derive(Hash, PartialEq, Eq))]
pub enum FactoryFluidPort {
    /// A fluid input (consumer) port.
    Input(FactoryRef, u8),
    /// A fluid output (producer) port.
    Output(FactoryRef, u8),
}

impl FactoryFluidPort {
    pub fn factory_ref(&self) -> FactoryRef {
        match self {
            Self::Input(f, _) | Self::Output(f, _) => *f,
        }
    }

    pub fn segment(&self) -> SegmentId {
        self.factory_ref().segment
    }
}

// =============================================================================
// Drone Logistics IDs (Mixed - see individual types)
// =============================================================================

define_simple_id!(StationId, u16);

impl StationId {
    /// Creates a new station ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// in `factory-core::world::ref_validation::ValidatedStationRef`,
    /// which compares a claimed generation against the per-slot sidecar
    /// inside `SegmentStationArrays`. See #83.
    #[inline]
    pub const fn new(idx: u16) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_ref_type!(StationRef, StationId);

/// Globally unique request identifier for drone logistics.
///
/// Composite of `segment_index` (which segment generated the request) and
/// `sequence` (monotonic counter within that segment). This makes the
/// uniqueness invariant structural: two segments can never produce the same
/// `RequestId` because their `segment_index` differs.
///
/// `Ord` is derived, which sorts by `segment_index` first, then `sequence`.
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
#[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
pub struct RequestId {
    /// Which segment generated this request.
    pub segment_index: u16,
    /// Monotonic sequence number within the segment.
    pub sequence: u32,
}

impl RequestId {
    /// Creates a new request ID.
    #[inline]
    pub const fn new(segment_index: u16, sequence: u32) -> Self {
        Self {
            segment_index,
            sequence,
        }
    }

    /// Sentinel value representing "no request".
    pub const NONE: Self = Self {
        segment_index: u16::MAX,
        sequence: u32::MAX,
    };

    /// Returns `true` if this is the sentinel "none" value.
    #[inline]
    pub const fn is_none(self) -> bool {
        self.segment_index == u16::MAX && self.sequence == u32::MAX
    }

    /// Converts to `Option`, returning `None` for the sentinel value.
    #[inline]
    pub const fn to_option(self) -> Option<Self> {
        if self.is_none() { None } else { Some(self) }
    }
}

define_simple_id!(DroneNetworkId, u32);

impl DroneNetworkId {
    /// Creates a new drone network ID at the given slot index.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

define_simple_id!(FlightId, u32);
define_simple_id!(StationSlotId, u32);
define_simple_id!(TransportCostConfigId, u32);

impl StationSlotId {
    /// Creates a new station slot ID.
    #[inline]
    pub const fn new(idx: u32) -> Self {
        Self(idx)
    }

    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

// =============================================================================
// Research IDs
// =============================================================================

define_simple_id!(ResearchTypeId, u8);

/// Research points contributed per factory cycle completion.
///
/// When a factory with this config completes a production cycle, the specified
/// amount is accumulated into a segment-local counter. After all segments run,
/// the World merges counters into a persistent accumulator that game code drains.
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
pub struct ResearchContribution {
    pub research_type: ResearchTypeId,
    pub amount: u16,
}

// =============================================================================
// Spatial Types
// =============================================================================

/// Dual-space coordinates: local position + global-space position.
///
/// Local coordinates `(x, y, z)` define a station's position within its global location.
/// Local drones travel between stations at the same global position using local distance.
///
/// Global coordinates `(global_x, global_y, global_z)` define position on the integer global grid.
/// Global drones can travel between any two stations; trip cost uses global distance.
/// Stations at the same global position can be reached by local drones.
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
pub struct Coordinates {
    /// Local position (x) on tile grid.
    pub x: i32,
    /// Local position (y) on tile grid.
    pub y: i32,
    /// Local position (z) on tile grid.
    pub z: i32,
    /// Global-space position (x) on integer grid.
    pub global_x: i32,
    /// Global-space position (y) on integer grid.
    pub global_y: i32,
    /// Global-space position (z) on integer grid.
    pub global_z: i32,
}

impl Coordinates {
    /// Creates 2D local coordinates at the default global position `(0,0,0)`.
    pub fn new(x: i32, y: i32) -> Self {
        Self {
            x,
            y,
            z: 0,
            global_x: 0,
            global_y: 0,
            global_z: 0,
        }
    }

    /// Creates 3D local coordinates at the default global position `(0,0,0)`.
    pub fn new_3d(x: i32, y: i32, z: i32) -> Self {
        Self {
            x,
            y,
            z,
            global_x: 0,
            global_y: 0,
            global_z: 0,
        }
    }

    /// Creates 2D local coordinates at a specific global position.
    pub fn with_global(x: i32, y: i32, global_x: i32, global_y: i32, global_z: i32) -> Self {
        Self {
            x,
            y,
            z: 0,
            global_x,
            global_y,
            global_z,
        }
    }

    /// Creates 3D local coordinates at a specific global position.
    pub fn with_global_3d(
        x: i32,
        y: i32,
        z: i32,
        global_x: i32,
        global_y: i32,
        global_z: i32,
    ) -> Self {
        Self {
            x,
            y,
            z,
            global_x,
            global_y,
            global_z,
        }
    }

    /// Returns true if both coordinates share the same global position.
    ///
    /// Stations at the same global position can use local drones.
    pub fn same_global_position(&self, other: &Coordinates) -> bool {
        self.global_x == other.global_x
            && self.global_y == other.global_y
            && self.global_z == other.global_z
    }

    /// Calculates Euclidean local distance within the same global position.
    ///
    /// Returns `None` if the coordinates have different global positions,
    /// since local distance is only meaningful within the same global location.
    pub fn distance_to(&self, other: &Coordinates) -> Option<f32> {
        if !self.same_global_position(other) {
            return None;
        }
        let dx = (self.x - other.x) as f32;
        let dy = (self.y - other.y) as f32;
        let dz = (self.z - other.z) as f32;
        Some((dx * dx + dy * dy + dz * dz).sqrt())
    }

    /// Calculates Manhattan local distance within the same global position.
    ///
    /// Returns `None` if the coordinates have different global positions.
    pub fn linear_distance_to(&self, other: &Coordinates) -> Option<f32> {
        if !self.same_global_position(other) {
            return None;
        }
        let dx = (self.x - other.x).abs();
        let dy = (self.y - other.y).abs();
        let dz = (self.z - other.z).abs();
        Some((dx + dy + dz) as f32)
    }

    /// Calculates Euclidean distance between global-space positions.
    ///
    /// Always returns a value — global distance is defined between any two points.
    /// Uses `f64` intermediates to avoid precision loss from squaring `i32` values.
    pub fn global_distance_to(&self, other: &Coordinates) -> f32 {
        let dx = (self.global_x - other.global_x) as f64;
        let dy = (self.global_y - other.global_y) as f64;
        let dz = (self.global_z - other.global_z) as f64;
        (dx * dx + dy * dy + dz * dz).sqrt() as f32
    }
}

// =============================================================================
// Transport Mode
// =============================================================================

/// Transport mode for drone trips.
///
/// - **Local**: Same global position only, linear energy cost based on distance.
/// - **Global**: Can cross global positions, fixed energy cost.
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
    /// Local transport: same global position only, linear energy cost.
    #[default]
    Local,
    /// Global transport: any global position, fixed energy cost.
    Global,
}
