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
//!   Examples: `FactoryRef`, `SlotBankRef`.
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
/// reused via `DenseMap::allocate`'s min-first free list (in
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
/// `factory-core::world::ref_validation`) or use a
/// generational SoA container.
pub trait DenseId: Copy {
    fn to_index(self) -> usize;
    fn from_index(idx: usize) -> Self;
}

// =============================================================================
// Segment-local entity capacity (#211)
// =============================================================================

/// Number of **usable** segment-local slots per entity type per segment.
///
/// Segment-local id spaces are `u16` with `u16::MAX` reserved as the `NONE`
/// sentinel across every `define_simple_id!`-generated type (see [`DenseId`]).
/// That leaves indices `0..=65_534` — 65,535 concurrent entities of a given
/// family in one segment — before the next append would mint the sentinel and
/// then wrap. The entity-cap contract (#211) treats reaching this bound as a
/// loud, typed error on every id-minting path rather than silent corruption.
///
/// Out of scope: `u32` id spaces (power/world ids, `SlotId`, drone-ghost
/// sequences) whose exhaustion is not practically reachable.
pub const SEGMENT_LOCAL_ID_CAP: usize = u16::MAX as usize;

/// Segment-local entity families that mint a `u16` id and are therefore subject
/// to the [`SEGMENT_LOCAL_ID_CAP`] contract (#211).
///
/// One variant per `u16`-id'd minting container in `factory-core`. Shared by the
/// core capacity-exceeded error and its wire twin (a single leaf enum avoids a
/// parallel wire type). Names use the post-#212 substrate vocabulary
/// (`SlotBank`/`Slot`), not the drone-consumer *station* vocabulary.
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
pub enum EntityKind {
    /// `FactoryArrays` (`FactoryId`).
    Factory,
    /// `BeltSleepArrays` (`BeltId`).
    Belt,
    /// `RouterArrays` (`RouterId`).
    Router,
    /// `StorageArrays` (`StorageId`).
    Storage,
    /// `ConnectionBufferArrays` (`ConnectionBufferId`).
    ConnectionBuffer,
    /// `SlotBankArrays` (`SlotBankId` — a `u16` bank row; its per-bank `SlotId`s
    /// are `u32` and out of scope).
    SlotBank,
    /// `PowerBufferArrays` (`PowerBufferId`).
    PowerBuffer,
    /// `FluidConsumerBufferArrays` (`FluidConsumerId`).
    FluidConsumerBuffer,
    /// `FluidProducerBufferArrays` (`FluidProducerId`).
    FluidProducerBuffer,
    /// `FluidTankArrays` (`FluidTankId`).
    FluidTank,
    /// `PassiveFluidSourceArrays` (`PassiveFluidSourceId`).
    FluidSource,
    /// `FluidNodeGraph` nodes (`FluidNodeId`).
    FluidNode,
    /// `Segment::fluid_networks` (`FluidNetworkId`).
    FluidNetwork,
}

impl EntityKind {
    /// Every `EntityKind` variant, in declaration order — the single source of
    /// truth for iterating the segment-local u16 families. The attach-time
    /// over-cap scan (`Segment::first_over_cap_container`) and its tests drive
    /// off this instead of a hand-copied literal (#211 review D2). **A new
    /// variant must be added here.** The exhaustive `SegmentEntityCounts::get`
    /// match in `factory-core` is the compile-time backstop that forces the
    /// author to the cap machinery, where this list lives.
    pub const ALL: [EntityKind; 13] = [
        EntityKind::Factory,
        EntityKind::Belt,
        EntityKind::Router,
        EntityKind::Storage,
        EntityKind::ConnectionBuffer,
        EntityKind::SlotBank,
        EntityKind::PowerBuffer,
        EntityKind::FluidConsumerBuffer,
        EntityKind::FluidProducerBuffer,
        EntityKind::FluidTank,
        EntityKind::FluidSource,
        EntityKind::FluidNode,
        EntityKind::FluidNetwork,
    ];
}

// =============================================================================
// ID Type Macros
// =============================================================================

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
    ($(#[$meta:meta])* $name:ident, $inner:ty) => {
        $(#[$meta])*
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
/// define_ref_type!(SlotBankRef, SlotBankId);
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

/// Defines a generation-counter newtype — a `#[repr(transparent)]`
/// wrapper over `u16` for an ABA-defense generation sidecar.
///
/// Most sidecars are the `generations` column of a `TombstonedArrays` SoA
/// container, but the pattern also serves the `BTreeMap`-graph parallel `Vec`
/// sidecar `FluidNodeGeneration`. Distinct per container so the type
/// system blocks cross-wiring one sidecar's generation into another, at
/// **0 runtime cost** (byte-identical archive; lowered back to `u16` at wire
/// ingress via the generated `From<Self> for u16`, which
/// `check_tombstoned_generation` / `check_generation_parts` call through their
/// `Into<u16>` bound).
///
/// Unlike [`define_simple_id!`] a generation is a wrapping counter — no `NONE`
/// sentinel, no `DenseId` — and its inner field is **private**: the
/// storage column is the only in-sim producer of a non-trivial stamp.
/// Constructed via `ZERO` (fresh slot) or `bumped` (slot reuse). Copies
/// `define_simple_id!`'s exact derive + rkyv attribute so the archived layout
/// matches a plain `u16`.
macro_rules! define_generation {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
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
        #[repr(transparent)]
        pub struct $name(u16);

        impl $name {
            /// The initial generation for a freshly-allocated (never-reused) slot.
            pub const ZERO: Self = $name(0);

            /// The raw counter value — for the `u16` wire ref and the
            /// `Into<u16>` bridge in `check_tombstoned_generation`.
            #[inline]
            pub const fn raw(self) -> u16 {
                self.0
            }

            /// Rehydrate a typed generation from its raw `u16` wire value — the
            /// inverse of [`raw`](Self::raw). The **only** legitimate callers are
            /// the wire-ingress resolver (which reconstructs typed refs from the
            /// `u16` generations carried in `SegmentIdMappings`) and tests; the
            /// storage column remains the sole in-sim producer of a non-trivial
            /// stamp. Not a general-purpose constructor.
            #[inline]
            pub const fn from_raw(raw: u16) -> Self {
                $name(raw)
            }

            /// The next generation on slot **reuse** (wrapping). Wraparound is
            /// unreachable within the liveness window — see the
            /// drift-threshold precondition at `LIVENESS_TIMEOUT_TICKS`.
            #[inline]
            pub const fn bumped(self) -> Self {
                $name(self.0.wrapping_add(1))
            }
        }

        impl From<$name> for u16 {
            #[inline]
            fn from(g: $name) -> u16 {
                g.0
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

/// Serial-number comparison for wrapping [`Ticks`]: `a` is strictly
/// after `b`, valid while the true distance between them is below
/// `2^31` ticks (~2 years @ 32 TPS — every scheduling/deadline horizon
/// in the sim is orders of magnitude smaller; horizon ingress points
/// enforce the bound). Compose deadlines with `wrapping_add`, never
/// raw `+`, and compare with this — direct `>` misorders across
/// rollover.
///
/// Scope: these helpers serve *deadline* composition and comparison.
/// The tick-keyed apply queues drain by exact-key `remove`
/// (wrap-agnostic) and their stale-key debug-asserts use this serial
/// ordering; queue *iteration* order remains the natural `BTreeMap`
/// order.
#[inline]
pub fn tick_is_after(a: Ticks, b: Ticks) -> bool {
    let d = a.wrapping_sub(b);
    d > 0 && d < (1 << 31)
}

/// The later of two wrapping [`Ticks`] under the [`tick_is_after`]
/// serial ordering. Used when extending a deadline: an extension must
/// never shorten.
#[inline]
pub fn tick_later(a: Ticks, b: Ticks) -> Ticks {
    if tick_is_after(a, b) { a } else { b }
}

/// Belt movement speed in distance units per tick.
///
/// Constrained to `1..=ITEM_SIZE` (128), so u8 is sufficient.
pub type BeltSpeed = u8;

/// Belt distance in universe units.
///
/// Max belt = 65535 distance units = ~511 items (at ITEM_SIZE=128).
pub type BeltDistance = u16;

/// The size of a single item in universe units.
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
// Universe and Segment IDs
// =============================================================================

/// Unique identifier for a segment within the universe.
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
    /// at wire ingress: `Universe::validate_belt_ref` (factory-core)
    /// compares a claimed generation against the per-slot sidecar inside
    /// `BeltSleepArrays`.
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
    /// at wire ingress: `Universe::validate_router_ref` (factory-core)
    /// compares a claimed generation against the per-slot sidecar
    /// inside `RouterArrays`.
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
    /// at wire ingress: `Universe::validate_storage_ref` (factory-core)
    /// compares a claimed generation against the per-slot sidecar
    /// inside `StorageArrays`.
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
    /// at wire ingress: `Universe::validate_connection_buffer_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `ConnectionBufferArrays`.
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
    /// at wire ingress: `Universe::validate_factory_ref` (factory-core)
    /// compares a claimed generation against the per-slot sidecar
    /// inside `FactoryArrays`.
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

define_simple_id!(PowerBufferId, u16);

impl PowerBufferId {
    /// Creates a new power buffer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// at wire ingress: `Universe::validate_power_buffer_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `PowerBufferArrays`.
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
define_ref_type!(PowerBufferRef, PowerBufferId);

// =============================================================================
// Node IDs (for segment topology)
// =============================================================================

/// Generic segment-local logistics-port identity: a `(bank, slot)`
/// endpoint that participates in belt topology.
///
/// Segment-local — slot-bank slots only participate in belt
/// topology within their containing segment. Pair with a `SegmentId`
/// (see `factory-core`'s `CorePort`) for cross-segment references,
/// mirroring the `*Id` vs `*Ref` convention; cross-segment slot-bank
/// coordination uses [`SlotBankRef`] directly in drone messages.
///
/// Field order (`bank` before `slot`) is load-bearing: the derived
/// `Hash`/`Eq` and the rkyv archived layout follow declaration order,
/// so reordering is a wire-format change.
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
pub struct PortId {
    pub bank: SlotBankId,
    pub slot: SlotId,
}

/// Identifies a node in a segment's topology graph.
/// Nodes are factories, storages, routers, or logistics ports (slot-bank
/// slots) that connect via belts.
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
    /// A logistics port (station slot) — a segment-local belt-topology
    /// endpoint. See [`PortId`].
    Port(PortId),
    /// Router for item distribution between belts.
    Router(RouterId),
}

// =============================================================================
// Config IDs (Globally Unique - shared across segments)
// =============================================================================

define_simple_id!(SlotLimitConfigId, u32);

// =============================================================================
// Generation newtypes (ABA-defense sidecar values)
// =============================================================================
//
// One `#[repr(transparent)]` newtype per `TombstonedArrays` generation sidecar,
// via `define_generation!`, so the type system blocks cross-wiring one
// container's generation into another (0 runtime cost; lowered to `u16` at wire
// ingress). `SlotBankGeneration` additionally rides the deferred `CoreEffect` /
// `SchedulerEventKind` carriers; every other generation is wire-ingress-only.

define_generation!(
    /// ABA-defense generation for `SlotBankArrays` (`SlotBankId`).
    ///
    /// The one generation that also rides a *deferred* carrier: it is stamped
    /// onto `CoreEffect` / `SchedulerEventKind` when a drone effect is enqueued
    /// and re-checked against the column at apply time (`slot_bank_aba_ok`), on
    /// top of the shared wire-ingress `validate_slot_bank_ref` path. The archived
    /// layout matches a plain `u16` (rkyv emits a single-field `#[repr(C)]`
    /// wrapper over `ArchivedU16`), so it is byte-identical on the wire to a
    /// bare `u16`.
    SlotBankGeneration
);

define_generation!(
    /// ABA-defense generation for `PowerBufferArrays` (`PowerBufferId`) —
    /// the segment-local consumer-agnostic power buffer (GH #191).
    ///
    /// Rides the wire on `SegmentOp::{RemovePowerBuffer, AttachPowerBuffer,
    /// DetachPowerBuffer, DrainPowerBuffer}` as a raw `u16` claimed
    /// generation, checked at wire ingress and (for the best-effort drain)
    /// re-gated at apply.
    PowerBufferGeneration
);

define_generation!(
    /// ABA-defense generation for `FactoryArrays` (`FactoryId`).
    FactoryGeneration
);

define_generation!(
    /// ABA-defense generation for `BeltSleepArrays` (`BeltId`).
    BeltGeneration
);

define_generation!(
    /// ABA-defense generation for `RouterArrays` (`RouterId`).
    RouterGeneration
);

define_generation!(
    /// ABA-defense generation for `StorageArrays` (`StorageId`).
    StorageGeneration
);

define_generation!(
    /// ABA-defense generation for `ConnectionBufferArrays` (`ConnectionBufferId`).
    ConnectionBufferGeneration
);

define_generation!(
    /// ABA-defense generation for `FluidTankArrays` (`FluidTankId`).
    FluidTankGeneration
);

define_generation!(
    /// ABA-defense generation for `PassiveFluidSourceArrays` (`PassiveFluidSourceId`).
    PassiveFluidSourceGeneration
);

define_generation!(
    /// ABA-defense generation for `FluidConsumerBufferArrays` (`FluidConsumerId`).
    FluidConsumerGeneration
);

define_generation!(
    /// ABA-defense generation for `FluidProducerBufferArrays` (`FluidProducerId`).
    FluidProducerGeneration
);

define_generation!(
    /// ABA-defense generation for `EnergyBufferArrays` (`EnergyBufferId`).
    EnergyBufferGeneration
);

define_generation!(
    /// ABA-defense generation for `PassiveConsumerArrays` (`PassiveConsumerId`).
    PassiveConsumerGeneration
);

define_generation!(
    /// ABA-defense generation for `PassiveGeneratorArrays` (`PassiveGeneratorId`).
    PassiveGeneratorGeneration
);

define_generation!(
    /// ABA-defense generation for `CyclicGeneratorArrays` (`CyclicGeneratorId`).
    CyclicGeneratorGeneration
);

define_generation!(
    /// ABA-defense generation for `FluidNodeGraph`'s node-ID slots (`FluidNodeId`).
    ///
    /// Unlike the other generation newtypes this rides a `BTreeMap`-backed node
    /// graph, not a `TombstonedArrays` SoA column: the sidecar is a
    /// parallel `Vec<FluidNodeGeneration>` indexed by `FluidNodeId`, sized to
    /// the graph's high-water mark and bounded by peak concurrent node count via
    /// lowest-first free-list reuse. Bumped on slot reuse; checked at wire
    /// ingress by `Universe::validate_fluid_node_ref`.
    FluidNodeGeneration
);

// =============================================================================
// World ID (Universe-scoped)
// =============================================================================

define_simple_id!(
    /// Identifier for a world within a `Universe`.
    ///
    /// # ABA reuse hazard
    ///
    /// Worlds **may be removed** via `UniverseOp::RemoveWorld`.
    /// Removal goes through `Universe::remove_world_cache`, which calls
    /// `DenseMap::remove` on the universe's `worlds` map. The `DenseMap`
    /// recycles freed slot indices on the next `allocate_with`, so a
    /// `WorldId(N)` may resolve to a freshly-added world after a
    /// remove-then-add cycle.
    ///
    /// `WorldId` is a monotonically assigned counter **with no generation
    /// sidecar** today. Stale wire references to a reused id therefore
    /// silently resolve to the new world, without runtime detection.
    /// This is **currently unexposed** because no wire op cites a
    /// `WorldId` via a *cross-batch* ref. Three wire families consume a
    /// `WorldId` — `UniverseOp::RemoveWorld` and
    /// `UniverseOp::AddWorldSegment` (#144, both server-origin) and the
    /// client-origin power-topology world-mutation family
    /// (`WorldMutationRequest` / `WorldOp`, via
    /// `ServerInput::ClientPowerTopology`) — and **all are leaf consumers
    /// at apply time**: each resolves the id against the *live* worlds map
    /// in its own apply arm (a missing world no-op-fails; a reused slot
    /// resolves to whatever world currently holds it), and every ref
    /// inside the op is re-validated against that world. So a
    /// `RemoveWorld`→`AddWorld` slot-reuse inside a scheduled op's window
    /// yields a deterministic per-op validation failure on *every* peer —
    /// never a silent cross-world write, never a lockstep divergence —
    /// including for the client-origin family. There is no
    /// ABA-confusable observer.
    ///
    /// What *would* expose the hazard is a **cross-batch citation**: an op
    /// carrying a `WorldId` resolved in an earlier batch (naming a
    /// still-pending mint) and applying it without re-checking the live
    /// map. None exists today — such an op needs `UniverseIdMappings`
    /// regardless.
    ///
    /// If such an op lands, add a `world_generations: Vec<u16>` sidecar
    /// on `Universe` plus a `ValidatedWorldRef` ingress type first,
    /// following the pattern documented for segment-local IDs
    /// (`docs/claude/id-generation.md`) and the
    /// `drone_network_generations` precedent on `Universe`. Tracked
    /// under the #137 umbrella; see
    /// `docs/claude/server-roadmap.md` §9.
    WorldId,
    u16
);

impl WorldId {
    /// Returns the slot index as `usize` for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.0 as usize
    }
}

// =============================================================================
// Power IDs (World-Local - use PowerNodeRef/PowerNetworkRef for cross-world references)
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

/// Universe-scoped reference to a power node. The `world` field disambiguates
/// the world-local `PowerNodeId` (which is allocated per-`World`).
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
pub struct PowerNodeRef {
    pub world: WorldId,
    pub local: PowerNodeId,
}

impl PowerNodeRef {
    #[inline]
    pub const fn new(world: WorldId, local: PowerNodeId) -> Self {
        Self { world, local }
    }
}

/// Universe-scoped reference to a power network. The `world` field
/// disambiguates the world-local `PowerNetworkId` (which is allocated per-`World`).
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
pub struct PowerNetworkRef {
    pub world: WorldId,
    pub local: PowerNetworkId,
}

impl PowerNetworkRef {
    #[inline]
    pub const fn new(world: WorldId, local: PowerNetworkId) -> Self {
        Self { world, local }
    }
}

define_simple_id!(EnergyBufferId, u32);
define_simple_id!(PassiveConsumerId, u32);
define_simple_id!(PassiveGeneratorId, u32);
define_simple_id!(CyclicGeneratorId, u32);

impl EnergyBufferId {
    /// Creates a new energy buffer ID at the given slot index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// at wire ingress: `Universe::validate_energy_buffer_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `EnergyBufferArrays`.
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
    /// `Universe::validate_passive_consumer_ref` (factory-core).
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
    /// `Universe::validate_passive_generator_ref` (factory-core).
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
    /// `Universe::validate_cyclic_generator_ref` (factory-core).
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
    /// at wire ingress: `Universe::validate_fluid_tank_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `FluidTankArrays`.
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
    /// at wire ingress: `Universe::validate_passive_fluid_source_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `PassiveFluidSourceArrays`.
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
    /// at wire ingress: `Universe::validate_fluid_consumer_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `FluidConsumerBufferArrays`.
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
    /// at wire ingress: `Universe::validate_fluid_producer_ref`
    /// (factory-core) compares a claimed generation against the per-slot
    /// sidecar inside `FluidProducerBufferArrays`.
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

define_simple_id!(SlotBankId, u16);

impl SlotBankId {
    /// Creates a new slot-bank ID at the given arena index.
    ///
    /// Narrow id — no generation field. Wire-level ABA protection lives
    /// at wire ingress: `Universe::validate_slot_bank_ref` (factory-core)
    /// compares a claimed generation against the per-slot sidecar
    /// inside `SlotBankArrays`.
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

define_ref_type!(SlotBankRef, SlotBankId);

/// Globally unique request identifier for drone logistics.
///
/// Composite of `segment_index` (which segment generated the request),
/// `segment_generation` (the issuing segment's generation at the time of
/// issue), and `sequence` (monotonic counter within that segment). Including
/// `segment_generation` makes uniqueness robust across segment removal and
/// reuse: an in-flight request targeting a tombstoned segment cannot be
/// confused with a later request from a freshly-allocated segment that
/// happens to reuse the same `segment_index`.
///
/// `Ord` is derived, which sorts by `segment_index`, then `segment_generation`,
/// then `sequence`.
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
    /// Segment generation at the time of issue. Part of request identity so
    /// that in-flight messages targeting a tombstoned segment cannot
    /// collide with a later allocation that reuses the same
    /// `segment_index`.
    pub segment_generation: u16,
    /// Monotonic sequence number within the segment.
    pub sequence: u32,
}

impl RequestId {
    /// Creates a new request ID.
    #[inline]
    pub const fn new(segment_index: u16, segment_generation: u16, sequence: u32) -> Self {
        Self {
            segment_index,
            segment_generation,
            sequence,
        }
    }

    /// Creates a new request ID rooted at the given segment.
    #[inline]
    pub const fn from_segment(segment: SegmentId, sequence: u32) -> Self {
        Self {
            segment_index: segment.index,
            segment_generation: segment.generation,
            sequence,
        }
    }

    /// Returns the [`SegmentId`] that originated this request.
    ///
    /// The encoded `(segment_index, segment_generation)` pair lets the
    /// recipient look up the demander segment for, e.g., wire-ingest
    /// pending-request revalidation (`docs/claude/drone-subsystem.md`
    /// §6) without an additional field on the message.
    #[inline]
    pub const fn originating_segment(self) -> SegmentId {
        SegmentId {
            index: self.segment_index,
            generation: self.segment_generation,
        }
    }

    /// Sentinel value representing "no request".
    pub const NONE: Self = Self {
        segment_index: u16::MAX,
        segment_generation: u16::MAX,
        sequence: u32::MAX,
    };

    /// Returns `true` if this is the sentinel "none" value.
    #[inline]
    pub const fn is_none(self) -> bool {
        self.segment_index == u16::MAX
            && self.segment_generation == u16::MAX
            && self.sequence == u32::MAX
    }

    /// Converts to `Option`, returning `None` for the sentinel value.
    #[inline]
    pub const fn to_option(self) -> Option<Self> {
        if self.is_none() { None } else { Some(self) }
    }
}

/// Client-scoped request identifier for connection-level RPCs.
///
/// Distinct from [`RequestId`] (which is segment-scoped and lives inside the
/// drone-flight / mutation request flow). `ClientRequestId` identifies a
/// request whose scope is the *client connection itself* — e.g. world
/// subscribe / unsubscribe — where the segment-scoped tuple
/// `(segment_index, segment_generation, sequence)` doesn't apply because the
/// request crosses worlds (or refers to none yet).
///
/// Allocated by the client via a per-connection monotonic counter; the server
/// echoes it in the matching reply. Stable wire shape across all
/// connection-level RPC families.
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
pub struct ClientRequestId(pub u64);

impl ClientRequestId {
    /// Sentinel for server-originated messages that carry a
    /// [`ClientRequestId`] field structurally but have no client
    /// request to echo back. Used by `UnsubscribeReason::WorldRemoved`
    /// `WorldUnsubscribed` emissions (defined in `factory-protocol`),
    /// which are server-driven (`UniverseOp::RemoveWorld`) and not
    /// paired with a client submission.
    pub const NONE: Self = Self(u64::MAX);

    #[inline]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
}

impl From<u64> for ClientRequestId {
    #[inline]
    fn from(value: u64) -> Self {
        Self(value)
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
define_simple_id!(SlotId, u32);
define_simple_id!(TransportCostConfigId, u32);

impl SlotId {
    /// Creates a new slot ID.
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
/// the Universe merges counters into a persistent accumulator that game code drains.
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
    // `Ord` so `(SegmentId, SlotBankId, TransportMode)` can key the
    // deterministic BTreeMaps in factory-drone's enqueue
    // availability gate.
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
pub enum TransportMode {
    /// Local transport: same global position only, linear energy cost.
    #[default]
    Local,
    /// Global transport: any global position, fixed energy cost.
    Global,
}

// =============================================================================
// Scheduled-mutation handle (shared across wire + core + server crates)
// =============================================================================

/// Names a scheduled-but-not-yet-applied mutation. Lives in
/// `factory-types` so `factory-core` can reference the type from
/// `FactoryIdRef::PendingInScheduled { handle, op_index }` and the
/// siblings.
///
/// # Allocation
///
/// The server is the sole allocator. Every handle is composed as
/// `(SERVER_ORIGIN_PREFIX, monotonic_u32_seq)` via
/// `factory_server::ServerSubsystem::allocate_handle`. Client-allocated
/// handles do not exist on the wire — clients learn the handle from
/// the server's `SegmentMutationScheduled` broadcast.
///
/// # Layout
///
/// The u64 is split into a 32-bit `prefix` (top bits) and 32-bit `seq`
/// (bottom bits). The prefix/seq split is preserved for wire-format
/// stability; today every valid handle has `prefix == 0`.
#[derive(
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
)]
pub struct ScheduledMutationHandle(pub u64);

/// Handle prefix the server uses when allocating
/// [`ScheduledMutationHandle`]s. Reserved for forward compatibility
/// with a future allocator namespace; today every handle uses this
/// prefix because the server is the sole allocator (clients learn
/// handles from `SegmentMutationScheduled` broadcasts, not by composing them).
pub const SERVER_ORIGIN_PREFIX: u32 = 0;

impl ScheduledMutationHandle {
    /// Composes a handle from an allocator prefix + local sequence value.
    pub const fn new(prefix: u32, seq: u32) -> Self {
        Self(((prefix as u64) << 32) | (seq as u64))
    }

    /// Returns the 32-bit allocator prefix (top bits).
    pub const fn prefix(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// Returns the 32-bit sequence value (bottom bits).
    pub const fn seq(self) -> u32 {
        self.0 as u32
    }

    /// True iff this handle's `prefix` equals [`SERVER_ORIGIN_PREFIX`].
    /// With the server as the sole allocator this is true for every
    /// handle the server emits; the predicate is preserved for wire-
    /// format compatibility with hypothetical future per-client
    /// allocators.
    pub const fn is_server_allocated(self) -> bool {
        self.prefix() == SERVER_ORIGIN_PREFIX
    }
}

/// Canonical total order for same-`apply_at_tick` scheduled mutations.
///
/// Every scheduled-mutation wire type carries a server-allocated
/// [`ScheduledMutationHandle`] (monotonic, rides the wire). Draining a tick's
/// bucket in `scheduled_handle()` order makes the apply order a pure function
/// of replicated state — independent of accept / wire-arrival order, which can
/// differ across unordered transports. Both the server's `apply_pending_*`
/// drains and the client's `drain_due_scheduled` sort each tick's bucket by
/// this key, so the per-tick apply order is identical on every peer and the
/// lockstep contract holds. Implemented by each family's wire-scheduled type so
/// the canonical key is defined once rather than chosen per drain site.
pub trait ScheduledMutation {
    /// The server-allocated handle that fixes this mutation's deterministic
    /// position within its `apply_at_tick` bucket.
    fn scheduled_handle(&self) -> ScheduledMutationHandle;
}

/// Network client identifier. Composed by `factory_server` when a client
/// connects; included in [`ScheduledMutationOrigin::Client`] so every
/// client on the broadcast receiver side can see which client originated
/// a given mutation.
///
/// Corresponds 1:1 with factory-server's `ClientHandle(u64)` (a server-
/// internal type) but is a distinct wire type so the protocol crate does
/// not depend on factory-server. Conversions live at the server boundary.
///
/// Lives in `factory-types` (the leaf primitives crate) so both
/// `factory-protocol` and `factory-drone-protocol` can name it without
/// either depending on the other.
#[derive(
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
)]
pub struct ClientId(pub u64);

/// Origin of a scheduled mutation, carried on every broadcast so
/// non-originators can distinguish player-driven mutations from server-
/// driven ones (relevant for animation cues, UI presentation, logging).
///
/// Lives in `factory-types` (the leaf primitives crate) for the same
/// reason as [`ClientId`]: both protocol crates name it without depending
/// on each other.
#[derive(
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
    Serialize,
    Deserialize,
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
)]
pub enum ScheduledMutationOrigin {
    /// Player-originated via a networked client.
    Client(ClientId),
    /// Server-originated via
    /// `ServerSubsystem::schedule_server_mutation` /
    /// `schedule_server_power_topology` (upper-layer game rules, NPC
    /// actions, timed events, construction-drone dispatch).
    Server,
}

#[cfg(test)]
mod tick_serial_tests {
    use super::{Ticks, tick_is_after, tick_later};

    #[test]
    fn is_after_basic_and_equality() {
        assert!(tick_is_after(10, 5));
        assert!(!tick_is_after(5, 10));
        assert!(!tick_is_after(7, 7), "equal ticks are not after");
    }

    #[test]
    fn is_after_across_rollover() {
        let near_max: Ticks = Ticks::MAX - 10;
        let wrapped = near_max.wrapping_add(256);
        assert!(
            tick_is_after(wrapped, near_max),
            "post-wrap is after pre-wrap"
        );
        assert!(!tick_is_after(near_max, wrapped));
    }

    #[test]
    fn is_after_half_range_boundary() {
        // Strictly inside the half-range: after. At/over: not.
        assert!(tick_is_after((1 << 31) - 1, 0));
        assert!(
            !tick_is_after(1 << 31, 0),
            "half-range distance is unordered"
        );
    }

    #[test]
    fn later_selects_under_serial_order_including_wrap() {
        assert_eq!(tick_later(10, 5), 10);
        assert_eq!(tick_later(5, 10), 10);
        assert_eq!(tick_later(7, 7), 7);
        let near_max: Ticks = Ticks::MAX - 10;
        let wrapped = near_max.wrapping_add(300);
        assert_eq!(tick_later(near_max, wrapped), wrapped);
        assert_eq!(tick_later(wrapped, near_max), wrapped);
    }

    #[test]
    fn deadline_composition_wraps() {
        let base: Ticks = Ticks::MAX - 50;
        let deadline = base.wrapping_add(256);
        // The composed deadline is after the base even across rollover.
        assert!(tick_is_after(deadline, base));
    }
}
