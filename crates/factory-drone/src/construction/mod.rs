//! Construction-request (ghost) subsystem — types + storage (GH #189).
//!
//! The canonical multiplayer build loop — place-and-drag default ghosts →
//! configure one → copy-paste that config onto the rest → construction
//! drones build them out over time — is **server-authoritative** state
//! that layers on top of the closed core: the core never holds a ghost,
//! only the final born-configured `SegmentOp::Add*` at drone arrival
//! (`docs/claude/multiplayer.md`'s deliberate rejection of
//! scheduled-but-not-functional core entities). This module is the home
//! of that subsystem inside `factory-drone`, owned by `SpatialSim`.
//!
//! **Storage is currently read-only.** This establishes the storage
//! types and folds the (empty) state into the spatial snapshot / resync
//! / hash plumbing. Allocation, dispatch, the born-configured-`Add`
//! bridge, replication, and cancellation are tracked in GH #189; nothing
//! here mutates the arrays yet.
//!
//! Two storage tiers, mirroring the rest of the spatial subsystem:
//!
//! * **Per-segment** — [`GhostArrays`], a SoA on
//!   [`SegmentSpatialState`](crate::segment_spatial_state::SegmentSpatialState)
//!   holding each ghost's renderable row. Rides the existing
//!   `segment_spatial` snapshot / resync / per-world-checksum plumbing.
//! * **Cross-segment** — [`ConstructionSubsystem`], owned by `SpatialSim`,
//!   holding the per-world build queue and construction-drone pool.
//!   Bucketed by owning world so the per-world checksum + resync bundle
//!   cover all construction state.
//!
//! The module is self-contained with a narrow seam to `SpatialSim` so a
//! future promotion to a standalone `composition::Addon` stays
//! mechanical (that addon-framework promotion is tracked in GH #188).

use std::collections::BTreeMap;

use factory_spatial::GlobalPosition;
use factory_types::{FlightId, SegmentId, WorldId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Globally-unique construction-ghost identifier.
///
/// Embeds its originating segment (`segment_index` + `segment_generation`)
/// so a world-scoped request can self-locate the owning segment + its
/// per-segment [`GhostArrays`] slot with no cross-segment ambiguity, and
/// the `segment_generation` carries ABA defense across segment
/// removal/reuse — the same composite-identity rationale as
/// [`RequestId`](factory_types::RequestId), which this mirrors.
///
/// Home: `factory-drone` (the closed core never references it).
/// `Ord` is derived: sorts by `segment_index`, then `segment_generation`,
/// then `sequence` — the canonical build-queue iteration order.
///
/// The precise allocation semantics of `sequence` (and the per-slot
/// generation that backs the eventual `GhostIdRef::External` ABA check,
/// stored in the [`GhostArrays`] per-slot generation column) are settled
/// when ghost storage gains mutation behavior (GH #189).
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
    Archive,
    RkyvDeserialize,
    RkyvSerialize,
)]
#[rkyv(derive(Hash, PartialEq, Eq, PartialOrd, Ord))]
pub struct GhostId {
    /// Which segment originated (and stores) this ghost.
    pub segment_index: u16,
    /// Originating segment's generation at allocation — part of identity
    /// so a ghost rooted at a tombstoned segment cannot be confused with
    /// a later allocation reusing the same `segment_index`.
    pub segment_generation: u16,
    /// Per-segment sequence locating the ghost's `GhostArrays` slot.
    pub sequence: u32,
}

impl GhostId {
    /// Creates a new ghost ID.
    #[inline]
    pub const fn new(segment_index: u16, segment_generation: u16, sequence: u32) -> Self {
        Self {
            segment_index,
            segment_generation,
            sequence,
        }
    }

    /// Creates a ghost ID rooted at the given segment.
    #[inline]
    pub const fn from_segment(segment: SegmentId, sequence: u32) -> Self {
        Self {
            segment_index: segment.index,
            segment_generation: segment.generation,
            sequence,
        }
    }

    /// Returns the [`SegmentId`] that originated (and stores) this ghost.
    #[inline]
    pub const fn originating_segment(self) -> SegmentId {
        SegmentId {
            index: self.segment_index,
            generation: self.segment_generation,
        }
    }

    /// Sentinel value representing "no ghost".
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

/// Lifecycle state of a construction ghost.
///
/// * `Intent` — queued, no construction drone assigned yet.
/// * `Construction` — a construction drone is en route to build it,
///   carrying the in-flight [`FlightId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum GhostState {
    /// Queued, awaiting a free construction drone.
    #[default]
    Intent,
    /// A construction drone is in flight to build this ghost.
    Construction { flight: FlightId },
}

/// SoA (Structure-of-Arrays) storage for a segment's construction ghosts.
///
/// Mirrors the spatial subsystem's SoA-with-sentinels + free-list +
/// per-slot-generation pattern
/// ([`FlightArrays`](crate::flight::FlightArrays) /
/// [`SegmentStationSpatialIndex`](crate::segment_station_spatial_index::SegmentStationSpatialIndex)).
/// Lives on [`SegmentSpatialState`](crate::segment_spatial_state::SegmentSpatialState),
/// so it rides the existing per-segment `segment_spatial` snapshot /
/// resync / per-world-checksum plumbing automatically.
///
/// **Currently read-only.** The columns and free-list exist so the
/// type, its rkyv archive shape, and the snapshot fold are established;
/// no allocation/teardown methods exist yet (mutation behavior tracked
/// in GH #189). The born-configured payload column
/// (`spec: ConstructionSpec`) is deferred with that behavior — for now
/// the SoA stores only columns whose types are `PartialEq` (keeping
/// `SegmentSpatialState`'s round-trip equality complete) plus what a
/// renderable ghost row needs.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct GhostArrays {
    /// Lifecycle state. Parallel-indexed by the ghost's slot.
    states: Vec<GhostState>,
    /// Build destination (the construction drone's target coords).
    coords: Vec<GlobalPosition>,
    /// Target segment where the born-configured `Add` will commit.
    target_segments: Vec<SegmentId>,
    /// Per-slot generation, bumped on slot reuse — the ABA stamp the
    /// eventual `GhostIdRef::External` validates against.
    generations: Vec<u16>,
    /// Slot liveness sentinel (a tombstoned slot reads `false`).
    is_active: Vec<bool>,
    /// Reusable ghost slot indices (free-list).
    free_slots: Vec<u32>,
}

impl GhostArrays {
    /// Creates empty ghost storage.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of ghost slots (live + tombstoned).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.is_active.len()
    }

    /// Number of live (active) ghosts.
    #[inline]
    pub fn active_count(&self) -> usize {
        self.is_active.iter().filter(|&&a| a).count()
    }

    /// True when no ghost slots are allocated.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_active.is_empty()
    }
}

/// A world's construction-drone pool (the separate, capacity-limited
/// construction fleet — *not* the logistics drone reservoir).
///
/// The pool's exact shape (per-world counter vs spatial station-index
/// column vs a spatial-tier config op) is settled when capacity-limited
/// dispatch lands (GH #189); for now it carries a minimal counter so the
/// type, archive shape, and snapshot/hash fold are established. Held as
/// **spatial-tier** state (never core `StationSpec`) so
/// `factory_protocol::PROTOCOL_VERSION` is untouched.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionDronePool {
    /// Construction drones idle and available to dispatch.
    pub available: u16,
    /// Construction drones currently in flight to a ghost.
    pub in_flight: u16,
}

/// Cross-segment construction state owned by `SpatialSim`.
///
/// Holds the parts that are not per-segment: the build queue (Intent
/// ghosts awaiting a drone) and the construction-drone pool, both
/// **bucketed by owning world** so they fold into that world's
/// `world_state_hash` and ride the per-world resync bundle. Per-ghost
/// rows live per-segment in [`GhostArrays`]; the authoritative
/// construction flights reuse the existing `FlightArrays` (a
/// `FlightPurpose::Build` discriminant lands with dispatch behavior).
///
/// No enqueue/dispatch behavior yet — both maps stay empty until ghost
/// mutation lands (GH #189). The server-only bridge linkage
/// (`add_handle → ghost`) lives in `factory-server`, is transient, and
/// is never hashed (clients don't have it); it is not part of this
/// struct.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionSubsystem {
    /// Per-world build queue: Intent ghosts awaiting a construction
    /// drone, in canonical ascending [`GhostId`] order within each world.
    build_queue: BTreeMap<WorldId, Vec<GhostId>>,
    /// Per-world construction-drone pool / capacity.
    drone_pools: BTreeMap<WorldId, ConstructionDronePool>,
}

impl ConstructionSubsystem {
    /// Creates an empty construction subsystem.
    pub fn new() -> Self {
        Self::default()
    }

    /// True when no construction state is tracked in any world.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.build_queue.is_empty() && self.drone_pools.is_empty()
    }

    /// A world's build queue (Intent ghosts awaiting a drone), in
    /// canonical ascending [`GhostId`] order. Empty for a world with no
    /// pending ghosts. Used by the per-world checksum + resync bundle
    /// bucketing.
    pub fn world_build_queue(&self, world: WorldId) -> &[GhostId] {
        self.build_queue
            .get(&world)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// A world's construction-drone pool, or `None` when the world has
    /// no pool yet. Used by the per-world checksum + resync bundle
    /// bucketing.
    pub fn world_drone_pool(&self, world: WorldId) -> Option<ConstructionDronePool> {
        self.drone_pools.get(&world).copied()
    }

    /// Installs a world's resync-bundle construction subset (per-world
    /// REPLACE), dropping the prior entries for that world first. Empty
    /// inputs leave the world absent from both maps. Called by
    /// `SpatialSim::apply_spatial_world_bundle`.
    pub fn install_world_bundle(
        &mut self,
        world: WorldId,
        queue: Vec<GhostId>,
        pool: Option<ConstructionDronePool>,
    ) {
        if queue.is_empty() {
            self.build_queue.remove(&world);
        } else {
            self.build_queue.insert(world, queue);
        }
        match pool {
            Some(pool) => {
                self.drone_pools.insert(world, pool);
            }
            None => {
                self.drone_pools.remove(&world);
            }
        }
    }
}
