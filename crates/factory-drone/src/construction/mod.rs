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

use factory_core::world::ConstructionSpec;
use factory_spatial::GlobalPosition;
use factory_types::{FlightId, ScheduledMutationHandle, SegmentId, Ticks, WorldId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Fixed build duration for the G1 timer model (ticks from placement to
/// build-completion). G4 replaces this fixed timer with a capacity-limited
/// construction-drone flight whose travel time sets the completion tick.
pub const CONSTRUCTION_BUILD_TICKS: Ticks = 10;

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
/// resync / per-world-checksum plumbing automatically — replicated,
/// hashed, and saved as canonical state.
///
/// **Deterministic allocation contract:** [`Self::push`] / [`Self::remove`]
/// are pure functions of the prior array state, so a server and its client
/// mirrors that apply the identical sequence of placements/removals (the
/// server decides; the mirror replays [`ConstructionEvent`]s) keep the
/// free-list, slot indices, and per-slot generations byte-identical. The
/// broadcast [`GhostId`] doubles as a cross-check on the mirror's slot.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct GhostArrays {
    /// Lifecycle state. Parallel-indexed by the ghost's slot.
    states: Vec<GhostState>,
    /// Build destination (the construction drone's target coords).
    coords: Vec<GlobalPosition>,
    /// Target segment where the born-configured `Add` will commit.
    target_segments: Vec<SegmentId>,
    /// Born-configured target spec the build commits as a
    /// `SegmentOp::Add*`. Parallel-indexed by slot.
    specs: Vec<ConstructionSpec>,
    /// Scheduled build-completion tick (the G1 fixed timer). The server
    /// fires the build when its tick reaches this; replicated + hashed so
    /// the per-world checksum covers the build schedule even though only
    /// the server acts on it (mirrors hold it passively).
    wake_at_ticks: Vec<Ticks>,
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

    /// Allocates a ghost row (free-list reuse; per-slot generation bumped
    /// on reuse). Returns the slot `sequence`; the caller forms the
    /// [`GhostId`] with this segment's id. Newly placed ghosts start in
    /// [`GhostState::Intent`]. See the type-level deterministic-allocation
    /// contract.
    pub fn push(
        &mut self,
        spec: ConstructionSpec,
        coords: GlobalPosition,
        target_segment: SegmentId,
        wake_at_tick: Ticks,
    ) -> u32 {
        if let Some(slot) = self.free_slots.pop() {
            let i = slot as usize;
            self.states[i] = GhostState::Intent;
            self.coords[i] = coords;
            self.target_segments[i] = target_segment;
            self.specs[i] = spec;
            self.wake_at_ticks[i] = wake_at_tick;
            // Bump on reuse so a stale `GhostIdRef` to the prior occupant
            // of this slot fails ABA validation.
            self.generations[i] = self.generations[i].wrapping_add(1);
            self.is_active[i] = true;
            slot
        } else {
            let slot = self.states.len() as u32;
            self.states.push(GhostState::Intent);
            self.coords.push(coords);
            self.target_segments.push(target_segment);
            self.specs.push(spec);
            self.wake_at_ticks.push(wake_at_tick);
            self.generations.push(0);
            self.is_active.push(true);
            slot
        }
    }

    /// Tombstones a ghost row and frees its slot for reuse. Idempotent:
    /// removing an out-of-range or already-tombstoned slot is a no-op
    /// returning `false`. The slot's columns are left as-is (overwritten on
    /// the next [`Self::push`] reuse); both server and mirror leave the same
    /// residue, so equality/hash stay in lockstep.
    pub fn remove(&mut self, sequence: u32) -> bool {
        let i = sequence as usize;
        if i >= self.is_active.len() || !self.is_active[i] {
            return false;
        }
        self.is_active[i] = false;
        self.free_slots.push(sequence);
        true
    }

    /// True if `sequence` addresses a live (active) ghost slot.
    #[inline]
    pub fn is_active_slot(&self, sequence: u32) -> bool {
        let i = sequence as usize;
        i < self.is_active.len() && self.is_active[i]
    }

    /// Whole-spec replace of a live ghost's born-config target (GH #189 G3
    /// `ConfigureGhost`). Replaces the `specs` column at `sequence`; leaves
    /// `coords` / `target_segment` / `wake_at_tick` / `state` untouched (the
    /// ghost neither moves nor re-times — only its build payload changes). A
    /// pure function of prior array state, so server + every client mirror
    /// applying the identical configure stay byte-identical (lockstep). A
    /// no-op returning `false` on an out-of-range / tombstoned slot (the
    /// caller has already validated liveness + the ABA generation + the
    /// `Intent` config-lockout at the apply seam).
    pub fn reconfigure(&mut self, sequence: u32, spec: ConstructionSpec) -> bool {
        if !self.is_active_slot(sequence) {
            return false;
        }
        self.specs[sequence as usize] = spec;
        true
    }

    /// Sets a live ghost's lifecycle [`GhostState`] (GH #189 G3 — the
    /// replicated `Intent → Construction` build-start transition that backs
    /// the config-lockout). A pure function of prior state; both the server
    /// bridge and every client mirror apply the identical transition on the
    /// broadcast `GhostCommitting`, so the hashed `states` column stays
    /// byte-identical. No-op returning `false` on an out-of-range /
    /// tombstoned slot.
    pub fn set_state(&mut self, sequence: u32, state: GhostState) -> bool {
        if !self.is_active_slot(sequence) {
            return false;
        }
        self.states[sequence as usize] = state;
        true
    }

    /// The born-config spec for a live ghost slot, or `None` if the slot is
    /// out of range / tombstoned.
    pub fn spec(&self, sequence: u32) -> Option<&ConstructionSpec> {
        self.is_active_slot(sequence)
            .then(|| &self.specs[sequence as usize])
    }

    /// The build-destination coords for a live ghost slot.
    pub fn coords(&self, sequence: u32) -> Option<GlobalPosition> {
        self.is_active_slot(sequence)
            .then(|| self.coords[sequence as usize])
    }

    /// The target segment (where the born-config `Add` commits) for a live
    /// ghost slot.
    pub fn target_segment(&self, sequence: u32) -> Option<SegmentId> {
        self.is_active_slot(sequence)
            .then(|| self.target_segments[sequence as usize])
    }

    /// The scheduled build-completion tick for a live ghost slot.
    pub fn wake_at_tick(&self, sequence: u32) -> Option<Ticks> {
        self.is_active_slot(sequence)
            .then(|| self.wake_at_ticks[sequence as usize])
    }

    /// The lifecycle state for a live ghost slot.
    pub fn state(&self, sequence: u32) -> Option<GhostState> {
        self.is_active_slot(sequence)
            .then(|| self.states[sequence as usize])
    }

    /// The per-slot ABA generation for a slot (live or tombstoned), or
    /// `None` if out of range.
    pub fn generation(&self, sequence: u32) -> Option<u16> {
        self.generations.get(sequence as usize).copied()
    }

    /// Iterates the `sequence` of every live ghost slot in ascending slot
    /// order. The caller pairs each with this segment's id to form a
    /// [`GhostId`].
    pub fn active_sequences(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.is_active.len() as u32).filter(|&s| self.is_active[s as usize])
    }
}

/// Replicated construction-ghost lifecycle event (GH #189).
///
/// Rides `factory_drone_protocol::SpatialTick.construction_events`,
/// filtered server-side per client by the affected world (the same
/// per-world bucket as the drone outputs). Every variant is a
/// **server decision**; clients apply them as pure mirrors — they never
/// run the dispatch/timer decider.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum ConstructionEvent {
    /// A ghost was placed. Both server and client push an identical
    /// [`GhostArrays`] row (the deterministic free-list keeps slots in
    /// lockstep; the broadcast `ghost_id.sequence` is a cross-check) and
    /// add `ghost_id` to `world`'s build queue.
    GhostPlaced {
        ghost_id: GhostId,
        /// Owning world (the build-queue bucket key).
        world: WorldId,
        /// Born-config target spec. **Boxed** to keep this variant from
        /// dwarfing the small [`Self::GhostCommitting`] one (a
        /// `ConstructionSpec` wraps the ~240-byte core entity specs):
        /// without the box, every `ConstructionEvent` — including the
        /// frequent `GhostCommitting` — would carry that footprint.
        spec: Box<ConstructionSpec>,
        /// Build-destination coords.
        coords: GlobalPosition,
        /// Target segment where the born-config `Add` commits.
        target_segment: SegmentId,
        /// Scheduled build-completion tick (the G1 fixed timer).
        wake_at_tick: Ticks,
    },
    /// A ghost's build started: the server scheduled the born-config
    /// `Add` under `add_handle`. **No hashed effect** — the client records
    /// `add_handle → ghost_id` so it can drop the replicated ghost by
    /// handle-match when the `Add` applies (the `docs/claude/overlay.md`
    /// handle-match pattern). The ghost stays in the build queue until that
    /// teardown, so the per-world checksum is unaffected by this event.
    GhostCommitting {
        ghost_id: GhostId,
        add_handle: ScheduledMutationHandle,
    },
}

/// A build-completion the decider emitted this tick — the server bridge
/// (`factory-server`) schedules the born-config `Add` for this ghost.
///
/// Not a wire type: recovered by the bridge via
/// [`crate::SpatialSim::take_construction_outputs`] (the
/// [`NetworkOutputs`](crate::drone_coord::NetworkOutputs) /
/// `take_outputs` pattern).
#[derive(Debug, Clone, PartialEq)]
pub struct ConstructionCommitRequest {
    pub ghost_id: GhostId,
    /// Owning world of `target_segment` (passed straight to
    /// `schedule_server_mutation`).
    pub world: WorldId,
    /// Segment the born-config `Add` commits in.
    pub target_segment: SegmentId,
    /// Born-config target spec (becomes the `Add` op).
    pub spec: ConstructionSpec,
}

/// This tick's construction decisions, recovered by the server bridge via
/// [`crate::SpatialSim::take_construction_outputs`] after
/// `CompositionDriver::run`.
///
/// **Non-projected transient scratch** — never serialized, hashed, or
/// carried on the resync wire (the [`NetworkOutputs`](crate::drone_coord::NetworkOutputs)
/// `last_outputs` pattern). Empty on a client mirror (mirrors never run the
/// decider).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ConstructionOutputs {
    /// Ghosts placed this tick, as ready-to-broadcast
    /// [`ConstructionEvent::GhostPlaced`] events.
    pub placements: Vec<ConstructionEvent>,
    /// Build-completions this tick — each drives one born-config `Add`.
    pub commits: Vec<ConstructionCommitRequest>,
}

impl ConstructionOutputs {
    /// `true` iff no placements and no commits were decided this tick.
    pub fn is_empty(&self) -> bool {
        self.placements.is_empty() && self.commits.is_empty()
    }
}

/// A server-origin ghost-placement request buffered on `SpatialSim` until
/// the next tick's construction decider drains it (GH #189 G1).
///
/// **Server-only transient** — never serialized/hashed; the embedder
/// enqueues it via `SpatialSim::request_ghost_placement`. (Client-origin
/// placement, with wire-ingress validation, is GH #189 G2.) For G1 the
/// ghost is both stored in and built into `segment`.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingGhostPlacement {
    /// Owning world (build-queue bucket + `schedule_server_mutation` world).
    pub world: WorldId,
    /// Segment that stores the ghost row and where the born-config `Add`
    /// commits.
    pub segment: SegmentId,
    /// Born-config target spec.
    pub spec: ConstructionSpec,
    /// Build-destination coords.
    pub coords: GlobalPosition,
}

/// A world's construction-drone pool (the separate, capacity-limited
/// construction fleet — *not* the logistics drone reservoir).
///
/// `total` is the configured fleet size, set by the spatial-tier
/// [`GhostOp::SetConstructionCapacity`](crate::mutation::GhostOp) config op
/// (GH #189 G4); `in_flight` counts drones currently dispatched to a ghost.
/// The number free to dispatch is the derived [`Self::available`]
/// (`total − in_flight`, saturating — lowering `total` below `in_flight`
/// leaves `available == 0` until drones return, never underflows). Held as
/// **spatial-tier** state (never core `StationSpec`) so
/// `factory_protocol::PROTOCOL_VERSION` is untouched.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionDronePool {
    /// Configured construction-drone fleet size for this world.
    pub total: u16,
    /// Construction drones currently in flight to a ghost.
    pub in_flight: u16,
}

impl ConstructionDronePool {
    /// Construction drones free to dispatch (`total − in_flight`, saturating).
    #[inline]
    pub fn available(&self) -> u16 {
        self.total.saturating_sub(self.in_flight)
    }
}

/// Lifecycle state of an in-flight construction drone (GH #189).
///
/// A construction flight is a round trip: `Outbound` (depot → ghost; the
/// born-config commit-request is emitted at arrival) then `Returning`
/// (ghost → depot; the pool slot frees at return). Mirrors the logistics
/// `DroneFlightState`, but its arrays live on [`ConstructionSubsystem`] (a
/// dedicated per-world SoA), not inside `DroneNetwork`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum ConstructionFlightState {
    /// Drone en route to the ghost (born-config `Add` not yet committed).
    Outbound,
    /// Drone returning to the depot (build committed at arrival).
    Returning,
}

/// SoA storage for a world's in-flight construction-drone flights — the
/// dedicated, capacity-limited construction fleet's authoritative flight
/// state (GH #189).
///
/// Mirrors the [`FlightArrays`](crate::flight::FlightArrays) /
/// [`GhostArrays`] SoA-with-sentinels + free-list pattern. The slot index is
/// the [`FlightId`] (per-world, like logistics `FlightId` is per-network),
/// carried by the ghost's [`GhostState::Construction`]. The `ghost_ids` column
/// records the ghost each flight builds — the ABA back-reference a ghost→flight
/// read validates (`ghost_ids[flight] == ghost`), so a stale
/// `Construction { flight }` whose slot was reused fails the match. Lives on
/// [`ConstructionSubsystem`] bucketed per world, so it rides the per-world
/// `world_state_hash` + resync bundle.
///
/// Storage only — allocation + the per-tick arrival-advance are tracked in
/// GH #189; both are pure functions of prior state, so server + client mirrors
/// applying the identical sequence stay byte-identical.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionFlightArrays {
    /// The ghost this flight builds — the ABA back-reference. Parallel-indexed.
    ghost_ids: Vec<GhostId>,
    /// Tick the drone left the depot.
    dispatch_ticks: Vec<Ticks>,
    /// Tick the drone reaches the ghost (the server emits the commit-request).
    arrival_ticks: Vec<Ticks>,
    /// Tick the drone returns to the depot (the pool slot frees).
    return_ticks: Vec<Ticks>,
    /// Outbound / Returning. Parallel-indexed.
    states: Vec<ConstructionFlightState>,
    /// Slot liveness sentinel (a completed flight reads `false`).
    is_active: Vec<bool>,
    /// Reusable flight slot indices (free-list).
    free_slots: Vec<u32>,
}

impl ConstructionFlightArrays {
    /// Creates empty construction-flight storage.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of flight slots (live + completed).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.is_active.len()
    }

    /// Number of live (active) flights.
    #[inline]
    pub fn active_count(&self) -> usize {
        self.is_active.iter().filter(|&&a| a).count()
    }

    /// True when no flight slots are allocated.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.is_active.is_empty()
    }
}

/// Cross-segment construction state owned by `SpatialSim`.
///
/// Holds the parts that are not per-segment: the build queue (Intent
/// ghosts awaiting a drone), the construction-drone pool, and the
/// authoritative in-flight construction flights — all **bucketed by owning
/// world** so they fold into that world's `world_state_hash` and ride the
/// per-world resync bundle. Per-ghost rows live per-segment in
/// [`GhostArrays`].
///
/// No enqueue/dispatch behavior yet — the maps stay empty until ghost
/// mutation + dispatch land (GH #189). The server-only bridge linkage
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
    /// Per-world in-flight construction flights (GH #189 G4).
    construction_flights: BTreeMap<WorldId, ConstructionFlightArrays>,
}

impl ConstructionSubsystem {
    /// Creates an empty construction subsystem.
    pub fn new() -> Self {
        Self::default()
    }

    /// True when no construction state is tracked in any world.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.build_queue.is_empty()
            && self.drone_pools.is_empty()
            && self.construction_flights.is_empty()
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

    /// A world's in-flight construction flights (GH #189 G4). A cloned
    /// snapshot for the per-world checksum + resync bundle bucketing;
    /// empty for a world with no flights.
    pub fn world_construction_flights(&self, world: WorldId) -> ConstructionFlightArrays {
        self.construction_flights
            .get(&world)
            .cloned()
            .unwrap_or_default()
    }

    /// Installs a world's resync-bundle construction subset (per-world
    /// REPLACE), dropping the prior entries for that world first. Empty
    /// inputs leave the world absent from each map. Called by
    /// `SpatialSim::apply_spatial_world_bundle`.
    pub fn install_world_bundle(
        &mut self,
        world: WorldId,
        queue: Vec<GhostId>,
        pool: Option<ConstructionDronePool>,
        flights: ConstructionFlightArrays,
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
        if flights.is_empty() {
            self.construction_flights.remove(&world);
        } else {
            self.construction_flights.insert(world, flights);
        }
    }

    /// Sets `world`'s construction-drone fleet size
    /// ([`ConstructionDronePool::total`]) — the apply of the spatial-tier
    /// [`GhostOp::SetConstructionCapacity`](crate::mutation::GhostOp) config op
    /// (GH #189 G4). Preserves `in_flight` (drones already dispatched stay out;
    /// `available()` = `total − in_flight`, saturating). Creates the world's
    /// pool entry on first set. A pure function of `count`, so server + every
    /// client mirror applying the identical op at the same `apply_at_tick` keep
    /// the hashed pool byte-identical.
    pub fn set_construction_capacity(&mut self, world: WorldId, count: u16) {
        self.drone_pools.entry(world).or_default().total = count;
    }

    /// Adds `ghost` to `world`'s build queue, kept in canonical ascending
    /// [`GhostId`] order (binary-search insert). A no-op if `ghost` is
    /// already present (placement is once-per-ghost; the guard makes the
    /// op idempotent for a replayed [`ConstructionEvent::GhostPlaced`]).
    pub fn enqueue_build(&mut self, world: WorldId, ghost: GhostId) {
        let queue = self.build_queue.entry(world).or_default();
        if let Err(pos) = queue.binary_search(&ghost) {
            queue.insert(pos, ghost);
        }
    }

    /// Removes `ghost` from `world`'s build queue (dropping the world's
    /// entry when it empties). Returns `true` if the ghost was present.
    pub fn remove_build(&mut self, world: WorldId, ghost: GhostId) -> bool {
        let Some(queue) = self.build_queue.get_mut(&world) else {
            return false;
        };
        let Ok(pos) = queue.binary_search(&ghost) else {
            return false;
        };
        queue.remove(pos);
        if queue.is_empty() {
            self.build_queue.remove(&world);
        }
        true
    }

    /// Iterates `(world, queued ghosts)` across every world with a
    /// non-empty build queue, in ascending [`WorldId`] order — the
    /// deterministic scan order for the build-timer decider.
    pub fn iter_build_queue(&self) -> impl Iterator<Item = (WorldId, &[GhostId])> {
        self.build_queue.iter().map(|(w, q)| (*w, q.as_slice()))
    }
}
