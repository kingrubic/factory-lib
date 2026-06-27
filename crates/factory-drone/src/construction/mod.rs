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
//! This module owns the construction subsystem's storage **and** behavior:
//! the per-segment ghost SoA, the cross-segment build queue /
//! construction-drone pool / in-flight construction flights, the dispatch
//! + arrival-advance decider primitives, and the replicated lifecycle
//! events. All of it folds into the spatial snapshot / resync / hash
//! plumbing as canonical, replicated state.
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
use factory_types::{FlightId, ScheduledMutationHandle, SegmentId, Ticks, WorldId, tick_is_after};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Fixed one-way construction-drone flight duration (GH #189 G4): ticks from
/// dispatch to arrival (the born-config commit fires at arrival) and again from
/// arrival to return (the pool slot frees at return). The *dynamic* build time
/// falls out of pool capacity + the queue — a ghost waits for a free drone, then
/// its flight's fixed travel time sets the completion tick. A distance-based
/// travel time (depot→ghost via the spatial metric) is a clean future refinement
/// — the arrival/return ticks are already absolute + replicated, so a variable
/// duration needs no determinism change.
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
/// `sequence` locates the ghost's [`GhostArrays`] slot; the per-slot
/// generation (stored in the [`GhostArrays`] generation column) backs the
/// `GhostIdRef::External` ABA check — a stale ref to a reused slot fails
/// validation at apply.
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
/// * `Construction` — a construction drone is in flight to build it,
///   carrying the in-flight [`FlightId`] (recall while `Outbound`, GH #189 G4b).
/// * `Building` — the drone has arrived and the born-config `Add` is scheduled
///   (GH #189 G5). Carries the `Add`'s `add_apply_tick` (the cancel-of-committed-
///   `Add` window boundary, G5b) and its `add_handle` (the handle-match teardown
///   linkage, on the **canonical hashed row** so a resyncing/late-joining client
///   rebuilds `ghost_add_handles` from the installed rows — the server-only side
///   map is learned from live `GhostCommitting` and cleared on resync).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum GhostState {
    /// Queued, awaiting a free construction drone.
    #[default]
    Intent,
    /// A construction drone is in flight to build this ghost.
    Construction { flight: FlightId },
    /// The drone arrived; the born-config `Add` is scheduled (GH #189 G5).
    Building {
        /// Tick the born-config `Add` applies (the entity materializes). The
        /// cancel-of-committed-`Add` window is open while
        /// `cancel_op.apply_at_tick < add_apply_tick` (G5b).
        add_apply_tick: Ticks,
        /// The scheduled born-config `Add`'s handle — the handle-match teardown
        /// linkage, carried on the hashed row so it rehydrates with the ghost on
        /// resync. Server-allocated + broadcast (`GhostCommitting`), so byte-
        /// identical on every peer.
        add_handle: ScheduledMutationHandle,
    },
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
    /// Per-slot generation, bumped on slot reuse — the ABA stamp
    /// `GhostIdRef::External` validates against (a stale ref to a reused
    /// slot fails at apply).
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
    ) -> u32 {
        if let Some(slot) = self.free_slots.pop() {
            let i = slot as usize;
            self.states[i] = GhostState::Intent;
            self.coords[i] = coords;
            self.target_segments[i] = target_segment;
            self.specs[i] = spec;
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
    /// `coords` / `target_segment` / `state` untouched (the ghost neither moves
    /// nor changes lifecycle — only its build payload changes). A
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
    },
    /// A construction drone was dispatched to build a ghost (GH #189 G4):
    /// the server's pool-limited dispatch flipped the ghost
    /// `Intent → Construction { flight }`, created the in-flight
    /// [`ConstructionFlightArrays`] row, incremented the pool's `in_flight`,
    /// and dropped the ghost from the build queue. Every client mirror applies
    /// the identical transition (the deterministic free-list keeps the
    /// `flight` slot in lockstep; the broadcast `flight` is the cross-check),
    /// so the hashed construction state converges. The build completes at
    /// `arrival_tick` (when the drone reaches the ghost — the born-config `Add`
    /// is scheduled then); the pool slot frees at `return_tick`.
    GhostDispatched {
        ghost_id: GhostId,
        /// Owning world (the build-queue / pool / flight bucket key).
        world: WorldId,
        /// The allocated construction-flight slot
        /// (carried by [`GhostState::Construction`]).
        flight: FlightId,
        /// Tick the drone left the depot.
        dispatch_tick: Ticks,
        /// Tick the drone reaches the ghost (the born-config `Add` is scheduled).
        arrival_tick: Ticks,
        /// Tick the drone returns to the depot (the pool slot frees).
        return_tick: Ticks,
    },
    /// A ghost's build started: the server scheduled the born-config
    /// `Add` under `add_handle`, applying at `add_apply_tick` (GH #189 G5).
    /// **Hashed effect** (GH #189 G5): both peers transition the ghost
    /// `Construction → Building { add_apply_tick, add_handle }` — the server in
    /// the bridge (post-`CompositionDriver::run`, before `world_state_hash`), the
    /// client in this event's ingest (post-run, before the checksum) — the same
    /// replicated-transition plumbing as G4's `GhostDispatched`. The client also
    /// records `add_handle → ghost_id` for the handle-match teardown when the
    /// `Add` applies (`docs/claude/overlay.md`).
    GhostCommitting {
        ghost_id: GhostId,
        add_handle: ScheduledMutationHandle,
        /// Tick the born-config `Add` applies (drives `Building.add_apply_tick`).
        add_apply_tick: Ticks,
    },
    /// A ghost's born-config build **failed** (GH #189 G5c) — an
    /// **observational** event surfaced to the embedder as
    /// `ClientOutput::GhostBuildFailed`. **No hashed effect**: an
    /// [`Self::reason`](GhostBuildFailureReason)`::AddFailed` ghost is already torn
    /// down symmetrically by the unconditional handle-match teardown (server bridge
    /// Part B + client), and a `ScheduleFailed` (the bridge's `schedule_server_mutation`
    /// `Err` arm — effectively unreachable for a born-config `Add` at a live
    /// segment) leaves the ghost untouched on every peer (symmetric, no desync).
    /// So this event is purely a notification — it never mutates hashed state.
    GhostBuildFailed {
        ghost_id: GhostId,
        world: WorldId,
        reason: GhostBuildFailureReason,
    },
}

/// Why a construction ghost's born-config build failed (GH #189 G5c).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum GhostBuildFailureReason {
    /// The born-config `Add` applied with a per-op failure (e.g. an invalid
    /// slot-limit config id, or a stale embedded entity ref) — the entity was not
    /// built. The ghost is torn down by the unconditional handle-match teardown.
    AddFailed,
    /// The server bridge could not schedule the born-config `Add`
    /// (`schedule_server_mutation` returned `Err`). Effectively unreachable for a
    /// single `Add` at a live world+segment (the target is validated at dispatch +
    /// orphan-cleaned), so this is a defensive notification.
    ScheduleFailed,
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
    /// Construction-drone dispatches this tick, as ready-to-broadcast
    /// [`ConstructionEvent::GhostDispatched`] events (GH #189 G4).
    pub dispatches: Vec<ConstructionEvent>,
    /// Build-completions this tick — each drives one born-config `Add`.
    pub commits: Vec<ConstructionCommitRequest>,
}

impl ConstructionOutputs {
    /// `true` iff no placements, dispatches, or commits were decided this tick.
    pub fn is_empty(&self) -> bool {
        self.placements.is_empty() && self.dispatches.is_empty() && self.commits.is_empty()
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
/// Allocation + the per-tick arrival-advance are pure functions of prior
/// state, so server + client mirrors applying the identical sequence stay
/// byte-identical.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionFlightArrays {
    /// The ghost this flight builds — the ABA back-reference. Parallel-indexed.
    ghost_ids: Vec<GhostId>,
    /// Tick the drone left the depot.
    //
    // keep: write-only today (recall — GH #189 G4b — drops the flight without
    // reading it), but it seeds the deferred distance-based turn-around-on-cancel
    // (GH #189 — the future "Option C"), where recall becomes a turn-around
    // computing the symmetric `new_return_tick = now + (now − dispatch_tick)`. Do
    // **not** GC as write-only in a lean-SoA pass.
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

    /// Allocates a construction-flight row (free-list reuse). The slot index
    /// is the returned [`FlightId`] — a pure function of prior array state, so
    /// server + every client mirror replaying the identical dispatch order keep
    /// the free-list, slot indices, and columns byte-identical (the broadcast
    /// `FlightId` is the cross-check). See the type-level contract.
    pub fn push(
        &mut self,
        ghost: GhostId,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
        state: ConstructionFlightState,
    ) -> FlightId {
        let slot = if let Some(slot) = self.free_slots.pop() {
            let i = slot as usize;
            self.ghost_ids[i] = ghost;
            self.dispatch_ticks[i] = dispatch_tick;
            self.arrival_ticks[i] = arrival_tick;
            self.return_ticks[i] = return_tick;
            self.states[i] = state;
            self.is_active[i] = true;
            slot
        } else {
            let slot = self.states.len() as u32;
            self.ghost_ids.push(ghost);
            self.dispatch_ticks.push(dispatch_tick);
            self.arrival_ticks.push(arrival_tick);
            self.return_ticks.push(return_tick);
            self.states.push(state);
            self.is_active.push(true);
            slot
        };
        FlightId(slot)
    }

    /// Tombstones a flight row and frees its slot for reuse. Idempotent: a no-op
    /// returning `false` on an out-of-range / already-completed slot. Columns are
    /// left as residue (overwritten on the next [`Self::push`] reuse); both peers
    /// leave the same residue, so equality / hash stay in lockstep.
    pub fn remove(&mut self, flight: FlightId) -> bool {
        let i = flight.0 as usize;
        if i >= self.is_active.len() || !self.is_active[i] {
            return false;
        }
        self.is_active[i] = false;
        self.free_slots.push(flight.0);
        true
    }

    /// True if `flight` addresses a live (active) flight slot.
    #[inline]
    pub fn is_active_slot(&self, flight: FlightId) -> bool {
        let i = flight.0 as usize;
        i < self.is_active.len() && self.is_active[i]
    }

    /// Sets a live flight's [`ConstructionFlightState`] (the
    /// `Outbound → Returning` arrival transition). No-op returning `false` on a
    /// out-of-range / completed slot.
    pub fn set_state(&mut self, flight: FlightId, state: ConstructionFlightState) -> bool {
        if !self.is_active_slot(flight) {
            return false;
        }
        self.states[flight.0 as usize] = state;
        true
    }

    /// The ghost a live flight builds (the ABA back-reference), or `None` for an
    /// out-of-range / completed slot.
    pub fn ghost_id(&self, flight: FlightId) -> Option<GhostId> {
        self.is_active_slot(flight)
            .then(|| self.ghost_ids[flight.0 as usize])
    }

    /// A live flight's [`ConstructionFlightState`], or `None`.
    pub fn state(&self, flight: FlightId) -> Option<ConstructionFlightState> {
        self.is_active_slot(flight)
            .then(|| self.states[flight.0 as usize])
    }

    /// A live flight's arrival tick (when the born-config commit fires), or `None`.
    pub fn arrival_tick(&self, flight: FlightId) -> Option<Ticks> {
        self.is_active_slot(flight)
            .then(|| self.arrival_ticks[flight.0 as usize])
    }

    /// A live flight's return tick (when the pool slot frees), or `None`.
    pub fn return_tick(&self, flight: FlightId) -> Option<Ticks> {
        self.is_active_slot(flight)
            .then(|| self.return_ticks[flight.0 as usize])
    }

    /// Iterates the [`FlightId`] of every live flight in ascending slot order —
    /// the deterministic per-tick advance order.
    pub fn active_flight_ids(&self) -> impl Iterator<Item = FlightId> + '_ {
        (0..self.is_active.len() as u32)
            .filter(|&s| self.is_active[s as usize])
            .map(FlightId)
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
/// The server-only bridge linkage (`add_handle → ghost`) lives in
/// `factory-server`, is transient, and is never hashed (clients don't
/// have it); it is not part of this struct.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionSubsystem {
    /// Per-world build queue: Intent ghosts awaiting a construction
    /// drone, in canonical ascending [`GhostId`] order within each world.
    build_queue: BTreeMap<WorldId, Vec<GhostId>>,
    /// Per-world construction-drone pool / capacity.
    drone_pools: BTreeMap<WorldId, ConstructionDronePool>,
    /// Per-world in-flight construction flights (GH #189 G4).
    construction_flights: BTreeMap<WorldId, ConstructionFlightArrays>,
    /// Per-world construction **build time** (GH #189 G5): ticks the born-config
    /// `Add` is delayed *after* the drone arrives, before the entity
    /// materializes. Set by the spatial-tier
    /// [`GhostOp::SetConstructionBuildTime`](crate::mutation::GhostOp) config op;
    /// the server bridge passes it as the `schedule_server_mutation` delay (clamped
    /// up to the apply floor). A larger build time opens the cancel-of-committed-
    /// `Add` window (G5b). **Only non-zero entries are stored** — absent ≡ `0`, so
    /// the per-world hash is invariant (a world that never set a build time and one
    /// reset to `0` are byte-identical).
    construction_build_times: BTreeMap<WorldId, Ticks>,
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
            && self.construction_build_times.is_empty()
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

    /// True iff `flight` in `world` is a live, `Outbound` flight building exactly
    /// `ghost` — the GH #189 G4b relaxed config-/cancel-lockout predicate. The
    /// `ghost_ids[flight] == ghost` back-reference is the slot-reuse ABA defense:
    /// a returned-then-reused flight slot fails the match → not `Outbound` → the
    /// op locks out (the correct answer — a returned flight means the build
    /// already committed). Reads only replicated, hashed flight state, so every
    /// peer decides identically (lockstep). `false` for an absent world /
    /// completed / reused / `Returning` flight.
    pub fn flight_is_outbound(&self, world: WorldId, ghost: GhostId, flight: FlightId) -> bool {
        self.construction_flights
            .get(&world)
            .is_some_and(|flights| {
                flights.is_active_slot(flight)
                    && flights.ghost_id(flight) == Some(ghost)
                    && flights.state(flight) == Some(ConstructionFlightState::Outbound)
            })
    }

    /// A world's construction build time in ticks, or `0` when unset (GH #189 G5).
    /// `0` ≡ today's behavior (the `Add` applies at `arrival + 1 + floor`); a
    /// larger value delays the `Add` and opens the cancel-of-committed-`Add`
    /// window. Used by the per-world checksum + resync bundle bucketing and read
    /// by the server bridge as the `Add` schedule delay.
    pub fn world_build_time(&self, world: WorldId) -> Ticks {
        self.construction_build_times
            .get(&world)
            .copied()
            .unwrap_or(0)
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
        build_time: Ticks,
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
        // Only non-zero build times are stored (absent ≡ 0, hash-invariant).
        if build_time == 0 {
            self.construction_build_times.remove(&world);
        } else {
            self.construction_build_times.insert(world, build_time);
        }
    }

    /// Drops all of `world`'s construction state — build queue, drone pool,
    /// in-flight construction flights, and build time. Called when a world is
    /// removed ([`SpatialSim::on_world_removed`](crate::SpatialSim), via the
    /// shared `apply_universe_op`) on **both** peers, in lockstep with the
    /// drone-state cascade, so these per-world buckets don't linger after the
    /// world is gone — bounding memory and preventing a later world that reuses
    /// the recycled [`WorldId`] from inheriting a stale pool / build time. A
    /// no-op for a world with no construction state.
    pub fn remove_world(&mut self, world: WorldId) {
        self.build_queue.remove(&world);
        self.drone_pools.remove(&world);
        self.construction_flights.remove(&world);
        self.construction_build_times.remove(&world);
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

    /// Sets `world`'s construction **build time** in ticks — the apply of the
    /// spatial-tier [`GhostOp::SetConstructionBuildTime`](crate::mutation::GhostOp)
    /// config op (GH #189 G5). `0` clears the entry (absent ≡ `0`, hash-invariant);
    /// a non-zero value is stored and read by the server bridge as the born-config
    /// `Add` schedule delay (sizing the cancel-of-committed-`Add` window). A pure
    /// function of `ticks`, so server + every client mirror applying the identical
    /// op at the same `apply_at_tick` keep the hashed build-time byte-identical.
    pub fn set_construction_build_time(&mut self, world: WorldId, ticks: Ticks) {
        if ticks == 0 {
            self.construction_build_times.remove(&world);
        } else {
            self.construction_build_times.insert(world, ticks);
        }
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

    /// The worlds with a non-empty build queue, in ascending [`WorldId`] order
    /// — the deterministic outer scan of the dispatch loop. Collected (not
    /// borrowed) so the caller can mutate the queue / pool / flights while
    /// iterating.
    pub fn worlds_with_build_queue(&self) -> Vec<WorldId> {
        self.build_queue.keys().copied().collect()
    }

    /// Dispatches a construction drone to `world`'s next queued ghost (GH #189
    /// G4), **server-side**: if the world has a free drone
    /// ([`ConstructionDronePool::available`] `> 0`) and a non-empty queue, pops
    /// the first (smallest-[`GhostId`]) ghost, pushes an `Outbound`
    /// [`ConstructionFlightArrays`] row, increments the pool's `in_flight`, and
    /// returns `(ghost, flight)` for the caller to flip the ghost
    /// `Intent → Construction { flight }` + emit `GhostDispatched`. Returns
    /// `None` when no drone is free or the queue is empty. A pure function of
    /// prior state ⇒ byte-identical on a re-run (seq == par).
    pub fn dispatch_next(
        &mut self,
        world: WorldId,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
    ) -> Option<(GhostId, FlightId)> {
        if self
            .drone_pools
            .get(&world)
            .map(|p| p.available())
            .unwrap_or(0)
            == 0
        {
            return None;
        }
        let queue = self.build_queue.get_mut(&world)?;
        let ghost = *queue.first()?;
        queue.remove(0); // ascending order preserved; it's flying now, not waiting
        if queue.is_empty() {
            self.build_queue.remove(&world);
        }
        let flight = self.construction_flights.entry(world).or_default().push(
            ghost,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ConstructionFlightState::Outbound,
        );
        // The pool exists + has capacity (checked above); the increment can't
        // overflow `available()`'s saturating floor.
        self.drone_pools
            .get_mut(&world)
            .expect("pool checked present above")
            .in_flight += 1;
        Some((ghost, flight))
    }

    /// Mirror-side application of a broadcast `GhostDispatched` (GH #189 G4):
    /// the client replays the server's dispatch — drop `ghost` from `world`'s
    /// queue, push the identical `Outbound` flight (the deterministic free-list
    /// ⇒ same slot as the server's; the returned [`FlightId`] is cross-checked
    /// against the broadcast `flight`), and increment the pool's `in_flight`.
    /// No capacity check (the server already decided). A pure function of prior
    /// state, so the hashed construction state stays byte-identical with the
    /// server.
    pub fn dispatch_mirror(
        &mut self,
        world: WorldId,
        ghost: GhostId,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
    ) -> FlightId {
        self.remove_build(world, ghost);
        let flight = self.construction_flights.entry(world).or_default().push(
            ghost,
            dispatch_tick,
            arrival_tick,
            return_tick,
            ConstructionFlightState::Outbound,
        );
        self.drone_pools.entry(world).or_default().in_flight += 1;
        flight
    }

    /// Recalls a still-`Outbound` construction drone (GH #189 G4b
    /// cancel-while-Outbound): tombstones `flight` and frees its pool slot
    /// (`in_flight -= 1`, saturating). Returns `true` if the flight was live.
    /// The ghost-row teardown is the caller's
    /// ([`SpatialSim::recall_ghost_flight`](crate::SpatialSim::recall_ghost_flight)).
    /// A pure function of prior state ⇒ byte-identical on both peers; the freed
    /// drone is available for the server's same-tick dispatch.
    ///
    /// Leaves the flight's `dispatch_tick` untouched (and unread): it seeds the
    /// deferred distance-based turn-around-on-cancel (GH #189 — the future
    /// "Option C"), where this recall becomes a turn-around that leaves a
    /// `Returning` flight rather than dropping it. Matches [`Self::advance_flights`]
    /// / orphan cleanup in leaving the world's (now all-tombstoned) flight array in
    /// place — both peers leave the same residue, so equality / hash stay in lockstep.
    pub fn recall(&mut self, world: WorldId, flight: FlightId) -> bool {
        let Some(flights) = self.construction_flights.get_mut(&world) else {
            return false;
        };
        if !flights.remove(flight) {
            return false;
        }
        if let Some(pool) = self.drone_pools.get_mut(&world) {
            pool.in_flight = pool.in_flight.saturating_sub(1);
        }
        true
    }

    /// Advances every world's in-flight construction flights against `current`
    /// (GH #189 G4), run on **both** peers (ungated): flips an `Outbound`
    /// flight to `Returning` once it reaches the ghost
    /// (`current >= arrival_tick`), and completes a `Returning` flight once it
    /// reaches the depot (`current >= return_tick`) — freeing the drone
    /// (`pool.in_flight -= 1`) and the flight slot. Returns the
    /// `(world, ghost)` of every flight that **arrived** this tick (flipped
    /// `Outbound → Returning`), so the server can emit its born-config
    /// commit-request reading the ghost's current spec; the client ignores the
    /// return value (the state mutations above are the replicated effect). A
    /// pure function of prior state + `current`, so both peers stay
    /// byte-identical.
    pub fn advance_flights(&mut self, current: Ticks) -> Vec<(WorldId, GhostId)> {
        let mut arrived: Vec<(WorldId, GhostId)> = Vec::new();
        for (world, flights) in self.construction_flights.iter_mut() {
            let mut completed: u16 = 0;
            // Index walk (not `active_flight_ids().collect()`): reading
            // `capacity()` once frees the borrow so the body can mutate
            // (`set_state` / `remove`) without the iterate-while-mutate conflict,
            // and `state()` returns `None` for a tombstoned slot — zero per-tick
            // allocation on the both-peers advance path.
            for slot in 0..flights.capacity() as u32 {
                let flight = FlightId(slot);
                match flights.state(flight) {
                    Some(ConstructionFlightState::Outbound) => {
                        let arrival = flights
                            .arrival_tick(flight)
                            .expect("active flight has an arrival tick");
                        if !tick_is_after(arrival, current) {
                            flights.set_state(flight, ConstructionFlightState::Returning);
                            arrived.push((
                                *world,
                                flights.ghost_id(flight).expect("active flight has a ghost"),
                            ));
                        }
                    }
                    Some(ConstructionFlightState::Returning) => {
                        let ret = flights
                            .return_tick(flight)
                            .expect("active flight has a return tick");
                        if !tick_is_after(ret, current) {
                            flights.remove(flight);
                            completed += 1;
                        }
                    }
                    None => {}
                }
            }
            if completed > 0
                && let Some(pool) = self.drone_pools.get_mut(world)
            {
                pool.in_flight = pool.in_flight.saturating_sub(completed);
            }
        }
        arrived
    }

    /// Drops orphaned construction entries whose originating segment is no
    /// longer live (GH #189 G4 §9), run on **both** peers (ungated) right after
    /// segment reconcile: removes dead-segment ghosts from every build queue
    /// (else the dispatch loop's `first()` could pick a vanished ghost and
    /// **stall**) and tombstones dead-segment in-flight flights, freeing the
    /// pool (`in_flight -= 1`) per dropped flight. `segment_live(seg)` is `true`
    /// iff `seg` is still a live segment in core. Both peers apply the same
    /// replicated segment removal, so the cleanup is byte-identical.
    pub fn reconcile_orphans(&mut self, mut segment_live: impl FnMut(SegmentId) -> bool) {
        // Intent orphans: drop dead-segment ghosts from each world's queue.
        for queue in self.build_queue.values_mut() {
            queue.retain(|g| segment_live(g.originating_segment()));
        }
        self.build_queue.retain(|_, q| !q.is_empty());
        // Construction orphans: tombstone dead-segment flights, freeing the pool.
        for (world, flights) in self.construction_flights.iter_mut() {
            let mut freed: u16 = 0;
            // Index walk (see `advance_flights`): zero-alloc, borrow-conflict-free;
            // `ghost_id()` is `None` for a tombstoned slot.
            for slot in 0..flights.capacity() as u32 {
                let flight = FlightId(slot);
                let Some(ghost) = flights.ghost_id(flight) else {
                    continue;
                };
                if !segment_live(ghost.originating_segment()) {
                    flights.remove(flight);
                    freed += 1;
                }
            }
            if freed > 0
                && let Some(pool) = self.drone_pools.get_mut(world)
            {
                pool.in_flight = pool.in_flight.saturating_sub(freed);
            }
        }
    }
}
