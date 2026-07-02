//! Construction-request (ghost) subsystem — types + storage.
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

use crate::transport_cost::TransportCostConfig;
use factory_core::drone::CoreCorrelationId;
use factory_core::world::ConstructionSpec;
use factory_spatial::GlobalPosition;
use factory_types::{
    CompactEnergy, FlightId, ItemType, PowerBufferGeneration, PowerBufferId,
    ScheduledMutationHandle, SegmentId, StationGeneration, StationId, StationRef, StationSlotId,
    Ticks, WorldId, tick_is_after,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Minimum one-way construction travel time, in ticks. Clamps the
/// distance-derived `TripCost.travel_ticks` from below: `arrival ≥ dispatch + 2`
/// reserves the **pickup leg** — the deferred material pickup fires one tick
/// after dispatch, and the arrival commit must land strictly after it so a
/// bounced pickup's abort react (`post_core` of the pickup tick) always beats
/// the arrival commit (`pre_core` of a strictly later tick). Uniform from P1a
/// so the timing model doesn't shift when materials land.
pub const MIN_CONSTRUCTION_TRAVEL_TICKS: Ticks = 2;

/// Upper bound on a ghost's material-bill line count
/// ([`GhostSpec::materials`]), enforced by the wire-apply well-formedness
/// predicate (`ghost_spec_well_formed`). Generous for a per-entity build
/// kit while keeping a wire-carried spec from smuggling an unbounded
/// allocation into the hashed ghost row.
pub const MAX_GHOST_MATERIAL_LINES: usize = 16;

/// A ghost's full born-config payload: the core `Add*` target spec plus
/// the construction **material bill** (GH #192 P1b, D5/D6).
///
/// The two halves live in their natural owners: `target` is a pure
/// projection of core's own `SegmentOp::Add*` payload (core-homed
/// [`ConstructionSpec`], shared with the render overlay); `materials` is
/// construction-*process* data — what the drone must fetch from the
/// depot's material station before the `Add` happens — and so lives here,
/// spatial-tier (the closed core never sees a bill;
/// `factory_protocol::PROTOCOL_VERSION` is untouched).
///
/// `ConfigureGhost` replaces the whole `GhostSpec` atomically, so target
/// and bill can never tear. Once dispatched (`Construction` state) the
/// apply additionally requires `materials(new) == materials(old)` — the
/// **D6 bill-equality gate** — so the kit a flight picked up always
/// equals `bill(current spec)` and pickup, deposit-back, and abort all
/// derive from the same replicated spec. Bill lines are order-sensitive
/// (line index pairs each entry with its flight
/// [`MaterialLine`]), which is exactly why the gate compares the `Vec`s
/// exactly rather than as multisets.
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct GhostSpec {
    /// The born-config `Add*` target (core vocabulary, unchanged by P1b).
    pub target: ConstructionSpec,
    /// The material bill: per line `(item, qty)`, resolved against the
    /// depot material station's typed demand slots by item type (first
    /// matching slot index) at dispatch. Empty ⇒ a bill-less build (the
    /// P1a behavior; no pickup leg side effects). Duplicate item types
    /// are allowed (they resolve to the same slot; reservations and
    /// withdraws stack).
    pub materials: Vec<(ItemType, u16)>,
}

impl GhostSpec {
    /// A bill-less spec (the P1a shape): build `target` with no material
    /// pickup.
    pub fn new(target: ConstructionSpec) -> Self {
        Self {
            target,
            materials: Vec::new(),
        }
    }

    /// A spec with a material bill.
    pub fn with_materials(target: ConstructionSpec, materials: Vec<(ItemType, u16)>) -> Self {
        Self { target, materials }
    }
}

impl From<ConstructionSpec> for GhostSpec {
    fn from(target: ConstructionSpec) -> Self {
        Self::new(target)
    }
}

/// One material-bill line's per-flight routing data, stamped by the
/// shared post-wave dispatch-material helper on **both** peers (server
/// `post_core` step ⊕ client construction-event ingest) and carried on
/// the hashed [`ConstructionFlightArrays`] row.
///
/// Deliberately routing-only — `(correlation, slot)`, **no `(item, qty)`
/// kit snapshot** (the D6 bill-equality gate keeps the bill readable from
/// the ghost's replicated spec at every in-scope recall): `correlation`
/// keys the line's queued `PortWithdraw` / deposit-back effects (the
/// cancel sweep + the bounce-react partition), `slot` pins the
/// deposit-back to the exact slot the pickup debited (a since-retyped
/// slot then re-bounces the deposit-back into the one-hop `CargoDropped`
/// drop, mirroring the #200 redirect discipline).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct MaterialLine {
    /// The line's substrate correlation — allocated from the material
    /// station segment's `DroneQueues` request-id counter at the shared
    /// post-wave position on both peers (the counter is hashed state, so
    /// allocation must advance it in lockstep), carried on
    /// [`ConstructionEvent::GhostDispatched`] as the authoritative
    /// cross-check the mirror consumes.
    pub correlation: CoreCorrelationId,
    /// The material station slot the line resolved to at dispatch (first
    /// demand slot matching the bill line's item type).
    pub slot: StationSlotId,
}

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
///   carrying the in-flight [`FlightId`] (recall while `Outbound`).
/// * `Building` — the drone has arrived and the born-config `Add` is scheduled.
///   Carries the `Add`'s `add_apply_tick` (the cancel-of-committed-
///   `Add` window boundary) and its `add_handle` (the handle-match teardown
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
    /// The drone arrived; the born-config `Add` is scheduled.
    Building {
        /// Tick the born-config `Add` applies (the entity materializes). The
        /// cancel-of-committed-`Add` window is open while
        /// `cancel_op.apply_at_tick < add_apply_tick`.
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
    /// The ghost's full born-config payload — the `Add*` target spec the
    /// build commits plus the material bill ([`GhostSpec`]).
    /// Parallel-indexed by slot.
    specs: Vec<GhostSpec>,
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
        spec: GhostSpec,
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

    /// Whole-spec replace of a live ghost's born-config target
    /// (`ConfigureGhost`). Replaces the `specs` column at `sequence`; leaves
    /// `coords` / `target_segment` / `state` untouched (the ghost neither moves
    /// nor changes lifecycle — only its build payload changes). A
    /// pure function of prior array state, so server + every client mirror
    /// applying the identical configure stay byte-identical (lockstep). A
    /// no-op returning `false` on an out-of-range / tombstoned slot (the
    /// caller has already validated liveness + the ABA generation + the
    /// `Intent` config-lockout at the apply seam).
    pub fn reconfigure(&mut self, sequence: u32, spec: GhostSpec) -> bool {
        if !self.is_active_slot(sequence) {
            return false;
        }
        self.specs[sequence as usize] = spec;
        true
    }

    /// Sets a live ghost's lifecycle [`GhostState`] (the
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

    /// The born-config spec (target + bill) for a live ghost slot, or
    /// `None` if the slot is out of range / tombstoned.
    pub fn spec(&self, sequence: u32) -> Option<&GhostSpec> {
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

/// Replicated construction-ghost lifecycle event.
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
        /// Born-config spec (target + material bill). **Boxed** to keep
        /// this variant from dwarfing the small [`Self::GhostCommitting`]
        /// one (the inner `ConstructionSpec` wraps the ~240-byte core
        /// entity specs): without the box, every `ConstructionEvent` —
        /// including the frequent `GhostCommitting` — would carry that
        /// footprint.
        spec: Box<GhostSpec>,
        /// Build-destination coords.
        coords: GlobalPosition,
        /// Target segment where the born-config `Add` commits.
        target_segment: SegmentId,
    },
    /// A construction drone was dispatched to build a ghost:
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
        /// The launching depot's coords — the flight's origin. Carried for
        /// the render interpolation (origin + the ghost's dest + the ticks)
        /// and to keep the event self-contained for a future mobile origin;
        /// the P1 depot itself is derivable (world → its one depot).
        origin: GlobalPosition,
        /// The trip's stamped energy cost, reserved against the depot's
        /// buffer at dispatch and drained at arrival. **Carried on the wire**
        /// (not recomputed) so a partial mirror that cannot read the ghost's
        /// coords still stamps the identical hashed flight column.
        reserved_energy: CompactEnergy,
        /// Tick the drone left the depot.
        dispatch_tick: Ticks,
        /// Tick the drone reaches the ghost (the born-config `Add` is scheduled).
        arrival_tick: Ticks,
        /// Tick the drone returns to the depot (the pool slot frees).
        return_tick: Ticks,
        /// Per-bill-line substrate correlations (index-paired with the
        /// spec's `materials`; empty for a bill-less ghost). **Allocated
        /// at the shared post-wave position on both peers** (the
        /// request-id counter is hashed state — see
        /// [`MaterialLine::correlation`]): the server's `post_core`
        /// dispatch-material step allocates and stamps them here before
        /// the bridge broadcasts; the mirror's construction ingest
        /// re-derives the identical values (debug-asserted) and **uses
        /// the wire values** — the logistics `FlightInfo.request_id`
        /// server-allocates / wire-carries / mirror-consumes pattern.
        material_correlations: Vec<CoreCorrelationId>,
    },
    /// A construction drone's **dispatch aborted at pickup** (GH #192
    /// P1b): one or more of the flight's material-pickup `PortWithdraw`s
    /// **bounced** at the wave head (the resolved depot slot was re-typed
    /// inside the one-tick reserve→pickup window), so the trip cannot
    /// carry a full kit. The **ghost itself is untouched** — it falls
    /// back to `Intent` and rejoins the build queue (ascending order) to
    /// be re-dispatched once the gate passes again; the flight flips
    /// `Returning` (the Option C turn-around shape) and any **debited**
    /// lines fly home as deposit-back `PortDeposit`s keyed at
    /// `deposit_at_tick` (a since-retyped home slot re-bounces them into
    /// the one-hop observational `CargoDropped` drop).
    ///
    /// **Self-contained + replicated with hashed effects** (the #200
    /// `BouncedRedeposit` style): every peer applies the identical flip +
    /// Intent-fallback + deposit-back enqueues from this event alone —
    /// mirrors never observe the bounce (they drain-and-discard their
    /// bounce logs). All tick fields are absolute (the server's react
    /// computed them), so the apply is clock-free on every peer.
    DispatchAborted {
        ghost_id: GhostId,
        /// Owning world (the build-queue / flight bucket key).
        world: WorldId,
        /// The aborted construction flight (flips `Returning`).
        flight: FlightId,
        /// Absolute tick the turned-around drone lands (the pool slot
        /// frees there via the ungated flight advance).
        return_tick: Ticks,
        /// The depot material station's segment (where the deposit-backs
        /// enqueue).
        material_segment: SegmentId,
        /// The depot material station (the deposit-backs' target).
        material_station: StationId,
        /// The material station's generation — the deposit-backs' ABA
        /// stamp (== the depot's place-time claim, re-read + gated live
        /// at compose).
        material_station_generation: StationGeneration,
        /// Absolute future-stamped tick every deposit-back applies at
        /// (`tick_later(return_tick, react_tick + 1)`), shared by the
        /// server's local enqueue and every mirror's ingest enqueue so
        /// the hashed effect queue converges.
        deposit_at_tick: Ticks,
        /// One entry per **debited** line (bounced lines consumed
        /// nothing). Empty when no line was debited, or when the
        /// material station died in the pickup window — the server then
        /// notifies via the observational `CargoDropped` instead (the
        /// #202 aboard-gate discipline).
        deposit_backs: Vec<MaterialDepositBack>,
    },
    /// A ghost's build started: the server scheduled the born-config
    /// `Add` under `add_handle`, applying at `add_apply_tick`.
    /// **Hashed effect**: both peers transition the ghost
    /// `Construction → Building { add_apply_tick, add_handle }` — the server in
    /// the bridge (post-`CompositionDriver::run`, before `world_state_hash`), the
    /// client in this event's ingest (post-run, before the checksum) — the same
    /// replicated-transition plumbing as `GhostDispatched`. The client also
    /// records `add_handle → ghost_id` for the handle-match teardown when the
    /// `Add` applies (`docs/claude/overlay.md`).
    GhostCommitting {
        ghost_id: GhostId,
        add_handle: ScheduledMutationHandle,
        /// Tick the born-config `Add` applies (drives `Building.add_apply_tick`).
        add_apply_tick: Ticks,
    },
    /// A ghost's born-config build **failed** — an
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

/// One **debited** material line's deposit-back, carried on
/// [`ConstructionEvent::DispatchAborted`] (and composed identically by
/// the cancel-lane recall when the kit is aboard). Self-contained per
/// line; the shared `(segment, station, generation, at_tick)` header
/// lives on the event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct MaterialDepositBack {
    /// The line's correlation (shared with its debited `PortWithdraw`,
    /// so a re-bounce routes back to construction's one-hop drop).
    pub correlation: CoreCorrelationId,
    /// The exact slot the pickup debited (original-slot targeting — a
    /// since-retyped slot re-bounces into the drop, never mis-deposits).
    pub slot: StationSlotId,
    /// The line's item (from the bill; == the debited withdraw's item).
    pub item: ItemType,
    /// The line's quantity (from the bill; == the debited amount).
    pub qty: u16,
}

/// Why a construction ghost's born-config build failed.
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
    /// [`ConstructionEvent::GhostDispatched`] events. The decider pushes
    /// them with empty `material_correlations`; the server's `post_core`
    /// dispatch-material step stamps the allocated correlations in place
    /// before the bridge drains (the bridge broadcasts the stamped
    /// events).
    pub dispatches: Vec<ConstructionEvent>,
    /// Build-completions this tick — each drives one born-config `Add`.
    pub commits: Vec<ConstructionCommitRequest>,
    /// Pickup-bounce aborts this tick, as ready-to-broadcast
    /// [`ConstructionEvent::DispatchAborted`] events — composed (and
    /// applied locally through the shared apply path) by the server's
    /// `post_core` construction bounce react, after the dispatch-material
    /// step (so same-bucket deposit-backs enqueue after pickups, the
    /// order every mirror's ingest replays).
    pub aborts: Vec<ConstructionEvent>,
}

impl ConstructionOutputs {
    /// `true` iff no placements, dispatches, commits, or aborts were
    /// decided this tick.
    pub fn is_empty(&self) -> bool {
        self.placements.is_empty()
            && self.dispatches.is_empty()
            && self.commits.is_empty()
            && self.aborts.is_empty()
    }
}

/// A server-origin ghost-placement request buffered on `SpatialSim` until
/// the next tick's construction decider drains it.
///
/// **Server-only transient** — never serialized/hashed; the embedder
/// enqueues it via `SpatialSim::request_ghost_placement`. (Client-origin
/// placement, with wire-ingress validation, is a separate wire path.) The
/// ghost is both stored in and built into `segment`.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingGhostPlacement {
    /// Owning world (build-queue bucket + `schedule_server_mutation` world).
    pub world: WorldId,
    /// Segment that stores the ghost row and where the born-config `Add`
    /// commits.
    pub segment: SegmentId,
    /// Born-config spec (target + material bill).
    pub spec: GhostSpec,
    /// Build-destination coords.
    pub coords: GlobalPosition,
}

/// A world's construction-drone pool (the separate, capacity-limited
/// construction fleet — *not* the logistics drone reservoir).
///
/// `total` is the configured fleet size, set by the spatial-tier
/// [`GhostOp::SetConstructionCapacity`](crate::mutation::GhostOp) config op;
/// `in_flight` counts drones currently dispatched to a ghost.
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

/// A world's construction **depot** — the placed, powered building that
/// holds and launches this world's construction drones (GH #192). **One per
/// world** (relays are a deferred phase); stored per-world on
/// [`ConstructionSubsystem`], so it rides the per-world `world_state_hash`,
/// the resync bundle, and `SpatialSnapshot.construction` like the rest of
/// the cross-segment construction state — replicated, hashed, saved.
///
/// The depot **links** an embedder-created core entity by generation-stamped
/// ref — it never creates one (the closed core never names "depot"): the
/// private segment [`PowerBufferId`] in the depot's **anchor segment** is
/// the depot's power foot (GH #191 P2a — the co-segment posture of the
/// station `power_source` link), charged by the grid in the core power
/// phase and drained per trip at arrival. The embedder-owned invariant:
/// nothing else drains a depot's buffer.
///
/// No depot in a world ⇒ no construction dispatch (the build queue
/// accumulates until one is placed).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ConstructionDepot {
    /// Segment the depot building lives in — its spatial anchor. When this
    /// segment dies the depot dies with it (orphan reconcile), with the same
    /// disposition as a `RemoveConstructionDepot`.
    pub segment: SegmentId,
    /// The depot's position — every construction flight's origin.
    pub coords: GlobalPosition,
    /// The depot's construction-drone pool (absorbs the former per-world
    /// `drone_pools` map).
    pub pool: ConstructionDronePool,
    /// The segment power buffer backing dispatch, resident in the depot's
    /// anchor [`Self::segment`] (co-segment — validated at place, like the
    /// station `power_source` link). [`PowerBufferId::NONE`] ⇒ an unpowered
    /// depot: it advertises 0 charge, so only zero-energy trips dispatch.
    /// Liveness + generation are validated at place; every drain rides the
    /// generation-gated segment `PowerBufferArrays::drain_checked`, so a
    /// removed/reused buffer slot degrades to a deterministic no-op drain on
    /// every peer.
    pub power_buffer: PowerBufferId,
    /// The buffer's ABA generation stamp claimed at place time.
    pub power_buffer_generation: PowerBufferGeneration,
    /// The depot's **material station** (GH #192 P1b): an embedder-created
    /// core station whose typed demand slots hold the build kits
    /// logistics/belts keep stocked — every bill line's pickup withdraw
    /// and deposit-back targets one of its slots. Linked by
    /// generation-stamped ref like the power buffer (validated at place;
    /// re-gated live at every compose). [`Self::NO_MATERIAL_STATION`] ⇒
    /// an unbacked depot — only bill-less ghosts can dispatch (the
    /// material gate skips every ghost with a non-empty bill), the P1a
    /// zero-cost-test shape.
    pub material_station: StationRef,
    /// The material station's ABA generation stamp claimed at place time.
    /// The kit's owner identity: a removed-and-reused station slot fails
    /// the stamp and recall paths notify (`CargoDropped`) instead of
    /// donating the kit to an unrelated occupant.
    pub material_station_generation: u16,
}

impl ConstructionDepot {
    /// The "no material station" sentinel ref (an unbacked depot — see
    /// [`Self::material_station`]).
    pub const NO_MATERIAL_STATION: StationRef = StationRef {
        segment: SegmentId {
            index: u16::MAX,
            generation: u16::MAX,
        },
        local: StationId::NONE,
    };

    /// `true` iff this depot links a material station (bill-carrying
    /// ghosts are dispatchable).
    #[inline]
    pub fn has_material_station(&self) -> bool {
        !self.material_station.local.is_none()
    }
}

/// A due construction power drain — one arrived flight's stamped trip energy,
/// applied against its depot's buffer by the **embedder** at the post-wave
/// pre-hash position (server: the construction bridge; client: the
/// construction-event ingest) via the segment lock +
/// `PowerBufferArrays::drain_checked` (GH #191 P2a).
///
/// Composed on **both** peers by the ungated `pre_core` flight advance from
/// replicated state only (the flight's stamped
/// [`reserved_energy`](ConstructionFlightArrays) + the depot row), so the
/// identical drains land at the identical boundary-relative position on every
/// peer and the hashed buffer charge converges — **no wire op, and nothing is
/// ever pending across a save boundary** (a drain either ran with its tick or
/// is still implied by an `Outbound` flight).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConstructionPowerDrain {
    /// The depot's world (the server-only reservation ledger's key —
    /// one depot per world).
    pub world: WorldId,
    /// The buffer's owning segment (the depot's anchor segment — the
    /// co-segment link posture).
    pub segment: SegmentId,
    /// The depot's power buffer within that segment.
    pub buffer: PowerBufferId,
    /// The depot's claimed buffer generation (the `drain_checked` ABA gate).
    pub buffer_generation: PowerBufferGeneration,
    /// The arrived flight's stamped trip energy (reserved at dispatch).
    pub amount: CompactEnergy,
}

/// A flight dropped by a depot removal (op or depot-segment death), reported
/// to the sim layer so it can requeue the live `Outbound` ghosts back to
/// `Intent` and (server-only) release the power-ledger reservations. The
/// flights themselves are tombstoned — with the depot gone there is no home
/// to return to, so no `Returning` stub is left behind (a stale stub would
/// spuriously decrement a *future* depot's pool at completion).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanedConstructionFlight {
    /// The ghost the dropped flight was building.
    pub ghost: GhostId,
    /// The flight's state at the drop. `Outbound` ⇒ the ghost still wants
    /// building (requeue) and its stamped energy is still reserved (release);
    /// `Returning` ⇒ the trip already resolved (energy drained at arrival, or
    /// released at its own turn-around) — nothing to requeue or release.
    pub state: ConstructionFlightState,
    /// The flight's stamped trip energy.
    pub reserved_energy: CompactEnergy,
    /// Tick the flight left the depot — the recall-shaped material
    /// resolution derives the would-be return
    /// (`now + (now − dispatch_tick)`) from it for an `Outbound` orphan's
    /// deposit-back key.
    pub dispatch_tick: Ticks,
    /// The flight's material-pickup routing lines at the drop (empty for
    /// bill-less / already-resolved flights). An `Outbound` orphan's
    /// lines route the same sweep-or-deposit-back shape a cancel runs.
    pub material_lines: Vec<MaterialLine>,
}

/// Lifecycle state of an in-flight construction drone.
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
/// state.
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
    /// Tick the drone left the depot. Read by the turn-around-on-cancel
    /// (`new_return_tick = now + (now − dispatch_tick)`).
    dispatch_ticks: Vec<Ticks>,
    /// Tick the drone reaches the ghost (the server emits the commit-request).
    arrival_ticks: Vec<Ticks>,
    /// Tick the drone returns to the depot (the pool slot frees).
    return_ticks: Vec<Ticks>,
    /// The trip's stamped energy cost (from the dispatch-time
    /// `TripCost.energy_cost`), reserved against the depot's buffer at
    /// dispatch and drained at arrival. **Stamped, not recomputed** — a
    /// mid-flight `SetConstructionTransportCost` cannot desync
    /// reserve/drain/release amounts, and the server's power-ledger rebuild
    /// on restore is Σ of this column over `Outbound` flights. Hashed +
    /// saved with the rest of the row.
    reserved_energy: Vec<CompactEnergy>,
    /// Per-flight material-pickup routing lines ([`MaterialLine`] —
    /// `(correlation, slot)` per bill line, index-paired with the ghost
    /// spec's `materials`). Pushed empty at dispatch; stamped by the
    /// shared post-wave dispatch-material helper on **both** peers the
    /// same tick (so the hashed row converges at the boundary); cleared
    /// when the lines resolve (abort / recall sweep). Cold per-flight
    /// data — a nested `Vec` is fine here (no hot-loop cache pressure;
    /// the SoA sentinel rule concerns hot columns).
    material_lines: Vec<Vec<MaterialLine>>,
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
        reserved_energy: CompactEnergy,
        state: ConstructionFlightState,
    ) -> FlightId {
        let slot = if let Some(slot) = self.free_slots.pop() {
            let i = slot as usize;
            self.ghost_ids[i] = ghost;
            self.dispatch_ticks[i] = dispatch_tick;
            self.arrival_ticks[i] = arrival_tick;
            self.return_ticks[i] = return_tick;
            self.reserved_energy[i] = reserved_energy;
            self.material_lines[i] = Vec::new();
            self.states[i] = state;
            self.is_active[i] = true;
            slot
        } else {
            let slot = self.states.len() as u32;
            self.ghost_ids.push(ghost);
            self.dispatch_ticks.push(dispatch_tick);
            self.arrival_ticks.push(arrival_tick);
            self.return_ticks.push(return_tick);
            self.reserved_energy.push(reserved_energy);
            self.material_lines.push(Vec::new());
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

    /// A live flight's dispatch tick (when it left the depot), or `None`.
    pub fn dispatch_tick(&self, flight: FlightId) -> Option<Ticks> {
        self.is_active_slot(flight)
            .then(|| self.dispatch_ticks[flight.0 as usize])
    }

    /// A live flight's stamped trip energy, or `None`.
    pub fn reserved_energy(&self, flight: FlightId) -> Option<CompactEnergy> {
        self.is_active_slot(flight)
            .then(|| self.reserved_energy[flight.0 as usize])
    }

    /// A live flight's material-pickup routing lines, or `None` for an
    /// out-of-range / completed slot. Empty for a bill-less flight, a
    /// not-yet-stamped flight (the post-wave helper runs later the same
    /// tick), or a flight whose lines already resolved (abort / sweep).
    pub fn material_lines(&self, flight: FlightId) -> Option<&[MaterialLine]> {
        self.is_active_slot(flight)
            .then(|| self.material_lines[flight.0 as usize].as_slice())
    }

    /// Stamps a live flight's material-pickup routing lines (the shared
    /// post-wave dispatch-material helper, on **both** peers the same
    /// tick — the hashed row converges at the boundary). No-op returning
    /// `false` on an out-of-range / completed slot.
    pub fn set_material_lines(&mut self, flight: FlightId, lines: Vec<MaterialLine>) -> bool {
        if !self.is_active_slot(flight) {
            return false;
        }
        self.material_lines[flight.0 as usize] = lines;
        true
    }

    /// Clears a live flight's material lines (they resolved: aborted at
    /// pickup or swept/deposit-backed by a recall) — inert residue would
    /// otherwise let a later pass misread stale routing. Both peers clear
    /// at the same replicated position. No-op returning `false` on an
    /// out-of-range / completed slot.
    pub fn clear_material_lines(&mut self, flight: FlightId) -> bool {
        if !self.is_active_slot(flight) {
            return false;
        }
        self.material_lines[flight.0 as usize] = Vec::new();
        true
    }

    /// Flips a live `Outbound` flight to `Returning` at an **absolute**
    /// wire-carried `return_tick` — the [`ConstructionEvent::DispatchAborted`]
    /// apply seam (clock-free: the server's react computed the tick; every
    /// peer applies the same value regardless of local drain position).
    /// `false` (no mutation) unless the slot is live and `Outbound`.
    pub fn set_returning(&mut self, flight: FlightId, return_tick: Ticks) -> bool {
        if self.state(flight) != Some(ConstructionFlightState::Outbound) {
            return false;
        }
        let i = flight.0 as usize;
        self.return_ticks[i] = return_tick;
        self.states[i] = ConstructionFlightState::Returning;
        true
    }

    /// Turns a live `Outbound` flight around at `now` (cancel /
    /// dead-ghost orphan): flips it `Returning` with the symmetric
    /// `return_tick = now + (now − dispatch_tick)` — the drone retraces the
    /// distance it has covered — and returns its stamped trip energy for the
    /// server's ledger release (the energy was reserved but never drained: the
    /// drain fires only at a true *arrival*). The pool slot frees at the new
    /// return tick, not here. `None` (no mutation) unless the slot is live and
    /// `Outbound`. A pure function of prior state + `now`, so every peer
    /// applying the identical trigger stays byte-identical.
    pub fn turn_around(&mut self, flight: FlightId, now: Ticks) -> Option<CompactEnergy> {
        if self.state(flight) != Some(ConstructionFlightState::Outbound) {
            return None;
        }
        let i = flight.0 as usize;
        let elapsed = now.wrapping_sub(self.dispatch_ticks[i]);
        self.return_ticks[i] = now.wrapping_add(elapsed);
        self.states[i] = ConstructionFlightState::Returning;
        Some(self.reserved_energy[i])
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
    /// Per-world construction depot (one per world; the pool lives on it).
    depots: BTreeMap<WorldId, ConstructionDepot>,
    /// Per-world in-flight construction flights.
    construction_flights: BTreeMap<WorldId, ConstructionFlightArrays>,
    /// Per-world construction **build time**: ticks the born-config
    /// `Add` is delayed *after* the drone arrives, before the entity
    /// materializes. Set by the spatial-tier
    /// [`GhostOp::SetConstructionBuildTime`](crate::mutation::GhostOp) config op;
    /// the server bridge passes it as the `schedule_server_mutation` delay (clamped
    /// up to the apply floor). A larger build time opens the cancel-of-committed-
    /// `Add` window. **Only non-zero entries are stored** — absent ≡ `0`, so
    /// the per-world hash is invariant (a world that never set a build time and one
    /// reset to `0` are byte-identical).
    construction_build_times: BTreeMap<WorldId, Ticks>,
    /// Per-world construction [`TransportCostConfig`] — the depot→ghost
    /// trip cost/duration knobs, set by the spatial-tier
    /// [`GhostOp::SetConstructionTransportCost`](crate::mutation::GhostOp)
    /// config op. **Only non-default entries are stored** — absent ≡
    /// [`TransportCostConfig::default`], so the per-world hash is invariant
    /// (a world that never set a config and one reset to the default are
    /// byte-identical).
    construction_transport_costs: BTreeMap<WorldId, TransportCostConfig>,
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
            && self.depots.is_empty()
            && self.construction_flights.is_empty()
            && self.construction_build_times.is_empty()
            && self.construction_transport_costs.is_empty()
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

    /// A world's construction depot, or `None` when the world has none
    /// placed. Used by the dispatch gate, the per-world checksum, and the
    /// resync bundle bucketing.
    pub fn world_depot(&self, world: WorldId) -> Option<ConstructionDepot> {
        self.depots.get(&world).copied()
    }

    /// Every placed depot as `(world, anchor segment)`, in ascending
    /// [`WorldId`] order — the deterministic scan for the depot-segment-death
    /// orphan reconcile. Collected (not borrowed) so the caller can remove
    /// depots while iterating.
    pub fn depot_worlds(&self) -> Vec<(WorldId, SegmentId)> {
        self.depots.iter().map(|(w, d)| (*w, d.segment)).collect()
    }

    /// A world's construction [`TransportCostConfig`], defaulting when the
    /// world never set one (absent ≡ default — the normalized storage).
    pub fn world_transport_cost(&self, world: WorldId) -> TransportCostConfig {
        self.construction_transport_costs
            .get(&world)
            .cloned()
            .unwrap_or_default()
    }

    /// A world's *stored* (non-default) construction transport-cost config,
    /// or `None` for the default. The normalized form the per-world checksum
    /// + resync bundle fold (absent ≡ default is the hash-invariance rule).
    pub fn world_transport_cost_stored(&self, world: WorldId) -> Option<TransportCostConfig> {
        self.construction_transport_costs.get(&world).cloned()
    }

    /// Places `world`'s construction depot — the apply of the spatial-tier
    /// `PlaceConstructionDepot` op, on **both** peers (replicated, lockstep).
    /// Returns `false` (no mutation) if the world already has one — one depot
    /// per world; the apply surfaces that as a per-op failure.
    pub fn place_depot(&mut self, world: WorldId, depot: ConstructionDepot) -> bool {
        match self.depots.entry(world) {
            std::collections::btree_map::Entry::Occupied(_) => false,
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(depot);
                true
            }
        }
    }

    /// Removes `world`'s construction depot (the `RemoveConstructionDepot`
    /// apply, or the depot-segment-death orphan reconcile), on **both** peers.
    /// **Drops every in-flight construction flight of the world with it** —
    /// with the depot gone there is no home to return to, and a `Returning`
    /// stub would spuriously decrement a *future* depot's pool at completion.
    /// Returns the removed depot + the dropped flights (ghost / state /
    /// stamped energy) so the caller requeues the live `Outbound` ghosts back
    /// to `Intent` and (server-only) releases the ledger reservations; `None`
    /// if the world has no depot. A pure function of prior state — both peers
    /// applying the identical trigger stay byte-identical.
    pub fn remove_depot(
        &mut self,
        world: WorldId,
    ) -> Option<(ConstructionDepot, Vec<OrphanedConstructionFlight>)> {
        let depot = self.depots.remove(&world)?;
        let mut orphans = Vec::new();
        if let Some(flights) = self.construction_flights.get_mut(&world) {
            for slot in 0..flights.capacity() as u32 {
                let flight = FlightId(slot);
                let (Some(ghost), Some(state), Some(reserved_energy), Some(dispatch_tick)) = (
                    flights.ghost_id(flight),
                    flights.state(flight),
                    flights.reserved_energy(flight),
                    flights.dispatch_tick(flight),
                ) else {
                    continue;
                };
                let material_lines = flights
                    .material_lines(flight)
                    .map(<[MaterialLine]>::to_vec)
                    .unwrap_or_default();
                flights.remove(flight);
                orphans.push(OrphanedConstructionFlight {
                    ghost,
                    state,
                    reserved_energy,
                    dispatch_tick,
                    material_lines,
                });
            }
        }
        Some((depot, orphans))
    }

    /// A world's in-flight construction flights. A cloned
    /// snapshot for the per-world checksum + resync bundle bucketing;
    /// empty for a world with no flights.
    pub fn world_construction_flights(&self, world: WorldId) -> ConstructionFlightArrays {
        self.construction_flights
            .get(&world)
            .cloned()
            .unwrap_or_default()
    }

    /// True iff `flight` in `world` is a live, `Outbound` flight building exactly
    /// `ghost` — the relaxed config-/cancel-lockout predicate. The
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

    /// A world's construction build time in ticks, or `0` when unset.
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
        depot: Option<ConstructionDepot>,
        flights: ConstructionFlightArrays,
        build_time: Ticks,
        transport_cost: Option<TransportCostConfig>,
    ) {
        if queue.is_empty() {
            self.build_queue.remove(&world);
        } else {
            self.build_queue.insert(world, queue);
        }
        match depot {
            Some(depot) => {
                self.depots.insert(world, depot);
            }
            None => {
                self.depots.remove(&world);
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
        // Only non-default transport costs are stored (absent ≡ default).
        match transport_cost {
            Some(cfg) => {
                self.construction_transport_costs.insert(world, cfg);
            }
            None => {
                self.construction_transport_costs.remove(&world);
            }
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
        self.depots.remove(&world);
        self.construction_flights.remove(&world);
        self.construction_build_times.remove(&world);
        self.construction_transport_costs.remove(&world);
    }

    /// Sets `world`'s construction-drone fleet size
    /// ([`ConstructionDronePool::total`] on the depot) — the apply of the
    /// spatial-tier [`GhostOp::SetConstructionCapacity`](crate::mutation::GhostOp)
    /// config op. Preserves `in_flight` (drones already dispatched stay out;
    /// `available()` = `total − in_flight`, saturating). Returns `false` (no
    /// mutation) when the world has **no depot** — capacity is a depot
    /// property; the apply surfaces that as a per-op failure. A pure function
    /// of `count` over replicated state, so server + every client mirror
    /// applying the identical op at the same `apply_at_tick` keep the hashed
    /// pool byte-identical.
    pub fn set_construction_capacity(&mut self, world: WorldId, count: u16) -> bool {
        match self.depots.get_mut(&world) {
            Some(depot) => {
                depot.pool.total = count;
                true
            }
            None => false,
        }
    }

    /// Sets `world`'s construction [`TransportCostConfig`] — the apply of the
    /// spatial-tier [`GhostOp::SetConstructionTransportCost`](crate::mutation::GhostOp)
    /// config op. A default config clears the entry (absent ≡ default,
    /// hash-invariant). Affects only *future* dispatches: in-flight trips
    /// keep their stamped `reserved_energy` + absolute ticks.
    pub fn set_construction_transport_cost(&mut self, world: WorldId, config: TransportCostConfig) {
        if config == TransportCostConfig::default() {
            self.construction_transport_costs.remove(&world);
        } else {
            self.construction_transport_costs.insert(world, config);
        }
    }

    /// Sets `world`'s construction **build time** in ticks — the apply of the
    /// spatial-tier [`GhostOp::SetConstructionBuildTime`](crate::mutation::GhostOp)
    /// config op. `0` clears the entry (absent ≡ `0`, hash-invariant);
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

    /// Dispatches a construction drone to `ghost` in `world`, **server-side**
    /// — the commit half of the decider's skip-scan (the decider walks the
    /// queue in ascending order, skipping ghosts whose power gate fails this
    /// tick, and calls this for each affordable one): removes `ghost` from
    /// the build queue, pushes an `Outbound` [`ConstructionFlightArrays`] row
    /// stamped with the trip's `reserved_energy`, increments the depot pool's
    /// `in_flight`, and returns the flight for the caller to flip the ghost
    /// `Intent → Construction { flight }` + emit `GhostDispatched`. Returns
    /// `None` (no mutation) when the world has no depot with a free drone or
    /// `ghost` is not queued — the decider validated both, so `None` is a
    /// caller bug (debug-asserted there). A pure function of prior state ⇒
    /// byte-identical on a re-run (seq == par).
    pub fn dispatch_ghost(
        &mut self,
        world: WorldId,
        ghost: GhostId,
        dispatch_tick: Ticks,
        arrival_tick: Ticks,
        return_tick: Ticks,
        reserved_energy: CompactEnergy,
    ) -> Option<FlightId> {
        if self
            .depots
            .get(&world)
            .map(|d| d.pool.available())
            .unwrap_or(0)
            == 0
        {
            return None;
        }
        let queue = self.build_queue.get_mut(&world)?;
        let pos = queue.binary_search(&ghost).ok()?;
        queue.remove(pos); // ascending order preserved; it's flying now, not waiting
        if queue.is_empty() {
            self.build_queue.remove(&world);
        }
        let flight = self.construction_flights.entry(world).or_default().push(
            ghost,
            dispatch_tick,
            arrival_tick,
            return_tick,
            reserved_energy,
            ConstructionFlightState::Outbound,
        );
        // The depot exists + has capacity (checked above); the increment can't
        // overflow `available()`'s saturating floor.
        self.depots
            .get_mut(&world)
            .expect("depot checked present above")
            .pool
            .in_flight += 1;
        Some(flight)
    }

    /// Mirror-side application of a broadcast `GhostDispatched`:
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
        reserved_energy: CompactEnergy,
    ) -> FlightId {
        self.remove_build(world, ghost);
        let flight = self.construction_flights.entry(world).or_default().push(
            ghost,
            dispatch_tick,
            arrival_tick,
            return_tick,
            reserved_energy,
            ConstructionFlightState::Outbound,
        );
        // The mirror replays a dispatch the server already gated on this
        // world's depot; a missing depot here means the replicated depot
        // state desynced (the entry-or-default a pool-only mirror used is
        // gone — the pool lives on the depot).
        if let Some(depot) = self.depots.get_mut(&world) {
            depot.pool.in_flight += 1;
        } else {
            debug_assert!(
                false,
                "GhostDispatched mirrored into world {world:?} with no depot — \
                 replicated depot state desynced"
            );
        }
        flight
    }

    /// Turns a still-`Outbound` construction drone around at `now`
    /// (cancel-while-Outbound): the flight flips `Returning` with the
    /// symmetric `return_tick = now + (now − dispatch_tick)` — the drone
    /// retraces the distance it covered, and its pool slot frees at
    /// **landing** (the normal [`Self::advance_flights`] completion), not
    /// here. Returns the flight's stamped trip energy for the server's
    /// ledger release (`None` if the flight is not live-`Outbound`). The
    /// ghost-row teardown is the caller's
    /// ([`SpatialSim::recall_ghost_flight`](crate::SpatialSim::recall_ghost_flight)).
    /// A pure function of prior state ⇒ byte-identical on both peers.
    pub fn turn_around(
        &mut self,
        world: WorldId,
        flight: FlightId,
        now: Ticks,
    ) -> Option<CompactEnergy> {
        self.construction_flights
            .get_mut(&world)?
            .turn_around(flight, now)
    }

    /// A live flight's material-pickup routing lines (cloned; empty for
    /// bill-less / not-yet-stamped / resolved flights or an absent world).
    pub fn flight_material_lines(&self, world: WorldId, flight: FlightId) -> Vec<MaterialLine> {
        self.construction_flights
            .get(&world)
            .and_then(|f| f.material_lines(flight))
            .map(<[MaterialLine]>::to_vec)
            .unwrap_or_default()
    }

    /// Stamps a live flight's material lines (the shared post-wave
    /// dispatch-material helper, both peers). `false` on an absent world /
    /// dead slot.
    pub fn set_flight_material_lines(
        &mut self,
        world: WorldId,
        flight: FlightId,
        lines: Vec<MaterialLine>,
    ) -> bool {
        self.construction_flights
            .get_mut(&world)
            .is_some_and(|f| f.set_material_lines(flight, lines))
    }

    /// Clears a live flight's material lines (they resolved — abort /
    /// recall sweep / deposit-back composed), on **both** peers at the
    /// same replicated position. `false` on an absent world / dead slot.
    pub fn clear_flight_material_lines(&mut self, world: WorldId, flight: FlightId) -> bool {
        self.construction_flights
            .get_mut(&world)
            .is_some_and(|f| f.clear_material_lines(flight))
    }

    /// Flips a live `Outbound` flight to `Returning` at an absolute
    /// wire-carried `return_tick` — the [`ConstructionEvent::DispatchAborted`]
    /// apply seam (see [`ConstructionFlightArrays::set_returning`]).
    pub fn set_flight_returning(
        &mut self,
        world: WorldId,
        flight: FlightId,
        return_tick: Ticks,
    ) -> bool {
        self.construction_flights
            .get_mut(&world)
            .is_some_and(|f| f.set_returning(flight, return_tick))
    }

    /// A live flight's ghost back-reference, or `None`.
    pub fn flight_ghost(&self, world: WorldId, flight: FlightId) -> Option<GhostId> {
        self.construction_flights.get(&world)?.ghost_id(flight)
    }

    /// A live flight's dispatch tick, or `None`.
    pub fn flight_dispatch_tick(&self, world: WorldId, flight: FlightId) -> Option<Ticks> {
        self.construction_flights.get(&world)?.dispatch_tick(flight)
    }

    /// A live flight's return tick, or `None`.
    pub fn flight_return_tick(&self, world: WorldId, flight: FlightId) -> Option<Ticks> {
        self.construction_flights.get(&world)?.return_tick(flight)
    }

    /// A live flight's stamped trip energy, or `None`.
    pub fn flight_reserved_energy(
        &self,
        world: WorldId,
        flight: FlightId,
    ) -> Option<CompactEnergy> {
        self.construction_flights
            .get(&world)?
            .reserved_energy(flight)
    }

    /// Resolves a substrate correlation to the live construction flight
    /// whose material lines own it — the construction half of the
    /// bounce-log routing partition (misses fall through to the
    /// logistics `active_flights` lookup). A linear scan over live
    /// flights' lines, mirroring the logistics react's per-bounce
    /// `active_flights.values().find(..)` (bounces only occur on a
    /// mid-window retype, so the scan is cold). A correlation whose
    /// flight already completed (e.g. a deposit-back re-bouncing at the
    /// landed flight's return tick) misses here and takes the logistics
    /// unknown-flight drop — the identical observational `CargoDropped`,
    /// keyed on the same bounce site.
    pub fn find_material_flight(
        &self,
        correlation: CoreCorrelationId,
    ) -> Option<(WorldId, FlightId)> {
        for (world, flights) in self.construction_flights.iter() {
            for flight in flights.active_flight_ids() {
                if let Some(lines) = flights.material_lines(flight)
                    && lines.iter().any(|l| l.correlation == correlation)
                {
                    return Some((*world, flight));
                }
            }
        }
        None
    }

    /// Advances every world's in-flight construction flights against `current`,
    /// run on **both** peers (ungated): flips an `Outbound`
    /// flight to `Returning` once it reaches the ghost
    /// (`current >= arrival_tick`), and completes a `Returning` flight once it
    /// reaches the depot (`current >= return_tick`) — freeing the drone
    /// (`pool.in_flight -= 1`) and the flight slot. Returns every flight that
    /// **arrived** this tick (flipped `Outbound → Returning`) as a
    /// [`ConstructionArrival`]: the server emits each ghost's born-config
    /// commit-request from it, and **both** peers compose the arrival power
    /// drain from its stamped `reserved_energy` (the client otherwise ignores
    /// it — the state mutations above are the replicated effect). A pure
    /// function of prior state + `current`, so both peers stay
    /// byte-identical.
    pub fn advance_flights(&mut self, current: Ticks) -> Vec<ConstructionArrival> {
        let mut arrived: Vec<ConstructionArrival> = Vec::new();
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
                            arrived.push(ConstructionArrival {
                                world: *world,
                                ghost: flights.ghost_id(flight).expect("active flight has a ghost"),
                                reserved_energy: flights
                                    .reserved_energy(flight)
                                    .expect("active flight has a stamped energy"),
                            });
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
                && let Some(depot) = self.depots.get_mut(world)
            {
                depot.pool.in_flight = depot.pool.in_flight.saturating_sub(completed);
            }
        }
        arrived
    }

    /// Reconciles construction state against segment removal, run on **both**
    /// peers (ungated) right after segment reconcile. `segment_live(seg)` is
    /// `true` iff `seg` is still a live segment in core; both peers apply the
    /// same replicated segment removal, so the cleanup is byte-identical.
    /// Three dispositions:
    ///
    /// * **Queued ghost's segment died** — drop it from the build queue (else
    ///   the dispatch scan could pick a vanished ghost and **stall**).
    /// * **An `Outbound` flight's ghost segment died** — the drone **turns
    ///   around** ([`ConstructionFlightArrays::turn_around`]; the pool slot
    ///   frees at landing), exactly like a cancel: the destination is gone,
    ///   the trip resolves by flying home. Each turned flight is returned
    ///   as an [`OrphanTurnAround`] so the caller releases the **server**
    ///   ledger (mirrors' release is a no-op) and resolves the flight's
    ///   material lines (sweep-or-deposit-back — the recall shape).
    ///   `Returning` flights with a dead ghost fly on unchanged —
    ///   completion never reads the ghost.
    /// * **A depot's segment died** — handled by the caller
    ///   (`SpatialSim::reconcile_construction_orphans`) via
    ///   [`Self::remove_depot`], which needs ghost-row access this
    ///   subsystem-local pass doesn't have.
    pub fn reconcile_orphans(
        &mut self,
        now: Ticks,
        mut segment_live: impl FnMut(SegmentId) -> bool,
    ) -> Vec<OrphanTurnAround> {
        // Intent orphans: drop dead-segment ghosts from each world's queue.
        for queue in self.build_queue.values_mut() {
            queue.retain(|g| segment_live(g.originating_segment()));
        }
        self.build_queue.retain(|_, q| !q.is_empty());
        // Construction orphans: turn dead-ghost Outbound flights around.
        let mut turned: Vec<OrphanTurnAround> = Vec::new();
        for (world, flights) in self.construction_flights.iter_mut() {
            // Index walk (see `advance_flights`): zero-alloc, borrow-conflict-free;
            // `ghost_id()` is `None` for a tombstoned slot.
            for slot in 0..flights.capacity() as u32 {
                let flight = FlightId(slot);
                let Some(ghost) = flights.ghost_id(flight) else {
                    continue;
                };
                if flights.state(flight) == Some(ConstructionFlightState::Outbound)
                    && !segment_live(ghost.originating_segment())
                    && let Some(energy) = flights.turn_around(flight, now)
                {
                    turned.push(OrphanTurnAround {
                        world: *world,
                        flight,
                        energy,
                    });
                }
            }
        }
        turned
    }
}

/// Outcome of `SpatialSim::apply_dispatch_material_effects` — the shared
/// post-wave dispatch-material helper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchMaterialOutcome {
    /// Every bill line reserved + its pickup enqueued; carries the
    /// per-line correlations (the wire values on a mirror — asserted equal
    /// to the local lockstep allocation). Empty for a bill-less ghost.
    Applied(Vec<CoreCorrelationId>),
    /// The dispatch aborted in place (a checked reserve lost the
    /// belt race, or the material link/resolution degraded inside the
    /// dispatch tick): the flight turned around, the ghost fell back to
    /// `Intent` + the build queue — identically on every peer (the same
    /// replicated inputs produce the same failure).
    Aborted,
}

/// One dead-ghost `Outbound` flight [`ConstructionSubsystem::reconcile_orphans`]
/// turned around this tick. The flight row stays live (`Returning`; the
/// pool frees at landing) — the caller reads its `material_lines` off the
/// arrays to run the recall-shaped material resolution, and releases the
/// server power ledger by `energy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanTurnAround {
    /// The flight's world.
    pub world: WorldId,
    /// The turned-around flight (still live, now `Returning`).
    pub flight: FlightId,
    /// The flight's stamped trip energy (server ledger release).
    pub energy: CompactEnergy,
}

/// One construction-flight **arrival** this tick (an `Outbound → Returning`
/// flip at the ghost), reported by [`ConstructionSubsystem::advance_flights`]
/// on both peers: the server emits the ghost's born-config commit-request
/// from it; both peers compose the arrival [`ConstructionPowerDrain`] from
/// the stamped `reserved_energy` + the world's depot row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConstructionArrival {
    /// The flight's world (the depot/pool bucket key).
    pub world: WorldId,
    /// The ghost the flight was building (the commit target).
    pub ghost: GhostId,
    /// The flight's stamped trip energy (the arrival drain amount).
    pub reserved_energy: CompactEnergy,
}
