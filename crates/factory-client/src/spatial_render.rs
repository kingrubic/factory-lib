//! Services-resident **render projection** of the spatial addon's sim-half
//! flight registry — the *render half* of the client-addon decomposition.
//!
//! A client addon is a **sim half** (mirror state + tick participation +
//! tag-routed wire ingest, on the sim slot) plus a **render half** (this
//! module): a copy of the render-relevant state that lives on
//! [`ClientServices`](crate::services::ClientServices), under the concurrent
//! wrapper's services `RwLock`, so a renderer reads flights through
//! [`RenderView`](crate::RenderView) **without taking the sim lock** — the
//! same three-phase split the core caches already use.
//!
//! Five laws govern the render half (see `docs/claude/overlay.md` /
//! `docs/claude/addon-architecture.md`):
//! - **placement** — anything a renderer reads lives here on
//!   `ClientServices`; render reads never touch the sim half.
//! - **publish** — [`SpatialRenderState::publish_from`] copies from the sim
//!   half during Phase 2, gated on the sim half's monotonic
//!   [`SpatialSim::flights_render_generation`] so an idle tick copies
//!   nothing (the ghost half additionally runs a bounded, observed-segment
//!   liveness prune each publish — a segment can vanish without bumping any
//!   per-segment cursor). Publish is event-paced, not tick-paced;
//!   interpolation ([`flight_position_at`]) carries motion between events.
//! - **read** — typed [`RenderView`](crate::RenderView) accessors only.
//! - **lifecycle parity** — the projection is a *verbatim copy* of the sim
//!   registry, so it converges with the sim half within one publish; it has
//!   no lifecycle logic of its own (source scrubs stay the sim half's job).
//! - **determinism firewall** — never hashed, saved, or fed back to the sim.
//!
//! Interpolation math is render-only (`f64` lerp rounded to the integer
//! world grid, exactly as the belt cache returns integer distances); the
//! deterministic sim's spatial math stays `Fixed` and never sees any of it.

use std::collections::BTreeMap;

use factory_drone::{
    ActiveFlight, ConstructionFlightRenderEntry, ConstructionFlightRenderStatus, FlightStatus,
    GhostId, GhostSpec, GhostState, SpatialSim,
};
use factory_spatial::{GlobalPosition, LocalCoords, WorldCoords};
use factory_types::{DroneNetworkId, FlightId, SegmentId, Ticks};

use crate::RenderTick;

/// One replicated construction ghost, projected for rendering (GH #208).
/// Built from the sim-half [`GhostArrays`](factory_drone::GhostArrays) row of
/// an **observed** segment (per-segment blanket observation via
/// [`ObservationMut::observe_segment_ghosts`](crate::ObservationMut::observe_segment_ghosts)).
/// Poll it through [`RenderView::ghost_render`](crate::RenderView::ghost_render).
#[derive(Debug, Clone, PartialEq)]
pub struct GhostRenderEntry {
    /// Globally-unique ghost id (embeds the originating segment).
    pub ghost_id: GhostId,
    /// Lifecycle state (`Intent` / `Construction` / `Building`).
    pub state: GhostState,
    /// Where the ghost will be built (the construction drone's target).
    pub coords: GlobalPosition,
    /// The segment the born-config `Add` commits to.
    pub target_segment: SegmentId,
    /// The full born-config spec (target + material bill) — cloned into the
    /// entry at publish (v1; event-paced per segment).
    pub spec: GhostSpec,
}

/// One observed segment's ghost projection bucket: the rendered entries plus
/// the sim-half [`SpatialSim::ghost_render_generation`] cursor they were last
/// rebuilt from (per-segment granularity — a blueprint-paste segment
/// republishes alone).
#[derive(Debug, Default)]
struct GhostSegmentRender {
    entries: Vec<GhostRenderEntry>,
    published_generation: u64,
}

/// The render half of the spatial addon: a services-resident copy of the
/// sim-half [`SpatialSim::active_flights`] registry, republished wholesale
/// on change. Read via [`RenderView`](crate::RenderView).
///
/// Entries are **verbatim [`ActiveFlight`] clones** — no derived fields.
/// Registry entries deliberately outlive their endpoints/worlds (a mirror's
/// flight state converges only through the per-flight cancel wire / margin
/// sweep), so re-deriving anything at publish would read dead segments; a
/// verbatim copy makes publish infallible and fidelity-correct by
/// construction. World filtering is the wire fan-out's + the embedder's job,
/// not this layer's.
#[derive(Debug, Default)]
pub struct SpatialRenderState {
    /// Verbatim clones of the sim-half registry, in its deterministic
    /// `(network_id, flight_id)` order.
    active_flights: Vec<ActiveFlight>,
    /// The [`SpatialSim::flights_render_generation`] value this projection
    /// was last rebuilt from. Equal to the live counter ⇒ nothing changed ⇒
    /// [`Self::publish_from`] is a no-op.
    published_flights_generation: u64,
    /// Verbatim clones of the sim-half construction-flight registry (GH
    /// #208), in `(WorldId, FlightId)` order.
    construction_flights: Vec<ConstructionFlightRenderEntry>,
    /// The [`SpatialSim::construction_render_generation`] cursor
    /// [`Self::construction_flights`] was last rebuilt from.
    published_construction_generation: u64,
    /// Per-**observed**-segment ghost projection buckets (GH #208). A segment
    /// is present as a key iff it is observed for ghosts
    /// ([`Self::observe_segment_ghosts`]); each bucket rebuilds only when its
    /// per-segment [`SpatialSim::ghost_render_generation`] moves. Pruned
    /// unconditionally per publish for segments no longer live.
    ghosts: BTreeMap<SegmentId, GhostSegmentRender>,
}

impl SpatialRenderState {
    /// Generation-gated wholesale republish from the sim half. No-op unless
    /// [`SpatialSim::flights_render_generation`] has moved since the last
    /// publish — so an idle tick leaves the projection `Vec` (pointer and
    /// length) untouched. Called at the tail of Phase-2 `post_tick_sync` and
    /// again as the post-sync late-publish (both under the services-write
    /// window); the gate makes the second call free when nothing changed.
    pub(crate) fn publish_from(&mut self, spatial: &SpatialSim) {
        self.publish_flights_from(spatial);
        self.publish_construction_flights_from(spatial);
        self.publish_ghosts_from(spatial);
    }

    /// Generation-gated wholesale republish of the logistics flight
    /// projection.
    fn publish_flights_from(&mut self, spatial: &SpatialSim) {
        let generation = spatial.flights_render_generation();
        if generation == self.published_flights_generation {
            return;
        }
        self.active_flights.clear();
        self.active_flights
            .extend(spatial.active_flights().cloned());
        self.published_flights_generation = generation;
    }

    /// Generation-gated wholesale republish of the construction-flight
    /// projection (#208) — the exact shape of [`Self::publish_flights_from`].
    fn publish_construction_flights_from(&mut self, spatial: &SpatialSim) {
        let generation = spatial.construction_render_generation();
        if generation == self.published_construction_generation {
            return;
        }
        self.construction_flights.clear();
        self.construction_flights
            .extend(spatial.active_construction_flights().copied());
        self.published_construction_generation = generation;
    }

    /// Publishes the observed segments' ghost projection buckets (#208):
    /// **prune** buckets whose segment is no longer live (unconditional per
    /// pass, a lock-free map probe), then **rebuild** each survivor whose
    /// per-segment [`SpatialSim::ghost_render_generation`] moved (event-paced,
    /// under one segment lock via `with_segment_spatial`). Between events
    /// nothing republishes.
    fn publish_ghosts_from(&mut self, spatial: &SpatialSim) {
        if self.ghosts.is_empty() {
            // No segment is observed for ghosts — nothing to prune or rebuild,
            // so a client that never observes ghosts pays nothing here. (The
            // prune below is unconditional per publish precisely because a
            // segment can vanish without bumping any per-segment cursor.)
            return;
        }
        // Prune dead-segment buckets (a segment that vanished without a
        // generation bump is still pruned here — the removal drops the gen
        // entry, but liveness is authoritative). Bounded by the observed-
        // segment set; the per-segment rebuild below stays generation-gated.
        self.ghosts
            .retain(|&seg, _| spatial.has_segment_spatial(seg));
        // Generation-gated per-segment rebuild.
        for (&seg, bucket) in self.ghosts.iter_mut() {
            let generation = spatial.ghost_render_generation(seg);
            if generation == bucket.published_generation {
                continue;
            }
            spatial.with_segment_spatial(seg, |sp| {
                rebuild_ghost_entries(seg, sp.ghosts(), &mut bucket.entries);
            });
            bucket.published_generation = generation;
        }
    }

    /// Marks `segment` observed for ghosts (blanket, per-segment) and eagerly
    /// rebuilds its bucket from the sim half, so a freshly-observed segment's
    /// ghosts are drawable before the next tick's publish. Idempotent.
    pub(crate) fn observe_segment_ghosts(&mut self, spatial: &SpatialSim, segment: SegmentId) {
        let bucket = self.ghosts.entry(segment).or_default();
        if let Some(()) = spatial.with_segment_spatial(segment, |sp| {
            rebuild_ghost_entries(segment, sp.ghosts(), &mut bucket.entries);
        }) {
            bucket.published_generation = spatial.ghost_render_generation(segment);
        }
    }

    /// Stops observing `segment`'s ghosts (drops its projection bucket).
    pub(crate) fn unobserve_segment_ghosts(&mut self, segment: SegmentId) {
        self.ghosts.remove(&segment);
    }

    /// Iterates every projected flight in the sim half's deterministic
    /// order (correlation-keyed since GH #145's registry re-key).
    pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight> + '_ {
        self.active_flights.iter()
    }

    /// Looks up one projected flight by its `(network_id, flight_id)` pair.
    /// Linear scan — the set is bounded (in-flight drones + a few ticks of
    /// margin), so no index is warranted at v1.
    ///
    /// The pair is NOT unique across a `RemoveDroneNetwork` → re-add: a
    /// still-flying old-network flight and a re-minted network's flight can
    /// share it, and this returns the first (lowest-correlation) match —
    /// render-only ambiguity, tolerated. Callers that must be exact should
    /// match on `flight.request_id` (the unique correlation) instead.
    pub fn active_flight(
        &self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
    ) -> Option<&ActiveFlight> {
        self.active_flights
            .iter()
            .find(|af| af.flight.network_id == network_id && af.flight.flight_id == flight_id)
    }

    /// Iterates every projected in-motion construction flight (#208), in
    /// `(WorldId, FlightId)` order.
    pub fn construction_flights(
        &self,
    ) -> impl Iterator<Item = &ConstructionFlightRenderEntry> + '_ {
        self.construction_flights.iter()
    }

    /// The ghost projection entries for an **observed** `segment`, or `None`
    /// if the segment is not observed for ghosts. Observe via
    /// [`ObservationMut::observe_segment_ghosts`](crate::ObservationMut::observe_segment_ghosts).
    pub fn ghost_render(&self, segment: SegmentId) -> Option<&[GhostRenderEntry]> {
        self.ghosts.get(&segment).map(|b| b.entries.as_slice())
    }
}

/// Rebuilds `out` from an observed segment's live ghost rows (`out` is
/// cleared first). A free fn so both the eager observe path and the
/// generation-gated publish path share the exact collection logic.
fn rebuild_ghost_entries(
    segment: SegmentId,
    ghosts: &factory_drone::GhostArrays,
    out: &mut Vec<GhostRenderEntry>,
) {
    out.clear();
    for sequence in ghosts.active_sequences() {
        let (Some(state), Some(coords), Some(target_segment), Some(spec)) = (
            ghosts.state(sequence),
            ghosts.coords(sequence),
            ghosts.target_segment(sequence),
            ghosts.spec(sequence),
        ) else {
            continue;
        };
        out.push(GhostRenderEntry {
            ghost_id: GhostId::from_segment(segment, sequence),
            state,
            coords,
            target_segment,
            spec: spec.clone(),
        });
    }
}

/// Render-only interpolated position of a drone flight at `rt`, or `None`
/// when the flight is not visibly in motion at that render time.
///
/// - [`FlightStatus::Active`]: `None` before `dispatch_tick`; lerp
///   `src_pos → dst_pos` over `[dispatch_tick, dst_arrival_tick]`; lerp back
///   `dst_pos → src_pos` over `[dst_arrival_tick, return_tick]`; `None` past
///   `return_tick`.
/// - [`FlightStatus::ConvertedReturning`]: the drone flew outbound until the
///   turn-around, then home **over one full leg** (the as-built logistics
///   convert stamps `new_return_tick = convert_tick + travel_ticks`, and the
///   legs are distance-symmetric, so `turn_tick = new_return_tick −
///   (dst_arrival_tick − dispatch_tick)`). Lerp `src → dst` up to `turn_tick`,
///   then turn-point `→ src` over the home leg; `None` outside
///   `[dispatch_tick, new_return_tick]`. (This is a *slower* home leg than a
///   mirror-image retrace — do not conflate it with the construction
///   Option-C symmetric retrace.)
/// - [`FlightStatus::Cancelled`] / [`FlightStatus::DeliveryComplete`]:
///   `None` — the honest-`Option` contract. Fade / collapse visuals are the
///   embedder's presentation from its own last-drawn state, not a position
///   this library invents.
pub fn flight_position_at(flight: &ActiveFlight, rt: RenderTick) -> Option<GlobalPosition> {
    let info = &flight.flight;
    let t = rt.as_f64();
    match flight.status {
        FlightStatus::Active => two_leg_position(
            info.src_pos,
            info.dst_pos,
            info.dispatch_tick,
            info.dst_arrival_tick,
            info.return_tick,
            t,
        ),
        FlightStatus::ConvertedReturning { new_return_tick } => converted_position(
            info.src_pos,
            info.dst_pos,
            info.dispatch_tick,
            info.dst_arrival_tick,
            new_return_tick,
            t,
        ),
        FlightStatus::Cancelled | FlightStatus::DeliveryComplete => None,
    }
}

/// Outbound-then-return interpolation for an in-progress flight (the
/// [`FlightStatus::Active`] shape). `None` outside `[dispatch, return]`.
fn two_leg_position(
    src: GlobalPosition,
    dst: GlobalPosition,
    dispatch: Ticks,
    arrival: Ticks,
    return_tick: Ticks,
    t: f64,
) -> Option<GlobalPosition> {
    if t < dispatch as f64 || t > return_tick as f64 {
        return None;
    }
    if t <= arrival as f64 {
        // Outbound leg: src → dst over [dispatch, arrival].
        let f = leg_fraction(t, dispatch as f64, (arrival - dispatch) as f64);
        Some(lerp_pos(src, dst, f))
    } else {
        // Return leg: dst → src over [arrival, return].
        let f = leg_fraction(t, arrival as f64, (return_tick - arrival) as f64);
        Some(lerp_pos(dst, src, f))
    }
}

/// Turn-around interpolation for a [`FlightStatus::ConvertedReturning`]
/// flight. The drone flew outbound until `turn_tick = new_return_tick − leg`
/// (leg = `arrival − dispatch`), then home from the turn-point to `src` over
/// one full leg. `None` outside `[dispatch, new_return_tick]`.
fn converted_position(
    src: GlobalPosition,
    dst: GlobalPosition,
    dispatch: Ticks,
    arrival: Ticks,
    new_return_tick: Ticks,
    t: f64,
) -> Option<GlobalPosition> {
    if t < dispatch as f64 || t > new_return_tick as f64 {
        return None;
    }
    // Leg via wrapping sub — matches the scheduler's wrapping tick convention
    // (`arrival = dispatch + travel`), so it recovers `travel` even across a
    // u32 tick rollover and never underflow-panics on a malformed entry.
    let leg = arrival.wrapping_sub(dispatch) as f64;
    // turn_tick = new_return_tick − leg (a full one-way leg home). The convert
    // path guarantees new_return_tick ∈ [arrival, return], so turn_tick ∈
    // [dispatch, arrival] and the turn-point sits on the original outbound leg.
    let turn_tick = new_return_tick as f64 - leg;
    if t <= turn_tick {
        // Pre-turn: still outbound along the original leg.
        let f = leg_fraction(t, dispatch as f64, leg);
        Some(lerp_pos(src, dst, f))
    } else {
        // Home leg: turn-point → src over one full leg duration.
        let turn_f = leg_fraction(turn_tick, dispatch as f64, leg);
        let turn_point = lerp_pos(src, dst, turn_f);
        let f = leg_fraction(t, turn_tick, leg);
        Some(lerp_pos(turn_point, src, f))
    }
}

/// Render-only interpolated position of a **construction** drone (GH #208) at
/// `rt`, or `None` when it is not visibly in motion.
///
/// - [`ConstructionFlightRenderStatus::Outbound`]: the dispatched
///   there-and-back — lerp `origin → dest` over `[dispatch, arrival]`, then
///   `dest → origin` over `[arrival, return]`; `None` outside
///   `[dispatch, return]`. (The arrival flip is schedule-derived, so a drone
///   returning after a *normal* arrival is still `Outbound`.)
/// - [`ConstructionFlightRenderStatus::Returning`]: an early turn-around (a
///   pickup-bounce abort or a cancel recall) — the drone retraces
///   **symmetrically** from the turn point `turn = (dispatch + return) / 2`
///   (the construction Option-C shape `return = now + (now − dispatch)`,
///   **distinct** from the logistics one-full-leg-home convert in
///   [`flight_position_at`]). The turn point sits `(turn − dispatch) /
///   (arrival − dispatch)` of the way along `origin → dest` (the original
///   speed); lerp there up to `turn`, then back to `origin` over
///   `[turn, return]`. For a resync-rebuilt *normally*-arrived flight the
///   unchanged `return` makes `turn == arrival`, so this degenerates to the
///   same there-and-back the live `Outbound` entry would draw.
/// - [`ConstructionFlightRenderStatus::Terminated`]: `None` — the depot was
///   torn down; the embedder collapses the trail from its own last-drawn
///   state (the honest-`Option` contract, as for a cancelled logistics
///   flight).
pub fn construction_flight_position_at(
    flight: &ConstructionFlightRenderEntry,
    rt: RenderTick,
) -> Option<GlobalPosition> {
    let t = rt.as_f64();
    match flight.status {
        ConstructionFlightRenderStatus::Outbound => two_leg_position(
            flight.origin,
            flight.dest,
            flight.dispatch_tick,
            flight.arrival_tick,
            flight.return_tick,
            t,
        ),
        ConstructionFlightRenderStatus::Returning => symmetric_retrace_position(
            flight.origin,
            flight.dest,
            flight.dispatch_tick,
            flight.arrival_tick,
            flight.return_tick,
            t,
        ),
        ConstructionFlightRenderStatus::Terminated => None,
    }
}

/// Symmetric early turn-around (the construction `Returning` shape). The drone
/// flew `origin → dest` at the original speed (reaching `dest` at `arrival`),
/// turned around at `turn = (dispatch + return) / 2`, and retraces to `origin`
/// by `return`. `None` outside `[dispatch, return]`.
fn symmetric_retrace_position(
    src: GlobalPosition,
    dst: GlobalPosition,
    dispatch: Ticks,
    arrival: Ticks,
    return_tick: Ticks,
    t: f64,
) -> Option<GlobalPosition> {
    if t < dispatch as f64 || t > return_tick as f64 {
        return None;
    }
    let turn_tick = (dispatch as f64 + return_tick as f64) / 2.0;
    let out_len = arrival.wrapping_sub(dispatch) as f64; // original leg (wrapping-safe, see above)
    if t <= turn_tick {
        // Outbound along the original leg at the original speed.
        let f = leg_fraction(t, dispatch as f64, out_len);
        Some(lerp_pos(src, dst, f))
    } else {
        // Retrace: turn-point → origin over [turn, return].
        let turn_f = leg_fraction(turn_tick, dispatch as f64, out_len);
        let turn_point = lerp_pos(src, dst, turn_f);
        let f = leg_fraction(t, turn_tick, return_tick as f64 - turn_tick);
        Some(lerp_pos(turn_point, src, f))
    }
}

/// Fraction of the way from `start` to `start + len`, clamped to `[0, 1]`. A
/// zero-length leg (degenerate co-located endpoints — the min-1-tick flight
/// floor makes this unreachable for real scheduler flights, but a
/// defensively-constructed entry could hit it) is treated as already
/// arrived (`1.0`), avoiding a division-by-zero `NaN`.
fn leg_fraction(t: f64, start: f64, len: f64) -> f64 {
    if len <= 0.0 {
        return 1.0;
    }
    ((t - start) / len).clamp(0.0, 1.0)
}

/// Component-wise `f64` lerp of two positions, rounded back onto the integer
/// world grid. Render-only — the sim never sees this. World and local frames
/// lerp independently so an inter-world (`Global`) flight still yields a
/// sensible in-between position.
fn lerp_pos(a: GlobalPosition, b: GlobalPosition, f: f64) -> GlobalPosition {
    GlobalPosition {
        world: WorldCoords {
            x: lerp_i32(a.world.x, b.world.x, f),
            y: lerp_i32(a.world.y, b.world.y, f),
            z: lerp_i32(a.world.z, b.world.z, f),
        },
        local: LocalCoords {
            x: lerp_i32(a.local.x, b.local.x, f),
            y: lerp_i32(a.local.y, b.local.y, f),
        },
    }
}

/// Scalar `f64` lerp of two `i32` world coordinates, rounded to nearest.
fn lerp_i32(a: i32, b: i32, f: f64) -> i32 {
    (a as f64 + (b as f64 - a as f64) * f).round() as i32
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_types::{
        PowerBufferGeneration, PowerBufferId, RequestId, SegmentId, SlotBankId, SlotBankRef,
        SlotId, TransportMode,
    };

    /// A flight with `src` at local `(0,0)` and `dst` at local `(100,0)`,
    /// leg times `dispatch=100`, `dst_arrival=110`, `return=120` (a
    /// symmetric 10-tick leg each way). Only the position/tick/status
    /// fields matter to `flight_position_at`; the rest are inert.
    fn base_flight() -> FlightInfo {
        FlightInfo {
            flight_id: FlightId(0),
            request_id: RequestId::new(0, 0, 0),
            network_id: DroneNetworkId(0),
            src: SlotBankRef::new(SegmentId::new(0, 0), SlotBankId(0)),
            dst: SlotBankRef::new(SegmentId::new(1, 0), SlotBankId(0)),
            direction: FlightDirection::Push,
            transport_mode: TransportMode::Local,
            item_type: 0,
            quantity: 1,
            src_slot: SlotId(0),
            dst_slot: SlotId(0),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(100, 0),
            energy_cost: 0,
            dispatch_tick: 100,
            dst_arrival_tick: 110,
            return_tick: 120,
            power_source: PowerBufferId::NONE,
            power_source_generation: PowerBufferGeneration::ZERO,
        }
    }

    fn active(flight: FlightInfo) -> ActiveFlight {
        ActiveFlight {
            flight,
            status: FlightStatus::Active,
        }
    }

    fn pos_at(af: &ActiveFlight, tick: Ticks) -> Option<GlobalPosition> {
        flight_position_at(af, RenderTick::at_tick(tick))
    }

    // === Interpolation: Active ===

    #[test]
    fn active_boundary_ticks_hit_endpoints() {
        let af = active(base_flight());
        // dispatch → src, dst_arrival → dst, return → src.
        assert_eq!(pos_at(&af, 100), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(pos_at(&af, 110), Some(GlobalPosition::at_origin(100, 0)));
        assert_eq!(pos_at(&af, 120), Some(GlobalPosition::at_origin(0, 0)));
    }

    #[test]
    fn active_mid_leg_lerps() {
        let af = active(base_flight());
        // Outbound midpoint (tick 105) and return midpoint (tick 115).
        assert_eq!(pos_at(&af, 105), Some(GlobalPosition::at_origin(50, 0)));
        assert_eq!(pos_at(&af, 115), Some(GlobalPosition::at_origin(50, 0)));
    }

    #[test]
    fn active_sub_tick_fraction_is_honored() {
        let af = active(base_flight());
        // tick 105 + 0.5 fraction ⇒ 55% along the outbound leg ⇒ x = 55.
        let p = flight_position_at(&af, RenderTick::new(105, 0.5));
        assert_eq!(p, Some(GlobalPosition::at_origin(55, 0)));
    }

    #[test]
    fn active_outside_window_is_none() {
        let af = active(base_flight());
        assert_eq!(pos_at(&af, 99), None); // before dispatch
        assert_eq!(pos_at(&af, 121), None); // after return
    }

    #[test]
    fn cancelled_and_complete_are_none() {
        let mut af = active(base_flight());
        af.status = FlightStatus::Cancelled;
        assert_eq!(pos_at(&af, 105), None);
        af.status = FlightStatus::DeliveryComplete;
        assert_eq!(pos_at(&af, 115), None);
    }

    // === Interpolation: ConvertedReturning ===

    #[test]
    fn converted_returning_turn_tick_derivation() {
        // Convert at tick 102 (early, near src) so the two candidate
        // turn-tick formulas DIVERGE — pinning the correct one:
        //   as-built logistics: new_return_tick = convert_tick + leg
        //     = 102 + 10 = 112, so turn_tick = new_return_tick − leg = 102,
        //     turn-point = 20% along src→dst = (20, 0).
        //   (the WRONG construction-retrace formula (dispatch+new_return)/2
        //     = 106 would place the turn-point at (60, 0) — this test rejects
        //     it.)
        let mut af = active(base_flight());
        af.status = FlightStatus::ConvertedReturning {
            new_return_tick: 112,
        };

        // Pre-turn: still outbound along the original leg.
        assert_eq!(pos_at(&af, 100), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(pos_at(&af, 101), Some(GlobalPosition::at_origin(10, 0)));
        // The turn-point at turn_tick = 102 — the discriminating assertion.
        assert_eq!(pos_at(&af, 102), Some(GlobalPosition::at_origin(20, 0)));
        // Home leg turn-point (20,0) → src (0,0) over [102, 112].
        assert_eq!(pos_at(&af, 107), Some(GlobalPosition::at_origin(10, 0)));
        assert_eq!(pos_at(&af, 112), Some(GlobalPosition::at_origin(0, 0)));
        // Outside [dispatch, new_return_tick] → None (never draws past home).
        assert_eq!(pos_at(&af, 99), None);
        assert_eq!(pos_at(&af, 113), None);
    }

    #[test]
    fn converted_returning_is_continuous_at_turn() {
        // Convert exactly at the outbound midpoint: turn-point == (50,0),
        // and both the last outbound sample and the first home sample agree.
        let mut af = active(base_flight());
        af.status = FlightStatus::ConvertedReturning {
            new_return_tick: 115, // convert_tick 105 + leg 10
        };
        assert_eq!(pos_at(&af, 105), Some(GlobalPosition::at_origin(50, 0)));
        // Home leg midpoint [105,115] → halfway from (50,0) to (0,0).
        assert_eq!(pos_at(&af, 110), Some(GlobalPosition::at_origin(25, 0)));
        assert_eq!(pos_at(&af, 115), Some(GlobalPosition::at_origin(0, 0)));
    }

    // === Publish gating ===

    #[test]
    fn publish_reflects_dispatch() {
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim);
        assert_eq!(state.active_flights().count(), 1);
    }

    #[test]
    fn publish_reflects_status_transitions() {
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim);

        for status in [
            FlightStatus::ConvertedReturning {
                new_return_tick: 115,
            },
            FlightStatus::Cancelled,
            FlightStatus::DeliveryComplete,
        ] {
            sim.update_flight_status(base_flight().request_id, status);
            state.publish_from(&sim);
            let entry = state.active_flight(DroneNetworkId(0), FlightId(0)).unwrap();
            assert_eq!(
                entry.status, status,
                "projection must reflect the status flip"
            );
        }
    }

    #[test]
    fn publish_reflects_cleanup_removal() {
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight()); // return_tick = 120
        state.publish_from(&sim);
        assert_eq!(state.active_flights().count(), 1);

        // Sweep well past return_tick + margin.
        sim.cleanup_completed_flights(200, 8);
        state.publish_from(&sim);
        assert_eq!(state.active_flights().count(), 0);
    }

    #[test]
    fn idle_publish_is_generation_gated_noop() {
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim);
        assert_eq!(state.active_flights.len(), 1);

        // Literal no-op: a second publish with no intervening mutation leaves
        // the projection Vec's allocation and length untouched.
        let ptr = state.active_flights.as_ptr();
        let len = state.active_flights.len();
        state.publish_from(&sim);
        assert_eq!(
            state.active_flights.as_ptr(),
            ptr,
            "idle publish reallocated"
        );
        assert_eq!(state.active_flights.len(), len);

        // Discriminating: manually desync the projection, then publish with
        // the SAME generation. A broken (ungated) publish would rebuild the
        // entry; the generation gate must leave the desync in place.
        state.active_flights.clear();
        state.publish_from(&sim);
        assert!(
            state.active_flights.is_empty(),
            "generation-gated publish rebuilt with an unchanged cursor",
        );
    }

    #[test]
    fn late_publish_catches_post_primary_mutation() {
        // Models the late-publish mechanism: a primary publish, then a
        // sim-half mutation (the ghost-teardown analog), then a second
        // generation-gated publish that must catch it.
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim); // primary
        assert_eq!(state.active_flights().count(), 1);

        let mut second = base_flight();
        second.flight_id = FlightId(1);
        // Distinct `request_id` — the `active_flights` registry key since GH
        // #145 (varying only `flight_id` would collide onto the same entry).
        second.request_id = RequestId::new(0, 0, 1);
        sim.upsert_active_flight(second); // mutation "after" the primary publish
        state.publish_from(&sim); // late-publish
        assert_eq!(state.active_flights().count(), 2);
    }

    #[test]
    fn active_flight_lookup() {
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim);
        assert!(
            state
                .active_flight(DroneNetworkId(0), FlightId(0))
                .is_some()
        );
        assert!(
            state
                .active_flight(DroneNetworkId(0), FlightId(9))
                .is_none()
        );
        assert!(
            state
                .active_flight(DroneNetworkId(9), FlightId(0))
                .is_none()
        );
    }

    // === Resync REPLACE: wholesale rebuild ===

    /// A universe-context resync REPLACEs the sim-half `active_flights`
    /// registry and bumps `flights_render_generation`; the next publish
    /// rebuilds the projection wholesale from the rehydrated registry, so a
    /// late-joining client's render half rides the sim half's existing resync.
    /// A second resync carrying a different flight set proves the
    /// rebuild is *wholesale* — the prior session's entry is gone, not merged.
    #[test]
    fn resync_universe_context_replace_wholesale_rebuilds() {
        use factory_core::world::Universe;

        let server_universe = Universe::new();
        let mut state = SpatialRenderState::default();
        let mut mirror = SpatialSim::new_client_mirror();

        // Session 1 resync: a context carrying flight 0.
        let mut server1 = SpatialSim::new();
        server1.upsert_active_flight(base_flight()); // flight_id 0
        mirror.apply_spatial_universe_context(server1.spatial_universe_context(&server_universe));
        state.publish_from(&mirror);
        assert!(
            state
                .active_flight(DroneNetworkId(0), FlightId(0))
                .is_some(),
            "the first resync's flight rebuilds the projection",
        );
        assert_eq!(state.active_flights().count(), 1);

        // Session 2 resync: a context carrying flight 1 instead — a wholesale
        // REPLACE of the sim-half registry.
        let mut server2 = SpatialSim::new();
        let mut f1 = base_flight();
        f1.flight_id = FlightId(1);
        server2.upsert_active_flight(f1);
        mirror.apply_spatial_universe_context(server2.spatial_universe_context(&server_universe));
        state.publish_from(&mirror);
        assert!(
            state
                .active_flight(DroneNetworkId(0), FlightId(0))
                .is_none(),
            "prior-session flight gone after the wholesale REPLACE",
        );
        assert!(
            state
                .active_flight(DroneNetworkId(0), FlightId(1))
                .is_some(),
            "the resynced flight is present",
        );
        assert_eq!(state.active_flights().count(), 1);
    }

    // === Construction-flight interpolation (#208) ===

    use factory_core::world::ConstructionSpec;
    use factory_types::WorldId;

    /// A construction entry with `origin` at `(0,0)`, `dest` at `(100,0)`,
    /// and the given schedule/status. Only the position/tick/status fields
    /// matter to `construction_flight_position_at`.
    fn c_entry(
        status: ConstructionFlightRenderStatus,
        dispatch: Ticks,
        arrival: Ticks,
        return_tick: Ticks,
    ) -> ConstructionFlightRenderEntry {
        ConstructionFlightRenderEntry {
            ghost_id: GhostId::new(0, 0, 0),
            origin: GlobalPosition::at_origin(0, 0),
            dest: GlobalPosition::at_origin(100, 0),
            dispatch_tick: dispatch,
            arrival_tick: arrival,
            return_tick,
            status,
        }
    }

    fn c_pos(entry: &ConstructionFlightRenderEntry, tick: Ticks) -> Option<GlobalPosition> {
        construction_flight_position_at(entry, RenderTick::at_tick(tick))
    }

    #[test]
    fn construction_outbound_there_and_back() {
        // dispatch 100 → arrival 110 → return 120 (symmetric 10-tick legs).
        let e = c_entry(ConstructionFlightRenderStatus::Outbound, 100, 110, 120);
        assert_eq!(c_pos(&e, 100), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(c_pos(&e, 105), Some(GlobalPosition::at_origin(50, 0)));
        assert_eq!(c_pos(&e, 110), Some(GlobalPosition::at_origin(100, 0)));
        assert_eq!(c_pos(&e, 115), Some(GlobalPosition::at_origin(50, 0)));
        assert_eq!(c_pos(&e, 120), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(c_pos(&e, 99), None); // before dispatch
        assert_eq!(c_pos(&e, 121), None); // after return
    }

    #[test]
    fn construction_returning_early_symmetric_retrace() {
        // Early turn-around: dispatch 0, original arrival 40 (never reached),
        // re-stamped return 20 ⇒ turn = (0+20)/2 = 10, turn-point 25% of the
        // way (10/40) along origin→dest (40,0) = (10,0), retraced to origin
        // by 20. `dest` at (40,0) so every sampled tick lands on an integer.
        let e = ConstructionFlightRenderEntry {
            ghost_id: GhostId::new(0, 0, 0),
            origin: GlobalPosition::at_origin(0, 0),
            dest: GlobalPosition::at_origin(40, 0),
            dispatch_tick: 0,
            arrival_tick: 40,
            return_tick: 20,
            status: ConstructionFlightRenderStatus::Returning,
        };
        assert_eq!(c_pos(&e, 0), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(c_pos(&e, 5), Some(GlobalPosition::at_origin(5, 0))); // outbound 12.5%
        assert_eq!(c_pos(&e, 10), Some(GlobalPosition::at_origin(10, 0))); // the turn
        assert_eq!(c_pos(&e, 15), Some(GlobalPosition::at_origin(5, 0))); // home halfway
        assert_eq!(c_pos(&e, 20), Some(GlobalPosition::at_origin(0, 0)));
        assert_eq!(c_pos(&e, 21), None); // never draws past home
    }

    #[test]
    fn construction_returning_normal_arrival_equals_outbound() {
        // A resync rebuild maps a normally-arrived sim flight to render
        // `Returning`; with the unchanged `return = 2*arrival − dispatch`
        // the symmetric turn falls exactly at `arrival`, so the path matches
        // the live `Outbound` there-and-back.
        let ret = c_entry(ConstructionFlightRenderStatus::Returning, 100, 110, 120);
        let out = c_entry(ConstructionFlightRenderStatus::Outbound, 100, 110, 120);
        for t in [100, 105, 110, 115, 120] {
            assert_eq!(c_pos(&ret, t), c_pos(&out, t), "mismatch at tick {t}");
        }
    }

    #[test]
    fn construction_terminated_is_none() {
        let e = c_entry(ConstructionFlightRenderStatus::Terminated, 100, 110, 120);
        assert_eq!(c_pos(&e, 100), None);
        assert_eq!(c_pos(&e, 110), None);
        assert_eq!(c_pos(&e, 115), None);
    }

    // === Ghost projection: observation gate + per-segment publish ===

    fn ghost_spec() -> GhostSpec {
        GhostSpec::new(ConstructionSpec::FluidNode)
    }

    /// Places a ghost on `segment` of a bare server sim (`place_ghost` seeds
    /// the segment spatial state), returning the sim + the ghost id.
    fn sim_with_ghost(segment: SegmentId, coords: GlobalPosition) -> (SpatialSim, GhostId) {
        let mut sim = SpatialSim::new();
        let (ghost_id, _) = sim.place_ghost(WorldId(0), segment, ghost_spec(), coords);
        (sim, ghost_id)
    }

    #[test]
    fn observe_populates_ghost_bucket() {
        let seg = SegmentId::new(0, 0);
        let (sim, ghost_id) = sim_with_ghost(seg, GlobalPosition::at_origin(7, 3));
        let mut state = SpatialRenderState::default();

        // Unobserved ⇒ no bucket.
        assert!(state.ghost_render(seg).is_none());

        // Observe ⇒ eager populate with the full row (spec / coords / state).
        state.observe_segment_ghosts(&sim, seg);
        let entries = state.ghost_render(seg).expect("observed bucket");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].ghost_id, ghost_id);
        assert_eq!(entries[0].coords, GlobalPosition::at_origin(7, 3));
        assert_eq!(entries[0].state, GhostState::Intent);
        assert_eq!(entries[0].spec, ghost_spec());
    }

    #[test]
    fn unobserve_drops_ghost_bucket() {
        let seg = SegmentId::new(0, 0);
        let (sim, _) = sim_with_ghost(seg, GlobalPosition::at_origin(0, 0));
        let mut state = SpatialRenderState::default();
        state.observe_segment_ghosts(&sim, seg);
        assert!(state.ghost_render(seg).is_some());
        state.unobserve_segment_ghosts(seg);
        assert!(state.ghost_render(seg).is_none());
    }

    #[test]
    fn ghost_publish_is_generation_gated() {
        let seg = SegmentId::new(0, 0);
        let (mut sim, _) = sim_with_ghost(seg, GlobalPosition::at_origin(0, 0));
        let mut state = SpatialRenderState::default();
        state.observe_segment_ghosts(&sim, seg);
        assert_eq!(state.ghost_render(seg).unwrap().len(), 1);

        // A second ghost bumps the segment's cursor; publish rebuilds.
        sim.place_ghost(
            WorldId(0),
            seg,
            ghost_spec(),
            GlobalPosition::at_origin(1, 1),
        );
        state.publish_from(&sim);
        assert_eq!(state.ghost_render(seg).unwrap().len(), 2);

        // Discriminating: an idle publish with the SAME cursor must not
        // rebuild. Desync the bucket by hand, publish, and confirm the gate
        // leaves the desync in place.
        state.ghosts.get_mut(&seg).unwrap().entries.clear();
        state.publish_from(&sim);
        assert!(
            state.ghost_render(seg).unwrap().is_empty(),
            "generation-gated ghost publish rebuilt with an unchanged cursor",
        );
    }

    #[test]
    fn ghost_publish_is_per_segment_isolated() {
        let seg_a = SegmentId::new(0, 0);
        let seg_b = SegmentId::new(1, 0);
        let (mut sim, _) = sim_with_ghost(seg_a, GlobalPosition::at_origin(0, 0));
        sim.place_ghost(
            WorldId(0),
            seg_b,
            ghost_spec(),
            GlobalPosition::at_origin(9, 9),
        );

        let mut state = SpatialRenderState::default();
        state.observe_segment_ghosts(&sim, seg_a);
        state.observe_segment_ghosts(&sim, seg_b);

        // Mutating segment A must not move segment B's cursor (isolation).
        let b_gen_before = sim.ghost_render_generation(seg_b);
        sim.place_ghost(
            WorldId(0),
            seg_a,
            ghost_spec(),
            GlobalPosition::at_origin(2, 2),
        );
        assert_eq!(
            sim.ghost_render_generation(seg_b),
            b_gen_before,
            "a ghost mutation in A bumped B's per-segment cursor",
        );

        state.publish_from(&sim);
        assert_eq!(state.ghost_render(seg_a).unwrap().len(), 2, "A rebuilt");
        assert_eq!(state.ghost_render(seg_b).unwrap().len(), 1, "B untouched");
    }
}
