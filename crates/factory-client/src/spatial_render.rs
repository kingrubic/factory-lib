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
//!   [`SpatialSim::flights_render_generation`] so an idle tick republishes
//!   nothing. Publish is event-paced, not tick-paced; interpolation
//!   ([`flight_position_at`]) carries motion between events.
//! - **read** — typed [`RenderView`](crate::RenderView) accessors only.
//! - **lifecycle parity** — the projection is a *verbatim copy* of the sim
//!   registry, so it converges with the sim half within one publish; it has
//!   no lifecycle logic of its own (source scrubs stay the sim half's job).
//! - **determinism firewall** — never hashed, saved, or fed back to the sim.
//!
//! Interpolation math is render-only (`f64` lerp rounded to the integer
//! world grid, exactly as the belt cache returns integer distances); the
//! deterministic sim's spatial math stays `Fixed` and never sees any of it.

use factory_drone::{ActiveFlight, FlightStatus, SpatialSim};
use factory_spatial::{GlobalPosition, LocalCoords, WorldCoords};
use factory_types::{DroneNetworkId, FlightId, Ticks};

use crate::RenderTick;

/// The render half of the spatial addon: a services-resident copy of the
/// sim-half [`SpatialSim::active_flights`] registry, republished wholesale
/// on change (D3/D4). Read via [`RenderView`](crate::RenderView).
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
}

impl SpatialRenderState {
    /// Generation-gated wholesale republish from the sim half. No-op unless
    /// [`SpatialSim::flights_render_generation`] has moved since the last
    /// publish — so an idle tick leaves the projection `Vec` (pointer and
    /// length) untouched. Called at the tail of Phase-2 `post_tick_sync` and
    /// again as the post-sync late-publish (both under the services-write
    /// window); the gate makes the second call free when nothing changed.
    pub(crate) fn publish_from(&mut self, spatial: &SpatialSim) {
        let generation = spatial.flights_render_generation();
        if generation == self.published_flights_generation {
            return;
        }
        self.active_flights.clear();
        self.active_flights
            .extend(spatial.active_flights().cloned());
        self.published_flights_generation = generation;
    }

    /// Iterates every projected flight in the sim half's deterministic
    /// `(network_id, flight_id)` order.
    pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight> + '_ {
        self.active_flights.iter()
    }

    /// Looks up one projected flight by its `(network_id, flight_id)` key.
    /// Linear scan — the set is bounded (in-flight drones + a few ticks of
    /// margin), so no index is warranted at v1.
    pub fn active_flight(
        &self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
    ) -> Option<&ActiveFlight> {
        self.active_flights
            .iter()
            .find(|af| af.flight.network_id == network_id && af.flight.flight_id == flight_id)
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
    let leg = (arrival - dispatch) as f64;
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

    // === Interpolation: ConvertedReturning (the D4 VERIFY item) ===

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
            sim.update_flight_status(DroneNetworkId(0), FlightId(0), status);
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
        // Models the S1 late-publish mechanism: a primary publish, then a
        // sim-half mutation (the S2 ghost-teardown analog), then a second
        // generation-gated publish that must catch it.
        let mut sim = SpatialSim::new();
        let mut state = SpatialRenderState::default();
        sim.upsert_active_flight(base_flight());
        state.publish_from(&sim); // primary
        assert_eq!(state.active_flights().count(), 1);

        let mut second = base_flight();
        second.flight_id = FlightId(1);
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
}
