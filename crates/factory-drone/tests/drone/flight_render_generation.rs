//! Sweep-discipline tests for `SpatialSim::flights_render_generation` — the
//! render-only publish cursor a client's Phase-2 render projection is gated
//! on.
//!
//! Every `active_flights` registry mutation MUST bump the counter (a missed
//! bump = a silently stale render projection, the render analog of a missed
//! wake), and every no-op MUST NOT bump (an over-bump only costs a redundant
//! wholesale copy, but pinning the no-op keeps publish event-paced). The six
//! mutation sites are the four registry methods here plus the two resync
//! REPLACE appliers (`apply_spatial_universe_context`, covered in
//! `tests/universe_context.rs`; `apply_spatial_world_bundle`, covered below).

use factory_core::world::Universe;
use factory_drone::{
    ConstructionFlightArrays, FlightDirection, FlightInfo, FlightStatus, SpatialSim,
};
use factory_spatial::{GlobalPosition, WorldCoords};
use factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode,
};

fn flight(flight_id: FlightId) -> FlightInfo {
    FlightInfo {
        flight_id,
        request_id: RequestId::new(0, 0, flight_id.0),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(SegmentId::new(0, 0), SlotBankId::new(0)),
        dst: SlotBankRef::new(SegmentId::new(1, 0), SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 1,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(50, 0),
        energy_cost: 0,
        dispatch_tick: 5,
        dst_arrival_tick: 10,
        return_tick: 20,
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

#[test]
fn upsert_bumps() {
    let mut sim = SpatialSim::new();
    let before = sim.flights_render_generation();
    sim.upsert_active_flight(flight(FlightId(0)));
    assert_ne!(sim.flights_render_generation(), before, "upsert must bump");
}

#[test]
fn status_update_bumps_only_when_found() {
    let mut sim = SpatialSim::new();
    sim.upsert_active_flight(flight(FlightId(0)));

    let before = sim.flights_render_generation();
    let hit = sim.update_flight_status(DroneNetworkId(0), FlightId(0), FlightStatus::Cancelled);
    assert!(hit);
    assert_ne!(
        sim.flights_render_generation(),
        before,
        "status flip on an existing entry must bump",
    );

    // Missing entry ⇒ no mutation ⇒ no bump.
    let before = sim.flights_render_generation();
    let hit = sim.update_flight_status(DroneNetworkId(0), FlightId(9), FlightStatus::Cancelled);
    assert!(!hit);
    assert_eq!(
        sim.flights_render_generation(),
        before,
        "no-op status update must not bump",
    );
}

#[test]
fn remove_bumps_only_when_present() {
    let mut sim = SpatialSim::new();
    sim.upsert_active_flight(flight(FlightId(0)));

    let before = sim.flights_render_generation();
    assert!(
        sim.remove_active_flight(DroneNetworkId(0), FlightId(0))
            .is_some()
    );
    assert_ne!(sim.flights_render_generation(), before, "remove must bump");

    let before = sim.flights_render_generation();
    assert!(
        sim.remove_active_flight(DroneNetworkId(0), FlightId(0))
            .is_none()
    );
    assert_eq!(
        sim.flights_render_generation(),
        before,
        "removing an absent flight must not bump",
    );
}

#[test]
fn cleanup_bumps_only_when_it_removes() {
    let mut sim = SpatialSim::new();
    sim.upsert_active_flight(flight(FlightId(0))); // return_tick = 20

    // Sweep before the flight is due ⇒ nothing removed ⇒ no bump.
    let before = sim.flights_render_generation();
    sim.cleanup_completed_flights(10, 8);
    assert_eq!(
        sim.flights_render_generation(),
        before,
        "a cleanup that removes nothing must not bump",
    );

    // Sweep well past return_tick + margin ⇒ removed ⇒ bump.
    let before = sim.flights_render_generation();
    sim.cleanup_completed_flights(200, 8);
    assert_ne!(
        sim.flights_render_generation(),
        before,
        "a cleanup that removes an entry must bump",
    );
    assert_eq!(sim.active_flights().count(), 0);
}

#[test]
fn world_bundle_replace_bumps() {
    // The second REPLACE site (`apply_spatial_world_bundle`). A minimal
    // per-world bundle carrying one flight, empty everything else — the
    // evict-then-upsert REPLACE must bump the render cursor.
    let mut core = Universe::new_client();
    let world = core.add_world(WorldCoords::default());
    let mut sim = SpatialSim::new_client_mirror();

    let before = sim.flights_render_generation();
    sim.apply_spatial_world_bundle(
        &core,
        world,
        &[],
        vec![factory_drone::ActiveFlight {
            flight: flight(FlightId(0)),
            status: FlightStatus::Active,
        }],
        vec![],
        vec![],
        None,
        ConstructionFlightArrays::default(),
        0,
        None,
    );
    assert_ne!(
        sim.flights_render_generation(),
        before,
        "per-world bundle REPLACE must bump the render cursor",
    );
    assert_eq!(sim.active_flights().count(), 1);
}
