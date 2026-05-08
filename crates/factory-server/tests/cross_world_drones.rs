//! Cross-world drone broadcast (Phase 2 of multi-world rollout).
//!
//! `factory-server` builds `SendTick.incoming_flights` for each client by
//! projecting active outbound `TransportMode::Global` flights from
//! universe-scoped drone networks. This test pins down the projection logic:
//! a client assigned to the destination world sees the in-flight delivery,
//! a client assigned to the source world does not.

use std::sync::Arc;

use factory_core::drone::{FlightRequest, StationConfig, StationSlotConfig};
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::{StationSpec, Universe};
use factory_protocol::{ClientId, DroneFlightSchedule};
use factory_server::{ClientHandle, DedicatedServer, ServerInput, ServerOutput};
use factory_types::{
    DroneNetworkId, RequestId, SegmentId, SlotLimitConfigId, StationRef, StationSlotId,
    TransportMode, WorldCoords, WorldId,
};

const ITEM_X: factory_types::ItemType = 1;

/// Test sugar mirroring the helper in `tests/modes.rs`. Post-PR-E
/// boot is `ClientConnected` + per-world `ClientSubscribeWorld`.
///
/// Phase 1 close-out 0A: this file's tests rely on disjoint partial-world
/// subscriptions, which the protocol path now rejects. Use
/// `force_subscribe_client_to_worlds_phase_1_test_bypass` to set up
/// state directly until Phase 1.5 lifts the guard.
fn register_client(server: &mut DedicatedServer, client: ClientHandle, worlds: &[WorldId]) {
    let _ = server.process(ServerInput::ClientConnected { client });
    server.force_subscribe_client_to_worlds_phase_1_test_bypass(client, worlds);
}

/// Build a 2-world universe with one segment + station per world, plus a single
/// universe-scoped drone network. Synthesizes one in-air `TransportMode::Global`
/// flight from `seg_a`'s station to `seg_b`'s station with arrival far in the
/// future so neither tick advances it past Outbound.
fn setup_universe_with_in_flight_global() -> (
    Universe,
    WorldId,
    WorldId,
    SegmentId,
    SegmentId,
    StationRef,
    StationRef,
    DroneNetworkId,
) {
    let mut universe = Universe::new_sequential();
    let world_a = universe.add_world(factory_types::WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::default());

    let drone_net = universe.add_drone_network();
    let slot_cfg = SlotLimitConfigId(0);

    // Build a segment with a single demand/supply station per world. The
    // station's coordinates aren't important for this test — only that
    // `StationRef::segment` matches the segment-to-world routing.
    let seg_a = build_segment_with_station(&universe, world_a, drone_net, slot_cfg, true);
    let seg_a_id = universe.add_segment(world_a, seg_a).unwrap();
    let seg_b = build_segment_with_station(&universe, world_b, drone_net, slot_cfg, false);
    let seg_b_id = universe.add_segment(world_b, seg_b).unwrap();

    let station_a = StationRef::new(seg_a_id, factory_types::StationId(0));
    let station_b = StationRef::new(seg_b_id, factory_types::StationId(0));

    // Synthesize a single global outbound flight with arrival far in the
    // future so per-tick `advance_flights` won't promote it.
    let arrival_tick = universe.current_tick().saturating_add(1_000);
    let travel_ticks = 100;
    let (_id, network_arc) = universe
        .drone_networks_iter()
        .next()
        .expect("just-added drone network must exist");
    let network_arc: Arc<_> = Arc::clone(network_arc);
    {
        let mut net = network_arc.lock().unwrap();
        net.flight_arrays_mut().start_flight(FlightRequest {
            request_id: RequestId::from_segment(seg_a_id, 1),
            owner_station: station_a,
            from_station: station_a,
            to_station: station_b,
            item_type: ITEM_X,
            quantity: 7,
            source_slot: StationSlotId(0),
            dest_slot: StationSlotId(0),
            arrival_tick,
            travel_ticks,
            network_id: drone_net,
            transport_mode: TransportMode::Global,
        });
    }

    (
        universe, world_a, world_b, seg_a_id, seg_b_id, station_a, station_b, drone_net,
    )
}

/// Builds a minimal segment with one drone station. `is_supply` toggles the
/// slot mode so the station has a typed slot for `start_flight` to reference.
fn build_segment_with_station(
    universe: &Universe,
    world_id: WorldId,
    drone_net: DroneNetworkId,
    slot_cfg: SlotLimitConfigId,
    is_supply: bool,
) -> factory_core::world::segment::Segment {
    let coords = factory_types::GlobalPosition::new(
        WorldCoords::default(),
        factory_types::LocalCoords::new(0, 0),
    );

    let slot = if is_supply {
        StationSlotConfig::supply(ITEM_X, 100, true)
    } else {
        StationSlotConfig::demand(ITEM_X, 100)
    };
    let cfg = StationConfig::new(vec![slot], slot_cfg);

    let mut seg = SegmentBuilder::new().build_for_world(universe, world_id);
    let mut mutation = seg.begin_mutation();
    mutation.add_station(StationSpec {
        config: cfg,
        coordinates: coords,
        network_id: drone_net,
        power_network_id: None,
    });
    mutation.commit_default().unwrap();
    seg
}

fn dispatched_for(client: ClientHandle, outputs: &[ServerOutput]) -> Vec<DroneFlightSchedule> {
    for out in outputs {
        if let ServerOutput::SendTick {
            client: c,
            incoming_flights,
            ..
        } = out
            && *c == client
        {
            return incoming_flights.clone();
        }
    }
    Vec::new()
}

#[test]
fn dest_client_sees_cross_world_flight_source_does_not() {
    let (universe, world_a, world_b, _seg_a_id, seg_b_id, station_a, station_b, _drone_net) =
        setup_universe_with_in_flight_global();

    let mut server = DedicatedServer::new(universe);
    let client_a = ClientHandle(1);
    let client_b = ClientHandle(2);

    // Connect + subscribe each client to its world (welcome side
    // effects are immaterial for the projection logic this test
    // exercises).
    register_client(&mut server, client_a, &[world_a]);
    register_client(&mut server, client_b, &[world_b]);

    let outputs = server.force_tick();

    let a_flights = dispatched_for(client_a, &outputs);
    let b_flights = dispatched_for(client_b, &outputs);

    assert!(
        a_flights.is_empty(),
        "client assigned to source world should not receive cross-world inbound flights, \
         got {} flights",
        a_flights.len()
    );
    assert_eq!(
        b_flights.len(),
        1,
        "client assigned to destination world must receive the cross-world flight, \
         got {} flights",
        b_flights.len()
    );
    let f = &b_flights[0];
    assert_eq!(f.origin_station, station_a);
    assert_eq!(f.destination_station, station_b);
    assert_eq!(f.cargo_item, ITEM_X);
    assert_eq!(f.cargo_count, 7);
    assert_eq!(f.destination_station.segment, seg_b_id);
    assert_eq!(f.arrival_tick - f.departure_tick, 100);
}

#[test]
fn empty_when_no_drone_networks() {
    // Sanity: a universe with 2 worlds but no drone networks must produce
    // empty `incoming_flights` for every client.
    let mut universe = Universe::new_sequential();
    let world_a = universe.add_world(factory_types::WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::default());
    let seg_a = SegmentBuilder::new().build_for_world(&universe, world_a);
    let seg_b = SegmentBuilder::new().build_for_world(&universe, world_b);
    universe.add_segment(world_a, seg_a).unwrap();
    universe.add_segment(world_b, seg_b).unwrap();

    let mut server = DedicatedServer::new(universe);
    register_client(&mut server, ClientHandle(1), &[world_a]);
    register_client(&mut server, ClientHandle(2), &[world_b]);

    let outputs = server.force_tick();

    for ch in [ClientHandle(1), ClientHandle(2)] {
        assert!(
            dispatched_for(ch, &outputs).is_empty(),
            "client {:?} should have no incoming flights when no drone networks exist",
            ch
        );
    }
}

// ClientId import is needed downstream by some test scaffolding; suppress the
// unused-import lint without removing it so future expansion is one-line.
#[allow(dead_code)]
const _: Option<ClientId> = None;
