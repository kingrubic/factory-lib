//! Integration tests for the spatial render projection (drone flights):
//! the Phase-2 publish seam wired through `NetworkedClient`, read back
//! through the services-only [`factory_client::RenderView`].
//!
//! The unit-level publish gating + interpolation math live in
//! `factory-client/src/spatial_render.rs`; these tests pin the *wiring* —
//! that ticking a client publishes the sim-half registry into the projection
//! and that the render read never needs the sim.

use std::sync::Arc;

use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_client::factory_core::world::ConstructionSpec;
use factory_client::factory_spatial::GlobalPosition;
use factory_client::factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode, WorldId,
};
use factory_client::{
    ClientInput, NetworkedClient, RenderTick, construction_flight_position_at, flight_position_at,
};
use factory_drone::{
    ConstructionDepot, ConstructionDronePool, FlightDirection, FlightInfo, GhostSpec, GhostState,
};

/// A flight with far-future leg ticks so no per-tick cleanup sweep removes it
/// during the test; `src` at local `(0,0)`, `dst` at `(100,0)`.
fn flight() -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(0),
        request_id: RequestId::new(0, 0, 0),
        network_id: DroneNetworkId(0),
        src: SlotBankRef::new(SegmentId::new(0, 0), SlotBankId::new(0)),
        dst: SlotBankRef::new(SegmentId::new(1, 0), SlotBankId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 0,
        quantity: 1,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 0,
        dispatch_tick: 1000,
        dst_arrival_tick: 1010,
        return_tick: 1020,
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

fn receive_tick(tick: u32) -> ClientInput {
    ClientInput::ReceiveTick {
        tick,
        segment_mutations_applied: Arc::from([]),
        world_mutations_applied: Arc::from([]),
        world_checksums: Arc::from(Vec::new()),
    }
}

#[test]
fn flight_projection_publishes_on_tick_and_reads_via_render_view() {
    let mut client = NetworkedClient::new_standalone();
    client.spatial_mut().upsert_active_flight(flight());

    // The upsert bumped the sim-half generation but no publish has run yet,
    // so the services-resident projection is still empty.
    assert_eq!(client.render_view().active_flights().count(), 0);

    // A tick runs the Phase-2 publish (post_tick_sync tail) plus the
    // post-sync late-publish.
    let _ = client.process(receive_tick(1));

    let view = client.render_view();
    assert_eq!(view.active_flights().count(), 1);
    let entry = view.active_flight(DroneNetworkId(0), FlightId(0)).unwrap();

    // Interpolate through the public helper: at dispatch the drone sits at src.
    assert_eq!(
        flight_position_at(entry, RenderTick::at_tick(1000)),
        Some(GlobalPosition::at_origin(0, 0)),
    );
    // Mid-outbound, halfway between src and dst.
    assert_eq!(
        flight_position_at(entry, RenderTick::at_tick(1005)),
        Some(GlobalPosition::at_origin(50, 0)),
    );
    // A lookup for an absent flight degrades to None (not a panic).
    assert!(view.active_flight(DroneNetworkId(0), FlightId(7)).is_none());
}

#[test]
fn projection_is_stable_across_idle_ticks() {
    let mut client = NetworkedClient::new_standalone();
    client.spatial_mut().upsert_active_flight(flight());
    let _ = client.process(receive_tick(1));
    assert_eq!(client.render_view().active_flights().count(), 1);

    // Ticks with no flight-registry mutation must not drop or duplicate the
    // projected flight — publish stays generation-gated end-to-end.
    for tick in 2..=5 {
        let _ = client.process(receive_tick(tick));
        assert_eq!(client.render_view().active_flights().count(), 1);
    }
}

#[test]
fn status_flip_then_tick_reflects_in_projection() {
    use factory_drone::FlightStatus;

    let mut client = NetworkedClient::new_standalone();
    client.spatial_mut().upsert_active_flight(flight());
    let _ = client.process(receive_tick(1));

    // Flip the sim-half status, then tick: the projection republishes.
    client.spatial_mut().update_flight_status(
        DroneNetworkId(0),
        FlightId(0),
        FlightStatus::Cancelled,
    );
    let _ = client.process(receive_tick(2));

    let view = client.render_view();
    let entry = view.active_flight(DroneNetworkId(0), FlightId(0)).unwrap();
    assert_eq!(entry.status, FlightStatus::Cancelled);
    // A Cancelled flight interpolates to None (honest-Option contract).
    assert_eq!(flight_position_at(entry, RenderTick::at_tick(1005)), None);
}

// =============================================================================
// Construction flights + ghost projection (GH #208, S2): the Phase-2 publish
// seam + the world-facade observation, read back through `RenderView`.
// =============================================================================

/// A standalone client with one factory segment registered in world 0.
fn client_with_segment() -> (NetworkedClient, WorldId, SegmentId) {
    let mut client = NetworkedClient::new_standalone();
    let world = WorldId(0);
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 30))
        .build_for_world(client.universe(), world);
    let seg_id = client
        .world_mut(world)
        .unwrap()
        .add_segment(segment)
        .unwrap();
    (client, world, seg_id)
}

#[test]
fn ghost_projection_observe_publish_and_read_via_render_view() {
    let (mut client, world, seg) = client_with_segment();
    let coords = GlobalPosition::at_origin(4, 2);
    let (ghost_id, _) = client.spatial_mut().place_ghost(
        world,
        seg,
        GhostSpec::new(ConstructionSpec::FluidNode),
        coords,
    );

    // Unobserved ⇒ no bucket.
    assert!(client.render_view().ghost_render(seg).is_none());

    // Observe via the world facade ⇒ eager populate (drawable before a tick).
    client
        .observation_mut(world)
        .unwrap()
        .observe_segment_ghosts(seg);
    {
        let view = client.render_view();
        let entries = view.ghost_render(seg).expect("observed bucket");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].ghost_id, ghost_id);
        assert_eq!(entries[0].coords, coords);
        assert_eq!(entries[0].state, GhostState::Intent);
    }

    // A tick republishes (generation-gated); still one entry.
    let _ = client.process(receive_tick(1));
    assert_eq!(client.render_view().ghost_render(seg).unwrap().len(), 1);

    // Unobserve via the facade ⇒ bucket gone.
    client
        .observation_mut(world)
        .unwrap()
        .unobserve_segment_ghosts(seg);
    assert!(client.render_view().ghost_render(seg).is_none());
}

#[test]
fn ghost_observation_wrong_world_is_rejected() {
    // The `contains_segment` guard: an observation facade for a non-existent
    // world can't be built, and observing a segment not in the facade's world
    // is a silent no-op.
    let (mut client, _world, _seg) = client_with_segment();
    assert!(
        client.observation_mut(WorldId(9)).is_none(),
        "no facade for a world that doesn't exist",
    );
}

#[test]
fn construction_flight_projection_publishes_and_reads_via_render_view() {
    let (mut client, world, seg) = client_with_segment();
    let depot_coords = GlobalPosition::at_origin(0, 0);
    let ghost_coords = GlobalPosition::at_origin(4, 0);
    {
        let sim = client.spatial_mut();
        // A depot for the origin coords (the dispatch ticks are supplied
        // explicitly, so no transport-cost config is needed).
        assert!(sim.place_construction_depot(
            world,
            ConstructionDepot {
                segment: seg,
                coords: depot_coords,
                pool: ConstructionDronePool {
                    total: 1,
                    in_flight: 0,
                },
                power_buffer: PowerBufferId::NONE,
                power_buffer_generation: PowerBufferGeneration::ZERO,
                material_station: ConstructionDepot::NO_MATERIAL_STATION,
                material_station_generation: 0,
            },
        ));
        let (gid, _) = sim.place_ghost(
            world,
            seg,
            GhostSpec::new(ConstructionSpec::FluidNode),
            ghost_coords,
        );
        // Mirror-apply a dispatch (flight slot 0, ticks 100/110/120).
        sim.mirror_apply_ghost_dispatched(gid, world, FlightId(0), 0, 100, 110, 120);
    }

    // Sim-half registry populated, but no publish has run yet.
    assert_eq!(client.render_view().construction_flights().count(), 0);

    // A tick runs the Phase-2 publish.
    let _ = client.process(receive_tick(1));
    let view = client.render_view();
    let entries: Vec<_> = view.construction_flights().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].origin, depot_coords);
    assert_eq!(entries[0].dest, ghost_coords);

    // Interpolate through the public helper: at dispatch the drone sits at the
    // depot; mid-outbound, halfway toward the ghost.
    assert_eq!(
        construction_flight_position_at(entries[0], RenderTick::at_tick(100)),
        Some(depot_coords),
    );
    assert_eq!(
        construction_flight_position_at(entries[0], RenderTick::at_tick(105)),
        Some(GlobalPosition::at_origin(2, 0)), // halfway from (0,0) to (4,0)
    );
}
