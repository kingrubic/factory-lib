//! Integration tests for the spatial render projection (drone flights):
//! the Phase-2 publish seam wired through `NetworkedClient`, read back
//! through the services-only [`factory_client::RenderView`].
//!
//! The unit-level publish gating + interpolation math live in
//! `factory-client/src/spatial_render.rs`; these tests pin the *wiring* —
//! that ticking a client publishes the sim-half registry into the projection
//! and that the render read never needs the sim.

use std::sync::Arc;

use factory_client::factory_spatial::GlobalPosition;
use factory_client::factory_types::{
    DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    SlotBankId, SlotBankRef, SlotId, TransportMode,
};
use factory_client::{ClientInput, NetworkedClient, RenderTick, flight_position_at};
use factory_drone::{FlightDirection, FlightInfo};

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
