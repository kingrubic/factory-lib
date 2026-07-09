//! `UniverseContext` extraction / apply round trip.
//!
//! Universe-tier state lifts cleanly off the server-mode `Universe`,
//! ships through rkyv, and reapplies onto a fresh client-mode
//! `Universe` with no observable difference. World per-segment /
//! power state is *not* covered here — that's the per-world bundle's
//! (`WorldSnapshotBundle`) job.
//!
//! These live as `factory-drone` integration tests rather than a
//! factory-core in-`src` `#[cfg(test)]` module because they drive
//! `SpatialSim::{spatial_universe_context,
//! apply_spatial_universe_context, upsert_active_flight,
//! add_drone_network, with_pipeline_delay, drone_network_count,
//! active_flights, network_config_count}` — `factory-core` carries no
//! `factory-drone` edge (closed-core boundary), so factory-core
//! tests cannot name `SpatialSim`. The drone/spatial universe-tier
//! fields live on `SpatialUniverseContext`, the sibling of core's
//! `UniverseContext`.

use factory_core::world::{Universe, UniverseContext};
use factory_drone::{SpatialSim, SpatialUniverseContext};
use factory_spatial::WorldCoords;
use factory_types::ResearchTypeId;

fn seeded_server_universe() -> (Universe, SpatialSim) {
    let mut universe = Universe::new();
    // Non-default pipeline delay (restart-only config) so the
    // round-trip carries a distinguishable value.
    let mut spatial = SpatialSim::with_pipeline_delay(3);
    let w0 = universe.add_world(WorldCoords::new(1, 2, 3));
    let _w1 = universe.add_world(WorldCoords::new(-4, 5, 6));
    // Touch enough universe-tier state to differentiate from a
    // freshly constructed client universe.
    universe.set_research_cap(ResearchTypeId(0), 1_000);
    universe.set_research_cap(ResearchTypeId(2), 42);
    let _net = spatial.add_drone_network();
    // Stash a flight in the active_flights registry so the
    // projection round-trip has something to carry. Build the
    // FlightInfo directly (bypassing the scheduler) — this test
    // exercises the wire shape, not the simulation.
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_spatial::GlobalPosition;
    use factory_types::{
        DroneNetworkId, FlightId, RequestId, SegmentId, SlotBankId, SlotBankRef, SlotId,
        TransportMode,
    };
    let src = SlotBankRef::new(SegmentId::new(0, 0), SlotBankId(1));
    let dst = SlotBankRef::new(SegmentId::new(1, 0), SlotBankId(2));
    let flight = FlightInfo {
        flight_id: FlightId(1),
        request_id: RequestId::new(0, 0, 1),
        network_id: DroneNetworkId(0),
        src,
        dst,
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 7,
        quantity: 2,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 5,
        dispatch_tick: 0,
        dst_arrival_tick: 4,
        return_tick: 8,
        power_source: factory_types::PowerBufferId::NONE,
        power_source_generation: factory_types::PowerBufferGeneration::ZERO,
    };
    // `upsert_active_flight` inserts `ActiveFlight { flight, status:
    // FlightStatus::Active }` keyed by `CoreCorrelationId` (`request_id`, the
    // registry key since GH #145) — the public-API equivalent of the prior
    // direct `active_flights.insert` now that the registry is private on
    // `SpatialSim`.
    spatial.upsert_active_flight(flight);
    // Force-advance the cursor to a non-zero tick so
    // `last_drone_apply_tick` and `current_tick` come back equal.
    universe.set_current_tick(17);
    let _ = w0;
    (universe, spatial)
}

/// Server universe → context → fresh client universe; assert
/// universe-tier fields match. Per-world simulation state is
/// intentionally not covered (that's `WorldSnapshotBundle`'s job).
#[test]
fn universe_context_round_trip() {
    let (server, s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();
    // The drone/spatial universe-tier fields (`drone_pipeline_delay`,
    // `drone_networks`, `network_config_ids`/`active_flights`
    // projection) live on the sibling `SpatialUniverseContext`,
    // not `UniverseContext`.
    // Round-trip + apply BOTH halves so the drone assertions below
    // still exercise genuine wire survival (the two appliers touch
    // disjoint fields; order between them is immaterial).
    let spatial = s_server.spatial_universe_context(&server);

    // rkyv round-trip the payload — the wire shape the server's
    // resync path ships.
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&ctx).unwrap();
    let rt: UniverseContext =
        rkyv::from_bytes::<UniverseContext, rkyv::rancor::Error>(&bytes).unwrap();
    let spatial_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&spatial).unwrap();
    let spatial_rt: SpatialUniverseContext =
        rkyv::from_bytes::<SpatialUniverseContext, rkyv::rancor::Error>(&spatial_bytes).unwrap();

    let mut client = Universe::new_client();
    let mut s_client = SpatialSim::new_client_mirror();
    let _ = client.apply_universe_context(rt);
    // The universe-context REPLACE is one of the two resync sites that must
    // bump the render-only flight publish cursor so a late-joining client's
    // render projection rebuilds from the rehydrated registry (D3).
    let render_gen_before = s_client.flights_render_generation();
    s_client.apply_spatial_universe_context(spatial_rt);
    assert_ne!(
        s_client.flights_render_generation(),
        render_gen_before,
        "universe-context REPLACE must bump the flight render generation",
    );

    assert_eq!(client.current_tick(), server.current_tick());
    assert_eq!(
        client.research_caps().get(ResearchTypeId(0)),
        Some(&1_000),
        "research caps must survive round-trip",
    );
    assert_eq!(client.research_caps().get(ResearchTypeId(2)), Some(&42));
    assert_eq!(client.research_caps().get(ResearchTypeId(1)), None);
    assert_eq!(
        s_client.drone_pipeline_delay(),
        s_server.drone_pipeline_delay()
    );
    assert_eq!(client.next_segment(), server.next_segment());
    assert_eq!(
        s_client.drone_network_count(),
        s_server.drone_network_count(),
        "drone networks rehydrate byte-for-byte",
    );
    assert_eq!(
        s_client.network_config_count(),
        s_server.network_config_count(),
        "network_config_ids cache rebuilds from drone_networks on apply",
    );
    assert_eq!(
        client.world_count(),
        server.world_count(),
        "world metadata round-trips",
    );
    for (id, server_world) in server.worlds_iter() {
        let (_, client_world) = client
            .worlds_iter()
            .find(|(wid, _)| *wid == id)
            .expect("world present after apply");
        assert_eq!(
            client_world.coords(),
            server_world.coords(),
            "coords for world {:?} survive round-trip",
            id,
        );
    }
    assert_eq!(
        s_client.active_flights().count(),
        1,
        "active_flights_projection rehydrates the render registry",
    );
    assert_eq!(
        client.research_blocked_bitmap().count_ones(),
        server.research_blocked_bitmap().count_ones(),
    );
}

/// Re-applying the same context produces no observable change in
/// universe-tier fields (idempotence).
#[test]
fn universe_context_idempotent_double_apply() {
    let (server, _s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();

    let mut client = Universe::new_client();
    // The spatial half is intentionally never applied here (this
    // case exercises core `apply_universe_context` idempotence);
    // the mirror stays empty across both applies, so the drone
    // count / flight count assertions are an empty-vs-empty
    // idempotence check.
    let s_client = SpatialSim::new_client_mirror();
    let _ = client.apply_universe_context(ctx.clone());
    let tick_after_first = client.current_tick();
    let networks_after_first = s_client.drone_network_count();
    let flights_after_first = s_client.active_flights().count();

    let _ = client.apply_universe_context(ctx);
    assert_eq!(client.current_tick(), tick_after_first);
    assert_eq!(s_client.drone_network_count(), networks_after_first);
    assert_eq!(s_client.active_flights().count(), flights_after_first);
}

/// REPLACE semantics: applying a context that names an existing
/// world with different coords overwrites the local coords. This
/// is the contract that differentiates `apply_universe_context`
/// from `ensure_world` (which preserves existing coords).
#[test]
fn universe_context_apply_replaces_world_coords() {
    let mut client = Universe::new_client();
    let w = client.add_world(WorldCoords::new(0, 0, 0));

    let mut ctx = client.universe_context_snapshot();
    // Mutate the world entry in the context to a different coord.
    let coords_in = WorldCoords::new(99, -42, 7);
    for entry in ctx.worlds.iter_mut() {
        if entry.0 == w {
            entry.1 = coords_in;
        }
    }

    let _ = client.apply_universe_context(ctx);
    let (_, client_world) = client
        .worlds_iter()
        .find(|(wid, _)| *wid == w)
        .expect("world present after apply");
    assert_eq!(
        client_world.coords(),
        coords_in,
        "apply must overwrite world coords (REPLACE, not ensure)",
    );
}

/// Worlds present in the context but missing locally are minted
/// with empty per-world state. The per-world simulation slice
/// (segments, power networks) arrives separately via
/// `WorldSnapshotBundle`; the placeholder world is just the
/// metadata bucket.
#[test]
fn universe_context_apply_creates_missing_world() {
    let (server, _s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();

    let mut client = Universe::new_client();
    assert_eq!(client.world_count(), 0);
    let _ = client.apply_universe_context(ctx);
    assert_eq!(client.world_count(), server.world_count());
    for (id, server_world) in server.worlds_iter() {
        let (_, client_world) = client
            .worlds_iter()
            .find(|(wid, _)| *wid == id)
            .expect("world present after apply");
        assert_eq!(client_world.coords(), server_world.coords());
    }
}

/// `set_current_tick` advances the universe cursor unconditionally.
/// Used by the client `ResyncComplete` apply path once the
/// per-world bundles have landed.
#[test]
fn set_current_tick_advances_cursor() {
    let mut client = Universe::new_client();
    assert_eq!(client.current_tick(), 0);
    client.set_current_tick(123);
    assert_eq!(client.current_tick(), 123);
}

/// The bare spatial extractor leaves `assigned_worlds` empty —
/// that field is filled per-recipient by the server-side wrapper
/// (`factory-server`'s `build_spatial_universe_context_snapshot`).
#[test]
fn bare_extractor_leaves_assigned_worlds_empty() {
    let (server, s_server) = seeded_server_universe();
    let spatial = s_server.spatial_universe_context(&server);
    assert!(spatial.assigned_worlds.is_empty());
}

/// `last_drone_apply_tick` (on `SpatialUniverseContext`) is stamped
/// equal to `current_tick` at extraction time. The receiving client
/// uses it to reject older buffered drone outputs as replays.
#[test]
fn bare_extractor_stamps_last_drone_apply_tick_equal_to_current_tick() {
    let (server, s_server) = seeded_server_universe();
    let spatial = s_server.spatial_universe_context(&server);
    assert_eq!(spatial.last_drone_apply_tick, server.current_tick());
}

/// `drone_pipeline_delay` floors at 1 on apply
/// (`policy::clamp_drone_pipeline_delay` in
/// `apply_spatial_universe_context`) — the same clamp
/// `SpatialSim::with_pipeline_delay` and the rehydrate path in
/// `apply_spatial_snapshot` use.
#[test]
fn apply_universe_context_floors_drone_pipeline_delay() {
    let (server, s_server) = seeded_server_universe();
    let mut spatial = s_server.spatial_universe_context(&server);
    spatial.drone_pipeline_delay = 0;

    let mut s_client = SpatialSim::new_client_mirror();
    s_client.apply_spatial_universe_context(spatial);
    assert_eq!(s_client.drone_pipeline_delay(), 1, "floor must clamp to 1");
}
