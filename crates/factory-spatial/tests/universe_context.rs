//! Phase 2A — `UniverseContext` extraction / apply round trip.
//!
//! Universe-tier state lifts cleanly off the server-mode `Universe`,
//! ships through rkyv, and reapplies onto a fresh client-mode
//! `Universe` with no observable difference. World per-segment /
//! power state is *not* covered here — that's the per-world bundle's
//! job (Phase 2I).
//!
//! factory-spatial Step 5c-ii (Pass 3, §3.2): relocated verbatim from
//! `factory-core`'s in-`src` `orchestrator.rs::universe_context_tests`.
//! It is *genuinely spatial* (drives `SpatialSim::{
//! spatial_universe_context, apply_spatial_universe_context,
//! upsert_active_flight, add_drone_network, set_drone_apply_delay,
//! drone_network_count, active_flights, network_config_count}`), so a
//! factory-core in-`src` `#[cfg(test)]` module can't compile it (the
//! verified dev-dep cycle). As a `factory-spatial` integration test a
//! single `factory_core` instance is in play ⇒ the type-split does
//! not arise. The assertions are **verbatim `9dde7f1`** (post the
//! Step-5a-ii `Spatial*` split — the drone/spatial universe-tier
//! fields moved off `UniverseContext` onto `SpatialUniverseContext`);
//! only the round-trip *vehicle* (the moved-to-`SpatialSim` API + the
//! `Universe` `pub` accessors replacing the pre-move `use super::*;`
//! private-field reads — `current_tick()`, `next_segment()`,
//! `research_caps()`, `world_count()`, `worlds_iter()`,
//! `research_blocked_bitmap()`, and `SpatialSim::network_config_count()`
//! for the ex-`Universe.network_config_ids.len()` compare) and the
//! crate paths changed.

use factory_core::world::{Universe, UniverseContext};
use factory_spatial::{SpatialSim, SpatialUniverseContext};
use factory_spatial_types::WorldCoords;
use factory_types::ResearchTypeId;

fn seeded_server_universe() -> (Universe, SpatialSim) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let w0 = universe.add_world(WorldCoords::new(1, 2, 3));
    let _w1 = universe.add_world(WorldCoords::new(-4, 5, 6));
    // Touch enough universe-tier state to differentiate from a
    // freshly constructed client universe.
    universe.set_research_cap(ResearchTypeId(0), 1_000);
    universe.set_research_cap(ResearchTypeId(2), 42);
    spatial.set_drone_apply_delay(3);
    let _net = spatial.add_drone_network();
    // Stash a flight in the active_flights registry so the
    // projection round-trip has something to carry. Build the
    // FlightInfo directly (bypassing the scheduler) — this test
    // exercises the wire shape, not the simulation.
    use factory_spatial_types::GlobalPosition;
    use factory_spatial_types::{FlightDirection, FlightInfo};
    use factory_types::{
        DroneNetworkId, FlightId, RequestId, SegmentId, StationId, StationRef, StationSlotId,
        TransportMode,
    };
    let src = StationRef::new(SegmentId::new(0, 0), StationId(1));
    let dst = StationRef::new(SegmentId::new(1, 0), StationId(2));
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
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost: 5,
        dispatch_tick: 0,
        dst_arrival_tick: 4,
        return_tick: 8,
    };
    // `upsert_active_flight` inserts `ActiveFlight { flight, status:
    // FlightStatus::Active }` keyed by `(network_id, flight_id)` —
    // byte-identical to the prior direct `active_flights.insert`
    // (the public-API equivalent now that the registry is private
    // on `SpatialSim`).
    spatial.upsert_active_flight(flight);
    // Force-advance the cursor to a non-zero tick so
    // `last_drone_apply_tick` and `current_tick` come back equal.
    universe.set_current_tick(17);
    let _ = w0;
    (universe, spatial)
}

/// Server universe → context → fresh client universe; assert
/// universe-tier fields match. Per-world simulation state is
/// intentionally not covered (Phase 2I).
#[test]
fn universe_context_round_trip() {
    let (server, s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();
    // factory-spatial Step 5a-ii: the drone/spatial universe-tier
    // fields (`drone_apply_delay`, `drone_networks`,
    // `network_config_ids`/`active_flights` projection) moved off
    // `UniverseContext` onto the sibling `SpatialUniverseContext`.
    // Round-trip + apply BOTH halves so the drone assertions below
    // still exercise genuine wire survival (the two appliers touch
    // disjoint fields; order between them is immaterial).
    let spatial = s_server.spatial_universe_context(&server);

    // rkyv round-trip the payload — this is what'll happen over
    // the wire in Phase 2B.
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&ctx).unwrap();
    let rt: UniverseContext =
        rkyv::from_bytes::<UniverseContext, rkyv::rancor::Error>(&bytes).unwrap();
    let spatial_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&spatial).unwrap();
    let spatial_rt: SpatialUniverseContext =
        rkyv::from_bytes::<SpatialUniverseContext, rkyv::rancor::Error>(&spatial_bytes).unwrap();

    let mut client = Universe::new_client();
    let mut s_client = SpatialSim::new_client_mirror();
    client.apply_universe_context(rt);
    s_client.apply_spatial_universe_context(spatial_rt);

    assert_eq!(client.current_tick(), server.current_tick());
    assert_eq!(
        client.research_caps().get(ResearchTypeId(0)),
        Some(&1_000),
        "research caps must survive round-trip",
    );
    assert_eq!(client.research_caps().get(ResearchTypeId(2)), Some(&42));
    assert_eq!(client.research_caps().get(ResearchTypeId(1)), None);
    assert_eq!(s_client.drone_apply_delay(), s_server.drone_apply_delay());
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
/// universe-tier fields (idempotence — codex F10).
#[test]
fn universe_context_idempotent_double_apply() {
    let (server, _s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();

    let mut client = Universe::new_client();
    // The spatial half is intentionally never applied here (this
    // case exercises core `apply_universe_context` idempotence);
    // the mirror stays empty across both applies, so the drone
    // count / flight count assertions remain the byte-identical
    // empty-vs-empty idempotence check they were pre-5c-ii.
    let s_client = SpatialSim::new_client_mirror();
    client.apply_universe_context(ctx.clone());
    let tick_after_first = client.current_tick();
    let networks_after_first = s_client.drone_network_count();
    let flights_after_first = s_client.active_flights().count();

    client.apply_universe_context(ctx);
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

    client.apply_universe_context(ctx);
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
/// (segments, power networks) arrives later via
/// `WorldSnapshotBundle` in Phase 2I; the placeholder world is
/// just the metadata bucket.
#[test]
fn universe_context_apply_creates_missing_world() {
    let (server, _s_server) = seeded_server_universe();
    let ctx = server.universe_context_snapshot();

    let mut client = Universe::new_client();
    assert_eq!(client.world_count(), 0);
    client.apply_universe_context(ctx);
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
/// Used by the client `ResyncComplete` apply path (Phase 2J) once
/// the per-world bundles have landed.
#[test]
fn set_current_tick_advances_cursor() {
    let mut client = Universe::new_client();
    assert_eq!(client.current_tick(), 0);
    client.set_current_tick(123);
    assert_eq!(client.current_tick(), 123);
}

/// The bare spatial extractor leaves `assigned_worlds` empty —
/// that field is filled per-recipient by Phase 2B's server-side
/// wrapper (`build_spatial_universe_context_snapshot`).
/// factory-spatial Step 5a-ii relocated it onto
/// `SpatialUniverseContext`.
#[test]
fn bare_extractor_leaves_assigned_worlds_empty() {
    let (server, s_server) = seeded_server_universe();
    let spatial = s_server.spatial_universe_context(&server);
    assert!(spatial.assigned_worlds.is_empty());
}

/// `last_drone_apply_tick` is stamped equal to `current_tick` at
/// extraction time (now on `SpatialUniverseContext`, 5a-ii). The
/// receiving client uses it to reject older buffered drone outputs
/// as replays.
#[test]
fn bare_extractor_stamps_last_drone_apply_tick_equal_to_current_tick() {
    let (server, s_server) = seeded_server_universe();
    let spatial = s_server.spatial_universe_context(&server);
    assert_eq!(spatial.last_drone_apply_tick, server.current_tick());
}

/// `drone_apply_delay` floors at 1 on apply, mirroring the floor
/// in `Universe::set_drone_apply_delay` and the rehydrate path in
/// `apply_spatial_snapshot`. factory-spatial Step 5a-ii relocated
/// the field + the `.max(1)` floor onto
/// `apply_spatial_universe_context`.
#[test]
fn apply_universe_context_floors_drone_apply_delay() {
    let (server, s_server) = seeded_server_universe();
    let mut spatial = s_server.spatial_universe_context(&server);
    spatial.drone_apply_delay = 0;

    let mut s_client = SpatialSim::new_client_mirror();
    s_client.apply_spatial_universe_context(spatial);
    assert_eq!(s_client.drone_apply_delay(), 1, "floor must clamp to 1");
}
