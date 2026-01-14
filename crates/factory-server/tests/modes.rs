//! Integration tests for server game modes.

use std::net::SocketAddr;

use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_server::{DedicatedServer, ServerSettings};
use factory_types::SegmentId;

#[cfg(feature = "listen-server")]
use factory_server::ListenServerGame;

/// Creates an empty segment for testing.
fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    )
}

/// Creates a world with test segments.
fn test_world() -> World {
    let mut world = World::new();
    world
        .insert_segment(SegmentId::new(0, 0), empty_segment())
        .unwrap();
    world
        .insert_segment(SegmentId::new(1, 0), empty_segment())
        .unwrap();
    world
}

#[test]
fn dedicated_server_creates_with_world() {
    let world = test_world();
    let server = DedicatedServer::with_world(world);

    assert_eq!(server.current_tick(), 0);
    assert_eq!(server.client_count(), 0);
    assert_eq!(server.world().segment_count(), 2);
}

#[test]
fn dedicated_server_custom_settings() {
    let world = test_world();
    let settings = ServerSettings {
        bind_addr: "192.168.1.1:9999".parse().unwrap(),
        max_clients: 32,
        tick_rate: 30,
    };
    let server = DedicatedServer::new(world, settings);

    assert_eq!(
        server.bind_addr(),
        "192.168.1.1:9999".parse::<SocketAddr>().unwrap()
    );
}

#[test]
fn dedicated_server_services_access() {
    let world = test_world();
    let server = DedicatedServer::with_world(world);

    // Services should be accessible
    assert_eq!(server.services().client_count(), 0);
    assert!(server.services().all_clients_acked()); // No clients = all acked
}

#[cfg(feature = "listen-server")]
#[test]
fn listen_server_creates_with_world() {
    let world = test_world();
    let game = ListenServerGame::with_world(world);

    assert_eq!(game.current_tick(), 0);
    assert_eq!(game.remote_client_count(), 0);
    assert_eq!(game.world().segment_count(), 2);
}

#[cfg(feature = "listen-server")]
#[test]
fn listen_server_has_host_services() {
    let world = test_world();
    let game = ListenServerGame::with_world(world);

    // Host services should be accessible
    assert_eq!(game.host_services().belt_cache_count(), 0);
    assert_eq!(game.host_services().factory_cache_count(), 0);
}

#[cfg(feature = "listen-server")]
#[test]
fn listen_server_has_server_services() {
    let world = test_world();
    let game = ListenServerGame::with_world(world);

    // Server services should be accessible
    assert_eq!(game.server_services().client_count(), 0);
    assert!(game.server_services().all_clients_acked());
}

#[cfg(feature = "listen-server")]
#[test]
fn listen_server_segment_access() {
    let mut world = World::new();
    world
        .insert_segment(SegmentId::new(0, 0), empty_segment())
        .unwrap();
    let game = ListenServerGame::with_world(world);

    // Should be able to access segments directly
    let segment_arc = game.segment(SegmentId::new(0, 0)).unwrap();
    let segment = segment_arc.lock().unwrap();
    assert_eq!(segment.current_tick(), 0);
}

#[cfg(feature = "listen-server")]
#[test]
fn listen_server_add_segment() {
    let world = World::new();
    let mut game = ListenServerGame::with_world(world);

    // Start with no segments
    assert!(game.segment_ids().is_empty());

    // Add a segment
    game.add_segment(SegmentId::new(42, 0), empty_segment());

    assert_eq!(game.segment_ids().len(), 1);
    assert!(game.segment(SegmentId::new(42, 0)).is_some());
}
