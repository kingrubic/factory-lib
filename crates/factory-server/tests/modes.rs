//! Integration tests for DedicatedServer.

use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::world::Universe;
use factory_core::world::segment::Segment;
use factory_protocol::SubscribeWorld;
use factory_server::{ClientHandle, DedicatedServer, ServerInput, ServerOutput};
use factory_types::{ClientRequestId, SegmentId, WorldId};

/// Test sugar: post-PR-E, registering a client + subscribing it to
/// worlds is two ServerInput inputs (`ClientConnected` then one
/// `ClientSubscribeWorld` per world). This helper bundles them so
/// existing tests don't have to scatter boilerplate.
fn register_client(server: &mut DedicatedServer, client: ClientHandle, worlds: &[WorldId]) {
    let _ = server.process(ServerInput::ClientConnected { client });
    for &world_id in worlds {
        let _ = server.process(ServerInput::ClientSubscribeWorld {
            client,
            request: SubscribeWorld {
                request_id: ClientRequestId(0),
                world_id,
            },
        });
    }
}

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

/// Creates a universe with test segments.
fn test_world() -> Universe {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    universe
        .insert_segment(world, SegmentId::new(0, 0), empty_segment())
        .unwrap();
    universe
        .insert_segment(world, SegmentId::new(1, 0), empty_segment())
        .unwrap();
    universe
}

#[test]
fn subsystem_creates_with_world() {
    let universe = test_world();
    let subsystem = DedicatedServer::new(universe);

    assert_eq!(subsystem.current_tick(), 0);
    assert_eq!(subsystem.client_count(), 0);
    assert_eq!(subsystem.universe().segment_count(), 2);
}

#[test]
fn subsystem_empty_creates_new_world() {
    let subsystem = DedicatedServer::empty();

    assert_eq!(subsystem.current_tick(), 0);
    assert_eq!(subsystem.client_count(), 0);
    assert_eq!(subsystem.universe().segment_count(), 0);
}

#[test]
fn subsystem_tick_produces_outputs() {
    let mut subsystem = DedicatedServer::new(test_world());

    // Connect and subscribe a client to the test world.
    register_client(
        &mut subsystem,
        ClientHandle(1),
        &[factory_types::WorldId(0)],
    );

    // Run a tick
    let outputs = subsystem.try_tick();

    // Should have TickCompleted + SendTick
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, ServerOutput::TickCompleted { .. }))
    );
    assert!(outputs.iter().any(|o| matches!(
        o,
        ServerOutput::SendTick {
            client: ClientHandle(1),
            ..
        }
    )));
}

#[test]
fn lockstep_waits_for_all_clients() {
    let mut subsystem = DedicatedServer::new(test_world());

    // Add two clients.
    register_client(
        &mut subsystem,
        ClientHandle(1),
        &[factory_types::WorldId(0)],
    );
    register_client(
        &mut subsystem,
        ClientHandle(2),
        &[factory_types::WorldId(0)],
    );

    // First tick (clients start acked)
    subsystem.try_tick();
    assert_eq!(subsystem.current_tick(), 1);

    // Only one client acks
    subsystem.process(ServerInput::ClientTickAck {
        client: ClientHandle(1),
        tick: subsystem.current_tick(),
    });

    // Can't tick yet
    assert!(subsystem.try_tick().is_empty());
    assert_eq!(subsystem.current_tick(), 1);

    // Second client acks
    subsystem.process(ServerInput::ClientTickAck {
        client: ClientHandle(2),
        tick: subsystem.current_tick(),
    });

    // Now tick succeeds
    assert!(!subsystem.try_tick().is_empty());
    assert_eq!(subsystem.current_tick(), 2);
}

#[test]
fn force_tick_ignores_ack_requirement() {
    let mut subsystem = DedicatedServer::new(test_world());

    // Add a client that won't ack.
    register_client(
        &mut subsystem,
        ClientHandle(1),
        &[factory_types::WorldId(0)],
    );

    // First tick
    subsystem.force_tick();
    assert_eq!(subsystem.current_tick(), 1);

    // Force tick works even without ack
    let outputs = subsystem.force_tick();
    assert!(!outputs.is_empty());
    assert_eq!(subsystem.current_tick(), 2);
}

#[test]
fn tick_completed_contains_entities_to_sync() {
    let mut subsystem = DedicatedServer::new(test_world());

    let outputs = subsystem.force_tick();

    // Find TickCompleted output
    let tick_completed = outputs
        .iter()
        .find(|o| matches!(o, ServerOutput::TickCompleted { .. }));

    assert!(tick_completed.is_some());
    if let Some(ServerOutput::TickCompleted { tick }) = tick_completed {
        assert_eq!(*tick, 1);
    }
}
