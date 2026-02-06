//! Integration tests for FactorySubsystem.

use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_server::{ClientHandle, FactoryInput, FactoryOutput, FactorySubsystem};
use factory_types::SegmentId;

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
fn subsystem_creates_with_world() {
    let world = test_world();
    let subsystem = FactorySubsystem::new(world);

    assert_eq!(subsystem.current_tick(), 0);
    assert_eq!(subsystem.client_count(), 0);
    assert_eq!(subsystem.world().segment_count(), 2);
}

#[test]
fn subsystem_empty_creates_new_world() {
    let subsystem = FactorySubsystem::empty();

    assert_eq!(subsystem.current_tick(), 0);
    assert_eq!(subsystem.client_count(), 0);
    assert_eq!(subsystem.world().segment_count(), 0);
}

#[test]
fn subsystem_tick_produces_outputs() {
    let mut subsystem = FactorySubsystem::new(test_world());

    // Assign a client
    subsystem.process(FactoryInput::AssignClient {
        client: ClientHandle(1),
        segments: vec![SegmentId::new(0, 0)],
    });

    // Run a tick
    let outputs = subsystem.try_tick();

    // Should have TickCompleted + SendTick
    assert!(
        outputs
            .iter()
            .any(|o| matches!(o, FactoryOutput::TickCompleted { .. }))
    );
    assert!(outputs.iter().any(|o| matches!(
        o,
        FactoryOutput::SendTick {
            client: ClientHandle(1),
            ..
        }
    )));
}

#[test]
fn lockstep_waits_for_all_clients() {
    let mut subsystem = FactorySubsystem::new(test_world());

    // Add two clients
    subsystem.process(FactoryInput::AssignClient {
        client: ClientHandle(1),
        segments: vec![],
    });
    subsystem.process(FactoryInput::AssignClient {
        client: ClientHandle(2),
        segments: vec![],
    });

    // First tick (clients start acked)
    subsystem.try_tick();
    assert_eq!(subsystem.current_tick(), 1);

    // Only one client acks
    subsystem.process(FactoryInput::ClientTickAck {
        client: ClientHandle(1),
        tick: subsystem.current_tick(),
    });

    // Can't tick yet
    assert!(subsystem.try_tick().is_empty());
    assert_eq!(subsystem.current_tick(), 1);

    // Second client acks
    subsystem.process(FactoryInput::ClientTickAck {
        client: ClientHandle(2),
        tick: subsystem.current_tick(),
    });

    // Now tick succeeds
    assert!(!subsystem.try_tick().is_empty());
    assert_eq!(subsystem.current_tick(), 2);
}

#[test]
fn force_tick_ignores_ack_requirement() {
    let mut subsystem = FactorySubsystem::new(test_world());

    // Add a client that won't ack
    subsystem.process(FactoryInput::AssignClient {
        client: ClientHandle(1),
        segments: vec![],
    });

    // First tick
    subsystem.force_tick();
    assert_eq!(subsystem.current_tick(), 1);

    // Force tick works even without ack
    let outputs = subsystem.force_tick();
    assert!(!outputs.is_empty());
    assert_eq!(subsystem.current_tick(), 2);
}

#[test]
fn world_mutable_access() {
    let mut subsystem = FactorySubsystem::empty();

    // Can mutate the world directly
    subsystem
        .world_mut()
        .insert_segment(SegmentId::new(0, 0), empty_segment())
        .unwrap();

    assert_eq!(subsystem.world().segment_count(), 1);
}

#[test]
fn tick_completed_contains_entities_to_sync() {
    let mut subsystem = FactorySubsystem::new(test_world());

    let outputs = subsystem.force_tick();

    // Find TickCompleted output
    let tick_completed = outputs
        .iter()
        .find(|o| matches!(o, FactoryOutput::TickCompleted { .. }));

    assert!(tick_completed.is_some());
    if let Some(FactoryOutput::TickCompleted {
        tick,
        entities_to_sync,
    }) = tick_completed
    {
        assert_eq!(*tick, 1);
        // Entities-to-sync map should have entries for the segments we have
        // (empty segments won't have anything to sync, but the map exists)
        assert!(entities_to_sync.is_empty() || entities_to_sync.len() <= 2);
    }
}
