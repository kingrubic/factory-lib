//! Integration tests for game modes.

use factory_client::SinglePlayerGame;
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::world::segment::Segment;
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

#[test]
fn single_player_runs_offline() {
    let mut game = SinglePlayerGame::empty();

    // Add a segment
    game.add_segment(SegmentId(0), empty_segment());

    // Run 100 ticks without any networking
    for i in 0..100 {
        let woken = game.tick();

        // Should have one segment's woken entities
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].0, SegmentId(0));

        // Verify tick progression via segment
        let segment = game.segment(SegmentId(0)).unwrap();
        let segment_lock = segment.lock().unwrap();
        assert_eq!(segment_lock.current_tick(), i + 1);
    }
}

#[test]
fn single_player_multiple_segments() {
    let mut game = SinglePlayerGame::empty();

    // Add multiple segments
    game.add_segment(SegmentId(0), empty_segment());
    game.add_segment(SegmentId(1), empty_segment());
    game.add_segment(SegmentId(2), empty_segment());

    assert_eq!(game.segment_ids().len(), 3);

    // Run a tick
    let woken = game.tick();

    // Should have woken entities for all segments
    assert_eq!(woken.len(), 3);
}

#[test]
fn single_player_services_integration() {
    let mut game = SinglePlayerGame::empty();

    // Add a segment
    let segment_id = SegmentId(42);
    game.add_segment(segment_id, empty_segment());

    // Initially no caches
    assert_eq!(game.services().belt_cache_count(), 0);
    assert_eq!(game.services().observation_cache_count(), 0);

    // Run a tick - belt cache is created during sync_woken_belts
    game.tick();

    // Belt cache now exists (created during tick even if empty)
    assert_eq!(game.services().belt_cache_count(), 1);
    assert!(game.services().belt_cache(segment_id).is_some());

    // Manually create observation cache
    game.services_mut().set_observed_factories(segment_id, &[]);
    assert_eq!(game.services().observation_cache_count(), 1);
}

#[test]
fn single_player_world_access() {
    let mut game = SinglePlayerGame::empty();

    // Add segment via game
    game.add_segment(SegmentId(0), empty_segment());

    // Access world directly
    assert_eq!(game.world().segment_count(), 1);

    // Mutate world directly
    game.world_mut()
        .insert_segment(SegmentId(1), empty_segment())
        .unwrap();

    // Note: segment_ids() was populated at creation time, so new segment
    // added via world_mut() won't be tracked by the game's segment_ids
    assert_eq!(game.world().segment_count(), 2);
}
