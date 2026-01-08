//! Integration tests for game modes.

use factory_client::SinglePlayerGame;
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::segment::Segment;
use factory_types::{BeltId, FactoryId, ITEM_SIZE, SegmentId};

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

/// Tests that items produced by a factory appear on the belt and can be observed
/// moving toward the destination over multiple ticks.
///
/// Verifies:
/// - Items appear on the belt after production
/// - Belt cache correctly interpolates positions over time
/// - Multiple items are correctly ordered by distance from front
#[test]
fn belt_observation_sees_items_moving() {
    // Source produces 1 item every 3 ticks (fast enough to see multiple items)
    let cycle_ticks: u64 = 3;
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        .storage(100)
        .connect_factory_to_storage(0, 0)
        .build();

    // Verify the segment is properly constructed
    assert_eq!(segment.factory_count(), 1, "should have 1 factory");
    assert_eq!(segment.belts().len(), 1, "should have 1 belt");
    assert_eq!(segment.storages().len(), 1, "should have 1 storage");

    // Verify factory has output buffer configured
    let fid = FactoryId::new(0, 0);
    let output_buffer_ids = segment.factory_arrays().output_buffer_ids(fid);
    assert!(
        !output_buffer_ids.is_empty(),
        "factory should have output buffer IDs configured"
    );

    // Create game and add the segment
    let mut game = SinglePlayerGame::empty();
    let segment_id = SegmentId(0);
    game.add_segment(segment_id, segment);

    let belt_id = BeltId::new(0, 0);
    game.services_mut().observe_belt(segment_id, belt_id);

    // Run for 3 production cycles plus buffer for emission
    let ticks_to_run = (cycle_ticks * 3) + 5;
    for _ in 0..ticks_to_run {
        game.tick();
    }

    // Check what's on the belt directly
    let item_count_on_belt = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        let belt = &segment.belts()[0];
        belt.item_positions().map(|p| p.multiplicity).sum::<u32>()
    };

    // Check storage to see how many items made it through (item type 1)
    let storage_count = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].item_count(1)
    };

    // Total items produced should be around 3 (depending on timing)
    let total_items = item_count_on_belt + storage_count;
    assert!(
        total_items >= 2,
        "should have produced at least 2 items after {} ticks, got {} (belt: {}, storage: {})",
        ticks_to_run,
        total_items,
        item_count_on_belt,
        storage_count
    );

    // Check belt cache for observed positions
    let belt_cache = game
        .services()
        .belt_cache(segment_id)
        .expect("belt cache exists");
    let positions: Vec<_> = belt_cache
        .positions_at(belt_id, ticks_to_run)
        .expect("belt cached")
        .collect();

    // Verify all items are the correct type
    for pos in &positions {
        assert_eq!(pos.item_type, 1, "all items should be type 1");
    }

    // Items should be ordered by distance from front (closest first)
    if positions.len() >= 2 {
        let distances: Vec<_> = positions.iter().map(|p| p.distance_from_front).collect();
        for window in distances.windows(2) {
            assert!(
                window[0] <= window[1],
                "items should be ordered by distance from front"
            );
        }
    }

    // Test position interpolation: record position, run more ticks, verify movement
    if !positions.is_empty() {
        let initial_distance = positions[0].distance_from_front;

        // Run a few more ticks to see the item move
        let additional_ticks = 3u64;
        for _ in 0..additional_ticks {
            game.tick();
        }

        // Get updated positions - items should have moved toward the front
        let current_tick = ticks_to_run + additional_ticks;
        let belt_cache = game
            .services()
            .belt_cache(segment_id)
            .expect("belt cache exists");
        let updated_positions: Vec<_> = belt_cache
            .positions_at(belt_id, current_tick)
            .expect("belt cached")
            .collect();

        if !updated_positions.is_empty() {
            // Item should have moved closer to front (smaller distance)
            // Movement = additional_ticks * belt_speed (ITEM_SIZE per tick for default belts)
            let expected_movement = additional_ticks as u32 * ITEM_SIZE;
            let expected_distance = initial_distance.saturating_sub(expected_movement);

            assert_eq!(
                updated_positions[0].distance_from_front, expected_distance,
                "item should have moved {} units (was {}, expected {})",
                expected_movement, updated_positions[0].distance_from_front, expected_distance
            );
        }
    }
}
