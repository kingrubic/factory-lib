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

/// Tests that belts back up correctly when production outpaces consumption,
/// and that the observation API correctly reflects the backup.
///
/// Scenario:
/// - Fast-producing factory (2-tick cycle)
/// - Short belt (3 slots)
/// - Tiny storage (capacity 1 item)
///
/// Expected behavior:
/// - Storage fills after first item
/// - Subsequent items back up on the belt
/// - Belt cache shows items stacked at the front
/// - Factory eventually stalls when output buffer is full
#[test]
fn belt_observation_shows_backup_when_full() {
    use factory_core::utils::builders::EdgeSpec;

    let cycle_ticks: u64 = 2;
    let belt_slots = 5;

    // Create segment with a fast factory, short belt, and tiny storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        // Storage with capacity of only 2 items - will fill quickly
        .storage_with_limit(2, 1)
        // Short belt: 5 slots
        .edge(
            EdgeSpec::factory_to_storage(0, 0).with_belt(ITEM_SIZE * belt_slots as u32, ITEM_SIZE),
        )
        .build();

    let mut game = SinglePlayerGame::empty();
    let segment_id = SegmentId(0);
    game.add_segment(segment_id, segment);

    let belt_id = BeltId::new(0, 0);
    game.services_mut().observe_belt(segment_id, belt_id);

    // Run for enough ticks to produce many items (storage fills, belt backs up)
    // Factory produces 1 item every 2 ticks, so in 30 ticks we produce ~15 items
    // Storage holds 2, so 13 items should be on the belt or backed up
    let ticks_to_run = 40;
    for _ in 0..ticks_to_run {
        game.tick();
    }

    // Verify storage filled up
    let storage_count = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };
    assert_eq!(storage_count, 2, "storage should be full with 2 items");

    // Check belt directly for backup
    let (belt_item_count, empty_space_front) = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        let belt = &segment.belts()[0];
        (belt.item_count(), belt.empty_space_front())
    };

    // Belt should have items backed up
    assert!(
        belt_item_count >= 1,
        "belt should have items backed up, got {} items",
        belt_item_count
    );

    // Front of belt should have an item (empty_space_front = 0)
    assert_eq!(
        empty_space_front, 0,
        "belt should have item at front (stalled)"
    );

    // Check belt cache reflects the backup
    let belt_cache = game
        .services()
        .belt_cache(segment_id)
        .expect("belt cache exists");
    let positions: Vec<_> = belt_cache
        .positions_at(belt_id, ticks_to_run)
        .expect("belt cached")
        .collect();

    // Should have at least one position entry
    assert!(
        !positions.is_empty(),
        "belt cache should show items on backed-up belt"
    );

    // === CRITICAL: Verify items pile up at the FRONT of the belt ===

    // Front item must be at distance 0 (stalled at front, not wrapped around)
    assert_eq!(
        positions[0].distance_from_front, 0,
        "backed-up items must start at the FRONT of the belt (distance 0), got {}",
        positions[0].distance_from_front
    );

    // All items should be type 1
    for pos in &positions {
        assert_eq!(pos.item_type, 1, "all items should be type 1");
    }

    // Verify items are ordered from front to back (increasing distance)
    // This ensures no wrap-around or position corruption
    for (i, window) in positions.windows(2).enumerate() {
        assert!(
            window[0].distance_from_front <= window[1].distance_from_front,
            "items must be ordered front-to-back: item {} at {} should be <= item {} at {}",
            i,
            window[0].distance_from_front,
            i + 1,
            window[1].distance_from_front
        );
    }

    // Verify items are contiguous (backed up against each other, no gaps)
    // Each item's position should be exactly after the previous item's space
    for (i, window) in positions.windows(2).enumerate() {
        let prev_end = window[0].distance_from_front + window[0].multiplicity * ITEM_SIZE;
        assert_eq!(
            window[1].distance_from_front,
            prev_end,
            "backed-up items must be contiguous: item {} ends at {}, but item {} starts at {} (expected {})",
            i,
            prev_end,
            i + 1,
            window[1].distance_from_front,
            prev_end
        );
    }

    // Verify all items fit within belt length (no wrap-around)
    let belt_length = ITEM_SIZE * belt_slots as u32;
    for (i, pos) in positions.iter().enumerate() {
        let item_end = pos.distance_from_front + pos.multiplicity * ITEM_SIZE;
        assert!(
            item_end <= belt_length,
            "item {} extends past belt end: ends at {} but belt length is {} (wrap-around bug)",
            i,
            item_end,
            belt_length
        );
    }

    // Total items (including multiplicity) should reflect backup
    let total_observed: u32 = positions.iter().map(|p| p.multiplicity).sum();
    assert!(
        total_observed >= 2,
        "observation should show multiple items backed up, got {}",
        total_observed
    );
}

/// Tests that factory production stalls when its output belt is backed up.
///
/// Verifies that after the belt fills up, production effectively stops because
/// the factory cannot emit items to a full output buffer / belt.
#[test]
fn factory_stalls_when_belt_backed_up() {
    use factory_core::utils::builders::EdgeSpec;

    // Very fast production (1 tick cycle) with very short belt
    let cycle_ticks: u64 = 1;
    let belt_slots = 3;

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        // Tiny storage - fills immediately
        .storage_with_limit(1, 1)
        .edge(
            EdgeSpec::factory_to_storage(0, 0).with_belt(ITEM_SIZE * belt_slots as u32, ITEM_SIZE),
        )
        .build();

    let mut game = SinglePlayerGame::empty();
    let segment_id = SegmentId(0);
    game.add_segment(segment_id, segment);

    let belt_id = BeltId::new(0, 0);
    game.services_mut().observe_belt(segment_id, belt_id);

    // Run enough ticks to fill storage and belt
    // Storage: 1 item, Belt: 3 items, so after 4+ items produced, should back up
    let ticks_to_run = 20;
    for _ in 0..ticks_to_run {
        game.tick();
    }

    // Verify storage is full
    let storage_count = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };
    assert_eq!(storage_count, 1, "storage should be full");

    // Verify belt is backed up (has item at front)
    let (belt_item_count, belt_backed_up) = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        let belt = &segment.belts()[0];
        (belt.item_count(), belt.empty_space_front() == 0)
    };
    assert!(belt_backed_up, "belt should be backed up (item at front)");

    // Belt should be full (3 slots = 3 items with multiplicity)
    // Items are type 1 and will merge, so we check total item count
    let belt_cache = game
        .services()
        .belt_cache(segment_id)
        .expect("cache exists");
    let positions: Vec<_> = belt_cache
        .positions_at(belt_id, ticks_to_run)
        .expect("belt cached")
        .collect();

    // === CRITICAL: Verify backup starts at the FRONT ===

    // First item must be at distance 0 (front of belt)
    assert!(!positions.is_empty(), "belt cache should have items");
    assert_eq!(
        positions[0].distance_from_front, 0,
        "backed-up items must start at FRONT of belt (distance 0), got {}",
        positions[0].distance_from_front
    );

    // Items must be contiguous (piled up against each other)
    let belt_length = ITEM_SIZE * belt_slots as u32;
    for (i, window) in positions.windows(2).enumerate() {
        let prev_end = window[0].distance_from_front + window[0].multiplicity * ITEM_SIZE;
        assert_eq!(
            window[1].distance_from_front, prev_end,
            "items must be contiguous at belt front"
        );
        // No wrap-around
        assert!(
            prev_end <= belt_length,
            "item {} wraps around belt end at position {}",
            i,
            prev_end
        );
    }

    let total_on_belt: u32 = positions.iter().map(|p| p.multiplicity).sum();
    assert!(
        total_on_belt >= 3,
        "belt should have at least 3 items backed up, got {} (entries: {}, item_count: {})",
        total_on_belt,
        positions.len(),
        belt_item_count
    );

    // Record total items, run more ticks, verify no more items appear
    // (factory has stalled because it can't emit to full belt)
    let initial_total = storage_count + total_on_belt;

    // Run 10 more ticks
    for _ in 0..10 {
        game.tick();
    }

    // Re-check counts
    let final_storage_count = {
        let segment_arc = game.segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };

    let belt_cache = game
        .services()
        .belt_cache(segment_id)
        .expect("cache exists");
    let final_positions: Vec<_> = belt_cache
        .positions_at(belt_id, ticks_to_run + 10)
        .expect("belt cached")
        .collect();
    let final_belt_items: u32 = final_positions.iter().map(|p| p.multiplicity).sum();
    let final_total = final_storage_count + final_belt_items;

    // Total should not have increased much (at most 1 from output buffer draining)
    // because the factory is stalled
    assert!(
        final_total <= initial_total + 2,
        "factory should have stalled (initial: {}, final: {})",
        initial_total,
        final_total
    );
}
