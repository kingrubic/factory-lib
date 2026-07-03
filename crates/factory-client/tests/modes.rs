//! Integration tests for listen-host (formerly "offline") mode.

use factory_client::{BeltCacheEntry, RenderTick, SlotLimitConfig};
use factory_core::logistics::buffer::BufferFilter;
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::segment::Segment;
use factory_host::{ListenHost, LocalClientEvent};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, ITEM_SIZE, SegmentId, SlotLimitConfigId, WorldId,
};

fn slot_cfg(client: &mut ListenHost, limit: u16) -> SlotLimitConfigId {
    client.add_slot_limit_config(SlotLimitConfig::new(limit))
}

/// Test helper: owned `Vec` wrapper around the scratch-taking [`BeltCacheEntry::distances_into`].
fn compute_distances(entry: &BeltCacheEntry, render: RenderTick) -> Vec<u32> {
    let mut scratch = Vec::new();
    entry.distances_into(render, &mut scratch);
    scratch
}

/// Assert that a `TickCompleted` event is present in the loopback output.
fn assert_tick_completed(events: &[LocalClientEvent]) {
    assert!(
        events
            .iter()
            .any(|e| matches!(e, LocalClientEvent::TickCompleted { .. })),
        "Expected TickCompleted event"
    );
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

/// Test helper: queue + commit a single `factory_buffer_push` through
/// the listen host. Returns `Some(leftover)` from
/// `OpResult::FactoryBufferPush`, or `None` if the op was silently
/// skipped (invalid factory id / out-of-range port). Mirrors the
/// dropped immediate `ListenHost::factory_buffer_push` —
/// `Result<u16, _>::Err(EntityNotFound)` becomes `None`.
fn factory_buffer_push_via_queue(
    host: &mut ListenHost,
    factory: factory_types::FactoryRef,
    port: factory_client::FactoryBufferPort,
    stack: factory_core::logistics::Stack,
) -> Option<u16> {
    use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
    let mut batch = SegmentMutationBatch::new();
    batch.factory_buffer_push(factory.local, port, stack);
    let commit = host
        .commit_segment_batch(factory.segment, batch)
        .expect("segment exists")
        .expect("factory_buffer_push commit should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::FactoryBufferPush(leftover)) => Some(leftover),
        None => None,
        other => panic!("expected OpResult::FactoryBufferPush, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `factory_buffer_pull` through
/// the listen host. Returns `Some(Option<Stack>)` per
/// `OpResult::FactoryBufferPull`, or `None` if the op was silently
/// skipped.
fn factory_buffer_pull_via_queue(
    host: &mut ListenHost,
    factory: factory_types::FactoryRef,
    port: factory_client::FactoryBufferPort,
    count: u16,
) -> Option<Option<factory_core::logistics::Stack>> {
    use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
    let mut batch = SegmentMutationBatch::new();
    batch.factory_buffer_pull(factory.local, port, count);
    let commit = host
        .commit_segment_batch(factory.segment, batch)
        .expect("segment exists")
        .expect("factory_buffer_pull commit should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::FactoryBufferPull(stack)) => Some(stack),
        None => None,
        other => panic!("expected OpResult::FactoryBufferPull, got {other:?}"),
    }
}

#[test]
fn offline_client_runs_ticks() {
    let mut client = ListenHost::new();

    // Add a segment
    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), empty_segment())
        .unwrap();

    // Run 100 ticks without any networking
    for i in 0..100 {
        let outputs = client.tick(vec![]);
        assert_tick_completed(&outputs);

        // Verify tick progression via segment
        let segment = client.universe().segment(SegmentId::new(0, 0)).unwrap();
        let segment_lock = segment.lock().unwrap();
        assert_eq!(segment_lock.current_tick(), i + 1);
    }
}

#[test]
fn offline_client_multiple_segments() {
    let mut client = ListenHost::new();

    // Add multiple segments
    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), empty_segment())
        .unwrap();
    client
        .insert_segment(WorldId(0), SegmentId::new(1, 0), empty_segment())
        .unwrap();
    client
        .insert_segment(WorldId(0), SegmentId::new(2, 0), empty_segment())
        .unwrap();

    assert_eq!(client.universe().segment_count(), 3);

    // Run a tick
    let outputs = client.tick(vec![]);
    assert_tick_completed(&outputs);
}

#[test]
fn offline_client_services_integration() {
    let mut client = ListenHost::new();

    // Add a segment
    let segment_id = SegmentId::new(42, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Initially no caches
    assert_eq!(client.services().belt_cache_count(), 0);
    assert_eq!(client.services().factory_cache_count(), 0);

    // Run a tick — belt cache creation is now gated on belt observation;
    // a segment with no observed belts gets no cache, avoiding unbounded
    // growth in loaded-but-unwatched segments.
    client.tick(vec![]);
    assert_eq!(client.services().belt_cache_count(), 0);
    assert!(client.services().belt_cache(segment_id).is_none());

    // Observing the segment's belts creates the cache infrastructure; with
    // no belts in this segment the observed list is empty so the cache
    // remains absent.
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);
    client.tick(vec![]);
    assert_eq!(client.services().belt_cache_count(), 0);

    // Manually create factory cache
    client
        .services_mut()
        .set_observed_factories(segment_id, &[]);
    assert_eq!(client.services().factory_cache_count(), 1);
}

#[test]
fn offline_client_world_access() {
    let mut client = ListenHost::new();

    // Add segment via client
    client
        .insert_segment(WorldId(0), SegmentId::new(0, 0), empty_segment())
        .unwrap();

    // Access universe directly
    assert_eq!(client.universe().segment_count(), 1);

    // Mutate universe directly
    client
        .insert_segment(WorldId(0), SegmentId::new(1, 0), empty_segment())
        .unwrap();

    assert_eq!(client.universe().segment_count(), 2);
}

/// Tests that items produced by a factory appear on the belt and can be observed
/// moving toward the destination over multiple ticks.
///
/// Uses explicit display assertions to verify belt state visually:
/// - Items enter at the BACK of the belt (right side in display)
/// - Items travel toward the FRONT (left side, marked with `F<`)
/// - Items exit to storage when they reach the front
///
/// The belt uses lazy evaluation with fast-forward: when it wakes after sleeping,
/// it advances items by the full elapsed time. The cache interpolates between
/// sync events for smooth rendering.
///
/// Timeline (5-slot belt, factory cycle = 3 ticks, belt speed = 1 slot/tick):
/// ```text
/// Tick 1-4: Factory producing, belt empty      F<[ _ _ _ _ _ ]
/// Tick 5:   First item enters at back          F<[ _ _ _ _ + ]
/// Tick 6:   Item moves (interpolated)          F<[ _ _ _ + _ ]
/// Tick 7:   Factory ready, second enters early F<[ _ _ + _ + ]
/// Tick 8:   Items move toward front            F<[ _ + _ + _ ]
/// Tick 9:   First reaches front and delivers   F<[ _ _ _ + _ ]
/// Tick 10:  Second advances toward front       F<[ _ _ + _ _ ]
/// Tick 11:  Second at slot 1, third enters     F<[ _ + _ _ + ]
/// ```
///
/// Note: The belt wakes when back_space >= ITEM_SIZE (to pull more items),
/// which happens at tick 6. Since the factory's second item is ready at
/// tick 7 (3-tick cycle), the second item enters at tick 7, not tick 8.
#[test]
fn belt_observation_sees_items_moving() {
    use factory_core::utils::builders::EdgeSpec;

    // Source produces 1 item (type 1) every 3 ticks
    let cycle_ticks: u16 = 3;
    let belt_slots = 5;

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        .storage(100, cfg)
        .edge(EdgeSpec::factory_to_storage(0, 0).with_belt(
            ITEM_SIZE as BeltDistance * belt_slots,
            ITEM_SIZE as BeltSpeed,
        ))
        .build_for_world(client.universe(), WorldId(0));

    // Verify the segment is properly constructed
    assert_eq!(segment.factory_count(), 1, "should have 1 factory");
    assert_eq!(segment.belts().len(), 1, "should have 1 belt");
    assert_eq!(segment.storages().len(), 1, "should have 1 storage");

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    let belt_id = BeltId::new(0);

    // Helper to get current belt display (interpolated at the given render tick).
    let get_display = |client: &mut ListenHost, tick: u32| -> String {
        let belt_cache = client.services_mut().belt_cache_mut(segment_id).unwrap();
        let state = belt_cache.get(belt_id).unwrap();
        state.display_at(RenderTick::at_tick(tick)).to_string()
    };

    // Tick 1-4: Factory is producing, belt is empty
    for tick in 1..=4 {
        client.tick(vec![]);
        assert_eq!(
            get_display(&mut client, tick),
            "F<[ _ _ _ _ _ ]",
            "tick {}: belt should be empty while factory produces first item",
            tick
        );
    }

    // Tick 5: First item enters belt at the BACK (rightmost slot)
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 5),
        "F<[ _ _ _ _ + ]",
        "tick 5: first item should enter at BACK of belt"
    );

    // Tick 6: Item moves toward front (interpolated by cache)
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 6),
        "F<[ _ _ _ + _ ]",
        "tick 6: item should move toward front (interpolated)"
    );

    // Tick 7: Factory completes second cycle, second item enters at back
    // Belt wakes when back_space >= ITEM_SIZE and factory has item ready
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 7),
        "F<[ _ _ + _ + ]",
        "tick 7: first at slot 2, second enters at back (factory ready)"
    );

    // Tick 8: Items move toward front
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 8),
        "F<[ _ + _ + _ ]",
        "tick 8: first at slot 1, second at slot 3"
    );

    // Tick 9: First item delivered, third item enters at back
    // Factory cycle: ticks 4, 7, 10 (3-tick cycle starting at tick 1)
    // With new wake scheduling, belt pulls as soon as factory is ready
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 9),
        "F<[ _ _ + _ + ]",
        "tick 9: first delivered, second at slot 2, third enters"
    );

    // Tick 10: Second item advances toward front, third moves
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 10),
        "F<[ _ + _ + _ ]",
        "tick 10: second at slot 1, third at slot 3"
    );

    // Tick 11: Second item delivered, fourth item enters at back
    client.tick(vec![]);
    assert_eq!(
        get_display(&mut client, 11),
        "F<[ _ _ + _ + ]",
        "tick 11: second delivered, third at slot 2, fourth enters"
    );

    // Verify storage received first item (second still on belt at slot 1)
    let storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].item_count(1)
    };
    assert!(
        storage_count >= 1,
        "storage should have received at least 1 item, got {}",
        storage_count
    );

    // Run more ticks to see the cycle repeat
    for tick in 12..=20 {
        client.tick(vec![]);
        let _display = get_display(&mut client, tick);
    }

    // Verify more items delivered
    let final_storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].item_count(1)
    };
    assert!(
        final_storage_count >= 4,
        "storage should have received more items, got {}",
        final_storage_count
    );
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

    let cycle_ticks: u16 = 2;
    let belt_slots = 5;

    let mut client = ListenHost::new();
    let config_id = slot_cfg(&mut client, 1);

    // Create segment with a fast factory, short belt, and tiny storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        // Storage with capacity of only 2 items - will fill quickly
        .storage(2, config_id)
        // Short belt: 5 slots
        .edge(EdgeSpec::factory_to_storage(0, 0).with_belt(
            ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
            ITEM_SIZE as BeltSpeed,
        ))
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    let belt_id = BeltId::new(0);

    // Run for enough ticks to produce many items (storage fills, belt backs up)
    // Factory produces 1 item every 2 ticks, so in 40 ticks we produce 20 items
    // Storage holds 2, belt holds 5, so items back up
    let ticks_to_run = 40;
    for _ in 0..ticks_to_run {
        client.tick(vec![]);
    }

    // Verify storage filled up
    let storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };
    assert_eq!(storage_count, 2, "storage should be full with 2 items");

    // Check belt directly for backup
    let (belt_item_count, empty_space_front) = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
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

    // Check belt cache reflects the backup using new SoA API
    // Items with multiplicity > 1 are expanded into individual entries
    let belt_cache = client
        .services_mut()
        .belt_cache_mut(segment_id)
        .expect("belt cache exists");
    let state = belt_cache.get_mut(belt_id).expect("belt cached");
    let distances = compute_distances(state, RenderTick::at_tick(ticks_to_run)).to_vec();
    let item_types = state.item_types().to_vec();

    // Should have at least one position entry
    assert!(
        !distances.is_empty(),
        "belt cache should show items on backed-up belt"
    );

    // === CRITICAL: Verify items pile up at the FRONT of the belt ===

    // Front item must be at distance 0 (stalled at front, not wrapped around)
    assert_eq!(
        distances[0], 0,
        "backed-up items must start at the FRONT of the belt (distance 0), got {}",
        distances[0]
    );

    // All items should be type 1
    for &item_type in &item_types {
        assert_eq!(item_type, 1, "all items should be type 1");
    }

    // Verify items are ordered from front to back (increasing distance)
    // This ensures no wrap-around or position corruption
    for (i, window) in distances.windows(2).enumerate() {
        assert!(
            window[0] <= window[1],
            "items must be ordered front-to-back: item {} at {} should be <= item {} at {}",
            i,
            window[0],
            i + 1,
            window[1]
        );
    }

    // Verify items are contiguous (backed up against each other, no gaps)
    // Each entry is now a single item (multiplicity expanded), so items are ITEM_SIZE apart
    for i in 0..distances.len().saturating_sub(1) {
        let prev_end = distances[i] + ITEM_SIZE as u32;
        assert_eq!(
            distances[i + 1],
            prev_end,
            "backed-up items must be contiguous: item {} ends at {}, but item {} starts at {} (expected {})",
            i,
            prev_end,
            i + 1,
            distances[i + 1],
            prev_end
        );
    }

    // Verify all items fit within belt length (no wrap-around)
    let belt_length = ITEM_SIZE as u32 * belt_slots as u32;
    for (i, &distance) in distances.iter().enumerate() {
        let item_end = distance + ITEM_SIZE as u32;
        assert!(
            item_end <= belt_length,
            "item {} extends past belt end: ends at {} but belt length is {} (wrap-around bug)",
            i,
            item_end,
            belt_length
        );
    }

    // Total items should reflect backup (each entry is now one item)
    let total_observed = distances.len();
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
    let cycle_ticks: u16 = 1;
    let belt_slots = 3;

    let mut client = ListenHost::new();
    let config_id = slot_cfg(&mut client, 1);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        // Tiny storage - fills immediately
        .storage(1, config_id)
        .edge(EdgeSpec::factory_to_storage(0, 0).with_belt(
            ITEM_SIZE as BeltDistance * belt_slots as BeltDistance,
            ITEM_SIZE as BeltSpeed,
        ))
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    let belt_id = BeltId::new(0);

    // Run enough ticks to fill storage and belt
    // Storage: 1 item, Belt: 3 items, so after 4+ items produced, should back up
    let ticks_to_run = 20;
    for _ in 0..ticks_to_run {
        client.tick(vec![]);
    }

    // Verify storage is full
    let storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };
    assert_eq!(storage_count, 1, "storage should be full");

    // Verify belt is backed up (has item at front)
    let (belt_item_count, belt_backed_up) = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        let belt = &segment.belts()[0];
        (belt.item_count(), belt.empty_space_front() == 0)
    };
    assert!(belt_backed_up, "belt should be backed up (item at front)");

    // Belt should be full (3 slots = 3 items)
    // Items are type 1 and will merge, so we check total item count using new SoA API
    // Items with multiplicity > 1 are expanded into individual entries
    let belt_cache = client
        .services_mut()
        .belt_cache_mut(segment_id)
        .expect("cache exists");
    let state = belt_cache.get_mut(belt_id).expect("belt cached");
    let distances = compute_distances(state, RenderTick::at_tick(ticks_to_run)).to_vec();

    // === CRITICAL: Verify backup starts at the FRONT ===

    // First item must be at distance 0 (front of belt)
    assert!(!distances.is_empty(), "belt cache should have items");
    assert_eq!(
        distances[0], 0,
        "backed-up items must start at FRONT of belt (distance 0), got {}",
        distances[0]
    );

    // Items must be contiguous (piled up against each other)
    // Each entry is now a single item (multiplicity expanded), so items are ITEM_SIZE apart
    let belt_length = ITEM_SIZE as u32 * belt_slots as u32;
    for i in 0..distances.len().saturating_sub(1) {
        let prev_end = distances[i] + ITEM_SIZE as u32;
        assert_eq!(
            distances[i + 1],
            prev_end,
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

    // Each entry is now one item (multiplicity expanded)
    let total_on_belt = distances.len() as u32;
    assert!(
        total_on_belt >= 3,
        "belt should have at least 3 items backed up, got {} (entries: {}, item_count: {})",
        total_on_belt,
        distances.len(),
        belt_item_count
    );

    // Record total items, run more ticks, verify no more items appear
    // (factory has stalled because it can't emit to full belt)
    let initial_total = storage_count + total_on_belt;

    // Run 10 more ticks
    for _ in 0..10 {
        client.tick(vec![]);
    }

    // Re-check counts
    let final_storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].total_item_count()
    };

    let belt_cache = client
        .services_mut()
        .belt_cache_mut(segment_id)
        .expect("cache exists");
    let state = belt_cache.get_mut(belt_id).expect("belt cached");
    // Each entry is now one item (multiplicity expanded)
    let final_belt_items =
        compute_distances(state, RenderTick::at_tick(ticks_to_run + 10)).len() as u32;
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

/// Tests sub-tick interpolation behavior on a stalled belt (source but no sink).
///
/// When a belt has items stalled at the front (no output to drain them), the cache
/// detects this and disables interpolation. Items maintain their synced positions
/// regardless of elapsed time, preventing visual artifacts.
///
/// ## What This Test Verifies
///
/// 1. **Item count remains constant** - no extra items spawn from interpolation
/// 2. **Stalled items maintain positions** - no visual piling at distance 0
/// 3. **No inter-frame jitter** - positions stay stable when stalled
#[test]
fn stalled_belt_interpolation_no_jitter() {
    use factory_core::logistics::{Belt, MultiStack};
    use factory_types::ITEM_SIZE;

    // Create a 5-slot belt with items stalled at the front
    // Layout: [item at front, item at slot 1, empty, empty, empty]
    let belt = Belt::with_state(
        ITEM_SIZE as BeltDistance * 5, // length = 5 slots
        ITEM_SIZE as BeltSpeed,        // speed = 1 slot per tick
        0,                             // empty_space_front = 0 (first item AT front)
        ITEM_SIZE as BeltDistance * 3, // empty_space_back = 3 slots empty at back
        vec![
            (MultiStack::new(1, 1), Some(0)), // Item type 1 at front, gap=0 to next
            (MultiStack::new(1, 1), None),    // Item type 1 right behind it (backed up)
        ],
    );

    let belt_id = BeltId::new(0);
    let sync_tick: u32 = 100;

    // Create cache and sync the belt
    let mut cache = factory_client::LocalBeltCache::new();
    cache.sync(belt_id, &belt, sync_tick);

    let entry = cache.get_mut(belt_id).expect("belt should be cached");

    // Verify the belt is detected as stalled
    assert!(
        entry.is_stalled(),
        "belt with items at front should be stalled"
    );

    // Verify initial state at sync_tick
    let initial_distances = compute_distances(entry, RenderTick::at_tick(sync_tick)).to_vec();
    assert_eq!(initial_distances.len(), 2, "should have 2 items");
    assert_eq!(initial_distances[0], 0, "first item at front (distance 0)");
    assert_eq!(
        initial_distances[1], ITEM_SIZE as u32,
        "second item one slot behind front"
    );

    // Record initial item count
    let initial_item_count = entry.num_stacks();

    // === KEY TEST: Query positions at future render ticks WITHOUT re-syncing ===
    // The belt is stalled, so interpolation is disabled.

    // Query at 10 ticks later (belt hasn't actually moved because it's stalled)
    let future_tick = sync_tick + 10;
    let future_distances = compute_distances(entry, RenderTick::at_tick(future_tick)).to_vec();

    // CRITICAL: Item count must not change during interpolation
    assert_eq!(
        future_distances.len(),
        initial_item_count,
        "FAIL: Item count changed during interpolation! Initial: {}, Future: {}.",
        initial_item_count,
        future_distances.len()
    );

    println!("Initial distances: {:?}", initial_distances);
    println!("Future distances (10 ticks later): {:?}", future_distances);

    // CRITICAL: Stalled items maintain their positions (no piling at distance 0)
    assert_eq!(
        future_distances, initial_distances,
        "Stalled belt items should maintain their synced positions. \
         Expected {:?}, got {:?}",
        initial_distances, future_distances
    );

    // Query at sub-tick (fractional) - should also stay stable
    let fractional_tick = RenderTick::new(sync_tick + 5, 0.5);
    let fractional_distances = compute_distances(entry, fractional_tick);
    assert_eq!(
        fractional_distances, initial_distances,
        "Stalled belt fractional positions should stay stable"
    );

    // === Verify no inter-frame jitter ===
    // Stalled belts should have identical positions across all frames

    let frame_0 = compute_distances(entry, RenderTick::new(sync_tick, 0.0)).to_vec();
    let frame_1 = compute_distances(entry, RenderTick::new(sync_tick, 0.1)).to_vec();
    let frame_2 = compute_distances(entry, RenderTick::new(sync_tick, 0.2)).to_vec();

    assert_eq!(
        frame_0, frame_1,
        "stalled belt positions should not change between frames"
    );
    assert_eq!(
        frame_1, frame_2,
        "stalled belt positions should not change between frames"
    );

    // Verify positions are stable across many frames
    for f in 0..=10 {
        let fraction = f as f32 * 0.1;
        let current = compute_distances(entry, RenderTick::new(sync_tick, fraction));
        assert_eq!(
            current, initial_distances,
            "stalled belt positions should be stable at fraction {}",
            fraction
        );
    }
}

/// Tests the specific scenario: source factory produces to a belt with NO sink.
/// Items should fill the belt, stall at the front, and maintain stable positions.
///
/// ## Scenario
///
/// A factory outputs items to a belt that has no sink (dead end). Items travel
/// down the belt, reach the front, and stall. The belt fills up completely
/// and the factory eventually stalls because it can't emit more items.
///
/// ## What This Test Verifies
///
/// 1. Items properly fill the belt from back to front
/// 2. Full belt rejects additional items
/// 3. Item count remains constant during interpolation (no spawning bug)
/// 4. Stalled items maintain their positions (no piling at distance 0)
#[test]
fn belt_with_source_no_sink_fills_and_stalls() {
    use factory_core::logistics::testing::BeltEndpoints;
    use factory_core::logistics::{Belt, StackSizeConfig};
    use factory_types::ITEM_SIZE;

    let config = StackSizeConfig::default();
    // Create a 5-slot belt with no sink
    let mut belt = Belt::new(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed);
    let belt_id = BeltId::new(0);

    use factory_core::logistics::Stack;

    // Add items one at a time, advancing the belt between each to make room
    for i in 0..5 {
        let added = belt.add_item(Stack::new(1, 1));
        assert!(added, "should be able to add item {} to non-full belt", i);

        // Advance 1 tick to move item forward and make room at back (except last item)
        if i < 4 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }
    }

    // Run the belt more to compress items at the front (no output to drain)
    for _ in 0..10 {
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
    }

    // Verify items are stalled at front
    assert_eq!(
        belt.empty_space_front(),
        0,
        "items should be stalled at front"
    );

    // The belt should be full (5 items backed up)
    let item_count: u32 = belt.item_positions().map(|p| p.multiplicity).sum();
    assert_eq!(item_count, 5, "belt should have exactly 5 items");

    // Try to add another item - should fail (belt is full)
    let added = belt.add_item(Stack::new(1, 1));
    assert!(!added, "should not be able to add to full belt");

    // Sync to cache and verify positions at sync tick
    let sync_tick: u32 = 100;
    let mut cache = factory_client::LocalBeltCache::new();
    cache.sync(belt_id, &belt, sync_tick);

    let entry = cache.get_mut(belt_id).expect("belt should be cached");

    // Verify the belt is detected as stalled
    assert!(
        entry.is_stalled(),
        "full belt with items at front should be stalled"
    );

    let initial_distances = compute_distances(entry, RenderTick::at_tick(sync_tick)).to_vec();

    println!("Stalled belt positions at sync: {:?}", initial_distances);
    println!("Number of entries: {}", initial_distances.len());

    // Verify correct positions at sync tick
    assert_eq!(
        initial_distances.len(),
        5,
        "cache should show exactly 5 item positions (expanded from multiplicity)"
    );

    // Items should be contiguous at front: 0, ITEM_SIZE, 2*ITEM_SIZE, ...
    for (i, &dist) in initial_distances.iter().enumerate() {
        let expected = (i as u32) * ITEM_SIZE as u32;
        assert_eq!(
            dist, expected,
            "item {} should be at distance {}, got {}",
            i, expected, dist
        );
    }

    // === CRITICAL: Verify no extra items spawn at future ticks ===
    let future_tick = sync_tick + 100;
    let future_distances = compute_distances(entry, RenderTick::at_tick(future_tick)).to_vec();

    assert_eq!(
        future_distances.len(),
        5,
        "FAIL: Item count changed! Initial: 5, Future: {}.",
        future_distances.len()
    );

    println!(
        "Stalled belt positions at future tick: {:?}",
        future_distances
    );

    // CRITICAL: Stalled items maintain their positions (no piling at distance 0)
    assert_eq!(
        future_distances, initial_distances,
        "Stalled belt items should maintain their synced positions. \
         Expected {:?}, got {:?}",
        initial_distances, future_distances
    );
}

/// Tests belt invariants when a slow belt backs up due to production exceeding consumption.
///
/// Setup:
/// - Slow belt: 10 slots, speed = 4 units/tick (much slower than ITEM_SIZE = 128)
/// - Source factory: produces 1 item every 60 ticks
/// - Sink factory: consumes 1 item every 90 ticks
///
/// Since production (1 item/60 ticks) exceeds consumption (1 item/90 ticks), the belt
/// gradually fills up and backs up. This exercises the belt compression logic when
/// items can't drain to the output.
///
/// Regression test for a bug where drain_to_output incorrectly added movement distance
/// to both empty_space_front AND empty_space_back, breaking the belt invariant.
#[test]
#[cfg(feature = "sanity-check")]
fn slow_belt_backup_maintains_invariants() {
    use factory_core::utils::builders::EdgeSpec;

    // Slow belt configuration
    const BELT_LENGTH: BeltDistance = ITEM_SIZE as BeltDistance * 10; // 10 slots = 1280 units
    const BELT_SPEED: BeltSpeed = 4; // Very slow: 4 units/tick (vs ITEM_SIZE = 128)
    const ITEM_TYPE: u16 = 1;

    // Source produces slightly faster than sink consumes
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_TYPE, 1, 60)) // 1 item every 60 ticks
        .factory(FactoryBuilder::sink(vec![(ITEM_TYPE, 1)], 90)) // 1 item every 90 ticks
        .edge(EdgeSpec::factory_to_factory(0, 0, 1, 0).with_belt(BELT_LENGTH, BELT_SPEED))
        .build();

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    // Run for many ticks to let the belt fill up and back up.
    // The bug manifested after ~2000 ticks when belt compression accumulated errors.
    for _ in 0..5000u64 {
        client.tick(vec![]);

        // Access the segment and check belt invariants after each tick
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();

        for belt in segment.belts() {
            belt.sanity_check();
        }
    }
}

// =============================================================================
// FactoryStatus Cache Integration Tests
// =============================================================================

/// Tests that a source factory's InCycle status is correctly synced to the cache.
///
/// A source factory produces items without inputs. It will immediately start
/// a cycle when it can, so we verify InCycle status during production.
#[test]
fn factory_status_source_in_cycle() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Source produces 1 item every 10 ticks (long enough to reliably observe InCycle)
    let cycle_ticks: u16 = 10;

    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, cycle_ticks))
        .storage(100, cfg)
        .edge(factory_core::utils::builders::EdgeSpec::factory_to_storage(
            0, 0,
        ))
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe this factory so it gets synced
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);

    // Run one tick - factory should start its cycle
    client.tick(vec![]);

    // Verify status is InCycle (mid-production)
    let status = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(
        status,
        FactoryStatus::InCycle,
        "factory should be InCycle after starting production"
    );

    // Also verify is_producing() helper
    let is_producing = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .is_producing();
    assert!(is_producing, "is_producing() should be true when InCycle");
}

/// Tests that a processor factory correctly reports WaitingForInputs when input buffers are empty.
#[test]
fn factory_status_waiting_for_inputs() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Processor that requires item type 1 to produce item type 2
    // With no input source, it will always be WaitingForInputs
    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 5))
        .storage(100, cfg)
        .edge(factory_core::utils::builders::EdgeSpec::factory_to_storage(
            0, 0,
        ))
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe this factory
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);

    // Run a tick
    client.tick(vec![]);

    // Verify status is WaitingForInputs
    let status = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(
        status,
        FactoryStatus::WaitingForInputs,
        "processor with no inputs should be WaitingForInputs"
    );
}

/// Tests that a factory correctly reports OutputsFull when output buffers are full.
#[test]
fn factory_status_outputs_full() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Source factory with a 2-tick cycle and very small output buffer (capacity 1)
    // After first cycle completes, output buffer fills, then factory can't start new cycle
    let mut client = ListenHost::new();
    let limited_cfg = client.add_slot_limit_config(SlotLimitConfig::new(1));

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 2).with_slot_limit_config(limited_cfg))
        // No edge - output has nowhere to go, will fill up
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe this factory
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);

    // Run enough ticks to fill output buffer and complete cycle
    // Tick 1: Factory starts cycle (remaining = cycle_ticks - 1 = 1)
    // Tick 2: Factory completes cycle, emits to output buffer (now full)
    // Tick 3: Factory tries to start new cycle, but output is full -> OutputsFull
    for _ in 0..10 {
        client.tick(vec![]);
    }

    // Verify status is OutputsFull
    let status = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(
        status,
        FactoryStatus::OutputsFull,
        "source with full output buffer should be OutputsFull"
    );
}

/// Tests that a factory transitions from InCycle to OutputsFull when output backs up.
///
/// This test verifies that the status correctly transitions:
/// 1. InCycle (producing)
/// 2. OutputsFull (output buffer filled, can't emit)
#[test]
fn factory_status_transitions_to_outputs_full() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Source with 3-tick cycle and small output buffer (capacity 1)
    let mut client = ListenHost::new();
    let limited_cfg = client.add_slot_limit_config(SlotLimitConfig::new(1));

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3).with_slot_limit_config(limited_cfg))
        // No edge - output has nowhere to go
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe this factory
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);

    // Track status transitions
    let mut statuses_seen = vec![];

    // Run until we see OutputsFull
    for _ in 0..20 {
        client.tick(vec![]);

        let status = client
            .services()
            .factory_cache(segment_id)
            .unwrap()
            .get(factory_id)
            .unwrap()
            .status();

        // Record new statuses
        if statuses_seen.last() != Some(&status) {
            statuses_seen.push(status);
        }
    }

    // Should have seen InCycle first, then OutputsFull
    assert!(
        statuses_seen.contains(&FactoryStatus::InCycle),
        "should have seen InCycle status"
    );
    assert!(
        statuses_seen.contains(&FactoryStatus::OutputsFull),
        "should have seen OutputsFull status"
    );

    // Verify the transition order: InCycle should come before OutputsFull
    let in_cycle_idx = statuses_seen
        .iter()
        .position(|s| *s == FactoryStatus::InCycle);
    let outputs_full_idx = statuses_seen
        .iter()
        .position(|s| *s == FactoryStatus::OutputsFull);
    assert!(
        in_cycle_idx < outputs_full_idx,
        "InCycle should come before OutputsFull"
    );
}

/// Tests that a sink factory (no outputs) correctly reports WaitingForInputs
/// when it has nothing to consume.
#[test]
fn factory_status_sink_waiting_for_inputs() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Sink that consumes item type 1
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::sink(vec![(1, 1)], 5))
        .build();

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);

    // Observe this factory
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);

    // Run a tick
    client.tick(vec![]);

    // Verify status is WaitingForInputs
    let status = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(
        status,
        FactoryStatus::WaitingForInputs,
        "sink with no inputs should be WaitingForInputs"
    );
}

/// Tests that a processor transitions from WaitingForInputs to InCycle
/// when items are provided via a belt, tracking status changes through the cache.
#[test]
fn factory_status_processor_transitions() {
    use factory_core::production::FactoryStatus;
    use factory_core::utils::builders::EdgeSpec;
    use factory_types::FactoryId;

    // Source feeds processor through a belt (adds travel time)
    // Source cycle = 10 ticks, belt = 5 slots at 1 slot/tick = 5 ticks travel
    // So processor won't get first item until tick ~15
    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 10)) // Produces item 1 every 10 ticks
        .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 3))
        .storage(100, cfg)
        // Belt from source to processor
        .edge(
            EdgeSpec::factory_to_factory(0, 0, 1, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .edge(EdgeSpec::factory_to_storage(1, 0))
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let processor_id = FactoryId::new(1);

    // Observe the processor
    client
        .services_mut()
        .set_observed_factories(segment_id, &[processor_id]);

    // Track status transitions
    let mut statuses_seen = vec![];

    // Run enough ticks to see transitions
    for _ in 0..40 {
        client.tick(vec![]);

        let status = client
            .services()
            .factory_cache(segment_id)
            .unwrap()
            .get(processor_id)
            .unwrap()
            .status();

        if statuses_seen.last() != Some(&status) {
            statuses_seen.push(status);
        }
    }

    // Should have seen WaitingForInputs (before item arrives from belt)
    assert!(
        statuses_seen.contains(&FactoryStatus::WaitingForInputs),
        "should have seen WaitingForInputs, got {:?}",
        statuses_seen
    );

    // Should have seen InCycle (after receiving input)
    assert!(
        statuses_seen.contains(&FactoryStatus::InCycle),
        "should have seen InCycle after receiving input, got {:?}",
        statuses_seen
    );

    // Verify that items were actually processed by checking storage
    let storage_count = {
        let segment_arc = client.universe().segment(segment_id).unwrap();
        let segment = segment_arc.lock().unwrap();
        segment.storages()[0].item_count(2) // Item type 2 produced by processor
    };
    assert!(
        storage_count >= 1,
        "processor should have produced at least 1 item, got {}",
        storage_count
    );
}

// =========================================================================
// Power Status Tests
// =========================================================================

/// Tests that a consumer factory without power correctly reports NoPower status.
///
/// A consumer attached to a power network with no generators should have:
/// - 0% power satisfaction
/// - FactoryStatus::NoPower
#[test]
fn factory_status_no_power_when_network_empty() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    let mut client = ListenHost::new();

    // Create power node with NO generators
    let power_node_id = client.add_power_node(WorldId(0));

    // Build segment with consumer factory attached to the powerless network
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node_id, 100))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = client.add_segment(WorldId(0), segment).unwrap();
    let factory_id = FactoryId::new(0);

    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(factory_id).unwrap();

    assert_eq!(
        entry.status(),
        FactoryStatus::NoPower,
        "consumer with no power should have NoPower status"
    );
    assert_eq!(
        entry.power_satisfaction(),
        0,
        "consumer with no power should have 0 satisfaction"
    );
}

/// Tests that a producer factory always has 100% satisfaction.
///
/// Producer factories (fuel generators) produce power, they don't consume it.
/// They should always have full satisfaction regardless of network state.
#[test]
fn factory_status_producer_has_full_satisfaction() {
    use factory_core::power::POWER_SCALE;
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    const FUEL: u16 = 50;

    let mut client = ListenHost::new();
    let power_node_id = client.add_power_node(WorldId(0));
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Producer factory (fuel generator) with fuel input
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, FUEL, 100) // Fuel source
        .factory(FactoryBuilder::sink(vec![(FUEL, 1)], 5).with_power_producer(power_node_id, 200))
        .storage(100, cfg) // Not used but keeps structure consistent
        .connect_storage_to_factory(0, 0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = client.add_segment(WorldId(0), segment).unwrap();
    let producer_id = FactoryId::new(0);

    client
        .services_mut()
        .set_observed_factories(segment_id, &[producer_id]);

    // Run enough ticks for fuel to transfer and factory to start
    let mut saw_in_cycle = false;
    for _ in 0..20 {
        client.tick(vec![]);

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(producer_id).unwrap();

        // Verify satisfaction is always 100% for a producer
        assert_eq!(
            entry.power_satisfaction(),
            POWER_SCALE,
            "producer should have 100% satisfaction ({}), got {}",
            POWER_SCALE,
            entry.power_satisfaction()
        );

        // Producer should never be NoPower
        assert_ne!(
            entry.status(),
            FactoryStatus::NoPower,
            "producer should never be NoPower"
        );

        if entry.status() == FactoryStatus::InCycle {
            saw_in_cycle = true;
        }
    }

    assert!(
        saw_in_cycle,
        "producer with fuel should eventually be InCycle"
    );
}

/// Tests factory transitions from NoPower to InCycle when power becomes available.
///
/// Setup:
/// - Fuel generator + consumer on same network
/// - Initially no fuel → no power → consumer is NoPower
/// - Fuel arrives → generator runs → network has power → consumer becomes InCycle
#[test]
fn factory_status_transitions_no_power_to_in_cycle() {
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    const FUEL: u16 = 50;
    const ITEM_A: u16 = 1;

    let mut client = ListenHost::new();
    let power_node_id = client.add_power_node(WorldId(0));
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        // Storage 0: fuel source (starts with fuel)
        .storage_with_items(cfg, FUEL, 100)
        // Factory 0: fuel generator (consumes fuel, produces power)
        .factory(FactoryBuilder::sink(vec![(FUEL, 1)], 3).with_power_producer(power_node_id, 500))
        // Factory 1: consumer (produces items, needs power)
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node_id, 100))
        // Storage 1: output collection
        .storage(100, cfg)
        // Connect: Storage0 → PowerProducer
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = client.add_segment(WorldId(0), segment).unwrap();
    let consumer_id = FactoryId::new(1);

    client
        .services_mut()
        .set_observed_factories(segment_id, &[consumer_id]);

    let mut saw_no_power = false;
    let mut saw_in_cycle_after_no_power = false;

    // Run enough ticks for power to come online and consumer to start
    for _ in 0..30 {
        client.tick(vec![]);

        let status = client
            .services()
            .factory_cache(segment_id)
            .unwrap()
            .get(consumer_id)
            .unwrap()
            .status();

        if status == FactoryStatus::NoPower {
            saw_no_power = true;
        }
        if saw_no_power && status == FactoryStatus::InCycle {
            saw_in_cycle_after_no_power = true;
        }
    }

    assert!(
        saw_no_power,
        "consumer should have been NoPower initially (before generator started)"
    );
    assert!(
        saw_in_cycle_after_no_power,
        "consumer should transition to InCycle after power becomes available"
    );
}

/// Tests that an unpowered factory (PowerRole::None) has 100% satisfaction.
///
/// Factories without power requirements should:
/// - Have 100% power satisfaction
/// - Never report NoPower status
#[test]
fn factory_status_unpowered_has_full_satisfaction() {
    use factory_core::power::POWER_SCALE;
    use factory_core::production::FactoryStatus;
    use factory_types::FactoryId;

    // Factory with no power configuration (default PowerRole::None)
    let mut client = ListenHost::new();
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(client.universe(), WorldId(0));

    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let factory_id = FactoryId::new(0);
    client
        .services_mut()
        .set_observed_factories(segment_id, &[factory_id]);
    client.tick(vec![]);

    let entry = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap();

    assert_eq!(
        entry.power_satisfaction(),
        POWER_SCALE,
        "unpowered factory should have 100% satisfaction"
    );
    assert_eq!(
        entry.status(),
        FactoryStatus::InCycle,
        "unpowered factory should be InCycle (not NoPower)"
    );
}

/// Verifies that observing a no-recipe factory immediately syncs correct state
/// without requiring a tick. No-recipe factories never wake, so observation
/// must populate the cache entry eagerly.
#[test]
fn no_recipe_factory_syncs_on_observation() {
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::PowerRole;

    // Create a segment with a no-recipe factory via mutation
    let mut segment = empty_segment();
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::without_recipe(
            PowerRole::None,
            0,
            0,
            SlotLimitConfigId(0),
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    // Observe the factory WITHOUT ticking — this should eagerly sync the entry
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);

    let entry = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .expect("cache entry should exist after observation without ticking");

    assert_eq!(
        entry.status(),
        FactoryStatus::NoRecipe,
        "no-recipe factory should have NoRecipe status immediately after observation"
    );
    assert_eq!(
        entry.progress(RenderTick::at_tick(0)),
        0.0,
        "no-recipe factory should have 0% progress"
    );
}

/// Tests that when a fuel generator runs out of fuel:
/// 1. Consumer factory transitions from InCycle to NoPower
/// 2. Factory cache shows 0% power satisfaction
/// 3. Power node stats show 0% satisfaction on the network
///
/// This is the reverse of `factory_status_transitions_no_power_to_in_cycle`:
/// power starts available, then fuel depletes and everything shuts down.
///
/// Uses the mutation API (the real client path) rather than SegmentBuilder.
#[test]
fn factory_status_transitions_in_cycle_to_no_power_on_fuel_depletion() {
    use factory_core::logistics::stack::Stack;
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    const FUEL: u16 = 50;
    const ITEM_A: u16 = 1;

    let mut client = ListenHost::new();
    let power_node_id = client.add_power_node(WorldId(0));
    let network_id = client
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create empty segment, then mutate to add factories and connections
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        // Storage 0: limited fuel (3 items = 3 generator cycles)
        let fuel_storage = batch.add_storage(StorageSpec::with_contents(
            100,
            cfg,
            vec![Stack::new(FUEL, 3)],
        ));

        // Factory 0: fuel generator (consumes fuel, produces power)
        let mut generator_spec = FactorySpec::simple(
            vec![ItemBatch {
                item_type: FUEL,
                quantity: 1,
            }],
            vec![],
            5, // 5 ticks per cycle
            1, // 1 input slot
            0, // 0 output slots
            cfg,
        )
        .with_power_producer(500);
        generator_spec.power_node_id = Some(power_node_id.local);
        let generator = batch.add_factory(generator_spec);

        // Factory 1: consumer (produces items, needs power)
        let mut consumer_spec = FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: ITEM_A,
                quantity: 1,
            }],
            5, // 5 ticks per cycle
            0, // 0 input slots
            1, // 1 output slot
            cfg,
        )
        .with_power_consumer(100);
        consumer_spec.power_node_id = Some(power_node_id.local);
        let consumer = batch.add_factory(consumer_spec);

        // Storage 1: output collection
        let output_storage = batch.add_storage(StorageSpec::new(100, cfg));

        // Belt: Storage0 → Generator (input 0)
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(fuel_storage, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(generator, 0)),
            belt_length: 128,
            belt_speed: 128,
        });

        // Belt: Consumer (output 0) → Storage1
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(consumer, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(output_storage, 0)),
            belt_length: 128,
            belt_speed: 128,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let consumer_id = commit.added_factories[1]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    client
        .services_mut()
        .set_observed_factories(segment_id, &[consumer_id]);

    let mut saw_in_cycle = false;
    let mut saw_no_power_after_in_cycle = false;

    // Run enough ticks for fuel to bootstrap power, consumer to produce, then fuel to deplete
    for _ in 0..100 {
        client.tick(vec![]);

        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(consumer_id).unwrap();
        let status = entry.status();

        if status == FactoryStatus::InCycle {
            saw_in_cycle = true;
        }
        if saw_in_cycle && status == FactoryStatus::NoPower {
            saw_no_power_after_in_cycle = true;
        }
    }

    assert!(
        saw_in_cycle,
        "consumer should have been InCycle while fuel generator was running"
    );
    assert!(
        saw_no_power_after_in_cycle,
        "consumer should transition to NoPower after fuel depletion"
    );

    // Verify final client state: factory cache shows NoPower with 0% satisfaction
    let cache = client.services().factory_cache(segment_id).unwrap();
    let entry = cache.get(consumer_id).unwrap();
    assert_eq!(
        entry.status(),
        FactoryStatus::NoPower,
        "consumer should be NoPower after fuel depletion"
    );
    assert_eq!(
        entry.power_satisfaction(),
        0,
        "consumer power satisfaction should be 0% after fuel depletion"
    );

    // Verify power node stats show 0% satisfaction
    let node_stats = client
        .power_node_stats(power_node_id)
        .expect("power node should have stats");
    assert_eq!(
        node_stats.satisfaction, 0,
        "power node satisfaction should be 0% after fuel depletion"
    );

    // Also verify via network-level query
    assert_eq!(
        client.power_satisfaction(network_id),
        0,
        "network satisfaction should be 0% after fuel depletion"
    );

    // Verify the network has no production
    let net_stats = client
        .network_stats(network_id)
        .expect("network should have stats");
    assert_eq!(
        net_stats.production, 0,
        "network production should be 0 after all generators offline"
    );
    assert!(
        !net_stats.is_full_power(),
        "network should NOT be at full power"
    );
}

/// Tests that attaching a running fuel generator to a power pole correctly
/// reports its online capacity to the network.
///
/// Bug scenario:
/// 1. Fuel generator created without power node, starts burning fuel (is_online = true)
/// 2. Generator gets attached to a power pole that has a consumer (miner)
/// 3. Without the fix: network never gets report_capacity_online, so consumer has 0% power
/// 4. When fuel runs out, report_capacity_offline subtracts from 0 → underflow → infinite power
///
/// With the fix: attach_to_power_node checks is_online and reports capacity,
/// so the consumer gets power immediately and fuel depletion correctly drops to 0%.
#[test]
fn attach_running_generator_to_power_node_reports_online_capacity() {
    use factory_core::logistics::stack::Stack;
    use factory_core::power::POWER_SCALE;
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::{FactoryRef, ItemBatch, PoweredEntityId};

    const FUEL: u16 = 50;
    const ITEM_A: u16 = 1;

    let mut client = ListenHost::new();

    // Power pole for the miner (consumer) — generator will be attached here later
    let miner_node = client.add_power_node(WorldId(0));
    let cfg = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create empty segment, then add entities via mutation API
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Verify node has a network (used by mutation to resolve factory network_id)
    assert!(client.network_for_node(miner_node).is_some());

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        // Storage 0: fuel (20 items — enough to outlast the attach + verify phase)
        let fuel_storage = batch.add_storage(StorageSpec::with_contents(
            100,
            cfg,
            vec![Stack::new(FUEL, 20)],
        ));

        // Factory 0: fuel generator — power role set but NO power node yet
        // (will be attached to the pole later, simulating late wiring)
        let generator = batch.add_factory(
            FactorySpec::simple(
                vec![ItemBatch {
                    item_type: FUEL,
                    quantity: 1,
                }],
                vec![],
                5,
                1,
                0,
                cfg,
            )
            .with_power_producer(500),
        );

        // Factory 1: consumer (miner) — on the power pole
        let mut consumer_spec = FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: ITEM_A,
                quantity: 1,
            }],
            5,
            0,
            1,
            cfg,
        )
        .with_power_consumer(100);
        consumer_spec.power_node_id = Some(miner_node.local);
        let consumer = batch.add_factory(consumer_spec);

        // Storage 1: output collection
        let output_storage = batch.add_storage(StorageSpec::new(100, cfg));

        // Belt: fuel storage → generator
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(fuel_storage, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(generator, 0)),
            belt_length: 128,
            belt_speed: 128,
        });

        // Belt: consumer → output storage
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(consumer, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(output_storage, 0)),
            belt_length: 128,
            belt_speed: 128,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let generator_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let consumer_id = commit.added_factories[1]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    client
        .services_mut()
        .set_observed_factories(segment_id, &[generator_id, consumer_id]);

    // Phase 1: Let the generator start burning fuel (no power node yet)
    // Consumer should be NoPower (no generators on its network)
    for _ in 0..10 {
        client.tick(vec![]);
    }

    let cache = client.services().factory_cache(segment_id).unwrap();
    let consumer_entry = cache.get(consumer_id).unwrap();
    assert_eq!(
        consumer_entry.status(),
        FactoryStatus::NoPower,
        "consumer should have NoPower before generator is attached"
    );

    // Phase 2: Attach the (already running) generator to the miner's power pole
    let generator_ref = FactoryRef::new(segment_id, generator_id);
    client
        .attach_to_power_node(PoweredEntityId::Factory(generator_ref), miner_node)
        .expect("attach should succeed");

    // After attaching, the generator's online capacity should be reported
    // to the network — consumer should get power within a few ticks
    let network_id = client.network_for_node(miner_node).unwrap();
    let mut saw_full_satisfaction = false;
    let mut saw_consumer_powered = false;
    for _ in 0..20 {
        client.tick(vec![]);
        let satisfaction = client.power_satisfaction(network_id);
        if satisfaction == POWER_SCALE {
            saw_full_satisfaction = true;
        }
        let cache = client.services().factory_cache(segment_id).unwrap();
        let entry = cache.get(consumer_id).unwrap();
        if saw_full_satisfaction && entry.status() != FactoryStatus::NoPower {
            saw_consumer_powered = true;
        }
    }

    assert!(
        saw_full_satisfaction,
        "network should reach 100% satisfaction after attaching running generator"
    );
    assert!(
        saw_consumer_powered,
        "consumer should get power after generator is attached"
    );

    // Phase 3: Let fuel deplete — satisfaction should drop to 0, NOT overflow
    // 20 fuel items × 5 tick cycle = ~100 ticks. Run 200 to be safe.
    for _ in 0..200 {
        client.tick(vec![]);
    }

    let final_satisfaction = client.power_satisfaction(network_id);
    assert_eq!(
        final_satisfaction, 0,
        "satisfaction should be 0% after fuel depletion, not overflowed to infinite"
    );

    let cache = client.services().factory_cache(segment_id).unwrap();
    let consumer_entry = cache.get(consumer_id).unwrap();
    assert_eq!(
        consumer_entry.status(),
        FactoryStatus::NoPower,
        "consumer should be NoPower after fuel depletion"
    );
    assert_eq!(
        consumer_entry.power_satisfaction(),
        0,
        "consumer satisfaction should be 0% after fuel depletion"
    );

    let node_stats = client
        .power_node_stats(miner_node)
        .expect("power node should have stats");
    assert_eq!(
        node_stats.satisfaction, 0,
        "power pole should show 0% satisfaction after fuel depletion"
    );
}

// =========================================================================
// Belt Drain Rate Tests (Mutation API + Belt Cache)
// =========================================================================

/// Verify that the belt cache reports the correct number of items as a slow
/// belt (speed=1) drains items to storage at 1 per 128 ticks.
///
/// Source factory (1 item/tick) → 4-slot belt (speed=1) → storage, built via
/// the mutation API through `NetworkedClient`. After priming, the cache's
/// `num_stacks()` should decrease by exactly 1 each ~128-tick window, and the
/// reported positions should be valid.
#[test]
fn belt_cache_reflects_drain_rate_slow_belt() {
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = slot_cfg(&mut client, 100);
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            1, // 1 item/tick
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: 1,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();
    let storage_id = commit.added_storages[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    let storage_ref = factory_types::StorageRef::new(segment_id, storage_id);

    // Observe the segment's belts so the cache is populated during sync.
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Phase 1 — prime the belt: first item arrives around tick 385-400.
    // Run 400 ticks to match the factory-core drain rate test timing.
    for _ in 0..400 {
        client.tick(vec![]);
    }
    let tick = client.current_tick();

    // Belt cache should exist and have items on it.
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id).expect("belt cached");
    let stacks_after_prime = entry.num_stacks();
    assert!(
        stacks_after_prime >= 3,
        "belt should have filled during priming, got {stacks_after_prime} stacks"
    );

    // Distances should all be within belt length and ordered front-to-back.
    let distances = compute_distances(entry, RenderTick::at_tick(tick)).to_vec();
    for w in distances.windows(2) {
        assert!(w[0] <= w[1], "distances should be ordered, got {:?}", w);
    }
    let belt_length = ITEM_SIZE as u32 * 4;
    for &d in &distances {
        assert!(
            d < belt_length,
            "distance {d} exceeds belt length {belt_length}"
        );
    }

    // At this point exactly 1 item should have reached storage.
    let items_in_storage = client.storage_item_count(storage_ref).unwrap();
    assert_eq!(
        items_in_storage, 1,
        "exactly 1 item should have drained to storage by tick 400, got {items_in_storage}"
    );

    // Phase 2 — steady state: run 128-tick windows and verify exactly 1 more
    // item arrives in storage per window.
    let baseline = client.storage_item_count(storage_ref).unwrap();
    for _ in 0..128 {
        client.tick(vec![]);
    }
    let after_one_window = client.storage_item_count(storage_ref).unwrap();
    assert_eq!(
        after_one_window - baseline,
        1,
        "exactly 1 item should drain per 128-tick window at speed=1, \
         got {} (baseline {baseline}, after {after_one_window})",
        after_one_window - baseline
    );

    // Run another 128-tick window.
    for _ in 0..128 {
        client.tick(vec![]);
    }
    let after_two_windows = client.storage_item_count(storage_ref).unwrap();
    assert_eq!(
        after_two_windows - baseline,
        2,
        "exactly 2 items should drain in 2×128 ticks at speed=1, \
         got {} (baseline {baseline}, after {after_two_windows})",
        after_two_windows - baseline
    );

    // Belt cache should still report valid positions after draining.
    let tick = client.current_tick();
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id).expect("belt cached");
    let final_distances = compute_distances(entry, RenderTick::at_tick(tick));
    assert!(
        !final_distances.is_empty(),
        "belt cache should still have items (source keeps filling)"
    );
}

/// Verify that the belt cache correctly reflects steady-state throughput on a
/// full-speed belt (speed=ITEM_SIZE): 1 item per tick drains to storage.
#[test]
fn belt_cache_reflects_drain_rate_full_speed() {
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = slot_cfg(&mut client, 100);
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            1, // 1 item/tick
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
            belt_length: ITEM_SIZE as BeltDistance * 10,
            belt_speed: ITEM_SIZE as BeltSpeed,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();
    let storage_id = commit.added_storages[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    let storage_ref = factory_types::StorageRef::new(segment_id, storage_id);

    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Prime: 9 ticks for first item to traverse 10-slot belt.
    for _ in 0..12 {
        client.tick(vec![]);
    }

    // Belt cache should have items and positions should be valid.
    let tick = client.current_tick();
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id).expect("belt cached");
    let stacks = entry.num_stacks();
    assert!(
        stacks >= 1,
        "belt cache should have items after priming, got {stacks}"
    );
    let initial_distances = compute_distances(entry, RenderTick::at_tick(tick));
    assert!(
        !initial_distances.is_empty(),
        "distances should be populated after priming"
    );

    // Steady state: exactly 1 item/tick for 100 ticks.
    let baseline = client.storage_item_count(storage_ref).unwrap();
    for _ in 0..100 {
        client.tick(vec![]);
    }
    let after_100 = client.storage_item_count(storage_ref).unwrap();
    assert_eq!(
        after_100 - baseline,
        100,
        "full-speed belt should drain exactly 1 item/tick, got {} in 100 ticks",
        after_100 - baseline
    );

    // Belt cache should still have items (source keeps producing).
    let tick = client.current_tick();
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id).expect("belt cached");
    let final_stacks = entry.num_stacks();
    assert!(
        final_stacks >= 1,
        "belt cache should still show items in steady state, got {final_stacks}"
    );
    // Distances should still be valid and ordered.
    let final_distances = compute_distances(entry, RenderTick::at_tick(tick)).to_vec();
    for w in final_distances.windows(2) {
        assert!(w[0] <= w[1], "distances should remain ordered: {:?}", w);
    }
}

// =========================================================================
// Cache Staleness Regression Tests
// =========================================================================

/// Verifies that clearing a recipe on an observed factory updates the cache
/// to NoRecipe on the next tick, without any manual sync.
///
/// Regression test: clear_recipe sets wake_at_tick = TICK_NEVER, so the
/// factory never executes. Without the state_changed_factories drain, the
/// cache entry would remain stale indefinitely.
#[test]
fn clear_recipe_while_observed_syncs_cache_to_no_recipe() {
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::{
        BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create a source factory with a recipe
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            10,
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(1000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: 128,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    // Observe the factory and run a few ticks so it's producing
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..5 {
        client.tick(vec![]);
    }

    let status_before = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_ne!(
        status_before,
        FactoryStatus::NoRecipe,
        "factory should be producing before recipe clear"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.clear_factory_recipe(factory_id);
        // Clear the recipe via mutation
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run one tick — cache should update to NoRecipe without manual sync
    client.tick(vec![]);

    let status_after = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(
        status_after,
        FactoryStatus::NoRecipe,
        "factory cache should reflect NoRecipe after clear_recipe + tick"
    );
}

/// Verifies that extending a belt wakes it so the belt cache syncs on the
/// next tick.
///
/// Regression test: belt extend/shrink mutations did not wake the modified
/// belt, so the belt cache could remain stale after client interactions.
#[test]
fn belt_extend_mutation_wakes_belt_for_cache_sync() {
    use factory_core::world::mutation::{
        BeltEnd, BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build: source factory → belt → storage
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            1,
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
            to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: 128,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();

    // Prime the belt with some items
    for _ in 0..20 {
        client.tick(vec![]);
    }

    // Record belt length before extension
    let length_before = {
        let seg = client.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        seg.belts()[belt_id.idx()].length()
    };

    {
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_belt_end(belt_id, BeltEnd::Back);
        // Extend the belt from the back (dangling end created by disconnecting first)
        // Actually, we need a dangling end. Let's use a different approach:
        // Create a belt with a dangling back end, then extend it.
        // For this test, verify that the belt appears in the executed bitmap after extend.

        // Verify the wake by checking the executed_belts bitmap directly.
        // Disconnect the back end first, then extend.
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Tick to process the disconnect
    client.tick(vec![]);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance);
        // Now extend the dangling back end
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // The belt should appear in executed entities after one tick (because wake was set)
    let outputs = client.tick(vec![]);
    assert_tick_completed(&outputs);

    // Check the segment's executed_belts bitmap for the belt
    let seg = client.segment(segment_id).unwrap();
    let seg_lock = seg.lock().unwrap();
    assert!(
        seg_lock.executed_belts_bitmap().get(belt_id.idx()),
        "extended belt should appear in executed_belts bitmap after tick"
    );
    drop(seg_lock);

    // Verify the belt is actually longer
    let length_after = {
        let seg = client.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        seg.belts()[belt_id.idx()].length()
    };
    assert_eq!(
        length_after,
        length_before + ITEM_SIZE as BeltDistance,
        "belt should be extended by one ITEM_SIZE"
    );
}

// =========================================================================
// Cache Consistency After Structural Mutation
// =========================================================================

/// After removing a belt via `client.commit_segment_batch()`, the belt cache
/// entry is automatically pruned. The wrapper reads `CommitResult::removed_belts`
/// and calls `cache.remove()` for each.
#[test]
fn belt_cache_after_belt_removal() {
    use factory_core::world::mutation::{
        BeltEndpointRef, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Source → Belt → Storage
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            1,
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_factory(source, 0),
            to: BeltEndpointRef::pending_storage(storage),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: ITEM_SIZE as BeltSpeed,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();

    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Run 20 ticks to fill belt cache
    for _ in 0..20 {
        client.tick(vec![]);
    }

    // Belt cache should have items
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id);
    assert!(
        entry.is_some(),
        "belt should have a cache entry before removal"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_belt(belt_id);
        // Remove the belt
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Belt cache entry should be pruned immediately by commit_segment_batch().
    // The cache partition may be gone entirely if the removed belt was the
    // only observed one in the segment — either outcome is correct.
    if let Some(cache) = client.belt_cache_mut(segment_id) {
        assert!(
            cache.get_mut(belt_id).is_none(),
            "belt cache entry should be removed after mutation"
        );
    }

    // Tick after removal — should not panic
    client.tick(vec![]);
}

/// After removing an observed factory via `client.commit_segment_batch()`, the
/// factory is automatically unobserved and its cache entry is cleaned up.
#[test]
fn factory_cache_after_factory_removal() {
    use factory_core::world::mutation::{
        BeltEndpointRef, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Source → Belt → Storage
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            5,
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_factory(source, 0),
            to: BeltEndpointRef::pending_storage(storage),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: ITEM_SIZE as BeltSpeed,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    // Observe the factory and run a few ticks
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);
    for _ in 0..10 {
        client.tick(vec![]);
    }

    // Factory cache should have an entry
    assert!(
        client
            .services()
            .factory_cache(segment_id)
            .unwrap()
            .get(factory_id)
            .is_some(),
        "factory should have cache entry before removal"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_factory(factory_id);
        // Remove the factory (cascade)
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Factory should be unobserved and cache entry cleaned up by commit_segment_batch()
    let cache = client.services().factory_cache(segment_id).unwrap();
    assert!(
        !cache.is_observed(factory_id),
        "removed factory should be unobserved"
    );
    assert!(
        cache.get(factory_id).is_none(),
        "removed factory cache entry should be cleaned up"
    );

    // Tick after removal — should not panic
    client.tick(vec![]);
}

/// After reconnecting a belt from storage A to storage B, items flow to
/// the new destination and the belt cache remains valid.
#[test]
fn belt_cache_after_reconnect_edge() {
    use factory_core::world::mutation::{
        BeltEnd, BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Source → Belt → Storage A; Storage B unconnected
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            5,
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage_a = batch.add_storage(StorageSpec::new(10_000, config_id));
        let _storage_b = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_factory(source, 0),
            to: BeltEndpointRef::pending_storage(storage_a),
            belt_length: ITEM_SIZE as BeltDistance * 4,
            belt_speed: ITEM_SIZE as BeltSpeed,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();
    let storage_a_id = commit.added_storages[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let storage_b_id = commit.added_storages[1]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let storage_a_ref = factory_types::StorageRef::new(segment_id, storage_a_id);
    let storage_b_ref = factory_types::StorageRef::new(segment_id, storage_b_id);

    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Run 50 ticks — items flow to storage A
    for _ in 0..50 {
        client.tick(vec![]);
    }
    let items_a = client.storage_item_count(storage_a_ref).unwrap();
    assert!(items_a > 0, "items should flow to storage A");

    {
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_belt_end(belt_id, BeltEnd::Front);
        // Disconnect front, then connect to storage B
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.connect_dangling_end(
            belt_id,
            BeltEnd::Front,
            ConnectionTarget::storage(storage_b_id, 0),
        );
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run 100 ticks — items should now flow to storage B
    for _ in 0..100 {
        client.tick(vec![]);
    }

    let items_b = client.storage_item_count(storage_b_ref).unwrap();
    assert!(
        items_b > 0,
        "items should flow to storage B after reconnection"
    );

    // Belt cache should still be valid
    let tick = client.current_tick();
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    let entry = cache.get_mut(belt_id).expect("belt entry exists");
    let ds = compute_distances(entry, RenderTick::at_tick(tick));
    // Distances should be within belt length
    let belt_length = ITEM_SIZE as u32 * 4;
    for d in ds {
        assert!(
            d < belt_length,
            "distance {d} exceeds belt length {belt_length} after reconnection"
        );
    }
}

/// Setting a recipe on a no-recipe factory updates the factory cache to reflect
/// the new production state (InCycle) with correct ticks_per_cycle.
#[test]
fn factory_cache_after_set_recipe_with_buffers() {
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{ItemBatch, PowerRole};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Create a no-recipe factory
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::without_recipe(
            PowerRole::None,
            0,
            0,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    // Observe and verify NoRecipe status
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);
    let status = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .status();
    assert_eq!(status, FactoryStatus::NoRecipe);

    // Set recipe: source producing item type 1
    let recipe = factory_core::production::Recipe {
        input_requirements: vec![],
        output_products: vec![ItemBatch {
            item_type: 1,
            quantity: 1,
        }],
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    };
    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe_with_buffers(factory_id, recipe, 10, 0, 0);
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run 20 ticks
    for _ in 0..20 {
        client.tick(vec![]);
    }

    // Factory cache should now show InCycle
    let entry = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .expect("factory cache entry should exist");

    assert_eq!(
        entry.status(),
        FactoryStatus::InCycle,
        "factory should be producing after recipe set"
    );

    let tick = client.current_tick();
    let progress = entry.progress(RenderTick::at_tick(tick));
    // Progress should be a valid value (factory is cycling)
    assert!(
        (0.0..=1.0).contains(&progress),
        "progress should be in [0.0, 1.0], got {progress}"
    );
}

/// Adding a factory via mutation and then observing it produces a valid
/// cache entry after ticking.
#[test]
fn add_factory_then_observe_cache_syncs() {
    use factory_core::production::FactoryStatus;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Run 10 ticks with empty segment
    for _ in 0..10 {
        client.tick(vec![]);
    }

    // Add a source factory via mutation
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            5,
            0,
            0, // no outputs needed for this test
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();

    // Observe the new factory
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .set_observed_factories(segment_id, &[factory_id]);

    // Run 10 ticks — factory should integrate into execution
    for _ in 0..10 {
        client.tick(vec![]);
    }

    // Factory cache should have a valid entry
    let entry = client
        .services()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .expect("factory cache should have entry for new factory");

    // Source factory with no output connections will stall on OutputsFull,
    // but it should still have a valid status (not NoRecipe)
    assert_ne!(
        entry.status(),
        FactoryStatus::NoRecipe,
        "new factory should not be NoRecipe"
    );
}

/// After shrinking a belt, the cache distances are all within the new belt length.
#[test]
fn belt_cache_after_shrink_belt() {
    use factory_core::world::mutation::{
        BeltEnd, BeltEndpointRef, FactorySpec, PendingEdgeSpec, StorageSpec,
    };
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let config_id = client.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Source → long belt (10 slots) → Storage
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        let source = batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            1, // fast: 1 item per tick
            0,
            1,
            SlotLimitConfigId(0),
        ));
        let storage = batch.add_storage(StorageSpec::new(10_000, config_id));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_factory(source, 0),
            to: BeltEndpointRef::pending_storage(storage),
            belt_length: ITEM_SIZE as BeltDistance * 10,
            belt_speed: ITEM_SIZE as BeltSpeed,
        });
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let belt_id = commit.added_belts[0].as_ref().map(|(id, _)| *id).unwrap();

    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Run 50 ticks to fill the belt
    for _ in 0..50 {
        client.tick(vec![]);
    }

    {
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_belt_end(belt_id, BeltEnd::Front);
        // Disconnect front end so we can shrink
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Shrink by 3 slots
    let shrink_result = {
        let mut batch = SegmentMutationBatch::new();
        batch.shrink_belt(belt_id, BeltEnd::Front, ITEM_SIZE as BeltDistance * 3);
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Displaced items should be reported
    if !shrink_result.belt_modifications.is_empty() {
        let total_displaced: u32 = shrink_result.belt_modifications[0]
            .displaced_items
            .iter()
            .map(|ms| ms.multiplicity as u32)
            .sum();
        // We expect some items to be displaced from the front
        assert!(
            total_displaced > 0,
            "shrinking a full belt should displace items"
        );
    }

    // Tick to sync cache
    client.tick(vec![]);

    // Belt cache distances should all be within the new (shorter) belt length
    let new_length = ITEM_SIZE as u32 * 7; // 10 - 3 = 7 slots (u32 for comparison with cache distances)
    let tick = client.current_tick();
    let cache = client.belt_cache_mut(segment_id).expect("cache exists");
    if let Some(entry) = cache.get_mut(belt_id) {
        let ds = compute_distances(entry, RenderTick::at_tick(tick));
        for d in ds {
            assert!(
                d < new_length,
                "distance {d} exceeds new belt length {new_length} after shrink"
            );
        }
    }
}

// =========================================================================
// Factory Buffer Port API Tests
// =========================================================================

/// Push and pull items through the client buffer API using FactoryBufferPort.
#[test]
fn factory_buffer_push_pull_via_port() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Processor: item 1 → item 2
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Push items into input port 0
    let leftover = factory_buffer_push_via_queue(
        &mut client,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 4),
    )
    .unwrap();
    assert_eq!(leftover, 0, "all 4 items should fit");

    // Verify via buffer info
    let info = client.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 4);
    assert_eq!(info.inputs[0].current_item_type, Some(1));

    // Pull 2 items back out
    let pulled =
        factory_buffer_pull_via_queue(&mut client, factory_ref, FactoryBufferPort::Input(0), 2)
            .unwrap()
            .unwrap();
    assert_eq!(pulled.item_type, 1);
    assert_eq!(pulled.item_count, 2);

    // Verify remaining
    let info = client.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 2);

    // Run ticks — factory should consume inputs and produce output
    for _ in 0..10 {
        client.tick(vec![]);
    }
    let info = client.factory_buffer_info(factory_ref).unwrap();
    assert!(
        info.outputs[0].item_count > 0,
        "factory should have produced output"
    );

    // Pull from output port 0
    let output =
        factory_buffer_pull_via_queue(&mut client, factory_ref, FactoryBufferPort::Output(0), 1)
            .unwrap()
            .unwrap();
    assert_eq!(output.item_type, 2);
}

/// Out-of-range port index returns None.
#[test]
fn factory_buffer_push_out_of_range_port() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Port index 5 doesn't exist (only 1 input). The dropped immediate
    // returned `Err(EntityNotFound)`; the queued path silently skips —
    // op_results stays `None` so the helper returns `None`.
    let result = factory_buffer_push_via_queue(
        &mut client,
        factory_ref,
        FactoryBufferPort::Input(5),
        Stack::new(1, 1),
    );
    assert!(result.is_none(), "out-of-range port should silently skip");
}

// =========================================================================
// Buffer Cache Observation Tests
// =========================================================================

/// Observing a factory allows factory_buffer_port_count to work.
#[test]
fn observe_factory_enables_buffer_port_count() {
    use factory_core::world::mutation::FactorySpec;
    use factory_types::ItemBatch;

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = factory_types::FactoryRef::new(segment_id, factory_id);

    // Observe → cache populated
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_factory(segment_id, factory_id);

    // factory_buffer_port_count should work (uses cache internally)
    let (inputs, outputs) = client.factory_buffer_port_count(factory_ref).unwrap();
    assert_eq!(inputs, 1);
    assert_eq!(outputs, 1);
}

// =========================================================================
// Buffer Cache Invalidation on Mutation
// =========================================================================

/// After deleting a factory and creating a new one that reuses the slot,
/// the buffer API operates on the new factory's buffers correctly.
#[test]
fn factory_slot_reuse_buffer_correctness() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Create factory A: 1 input (item 1), 1 output (item 2)
    let commit_a = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_a = commit_a.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_a_ref = FactoryRef::new(segment_id, factory_a);

    // Observe A, push items to verify it works
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_factory(segment_id, factory_a);
    let leftover = factory_buffer_push_via_queue(
        &mut client,
        factory_a_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 3),
    )
    .unwrap();
    assert_eq!(leftover, 0);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_factory(factory_a);
        // Delete factory A
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Factory A should be unobserved
    assert!(
        !client
            .services()
            .factory_cache(segment_id)
            .unwrap()
            .is_observed(factory_a),
    );

    // Create factory B — may reuse the same slot index with a new generation
    let commit_b = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 10,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 20,
                quantity: 1,
            }],
            3,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_b = commit_b.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_b_ref = FactoryRef::new(segment_id, factory_b);

    // Observe B
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_factory(segment_id, factory_b);

    // Verify B's buffer info reflects the NEW recipe (item 10/20, not 1/2)
    let info = client.factory_buffer_info(factory_b_ref).unwrap();
    assert_eq!(info.inputs[0].filter, BufferFilter::Typed(10));
    assert_eq!(info.outputs[0].filter, BufferFilter::Typed(20));

    // Push new item type to B should succeed
    let leftover = factory_buffer_push_via_queue(
        &mut client,
        factory_b_ref,
        FactoryBufferPort::Input(0),
        Stack::new(10, 2),
    )
    .unwrap();
    assert_eq!(leftover, 0);

    // Old item type (from factory A) should be rejected by B's filter
    let leftover = factory_buffer_push_via_queue(
        &mut client,
        factory_b_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 2),
    )
    .unwrap();
    assert_eq!(
        leftover, 2,
        "old item type should be rejected by new factory"
    );

    // `FactoryId` is narrow, so `factory_a == factory_b` when
    // the slot was reused. Internal operations treat the stale ref as a
    // live ref for the new occupant, so the push itself succeeds — but
    // the new factory's filter still rejects the old item type, which
    // is the actual correctness property this test was written to
    // guard. Wire-level ABA protection (rejecting stale refs outright)
    // lives in `Universe::validate_factory_ref` and is exercised by
    // `factory_sidecar_tests` in factory-core.
    if factory_a.idx() == factory_b.idx() {
        let leftover = factory_buffer_push_via_queue(
            &mut client,
            factory_a_ref,
            FactoryBufferPort::Input(0),
            Stack::new(1, 1),
        )
        .unwrap();
        assert_eq!(
            leftover, 1,
            "old item type should be rejected by the reused slot's new filter"
        );
    }
}

// =========================================================================
// Buffer Cache Invalidation on Recipe Change
// =========================================================================

/// Changing a recipe via mutation resizes buffers. After re-observation,
/// the new buffer topology is correct and the factory produces with the new recipe.
#[test]
fn recipe_change_buffer_correctness() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::production::Recipe;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch, PowerRole};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Start with a no-recipe factory (2 input buffers, 1 output buffer)
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::without_recipe(
            PowerRole::None,
            2,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Observe and verify initial port counts
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_factory(segment_id, factory_id);
    let (inputs, outputs) = client.factory_buffer_port_count(factory_ref).unwrap();
    assert_eq!(inputs, 2, "should start with 2 input buffers");
    assert_eq!(outputs, 1, "should start with 1 output buffer");

    // Set recipe: 1 input → 1 output (resizes buffers from 2→1 inputs)
    let recipe = Recipe {
        input_requirements: vec![ItemBatch {
            item_type: 5,
            quantity: 1,
        }],
        output_products: vec![ItemBatch {
            item_type: 6,
            quantity: 1,
        }],
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    };
    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_factory_recipe_with_buffers(factory_id, recipe, 10, 0, 0);
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Re-observe to pick up new buffer topology
    client
        .client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_factory(segment_id, factory_id);

    // New port counts should reflect the recipe change
    let (inputs, outputs) = client.factory_buffer_port_count(factory_ref).unwrap();
    assert_eq!(inputs, 1, "should have 1 input buffer after recipe set");
    assert_eq!(outputs, 1, "should have 1 output buffer after recipe set");

    // Verify the new buffers work with the new item types
    let leftover = factory_buffer_push_via_queue(
        &mut client,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(5, 3),
    )
    .unwrap();
    assert_eq!(leftover, 0, "new item type should be accepted");

    // Old input port 1 should no longer exist — queued path silently
    // skips the op (op_results = None) where the dropped immediate
    // returned `Err(EntityNotFound)`.
    assert!(
        factory_buffer_push_via_queue(
            &mut client,
            factory_ref,
            FactoryBufferPort::Input(1),
            Stack::new(5, 1),
        )
        .is_none(),
        "old port 1 should not exist after resize"
    );

    // Run ticks to produce
    for _ in 0..15 {
        client.tick(vec![]);
    }

    let info = client.factory_buffer_info(factory_ref).unwrap();
    assert!(
        info.outputs[0].item_count > 0,
        "factory should have produced with new recipe"
    );
}

/// factory_buffer_slot_info returns correct per-port info.
#[test]
fn factory_buffer_slot_info_returns_correct_port() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch};

    let mut client = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    client
        .insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    // Factory with 2 inputs (items 1, 2) and 1 output (item 3)
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![
                ItemBatch {
                    item_type: 1,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: 2,
                    quantity: 1,
                },
            ],
            vec![ItemBatch {
                item_type: 3,
                quantity: 1,
            }],
            5,
            2,
            1,
            SlotLimitConfigId(0),
        ));
        client.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Push items to input 0 only
    factory_buffer_push_via_queue(
        &mut client,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 5),
    )
    .unwrap();

    // Query individual slots
    let slot0 = client
        .factory_buffer_slot_info(factory_ref, FactoryBufferPort::Input(0))
        .unwrap();
    assert_eq!(slot0.item_count, 5);
    assert_eq!(slot0.current_item_type, Some(1));
    assert_eq!(slot0.filter, BufferFilter::Typed(1));

    let slot1 = client
        .factory_buffer_slot_info(factory_ref, FactoryBufferPort::Input(1))
        .unwrap();
    assert_eq!(slot1.item_count, 0);
    assert_eq!(slot1.filter, BufferFilter::Typed(2));

    // Out of range returns None
    assert!(
        client
            .factory_buffer_slot_info(factory_ref, FactoryBufferPort::Input(5))
            .is_none()
    );
}

// =========================================================================
// Three-Phase Tick Split (Phase 1 / Phase 2 / Phase 3 disjoint borrows)
// =========================================================================

/// Phase 1 (`tick_sim`) advances `&mut Universe + &mut SimState` and must NOT
/// touch `ClientServices`. A future MT model lets renderers hold `&ClientServices`
/// concurrently with sim advance; any regression where `tick_sim` reaches into
/// caches breaks that invariant. Asserted here against observable cache state.
#[test]
fn tick_sim_does_not_mutate_services_caches() {
    use factory_core::utils::builders::EdgeSpec;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 3))
        .storage(100, cfg)
        .edge(
            EdgeSpec::factory_to_storage(0, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
        )
        .build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    host.client_mut()
        .observation_mut(WorldId(0))
        .unwrap()
        .observe_segment_belts(segment_id);

    // Run a few ticks via the convenience wrapper to populate caches with
    // non-trivial sync_tick values.
    for _ in 0..5 {
        host.tick(vec![]);
    }

    let belt_id = BeltId::new(0);
    let factory_id = factory_types::FactoryId::new(0);
    let belt_count_before = host.client().services().belt_cache_count();
    let factory_count_before = host.client().services().factory_cache_count();
    let belt_sync_before = host
        .render_view()
        .belt_cache(segment_id)
        .and_then(|c| c.get(belt_id))
        .map(|e| e.sync_tick());
    let factory_sync_before = host
        .render_view()
        .factory_cache(segment_id)
        .and_then(|c| c.get(factory_id))
        .map(|e| e.sync_tick());

    // Phase 1 only: must not mutate any cache state.
    let _outputs = host.tick_sim(vec![]);

    let belt_count_after = host.client().services().belt_cache_count();
    let factory_count_after = host.client().services().factory_cache_count();
    let belt_sync_after = host
        .render_view()
        .belt_cache(segment_id)
        .and_then(|c| c.get(belt_id))
        .map(|e| e.sync_tick());
    let factory_sync_after = host
        .render_view()
        .factory_cache(segment_id)
        .and_then(|c| c.get(factory_id))
        .map(|e| e.sync_tick());

    assert_eq!(
        belt_count_before, belt_count_after,
        "tick_sim must not add or remove belt cache entries"
    );
    assert_eq!(
        factory_count_before, factory_count_after,
        "tick_sim must not add or remove factory cache entries"
    );
    assert_eq!(
        belt_sync_before, belt_sync_after,
        "tick_sim must not advance belt cache sync_tick"
    );
    assert_eq!(
        factory_sync_before, factory_sync_after,
        "tick_sim must not advance factory cache sync_tick"
    );

    // Run Phase 2 so the host doesn't end the test mid-phase.
    host.sync_render_caches();
}

/// The convenience `tick(...)` wrapper is implemented as `tick_sim` + `sync_render_caches`.
/// If that ever drifts (e.g. an extra step gets snuck into `tick`), driving two
/// identical hosts down the two paths must still produce bit-identical post-state.
/// Catches accidental divergence between the convenience API and the explicit
/// phase split.
#[test]
fn manual_phases_match_convenience_tick() {
    use factory_core::utils::builders::EdgeSpec;

    fn build_host() -> (ListenHost, SegmentId) {
        let mut host = ListenHost::new();
        let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 3))
            .storage(100, cfg)
            .edge(
                EdgeSpec::factory_to_storage(0, 0)
                    .with_belt(ITEM_SIZE as BeltDistance * 5, ITEM_SIZE as BeltSpeed),
            )
            .build_for_world(host.universe(), WorldId(0));
        let segment_id = SegmentId::new(0, 0);
        host.insert_segment(WorldId(0), segment_id, segment)
            .unwrap();
        host.client_mut()
            .observation_mut(WorldId(0))
            .unwrap()
            .observe_segment_belts(segment_id);
        (host, segment_id)
    }

    let (mut host_a, _seg_a) = build_host();
    let (mut host_b, _seg_b) = build_host();

    for _ in 0..10 {
        // Path A: convenience wrapper.
        let _events_a = host_a.tick(vec![]);
        // Path B: explicit phase split.
        let _events_b = host_b.tick_sim(vec![]);
        host_b.sync_render_caches();
    }

    assert_eq!(
        host_a.spatial().state_hash(host_a.universe()),
        host_b.spatial().state_hash(host_b.universe()),
        "explicit tick_sim + sync_render_caches must produce identical universe state to tick()"
    );
    assert_eq!(
        host_a.client().services().belt_cache_count(),
        host_b.client().services().belt_cache_count(),
        "belt cache populations must match"
    );
    assert_eq!(
        host_a.client().services().factory_cache_count(),
        host_b.client().services().factory_cache_count(),
        "factory cache populations must match"
    );
}

// =========================================================================
// Station observation cache
// =========================================================================

/// Round-trip: create a segment with a station, observe it, run a tick,
/// verify cache reflects the post-tick state.
#[test]
fn station_cache_round_trip_populates_after_observe_and_tick() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::SlotBankId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let drone_net = host.client_mut().add_drone_network();

    // Add a station via segment mutation (auto-commits).
    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    };
    assert!(
        result.is_some(),
        "commit_segment_batch must find the segment and run"
    );
    assert!(
        result.unwrap().is_ok(),
        "AddSlotBank mutation must commit successfully"
    );

    let station_id = SlotBankId::new(0);
    let world = WorldId(0);

    // Pre-observe: no cache entry.
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_id))
            .is_none(),
        "no entry before observation"
    );

    // Observe → eager sync via sync_single_station.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_id);

    {
        let view = host.render_view();
        let cache = view
            .station_cache(segment_id)
            .expect("station cache exists after observe");
        let entry = cache.get(station_id).expect("entry populated by observe");
        assert_eq!(entry.config().slots.len(), 1, "single slot configured");
    }

    {
        let mut batch = SegmentMutationBatch::new();
        batch.slot_add_items(station_id, factory_types::SlotId(0), 0);
        // Mutate the station (wake it). Under dirty-only sync, sync_tick must
        // advance only when state changed. The wake_station / station mutation
        // path fires `mark_station_dirty`, so the next tick re-syncs.
        host.client_view().commit_segment_batch(segment_id, batch)
    };
    let pre_tick_sync = host
        .render_view()
        .station_cache(segment_id)
        .unwrap()
        .get(station_id)
        .unwrap()
        .sync_tick();
    host.tick(vec![]);
    let post_tick_sync = host
        .render_view()
        .station_cache(segment_id)
        .unwrap()
        .get(station_id)
        .unwrap()
        .sync_tick();
    assert!(
        post_tick_sync > pre_tick_sync,
        "sync_tick must advance after tick() on a dirty station: before={pre_tick_sync}, after={post_tick_sync}"
    );
}

// =========================================================================
// PR 5 — Station dirty integration
// =========================================================================

/// Dirty isolation: observe two stations, mutate ONE, verify only that
/// station's `sync_tick` advanced after the next tick. Mirrors
/// `router_cache_dirty_only_isolates_mutation_to_one_entry`.
#[test]
fn station_cache_dirty_only_isolates_mutation_to_one_entry() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{SlotBankId, SlotId, Ticks};

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let drone_net = host.client_mut().add_drone_network();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(2, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(10, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_a = SlotBankId::new(0);
    let station_b = SlotBankId::new(1);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_a);
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_b);

    let snapshot = |host: &ListenHost| -> (Ticks, Ticks) {
        let view = host.render_view();
        let cache = view.station_cache(segment_id).unwrap();
        (
            cache.get(station_a).unwrap().sync_tick(),
            cache.get(station_b).unwrap().sync_tick(),
        )
    };

    // Clearing ticks to drain residual dirty bits from `add_station` and
    // execution-time marks on a freshly-added station.
    host.tick(vec![]);
    host.tick(vec![]);
    let (a0, b0) = snapshot(&host);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.slot_add_items(station_a, SlotId(0), 0);
        // Mutate station A only.
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();
    host.tick(vec![]);

    let (a1, b1) = snapshot(&host);
    assert!(
        a1 > a0,
        "station A's sync_tick must advance (mutated → dirty): before={a0}, after={a1}"
    );
    assert_eq!(
        b1, b0,
        "station B's sync_tick must NOT advance (not mutated → clean): before={b0}, after={b1}"
    );
}

/// Unobserving a station drops its cache entry.
#[test]
fn station_cache_unobserve_drops_entry() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::SlotBankId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    let drone_net = host.client_mut().add_drone_network();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_id = SlotBankId::new(0);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_id);
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_id))
            .is_some(),
        "entry exists after observe"
    );

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .unobserve_station(segment_id, station_id);
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_id))
            .is_none(),
        "entry dropped after unobserve"
    );
}

/// Removing a station via mutation prunes the cache entry through
/// the bitmap-driven removal walk in `apply_dirty_caches` (reads
/// `cache_tracking.station_removed`).
#[test]
fn station_cache_pruned_on_removal_commit() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::SlotBankId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    let drone_net = host.client_mut().add_drone_network();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_id = SlotBankId::new(0);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_id);
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_id))
            .is_some()
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank_only(station_id);
        // Remove via mutation. The segment's `cache_tracking.station_removed`
        // bitmap flows through `apply_dirty_caches` → `unobserve_station`,
        // dropping the entry.
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_id))
            .is_none(),
        "removed station's cache entry must be pruned via the segment's removal bitmap walk"
    );
    assert_eq!(
        host.render_view().observed_stations(segment_id),
        Some(&[][..]),
        "observation set must drop the removed id (partition stays as empty)"
    );

    // Slot-reuse phase: the removal walk in `apply_dirty_caches`
    // explicitly defends against "a reused slot's new station can't be
    // silently observed." Re-add a station; it will land in the freed
    // slot 0 (free_list-driven reuse). Without the prune above, the
    // leftover observation entry would still cite slot 0 and the cache
    // would silently re-bind to the new station. After the prune, the
    // new station must be visible only after an explicit `observe_station`.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(2, 50, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(5, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let reused_id = SlotBankId::new(0);
    assert_eq!(
        host.render_view().observed_stations(segment_id),
        Some(&[][..]),
        "reused slot must NOT be auto-observed by the leftover observation entry"
    );
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(reused_id))
            .is_none(),
        "reused slot's new station must NOT silently inherit a cache entry"
    );

    // Explicit observation rebinds the cache to the new station.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, reused_id);
    let view = host.render_view();
    let entry = view
        .station_cache(segment_id)
        .and_then(|c| c.get(reused_id))
        .expect("explicit observe rebinds cache to the new station");
    assert_eq!(
        entry.config().slots[0].item_type,
        Some(2),
        "cache must reflect the NEW station's config, not the removed one's defaults"
    );
}

/// Declarative `ObservationSet::with_stations` round-trip: passing a set of
/// `StationRef`s to `set_observation` populates the per-segment station cache
/// for each ref and immediately syncs entries from segment state.
#[test]
fn station_cache_set_observation_populates_via_declarative_api() {
    use factory_client::ObservationSet;
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{SlotBankId, SlotBankRef};

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    let drone_net = host.client_mut().add_drone_network();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_id = SlotBankId::new(0);
    let world = WorldId(0);
    let station_ref = SlotBankRef::new(segment_id, station_id);

    // Declarative path: pass StationRef into ObservationSet::with_stations
    // and apply via set_observation.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_stations(vec![station_ref]));

    let view = host.render_view();
    let cache = view
        .station_cache(segment_id)
        .expect("declarative set_observation must create the station cache");
    let entry = cache
        .get(station_id)
        .expect("entry populated by declarative set_observation");
    assert_eq!(entry.config().slots[0].item_type, Some(1));
}

/// `set_observation` is a full replace: stations not in the new set must be
/// dropped from observation, even if they were previously observed.
#[test]
fn station_cache_set_observation_drops_unobserved_stations() {
    use factory_client::ObservationSet;
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{SlotBankId, SlotBankRef};

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    let drone_net = host.client_mut().add_drone_network();

    for _ in 0..2 {
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: drone_net,
                    local_drones: DroneModeConfig::default(),
                    global_drones: DroneModeConfig::default(),
                },
            });
            host.client_view().commit_segment_batch(segment_id, batch)
        }
        .unwrap()
        .unwrap();
    }

    let station_a = SlotBankId::new(0);
    let station_b = SlotBankId::new(1);
    let world = WorldId(0);

    // Observe both imperatively.
    {
        let mut obs = host.client_mut().observation_mut(world).unwrap();
        obs.observe_station(segment_id, station_a);
        obs.observe_station(segment_id, station_b);
    }
    assert_eq!(
        host.render_view().observed_stations(segment_id).unwrap(),
        &[station_a, station_b]
    );

    // Replace with set_observation containing only station_b.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_stations(vec![SlotBankRef::new(
            segment_id, station_b,
        )]));

    assert_eq!(
        host.render_view().observed_stations(segment_id).unwrap(),
        &[station_b],
        "set_observation must drop station_a from observation"
    );
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .and_then(|c| c.get(station_a))
            .is_none(),
        "cache entry for station_a must be dropped (eager-remove on unobserve)"
    );
}

/// `clear_observation` drops station observations alongside factories / belts.
#[test]
fn station_cache_clear_observation_drops_stations() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::SlotBankId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();
    let drone_net = host.client_mut().add_drone_network();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_id = SlotBankId::new(0);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(segment_id, station_id);
    assert!(
        host.render_view()
            .observed_stations(segment_id)
            .map(|o| !o.is_empty())
            .unwrap_or(false)
    );

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .clear_observation();

    // After clear_observation, the observation list is drained but the
    // partition stays (matches the factory / APB pattern: observed_*
    // returns Some(&[]) after a drain, reclaimed via remove_segment).
    assert_eq!(
        host.render_view().observed_stations(segment_id),
        Some(&[][..]),
        "clear_observation must drain the station observation list"
    );
    assert!(
        host.render_view()
            .station_cache(segment_id)
            .map(|c| c.entry_count() == 0)
            .unwrap_or(true),
        "eager cleanup_stale must drop cached entries for unobserved stations"
    );
}

// =========================================================================
// Router observation cache
// =========================================================================

/// Round-trip: create a segment with a router, observe it, run a tick,
/// verify cache reflects the post-tick state.
#[test]
fn router_cache_round_trip_populates_after_observe_and_tick() {
    use factory_core::world::mutation::RouterSpec;
    use factory_types::RouterId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_router(RouterSpec {
            priority_input_count: 2,
            rr_input_count: 1,
            priority_output_count: 3,
            rr_output_count: 0,
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let router_id = RouterId::new(0);
    let world = WorldId(0);

    // Pre-observe: no cache entry.
    assert!(
        host.render_view()
            .router_cache(segment_id)
            .and_then(|c| c.get(router_id))
            .is_none(),
        "no entry before observation"
    );

    // Observe → eager sync via sync_single_router.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_router(segment_id, router_id);

    {
        let view = host.render_view();
        let cache = view
            .router_cache(segment_id)
            .expect("router cache exists after observe");
        let entry = cache.get(router_id).expect("entry populated by observe");
        // RouterInfo reports *current* connection counts (from the per-port
        // connection arrays), not the spec's configured port counts. With no
        // belt edges connected yet, every count is zero — but the entry must
        // still populate (cache hit + sync_tick stamped).
        assert_eq!(entry.num_priority_inputs(), 0);
        assert_eq!(entry.num_rr_inputs(), 0);
        assert_eq!(entry.num_priority_outputs(), 0);
        assert_eq!(entry.num_rr_outputs(), 0);
    }

    // Run a "clearing tick" first. The initial `add_router` mutation
    // pushes the new router onto `finalize_commit`'s `routers_to_wake`
    // list, which fires `mark_router_dirty`. Without consuming that bit
    // first, the no-op-tick assertion below would see sync_tick advance
    // due to residual dirty.
    host.tick(vec![]);

    // Run a tick with no router mutation. Under dirty-only sync, the
    // router's `sync_tick` must NOT advance — there's nothing to re-sync,
    // and re-syncing a clean entry would defeat the dirty optimisation.
    let pre_tick_sync = host
        .render_view()
        .router_cache(segment_id)
        .unwrap()
        .get(router_id)
        .unwrap()
        .sync_tick();
    host.tick(vec![]);
    let post_tick_sync = host
        .render_view()
        .router_cache(segment_id)
        .unwrap()
        .get(router_id)
        .unwrap()
        .sync_tick();
    assert_eq!(
        post_tick_sync, pre_tick_sync,
        "sync_tick must NOT advance after a no-op tick (dirty-only sync skips clean entries): before={pre_tick_sync}, after={post_tick_sync}"
    );

    // Note: an earlier `mutate-then-resync` assertion that exercised
    // `wake_router` to dirty an existing router lived here. With the
    // closure-form mutate_segment retired and `wake_router` no longer on
    // SegmentMutationBatch (it's an immediate-only test primitive), this
    // narrow factory-client-internal cache-pump path is now covered by
    // factory-core's inline cfg(test) tests for `mark_router_dirty` and
    // by the segment dirty-bitmap tests in `services::sync_routers`.
}

// =========================================================================
// PR 3 — Router dirty integration
// =========================================================================

// Note: `router_cache_dirty_only_isolates_mutation_to_one_entry` lived
// here. It exercised `wake_router` to dirty exactly one of two observed
// routers and verify that only that router's `sync_tick` advanced. With
// the closure-form mutate_segment retired and `wake_router` not on
// SegmentMutationBatch (no public mutation can dirty an *existing*
// router without affecting another), the test had no clean substitute.
// The dirty-isolation contract is still exercised at the segment-bitmap
// level in factory-core's inline cfg(test) tests.

/// Removing a router via mutation prunes the cache entry through
/// the bitmap-driven removal walk in `apply_dirty_caches` (reads
/// `cache_tracking.router_removed`).
#[test]
fn router_cache_pruned_on_removal_commit() {
    use factory_core::world::mutation::{BuilderRouterRef, RouterSpec};
    use factory_types::RouterId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let router_id = RouterId::new(0);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_router(segment_id, router_id);
    assert!(
        host.render_view()
            .router_cache(segment_id)
            .and_then(|c| c.get(router_id))
            .is_some()
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_router_only(BuilderRouterRef::Existing(router_id));
        // Remove via mutation. The segment's `cache_tracking.router_removed`
        // bitmap flows through `apply_dirty_caches` → `unobserve_router`,
        // dropping the entry.
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert!(
        host.render_view()
            .router_cache(segment_id)
            .and_then(|c| c.get(router_id))
            .is_none(),
        "removed router's cache entry must be pruned via the segment's removal bitmap walk"
    );
    assert_eq!(
        host.render_view().observed_routers(segment_id),
        Some(&[][..]),
        "observation set must drop the removed id"
    );
}

/// Declarative `ObservationSet::with_routers` round-trip: passing a set of
/// `RouterRef`s to `set_observation` populates the per-segment router cache
/// for each ref and immediately syncs entries from segment state.
#[test]
fn router_cache_set_observation_populates_via_declarative_api() {
    use factory_client::ObservationSet;
    use factory_core::world::mutation::RouterSpec;
    use factory_types::{RouterId, RouterRef};

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_router(RouterSpec {
            priority_input_count: 4,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 2,
        });
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let router_id = RouterId::new(0);
    let world = WorldId(0);
    let router_ref = RouterRef::new(segment_id, router_id);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_routers(vec![router_ref]));

    let view = host.render_view();
    let cache = view
        .router_cache(segment_id)
        .expect("declarative set_observation must create the router cache");
    // Entry must populate; counts are zero since no edges are connected yet
    // (see round_trip test for the rationale).
    cache
        .get(router_id)
        .expect("entry populated by declarative set_observation");
}

// =========================================================================
// Storage observation cache
// =========================================================================

/// Round-trip: create a segment with a storage, observe it, run a tick,
/// verify cache reflects the post-tick state.
#[test]
fn storage_cache_round_trip_populates_after_observe_and_tick() {
    use factory_core::world::mutation::StorageSpec;
    use factory_types::StorageId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_storage(StorageSpec::new(16, cfg));
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let storage_id = StorageId::new(0);
    let world = WorldId(0);

    // Pre-observe: no cache entry.
    assert!(
        host.render_view()
            .storage_cache(segment_id)
            .and_then(|c| c.get(storage_id))
            .is_none(),
        "no entry before observation"
    );

    // Observe → eager sync via sync_single_storage.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_storage(segment_id, storage_id);

    {
        let view = host.render_view();
        let cache = view
            .storage_cache(segment_id)
            .expect("storage cache exists after observe");
        let entry = cache.get(storage_id).expect("entry populated by observe");
        assert_eq!(entry.capacity(), 16, "capacity reflects spec");
        assert_eq!(entry.occupied_count(), 0, "no initial contents");
        assert_eq!(entry.slots().len(), 16, "slots vec sized to capacity");
    }

    // Run a tick. sync_entities must re-sync the observed storage.
    let pre_tick_sync = host
        .render_view()
        .storage_cache(segment_id)
        .unwrap()
        .get(storage_id)
        .unwrap()
        .sync_tick();
    host.tick(vec![]);
    let post_tick_sync = host
        .render_view()
        .storage_cache(segment_id)
        .unwrap()
        .get(storage_id)
        .unwrap()
        .sync_tick();
    assert!(
        post_tick_sync > pre_tick_sync,
        "sync_tick must advance after tick(): before={pre_tick_sync}, after={post_tick_sync}"
    );
}

// =========================================================================
// PR 4 — Storage dirty integration
// =========================================================================

/// Dirty isolation: observe two storages, mutate ONE via `storage_set_slot`,
/// verify only that storage's `sync_tick` advanced after the next tick.
/// Mirrors `router_cache_dirty_only_isolates_mutation_to_one_entry`.
#[test]
fn storage_cache_dirty_only_isolates_mutation_to_one_entry() {
    use factory_core::world::mutation::StorageSpec;
    use factory_types::{StorageId, Ticks};

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_storage(StorageSpec::new(8, cfg));
        batch.add_storage(StorageSpec::new(8, cfg));
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let storage_a = StorageId::new(0);
    let storage_b = StorageId::new(1);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_storage(segment_id, storage_a);
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_storage(segment_id, storage_b);

    let snapshot = |host: &ListenHost| -> (Ticks, Ticks) {
        let view = host.render_view();
        let cache = view.storage_cache(segment_id).unwrap();
        (
            cache.get(storage_a).unwrap().sync_tick(),
            cache.get(storage_b).unwrap().sync_tick(),
        )
    };

    // Run a couple of clearing ticks to drain residual dirty bits set by
    // the initial `add_storage` commits / first-tick execution. After this
    // both storages are in sync and clean.
    host.tick(vec![]);
    host.tick(vec![]);
    let (a0, b0) = snapshot(&host);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_storage_mode(storage_a, factory_core::logistics::StorageMode::Lifo);
        // Mutate storage A only via a mode-change mutation (simplest signature
        // — set_storage_mode also fires `mark_storage_dirty`).
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();
    host.tick(vec![]);

    let (a1, b1) = snapshot(&host);
    assert!(
        a1 > a0,
        "storage A's sync_tick must advance (mutated → dirty): before={a0}, after={a1}"
    );
    assert_eq!(
        b1, b0,
        "storage B's sync_tick must NOT advance (not mutated → clean): before={b0}, after={b1}"
    );
}

/// Removing a storage via mutation prunes the cache entry through
/// the bitmap-driven removal walk in `apply_dirty_caches` (reads
/// `cache_tracking.storage_removed`).
#[test]
fn storage_cache_pruned_on_removal_commit() {
    use factory_core::world::mutation::{BuilderStorageRef, StorageSpec};
    use factory_types::StorageId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_storage(StorageSpec::new(8, cfg));
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let storage_id = StorageId::new(0);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_storage(segment_id, storage_id);
    assert!(
        host.render_view()
            .storage_cache(segment_id)
            .and_then(|c| c.get(storage_id))
            .is_some()
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_storage_only(BuilderStorageRef::Existing(storage_id));
        // Remove via mutation. The segment's `cache_tracking.storage_removed`
        // bitmap flows through `apply_dirty_caches` → `unobserve_storage`,
        // dropping the entry.
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert!(
        host.render_view()
            .storage_cache(segment_id)
            .and_then(|c| c.get(storage_id))
            .is_none(),
        "removed storage's cache entry must be pruned via the segment's removal bitmap walk"
    );
    assert_eq!(
        host.render_view().observed_storages(segment_id),
        Some(&[][..]),
        "observation set must drop the removed id"
    );
}

/// Declarative `ObservationSet::with_storages` round-trip: passing a set of
/// `StorageRef`s to `set_observation` populates the per-segment storage cache
/// for each ref and immediately syncs entries from segment state.
#[test]
fn storage_cache_set_observation_populates_via_declarative_api() {
    use factory_client::ObservationSet;
    use factory_core::world::mutation::StorageSpec;
    use factory_types::{StorageId, StorageRef};

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_storage(StorageSpec::new(32, cfg));
        host.client_view().commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let storage_id = StorageId::new(0);
    let world = WorldId(0);
    let storage_ref = StorageRef::new(segment_id, storage_id);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::with_storages(vec![storage_ref]));

    let view = host.render_view();
    let cache = view
        .storage_cache(segment_id)
        .expect("declarative set_observation must create the storage cache");
    let entry = cache
        .get(storage_id)
        .expect("entry populated by declarative set_observation");
    assert_eq!(entry.capacity(), 32);
}

/// `set_observation` with an empty router set against a segment that has
/// existing observed routers must drain the cache for that segment. This
/// exercises the `existing_routers` branch in `apply_observation_set` where
/// `routers_by_segment.remove(&seg).unwrap_or_default()` returns the empty
/// slice — it's the "switched camera, lost interest" code path.
#[test]
fn router_cache_set_observation_drains_to_empty() {
    use factory_client::ObservationSet;
    use factory_core::world::mutation::RouterSpec;
    use factory_types::RouterId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    for _ in 0..2 {
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_router(RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 1,
                rr_output_count: 0,
            });
            host.client_view().commit_segment_batch(segment_id, batch)
        }
        .unwrap()
        .unwrap();
    }

    let router_a = RouterId::new(0);
    let router_b = RouterId::new(1);
    let world = WorldId(0);

    {
        let mut obs = host.client_mut().observation_mut(world).unwrap();
        obs.observe_router(segment_id, router_a);
        obs.observe_router(segment_id, router_b);
    }
    assert_eq!(
        host.render_view().observed_routers(segment_id).unwrap(),
        &[router_a, router_b]
    );

    // Replace with the empty default — must drain everything.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::default());

    assert_eq!(
        host.render_view()
            .observed_routers(segment_id)
            .unwrap_or(&[]),
        &[] as &[RouterId],
        "empty set_observation must drain all observed routers from existing-cache segments",
    );
    assert!(
        host.render_view()
            .router_cache(segment_id)
            .map(|c| c.entry_count() == 0)
            .unwrap_or(true),
        "router cache entries must be dropped after drain-to-empty",
    );
}

/// Storage equivalent of `router_cache_set_observation_drains_to_empty`.
#[test]
fn storage_cache_set_observation_drains_to_empty() {
    use factory_client::ObservationSet;
    use factory_core::world::mutation::StorageSpec;
    use factory_types::StorageId;

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    for _ in 0..2 {
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_storage(StorageSpec::new(8, cfg));
            host.client_view().commit_segment_batch(segment_id, batch)
        }
        .unwrap()
        .unwrap();
    }

    let storage_a = StorageId::new(0);
    let storage_b = StorageId::new(1);
    let world = WorldId(0);

    {
        let mut obs = host.client_mut().observation_mut(world).unwrap();
        obs.observe_storage(segment_id, storage_a);
        obs.observe_storage(segment_id, storage_b);
    }
    assert_eq!(
        host.render_view().observed_storages(segment_id).unwrap(),
        &[storage_a, storage_b]
    );

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .set_observation(&ObservationSet::default());

    assert_eq!(
        host.render_view()
            .observed_storages(segment_id)
            .unwrap_or(&[]),
        &[] as &[StorageId],
        "empty set_observation must drain all observed storages from existing-cache segments",
    );
    assert!(
        host.render_view()
            .storage_cache(segment_id)
            .map(|c| c.entry_count() == 0)
            .unwrap_or(true),
        "storage cache entries must be dropped after drain-to-empty",
    );
}

/// `observe_router` with a stale `RouterId` (one that doesn't exist in the
/// segment) must not leave a phantom default cache entry behind. Pre-fix,
/// `sync_single_router` discarded the `false` return from
/// `sync_from_segment` and the just-created `Default` `RouterCacheEntry`
/// stayed in the map — masquerading as a real router with zero connections.
#[test]
fn router_cache_observe_stale_id_does_not_create_phantom() {
    use factory_types::RouterId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let stale_id = RouterId::new(99);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_router(segment_id, stale_id);

    assert!(
        host.render_view()
            .router_cache(segment_id)
            .and_then(|c| c.get(stale_id))
            .is_none(),
        "stale router id must not produce a phantom default cache entry",
    );
    assert_eq!(
        host.render_view()
            .observed_routers(segment_id)
            .unwrap_or(&[]),
        &[] as &[RouterId],
        "stale id must not remain in the observation set after sync_single_router prune",
    );
}

/// Storage equivalent of `router_cache_observe_stale_id_does_not_create_phantom`.
#[test]
fn storage_cache_observe_stale_id_does_not_create_phantom() {
    use factory_types::StorageId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let stale_id = StorageId::new(42);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_storage(segment_id, stale_id);

    assert!(
        host.render_view()
            .storage_cache(segment_id)
            .and_then(|c| c.get(stale_id))
            .is_none(),
        "stale storage id must not produce a phantom default cache entry",
    );
    assert_eq!(
        host.render_view()
            .observed_storages(segment_id)
            .unwrap_or(&[]),
        &[] as &[StorageId],
        "stale id must not remain in the observation set after sync_single_storage prune",
    );
}

/// `observe_factory` with a stale `FactoryId` must not leave a phantom default
/// entry in the factory cache. Pre-fix, `sync_single_factory` ignored the
/// `bool` return from `sync_from_segment` and the just-created `Default`
/// `FactoryCacheEntry` stayed in the map masquerading as a real factory.
#[test]
fn factory_cache_observe_stale_id_does_not_create_phantom() {
    use factory_types::FactoryId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let stale_id = FactoryId::new(99);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_factory(segment_id, stale_id);

    assert!(
        host.render_view()
            .factory_cache(segment_id)
            .and_then(|c| c.get(stale_id))
            .is_none(),
        "stale factory id must not produce a phantom default cache entry",
    );
    assert_eq!(
        host.render_view()
            .observed_factories(segment_id)
            .unwrap_or(&[]),
        &[] as &[FactoryId],
        "stale id must not remain in the observation set after sync_single_factory prune",
    );
}

/// Fluid-buffer equivalent of `factory_cache_observe_stale_id_does_not_create_phantom`.
/// `observe_factory` adds the id to both the factory and fluid-buffer
/// observation sets; `sync_single_factory`'s prune-on-`false` shape must
/// drop the stale id from both caches.
#[test]
fn fluid_buffer_cache_observe_stale_id_does_not_create_phantom() {
    use factory_types::FactoryId;

    let mut host = ListenHost::new();
    let segment = SegmentBuilder::new().build_for_world(host.universe(), WorldId(0));
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, segment)
        .unwrap();

    let stale_id = FactoryId::new(99);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_factory(segment_id, stale_id);

    assert!(
        host.render_view()
            .fluid_buffer_cache(segment_id)
            .and_then(|c| c.get(stale_id))
            .is_none(),
        "stale factory id must not produce a phantom fluid-buffer cache entry",
    );
    assert_eq!(
        host.render_view()
            .fluid_buffer_cache(segment_id)
            .map(|c| c.observed())
            .unwrap_or(&[]),
        &[] as &[FactoryId],
        "stale id must not remain in the fluid-buffer observation set after sync_single_factory prune",
    );
}

// =========================================================================
// PR 6 — Factory + fluid buffer dirty integration
// =========================================================================

/// Dirty isolation for factory cache: observe two factories, push items
/// into ONE's input buffer, verify only that one's `sync_tick` advanced
/// after the next tick. Mirrors the router/storage/station isolation tests.
#[test]
fn factory_cache_dirty_only_isolates_buffer_push_to_one_factory() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch, Ticks};

    let mut host = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 3,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 4,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        host.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_a = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_b = commit.added_factories[1]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_factory(segment_id, factory_a);
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_factory(segment_id, factory_b);

    let snapshot = |host: &ListenHost| -> (Ticks, Ticks) {
        let view = host.render_view();
        let cache = view.factory_cache(segment_id).unwrap();
        (
            cache.get(factory_a).unwrap().sync_tick(),
            cache.get(factory_b).unwrap().sync_tick(),
        )
    };

    // Run a couple of clearing ticks to drain residual dirty/executed bits
    // from the initial `add_factory` commits and first-tick wake-ups.
    host.tick(vec![]);
    host.tick(vec![]);
    let (a0, b0) = snapshot(&host);

    // Push items into factory A's input buffer ONLY. This fires
    // mark_factory_dirty on A and apply_commit_cache_effects_impl syncs
    // same-frame. We then run a tick — which itself may execute the
    // factory (executed bitmap), but B has nothing to do.
    let factory_ref = FactoryRef::new(segment_id, factory_a);
    factory_buffer_push_via_queue(
        &mut host,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 4),
    )
    .unwrap();

    let (a_immediate, b_immediate) = snapshot(&host);
    assert!(
        a_immediate > a0,
        "factory A's sync_tick must advance same-frame after buffer push: before={a0}, after={a_immediate}"
    );
    assert_eq!(
        b_immediate, b0,
        "factory B's sync_tick must NOT advance — it wasn't mutated: before={b0}, after={b_immediate}"
    );
}

/// Same-frame coherency for factory cache: a buffer push (immediate
/// mutation) must update the cache via `apply_commit_cache_effects_impl`
/// without waiting for the next `host.tick()`. This is the critical user
/// case — player picks up / drops items and the UI reflects it instantly.
#[test]
fn factory_cache_buffer_push_visible_same_frame() {
    use factory_client::FactoryBufferPort;
    use factory_core::logistics::Stack;
    use factory_core::world::mutation::FactorySpec;
    use factory_types::{FactoryRef, ItemBatch};

    let mut host = ListenHost::new();
    let segment_id = SegmentId::new(0, 0);
    host.insert_segment(WorldId(0), segment_id, empty_segment())
        .unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            5,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        host.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let factory_id = commit.added_factories[0]
        .as_ref()
        .map(|(id, _)| *id)
        .unwrap();
    let factory_ref = FactoryRef::new(segment_id, factory_id);
    let world = WorldId(0);

    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_factory(segment_id, factory_id);

    // Drain residual dirty/executed bits.
    host.tick(vec![]);
    host.tick(vec![]);
    let pre_push_sync_tick = host
        .render_view()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .sync_tick();

    // Push items — but DO NOT call host.tick() afterwards. Same-frame
    // coherency must come from apply_commit_cache_effects_impl.
    factory_buffer_push_via_queue(
        &mut host,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(1, 4),
    )
    .unwrap();

    let post_push_sync_tick = host
        .render_view()
        .factory_cache(segment_id)
        .unwrap()
        .get(factory_id)
        .unwrap()
        .sync_tick();

    assert!(
        post_push_sync_tick > pre_push_sync_tick,
        "factory_buffer_push must advance sync_tick same-frame (no tick() called): before={pre_push_sync_tick}, after={post_push_sync_tick}"
    );
}

// =========================================================================
// Drone-count cache freshness on
// per-flight Dispatch / Return scheduler events.
// =========================================================================

/// Regression pin: the observed station's
/// drone-count cache entry reflects per-flight Dispatch and Return
/// applied during `SpatialSim::pre_core`.
///
/// `apply_scheduler_event(Dispatch|Return)` mutates the
/// spatial-side `SegmentStationSpatialIndex::{available,in_flight}_*_drones`
/// (joined into `StationCacheEntry` via `SyncFromSegmentAndSpatial`) but
/// does not itself mark the station cache dirty; without a dirty mark,
/// the dirty-driven
/// `sync_dirty_from_segment_and_spatial` leaves the cached counts
/// stale until some unrelated mutation dirties the segment — renderers
/// show pre-dispatch values for `available_local_drones` /
/// `in_flight_local_drones` until the next slot mutation.
///
/// `pre_core` therefore collects the owner station IDs from drained
/// scheduler events
/// and calls `segment.mark_stations_dirty_batch(&affected_stations)`
/// after the drain (`crates/factory-drone/src/sim.rs`).
/// This test exercises a synthetic flight injected via
/// `SpatialSim::enqueue_flight_events`, ticks past both `dispatch_tick`
/// and `return_tick`, and asserts the observed cache entry reports the
/// expected count both at the post-Dispatch decrement and at the
/// post-Return increment. Without the dirty-mark, the post-Dispatch
/// assertion fails.
#[test]
fn drone_count_cache_refresh_after_dispatch_and_return() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{
        FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId, SlotBankId,
        SlotBankRef, SlotId, TransportMode,
    };

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world = WorldId(0);

    // One drone-owning station per segment, in two segments so a flight
    // can fly between them. The dirty-mark targets `apply_scheduler_event`'s
    // owner-side reservoir mutation; only the SOURCE segment's station
    // sees count changes per flight.
    let supplier_seg = SegmentBuilder::new().build_for_world(host.universe(), world);
    let supplier_seg_id = SegmentId::new(0, 0);
    host.insert_segment(world, supplier_seg_id, supplier_seg)
        .unwrap();
    let demander_seg = SegmentBuilder::new().build_for_world(host.universe(), world);
    let demander_seg_id = SegmentId::new(1, 0);
    host.insert_segment(world, demander_seg_id, demander_seg)
        .unwrap();

    let drone_net = host.client_mut().add_drone_network();
    const INITIAL_DRONES: u16 = 4;

    // Supplier: drone fleet + one supply slot (10 items pre-loaded via
    // a follow-up slot mutation is unnecessary — we inject the flight
    // directly via `enqueue_flight_events`, bypassing the scheduler's
    // demand-match path; the source station's count contract is the
    // sole target here).
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(INITIAL_DRONES),
                global_drones: DroneModeConfig::default(),
            },
        });
        let _ = host
            .client_view()
            .commit_segment_batch(supplier_seg_id, batch);
    }
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::demand(1, 100)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(100, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(0),
                global_drones: DroneModeConfig::default(),
            },
        });
        let _ = host
            .client_view()
            .commit_segment_batch(demander_seg_id, batch);
    }

    let supplier_station = SlotBankId::new(0);
    let demander_station = SlotBankId::new(0);

    // Observe the supplier (the side whose counts will change). Tick
    // once to drain any incidental dirty bits from the AddStation
    // commits.
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(supplier_seg_id, supplier_station);
    host.tick(vec![]);

    // Cache baseline: available_local_drones == INITIAL_DRONES,
    // in_flight_local_drones == 0.
    let baseline = host
        .render_view()
        .station_cache(supplier_seg_id)
        .and_then(|c| c.get(supplier_station).cloned())
        .expect("supplier cache populated after observe + tick");
    assert_eq!(
        baseline.available_local_drones(),
        INITIAL_DRONES,
        "baseline supplier cache should show initial drone count"
    );
    assert_eq!(
        baseline.in_flight_local_drones(),
        0,
        "baseline supplier cache should show no in-flight drones"
    );

    // Inject a synthetic flight. `enqueue_flight_events` enqueues
    // Dispatch on `dispatch_tick` + Return on `return_tick` onto the
    // SOURCE segment's spatial scheduler queue (the segment that owns
    // the supplier station). `pre_core` drains them at the
    // matching tick — this is the exact path under test.
    let current = host.universe().current_tick();
    let dispatch_tick = current + 1;
    let return_tick = current + 5;
    let flight = FlightInfo {
        flight_id: FlightId(0),
        request_id: RequestId::from_segment(supplier_seg_id, 1),
        network_id: drone_net,
        src: SlotBankRef::new(supplier_seg_id, supplier_station),
        dst: SlotBankRef::new(demander_seg_id, demander_station),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 0,
        quantity: 0,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 0,
        dispatch_tick,
        // Unpowered synthetic flight (energy_cost == 0): no drain enqueued.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
        dst_arrival_tick: dispatch_tick + 2,
        return_tick,
    };
    {
        let (universe, spatial) = host.universe_and_spatial_mut();
        spatial.enqueue_flight_events(universe, &flight);
    }

    // Tick to `dispatch_tick` so `pre_core` drains the
    // Dispatch event. Post-Dispatch, the cache MUST reflect
    // `available -= 1` AND `in_flight += 1`. Without the dirty-mark
    // this fails —
    // the spatial state changes but the cache stays stale.
    while host.universe().current_tick() < dispatch_tick {
        host.tick(vec![]);
    }
    // One more tick so the post-Dispatch sync_render_caches phase
    // observes the freshly-marked dirty bit. (mark_stations_dirty_batch
    // fires during the tick that drains the scheduler event; the
    // dirty-driven sync runs at the next tick's post-sync phase.)
    host.tick(vec![]);
    let post_dispatch = host
        .render_view()
        .station_cache(supplier_seg_id)
        .and_then(|c| c.get(supplier_station).cloned())
        .expect("supplier cache still populated post-Dispatch");
    assert_eq!(
        post_dispatch.available_local_drones(),
        INITIAL_DRONES - 1,
        "post-Dispatch supplier cache must show decremented `available_local_drones` \
         (without the dirty-mark the spatial state decrements but the cache stays \
         stale at {INITIAL_DRONES})",
    );
    assert_eq!(
        post_dispatch.in_flight_local_drones(),
        1,
        "post-Dispatch supplier cache must show incremented `in_flight_local_drones`",
    );

    // Tick past `return_tick` so the Return event fires. Post-Return,
    // counts return to baseline. Without the dirty-mark, the cache
    // would STILL show
    // the (stale) post-Dispatch values, NOT the freshly-restored
    // baseline.
    while host.universe().current_tick() < return_tick {
        host.tick(vec![]);
    }
    host.tick(vec![]);
    let post_return = host
        .render_view()
        .station_cache(supplier_seg_id)
        .and_then(|c| c.get(supplier_station).cloned())
        .expect("supplier cache still populated post-Return");
    assert_eq!(
        post_return.available_local_drones(),
        INITIAL_DRONES,
        "post-Return supplier cache must show restored `available_local_drones` baseline",
    );
    assert_eq!(
        post_return.in_flight_local_drones(),
        0,
        "post-Return supplier cache must show `in_flight_local_drones == 0`",
    );
}

// =========================================================================
// Demander station
// cache freshness on a cross-segment Push delivery's PortDeposit.
// =========================================================================

/// Regression pin: the observed
/// DEMANDER station's cache reflects per-flight `PortDeposit` items
/// applied by the wave-head substrate apply
/// (`Segment::apply_due_port_effects`).
///
/// The cancel path marks stations dirty
/// (`mark_stations_dirty_batch` after `slot_clear_incoming_reservation`
/// in `cancel()`), but that alone does
/// NOT cover the steady-state delivery path: the substrate
/// `PortDeposit` arm
/// mutates `item_count` (and `reserved_incoming` when a pending
/// request exists), while the per-flight owner-station
/// `mark_stations_dirty_batch` block in `crates/factory-drone/src/sim.rs`
/// only collects OWNER stations from `SchedulerEventKind::{Dispatch,
/// Return}`. For a `Push` flight, the demander is on `dst.segment`
/// (different from the owner = `src.segment` = supplier); for a `Pull`
/// flight, the supplier is on `dst.segment` (different from the owner
/// = `src.segment` = demander). So cross-segment substrate
/// `PortWithdraw` / `PortDeposit` would leave the affected station's
/// cache
/// stale until some unrelated mutation dirtied the segment.
///
/// `pre_core`'s drain therefore also collects the local station from
/// every drained `PortWithdraw` / `PortDeposit` substrate effect and
/// merges them into the `affected_stations` set before
/// `mark_stations_dirty_batch`. This test injects a Push flight into
/// the per-segment substrate queue (via `enqueue_flight_events`),
/// observes the DEMANDER station, ticks past `dst_arrival_tick`, and
/// asserts the cached `slots[0].item_count` reflects the deposit.
/// Pre-fix, the cache stays at zero because no dirty bit fires for
/// the demander station.
#[test]
fn demander_cache_refresh_after_cross_segment_push_deposit() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_drone::{FlightDirection, FlightInfo};
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{
        FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId, SlotBankId,
        SlotBankRef, SlotId, TransportMode,
    };

    let mut host = ListenHost::new();
    let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
    let world = WorldId(0);

    // Supplier in segment 0 (owner for PUSH), demander in segment 1
    // (target of `PortDeposit`). The flight crosses segments, so the
    // per-flight scheduler Dispatch/Return marks (which only mark the
    // owner=supplier=src station on src.segment) do NOT mark the
    // demander on dst.segment — that's exactly the gap the
    // substrate-effect dirty-mark closes.
    let supplier_seg = SegmentBuilder::new().build_for_world(host.universe(), world);
    let supplier_seg_id = SegmentId::new(0, 0);
    host.insert_segment(world, supplier_seg_id, supplier_seg)
        .unwrap();
    let demander_seg = SegmentBuilder::new().build_for_world(host.universe(), world);
    let demander_seg_id = SegmentId::new(1, 0);
    host.insert_segment(world, demander_seg_id, demander_seg)
        .unwrap();

    let drone_net = host.client_mut().add_drone_network();
    const DEPOSIT_QTY: u16 = 7;

    // Supplier station (drones + supply slot). The supply slot must
    // actually hold the cargo, or the injected flight's outgoing reserve
    // fails at commit and the flight is dropped (the item analog of the
    // energy reserve) — so seed it well above DEPOSIT_QTY.
    {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(4),
                global_drones: DroneModeConfig::default(),
            },
        });
        batch.slot_add_items(pending, SlotId(0), 100);
        let _ = host
            .client_view()
            .commit_segment_batch(supplier_seg_id, batch);
    }
    // Demander station (demand slot for item 1, capacity 100). The
    // demander is where the PortDeposit lands.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::demand(1, 100)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(100, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(0),
                global_drones: DroneModeConfig::default(),
            },
        });
        let _ = host
            .client_view()
            .commit_segment_batch(demander_seg_id, batch);
    }

    let supplier_station = SlotBankId::new(0);
    let demander_station = SlotBankId::new(0);

    // Observe the DEMANDER (the cross-segment side whose cache the
    // pre-fix Dispatch/Return marks miss).
    host.client_mut()
        .observation_mut(world)
        .unwrap()
        .observe_station(demander_seg_id, demander_station);
    host.tick(vec![]);

    let baseline = host
        .render_view()
        .station_cache(demander_seg_id)
        .and_then(|c| c.get(demander_station).cloned())
        .expect("demander cache populated after observe + tick");
    assert_eq!(
        baseline.slots()[0].item_count,
        0,
        "baseline demander cache must show zero items before any deposit fires"
    );

    // Inject a synthetic Push flight: supplier → demander, quantity
    // DEPOSIT_QTY. `enqueue_flight_events` enqueues `PortWithdraw` at
    // dispatch_tick on supplier_seg, `PortDeposit` at dst_arrival_tick
    // on demander_seg, and the spatial Dispatch/Return scheduler
    // events on the owner=supplier=src segment.
    let current = host.universe().current_tick();
    let dispatch_tick = current + 1;
    let dst_arrival_tick = dispatch_tick + 2;
    let return_tick = current + 5;
    let flight = FlightInfo {
        flight_id: FlightId(0),
        request_id: RequestId::from_segment(supplier_seg_id, 1),
        network_id: drone_net,
        src: SlotBankRef::new(supplier_seg_id, supplier_station),
        dst: SlotBankRef::new(demander_seg_id, demander_station),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: 1,
        quantity: DEPOSIT_QTY,
        src_slot: SlotId(0),
        dst_slot: SlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(100, 0),
        energy_cost: 0,
        dispatch_tick,
        // Unpowered synthetic flight (energy_cost == 0): no drain enqueued.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
        dst_arrival_tick,
        return_tick,
    };
    {
        let (universe, spatial) = host.universe_and_spatial_mut();
        spatial.enqueue_flight_events(universe, &flight);
    }

    // Tick past dst_arrival_tick so pre_core drains the
    // PortDeposit. Pre-fix the demander cache stays stale (item_count
    // == 0) because no dirty bit fires on demander_seg_id; post-fix
    // the substrate-effect collection marks it.
    while host.universe().current_tick() <= dst_arrival_tick {
        host.tick(vec![]);
    }
    // One more tick so the post-deposit sync_render_caches phase
    // observes the freshly-marked dirty bit. (Same shape as the
    // drone-count cache-freshness regression test above.)
    host.tick(vec![]);

    let post_deposit = host
        .render_view()
        .station_cache(demander_seg_id)
        .and_then(|c| c.get(demander_station).cloned())
        .expect("demander cache still populated post-Deposit");
    assert_eq!(
        post_deposit.slots()[0].item_count,
        DEPOSIT_QTY,
        "post-PortDeposit demander cache must show item_count={DEPOSIT_QTY} \
         (without the substrate-effect dirty-mark the Deposit mutates the slot but no \
         dirty bit fires for the demander on cross-segment Push, so the cache stays \
         stale at 0)",
    );
}

// =========================================================================
// Per-world SPATIAL checksum
// covers drone counts (lockstep coverage).
// =========================================================================

/// Regression pin: `SpatialSim::world_state_hash`
/// returns deterministic per-world hashes that change when spatial-
/// owned per-station drone counts change (the load-bearing addition
/// over the core-only `World::state_hash`).
///
/// Core-only per-world checksums (`ServerTick.world_checksums`,
/// computed via `Universe::world_state_hash` → `World::state_hash`)
/// hash core-only state. Spatial-owned `SegmentStationSpatialIndex`
/// counts could diverge between server and client without ever showing
/// up in that checksum loop.
///
/// `SpatialSim::world_state_hash` (a per-world variant of
/// `SpatialSim::state_hash`) is emitted on the same `CHECKSUM_INTERVAL_TICKS`
/// cadence via `SpatialTick.spatial_world_checksums`. This test
/// validates two properties:
///
/// 1. Two `SpatialSim` instances built from the same wire-equivalent
///    setup return EQUAL `world_state_hash` for the same world
///    (lockstep determinism — server and client computing identical
///    hashes from identical inputs).
/// 2. Mutating drone counts on one side WITHOUT mirroring the change
///    makes the hashes DIVERGE (so divergence is detected — the
///    coverage gap stays closed).
///
/// Together these properties are what make the per-world checksum
/// loop a meaningful desync detector for spatial state.
#[test]
fn spatial_world_state_hash_detects_drone_count_divergence() {
    use factory_core::port::{SlotBankConfig, SlotConfig};
    use factory_core::world::mutation::SlotBankSpec;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{SegmentId, SlotBankId, TransportMode};

    // Setup helper: build a fresh ListenHost with one drone-owning
    // station per segment in one world. Returns the host + segment id.
    fn setup() -> (ListenHost, SegmentId) {
        let mut host = ListenHost::new();
        let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
        let world = WorldId(0);
        let seg = SegmentBuilder::new().build_for_world(host.universe(), world);
        let seg_id = SegmentId::new(0, 0);
        host.insert_segment(world, seg_id, seg).unwrap();
        let drone_net = host.client_mut().add_drone_network();
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(vec![SlotConfig::supply(1, 100, false)], cfg),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                local_drones: DroneModeConfig::new(3),
                global_drones: DroneModeConfig::default(),
            },
        });
        let _ = host.client_view().commit_segment_batch(seg_id, batch);
        host.tick(vec![]);
        (host, seg_id)
    }

    let (host_a, _seg_a) = setup();
    let (host_b, seg_b) = setup();
    let world = WorldId(0);

    // Property 1 — deterministic equality across two identically-built
    // instances. Both should compute the same per-world spatial hash.
    let hash_a = host_a.spatial().world_state_hash(host_a.universe(), world);
    let hash_b = host_b.spatial().world_state_hash(host_b.universe(), world);
    assert_eq!(
        hash_a, hash_b,
        "two identically-built spatial sims must compute equal world_state_hash"
    );
    assert!(
        hash_a.is_some(),
        "world that exists must hash to Some(_), not None"
    );

    // Missing-world contract — non-existent world is None (mirrors
    // `Universe::world_state_hash`).
    let missing_world = WorldId(99);
    let hash_missing = host_a
        .spatial()
        .world_state_hash(host_a.universe(), missing_world);
    assert_eq!(
        hash_missing, None,
        "non-existent world must hash to None (mirrors Universe::world_state_hash)"
    );

    // Property 2 — diverge host_b's spatial-side drone counts WITHOUT
    // mirroring to host_a; the hashes must differ. Use the cancel-lane
    // accessor `apply_station_drone_count_change` directly (private —
    // we use the public seam via a synthesized wire mutation).
    //
    // Direct mutate via the spatial pub seam: change supplier drone
    // count from 3 to 7 on host_b only. The local-side mutate happens
    // through `apply_station_drone_count_change` which calls
    // `set_drone_count` on the spatial index.
    let station_id = SlotBankId::new(0);
    let mut host_b = host_b;
    {
        use factory_drone::DroneCountChange;
        let (universe, spatial) = host_b.universe_and_spatial_mut();
        let _ = spatial.apply_station_drone_count_change(
            universe,
            seg_b,
            station_id,
            TransportMode::Local,
            DroneCountChange::Set(7),
        );
    }
    let hash_a_post = host_a.spatial().world_state_hash(host_a.universe(), world);
    let hash_b_post = host_b.spatial().world_state_hash(host_b.universe(), world);
    assert_eq!(hash_a_post, hash_a, "untouched host's hash must not change");
    assert_ne!(
        hash_a_post, hash_b_post,
        "drone-count divergence must change the per-world spatial hash. \
         Without the spatial half it would silently escape the per-world checksum loop \
         (core-only `World::state_hash` doesn't cover spatial-owned state)."
    );
}
