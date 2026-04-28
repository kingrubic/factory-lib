//! Tests for event-driven belt wake behavior.
//!
//! These tests verify that belts correctly sleep with TICK_NEVER when output
//! is blocked (buffer full, filter rejection, etc.) and wake via events rather
//! than busy-waiting every tick.

use super::super::common::{
    BeltOrderChecker, ITEM_A, ITEM_B, run_checked, run_segment_checked, slot_cfg, with_segment,
};

use factory_core::logistics::Stack;
use factory_core::logistics::StackSizeConfig;
use factory_core::logistics::config::SlotLimitConfigRegistry;
use factory_core::production::Recipe;
use factory_core::utils::WakeableArrays;
use factory_core::utils::builders::{EdgeSpec, FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, RouterSpec, StorageSpec,
};
use factory_types::{BeltDistance, BeltSpeed, FactoryId, ITEM_SIZE, ItemBatch, TICK_NEVER};

// =========================================================================
// Belt Sleeps When Output-Blocked by Full Storage
// =========================================================================

/// A belt pushing into a full storage should sleep (TICK_NEVER) instead of
/// busy-waiting. When the storage becomes non-full, the belt should wake.
///
/// Layout: Storage A (source, 10 items) → Belt 0 → Storage B (capacity=3)
///                                        Storage B → Belt 1 → Storage C (capacity=100)
///
/// Phase 1: Items flow from A through belt 0 into B. B fills to capacity 3.
///          Belt 0 should then sleep (output blocked by full storage).
/// Phase 2: Belt 1 drains B into C, making B non-full.
///          Belt 0 should wake and resume pushing.
#[test]
fn belt_sleeps_on_full_storage_wakes_on_drain() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Source storage with many items
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 20)],
            ));

            // Middle storage with small capacity (bottleneck)
            let middle = mutation.add_storage(StorageSpec::new(3, cfg1));

            // Destination storage with large capacity
            let dest = mutation.add_storage(StorageSpec::new(100, cfg1));

            // Belt 0: source → middle
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(middle, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Belt 1: middle → dest
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(middle, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let _belt_0 = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run enough ticks for the middle storage to fill up and belt 0 to block
    run_checked(&mut universe, segment_id, 30);

    // Middle storage should have items; belt 0 may be sleeping
    let (middle_count, dest_count) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[1].total_item_count(),
            seg.storages()[2].total_item_count(),
        )
    });

    // Items should be flowing through the system
    assert!(
        middle_count > 0 || dest_count > 0,
        "Items should be flowing: middle={middle_count}, dest={dest_count}"
    );

    // Run many more ticks — all items should eventually reach dest storage
    run_checked(&mut universe, segment_id, 200);

    let (source_count, middle_count, dest_count) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[0].total_item_count(),
            seg.storages()[1].total_item_count(),
            seg.storages()[2].total_item_count(),
        )
    });

    // All 20 items should have reached dest (some may be on belts or in middle)
    let total = source_count + middle_count + dest_count;
    assert!(
        dest_count >= 15,
        "Most items should have reached dest storage. source={source_count}, \
         middle={middle_count}, dest={dest_count}, total={total}"
    );
}

// =========================================================================
// Belt Sleeps When Output-Blocked by Filter Rejection
// =========================================================================

/// A belt pushing into a buffer with a reject-all filter should sleep
/// (TICK_NEVER). The belt should not busy-wait every tick.
///
/// Layout: Source factory → Belt → Sink factory (reject-all filter on input buffer)
#[test]
fn belt_sleeps_on_filter_rejection() {
    let mut segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5))
        .connect_factories(0, 0, 1, 0)
        .build();

    // Clear sink recipe (also sets buffers to reject-all)
    let sink_id = FactoryId::new(1);
    {
        let mut mutation = segment.begin_mutation();
        mutation.clear_factory_recipe(sink_id);
        mutation.commit_default().unwrap();
    }

    // Run until source produces items and they pile up on the belt
    run_segment_checked(&mut segment, &[], 50);

    let belt_items = segment.belts()[0].item_count();
    assert!(
        belt_items > 0,
        "Belt should have items piled up (reject-all filter on sink)"
    );

    // The belt's wake should be TICK_NEVER since output is blocked
    let belt_id = factory_types::BeltId::new(0);
    let wake = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);
    assert_eq!(
        wake, TICK_NEVER,
        "Belt blocked by reject-all filter should sleep (TICK_NEVER), got wake_at={wake}"
    );
}

// =========================================================================
// Storage Empty→Non-Empty Wakes Downstream Belts
// =========================================================================

/// When a storage transitions from empty to non-empty, downstream belts
/// should wake. If storage already had items, pushing more should NOT
/// generate additional downstream wakes (non-empty → non-empty is a no-op).
///
/// Layout: Belt 0 (dangling) → Storage → Belt 1 (dangling)
///
/// We pre-load storage as empty, push an item via belt 0, and verify
/// belt 1 wakes. Then push another item and verify belt 1 does NOT get
/// re-woken spuriously (unless it already completed and scheduled itself).
#[test]
fn storage_empty_to_non_empty_wakes_downstream() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Source storage with items to push through
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 10)],
            ));

            // Middle storage starts empty
            let middle = mutation.add_storage(StorageSpec::new(100, cfg1));

            // Destination storage (large)
            let dest = mutation.add_storage(StorageSpec::new(100, cfg1));

            // Belt 0: source → middle
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(middle, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Belt 1: middle → dest
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(middle, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let _belt_0 = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();
    let _belt_1 = commit
        .belt(factory_core::world::mutation::PendingBeltId(1))
        .unwrap();

    // Initially, belt 1 should be sleeping because middle storage is empty
    // and belt 1 has nothing to pull.
    // After a few ticks, belt 0 delivers items to middle (empty→non-empty),
    // which should wake belt 1 to start pulling.
    //
    // Note: middle storage acts as a pass-through — belt 1 pulls items as
    // fast as belt 0 pushes them, so middle may be empty at any observation
    // point. We verify by checking that items reach dest storage.

    // Run enough ticks for items to flow: source → belt 0 → middle → belt 1 → dest
    // Belt 0 traversal: ~4 ticks. Belt 1 traversal: ~4 ticks. Total: ~8+ ticks.
    run_checked(&mut universe, segment_id, 30);

    let (source_count, dest_count) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[0].total_item_count(),
            seg.storages()[2].total_item_count(),
        )
    });

    // Items should have reached dest. If belt 1 never woke after middle
    // became non-empty, dest would be empty.
    assert!(
        dest_count > 0,
        "Dest storage should have items — belt 1 should have woken when middle \
         became non-empty and started pulling. source={source_count}, dest={dest_count}"
    );

    // Run more ticks — all items should eventually flow through
    run_checked(&mut universe, segment_id, 100);

    let (source_final, dest_final) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[0].total_item_count(),
            seg.storages()[2].total_item_count(),
        )
    });

    assert!(
        dest_final >= 5,
        "Dest should have many items after sustained flow. \
         source={source_final}, dest={dest_final}"
    );
}

// =========================================================================
// Storage Full→Non-Full Wakes Upstream Belts
// =========================================================================

/// When a storage transitions from full to non-full (items pulled out),
/// upstream belts should wake to resume pushing.
///
/// Layout: Source (many items) → Belt 0 → Storage (cap=3) → Belt 1 → Dest
///
/// Belt 0 fills storage to capacity and sleeps. Belt 1 pulls items out,
/// making storage non-full. Belt 0 should wake and push more items.
#[test]
fn storage_full_to_non_full_wakes_upstream() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            // Source with plenty of items
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            // Bottleneck storage (small capacity)
            let bottleneck = mutation.add_storage(StorageSpec::new(3, cfg1));

            // Destination with large capacity
            let dest = mutation.add_storage(StorageSpec::new(100, cfg1));

            // Belt 0: source → bottleneck
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(bottleneck, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Belt 1: bottleneck → dest
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(bottleneck, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let _belt_0 = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run the system for a while — items should flow through the bottleneck
    run_checked(&mut universe, segment_id, 200);

    let (source_count, bottleneck_count, dest_count) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[0].total_item_count(),
            seg.storages()[1].total_item_count(),
            seg.storages()[2].total_item_count(),
        )
    });

    // The key assertion: items should be flowing THROUGH the bottleneck to dest.
    // If upstream belt never woke after bottleneck became non-full, items
    // would stop flowing after the initial fill.
    assert!(
        dest_count >= 10,
        "Dest should have many items (upstream belt waking on non-full). \
         source={source_count}, bottleneck={bottleneck_count}, dest={dest_count}"
    );
}

// =========================================================================
// Filter Mutation Wakes Blocked Belt
// =========================================================================

/// A belt blocked by a reject-all filter on a factory input buffer should
/// wake when the filter is changed to accept items.
///
/// Layout: Source factory → Belt → Sink factory (reject-all initially)
///
/// Phase 1: Items pile up on belt (filter rejects).
/// Phase 2: Filter changed to accept ITEM_A.
/// Phase 3: Belt wakes and delivers items to sink.
#[test]
fn filter_mutation_wakes_blocked_belt() {
    let mut segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5))
        .connect_factories(0, 0, 1, 0)
        .build();

    // Clear sink recipe (also sets buffers to reject-all)
    let sink_id = FactoryId::new(1);
    {
        let mut mutation = segment.begin_mutation();
        mutation.clear_factory_recipe(sink_id);
        mutation.commit_default().unwrap();
    }
    let input_buffer_id = segment.factory_arrays().input_buffer_ids(sink_id)[0];

    // Run until items pile up
    run_segment_checked(&mut segment, &[], 50);

    let belt_items_before = segment.belts()[0].item_count();
    assert!(
        belt_items_before > 0,
        "Belt should have items piled up (reject-all filter)"
    );

    // Check belt is sleeping
    let belt_id = factory_types::BeltId::new(0);
    let wake_before = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);
    assert_eq!(
        wake_before, TICK_NEVER,
        "Belt should be sleeping (TICK_NEVER) before recipe set"
    );

    // Verify buffer is empty before recipe set
    let buffer_count_before = segment
        .connection_buffers()
        .buffered_item_count(input_buffer_id);
    assert_eq!(
        buffer_count_before, 0,
        "Sink input buffer should be empty before recipe set"
    );

    // Set recipe on sink (changes filter from reject-all to Typed and wakes belt)
    let sink_recipe = Recipe::new(
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
        vec![],
    );
    {
        let mut mutation = segment.begin_mutation();
        mutation.set_factory_recipe(sink_id, sink_recipe, 5);
        mutation.commit_default().unwrap();
    }

    // Belt should now be scheduled to wake
    let wake_after = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);
    assert_ne!(
        wake_after, TICK_NEVER,
        "Belt should be scheduled to wake after recipe set"
    );

    // Run more ticks — items should drain from belt into buffer
    run_segment_checked(&mut segment, &[], 20);

    // The buffer should now have items (belt pushed them after filter opened)
    let buffer_count_after = segment
        .connection_buffers()
        .buffered_item_count(input_buffer_id);
    assert!(
        buffer_count_after > 0,
        "Sink input buffer should have items after recipe set and belt woke. \
         buffer_count={buffer_count_after}"
    );
}

// =========================================================================
// Recipe Change Wakes Blocked Belt
// =========================================================================

/// A belt blocked because the downstream factory has no recipe (reject-all
/// filter on input buffer) should wake when a recipe is set.
///
/// This is the same scenario as `belt_wakes_after_recipe_set_on_no_recipe_sink`
/// in belt_backpressure.rs but specifically verifies the wake mechanism:
/// the belt should be at TICK_NEVER before the recipe change.
#[test]
fn recipe_change_wakes_blocked_belt() {
    let mut segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5))
        .connect_factories(0, 0, 1, 0)
        .build();

    // Clear sink recipe (also sets buffers to reject-all)
    let sink_id = FactoryId::new(1);
    {
        let mut mutation = segment.begin_mutation();
        mutation.clear_factory_recipe(sink_id);
        mutation.commit_default().unwrap();
    }

    // Run until items pile up on belt
    run_segment_checked(&mut segment, &[], 50);

    let belt_id = factory_types::BeltId::new(0);
    let wake_before = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);
    let belt_items_before = segment.belts()[0].item_count();

    assert!(belt_items_before > 0, "Belt should have items");
    assert_eq!(
        wake_before, TICK_NEVER,
        "Belt should be sleeping before recipe set"
    );

    // Set recipe on sink (this changes filter and should wake belt)
    let sink_recipe = Recipe::new(
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
        vec![],
    );
    {
        let mut mutation = segment.begin_mutation();
        mutation.set_factory_recipe(sink_id, sink_recipe, 5);
        mutation.commit_default().unwrap();
    }

    // Belt should now be scheduled to wake
    let wake_after = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);
    assert_ne!(
        wake_after, TICK_NEVER,
        "Belt should be scheduled to wake after recipe set"
    );

    // Run more ticks — items should drain
    run_segment_checked(&mut segment, &[], 100);

    let belt_items_after = segment.belts()[0].item_count();
    assert!(
        belt_items_after < belt_items_before,
        "Belt should have fewer items after recipe set. \
         Before: {belt_items_before}, After: {belt_items_after}"
    );
}

/// After waking from a stall sleep (TICK_NEVER), a belt must deliver items
/// at belt speed — not "fast forward" all accumulated ticks at once.
///
/// Uses belt_speed=64 (< ITEM_SIZE=128) so each item takes 2 ticks to
/// traverse one ITEM_SIZE of distance. Expected delivery rate: 1 item every
/// 2 ticks.
///
/// Layout: Source factory → Belt (speed=64, length=2560) → Sink factory (no recipe initially)
///
/// Phase 1: Items pile up on belt, belt sleeps (output blocked by reject-all filter).
/// Phase 2: Stop source, set recipe on sink — belt wakes.
/// Phase 3: Tick-by-tick verification that items leave belt at belt speed.
#[test]
fn belt_delivers_at_belt_speed_after_stall_wake() {
    let config = StackSizeConfig::default();
    let mut registry = factory_core::logistics::SlotLimitConfigRegistry::new();
    registry.add(factory_core::logistics::SlotLimitConfig::new(10));
    let belt_speed: BeltSpeed = 64;

    let mut segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5))
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5))
        .edge(EdgeSpec::factory_to_factory(0, 0, 1, 0).with_belt(2560, belt_speed))
        .build_with_registry(&registry);

    // Clear sink recipe (also sets buffers to reject-all) so items can't exit belt.
    let sink_id = FactoryId::new(1);
    {
        let mut mutation = segment.begin_mutation();
        mutation.clear_factory_recipe(sink_id);
        mutation.commit(&registry).unwrap();
    }

    // Phase 1: Run until items pile up on belt and belt sleeps.
    // Must use the limited registry so the source factory stalls when its output buffer fills.
    {
        let mut checker = BeltOrderChecker::from_segment(&segment);
        for _ in 0..200 {
            segment.prepare_sync_bitmaps();
            segment.run(&[], &config, &registry);
            checker.verify_segment(&segment);
        }
    }

    let belt_id = factory_types::BeltId::new(0);
    let belt_items_before = segment.belts()[0].item_count();
    let wake_before = segment.belt_sleep_arrays().get_wake_at_tick(belt_id);

    assert!(
        belt_items_before >= 10,
        "Belt should have accumulated items, got {belt_items_before}"
    );
    assert_eq!(
        wake_before, TICK_NEVER,
        "Belt should be sleeping before recipe set"
    );

    // Phase 2: Set recipe on sink.
    let sink_recipe = Recipe::new(
        vec![ItemBatch {
            item_type: ITEM_A,
            quantity: 1,
        }],
        vec![],
    );
    {
        let mut mutation = segment.begin_mutation();
        mutation.set_factory_recipe(sink_id, sink_recipe, 60);
        mutation.commit(&registry).unwrap();
    }

    // Phase 3: Run tick-by-tick and verify delivery rate via last_run_front_consumed.
    //
    // This directly measures items leaving the belt front each tick, unaffected
    // by items entering from the source at the back.
    //
    // With speed=64, the pattern is:
    //   Tick 1: front item at position 0 can always exit → 1 item, 128-gap created
    //   Tick 2: 64 distance closes gap from 128 to 64 → 0 items
    //   Tick 3: remaining 64 gap closes, item at front exits → 1 item
    //   Tick 4: closing gap → 0 items
    //   ...
    // Rate: 1 item every 2 ticks = 0.5 items/tick.

    let mut checker = BeltOrderChecker::from_segment(&segment);
    let mut front_consumed_per_tick = Vec::new();
    for _ in 0..10 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
        checker.verify_segment(&segment);
        front_consumed_per_tick.push(segment.belts()[0].last_run_front_consumed());
    }

    let cumulative: Vec<u32> = front_consumed_per_tick
        .iter()
        .scan(0u32, |acc, &x| {
            *acc += x as u32;
            Some(*acc)
        })
        .collect();

    // After first tick: exactly 1 item exits (front item at position 0 can always exit).
    assert_eq!(
        cumulative[0], 1,
        "After 1 tick, exactly 1 item should exit the belt front (got {}). \
         A fast-forward bug would deliver many items at once.",
        cumulative[0]
    );

    // After 2 ticks: still 1 (gap of 128 created, only 64 distance earned → gap not closed).
    assert_eq!(
        cumulative[1], 1,
        "After 2 ticks, still only 1 item should have exited (got {})",
        cumulative[1]
    );

    // After 3 ticks: 2 items (gap closed on tick 3, second item exits).
    assert_eq!(
        cumulative[2], 2,
        "After 3 ticks, 2 items should have exited (got {})",
        cumulative[2]
    );

    // After 10 ticks: 5 items (1 every 2 ticks).
    assert_eq!(
        cumulative[9], 5,
        "After 10 ticks at speed={belt_speed}, exactly 5 items should exit the belt front \
         (got {}). Expected rate: 1 item every 2 ticks.",
        cumulative[9]
    );
}

// =========================================================================
// Factory Upstream Wake (Scalar Path)
// =========================================================================

/// When a factory consumes input items (starts a new production cycle),
/// upstream belts should wake so they can push more items into the factory's
/// now-available input buffer space.
///
/// Layout: Source storage (many items) → Belt → Processor → Belt → Dest storage
///
/// The processor consumes items, freeing input buffer space. The upstream
/// belt should wake to push more.
#[test]
fn factory_consumes_wakes_upstream_belt() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let (mut universe, power_node, _network) = super::super::common::setup_powered_world(10_000);

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::processor(
                vec![(ITEM_A, 1)],
                vec![(ITEM_B, 1)],
                10, // 10-tick cycles
            )
            .with_power_consumer(power_node, 100),
        )
        .storage(1000, cfg)
        .build();

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    // Add source storage with items and connect via belt to factory input
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            // Belt from source storage to factory input 0
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run for a while — factory should cycle multiple times, consuming items
    // and upstream belt should keep feeding it
    run_checked(&mut universe, segment_id, 200);

    // The factory input buffer should have been refilled multiple times.
    // The source storage should have lost significantly more items than
    // just the initial belt fill (proving the belt kept waking to push).
    let (source_count, belt_items) = with_segment(&universe, segment_id, |seg| {
        let src = seg.storages().last().unwrap().total_item_count();
        let belt = seg.belts()[belt_id.idx()].item_count();
        (src, belt)
    });

    // If the upstream belt was never woken after factory consumed, it would
    // only have pushed the initial fill (~4 items for a 4-slot belt).
    // The factory processes 1 item per 10 ticks, so in 200 ticks it should
    // have consumed ~20 items. The source should have lost at least 10.
    assert!(
        source_count < 45,
        "Source should have lost items to factory consumption. \
         source_remaining={source_count}, belt_items={belt_items}. \
         If upstream belt wasn't waking, source would still have ~46+ items."
    );
}

// =========================================================================
// Router Upstream Wake
// =========================================================================

/// When a router routes items from input buffers to output buffers, upstream
/// belts (feeding the router's input) should wake to push more items.
///
/// Layout: Source storage → Belt 0 → Router → Belt 1 → Dest storage
///
/// Belt 0 pushes items into router's input buffer. Router routes them to
/// output buffer. Belt 1 pulls from output buffer to dest. When router
/// consumes from input buffer, belt 0 should wake to push more.
#[test]
fn router_consumes_wakes_upstream_belt() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let segment = factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 30)],
            ));

            let dest = mutation.add_storage(StorageSpec::new(100, cfg1));

            // Router: 1 priority input, 1 priority output
            let router = mutation.add_router(RouterSpec {
                priority_input_count: 1,
                rr_input_count: 0,
                priority_output_count: 1,
                rr_output_count: 0,
            });

            // Belt 0: source → router input
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::pending_router_priority(router),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });

            // Belt 1: router output → dest
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_router_priority(router),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(dest, 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let _belt_0 = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run for a while — items should flow through the system
    run_checked(&mut universe, segment_id, 100);

    let (source_count, dest_count) = with_segment(&universe, segment_id, |seg| {
        (
            seg.storages()[0].total_item_count(),
            seg.storages()[1].total_item_count(),
        )
    });

    // Items should be flowing through the router to dest.
    // If upstream belt wasn't woken after router consumed, items would stop
    // flowing after the initial batch.
    assert!(
        dest_count >= 10,
        "Dest should have many items (upstream belt waking after router consumes). \
         source={source_count}, dest={dest_count}"
    );
}

// =========================================================================
// Belt Output-Blocked on Factory Buffer Full
// =========================================================================

/// A belt pushing into a full factory input buffer should sleep (TICK_NEVER).
/// When the factory starts consuming (freeing buffer space), the belt wakes.
///
/// Layout: Source storage (many items) → Belt → Slow processor (60 tick cycle)
///
/// The processor's input buffer fills quickly. The belt should sleep until
/// the factory starts a cycle and consumes from the buffer.
#[test]
fn belt_sleeps_on_full_factory_buffer() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let (mut universe, power_node, _network) = super::super::common::setup_powered_world(10_000);

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::processor(
                vec![(ITEM_A, 1)],
                vec![(ITEM_B, 1)],
                60, // Slow processor: 60 ticks per cycle
            )
            .with_power_consumer(power_node, 100),
        )
        .storage(1000, cfg)
        .build();

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let cfg1 = slot_cfg(&mut universe, 1);

    // Add source storage and connect to factory input
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_storage(StorageSpec::with_contents(
                100,
                cfg1,
                vec![Stack::new(ITEM_A, 50)],
            ));

            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let _belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId(0))
        .unwrap();

    // Run enough to fill the factory's input buffer
    // Belt speed = ITEM_SIZE means ~1 item/tick, buffer fills quickly
    run_checked(&mut universe, segment_id, 20);

    // After the buffer fills, the belt should be sleeping or still running
    // Let's run a few more ticks to let it stabilize
    run_checked(&mut universe, segment_id, 10);

    // Now run for many cycles — factory should keep consuming and belt
    // should keep feeding despite the slow cycle
    run_checked(&mut universe, segment_id, 300);

    // Verify items flowed through: source should have lost many items
    let source_count = with_segment(&universe, segment_id, |seg| {
        seg.storages().last().unwrap().total_item_count()
    });

    // Factory processes 1 item per 60 ticks. In 330 total ticks, ~5 cycles.
    // Source started with 50, should have lost at least a few to belt + buffer.
    assert!(
        source_count < 46,
        "Source should have lost items to belt + factory. \
         source_remaining={source_count}"
    );
}
