//! Belt drain rate tests using the mutation API.
//!
//! Verifies that belt throughput is correctly limited by belt speed when
//! draining into a downstream storage, exercised through the full segment
//! execution path (mutation API → segment.run → batch schedule).

use factory_core::world::World;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, FactorySpec, PendingEdgeSpec, StorageSpec,
};
use factory_types::{ITEM_SIZE, ItemBatch, StorageRef};

fn empty_segment() -> factory_core::world::Segment {
    factory_core::world::Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    )
}

/// Helper: create source factory → belt (given speed/length) → storage via
/// the mutation API.  Returns (world, segment_id, storage_id).
fn setup_source_belt_storage(
    belt_speed: u32,
    belt_slots: u32,
) -> (World, factory_types::SegmentId, factory_types::StorageId) {
    let mut world = World::new();
    let segment_id = world.add_segment(empty_segment()).unwrap();

    let commit = world
        .mutate_segment(segment_id, |mutation| {
            // Source factory: produces 1 item every tick (fast, so belt is the bottleneck)
            let source = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                1, // 1 tick per cycle
                0,
                1,
            ));

            let storage = mutation.add_storage(StorageSpec::new(10_000, 100));

            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::pending_factory(source, 0)),
                to: BeltEndpointRef::Connected(ConnectionTarget::pending_storage(storage, 0)),
                belt_length: ITEM_SIZE * belt_slots,
                belt_speed,
            });
        })
        .unwrap()
        .unwrap();

    let storage_id = commit
        .storage(factory_core::world::mutation::PendingStorageId(0))
        .unwrap();

    (world, segment_id, storage_id)
}

fn storage_count(
    world: &World,
    segment_id: factory_types::SegmentId,
    storage_id: factory_types::StorageId,
) -> u32 {
    world
        .storage_item_count(StorageRef::new(segment_id, storage_id))
        .unwrap()
}

/// Verify that a slow belt (speed=1) connected via the mutation API drains
/// items at exactly 1 per ITEM_SIZE (128) ticks in steady state.
///
/// Source factory (1 item/tick) → 4-slot belt (speed=1) → storage.
///
/// Traversal: first item enters and must travel 3 × ITEM_SIZE = 384 distance
/// at speed=1. No items should arrive in storage during this priming window.
/// After priming, each subsequent item drains every ~128 ticks (the gap that
/// opens when one item exits must be closed by the next at speed=1).
#[test]
fn mutation_api_slow_belt_drain_rate() {
    let (mut world, seg, store) = setup_source_belt_storage(1, 4);

    // Phase 1 — priming: no items should reach storage for the first ~380 ticks.
    for _ in 0..380 {
        world.run();
    }
    assert_eq!(
        storage_count(&world, seg, store),
        0,
        "no items should arrive during belt traversal (380 ticks at speed=1)"
    );

    // Phase 2 — first item drains around tick ~385.
    // Allow a few ticks of slack for pipeline staging (factory → buffer → belt).
    for _ in 380..400 {
        world.run();
    }
    let first = storage_count(&world, seg, store);
    assert_eq!(
        first, 1,
        "exactly 1 item should have drained by tick 400, got {first}"
    );

    // Phase 3 — steady state: subsequent items every ~128 ticks.
    // Run 128 more ticks; should get exactly 1 more item.
    for _ in 400..528 {
        world.run();
    }
    let second = storage_count(&world, seg, store);
    assert_eq!(
        second, 2,
        "second item should drain ~128 ticks after first, got {second}"
    );

    // Run another 128-tick window — third item.
    for _ in 528..656 {
        world.run();
    }
    let third = storage_count(&world, seg, store);
    assert_eq!(
        third, 3,
        "third item should drain ~128 ticks after second, got {third}"
    );
}

/// Verify that a half-speed belt (speed=64) drains 1 item every ~2 ticks in
/// steady state through the full segment execution path.
///
/// Source factory (1 item/tick) → 4-slot belt (speed=64) → storage.
///
/// Traversal: 3 × ITEM_SIZE / 64 = 6 ticks. After priming, each item drains
/// every ceil(ITEM_SIZE / 64) = 2 ticks.
#[test]
fn mutation_api_half_speed_belt_drain_rate() {
    let (mut world, seg, store) = setup_source_belt_storage(64, 4);

    // Phase 1 — priming: items traverse 3 slots at speed=64 ≈ 6 ticks.
    for _ in 0..5 {
        world.run();
    }
    assert_eq!(
        storage_count(&world, seg, store),
        0,
        "no items should arrive during priming (5 ticks at speed=64)"
    );

    // Phase 2 — first item drains around tick 7-9.
    for _ in 5..10 {
        world.run();
    }
    let after_10 = storage_count(&world, seg, store);
    assert!(
        after_10 >= 1,
        "first item should have drained by tick 10, got {after_10}"
    );

    // Phase 3 — steady state: ~1 item every 2 ticks = ~0.5 items/tick.
    // Run 100 more ticks (tick 10..110). Should get ~50 more items.
    for _ in 10..110 {
        world.run();
    }
    let after_110 = storage_count(&world, seg, store);
    let steady_items = after_110 - after_10;

    // At 0.5 items/tick over 100 ticks → ~50 items.
    assert!(
        (45..=55).contains(&steady_items),
        "expected ~50 items in 100 ticks at speed=64 (0.5 items/tick), got {steady_items}"
    );
}

/// Verify that a full-speed belt (speed=ITEM_SIZE) drains 1 item per tick in
/// steady state through the full segment execution path.
///
/// Source factory (1 item/tick) → 10-slot belt (speed=128) → storage.
///
/// Traversal: 9 ticks. After priming, exactly 1 item drains per tick.
#[test]
fn mutation_api_full_speed_belt_drain_rate() {
    let (mut world, seg, store) = setup_source_belt_storage(ITEM_SIZE, 10);

    // Phase 1 — priming: items traverse 9 slots at speed=ITEM_SIZE ≈ 9 ticks.
    for _ in 0..8 {
        world.run();
    }
    assert_eq!(
        storage_count(&world, seg, store),
        0,
        "no items should arrive during priming (8 ticks at speed=ITEM_SIZE)"
    );

    // Phase 2 — first drain around tick 9-10.
    for _ in 8..12 {
        world.run();
    }
    let after_prime = storage_count(&world, seg, store);
    assert!(
        after_prime >= 1,
        "at least 1 item should have drained by tick 12, got {after_prime}"
    );

    // Phase 3 — steady state: exactly 1 item per tick.
    // Record baseline, then run 100 ticks.
    let baseline = storage_count(&world, seg, store);
    for _ in 0..100 {
        world.run();
    }
    let after_100 = storage_count(&world, seg, store);
    let steady_items = after_100 - baseline;

    assert_eq!(
        steady_items, 100,
        "full-speed belt should drain exactly 1 item/tick, got {steady_items} in 100 ticks"
    );
}
