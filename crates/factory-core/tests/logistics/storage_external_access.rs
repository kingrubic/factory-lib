//! Tests for external storage access APIs (World-level push/pull/set_slot/take_slot).
//!
//! These test the ability to edit and query storage contents through the
//! World API, verifying wake propagation for downstream/upstream belts.

use super::super::common::{ITEM_A, ITEM_B, ITEM_C, add_power_network};
use factory_core::logistics::{Stack, StorageMode};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{StorageId, StorageRef};

// =========================================================================
// storage_info Tests
// =========================================================================

#[test]
fn storage_info_returns_raw_slots() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Push items to populate
    world
        .storage_push_stacks(
            storage_ref,
            &[Stack::new(ITEM_A, 50), Stack::new(ITEM_B, 30)],
        )
        .unwrap();

    let info = world.storage_info(storage_ref).unwrap();
    assert_eq!(info.capacity, 100);
    assert_eq!(info.slots.len(), 2);
    assert_eq!(info.slots[0], Stack::new(ITEM_A, 50));
    assert_eq!(info.slots[1], Stack::new(ITEM_B, 30));
}

#[test]
fn storage_info_nonexistent_returns_none() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();

    assert!(
        world
            .storage_info(StorageRef::new(segment_id, StorageId::new(0, 0)))
            .is_some()
    );

    assert!(
        world
            .storage_info(StorageRef::new(segment_id, StorageId::new(99, 0)))
            .is_none()
    );
}

// =========================================================================
// storage_set_slot Tests
// =========================================================================

#[test]
fn storage_set_slot_swap_different_type() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Pre-populate slot 0
    world
        .storage_push_stacks(storage_ref, &[Stack::new(ITEM_A, 20)])
        .unwrap();

    let displaced = world
        .storage_set_slot(storage_ref, 0, Stack::new(ITEM_B, 10))
        .unwrap();
    assert_eq!(displaced, Some(Stack::new(ITEM_A, 20)));

    let info = world.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Stack::new(ITEM_B, 10));
}

#[test]
fn storage_set_slot_merge_same_type() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage_with_limit(10, 64).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    world
        .storage_push_stacks(storage_ref, &[Stack::new(ITEM_A, 40)])
        .unwrap();

    // Merge 30 into 40 with limit 64 → fills to 64, overflow 6
    let overflow = world
        .storage_set_slot(storage_ref, 0, Stack::new(ITEM_A, 30))
        .unwrap();
    assert_eq!(overflow, Some(Stack::new(ITEM_A, 6)));

    let info = world.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Stack::new(ITEM_A, 64));
}

#[test]
fn storage_set_slot_append_to_empty_position() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Set on empty storage at any index → appends
    let result = world
        .storage_set_slot(storage_ref, 5, Stack::new(ITEM_A, 15))
        .unwrap();
    assert_eq!(result, None);

    let info = world.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots.len(), 1);
    assert_eq!(info.slots[0], Stack::new(ITEM_A, 15));
}

// =========================================================================
// storage_take_slot Tests
// =========================================================================

#[test]
fn storage_take_slot_removes_stack() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    world
        .storage_push_stacks(
            storage_ref,
            &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
        )
        .unwrap();

    let taken = world.storage_take_slot(storage_ref, 0).unwrap();
    assert_eq!(taken, Some(Stack::new(ITEM_A, 20)));

    let info = world.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots.len(), 1);
    assert_eq!(info.slots[0], Stack::new(ITEM_B, 30));
}

#[test]
fn storage_take_slot_empty_returns_none() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    let taken = world.storage_take_slot(storage_ref, 0).unwrap();
    assert_eq!(taken, None);
}

// =========================================================================
// storage_push_stacks Tests
// =========================================================================

#[test]
fn storage_push_stacks_all_fit() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    let overflow = world
        .storage_push_stacks(
            storage_ref,
            &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
        )
        .unwrap();
    assert!(overflow.is_empty());
    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 50);
}

#[test]
fn storage_push_stacks_with_overflow() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage(2).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    let overflow = world
        .storage_push_stacks(
            storage_ref,
            &[
                Stack::new(ITEM_A, 20),
                Stack::new(ITEM_B, 30),
                Stack::new(3, 10),
            ],
        )
        .unwrap();
    assert_eq!(overflow.len(), 1);
    assert_eq!(overflow[0], Stack::new(3, 10));
}

// =========================================================================
// storage_pull Tests
// =========================================================================

#[test]
fn storage_pull_extracts_items() {
    let mut world = World::new();
    let segment = SegmentBuilder::new().storage_with_items(ITEM_A, 50).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    let pulled = world.storage_pull(storage_ref, 2, 10).unwrap();
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 30);
}

// =========================================================================
// Wake Propagation Tests
// =========================================================================

#[test]
fn push_into_empty_storage_wakes_downstream_belt() {
    let mut world = World::new();
    let (power_node, _network) = add_power_network(&mut world, 10_000);

    // Layout: Storage -> Belt -> Sink Factory
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5).with_power_consumer(power_node, 100))
        .storage(100)
        .connect_storage_to_factory(0, 0, 0)
        .build();

    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Let the system settle (belt + factory should be sleeping)
    for _ in 0..10 {
        world.run();
    }

    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 0);

    // Push items externally
    let overflow = world
        .storage_push_stacks(storage_ref, &[Stack::new(ITEM_A, 10)])
        .unwrap();
    assert!(overflow.is_empty());

    // Run ticks — downstream belt should wake and deliver items
    for _ in 0..50 {
        world.run();
    }

    let remaining = world.storage_item_count(storage_ref).unwrap();
    assert!(
        remaining < 10,
        "expected items to flow out of storage, but {remaining} remain"
    );
}

#[test]
fn pull_from_full_storage_wakes_upstream_belt() {
    let mut world = World::new();
    let (power_node, _network) = add_power_network(&mut world, 10_000);

    // Layout: Source Factory -> Belt -> Storage (capacity 2)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node, 100))
        .storage(2)
        .connect_factory_to_storage(0, 0)
        .build();

    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Run until storage is full
    for _ in 0..200 {
        world.run();
    }

    let count_before = world.storage_item_count(storage_ref).unwrap();
    assert!(count_before > 0, "storage should have items");

    // Pull all items externally
    world.storage_pull(storage_ref, 10, 64).unwrap();
    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 0);

    // Run more ticks — upstream belt should wake and deliver more items
    for _ in 0..100 {
        world.run();
    }

    let count_after = world.storage_item_count(storage_ref).unwrap();
    assert!(
        count_after > 0,
        "expected items to flow back into storage after pull, but count is {count_after}"
    );
}

// =========================================================================
// FIFO/LIFO Bulk Transfer Tests
// =========================================================================

#[test]
fn pull_fifo_returns_items_in_insertion_order() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Push three different item types in order: A, B, C
    world
        .storage_push_stacks(
            storage_ref,
            &[
                Stack::new(ITEM_A, 10),
                Stack::new(ITEM_B, 20),
                Stack::new(ITEM_C, 30),
            ],
        )
        .unwrap();

    // FIFO is default — pull should return A first
    let pulled = world.storage_pull(storage_ref, 1, 10).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    // Next pull should return B
    let pulled = world.storage_pull(storage_ref, 1, 20).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 20);

    // Final pull should return C
    let pulled = world.storage_pull(storage_ref, 1, 30).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 30);

    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 0);
}

#[test]
fn pull_lifo_returns_items_in_reverse_insertion_order() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Push three different item types in order: A, B, C
    world
        .storage_push_stacks(
            storage_ref,
            &[
                Stack::new(ITEM_A, 10),
                Stack::new(ITEM_B, 20),
                Stack::new(ITEM_C, 30),
            ],
        )
        .unwrap();

    // Switch to LIFO mode
    world
        .set_storage_mode(storage_ref, StorageMode::Lifo)
        .unwrap();

    // LIFO pull should return C (last pushed) first
    let pulled = world.storage_pull(storage_ref, 1, 30).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 30);

    // Next pull should return B
    let pulled = world.storage_pull(storage_ref, 1, 20).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 20);

    // Final pull should return A (first pushed)
    let pulled = world.storage_pull(storage_ref, 1, 10).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 0);
}

#[test]
fn pull_lifo_partial_stacks_from_back() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    world
        .storage_push_stacks(
            storage_ref,
            &[Stack::new(ITEM_A, 10), Stack::new(ITEM_B, 25)],
        )
        .unwrap();

    world
        .set_storage_mode(storage_ref, StorageMode::Lifo)
        .unwrap();

    // Pull with stack_size=10 from LIFO — should take 10 from the back slot (B has 25)
    let pulled = world.storage_pull(storage_ref, 1, 10).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 10);

    // B should still have 15 remaining, A untouched
    assert_eq!(
        world
            .storage_item_count_by_type(storage_ref, ITEM_A)
            .unwrap(),
        10
    );
    assert_eq!(
        world
            .storage_item_count_by_type(storage_ref, ITEM_B)
            .unwrap(),
        15
    );
}

#[test]
fn pull_lifo_multiple_stacks_drains_from_back() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    world
        .storage_push_stacks(
            storage_ref,
            &[
                Stack::new(ITEM_A, 10),
                Stack::new(ITEM_B, 15),
                Stack::new(ITEM_C, 8),
            ],
        )
        .unwrap();

    world
        .set_storage_mode(storage_ref, StorageMode::Lifo)
        .unwrap();

    // Pull 3 stacks of size 10 in LIFO mode:
    // - Stack 1: 8 items of C (depletes C slot)
    // - Stack 2: 10 items of B (partial, B has 15)
    // - Stack 3: 5 items of B (depletes B slot)
    let pulled = world.storage_pull(storage_ref, 3, 10).unwrap();
    assert_eq!(pulled.len(), 3);

    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 8);

    assert_eq!(pulled[1].item_type, ITEM_B);
    assert_eq!(pulled[1].item_count, 10);

    assert_eq!(pulled[2].item_type, ITEM_B);
    assert_eq!(pulled[2].item_count, 5);

    // Only A should remain
    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 10);
    assert_eq!(
        world
            .storage_item_count_by_type(storage_ref, ITEM_A)
            .unwrap(),
        10
    );
}

#[test]
fn set_storage_mode_nonexistent_returns_none() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(10).build();
    let segment_id = world.add_segment(segment).unwrap();

    // Valid storage exists
    assert!(
        world
            .set_storage_mode(
                StorageRef::new(segment_id, StorageId::new(0, 0)),
                StorageMode::Lifo,
            )
            .is_some()
    );

    // Nonexistent storage
    assert!(
        world
            .set_storage_mode(
                StorageRef::new(segment_id, StorageId::new(99, 0)),
                StorageMode::Lifo,
            )
            .is_none()
    );
}

#[test]
fn switching_mode_mid_use_changes_extraction_direction() {
    let mut world = World::new();

    let segment = SegmentBuilder::new().storage(100).build();
    let segment_id = world.add_segment(segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));

    // Push A, B, C
    world
        .storage_push_stacks(
            storage_ref,
            &[
                Stack::new(ITEM_A, 10),
                Stack::new(ITEM_B, 10),
                Stack::new(ITEM_C, 10),
            ],
        )
        .unwrap();

    // FIFO pull → should get A
    let pulled = world.storage_pull(storage_ref, 1, 10).unwrap();
    assert_eq!(pulled[0].item_type, ITEM_A);

    // Switch to LIFO
    world
        .set_storage_mode(storage_ref, StorageMode::Lifo)
        .unwrap();

    // LIFO pull → should get C (back)
    let pulled = world.storage_pull(storage_ref, 1, 10).unwrap();
    assert_eq!(pulled[0].item_type, ITEM_C);

    // Only B remains
    assert_eq!(world.storage_item_count(storage_ref).unwrap(), 10);
    assert_eq!(
        world
            .storage_item_count_by_type(storage_ref, ITEM_B)
            .unwrap(),
        10
    );
}
