//! Tests for external storage access APIs (Universe-level push/pull/set_slot/take_slot).
//!
//! These test the ability to edit and query storage contents through the
//! Universe API, verifying wake propagation for downstream/upstream belts.

use super::super::common::{
    ITEM_A, ITEM_B, ITEM_C, add_power_network_in, run_checked, set_storage_mode_via_queue, slot_cfg,
};
use factory_core::logistics::config::SlotLimitConfig;
use factory_core::logistics::{MultiStack, Stack, StorageMode};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
use factory_spatial::SpatialSim;
use factory_types::{StorageId, StorageRef};

/// Test helper: queue + commit a single `storage_pull` and unwrap the
/// `OpResult::StoragePull` slot. The dropped immediate
/// `Universe::storage_pull` previously returned `Vec<MultiStack>`
/// directly; migrating every callsite to manually build/commit a batch
/// would be noisy, so this helper preserves call-site readability.
fn pull_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    max_stacks: u32,
    stack_size: u16,
) -> Vec<MultiStack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_pull(storage_ref.local, max_stacks, stack_size);
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_pull should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StoragePull(stacks)) => stacks,
        other => panic!("expected OpResult::StoragePull, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `storage_set_slot`. Returns the
/// displaced or merge-overflow stack from `OpResult::StorageSetSlot`.
fn set_slot_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    index: u32,
    stack: Stack,
) -> Option<Stack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_set_slot(storage_ref.local, index, stack);
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_set_slot should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StorageSetSlot(displaced)) => displaced,
        other => panic!("expected OpResult::StorageSetSlot, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `storage_take_slot`. Returns the
/// taken stack (or `None`) from `OpResult::StorageTakeSlot`.
fn take_slot_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    index: u32,
) -> Option<Stack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_take_slot(storage_ref.local, index);
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_take_slot should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StorageTakeSlot(taken)) => taken,
        other => panic!("expected OpResult::StorageTakeSlot, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `storage_move_stack`. Returns
/// what remains at the source slot from `OpResult::StorageMoveStack`.
fn move_stack_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    from: u32,
    to: u32,
) -> Option<Stack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_move_stack(storage_ref.local, from, to);
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_move_stack should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StorageMoveStack(remaining)) => remaining,
        other => panic!("expected OpResult::StorageMoveStack, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `storage_split_stack`. Returns
/// the merge-overflow stack from `OpResult::StorageSplitStack`.
fn split_stack_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    from: u32,
    count: u16,
    to: u32,
) -> Option<Stack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_split_stack(storage_ref.local, from, count, to);
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_split_stack should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StorageSplitStack(overflow)) => overflow,
        other => panic!("expected OpResult::StorageSplitStack, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `storage_push_stacks`. Returns
/// the leftover stacks from `OpResult::StoragePushStacks`.
fn push_stacks_via_queue(
    universe: &mut Universe,
    storage_ref: StorageRef,
    stacks: &[Stack],
) -> Vec<Stack> {
    let mut batch = SegmentMutationBatch::new();
    batch.storage_push_stacks(storage_ref.local, stacks.to_vec());
    let commit = universe
        .commit_segment_batch(storage_ref.segment, batch)
        .expect("segment exists")
        .expect("storage_push_stacks should not fail");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::StoragePushStacks(leftover)) => leftover,
        other => panic!("expected OpResult::StoragePushStacks, got {other:?}"),
    }
}

// =========================================================================
// storage_info Tests
// =========================================================================

#[test]
fn storage_info_returns_raw_slots() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Push items to populate
    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 50), Stack::new(ITEM_B, 30)],
    );

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.capacity, 100);
    assert_eq!(info.slots.len(), 100); // Full capacity, most are None
    assert_eq!(info.occupied_count, 2);
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_A, 50)));
    assert_eq!(info.slots[1], Some(Stack::new(ITEM_B, 30)));
    assert_eq!(info.slots[2], None);
}

#[test]
fn storage_info_nonexistent_returns_none() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    assert!(
        universe
            .storage_info(StorageRef::new(segment_id, StorageId::new(0)))
            .is_some()
    );

    assert!(
        universe
            .storage_info(StorageRef::new(segment_id, StorageId::new(99)))
            .is_none()
    );
}

#[test]
fn storage_info_includes_cursor_positions() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Empty storage: no drain, fill at 0
    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.next_drain, None);
    assert_eq!(info.next_fill, Some(0));

    // Push one item
    push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 10)]);

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.next_drain, Some(0));
    assert_eq!(info.next_fill, Some(1));
    assert_eq!(info.mode, StorageMode::Fifo);
}

// =========================================================================
// storage_set_slot Tests
// =========================================================================

#[test]
fn storage_set_slot_swap_different_type() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Pre-populate slot 0
    push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 20)]);

    let displaced = set_slot_via_queue(&mut universe, storage_ref, 0, Stack::new(ITEM_B, 10));
    assert_eq!(displaced, Some(Stack::new(ITEM_A, 20)));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_B, 10)));
}

#[test]
fn storage_set_slot_merge_same_type() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg64 = slot_cfg(&mut universe, 64);
    let segment = SegmentBuilder::new()
        .storage(10, cfg64)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 40)]);

    // Merge 30 into 40 with limit 64 → fills to 64, overflow 6
    let overflow = set_slot_via_queue(&mut universe, storage_ref, 0, Stack::new(ITEM_A, 30));
    assert_eq!(overflow, Some(Stack::new(ITEM_A, 6)));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_A, 64)));
}

#[test]
fn storage_set_slot_places_at_exact_index() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Set on empty storage at index 5 → places at index 5
    let result = set_slot_via_queue(&mut universe, storage_ref, 5, Stack::new(ITEM_A, 15));
    assert_eq!(result, None);

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.occupied_count, 1);
    assert_eq!(info.slots[5], Some(Stack::new(ITEM_A, 15)));
    assert_eq!(info.slots[0], None); // Gap preserved
}

// =========================================================================
// storage_take_slot Tests
// =========================================================================

#[test]
fn storage_take_slot_removes_stack() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
    );

    let taken = take_slot_via_queue(&mut universe, storage_ref, 0);
    assert_eq!(taken, Some(Stack::new(ITEM_A, 20)));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.occupied_count, 1);
    assert_eq!(info.slots[0], None); // Gap left behind (no shift)
    assert_eq!(info.slots[1], Some(Stack::new(ITEM_B, 30)));
}

#[test]
fn storage_take_slot_empty_returns_none() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    let taken = take_slot_via_queue(&mut universe, storage_ref, 0);
    assert_eq!(taken, None);
}

// =========================================================================
// storage_push_stacks Tests
// =========================================================================

#[test]
fn storage_push_stacks_all_fit() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    let overflow = push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
    );
    assert!(overflow.is_empty());
    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 50);
}

#[test]
fn storage_push_stacks_with_overflow() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(2, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    let overflow = push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[
            Stack::new(ITEM_A, 20),
            Stack::new(ITEM_B, 30),
            Stack::new(3, 10),
        ],
    );
    assert_eq!(overflow.len(), 1);
    assert_eq!(overflow[0], Stack::new(3, 10));
}

// =========================================================================
// storage_pull Tests
// =========================================================================

#[test]
fn storage_pull_extracts_items() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 50)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    let pulled = pull_via_queue(&mut universe, storage_ref, 2, 10);
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 30);
}

// =========================================================================
// storage_move_stack Tests
// =========================================================================

#[test]
fn storage_move_stack_to_empty_slot() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 20)]);

    let result = move_stack_via_queue(&mut universe, storage_ref, 0, 5);
    assert_eq!(result, None);

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], None);
    assert_eq!(info.slots[5], Some(Stack::new(ITEM_A, 20)));
    assert_eq!(info.occupied_count, 1);
}

#[test]
fn storage_move_stack_swap_different_type() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
    );

    let result = move_stack_via_queue(&mut universe, storage_ref, 0, 1);
    assert_eq!(result, Some(Stack::new(ITEM_B, 30)));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_B, 30)));
    assert_eq!(info.slots[1], Some(Stack::new(ITEM_A, 20)));
}

#[test]
fn storage_move_stack_merge_same_type() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 20), Stack::new(ITEM_A, 30)],
    );

    let result = move_stack_via_queue(&mut universe, storage_ref, 0, 1);
    assert_eq!(result, None); // Full merge

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], None);
    assert_eq!(info.slots[1], Some(Stack::new(ITEM_A, 50)));
    assert_eq!(info.occupied_count, 1);
}

// =========================================================================
// storage_split_stack Tests
// =========================================================================

#[test]
fn storage_split_stack_to_empty_slot() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 20)]);

    let result = split_stack_via_queue(&mut universe, storage_ref, 0, 8, 3);
    assert_eq!(result, None);

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_A, 12)));
    assert_eq!(info.slots[3], Some(Stack::new(ITEM_A, 8)));
    assert_eq!(info.occupied_count, 2);
}

#[test]
fn storage_split_stack_rejects_different_type_target() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment = SegmentBuilder::new()
        .storage(10, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 20), Stack::new(ITEM_B, 30)],
    );

    // Split A into slot with B → rejected silently
    let result = split_stack_via_queue(&mut universe, storage_ref, 0, 5, 1);
    assert_eq!(result, None);

    // Nothing changed
    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.slots[0], Some(Stack::new(ITEM_A, 20)));
    assert_eq!(info.slots[1], Some(Stack::new(ITEM_B, 30)));
}

// =========================================================================
// Wake Propagation Tests
// =========================================================================

#[test]
fn push_into_empty_storage_wakes_downstream_belt() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (power_node, _network) = add_power_network_in(&mut universe, world, 10_000);

    // Layout: Storage -> Belt -> Sink Factory
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], 5).with_power_consumer(power_node, 100))
        .storage(100, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Let the system settle (belt + factory should be sleeping)
    run_checked(&mut universe, &mut spatial, segment_id, 10);

    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 0);

    // Push items externally
    let overflow = push_stacks_via_queue(&mut universe, storage_ref, &[Stack::new(ITEM_A, 10)]);
    assert!(overflow.is_empty());

    // Run ticks — downstream belt should wake and deliver items
    run_checked(&mut universe, &mut spatial, segment_id, 50);

    let remaining = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        remaining < 10,
        "expected items to flow out of storage, but {remaining} remain"
    );
}

#[test]
fn pull_from_full_storage_wakes_upstream_belt() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (power_node, _network) = add_power_network_in(&mut universe, world, 10_000);

    // Layout: Source Factory -> Belt -> Storage (capacity 2)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node, 100))
        .storage(2, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Run until storage is full
    run_checked(&mut universe, &mut spatial, segment_id, 200);

    let count_before = universe.storage_item_count(storage_ref).unwrap();
    assert!(count_before > 0, "storage should have items");

    // Pull all items externally
    pull_via_queue(&mut universe, storage_ref, 10, 64);
    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 0);

    // Run more ticks — upstream belt should wake and deliver more items
    run_checked(&mut universe, &mut spatial, segment_id, 100);

    let count_after = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        count_after > 0,
        "expected items to flow back into storage after pull, but count is {count_after}"
    );
}

#[test]
fn move_stack_full_merge_on_full_storage_wakes_upstream_belt() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let (power_node, _network) = add_power_network_in(&mut universe, world, 10_000);

    // Layout: Source Factory (produces ITEM_B) -> Belt -> Storage (capacity 2)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(power_node, 100))
        .storage(2, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Run until source has produced items (they merge into slot 0)
    run_checked(&mut universe, &mut spatial, segment_id, 100);

    let count_b = universe
        .storage_item_count_by_type(storage_ref, ITEM_B)
        .unwrap();
    assert!(count_b > 0, "storage should have ITEM_B from source");

    // Manually fill slot 1 with a different type to make storage full (2/2)
    set_slot_via_queue(&mut universe, storage_ref, 1, Stack::new(ITEM_A, 10));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.occupied_count, 2, "storage should be full (2/2 slots)");

    // Now take slot 1 (ITEM_A) and set both slots to ITEM_A so we can merge
    take_slot_via_queue(&mut universe, storage_ref, 0);
    take_slot_via_queue(&mut universe, storage_ref, 1);
    set_slot_via_queue(&mut universe, storage_ref, 0, Stack::new(ITEM_A, 10));
    set_slot_via_queue(&mut universe, storage_ref, 1, Stack::new(ITEM_A, 10));

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.occupied_count, 2, "storage should be full (2/2 slots)");

    // Clear transition flags by running one tick
    spatial.tick(&mut universe);

    // Full-merge move: merge slot 1 into slot 0 (same type), freeing one slot
    let result = move_stack_via_queue(&mut universe, storage_ref, 1, 0);
    assert_eq!(result, None, "same type should fully merge");

    let info = universe.storage_info(storage_ref).unwrap();
    assert_eq!(info.occupied_count, 1, "one slot freed by merge");

    let count_after_merge = universe.storage_item_count(storage_ref).unwrap();

    // Run more ticks — upstream belt should wake and deliver ITEM_B items
    run_checked(&mut universe, &mut spatial, segment_id, 100);

    let count_after = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        count_after > count_after_merge,
        "expected items to flow into storage after merge freed a slot, \
         but count went from {count_after_merge} to {count_after}"
    );
}

// =========================================================================
// FIFO/LIFO Bulk Transfer Tests
// =========================================================================

#[test]
fn pull_fifo_returns_items_in_insertion_order() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Push three different item types in order: A, B, C
    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[
            Stack::new(ITEM_A, 10),
            Stack::new(ITEM_B, 20),
            Stack::new(ITEM_C, 30),
        ],
    );

    // FIFO is default — pull should return A first
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 10);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    // Next pull should return B
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 20);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 20);

    // Final pull should return C
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 30);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 30);

    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 0);
}

#[test]
fn pull_lifo_returns_items_in_reverse_insertion_order() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Push three different item types in order: A, B, C
    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[
            Stack::new(ITEM_A, 10),
            Stack::new(ITEM_B, 20),
            Stack::new(ITEM_C, 30),
        ],
    );

    // Switch to LIFO mode
    set_storage_mode_via_queue(&mut universe, storage_ref, StorageMode::Lifo);

    // LIFO pull should return C (last pushed) first
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 30);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 30);

    // Next pull should return B
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 20);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 20);

    // Final pull should return A (first pushed)
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 10);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_A);
    assert_eq!(pulled[0].item_count, 10);

    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 0);
}

#[test]
fn pull_lifo_partial_stacks_from_back() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[Stack::new(ITEM_A, 10), Stack::new(ITEM_B, 25)],
    );

    set_storage_mode_via_queue(&mut universe, storage_ref, StorageMode::Lifo);

    // Pull with stack_size=10 from LIFO — should take 10 from the back slot (B has 25)
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 10);
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].item_type, ITEM_B);
    assert_eq!(pulled[0].item_count, 10);

    // B should still have 15 remaining, A untouched
    assert_eq!(
        universe
            .storage_item_count_by_type(storage_ref, ITEM_A)
            .unwrap(),
        10
    );
    assert_eq!(
        universe
            .storage_item_count_by_type(storage_ref, ITEM_B)
            .unwrap(),
        15
    );
}

#[test]
fn pull_lifo_multiple_stacks_drains_from_back() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[
            Stack::new(ITEM_A, 10),
            Stack::new(ITEM_B, 15),
            Stack::new(ITEM_C, 8),
        ],
    );

    set_storage_mode_via_queue(&mut universe, storage_ref, StorageMode::Lifo);

    // Pull 3 stacks of size 10 in LIFO mode:
    // - Stack 1: 8 items of C (depletes C slot)
    // - Stack 2: 10 items of B (partial, B has 15)
    // - Stack 3: 5 items of B (depletes B slot)
    let pulled = pull_via_queue(&mut universe, storage_ref, 3, 10);
    assert_eq!(pulled.len(), 3);

    assert_eq!(pulled[0].item_type, ITEM_C);
    assert_eq!(pulled[0].item_count, 8);

    assert_eq!(pulled[1].item_type, ITEM_B);
    assert_eq!(pulled[1].item_count, 10);

    assert_eq!(pulled[2].item_type, ITEM_B);
    assert_eq!(pulled[2].item_count, 5);

    // Only A should remain
    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 10);
    assert_eq!(
        universe
            .storage_item_count_by_type(storage_ref, ITEM_A)
            .unwrap(),
        10
    );
}

#[test]
fn switching_mode_mid_use_changes_extraction_direction() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .storage(100, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Push A, B, C
    push_stacks_via_queue(
        &mut universe,
        storage_ref,
        &[
            Stack::new(ITEM_A, 10),
            Stack::new(ITEM_B, 10),
            Stack::new(ITEM_C, 10),
        ],
    );

    // FIFO pull → should get A
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 10);
    assert_eq!(pulled[0].item_type, ITEM_A);

    // Switch to LIFO
    set_storage_mode_via_queue(&mut universe, storage_ref, StorageMode::Lifo);

    // LIFO pull → should get C (back)
    let pulled = pull_via_queue(&mut universe, storage_ref, 1, 10);
    assert_eq!(pulled[0].item_type, ITEM_C);

    // Only B remains
    assert_eq!(universe.storage_item_count(storage_ref).unwrap(), 10);
    assert_eq!(
        universe
            .storage_item_count_by_type(storage_ref, ITEM_B)
            .unwrap(),
        10
    );
}
