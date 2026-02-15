//! Integration tests for external factory buffer push/pull API.
//!
//! Tests the `factory_buffer_push` and `factory_buffer_pull` methods
//! that allow players to manually feed items into factory input buffers
//! and take completed items from output buffers.

use super::super::common::run_checked;
use factory_core::logistics::Stack;
use factory_core::logistics::buffer::ConnectionBufferId;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{FactoryId, FactoryRef, ItemType};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const CYCLE_TICKS: u64 = 5;

/// Helper: creates a world with a processor factory (ITEM_A → ITEM_B)
/// and returns (world, segment_id, factory_ref).
fn setup_processor() -> (World, factory_types::SegmentId, FactoryRef) {
    let mut world = World::new();
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 2)],
            vec![(ITEM_B, 1)],
            CYCLE_TICKS,
        ))
        .build();
    let segment_id = world.add_segment(segment).unwrap();
    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0, 0));
    (world, segment_id, factory_ref)
}

// =========================================================================
// Push Tests
// =========================================================================

#[test]
fn push_to_input_buffer_accepted() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    let leftover = world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, 2))
        .unwrap();
    assert_eq!(leftover, 0, "all items should be accepted");

    // Verify buffer contents
    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 2);
    assert_eq!(info.inputs[0].current_item_type, Some(ITEM_A));
}

#[test]
fn push_wrong_type_rejected_by_filter() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    // Push ITEM_B into a buffer filtered for ITEM_A
    let leftover = world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_B, 5))
        .unwrap();
    assert_eq!(leftover, 5, "all items should be rejected by filter");

    // Buffer should remain empty
    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 0);
}

#[test]
fn push_respects_capacity() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;
    let capacity = info.inputs[0].capacity;

    // Push more than capacity
    let leftover = world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, capacity + 5))
        .unwrap();
    assert_eq!(leftover, 5, "5 items should overflow");

    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, capacity);
}

#[test]
fn push_to_output_buffer_accepted() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let output_buf = info.outputs[0].buffer_id;

    let leftover = world
        .factory_buffer_push(factory_ref, output_buf, Stack::new(ITEM_B, 3))
        .unwrap();
    assert_eq!(leftover, 0);

    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.outputs[0].item_count, 3);
}

// =========================================================================
// Pull Tests
// =========================================================================

#[test]
fn pull_from_empty_buffer_returns_none() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    let result = world
        .factory_buffer_pull(factory_ref, input_buf, 5)
        .unwrap();
    assert_eq!(result, None, "pulling from empty buffer should return None");
}

#[test]
fn pull_from_buffer_with_items() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    // Push items first
    world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, 8))
        .unwrap();

    // Pull some
    let result = world
        .factory_buffer_pull(factory_ref, input_buf, 3)
        .unwrap()
        .unwrap();
    assert_eq!(result.item_type, ITEM_A);
    assert_eq!(result.item_count, 3);

    // Verify remaining
    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 5);
}

#[test]
fn pull_more_than_available() {
    let (world, _, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, 3))
        .unwrap();

    // Pull more than available
    let result = world
        .factory_buffer_pull(factory_ref, input_buf, 10)
        .unwrap()
        .unwrap();
    assert_eq!(result.item_type, ITEM_A);
    assert_eq!(result.item_count, 3, "should only get what's available");

    // Buffer should be empty
    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 0);
}

// =========================================================================
// Wake Tests
// =========================================================================

#[test]
fn push_wakes_factory_to_start_cycle() {
    let (mut world, segment_id, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;

    // Push enough items to satisfy the recipe (needs 2 of ITEM_A)
    world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, 2))
        .unwrap();

    // Run enough ticks for the factory to complete a cycle
    run_checked(&mut world, segment_id, CYCLE_TICKS + 2);

    // Output buffer should have produced items
    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(
        info.outputs[0].item_count, 1,
        "factory should have completed a cycle and produced 1 ITEM_B"
    );
}

#[test]
fn pull_from_output_wakes_factory_to_resume() {
    let (mut world, segment_id, factory_ref) = setup_processor();
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let input_buf = info.inputs[0].buffer_id;
    let output_buf = info.outputs[0].buffer_id;
    let output_capacity = info.outputs[0].capacity;

    // Fill input buffer with many items
    world
        .factory_buffer_push(
            factory_ref,
            input_buf,
            Stack::new(ITEM_A, output_capacity * 2),
        )
        .unwrap();

    // Run enough ticks to fill the output buffer completely
    run_checked(
        &mut world,
        segment_id,
        (CYCLE_TICKS + 1) * output_capacity as u64,
    );

    // Output should be full (or near full)
    let info = world.factory_buffer_info(factory_ref).unwrap();
    let output_count_before = info.outputs[0].item_count;
    assert!(output_count_before > 0, "output should have items");

    // Pull all items from output
    world
        .factory_buffer_pull(factory_ref, output_buf, output_count_before)
        .unwrap();

    // Replenish input so the factory can produce again
    world
        .factory_buffer_push(factory_ref, input_buf, Stack::new(ITEM_A, 2))
        .unwrap();

    // Run more ticks — factory should resume producing
    run_checked(&mut world, segment_id, CYCLE_TICKS + 2);

    let info = world.factory_buffer_info(factory_ref).unwrap();
    assert!(
        info.outputs[0].item_count > 0,
        "factory should have resumed production after output was cleared"
    );
}

// =========================================================================
// Validation Tests
// =========================================================================

#[test]
fn push_with_wrong_factory_ref_returns_none() {
    let (world, segment_id, _) = setup_processor();
    let bogus_factory = FactoryRef::new(segment_id, FactoryId::new(99, 0));

    let result = world.factory_buffer_push(
        bogus_factory,
        ConnectionBufferId::new(0, 0),
        Stack::new(ITEM_A, 1),
    );
    assert!(result.is_none());
}

#[test]
fn pull_with_wrong_factory_ref_returns_none() {
    let (world, segment_id, _) = setup_processor();
    let bogus_factory = FactoryRef::new(segment_id, FactoryId::new(99, 0));

    let result = world.factory_buffer_pull(bogus_factory, ConnectionBufferId::new(0, 0), 1);
    assert!(result.is_none());
}

#[test]
fn push_buffer_not_owned_by_factory_returns_none() {
    let mut world = World::new();
    // Two separate factories
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            CYCLE_TICKS,
        ))
        .factory(FactoryBuilder::processor(
            vec![(ITEM_A, 1)],
            vec![(ITEM_B, 1)],
            CYCLE_TICKS,
        ))
        .build();
    let segment_id = world.add_segment(segment).unwrap();

    let factory_0 = FactoryRef::new(segment_id, FactoryId::new(0, 0));
    let factory_1 = FactoryRef::new(segment_id, FactoryId::new(1, 0));

    // Get factory 1's buffer ID
    let info_1 = world.factory_buffer_info(factory_1).unwrap();
    let buf_1_input = info_1.inputs[0].buffer_id;

    // Try to push using factory 0's ref but factory 1's buffer — should fail
    let result = world.factory_buffer_push(factory_0, buf_1_input, Stack::new(ITEM_A, 1));
    assert!(
        result.is_none(),
        "should reject buffer not owned by factory"
    );
}
