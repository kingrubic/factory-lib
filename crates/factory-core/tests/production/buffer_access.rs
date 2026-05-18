//! Integration tests for external factory buffer push/pull API.
//!
//! Tests the queued `factory_buffer_push` / `factory_buffer_pull` ops
//! that allow players to manually feed items into factory input buffers
//! and take completed items from output buffers. Routed through
//! `SegmentMutationBatch` + `commit_segment_batch` per the queued
//! mutation pipeline (see `docs/claude/overlay.md`).

use super::super::common::run_checked;
use factory_core::logistics::{SlotLimitConfig, Stack};
use factory_core::production::FactoryBufferPort;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{OpResult, SegmentMutationBatch};
use factory_spatial::SpatialSim;
use factory_types::{FactoryId, FactoryRef, ItemType};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const CYCLE_TICKS: u16 = 5;

/// Test helper: queue + commit a single `factory_buffer_push`. Returns
/// `Some(leftover)` from `OpResult::FactoryBufferPush`, or `None` if
/// the op was silently skipped (invalid factory id / out-of-range port
/// / stack-typed buffer). Mirrors the dropped immediate
/// `Universe::factory_buffer_push`'s `Result<u16, SegmentEntityError>`
/// return — tests that previously asserted `.is_err()` now assert
/// `.is_none()`.
fn factory_buffer_push_via_queue(
    universe: &mut Universe,
    factory: FactoryRef,
    port: FactoryBufferPort,
    stack: Stack,
) -> Option<u16> {
    let mut batch = SegmentMutationBatch::new();
    batch.factory_buffer_push(factory.local, port, stack);
    let commit = universe
        .commit_segment_batch(factory.segment, batch)
        .expect("segment exists")
        .expect("factory_buffer_push should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::FactoryBufferPush(leftover)) => Some(leftover),
        None => None,
        other => panic!("expected OpResult::FactoryBufferPush, got {other:?}"),
    }
}

/// Test helper: queue + commit a single `factory_buffer_pull`. Returns
/// `Some(Option<Stack>)` per `OpResult::FactoryBufferPull`, or `None`
/// if the op was silently skipped.
fn factory_buffer_pull_via_queue(
    universe: &mut Universe,
    factory: FactoryRef,
    port: FactoryBufferPort,
    count: u16,
) -> Option<Option<Stack>> {
    let mut batch = SegmentMutationBatch::new();
    batch.factory_buffer_pull(factory.local, port, count);
    let commit = universe
        .commit_segment_batch(factory.segment, batch)
        .expect("segment exists")
        .expect("factory_buffer_pull should not fail at commit level");
    match commit.op_results.into_iter().next().flatten() {
        Some(OpResult::FactoryBufferPull(stack)) => Some(stack),
        None => None,
        other => panic!("expected OpResult::FactoryBufferPull, got {other:?}"),
    }
}

/// Helper: creates a universe with a processor factory (ITEM_A → ITEM_B)
/// and returns (universe, segment_id, factory_ref).
/// Uses a buffer capacity of 100 (via SlotLimitConfig).
fn setup_processor() -> (Universe, SpatialSim, factory_types::SegmentId, FactoryRef) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(100));
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 2)], vec![(ITEM_B, 1)], CYCLE_TICKS)
                .with_slot_limit_config(cfg),
        )
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0));
    (universe, spatial, segment_id, factory_ref)
}

// =========================================================================
// Push Tests
// =========================================================================

#[test]
fn push_to_input_buffer_accepted() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 2),
    )
    .unwrap();
    assert_eq!(leftover, 0, "all items should be accepted");

    // Verify buffer contents
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 2);
    assert_eq!(info.inputs[0].current_item_type, Some(ITEM_A));
}

#[test]
fn push_wrong_type_rejected_by_filter() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    // Push ITEM_B into a buffer filtered for ITEM_A
    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_B, 5),
    )
    .unwrap();
    assert_eq!(leftover, 5, "all items should be rejected by filter");

    // Buffer should remain empty
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 0);
}

#[test]
fn push_respects_capacity() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    let capacity = info.inputs[0].capacity;

    // Push more than capacity
    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, capacity + 5),
    )
    .unwrap();
    assert_eq!(leftover, 5, "5 items should overflow");

    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, capacity);
}

#[test]
fn push_to_output_buffer_accepted() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Output(0),
        Stack::new(ITEM_B, 3),
    )
    .unwrap();
    assert_eq!(leftover, 0);

    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.outputs[0].item_count, 3);
}

// =========================================================================
// Pull Tests
// =========================================================================

#[test]
fn pull_from_empty_buffer_returns_none() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    let result =
        factory_buffer_pull_via_queue(&mut universe, factory_ref, FactoryBufferPort::Input(0), 5)
            .unwrap();
    assert_eq!(result, None, "pulling from empty buffer should return None");
}

#[test]
fn pull_from_buffer_with_items() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    // Push items first
    factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 8),
    )
    .unwrap();

    // Pull some
    let result =
        factory_buffer_pull_via_queue(&mut universe, factory_ref, FactoryBufferPort::Input(0), 3)
            .unwrap()
            .unwrap();
    assert_eq!(result.item_type, ITEM_A);
    assert_eq!(result.item_count, 3);

    // Verify remaining
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 5);
}

#[test]
fn pull_more_than_available() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 3),
    )
    .unwrap();

    // Pull more than available
    let result =
        factory_buffer_pull_via_queue(&mut universe, factory_ref, FactoryBufferPort::Input(0), 10)
            .unwrap()
            .unwrap();
    assert_eq!(result.item_type, ITEM_A);
    assert_eq!(result.item_count, 3, "should only get what's available");

    // Buffer should be empty
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(info.inputs[0].item_count, 0);
}

// =========================================================================
// Wake Tests
// =========================================================================

#[test]
fn push_wakes_factory_to_start_cycle() {
    let (mut universe, mut spatial, segment_id, factory_ref) = setup_processor();

    // Push enough items to satisfy the recipe (needs 2 of ITEM_A)
    factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 2),
    )
    .unwrap();

    // Run enough ticks for the factory to complete a cycle
    run_checked(
        &mut universe,
        &mut spatial,
        segment_id,
        u32::from(CYCLE_TICKS) + 2,
    );

    // Output buffer should have produced items
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert_eq!(
        info.outputs[0].item_count, 1,
        "factory should have completed a cycle and produced 1 ITEM_B"
    );
}

#[test]
fn pull_from_output_wakes_factory_to_resume() {
    let (mut universe, mut spatial, segment_id, factory_ref) = setup_processor();
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    let output_capacity = info.outputs[0].capacity;

    // Fill input buffer with many items
    factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, output_capacity * 2),
    )
    .unwrap();

    // Run enough ticks to fill the output buffer completely
    run_checked(
        &mut universe,
        &mut spatial,
        segment_id,
        (u32::from(CYCLE_TICKS) + 1) * output_capacity as u32,
    );

    // Output should be full (or near full)
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    let output_count_before = info.outputs[0].item_count;
    assert!(output_count_before > 0, "output should have items");

    // Pull all items from output
    factory_buffer_pull_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Output(0),
        output_count_before,
    )
    .unwrap();

    // Replenish input so the factory can produce again
    factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 2),
    )
    .unwrap();

    // Run more ticks — factory should resume producing
    run_checked(
        &mut universe,
        &mut spatial,
        segment_id,
        u32::from(CYCLE_TICKS) + 2,
    );

    let info = universe.factory_buffer_info(factory_ref).unwrap();
    assert!(
        info.outputs[0].item_count > 0,
        "factory should have resumed production after output was cleared"
    );
}

// =========================================================================
// Validation Tests
// =========================================================================

#[test]
fn push_with_wrong_factory_id_silently_skipped() {
    // The dropped immediate `Universe::factory_buffer_push` returned
    // `Err(EntityNotFound)` for an unknown factory id. The queued path
    // silently skips ops on missing factories — `op_results[i]` stays
    // `None`. Same intent ("wrong id never lands"), different surface.
    let (mut universe, _spatial, segment_id, _) = setup_processor();
    let bogus_factory = FactoryRef::new(segment_id, FactoryId::new(99));

    let result = factory_buffer_push_via_queue(
        &mut universe,
        bogus_factory,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 1),
    );
    assert!(result.is_none(), "bogus factory id should silently skip");
}

#[test]
fn pull_with_wrong_factory_id_silently_skipped() {
    let (mut universe, _spatial, segment_id, _) = setup_processor();
    let bogus_factory = FactoryRef::new(segment_id, FactoryId::new(99));

    let result =
        factory_buffer_pull_via_queue(&mut universe, bogus_factory, FactoryBufferPort::Input(0), 1);
    assert!(result.is_none(), "bogus factory id should silently skip");
}

#[test]
fn push_out_of_range_port_silently_skipped() {
    let (mut universe, _spatial, _, factory_ref) = setup_processor();

    // Factory has 1 input buffer (index 0), so index 5 is out of range.
    // The queued path silently skips when `resolve_buffer_port` returns
    // `None` — symmetric with the bogus-factory case above.
    let result = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(5),
        Stack::new(ITEM_A, 1),
    );
    assert!(
        result.is_none(),
        "out-of-range port should silently skip (op_results[i] = None)"
    );
}

// =========================================================================
// Item Return on Factory Destruction
// =========================================================================

#[test]
fn remove_handfed_factory_returns_unconsumed_items() {
    let (mut universe, _spatial, segment_id, factory_ref) = setup_processor();

    // Hand-feed 6 items into the input buffer (recipe needs 2 per cycle)
    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 6),
    )
    .unwrap();
    assert_eq!(leftover, 0);

    // Don't run any ticks — factory hasn't started a cycle, all items are unconsumed
    let mut batch = SegmentMutationBatch::new();
    batch.remove_factory(FactoryId::new(0));
    let result = universe
        .commit_segment_batch(segment_id, batch)
        .unwrap()
        .unwrap();

    // All 6 hand-fed items should appear in the loss report
    assert!(result.item_loss.has_losses());
    assert_eq!(result.item_loss.factory_buffers.len(), 1);
    let (lost_id, lost_stacks) = &result.item_loss.factory_buffers[0];
    assert_eq!(*lost_id, FactoryId::new(0));
    let total: u16 = lost_stacks.iter().map(|s| s.item_count).sum();
    assert_eq!(total, 6, "all hand-fed items should be returned");
}

#[test]
fn remove_handfed_factory_mid_production_returns_remaining_items() {
    let (mut universe, mut spatial, segment_id, factory_ref) = setup_processor();

    // Hand-feed 10 items (recipe consumes 2 per 5-tick cycle)
    let leftover = factory_buffer_push_via_queue(
        &mut universe,
        factory_ref,
        FactoryBufferPort::Input(0),
        Stack::new(ITEM_A, 10),
    )
    .unwrap();
    assert_eq!(leftover, 0);

    // Run enough ticks for at least one cycle to complete
    run_checked(
        &mut universe,
        &mut spatial,
        segment_id,
        u32::from(CYCLE_TICKS) + 2,
    );

    // Snapshot the buffer state — some items were consumed, some produced
    let info = universe.factory_buffer_info(factory_ref).unwrap();
    let input_remaining = info.inputs[0].item_count;
    let output_produced = info.outputs[0].item_count;
    assert!(
        input_remaining < 10,
        "factory should have consumed some input items"
    );

    // Destroy the factory
    let mut batch = SegmentMutationBatch::new();
    batch.remove_factory(FactoryId::new(0));
    let result = universe
        .commit_segment_batch(segment_id, batch)
        .unwrap()
        .unwrap();

    // Loss report should match exactly what was in the buffers at removal time
    assert!(result.item_loss.has_losses());
    let (_, lost_stacks) = &result.item_loss.factory_buffers[0];
    let total_lost: u16 = lost_stacks.iter().map(|s| s.item_count).sum();
    assert_eq!(
        total_lost,
        input_remaining + output_produced,
        "loss report should contain all remaining buffer items (input + output)"
    );
}
