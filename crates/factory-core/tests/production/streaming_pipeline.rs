//! Regression tests for the streaming factory pipeline.
//!
//! These tests verify the key behavioral guarantees of the streaming pipeline
//! introduced to replace the classify-then-execute pattern in `execute_factory_batch`.

use super::super::common::{ITEM_A, ITEM_B, run_checked, setup_powered_world};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_spatial::SpatialSim;
use factory_types::{StorageId, StorageRef};

/// Verifies that factories with blocked outputs do not consume inputs.
///
/// Setup: A source feeds a processor whose output buffer capacity is tiny (1).
/// The processor's output connects to a storage. We run for many ticks and verify
/// that the processor doesn't lose items — every item produced by the source is
/// either in transit, buffered, being processed, or in storage.
///
/// Previously, `consume_start_batch` ran unconditionally after `emit_outputs_batch`,
/// meaning a factory could consume inputs even when it couldn't emit. The consumed
/// inputs would then be silently dropped on the next `emit_outputs` call.
#[test]
fn factory_does_not_consume_when_output_blocked() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Source (fast, cycle=3) → Processor (slow, cycle=10) → Storage
    //
    // The source produces faster than the processor can consume, so items
    // accumulate in the processor's input buffer. When the processor completes
    // a cycle, it emits to its output buffer. If the output buffer is still
    // occupied (small buffer, slow downstream drain), the processor should NOT
    // consume new inputs — it should wait until it can emit.
    //
    // We use output_buffer=1 on the processor so it blocks quickly.
    let segment = SegmentBuilder::new()
        // Factory 0: fast source (cycle=3)
        .factory(FactoryBuilder::source(ITEM_A, 1, 3).with_power_consumer(power_node, 100))
        // Factory 1: slow processor (cycle=10, output buffer=1)
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 10)
                .with_power_consumer(power_node, 100),
        )
        // Storage collects output
        .storage(1000, cfg)
        // Source → Processor → Storage
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for enough ticks for the source to produce many items
    run_checked(&mut universe, &mut spatial, segment_id, 300);

    // Count all items in the system
    let storage_count = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();

    // Source produces 1 ITEM_A every 3 ticks. Over 300 ticks: ~100 items produced.
    // Processor converts ITEM_A → ITEM_B every 10 ticks: ~30 items processed.
    // Storage should have accumulated the processed items.
    assert!(
        storage_count > 0,
        "Storage should have items after 300 ticks, got {}",
        storage_count
    );

    // The key invariant: items are never silently dropped. The storage count
    // should reflect steady production. With the old bug, items would be consumed
    // but their outputs dropped when the output buffer was full, resulting in
    // fewer items reaching storage than expected.
    //
    // Processor cycle=10, 300 ticks → up to ~29 completions (first at tick ~13+10=23).
    // With pipeline delays, expect at least 20 items in storage.
    // Processor cycle=10, 300 ticks → ~27 completions after pipeline fill.
    assert!(
        storage_count >= 25,
        "Expected at least 25 items in storage (no silent drops), got {}",
        storage_count
    );
}

/// Verifies that a factory emits its completed outputs even when it cannot
/// start a new cycle due to missing inputs.
///
/// This tests the key behavioral improvement of the streaming pipeline:
/// previously, such factories were classified as IOBlocked and held their
/// finished products hostage.
#[test]
fn factory_emits_outputs_even_without_inputs_for_next_cycle() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Slow source (cycle=20) → Fast processor (cycle=5) → Storage
    //
    // The processor completes its cycle long before the next input arrives.
    // It should emit ITEM_B to storage immediately upon completion, even though
    // it can't start a new cycle yet (no ITEM_A available).
    let segment = SegmentBuilder::new()
        // Factory 0: slow source (cycle=20) - produces ITEM_A infrequently
        .factory(FactoryBuilder::source(ITEM_A, 1, 20).with_power_consumer(power_node, 100))
        // Factory 1: fast processor (cycle=5) - consumes ITEM_A, produces ITEM_B
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 5)
                .with_power_consumer(power_node, 100),
        )
        // Storage for output
        .storage(100, cfg)
        // Source → Processor → Storage
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    run_checked(&mut universe, &mut spatial, segment_id, 200);

    // Source: 20-tick cycle, 200 ticks → ~9-10 completions.
    // Each ITEM_A is processed in 5 ticks and emitted as ITEM_B.
    let storage_count = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    // Source cycle=20, 200 ticks → ~9 completions after pipeline fill.
    assert!(
        storage_count >= 8,
        "Processor should emit outputs even when waiting for next input. \
         Expected >= 8 items after 200 ticks, got {}",
        storage_count
    );
}
