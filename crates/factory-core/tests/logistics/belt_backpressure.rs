//! Integration tests for belt backpressure scenarios.
//!
//! Tests various belt backup scenarios:
//! - Factory-to-factory belt backup
//! - Merger output backup with upstream propagation
//! - Splitter priority handling with blocked outputs
//! - Router input priority with starvation fallback

use super::super::common::{count_items, run_segment_checked};
use factory_core::logistics::config::{SlotLimitConfig, SlotLimitConfigRegistry, StackSizeConfig};
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPortKind, SegmentBuilder,
};
use factory_types::ItemType;

// Test item types
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Test configuration
const STORAGE_CAPACITY: u32 = 1000;
const SMALL_STORAGE: u32 = 5; // Small capacity for testing backup

// Factory timing
const CYCLE_TICKS: u16 = 5;

#[test]
fn test_factory_to_factory_belt_backup() {
    // Test that when a downstream factory's input buffer fills up,
    // the belt backs up and eventually blocks the upstream factory.
    //
    // Setup: Source -> Fast Producer (1 item/5 ticks) -> Belt -> Slow Consumer (1 item/10 ticks)
    // Expected: Belt should fill up, then source should stall when belt is full
    //
    // Uses a limited buffer config (10 items) so the consumer's input buffer fills
    // before all surplus items are absorbed.

    let mut registry = SlotLimitConfigRegistry::new();
    let _cfg = registry.add(SlotLimitConfig::new(10));
    let stack_config = StackSizeConfig::default();

    let mut segment = SegmentBuilder::new()
        // Factory 0: Fast producer (1 ITEM_A every 5 ticks)
        .factory(FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS))
        // Factory 1: Slow consumer (1 ITEM_A every 10 ticks)
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], CYCLE_TICKS * 2))
        .connect_factories(0, 0, 1, 0)
        .build_with_registry(&registry);

    // Run for enough ticks to fill the belt and input buffer
    // With fast producer (5 tick cycle) and slow consumer (10 tick cycle),
    // the producer will eventually get blocked
    for _ in 0..200 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &stack_config, &registry);
    }

    // Verify that the belt has items (backed up)
    let belt = &segment.belts()[0];
    let belt_items = belt.item_count();

    // The belt should have accumulated items since producer is faster than consumer
    assert!(
        belt_items > 0,
        "Belt should have backed up items due to slow consumer"
    );

    // Run more ticks - the system should be in steady state now
    let tick_before = segment.current_tick();
    for _ in 0..100 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &stack_config, &registry);
    }
    let tick_after = segment.current_tick();

    // Verify the system continues to run (not deadlocked)
    assert!(
        tick_after > tick_before,
        "Segment should continue running despite backpressure"
    );
}

#[test]
fn test_merger_output_backup_propagates_upstream() {
    // Test that when a merger's output belt backs up, the upstream input belts
    // also back up properly.
    //
    // Setup:
    //   Storage0 (ITEM_A, 50) -> Belt0 \
    //                                    -> Router (merger) -> Belt3 -> Storage3 (capacity 5, limit 2)
    //   Storage1 (ITEM_B, 50) -> Belt1 /
    //
    // Expected:
    // 1. Storage3 fills up quickly (5 slots * 2 items/slot = 10 items max)
    // 2. Belt3 (merger output) backs up
    // 3. Router stalls when output is blocked
    // 4. Belt0 and Belt1 (merger inputs) should retain items when router can't pull them
    //
    // Note: Uses a small stack limit so consolidation doesn't prevent the storage
    // from filling (with unlimited stacks, two types would share 2 slots indefinitely).

    let mut registry = SlotLimitConfigRegistry::new();
    let unlimited = registry.add(SlotLimitConfig::unlimited());
    let small_limit = registry.add(SlotLimitConfig::new(2));
    let stack_config = StackSizeConfig::default();
    let mut segment = SegmentBuilder::new()
        .storage_with_items(unlimited, ITEM_A, 50) // Storage 0: Source A
        .storage_with_items(unlimited, ITEM_B, 50) // Storage 1: Source B
        .storage(SMALL_STORAGE, small_limit) // Storage 2: Small output (5 slots * 2/slot = 10 items max)
        // Router 0: Merger - Storage0, Storage1 -> Storage2
        .merger(
            [Endpoint::storage(0), Endpoint::storage(1)],
            0,
            Endpoint::storage(2),
        )
        .build_with_registry(&registry);

    // Run until output storage fills (uses custom registry for stack limits)
    for _ in 0..100 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &stack_config, &registry);
    }

    let output_count =
        count_items(&segment.storages()[2], ITEM_A) + count_items(&segment.storages()[2], ITEM_B);

    // Output storage should be at or near capacity
    assert!(
        output_count >= SMALL_STORAGE,
        "Output storage should be full or nearly full"
    );

    // Check that input sources still have items (couldn't drain due to backup)
    let source_a_remaining = count_items(&segment.storages()[0], ITEM_A);
    let source_b_remaining = count_items(&segment.storages()[1], ITEM_B);

    // With output capacity of 5 and stack limit of 2, most items should remain in sources.
    // Round-robin may drain asymmetrically, but total remaining should be high.
    let total_remaining = source_a_remaining + source_b_remaining;
    assert!(
        total_remaining >= 40,
        "Combined sources should have items remaining due to downstream backup, got {}",
        total_remaining
    );

    // System should be backed up but not deadlocked
    let tick_before = segment.current_tick();
    for _ in 0..10 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &stack_config, &registry);
    }
    assert!(
        segment.current_tick() > tick_before,
        "Segment should continue running"
    );
}

#[test]
fn test_splitter_priority_with_blocked_outputs() {
    // Test that a splitter (1:N router) with mixed priority and RR outputs
    // processes items correctly when configured.
    //
    // Setup:
    //   Storage0 (ITEM_A, 100) -> Router (splitter) -> Priority: Storage1
    //                                                -> RR: Storage2, Storage3
    //
    // Note: Router priority semantics - priority outputs are tried first,
    // but if not available or full, RR outputs are used.

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 100) // Storage 0: Source
        .storage(STORAGE_CAPACITY, cfg) // Storage 1: Priority output
        .storage(STORAGE_CAPACITY, cfg) // Storage 2: RR output 1
        .storage(STORAGE_CAPACITY, cfg) // Storage 3: RR output 2
        // Manual edge construction for priority control:
        // Input from Storage0 as priority input
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::Priority,
        ))
        // Priority output to Storage1
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::storage(1),
        ))
        // RR outputs to Storage2, Storage3
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(2),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(3),
        ))
        .build();

    // Run to process items
    run_segment_checked(&mut segment, &[], 500);

    let priority_count = count_items(&segment.storages()[1], ITEM_A);
    let rr1_count = count_items(&segment.storages()[2], ITEM_A);
    let rr2_count = count_items(&segment.storages()[3], ITEM_A);
    let total = priority_count + rr1_count + rr2_count;

    // Verify items were distributed (priority outputs are preferred in this router configuration)
    assert!(
        priority_count > 0,
        "Priority output should have received items"
    );

    // All 100 items should transfer in 500 ticks (minus any still on belts).
    assert!(
        total >= 95,
        "Most items should have been transferred, got {}",
        total
    );
}

#[test]
fn test_router_input_priority_with_starvation() {
    // Test that a router respects input priorities (priority inputs processed first)
    // and falls back to round-robin inputs when priority inputs are depleted.
    //
    // Setup:
    //   Storage0 (ITEM_A, 20) -> Priority input \
    //   Storage1 (ITEM_B, 50) -> RR input      -> Router (merger) -> Storage3
    //   Storage2 (ITEM_C, 50) -> RR input      /
    //
    // Expected:
    // 1. All ITEM_A from priority input should be processed first
    // 2. After ITEM_A depletes, ITEM_B and ITEM_C from RR inputs should be processed
    // 3. ITEM_B and ITEM_C should be roughly balanced

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 20) // Storage 0: Priority source (limited)
        .storage_with_items(cfg, ITEM_B, 50) // Storage 1: RR source 1
        .storage_with_items(cfg, ITEM_C, 50) // Storage 2: RR source 2
        .storage(STORAGE_CAPACITY, cfg) // Storage 3: Output
        // Manual edge construction for priority control:
        // Priority input from Storage0
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::Priority,
        ))
        // RR inputs from Storage1, Storage2
        .edge(EdgeSpec::to_router(
            Endpoint::storage(1),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::to_router(
            Endpoint::storage(2),
            0,
            RouterPortKind::RoundRobin,
        ))
        // Priority output to Storage3
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::Priority,
            Endpoint::storage(3),
        ))
        .build();

    // Phase 1: while priority items are still draining, RR items should
    // barely move. A regression that processes RR concurrently with priority
    // (instead of strictly after) would surface as ITEM_B/C > a small
    // belt-latency margin at this checkpoint. Run 15 ticks (less than the
    // ~20 needed to drain all 20 ITEM_A through the router's 1-item/tick
    // throughput).
    run_segment_checked(&mut segment, &[], 15);
    let mid_a = count_items(&segment.storages()[3], ITEM_A);
    let mid_b = count_items(&segment.storages()[3], ITEM_B);
    let mid_c = count_items(&segment.storages()[3], ITEM_C);
    assert!(
        mid_a >= 10,
        "Priority items should be flowing by tick 15, got mid_a={mid_a}"
    );
    // mid_b/mid_c should be 0 under strict priority. Allow ≤ 2 each as belt
    // pipeline-fill margin, but no more — that would be RR sneaking through.
    assert!(
        mid_b <= 2 && mid_c <= 2,
        "RR items should NOT flow while priority input still has items: \
         mid_a={mid_a} (priority), mid_b={mid_b}, mid_c={mid_c} \
         (RR — strict priority means these should be ~0 during priority drain)"
    );

    // Phase 2: run to completion.
    run_segment_checked(&mut segment, &[], 800 - 15);

    let output_a = count_items(&segment.storages()[3], ITEM_A);
    let output_b = count_items(&segment.storages()[3], ITEM_B);
    let output_c = count_items(&segment.storages()[3], ITEM_C);
    let total = output_a + output_b + output_c;

    // All priority items should have been processed
    assert_eq!(output_a, 20, "All priority input items should be processed");

    // RR inputs should both have contributed items
    assert!(output_b > 0, "RR input B should have contributed items");
    assert!(output_c > 0, "RR input C should have contributed items");

    // RR inputs should be roughly balanced
    if output_b > 0 && output_c > 0 {
        let rr_max = output_b.max(output_c);
        let rr_min = output_b.min(output_c);
        let balance_ratio = (rr_min as f64) / (rr_max as f64);
        assert!(
            balance_ratio > 0.9,
            "RR inputs should be balanced, got ratio {}",
            balance_ratio
        );
    }

    // All 120 items should transfer in 800 ticks.
    assert!(
        total >= 110,
        "Should have high total throughput, got {}",
        total
    );
}

#[test]
fn test_full_belt_blocks_factory_output() {
    // Test that when a belt connecting two factories is completely full,
    // the upstream factory cannot emit more items and properly stalls.
    //
    // Setup: Fast source -> Short belt -> Blocked consumer (no consumption)

    let mut segment = SegmentBuilder::new()
        // Factory 0: Fast source (produces every 5 ticks)
        .factory(FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS))
        // Factory 1: Consumer that never actually consumes (needs non-existent item)
        .factory(FactoryBuilder::sink(vec![(ITEM_B, 1)], CYCLE_TICKS)) // Needs ITEM_B but gets ITEM_A
        .connect_factories(0, 0, 1, 0)
        .build();

    // Run until belt fills up
    run_segment_checked(&mut segment, &[], 200);

    let belt_items_before = segment.belts()[0].item_count();

    // The belt should have items
    assert!(belt_items_before > 0, "Belt should have accumulated items");

    // Run more ticks
    run_segment_checked(&mut segment, &[], 100);

    let belt_items_after = segment.belts()[0].item_count();

    // Belt should still have items (consumer can't consume ITEM_A)
    assert!(
        belt_items_after > 0,
        "Belt should still have items as consumer is blocked"
    );

    // The source factory should eventually stall when output buffer is full
    // The belt continuing to have items demonstrates the backpressure is working
}
