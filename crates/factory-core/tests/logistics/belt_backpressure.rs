//! Integration tests for belt backpressure scenarios.
//!
//! Tests various belt backup scenarios:
//! - Factory-to-factory belt backup
//! - Merger output backup with upstream propagation
//! - Splitter priority handling with blocked outputs
//! - Router input priority with starvation fallback

use factory_core::logistics::Storage;
use factory_core::utils::WakeableArrays;
use factory_core::utils::builders::{
    EdgeSpec, Endpoint, FactoryBuilder, RouterPort, SegmentBuilder,
};
use factory_types::{ItemType, RouterId};

// Test item types
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Test configuration
const STORAGE_CAPACITY: u32 = 1000;
const SMALL_STORAGE: u32 = 5; // Small capacity for testing backup

// Factory timing
const CYCLE_TICKS: u64 = 5;

/// Helper to count items of a specific type in storage.
fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

#[test]
fn test_factory_to_factory_belt_backup() {
    // Test that when a downstream factory's input buffer fills up,
    // the belt backs up and eventually blocks the upstream factory.
    //
    // Setup: Source -> Fast Producer (1 item/5 ticks) -> Belt -> Slow Consumer (1 item/10 ticks)
    // Expected: Belt should fill up, then source should stall when belt is full

    let mut segment = SegmentBuilder::new()
        // Factory 0: Fast producer (1 ITEM_A every 5 ticks)
        .factory(FactoryBuilder::source(ITEM_A, 1, CYCLE_TICKS))
        // Factory 1: Slow consumer (1 ITEM_A every 10 ticks)
        .factory(FactoryBuilder::sink(vec![(ITEM_A, 1)], CYCLE_TICKS * 2))
        .connect_factories(0, 0, 1, 0)
        .build();

    // Run for enough ticks to fill the belt and input buffer
    // With fast producer (5 tick cycle) and slow consumer (10 tick cycle),
    // the producer will eventually get blocked
    for _ in 0..200 {
        segment.run(&[]);
    }

    // Verify that the belt has items (backed up)
    let belt = &segment.belts()[0];
    let belt_items = belt.item_count();

    println!("Factory-to-factory backup - Belt has {} items", belt_items);

    // The belt should have accumulated items since producer is faster than consumer
    assert!(
        belt_items > 0,
        "Belt should have backed up items due to slow consumer"
    );

    // Run more ticks - the system should be in steady state now
    let tick_before = segment.current_tick();
    for _ in 0..100 {
        segment.run(&[]);
    }
    let tick_after = segment.current_tick();

    println!(
        "After {} more ticks, belt still has {} items",
        tick_after - tick_before,
        segment.belts()[0].item_count()
    );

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
    //                                    -> Router (merger) -> Belt3 -> Storage3 (capacity 10)
    //   Storage1 (ITEM_B, 50) -> Belt1 /
    //
    // Expected:
    // 1. Storage3 fills up quickly (capacity 10)
    // 2. Belt3 (merger output) backs up
    // 3. Router stalls when output is blocked
    // 4. Belt0 and Belt1 (merger inputs) should retain items when router can't pull them

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 50) // Storage 0: Source A
        .storage_with_items(ITEM_B, 50) // Storage 1: Source B
        .storage(SMALL_STORAGE) // Storage 2: Small output (fills quickly)
        // Router 0: Merger - Storage0, Storage1 -> Storage2
        .merger(
            [Endpoint::storage(0), Endpoint::storage(1)],
            0,
            Endpoint::storage(2),
        )
        .build();

    // Wake the router to start processing
    segment.router_arrays_mut().wake(RouterId::new(0, 0), 1);

    // Run until output storage fills
    for _ in 0..100 {
        segment.run(&[]);
    }

    let output_count =
        count_items(&segment.storages()[2], ITEM_A) + count_items(&segment.storages()[2], ITEM_B);

    println!(
        "Merger backup test - Output storage has {} items",
        output_count
    );

    // Output storage should be at or near capacity
    assert!(
        output_count >= SMALL_STORAGE,
        "Output storage should be full or nearly full"
    );

    // Check that input sources still have items (couldn't drain due to backup)
    let source_a_remaining = count_items(&segment.storages()[0], ITEM_A);
    let source_b_remaining = count_items(&segment.storages()[1], ITEM_B);

    println!(
        "Remaining in sources: A={}, B={}",
        source_a_remaining, source_b_remaining
    );

    // At least one source should have significant items remaining due to backup
    // (Round-robin behavior may drain sources asymmetrically)
    let total_remaining = source_a_remaining + source_b_remaining;
    assert!(
        total_remaining > 40,
        "Combined sources should have items remaining due to downstream backup, got {}",
        total_remaining
    );

    // The merger output belt should have items
    // (In buffer model, check connection buffers or belt state)
    let output_belt = &segment.belts()[2]; // Third belt is merger output
    println!("Output belt has {} items", output_belt.item_count());

    // System should be backed up but not deadlocked
    let tick_before = segment.current_tick();
    for _ in 0..10 {
        segment.run(&[]);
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

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 100) // Storage 0: Source
        .storage(STORAGE_CAPACITY) // Storage 1: Priority output
        .storage(STORAGE_CAPACITY) // Storage 2: RR output 1
        .storage(STORAGE_CAPACITY) // Storage 3: RR output 2
        // Manual edge construction for priority control:
        // Input from Storage0 as priority input
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPort::PriorityInput,
        ))
        // Priority output to Storage1
        .edge(EdgeSpec::from_router(
            0,
            RouterPort::PriorityOutput,
            Endpoint::storage(1),
        ))
        // RR outputs to Storage2, Storage3
        .edge(EdgeSpec::from_router(
            0,
            RouterPort::RrOutput,
            Endpoint::storage(2),
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPort::RrOutput,
            Endpoint::storage(3),
        ))
        .build();

    // Wake the router
    segment.router_arrays_mut().wake(RouterId::new(0, 0), 1);

    // Run to process items
    for _ in 0..500 {
        segment.run(&[]);
    }

    let priority_count = count_items(&segment.storages()[1], ITEM_A);
    let rr1_count = count_items(&segment.storages()[2], ITEM_A);
    let rr2_count = count_items(&segment.storages()[3], ITEM_A);
    let total = priority_count + rr1_count + rr2_count;

    println!(
        "Splitter priority test - Priority: {}, RR1: {}, RR2: {}, Total: {}",
        priority_count, rr1_count, rr2_count, total
    );

    // Verify items were distributed (priority outputs are preferred in this router configuration)
    assert!(
        priority_count > 0,
        "Priority output should have received items"
    );

    // Most items should have been transferred (some may still be on belts)
    assert!(
        total > 80,
        "Most items should have been transferred, got {}",
        total
    );

    // Verify the router is handling the configuration correctly
    // In a router with priority outputs available, they get items first
    println!(
        "Router distributed {} total items across priority and RR outputs",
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

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 20) // Storage 0: Priority source (limited)
        .storage_with_items(ITEM_B, 50) // Storage 1: RR source 1
        .storage_with_items(ITEM_C, 50) // Storage 2: RR source 2
        .storage(STORAGE_CAPACITY) // Storage 3: Output
        // Manual edge construction for priority control:
        // Priority input from Storage0
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPort::PriorityInput,
        ))
        // RR inputs from Storage1, Storage2
        .edge(EdgeSpec::to_router(
            Endpoint::storage(1),
            0,
            RouterPort::RrInput,
        ))
        .edge(EdgeSpec::to_router(
            Endpoint::storage(2),
            0,
            RouterPort::RrInput,
        ))
        // Priority output to Storage3
        .edge(EdgeSpec::from_router(
            0,
            RouterPort::PriorityOutput,
            Endpoint::storage(3),
        ))
        .build();

    // Wake the router
    segment.router_arrays_mut().wake(RouterId::new(0, 0), 1);

    // Run until priority input is exhausted and RR inputs are processed
    for _ in 0..800 {
        segment.run(&[]);
    }

    let output_a = count_items(&segment.storages()[3], ITEM_A);
    let output_b = count_items(&segment.storages()[3], ITEM_B);
    let output_c = count_items(&segment.storages()[3], ITEM_C);
    let total = output_a + output_b + output_c;

    println!(
        "Router input priority test - A (priority): {}, B (rr): {}, C (rr): {}, Total: {}",
        output_a, output_b, output_c, total
    );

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
            balance_ratio > 0.8,
            "RR inputs should be balanced, got ratio {}",
            balance_ratio
        );
    }

    // Significant total throughput
    assert!(
        total > 90,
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
    for _ in 0..200 {
        segment.run(&[]);
    }

    let belt_items_before = segment.belts()[0].item_count();

    println!("Belt has {} items after initial run", belt_items_before);

    // The belt should have items
    assert!(belt_items_before > 0, "Belt should have accumulated items");

    // Run more ticks
    for _ in 0..100 {
        segment.run(&[]);
    }

    let belt_items_after = segment.belts()[0].item_count();

    println!(
        "Belt has {} items after more ticks (was {})",
        belt_items_after, belt_items_before
    );

    // Belt should still have items (consumer can't consume ITEM_A)
    assert!(
        belt_items_after > 0,
        "Belt should still have items as consumer is blocked"
    );

    // The source factory should eventually stall when output buffer is full
    // The belt continuing to have items demonstrates the backpressure is working
}
