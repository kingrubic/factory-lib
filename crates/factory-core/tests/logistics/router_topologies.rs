//! Integration tests for router configurations.
//!
//! Tests various router topologies:
//! - 1:N split (splitter)
//! - N:1 merge (merger)
//! - M:N round-robin (balancer)
//! - Manifold split (chained splitters)
//! - Manifold merge (chained mergers)
//!
//! # Router Edge Configuration
//!
//! Router-connected belts are configured using `EdgeSpec` via the `SegmentBuilder`:
//! - `splitter(source, router, dests)` - 1:N split pattern
//! - `merger(sources, router, dest)` - N:1 merge pattern
//! - `balancer(sources, router, dests)` - M:N round-robin pattern
//! - `edge(EdgeSpec::router_to_router(...))` - router-to-router chains (manifolds)
//!
//! The builder automatically:
//! - Creates belts for each router connection
//! - Registers buffer connections with the appropriate router input/output lists
//! - Records endpoint mappings for proper GraphEdge construction
//! - Handles router-to-router chains (manifolds) with full graph integration

use super::super::common::run_segment_checked;
use factory_core::logistics::{Belt, Stack, Storage};
use factory_core::utils::builders::{EdgeSpec, Endpoint, RouterPortKind, SegmentBuilder};
use factory_types::{ITEM_SIZE, ItemType, RouterId};

// Test item types
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Test configuration
const BELT_LENGTH: u32 = ITEM_SIZE * 10;
const BELT_SPEED: u32 = ITEM_SIZE;
const STORAGE_CAPACITY: u32 = 1000;

/// Helper to create a standard belt for testing.
fn standard_belt() -> Belt {
    Belt::new(BELT_LENGTH, BELT_SPEED)
}

/// Helper to count items of a specific type in storage.
fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

#[test]
fn test_1_to_n_split() {
    // Test a simple 1:2 splitter using SegmentBuilder
    // Storage0 (source) -> Belt0 -> Router splits -> Belt1, Belt2 -> Storage1, Storage2

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 40) // Storage 0: Source
        .storage(STORAGE_CAPACITY) // Storage 1: Output 1
        .storage(STORAGE_CAPACITY) // Storage 2: Output 2
        // Router 0: Storage0 -> Router (priority input) -> Storage1, Storage2 (RR outputs)
        .splitter(
            Endpoint::storage(0),
            0,
            [Endpoint::storage(1), Endpoint::storage(2)],
        )
        .build();

    // Verify buffer model is being used
    let rid = RouterId::new(0, 0);
    assert!(segment.router_arrays().uses_buffer_model(rid));
    assert_eq!(segment.graph_edges().len(), 3); // 3 GraphEdges for buffer-model connections

    // Run simulation
    run_segment_checked(&mut segment, &[], 1000);

    let s0 = count_items(&segment.storages()[1], ITEM_A);
    let s1 = count_items(&segment.storages()[2], ITEM_A);
    let total = s0 + s1;

    // Items should split evenly (20 each)
    assert_eq!(total, 40, "All 40 items should be transferred");
    assert_eq!(s0, 20, "Output 0 should have 20 items");
    assert_eq!(s1, 20, "Output 1 should have 20 items");
}

#[test]
fn test_n_to_1_merge() {
    // Test 3:1 merger using SegmentBuilder
    // Storage0,1,2 (sources) -> Belt0,1,2 -> Router merges -> Belt3 -> Storage3 (output)

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 12) // Storage 0
        .storage_with_items(ITEM_B, 12) // Storage 1
        .storage_with_items(ITEM_C, 12) // Storage 2
        .storage(STORAGE_CAPACITY) // Storage 3: Output
        // Router 0: Storage0,1,2 (RR inputs) -> Storage3 (priority output)
        .merger((0..3).map(Endpoint::storage), 0, Endpoint::storage(3))
        .build();

    run_segment_checked(&mut segment, &[], 1000);

    let a = count_items(&segment.storages()[3], ITEM_A);
    let b = count_items(&segment.storages()[3], ITEM_B);
    let c = count_items(&segment.storages()[3], ITEM_C);
    let total = a + b + c;

    println!("3:1 Merge - A: {}, B: {}, C: {}, Total: {}", a, b, c, total);

    assert_eq!(a, 12, "All A items merged");
    assert_eq!(b, 12, "All B items merged");
    assert_eq!(c, 12, "All C items merged");
    assert_eq!(total, 36, "All 36 items merged");
}

#[test]
fn test_m_to_n_round_robin() {
    // Test 2:3 balancer using SegmentBuilder
    // Storage0,1 (sources) -> Belt0,1 -> Router -> Belt2,3,4 -> Storage2,3,4 (outputs)

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 30) // Storage 0
        .storage_with_items(ITEM_B, 30) // Storage 1
        .storage(STORAGE_CAPACITY) // Storage 2: Output 0
        .storage(STORAGE_CAPACITY) // Storage 3: Output 1
        .storage(STORAGE_CAPACITY) // Storage 4: Output 2
        // Router 0: Storage0,1 (RR inputs) -> Storage2,3,4 (RR outputs)
        .balancer(
            (0..2).map(Endpoint::storage),
            0,
            (2..5).map(Endpoint::storage),
        )
        .build();

    run_segment_checked(&mut segment, &[], 1000);

    let o0 =
        count_items(&segment.storages()[2], ITEM_A) + count_items(&segment.storages()[2], ITEM_B);
    let o1 =
        count_items(&segment.storages()[3], ITEM_A) + count_items(&segment.storages()[3], ITEM_B);
    let o2 =
        count_items(&segment.storages()[4], ITEM_A) + count_items(&segment.storages()[4], ITEM_B);
    let total = o0 + o1 + o2;

    println!(
        "2:3 Balancer - Out0: {}, Out1: {}, Out2: {}, Total: {}",
        o0, o1, o2, total
    );

    assert_eq!(total, 60, "All 60 items transferred");
    assert!((18..=22).contains(&o0), "~20 items in output 0");
    assert!((18..=22).contains(&o1), "~20 items in output 1");
    assert!((18..=22).contains(&o2), "~20 items in output 2");
}

#[test]
fn test_manifold_split() {
    // Chained splitters using buffer-model routers:
    // Storage0 -> R0 -> (R1, S1)   via RR outputs
    //                    R1 -> (R2, S2)
    //                           R2 -> (R3, S3)
    //                                  R3 -> (S4, S5)
    //
    // Each router splits 50/50 via RR outputs to next router and storage
    // Expected distribution: S1=16, S2=8, S3=4, S4=2, S5=2 (total=32)

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 32) // S0: source
        .storage(STORAGE_CAPACITY) // S1
        .storage(STORAGE_CAPACITY) // S2
        .storage(STORAGE_CAPACITY) // S3
        .storage(STORAGE_CAPACITY) // S4
        .storage(STORAGE_CAPACITY) // S5
        // R0: S0 -> (R1, S1) - RR split
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::Priority,
        ))
        .edge(EdgeSpec::from_router(
            0,
            RouterPortKind::RoundRobin,
            Endpoint::storage(1),
        ))
        .edge(EdgeSpec::router_to_router(
            0,
            RouterPortKind::RoundRobin,
            1,
            RouterPortKind::Priority,
        ))
        // R1: R0 -> (R2, S2) - RR split
        .edge(EdgeSpec::from_router(
            1,
            RouterPortKind::RoundRobin,
            Endpoint::storage(2),
        ))
        .edge(EdgeSpec::router_to_router(
            1,
            RouterPortKind::RoundRobin,
            2,
            RouterPortKind::Priority,
        ))
        // R2: R1 -> (R3, S3) - RR split
        .edge(EdgeSpec::from_router(
            2,
            RouterPortKind::RoundRobin,
            Endpoint::storage(3),
        ))
        .edge(EdgeSpec::router_to_router(
            2,
            RouterPortKind::RoundRobin,
            3,
            RouterPortKind::Priority,
        ))
        // R3: R2 -> (S4, S5) - RR split
        .edge(EdgeSpec::from_router(
            3,
            RouterPortKind::RoundRobin,
            Endpoint::storage(4),
        ))
        .edge(EdgeSpec::from_router(
            3,
            RouterPortKind::RoundRobin,
            Endpoint::storage(5),
        ))
        .build();

    run_segment_checked(&mut segment, &[], 2000);

    let s1 = count_items(&segment.storages()[1], ITEM_A);
    let s2 = count_items(&segment.storages()[2], ITEM_A);
    let s3 = count_items(&segment.storages()[3], ITEM_A);
    let s4 = count_items(&segment.storages()[4], ITEM_A);
    let s5 = count_items(&segment.storages()[5], ITEM_A);
    let total = s1 + s2 + s3 + s4 + s5;

    println!(
        "Manifold Split - S1: {}, S2: {}, S3: {}, S4: {}, S5: {}, Total: {}",
        s1, s2, s3, s4, s5, total
    );

    assert_eq!(total, 32, "All 32 items distributed");
    assert_eq!(s1, 16, "S1 = 16");
    assert_eq!(s2, 8, "S2 = 8");
    assert_eq!(s3, 4, "S3 = 4");
    assert_eq!(s4, 2, "S4 = 2");
    assert_eq!(s5, 2, "S5 = 2");
}

#[test]
fn test_manifold_merge() {
    // Chained mergers using buffer-model routers:
    // S0 (ITEM_A, 10) -> R0 \
    // S1 (ITEM_A, 10) -> R0  -> R2 -> S4
    // S2 (ITEM_B, 10) -> R1 /
    // S3 (ITEM_B, 10) -> R1
    //
    // R0: merges S0, S1 -> forwards to R2
    // R1: merges S2, S3 -> forwards to R2
    // R2: merges R0, R1 -> outputs to S4

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 10) // S0
        .storage_with_items(ITEM_A, 10) // S1
        .storage_with_items(ITEM_B, 10) // S2
        .storage_with_items(ITEM_B, 10) // S3
        .storage(STORAGE_CAPACITY) // S4: output
        // R0: S0, S1 -> R2
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::to_router(
            Endpoint::storage(1),
            0,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::router_to_router(
            0,
            RouterPortKind::Priority,
            2,
            RouterPortKind::RoundRobin,
        ))
        // R1: S2, S3 -> R2
        .edge(EdgeSpec::to_router(
            Endpoint::storage(2),
            1,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::to_router(
            Endpoint::storage(3),
            1,
            RouterPortKind::RoundRobin,
        ))
        .edge(EdgeSpec::router_to_router(
            1,
            RouterPortKind::Priority,
            2,
            RouterPortKind::RoundRobin,
        ))
        // R2 -> S4
        .edge(EdgeSpec::from_router(
            2,
            RouterPortKind::Priority,
            Endpoint::storage(4),
        ))
        .build();

    run_segment_checked(&mut segment, &[], 2000);

    let a = count_items(&segment.storages()[4], ITEM_A);
    let b = count_items(&segment.storages()[4], ITEM_B);
    let total = a + b;

    println!("Manifold Merge - A: {}, B: {}, Total: {}", a, b, total);

    assert_eq!(a, 20, "All A items (20) merged");
    assert_eq!(b, 20, "All B items (20) merged");
    assert_eq!(total, 40, "All 40 items merged");
}

#[test]
fn test_router_rr_direct() {
    // Direct test of Router round-robin without segment complexity.
    //
    // Key insight: The router can only process items at the belt's front
    // (empty_space_front == 0). After removing an item, there's a gap
    // of ITEM_SIZE before the next item. The belt must advance to close
    // this gap before the router can process the next item.
    //
    // So we simulate the belt-router cycle: add items, advance to front,
    // then repeatedly run router + advance belt.
    use factory_core::logistics::Router;

    // Create belts: 1 input, 2 outputs
    let mut input_belt = standard_belt();
    let mut output_a = standard_belt();
    let mut output_b = standard_belt();

    // Add 10 items to input belt
    let mut added_count = 0;
    let mut tick = 1;
    for _ in 0..10 {
        if input_belt.add_item(Stack::new(ITEM_A, 1)) {
            added_count += 1;
        }
        input_belt.advance_internal(1, tick);
        tick += 1;
    }
    println!("Added {} items", added_count);

    // Advance to move first item to front
    for _ in 0..10 {
        input_belt.advance_internal(1, tick);
        tick += 1;
    }

    // Track RR index across multiple router runs
    let mut rr_idx = 0;

    // Process all items: each cycle does router.run() + belt advance
    for i in 0..10 {
        // Run router with current RR index
        let mut router = Router::new_with_indices(
            vec![&mut input_belt],
            vec![],
            vec![],
            vec![&mut output_a, &mut output_b],
            0, // input_rr_index (unused for priority inputs)
            rr_idx,
        );
        router.run();
        let (_, new_rr_idx) = router.rr_indices();
        rr_idx = new_rr_idx;

        println!(
            "After run {}: input={} items, A={}, B={}, rr={}",
            i,
            input_belt.item_count(),
            output_a.item_count(),
            output_b.item_count(),
            rr_idx
        );

        // Advance all belts: input to bring next item to front,
        // outputs to create space at back for more items
        input_belt.advance_internal(1, tick);
        output_a.advance_internal(1, tick);
        output_b.advance_internal(1, tick);
        tick += 1;
    }

    let a_count = output_a.item_count();
    let b_count = output_b.item_count();

    println!("Final distribution: A={}, B={}", a_count, b_count);

    // Items should be split evenly (5 each)
    assert_eq!(a_count, 5, "Output A should have 5 items");
    assert_eq!(b_count, 5, "Output B should have 5 items");
}

// =========================================================================
// Basic Router + Belt Tests
//
// Tests for Router struct behavior with direct Belt references.
// =========================================================================

use factory_core::logistics::Router;

fn stack(item_type: u16, item_count: u16) -> Stack {
    Stack::new(item_type, item_count)
}

#[test]
fn test_priority_input_to_priority_output() {
    let mut input = Belt::new(ITEM_SIZE, 1);
    let mut output = Belt::new(ITEM_SIZE * 2, 1);

    assert!(input.add_item(stack(10, 3)));

    let mut router = Router::new(vec![&mut input], vec![], vec![&mut output], vec![]);

    router.run();

    drop(router);

    assert!(input.is_empty());
    assert_eq!(output.item_count(), 1);
}

#[test]
fn test_priority_input_round_robins_outputs() {
    let mut input_a = Belt::new(ITEM_SIZE, 1);
    let mut input_b = Belt::new(ITEM_SIZE, 1);
    let mut output_a = Belt::new(ITEM_SIZE, 1);
    let mut output_b = Belt::new(ITEM_SIZE, 1);

    // Use two priority inputs, each with one item at the front
    assert!(input_a.add_item(stack(1, 1)));
    assert!(input_b.add_item(stack(1, 1)));

    {
        let mut router = Router::new(
            vec![&mut input_a, &mut input_b],
            vec![],
            vec![],
            vec![&mut output_a, &mut output_b],
        );

        router.run();
    }

    assert!(input_a.is_empty());
    assert!(input_b.is_empty());
    assert_eq!(output_a.item_count(), 1);
    assert_eq!(output_b.item_count(), 1);
}

#[test]
fn test_rr_inputs_fill_priority_outputs_first() {
    let mut input_a = Belt::new(ITEM_SIZE, 1);
    let mut input_b = Belt::new(ITEM_SIZE, 1);
    let mut priority_output_a = Belt::new(ITEM_SIZE, 1);
    let mut priority_output_b = Belt::new(ITEM_SIZE, 1);

    assert!(input_a.add_item(stack(5, 1)));
    assert!(input_b.add_item(stack(5, 1)));

    {
        let mut router = Router::new(
            vec![],
            vec![&mut input_a, &mut input_b],
            vec![&mut priority_output_a, &mut priority_output_b],
            vec![],
        );

        // Run multiple times - router now routes one item per run() for fair interleaving
        for _ in 0..4 {
            router.run();
        }
    }

    assert!(input_a.is_empty());
    assert!(input_b.is_empty());
    assert_eq!(priority_output_a.item_count(), 1);
    assert_eq!(priority_output_b.item_count(), 1);
}

#[test]
fn test_rr_inputs_round_robin_to_rr_outputs() {
    let mut input_a = Belt::new(ITEM_SIZE, 1);
    let mut input_b = Belt::new(ITEM_SIZE, 1);
    let mut rr_output_a = Belt::new(ITEM_SIZE, 1);
    let mut rr_output_b = Belt::new(ITEM_SIZE, 1);

    assert!(input_a.add_item(stack(7, 2)));
    assert!(input_b.add_item(stack(7, 2)));

    {
        let mut router = Router::new(
            vec![],
            vec![&mut input_a, &mut input_b],
            vec![],
            vec![&mut rr_output_a, &mut rr_output_b],
        );

        // Run multiple times - router now routes one item per run() for fair interleaving
        for _ in 0..4 {
            router.run();
        }
    }

    assert!(input_a.is_empty());
    assert!(input_b.is_empty());
    assert_eq!(rr_output_a.item_count(), 1);
    assert_eq!(rr_output_b.item_count(), 1);
}

#[test]
fn test_input_stalls_when_outputs_full() {
    let mut input = Belt::new(ITEM_SIZE, 1);
    let mut output = Belt::new(ITEM_SIZE, 1);

    assert!(input.add_item(stack(3, 2)));
    assert!(output.add_item(stack(3, 2)));

    {
        let mut router = Router::new(vec![&mut input], vec![], vec![&mut output], vec![]);

        router.run();
    }

    assert_eq!(input.item_count(), 1);
    assert_eq!(output.item_count(), 1);
}

// =========================================================================
// Round-Robin Interleaving Tests
//
// Tests verifying player intuitions about round-robin item distribution:
// - Merge: Three input belts (A, B, C) → RR merge → ABCABC pattern on output
// - Split: ABCABC input → RR split → solid A, B, C on outputs
// =========================================================================

#[test]
fn test_merge_rr_all_items_flow() {
    // Three storages (A, B, C items) feed a merger via round-robin inputs.
    // The router uses true round-robin input polling, so items interleave
    // as ABCABCABC on the output.

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 12) // S0
        .storage_with_items(ITEM_B, 12) // S1
        .storage_with_items(ITEM_C, 12) // S2
        .storage(STORAGE_CAPACITY) // S3 (output)
        // R0: merger (RR inputs → priority output)
        .merger((0..3).map(Endpoint::storage), 0, Endpoint::storage(3))
        .build();

    // Run enough ticks for all items to flow through
    run_segment_checked(&mut segment, &[], 1000);

    // Verify all items arrived in output storage
    let a = count_items(&segment.storages()[3], ITEM_A);
    let b = count_items(&segment.storages()[3], ITEM_B);
    let c = count_items(&segment.storages()[3], ITEM_C);
    let total = a + b + c;

    assert_eq!(a, 12, "All A items merged");
    assert_eq!(b, 12, "All B items merged");
    assert_eq!(c, 12, "All C items merged");
    assert_eq!(total, 36, "All 36 items merged");
}

#[test]
fn test_merge_then_split_preserves_segregation() {
    // End-to-end test: three storages feed a merger, which feeds a splitter,
    // which outputs to three storages. The outputs should be segregated by type.
    //
    // Topology:
    // S0(A) ─┐
    // S1(B) ─┼─ R0 (merger, RR inputs) ─── R1 (splitter, RR outputs) ─┬─ S3
    // S2(C) ─┘                                                        ├─ S4
    //                                                                 └─ S5
    //
    // With true round-robin interleaving:
    // - Merger produces: ABCABCABC... pattern
    // - Splitter distributes: A→S3, B→S4, C→S5, A→S3, B→S4, C→S5, ...
    // - Result: S3 gets all A, S4 gets all B, S5 gets all C

    let mut segment = SegmentBuilder::new()
        .storage_with_items(ITEM_A, 12) // S0
        .storage_with_items(ITEM_B, 12) // S1
        .storage_with_items(ITEM_C, 12) // S2
        .storage(STORAGE_CAPACITY) // S3 (output)
        .storage(STORAGE_CAPACITY) // S4 (output)
        .storage(STORAGE_CAPACITY) // S5 (output)
        // R0: merger (RR inputs from S0, S1, S2)
        .edge(EdgeSpec::to_router(
            Endpoint::storage(0),
            0,
            RouterPortKind::RoundRobin,
        ))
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
        // R0 -> R1 chain (priority to priority)
        .edge(EdgeSpec::router_to_router(
            0,
            RouterPortKind::Priority,
            1,
            RouterPortKind::Priority,
        ))
        // R1: splitter (RR outputs to S3, S4, S5)
        .edge(EdgeSpec::from_router(
            1,
            RouterPortKind::RoundRobin,
            Endpoint::storage(3),
        ))
        .edge(EdgeSpec::from_router(
            1,
            RouterPortKind::RoundRobin,
            Endpoint::storage(4),
        ))
        .edge(EdgeSpec::from_router(
            1,
            RouterPortKind::RoundRobin,
            Endpoint::storage(5),
        ))
        .build();

    // Run until all items transferred
    run_segment_checked(&mut segment, &[], 500);

    // Debug output
    println!("Source storages after transfer:");
    println!("  S0: A={}", segment.storages()[0].total_item_count());
    println!("  S1: B={}", segment.storages()[1].total_item_count());
    println!("  S2: C={}", segment.storages()[2].total_item_count());

    // Check totals per storage
    let s3_a = count_items(&segment.storages()[3], ITEM_A);
    let s3_b = count_items(&segment.storages()[3], ITEM_B);
    let s3_c = count_items(&segment.storages()[3], ITEM_C);

    let s4_a = count_items(&segment.storages()[4], ITEM_A);
    let s4_b = count_items(&segment.storages()[4], ITEM_B);
    let s4_c = count_items(&segment.storages()[4], ITEM_C);

    let s5_a = count_items(&segment.storages()[5], ITEM_A);
    let s5_b = count_items(&segment.storages()[5], ITEM_B);
    let s5_c = count_items(&segment.storages()[5], ITEM_C);

    println!("Output storage distribution:");
    println!("  S3: A={}, B={}, C={}", s3_a, s3_b, s3_c);
    println!("  S4: A={}, B={}, C={}", s4_a, s4_b, s4_c);
    println!("  S5: A={}, B={}, C={}", s5_a, s5_b, s5_c);

    // Verify all items transferred
    let total = s3_a + s3_b + s3_c + s4_a + s4_b + s4_c + s5_a + s5_b + s5_c;
    assert_eq!(total, 36, "All 36 items should be transferred");

    // Verify segregation: each output storage has only one item type
    assert_eq!(s3_a, 12, "S3 should have all 12 A items");
    assert_eq!(s3_b, 0, "S3 should have no B items");
    assert_eq!(s3_c, 0, "S3 should have no C items");

    assert_eq!(s4_a, 0, "S4 should have no A items");
    assert_eq!(s4_b, 12, "S4 should have all 12 B items");
    assert_eq!(s4_c, 0, "S4 should have no C items");

    assert_eq!(s5_a, 0, "S5 should have no A items");
    assert_eq!(s5_b, 0, "S5 should have no B items");
    assert_eq!(s5_c, 12, "S5 should have all 12 C items");
}
