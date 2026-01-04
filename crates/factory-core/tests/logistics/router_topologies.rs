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
//! Router-connected belts are configured using `RouterEdgeSpec` via the `SegmentBuilder`:
//! - `connect_storage_to_router()` - creates a belt from storage to router input
//! - `connect_router_to_storage()` - creates a belt from router output to storage
//! - `connect_routers()` - creates a belt between two routers (for manifolds)
//!
//! The builder automatically:
//! - Creates belts for each router connection
//! - Registers buffer connections with the appropriate router input/output lists
//! - Records endpoint mappings for proper GraphEdge construction
//! - Handles router-to-router chains (manifolds) with full graph integration

use factory_core::logistics::{Belt, MultiStack, RouterId, Storage};
use factory_core::utils::builders::{RouterConnectionKind, SegmentBuilder};
use factory_types::{ITEM_SIZE, ItemType};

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
        .connect_storage_to_router(0, 0, RouterConnectionKind::PriorityInput)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 1)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 2)
        .build();

    // Verify buffer model is being used
    let rid = factory_core::logistics::RouterId::new(0, 0);
    assert!(segment.router_arrays().uses_buffer_model(rid));
    assert_eq!(segment.graph_edges().len(), 3); // 3 GraphEdges for buffer-model connections

    // Wake the router to start processing
    segment.router_arrays_mut().wake(rid, 1);

    // Run simulation
    for _ in 0..1000 {
        segment.run(&[]);
    }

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
        .connect_storage_to_router(0, 0, RouterConnectionKind::RrInput)
        .connect_storage_to_router(1, 0, RouterConnectionKind::RrInput)
        .connect_storage_to_router(2, 0, RouterConnectionKind::RrInput)
        .connect_router_to_storage(0, RouterConnectionKind::PriorityOutput, 3)
        .build();

    // Wake the router to start processing
    segment
        .router_arrays_mut()
        .wake(factory_core::logistics::RouterId::new(0, 0), 1);

    for _ in 0..1000 {
        segment.run(&[]);
    }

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
        .connect_storage_to_router(0, 0, RouterConnectionKind::RrInput)
        .connect_storage_to_router(1, 0, RouterConnectionKind::RrInput)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 2)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 3)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 4)
        .build();

    // Wake the router to start processing
    segment
        .router_arrays_mut()
        .wake(factory_core::logistics::RouterId::new(0, 0), 1);

    for _ in 0..1000 {
        segment.run(&[]);
    }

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
        .connect_storage_to_router(0, 0, RouterConnectionKind::PriorityInput)
        .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 1)
        .connect_routers(
            0,
            RouterConnectionKind::RrOutput,
            1,
            RouterConnectionKind::PriorityInput,
        )
        // R1: R0 -> (R2, S2) - RR split
        .connect_router_to_storage(1, RouterConnectionKind::RrOutput, 2)
        .connect_routers(
            1,
            RouterConnectionKind::RrOutput,
            2,
            RouterConnectionKind::PriorityInput,
        )
        // R2: R1 -> (R3, S3) - RR split
        .connect_router_to_storage(2, RouterConnectionKind::RrOutput, 3)
        .connect_routers(
            2,
            RouterConnectionKind::RrOutput,
            3,
            RouterConnectionKind::PriorityInput,
        )
        // R3: R2 -> (S4, S5) - RR split
        .connect_router_to_storage(3, RouterConnectionKind::RrOutput, 4)
        .connect_router_to_storage(3, RouterConnectionKind::RrOutput, 5)
        .build();

    // Wake all routers
    for i in 0..4 {
        let rid = RouterId::new(i, 0);
        segment.router_arrays_mut().wake(rid, 1);
    }

    for _ in 0..2000 {
        segment.run(&[]);
    }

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
        .connect_storage_to_router(0, 0, RouterConnectionKind::RrInput)
        .connect_storage_to_router(1, 0, RouterConnectionKind::RrInput)
        .connect_routers(
            0,
            RouterConnectionKind::PriorityOutput,
            2,
            RouterConnectionKind::RrInput,
        )
        // R1: S2, S3 -> R2
        .connect_storage_to_router(2, 1, RouterConnectionKind::RrInput)
        .connect_storage_to_router(3, 1, RouterConnectionKind::RrInput)
        .connect_routers(
            1,
            RouterConnectionKind::PriorityOutput,
            2,
            RouterConnectionKind::RrInput,
        )
        // R2 -> S4
        .connect_router_to_storage(2, RouterConnectionKind::PriorityOutput, 4)
        .build();

    // Wake all routers
    for i in 0..3 {
        let rid = RouterId::new(i, 0);
        segment.router_arrays_mut().wake(rid, 1);
    }

    for _ in 0..2000 {
        segment.run(&[]);
    }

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
        if input_belt.add_item(MultiStack::new(ITEM_A, 1)) {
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
