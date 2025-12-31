//! Integration tests for router configurations.
//!
//! Tests various router topologies:
//! - 1:N split (splitter)
//! - N:1 merge (merger)
//! - M:N round-robin (balancer)
//! - Manifold split (chained splitters)
//! - Manifold merge (chained mergers)
//!
//! # Edge Configuration for Router Belts
//!
//! Router-connected belts require "partial edges" where only one endpoint is valid:
//! - Input belts (feeding INTO router): Use input-only edges
//!   - `from.kind = Output` (valid source)
//!   - `to.kind = Output` (invalid sink - makes output endpoint None)
//! - Output belts (fed BY router): Use output-only edges
//!   - `from.kind = Input` (invalid source - makes input endpoint None)
//!   - `to.kind = Input` (valid sink)
//!
//! This prevents belts from bypassing the router by pushing/pulling directly to endpoints.

use factory_core::logistics::{Belt, BeltId, RouterArrays, Stack, Storage};
use factory_core::production::FactoryArrays;
use factory_core::world::segment::{
    ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId,
};
use factory_types::{ITEM_SIZE, ItemType};

// Test item types
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Test configuration
const BELT_LENGTH: u32 = ITEM_SIZE * 10;
const BELT_SPEED: u32 = ITEM_SIZE;
const STORAGE_CAPACITY: u32 = 1000;
const STACK_SIZE: u16 = 100;

/// Helper to create a standard belt for testing.
fn standard_belt() -> Belt {
    Belt::new(BELT_LENGTH, BELT_SPEED)
}

/// Helper to create a storage container with pre-populated items.
fn storage_with_items(item_type: ItemType, count: u16) -> Storage {
    Storage::with_contents(
        STORAGE_CAPACITY,
        STACK_SIZE,
        vec![Stack::new(item_type, count)],
    )
}

/// Helper to create an empty storage container.
fn empty_storage() -> Storage {
    Storage::new(STORAGE_CAPACITY, STACK_SIZE)
}

/// Helper to count items of a specific type in storage.
fn count_items(storage: &Storage, item_type: ItemType) -> u32 {
    storage.item_count(item_type)
}

#[test]
fn test_1_to_n_split() {
    // Test a simple 1:2 splitter
    // Storage0 (source) -> Belt0 -> Router splits -> Belt1, Belt2 -> Storage1, Storage2
    //
    // Edge setup for router-connected belts uses partial edges:
    // - Belt0: pulls from Storage0 (input only), router takes items from front
    // - Belt1/2: router adds items to back, push to Storage1/2 (output only)
    //
    // Partial edges are created by using the wrong ConnectionKind for the
    // endpoint we want to disable. Using Output for a sink (to field) makes
    // classify_sink return None, giving us input-only. Using Input for a
    // source (from field) makes classify_source return None, giving us output-only.

    let mut router_arrays = RouterArrays::new();

    // Router: Belt0 (priority input) -> Belt1, Belt2 (RR outputs)
    let router_id = router_arrays.add(vec![BeltId(0)], vec![], vec![], vec![BeltId(1), BeltId(2)]);
    router_arrays.wake(router_id);

    let belts = vec![
        standard_belt(), // Belt 0: Source -> Router
        standard_belt(), // Belt 1: Router -> Output 1
        standard_belt(), // Belt 2: Router -> Output 2
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 40), // Storage 0: Source
        empty_storage(),                // Storage 1: Output 1
        empty_storage(),                // Storage 2: Output 2
    ];

    // Partial edges for router belts:
    // - Belt0: Input endpoint from Storage0, NO output endpoint (router reads from front)
    // - Belt1/2: NO input endpoint (router writes to back), Output endpoint to Storage1/2
    let edges = vec![
        // Belt0: partial edge with input only (pulls from Storage0)
        // Use Output for to.kind to make classify_sink return None
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)), // Doesn't matter - will be None
                kind: ConnectionKind::Output,        // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt1: partial edge with output only (pushes to Storage1)
        // Use Input for from.kind to make classify_source return None
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)), // Doesn't matter - will be None
                kind: ConnectionKind::Input,         // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt2: partial edge with output only (pushes to Storage2)
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)), // Doesn't matter - will be None
                kind: ConnectionKind::Input,         // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
    ];

    let mut segment = Segment::new(belts, FactoryArrays::new(), router_arrays, storages, edges);

    // Run simulation
    for _ in 0..1000 {
        segment.run();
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
    // Test 3:1 merger
    // Storage0,1,2 (sources) -> Belt0,1,2 -> Router merges -> Belt3 -> Storage3 (output)
    //
    // Edge setup for router-connected belts uses partial edges:
    // - Belt0,1,2: pulls from Storage0,1,2 (input only), router takes items from front
    // - Belt3: router adds items to back, push to Storage3 (output only)

    let mut router_arrays = RouterArrays::new();

    // Router: Belt0, Belt1, Belt2 (RR inputs) -> Belt3 (priority output)
    let router_id = router_arrays.add(
        vec![],
        vec![BeltId(0), BeltId(1), BeltId(2)],
        vec![BeltId(3)],
        vec![],
    );
    router_arrays.wake(router_id);

    let belts = vec![
        standard_belt(), // Belt 0: Storage0 -> Router
        standard_belt(), // Belt 1: Storage1 -> Router
        standard_belt(), // Belt 2: Storage2 -> Router
        standard_belt(), // Belt 3: Router -> Storage3
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 12),
        storage_with_items(ITEM_B, 12),
        storage_with_items(ITEM_C, 12),
        empty_storage(), // Output
    ];

    // Partial edges for router belts:
    // - Belt0,1,2: Input from Storage, NO output (router reads from front)
    // - Belt3: NO input (router writes to back), Output to Storage3
    let edges = vec![
        // Belt0: partial edge with input only (pulls from Storage0)
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt1: partial edge with input only (pulls from Storage1)
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt2: partial edge with input only (pulls from Storage2)
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output, // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt3: partial edge with output only (pushes to Storage3)
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
    ];

    let mut segment = Segment::new(belts, FactoryArrays::new(), router_arrays, storages, edges);

    for _ in 0..1000 {
        segment.run();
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
    // Test 2:3 balancer
    // Storage0,1 (sources) -> Belt0,1 -> Router -> Belt2,3,4 -> Storage2,3,4 (outputs)
    //
    // Edge setup for router-connected belts uses partial edges:
    // - Belt0,1: pulls from Storage0,1 (input only), router takes items from front
    // - Belt2,3,4: router adds items to back, push to Storage2,3,4 (output only)

    let mut router_arrays = RouterArrays::new();

    let router_id = router_arrays.add(
        vec![],
        vec![BeltId(0), BeltId(1)],
        vec![],
        vec![BeltId(2), BeltId(3), BeltId(4)],
    );
    router_arrays.wake(router_id);

    let belts = vec![
        standard_belt(), // Belt 0: Storage0 -> Router
        standard_belt(), // Belt 1: Storage1 -> Router
        standard_belt(), // Belt 2: Router -> Storage2
        standard_belt(), // Belt 3: Router -> Storage3
        standard_belt(), // Belt 4: Router -> Storage4
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 30),
        storage_with_items(ITEM_B, 30),
        empty_storage(),
        empty_storage(),
        empty_storage(),
    ];

    // Partial edges for router belts
    let edges = vec![
        // Belt0: partial edge with input only (pulls from Storage0)
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt1: partial edge with input only (pulls from Storage1)
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // INVALID sink - makes output None
                index: 0,
            },
        ),
        // Belt2: partial edge with output only (pushes to Storage2)
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input, // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt3: partial edge with output only (pushes to Storage3)
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt4: partial edge with output only (pushes to Storage4)
        Edge::new(
            BeltId(4),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // INVALID source - makes input None
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
    ];

    let mut segment = Segment::new(belts, FactoryArrays::new(), router_arrays, storages, edges);

    for _ in 0..1000 {
        segment.run();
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
    // Chained splitters: each router splits 50-50
    // Storage0 -> Belt0 -> R0 splits -> Belt1, Belt2
    //                                   Belt1 -> R1 splits -> Belt3, Belt4
    //                                                         Belt3 -> R2 splits -> Belt5, Belt6
    //                                                                               Belt5 -> R3 splits -> Belt7, Belt8
    //                                                                                                     Belt7 -> S4
    //                                                                                                     Belt8 -> S5
    //                                                                               Belt6 -> S3
    //                                                         Belt4 -> S2
    //                                   Belt2 -> S1
    //
    // Partial edges: Belt0 input-only, Belt2,4,6,7,8 output-only
    // Belt1,3,5 are router-to-router (no external edges needed)

    let mut router_arrays = RouterArrays::new();

    let r0 = router_arrays.add(vec![BeltId(0)], vec![], vec![], vec![BeltId(1), BeltId(2)]);
    router_arrays.wake(r0);
    let r1 = router_arrays.add(vec![BeltId(1)], vec![], vec![], vec![BeltId(3), BeltId(4)]);
    router_arrays.wake(r1);
    let r2 = router_arrays.add(vec![BeltId(3)], vec![], vec![], vec![BeltId(5), BeltId(6)]);
    router_arrays.wake(r2);
    let r3 = router_arrays.add(vec![BeltId(5)], vec![], vec![], vec![BeltId(7), BeltId(8)]);
    router_arrays.wake(r3);

    let belts = vec![
        standard_belt(), // Belt 0: Storage0 -> R0
        standard_belt(), // Belt 1: R0 -> R1 (internal)
        standard_belt(), // Belt 2: R0 -> S1
        standard_belt(), // Belt 3: R1 -> R2 (internal)
        standard_belt(), // Belt 4: R1 -> S2
        standard_belt(), // Belt 5: R2 -> R3 (internal)
        standard_belt(), // Belt 6: R2 -> S3
        standard_belt(), // Belt 7: R3 -> S4
        standard_belt(), // Belt 8: R3 -> S5
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 32),
        empty_storage(), // S1
        empty_storage(), // S2
        empty_storage(), // S3
        empty_storage(), // S4
        empty_storage(), // S5
    ];

    // Partial edges
    let edges = vec![
        // Belt0: input-only (pulls from Storage0)
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // INVALID sink
                index: 0,
            },
        ),
        // Belt2: output-only (pushes to Storage1)
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt4: output-only (pushes to Storage2)
        Edge::new(
            BeltId(4),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt6: output-only (pushes to Storage3)
        Edge::new(
            BeltId(6),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt7: output-only (pushes to Storage4)
        Edge::new(
            BeltId(7),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
        // Belt8: output-only (pushes to Storage5)
        Edge::new(
            BeltId(8),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(5)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(5)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
    ];

    let mut segment = Segment::new(belts, FactoryArrays::new(), router_arrays, storages, edges);

    for _ in 0..2000 {
        segment.run();
    }

    let s0 = count_items(&segment.storages()[1], ITEM_A);
    let s1 = count_items(&segment.storages()[2], ITEM_A);
    let s2 = count_items(&segment.storages()[3], ITEM_A);
    let s3 = count_items(&segment.storages()[4], ITEM_A);
    let s4 = count_items(&segment.storages()[5], ITEM_A);
    let total = s0 + s1 + s2 + s3 + s4;

    println!(
        "Manifold Split - S0: {}, S1: {}, S2: {}, S3: {}, S4: {}, Total: {}",
        s0, s1, s2, s3, s4, total
    );

    assert_eq!(total, 32, "All 32 items distributed");
    assert_eq!(s0, 16, "S0 = 16");
    assert_eq!(s1, 8, "S1 = 8");
    assert_eq!(s2, 4, "S2 = 4");
    assert_eq!(s3, 2, "S3 = 2");
    assert_eq!(s4, 2, "S4 = 2");
}

#[test]
fn test_manifold_merge() {
    // Chained mergers
    // S0 -> Belt0 \              S0, S1 have ITEM_A (10 each)
    // S1 -> Belt1 -> R0 -> Belt4 \
    //                             -> R2 -> Belt6 -> S4
    // S2 -> Belt2 \              /
    // S3 -> Belt3 -> R1 -> Belt5    S2, S3 have ITEM_B (10 each)
    //
    // Partial edges: Belt0-3 input-only, Belt6 output-only
    // Belt4,5 are router-to-router (no external edges needed)

    let mut router_arrays = RouterArrays::new();

    let r0 = router_arrays.add(vec![], vec![BeltId(0), BeltId(1)], vec![BeltId(4)], vec![]);
    router_arrays.wake(r0);
    let r1 = router_arrays.add(vec![], vec![BeltId(2), BeltId(3)], vec![BeltId(5)], vec![]);
    router_arrays.wake(r1);
    let r2 = router_arrays.add(vec![], vec![BeltId(4), BeltId(5)], vec![BeltId(6)], vec![]);
    router_arrays.wake(r2);

    let belts = vec![
        standard_belt(), // Belt 0: S0 -> R0
        standard_belt(), // Belt 1: S1 -> R0
        standard_belt(), // Belt 2: S2 -> R1
        standard_belt(), // Belt 3: S3 -> R1
        standard_belt(), // Belt 4: R0 -> R2 (internal)
        standard_belt(), // Belt 5: R1 -> R2 (internal)
        standard_belt(), // Belt 6: R2 -> S4
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 10),
        storage_with_items(ITEM_A, 10),
        storage_with_items(ITEM_B, 10),
        storage_with_items(ITEM_B, 10),
        empty_storage(), // S4 - output
    ];

    // Partial edges
    let edges = vec![
        // Belt0: input-only (pulls from S0)
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output, // INVALID sink
                index: 0,
            },
        ),
        // Belt1: input-only (pulls from S1)
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output, // INVALID sink
                index: 0,
            },
        ),
        // Belt2: input-only (pulls from S2)
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output, // INVALID sink
                index: 0,
            },
        ),
        // Belt3: input-only (pulls from S3)
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output, // Valid source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output, // INVALID sink
                index: 0,
            },
        ),
        // Belt6: output-only (pushes to S4)
        Edge::new(
            BeltId(6),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // INVALID source
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input, // Valid sink
                index: 0,
            },
        ),
    ];

    let mut segment = Segment::new(belts, FactoryArrays::new(), router_arrays, storages, edges);

    for _ in 0..1500 {
        segment.run();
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
    for _ in 0..10 {
        if input_belt.add_item(Stack::new(ITEM_A, 1)) {
            added_count += 1;
        }
        input_belt.advance_internal(1);
    }
    println!("Added {} items", added_count);

    // Advance to move first item to front
    for _ in 0..10 {
        input_belt.advance_internal(1);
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
        input_belt.advance_internal(1);
        output_a.advance_internal(1);
        output_b.advance_internal(1);
    }

    let a_count = output_a.item_count();
    let b_count = output_b.item_count();

    println!("Final distribution: A={}, B={}", a_count, b_count);

    // Items should be split evenly (5 each)
    assert_eq!(a_count, 5, "Output A should have 5 items");
    assert_eq!(b_count, 5, "Output B should have 5 items");
}
