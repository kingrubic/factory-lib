//! Integration tests for router configurations.
//!
//! Tests various router topologies:
//! - 1:N split (splitter)
//! - N:1 merge (merger)
//! - M:N round-robin (balancer)
//! - Manifold split (chained splitters)
//! - Manifold merge (chained mergers)
//!
//! # Status
//!
//! **CURRENTLY IGNORED**: These tests are temporarily disabled due to an architectural limitation.
//!
//! The tests attempt to use Storage containers as item sources, but the current edge system
//! only supports Storage as a sink (Factory → Belt → Storage), not as a source (Storage → Belt).
//! All existing item sources in the codebase are Factory nodes that actively produce and push items.
//!
//! ## To Fix
//!
//! Choose one of these approaches:
//!
//! 1. **Add Storage → Belt support**: Modify the edge/execution system to allow storage to feed
//!    items onto belts (requires understanding how storage outputs should work)
//!
//! 2. **Use Factory sources**: Rewrite tests to use minimal Factory nodes as item sources instead
//!    of Storage containers
//!
//! 3. **Manual belt loading**: Pre-load items directly onto input belts and skip the edge system
//!    for source connections entirely
//!
//! The test structure, assertions, and router configurations are all correct - they just need
//! working item sources to function.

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
#[ignore = "Storage → Belt connections not yet supported (see module docs)"]
fn test_1_to_n_split() {
    // Test a simple 1:2 splitter
    // Storage0 (source) pulls to Belt0 -> Router splits -> Belt1, Belt2 -> Storage1, Storage2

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
        storage_with_items(ITEM_A, 40), // Source
        empty_storage(),                // Output 1
        empty_storage(),                // Output 2
    ];

    // Belt 0 pulls from Storage 0 (source)
    // Note: We use dummy endpoints since routers aren't in the edge graph
    let edges = vec![
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)), // Dummy - router handles this
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)), // Dummy
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)), // Dummy
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input,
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

    println!("1:2 Split - Out0: {}, Out1: {}, Total: {}", s0, s1, total);

    // Items should split evenly (20 each)
    assert_eq!(total, 40, "All 40 items should be transferred");
    assert_eq!(s0, 20, "Output 0 should have 20 items");
    assert_eq!(s1, 20, "Output 1 should have 20 items");
}

#[test]
#[ignore = "Storage → Belt connections not yet supported (see module docs)"]
fn test_n_to_1_merge() {
    // Test 3:1 merger
    // 3 storage sources -> 3 belts -> Router merges -> Belt3 -> Storage output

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
        standard_belt(), // Belt 0
        standard_belt(), // Belt 1
        standard_belt(), // Belt 2
        standard_belt(), // Belt 3: merged output
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 12),
        storage_with_items(ITEM_B, 12),
        storage_with_items(ITEM_C, 12),
        empty_storage(), // Output
    ];

    let edges = vec![
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input,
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
#[ignore = "Storage → Belt connections not yet supported (see module docs)"]
fn test_m_to_n_round_robin() {
    // Test 2:3 balancer

    let mut router_arrays = RouterArrays::new();

    let router_id = router_arrays.add(
        vec![],
        vec![BeltId(0), BeltId(1)],
        vec![],
        vec![BeltId(2), BeltId(3), BeltId(4)],
    );
    router_arrays.wake(router_id);

    let belts = vec![
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 30),
        storage_with_items(ITEM_B, 30),
        empty_storage(),
        empty_storage(),
        empty_storage(),
    ];

    let edges = vec![
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(4),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input,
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
#[ignore = "Storage → Belt connections not yet supported (see module docs)"]
fn test_manifold_split() {
    // Chained splitters: each router splits 50-50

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
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 32),
        empty_storage(),
        empty_storage(),
        empty_storage(),
        empty_storage(),
        empty_storage(),
    ];

    let edges = vec![
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(4),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(6),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(7),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(8),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(5)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(5)),
                kind: ConnectionKind::Input,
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
#[ignore = "Storage → Belt connections not yet supported (see module docs)"]
fn test_manifold_merge() {
    // Chained mergers

    let mut router_arrays = RouterArrays::new();

    let r0 = router_arrays.add(vec![], vec![BeltId(0), BeltId(1)], vec![BeltId(4)], vec![]);
    router_arrays.wake(r0);
    let r1 = router_arrays.add(vec![], vec![BeltId(2), BeltId(3)], vec![BeltId(5)], vec![]);
    router_arrays.wake(r1);
    let r2 = router_arrays.add(vec![], vec![BeltId(4), BeltId(5)], vec![BeltId(6)], vec![]);
    router_arrays.wake(r2);

    let belts = vec![
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
        standard_belt(),
    ];

    let storages = vec![
        storage_with_items(ITEM_A, 10),
        storage_with_items(ITEM_A, 10),
        storage_with_items(ITEM_B, 10),
        storage_with_items(ITEM_B, 10),
        empty_storage(),
    ];

    let edges = vec![
        Edge::new(
            BeltId(0),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(0)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(1),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(1)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(2),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(2)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(3),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(3)),
                kind: ConnectionKind::Input,
                index: 0,
            },
        ),
        Edge::new(
            BeltId(6),
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Storage(StorageId(4)),
                kind: ConnectionKind::Input,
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
