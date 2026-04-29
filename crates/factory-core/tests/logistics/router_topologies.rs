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

use super::super::common::{TEST_CFG, count_items, run_segment_checked};
use factory_core::utils::builders::{EdgeSpec, Endpoint, RouterPortKind, SegmentBuilder};
use factory_types::ItemType;

// Test item types
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Test configuration
const STORAGE_CAPACITY: u32 = 1000;

#[test]
fn test_1_to_n_split() {
    // Test a simple 1:2 splitter using SegmentBuilder
    // Storage0 (source) -> Belt0 -> Router splits -> Belt1, Belt2 -> Storage1, Storage2

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 40) // Storage 0: Source
        .storage(STORAGE_CAPACITY, cfg) // Storage 1: Output 1
        .storage(STORAGE_CAPACITY, cfg) // Storage 2: Output 2
        // Router 0: Storage0 -> Router (priority input) -> Storage1, Storage2 (RR outputs)
        .splitter(
            Endpoint::storage(0),
            0,
            [Endpoint::storage(1), Endpoint::storage(2)],
        )
        .build();

    assert_eq!(segment.graph_edges().len(), 3); // 3 GraphEdges for buffer-model connections

    // Throughput checkpoint: with default belt speed (1 item per tick) and
    // a router that round-robins between two outputs, all 40 items should
    // have moved off Storage0 well within 200 ticks. A regression that
    // slows the router by 10x would still drain by tick 1000 — pinning
    // the early checkpoint catches it.
    run_segment_checked(&mut segment, &[], 200);
    let total_at_200 =
        count_items(&segment.storages()[1], ITEM_A) + count_items(&segment.storages()[2], ITEM_A);
    assert_eq!(
        total_at_200, 40,
        "All 40 items should have transferred by tick 200 \
         (default belt+router throughput is 1 item/tick), got {total_at_200}"
    );

    // Run extra ticks to confirm the steady state is stable (no oscillation
    // would re-take items off the destinations).
    run_segment_checked(&mut segment, &[], 800);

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

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 12) // Storage 0
        .storage_with_items(cfg, ITEM_B, 12) // Storage 1
        .storage_with_items(cfg, ITEM_C, 12) // Storage 2
        .storage(STORAGE_CAPACITY, cfg) // Storage 3: Output
        // Router 0: Storage0,1,2 (RR inputs) -> Storage3 (priority output)
        .merger((0..3).map(Endpoint::storage), 0, Endpoint::storage(3))
        .build();

    run_segment_checked(&mut segment, &[], 1000);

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
fn test_m_to_n_round_robin() {
    // Test 2:3 balancer using SegmentBuilder
    // Storage0,1 (sources) -> Belt0,1 -> Router -> Belt2,3,4 -> Storage2,3,4 (outputs)

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 30) // Storage 0
        .storage_with_items(cfg, ITEM_B, 30) // Storage 1
        .storage(STORAGE_CAPACITY, cfg) // Storage 2: Output 0
        .storage(STORAGE_CAPACITY, cfg) // Storage 3: Output 1
        .storage(STORAGE_CAPACITY, cfg) // Storage 4: Output 2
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

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 32) // S0: source
        .storage(STORAGE_CAPACITY, cfg) // S1
        .storage(STORAGE_CAPACITY, cfg) // S2
        .storage(STORAGE_CAPACITY, cfg) // S3
        .storage(STORAGE_CAPACITY, cfg) // S4
        .storage(STORAGE_CAPACITY, cfg) // S5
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

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 10) // S0
        .storage_with_items(cfg, ITEM_A, 10) // S1
        .storage_with_items(cfg, ITEM_B, 10) // S2
        .storage_with_items(cfg, ITEM_B, 10) // S3
        .storage(STORAGE_CAPACITY, cfg) // S4: output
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

    assert_eq!(a, 20, "All A items (20) merged");
    assert_eq!(b, 20, "All B items (20) merged");
    assert_eq!(total, 40, "All 40 items merged");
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

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 12) // S0
        .storage_with_items(cfg, ITEM_B, 12) // S1
        .storage_with_items(cfg, ITEM_C, 12) // S2
        .storage(STORAGE_CAPACITY, cfg) // S3 (output)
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

    let cfg = TEST_CFG;
    let mut segment = SegmentBuilder::new()
        .storage_with_items(cfg, ITEM_A, 12) // S0
        .storage_with_items(cfg, ITEM_B, 12) // S1
        .storage_with_items(cfg, ITEM_C, 12) // S2
        .storage(STORAGE_CAPACITY, cfg) // S3 (output)
        .storage(STORAGE_CAPACITY, cfg) // S4 (output)
        .storage(STORAGE_CAPACITY, cfg) // S5 (output)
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
