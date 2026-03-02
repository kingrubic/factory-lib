//! Roundtrip tests for World snapshot serialization.
//!
//! Tests that a World can be snapshotted, serialized with rkyv, deserialized,
//! and restored such that continued execution produces identical results.

use factory_core::utils::{FactoryBuilder, SegmentBuilder};
use factory_core::world::{World, WorldSnapshot};
use factory_types::{ResearchTypeId, StorageId, StorageRef};

use super::super::common::{ITEM_A, ITEM_B, setup_powered_world, slot_cfg};

/// Serialize + deserialize a WorldSnapshot via rkyv.
fn roundtrip_snapshot(snapshot: WorldSnapshot) -> WorldSnapshot {
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("rkyv serialization failed");
    rkyv::from_bytes::<WorldSnapshot, rkyv::rancor::Error>(&bytes)
        .expect("rkyv deserialization failed")
}

/// Helper: snapshot → serialize → deserialize → from_snapshot.
fn snapshot_roundtrip(world: &World) -> World {
    let snapshot = world.snapshot();
    let restored = roundtrip_snapshot(snapshot);
    World::from_snapshot(restored)
}

// =========================================================================
// Empty World
// =========================================================================

#[test]
fn empty_world_roundtrip() {
    let world = World::new_sequential();
    let mut restored = snapshot_roundtrip(&world);

    assert_eq!(restored.segment_count(), 0);
    assert_eq!(restored.current_tick(), 0);

    // Run restored world — should not panic.
    restored.run();
}

// =========================================================================
// Simple Production Chain
// =========================================================================

#[test]
fn simple_production_chain_roundtrip() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    let cfg = slot_cfg(&mut world, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 60).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run 200 ticks to build up production.
    for _ in 0..200 {
        world.run();
    }

    let items_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_before > 0, "production should have produced items");

    // Snapshot, roundtrip, and restore.
    let mut restored = snapshot_roundtrip(&world);

    // Verify restored state matches.
    let restored_items = restored
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert_eq!(
        items_before, restored_items,
        "item count should match after roundtrip"
    );
    assert_eq!(world.current_tick(), restored.current_tick());

    // Run both worlds for 100 more ticks and compare.
    for _ in 0..100 {
        world.run();
        restored.run();
    }

    let items_original = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_restored = restored
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert_eq!(
        items_original, items_restored,
        "state should diverge identically after restore"
    );
}

// =========================================================================
// Multi-Segment with Power Networks
// =========================================================================

#[test]
fn multi_segment_roundtrip() {
    let (mut world, power_node, _network) = setup_powered_world(50_000);
    let cfg = slot_cfg(&mut world, u16::MAX);

    // Segment 1: source → storage
    let seg1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);
    let seg1_id = world.add_segment(seg1).unwrap();

    // Segment 2: different production chain.
    let seg2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 2, 60).with_power_consumer(power_node, 200))
        .storage(3000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);
    let seg2_id = world.add_segment(seg2).unwrap();

    // Run 300 ticks.
    for _ in 0..300 {
        world.run();
    }

    // Snapshot roundtrip.
    let mut restored = snapshot_roundtrip(&world);

    assert_eq!(restored.segment_count(), 2);
    assert_eq!(restored.current_tick(), world.current_tick());

    // Compare storage contents.
    for &(sid, storage_idx) in &[(seg1_id, 0), (seg2_id, 0)] {
        let sref = StorageRef::new(sid, StorageId::new(storage_idx, 0));
        let orig = world.storage_item_count(sref).unwrap();
        let rest = restored.storage_item_count(sref).unwrap();
        assert_eq!(
            orig, rest,
            "storage item count mismatch for segment {:?}",
            sid
        );
    }

    // Run both 100 more ticks.
    for _ in 0..100 {
        world.run();
        restored.run();
    }

    for &(sid, storage_idx) in &[(seg1_id, 0), (seg2_id, 0)] {
        let sref = StorageRef::new(sid, StorageId::new(storage_idx, 0));
        let orig = world.storage_item_count(sref).unwrap();
        let rest = restored.storage_item_count(sref).unwrap();
        assert_eq!(orig, rest, "post-restore divergence for segment {:?}", sid);
    }
}

// =========================================================================
// Processor Chain (input + output)
// =========================================================================

#[test]
fn processor_chain_roundtrip() {
    let (mut world, power_node, _network) = setup_powered_world(100_000);
    let cfg = slot_cfg(&mut world, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 60)
                .with_power_consumer(power_node, 100),
        )
        .storage(5000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_world(&world);

    let seg_id = world.add_segment(segment).unwrap();

    // Run long enough for processor to complete multiple cycles.
    for _ in 0..500 {
        world.run();
    }

    let items_b = world
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_b > 0, "processor should have produced ITEM_B");

    // Roundtrip.
    let mut restored = snapshot_roundtrip(&world);

    // Run both 200 more ticks.
    for _ in 0..200 {
        world.run();
        restored.run();
    }

    let orig = world
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0, 0)))
        .unwrap();
    let rest = restored
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0, 0)))
        .unwrap();
    assert_eq!(
        orig, rest,
        "processor chain should produce identically after restore"
    );
}

// =========================================================================
// Research Accumulation
// =========================================================================

#[test]
fn research_state_roundtrip() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);

    let research_type = ResearchTypeId(0);

    // Create factory with research contribution.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 30)
                .with_power_consumer(power_node, 100)
                .with_research(research_type, 10),
        )
        .build_with_world(&world);

    let _seg_id = world.add_segment(segment).unwrap();

    // Run to accumulate research.
    for _ in 0..200 {
        world.run();
    }

    let research_before = world.research_points(research_type);
    assert!(research_before > 0, "should have accumulated research");

    // Set a cap.
    world.set_research_cap(research_type, 1000);

    // Roundtrip.
    let restored = snapshot_roundtrip(&world);

    assert_eq!(restored.research_points(research_type), research_before);
    assert_eq!(restored.research_cap(research_type), Some(1000));
}

// =========================================================================
// rkyv Serialization Size Sanity
// =========================================================================

#[test]
fn snapshot_serialization_produces_nonzero_bytes() {
    let (mut world, power_node, _network) = setup_powered_world(10_000);
    let cfg = slot_cfg(&mut world, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 60).with_power_consumer(power_node, 100))
        .storage(500, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    world.add_segment(segment).unwrap();

    for _ in 0..100 {
        world.run();
    }

    let snapshot = world.snapshot();
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("serialization should succeed");

    assert!(
        bytes.len() > 100,
        "serialized snapshot should be non-trivial ({} bytes)",
        bytes.len()
    );

    // Deserialize and verify.
    let restored: WorldSnapshot = rkyv::from_bytes::<WorldSnapshot, rkyv::rancor::Error>(&bytes)
        .expect("deserialization should succeed");
    assert_eq!(restored.current_tick, world.current_tick());
    assert_eq!(restored.segments.len(), 1);
}

// =========================================================================
// Long Deterministic Run After Roundtrip
// =========================================================================

#[test]
fn long_run_deterministic_after_roundtrip() {
    let (mut world, power_node, _network) = setup_powered_world(50_000);
    let cfg = slot_cfg(&mut world, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 60)
                .with_power_consumer(power_node, 100),
        )
        .storage(5000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_with_world(&world);

    let seg_id = world.add_segment(segment).unwrap();

    // Run to build up meaningful state.
    for _ in 0..300 {
        world.run();
    }

    // Roundtrip via rkyv.
    let mut restored = snapshot_roundtrip(&world);

    assert_eq!(world.current_tick(), restored.current_tick());

    // Run both for 500 more ticks and verify exact match at every checkpoint.
    for tick in 0..500 {
        world.run();
        restored.run();

        if tick % 100 == 99 {
            let orig = world
                .storage_item_count(StorageRef::new(seg_id, StorageId::new(0, 0)))
                .unwrap();
            let rest = restored
                .storage_item_count(StorageRef::new(seg_id, StorageId::new(0, 0)))
                .unwrap();
            assert_eq!(orig, rest, "divergence at tick {}", tick + 1);
        }
    }
}
