//! Roundtrip tests for Universe snapshot serialization.
//!
//! Tests that a Universe can be snapshotted, serialized with rkyv, deserialized,
//! and restored such that continued execution produces identical results.

use factory_core::logistics::StorageMode;
use factory_core::power::PowerCycle;
use factory_core::utils::{Endpoint, FactoryBuilder, SegmentBuilder};
use factory_core::world::{Universe, UniverseSnapshot};
use factory_spatial::SpatialSim;
use factory_types::{FactoryId, FactoryRef, FluidType, ResearchTypeId, StorageId, StorageRef};

use super::super::common::{ITEM_A, ITEM_B, setup_powered_world, slot_cfg};

const WATER: FluidType = 1;

/// Serialize + deserialize a UniverseSnapshot via rkyv.
fn roundtrip_snapshot(snapshot: UniverseSnapshot) -> UniverseSnapshot {
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("rkyv serialization failed");
    rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
        .expect("rkyv deserialization failed")
}

/// Helper: snapshot → serialize → deserialize → from_snapshot.
///
/// factory-spatial Step 5a-ii: `Universe::from_snapshot` produces a
/// DRONE-FREE universe (the drone/spatial half rides the sibling
/// `SpatialSnapshot`). Capture it before consuming and re-apply after
/// rehydrate so the post-round-trip universe stays bit-for-bit in
/// lockstep with the original when both are ticked forward.
fn snapshot_roundtrip(universe: &Universe, spatial: &SpatialSim) -> (Universe, SpatialSim) {
    let snapshot = universe.snapshot();
    let spatial_snap = spatial.spatial_snapshot(universe);
    let restored = roundtrip_snapshot(snapshot);
    let restored = Universe::from_snapshot(restored);
    let mut restored_spatial = SpatialSim::new();
    restored_spatial.apply_spatial_snapshot(spatial_snap);
    (restored, restored_spatial)
}

// =========================================================================
// Empty Universe
// =========================================================================

#[test]
fn empty_world_roundtrip() {
    let mut universe = Universe::new_sequential();
    let spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(restored.segment_count(), 0);
    assert_eq!(restored.current_tick(), 0);

    // Run restored universe — should not panic.
    restored_spatial.tick(&mut restored);
}

// =========================================================================
// Simple Production Chain
// =========================================================================

#[test]
fn simple_production_chain_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 60).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run 200 ticks to build up production.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let items_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(items_before > 0, "production should have produced items");

    // Snapshot, roundtrip, and restore.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Verify restored state matches.
    let restored_items = restored
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(
        items_before, restored_items,
        "item count should match after roundtrip"
    );
    assert_eq!(universe.current_tick(), restored.current_tick());

    // Run both worlds for 100 more ticks and compare.
    for _ in 0..100 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let items_original = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_restored = restored
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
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
    let (mut universe, world, power_node, _network) = setup_powered_world(50_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Segment 1: source → storage
    let seg1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg1_id = spatial.add_segment(&mut universe, world, seg1).unwrap();

    // Segment 2: different production chain.
    let seg2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 2, 60).with_power_consumer(power_node, 200))
        .storage(3000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg2_id = spatial.add_segment(&mut universe, world, seg2).unwrap();

    // Run 300 ticks.
    for _ in 0..300 {
        spatial.tick(&mut universe);
    }

    // Snapshot roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(restored.segment_count(), 2);
    assert_eq!(restored.current_tick(), universe.current_tick());

    // Compare storage contents.
    for &(sid, storage_idx) in &[(seg1_id, 0), (seg2_id, 0)] {
        let sref = StorageRef::new(sid, StorageId::new(storage_idx));
        let orig = universe.storage_item_count(sref).unwrap();
        let rest = restored.storage_item_count(sref).unwrap();
        assert_eq!(
            orig, rest,
            "storage item count mismatch for segment {:?}",
            sid
        );
    }

    // Run both 100 more ticks.
    for _ in 0..100 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    for &(sid, storage_idx) in &[(seg1_id, 0), (seg2_id, 0)] {
        let sref = StorageRef::new(sid, StorageId::new(storage_idx));
        let orig = universe.storage_item_count(sref).unwrap();
        let rest = restored.storage_item_count(sref).unwrap();
        assert_eq!(orig, rest, "post-restore divergence for segment {:?}", sid);
    }
}

// =========================================================================
// Processor Chain (input + output)
// =========================================================================

#[test]
fn processor_chain_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(100_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 60)
                .with_power_consumer(power_node, 100),
        )
        .storage(5000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run long enough for processor to complete multiple cycles.
    for _ in 0..500 {
        spatial.tick(&mut universe);
    }

    let items_b = universe
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap();
    assert!(items_b > 0, "processor should have produced ITEM_B");

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Verify the restored universe matches state immediately, before running
    // forward. Localizes a snapshot-loss bug to "snapshot dropped items"
    // instead of conflating it with "snapshot was fine but execution
    // diverged after restore".
    let restored_items_b = restored
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(
        items_b, restored_items_b,
        "ITEM_B count must match immediately after roundtrip"
    );
    assert_eq!(universe.current_tick(), restored.current_tick());

    // Run both 200 more ticks.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig = universe
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
        .unwrap();
    let rest = restored
        .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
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
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();

    let research_type = ResearchTypeId(0);

    // Create factory with research contribution.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 30)
                .with_power_consumer(power_node, 100)
                .with_research(research_type, 10),
        )
        .build_for_world(&universe, world);

    let _seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run to accumulate research.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let research_before = universe.research_points(research_type);
    assert!(research_before > 0, "should have accumulated research");

    // Set a cap.
    universe.set_research_cap(research_type, 1000);

    // Roundtrip.
    let (restored, _restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(restored.research_points(research_type), research_before);
    assert_eq!(restored.research_cap(research_type), Some(1000));
}

// =========================================================================
// rkyv Serialization Size Sanity
// =========================================================================

#[test]
fn snapshot_serialization_produces_nonzero_bytes() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 60).with_power_consumer(power_node, 100))
        .storage(500, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    let snapshot = universe.snapshot();
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("serialization should succeed");

    assert!(
        bytes.len() > 100,
        "serialized snapshot should be non-trivial ({} bytes)",
        bytes.len()
    );

    // Deserialize and verify.
    let restored: UniverseSnapshot =
        rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
            .expect("deserialization should succeed");
    assert_eq!(restored.current_tick, universe.current_tick());
    assert_eq!(restored.segments.len(), 1);
}

// =========================================================================
// Long Deterministic Run After Roundtrip
// =========================================================================

#[test]
fn long_run_deterministic_after_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(50_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 4, 30).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 60)
                .with_power_consumer(power_node, 100),
        )
        .storage(5000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run to build up meaningful state.
    for _ in 0..300 {
        spatial.tick(&mut universe);
    }

    // Roundtrip via rkyv.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(universe.current_tick(), restored.current_tick());

    // Run both for 500 more ticks and verify exact match at every checkpoint.
    for tick in 0..500 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 100 == 99 {
            let orig = universe
                .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
                .unwrap();
            let rest = restored
                .storage_item_count(StorageRef::new(seg_id, StorageId::new(0)))
                .unwrap();
            assert_eq!(orig, rest, "divergence at tick {}", tick + 1);
        }
    }
}

// =========================================================================
// Emission Pending Survives Roundtrip (Priority 1)
// =========================================================================

/// A factory that completed its cycle but is output-blocked should retry
/// emission after snapshot restore, not lose its products.
#[test]
fn emission_pending_survives_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();

    // Use a slot limit of 1 so each storage slot holds exactly 1 item.
    // Storage has capacity=2 → holds 2 items max. Source produces 2 per cycle
    // → fills on the first cycle, then the factory is output-blocked.
    let cfg_tiny = slot_cfg(&mut universe, 1);
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 10).with_power_consumer(power_node, 100))
        .storage(2, cfg_tiny)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref = StorageRef::new(seg_id, StorageId::new(0));

    // Run enough ticks for the storage to fill and the factory to be output-blocked
    // with a completed cycle (emission_pending set).
    for _ in 0..30 {
        spatial.tick(&mut universe);
    }

    let items_before = universe.storage_item_count(sref).unwrap();
    assert_eq!(items_before, 2, "storage should be full");

    // Snapshot while factory is output-blocked.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Run both worlds 200 more ticks. They should stay identical.
    for tick in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 50 == 49 {
            let orig = universe.storage_item_count(sref).unwrap();
            let rest = restored.storage_item_count(sref).unwrap();
            assert_eq!(
                orig,
                rest,
                "emission_pending divergence at tick {}",
                tick + 1
            );
        }
    }
}

// =========================================================================
// Fluid Network Roundtrip (Priority 1)
// =========================================================================

/// Fluid network with passive source, tank, and consuming factory survives
/// roundtrip with pool level and factory output matching.
#[test]
fn fluid_network_roundtrip() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Factory with fluid input: vpc=100, tpc=10 → fills in 10 ticks.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 100, 500),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let fluid_net = universe.add_fluid_network(seg_id).unwrap();
    universe
        .add_passive_production_to_network(fluid_net, 500)
        .unwrap();
    universe.add_tank_capacity(fluid_net, 100_000).unwrap();
    universe.add_fluid_to_pool(fluid_net, 50_000).unwrap();

    let factory_ref = FactoryRef::new(seg_id, FactoryId::new(0));
    universe
        .attach_fluid_input_to_network(factory_ref, 0, fluid_net)
        .unwrap();

    // Run 200 ticks to produce items and consume fluid.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let sref = StorageRef::new(seg_id, StorageId::new(0));
    let items_before = universe.storage_item_count(sref).unwrap();
    assert!(items_before > 0, "factory should have produced items");

    let (pool_before, _cap) = universe.fluid_pool_level(fluid_net).unwrap();

    // Snapshot roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Verify pool level matches immediately.
    let (pool_restored, _) = restored.fluid_pool_level(fluid_net).unwrap();
    assert_eq!(pool_before, pool_restored, "pool level should match");

    // Run both 200 more ticks and compare.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig_items = universe.storage_item_count(sref).unwrap();
    let rest_items = restored.storage_item_count(sref).unwrap();
    assert_eq!(
        orig_items, rest_items,
        "fluid factory output should match after restore"
    );

    let (orig_pool, _) = universe.fluid_pool_level(fluid_net).unwrap();
    let (rest_pool, _) = restored.fluid_pool_level(fluid_net).unwrap();
    assert_eq!(
        orig_pool, rest_pool,
        "fluid pool level should match after restore"
    );
}

/// Per-slot generation sidecar (`Segment::fluid_network_generations`, #76)
/// survives a full save/load round trip with exact values, including for
/// slots that are currently free but have non-zero history.
#[test]
fn fluid_network_generation_sidecar_roundtrip() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let seg_id = {
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        spatial.add_segment(&mut universe, world, segment)
    }
    .unwrap();

    // Build up a non-trivial sidecar state:
    // - slot 0: reused twice → generation 2
    // - slot 1: allocated once → generation 0 (currently live)
    // - slot 2: allocated once, never reused → generation 0 (currently live)
    let net_0a = universe.add_fluid_network(seg_id).unwrap();
    let net_1 = universe.add_fluid_network(seg_id).unwrap();
    let net_2 = universe.add_fluid_network(seg_id).unwrap();
    universe.remove_fluid_network(net_0a).unwrap();
    let net_0b = universe.add_fluid_network(seg_id).unwrap();
    assert_eq!(net_0b.local, net_0a.local);
    universe.remove_fluid_network(net_0b).unwrap();
    let net_0c = universe.add_fluid_network(seg_id).unwrap();
    assert_eq!(net_0c.local, net_0a.local);
    assert_eq!(universe.fluid_network_generation(net_0c), Some(2));
    assert_eq!(universe.fluid_network_generation(net_1), Some(0));
    assert_eq!(universe.fluid_network_generation(net_2), Some(0));

    let (restored, _restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(restored.fluid_network_generation(net_0c), Some(2));
    assert_eq!(restored.fluid_network_generation(net_1), Some(0));
    assert_eq!(restored.fluid_network_generation(net_2), Some(0));
}

// =========================================================================
// Fluid Brownout Roundtrip (Priority 1)
// =========================================================================

/// Snapshot during pool draining — pool continues draining identically.
#[test]
fn fluid_brownout_roundtrip() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Factory consumes vpc=200 per cycle of 10 ticks = 20 mB/tick drain > 10 mB/tick source.
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 500),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Small passive source (10 mB/tick) with large consumption.
    let fluid_net = universe.add_fluid_network(seg_id).unwrap();
    universe
        .add_passive_production_to_network(fluid_net, 10)
        .unwrap();
    universe.add_tank_capacity(fluid_net, 10_000).unwrap();
    universe.add_fluid_to_pool(fluid_net, 5_000).unwrap();

    let factory_ref = FactoryRef::new(seg_id, FactoryId::new(0));
    universe
        .attach_fluid_input_to_network(factory_ref, 0, fluid_net)
        .unwrap();

    // Run until pool is draining.
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    // Snapshot during pool drain.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Run both 300 more ticks (pool may empty, satisfaction drops).
    for tick in 0..300 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 100 == 99 {
            let sref = StorageRef::new(seg_id, StorageId::new(0));
            let orig = universe.storage_item_count(sref).unwrap();
            let rest = restored.storage_item_count(sref).unwrap();
            assert_eq!(orig, rest, "fluid brownout divergence at tick {}", tick + 1);
        }
    }
}

// =========================================================================
// Router Round-Robin State Roundtrip (Priority 1)
// =========================================================================

/// 1:2 splitter with non-zero round-robin index at snapshot time.
/// Distribution pattern continues correctly after restore.
#[test]
fn router_round_robin_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Source → Router (splitter) → Storage A, Storage B
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(power_node, 100))
        .storage(5000, cfg) // Storage 0
        .storage(5000, cfg) // Storage 1
        .splitter(
            Endpoint::factory(0),
            0,
            [Endpoint::storage(0), Endpoint::storage(1)],
        )
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref0 = StorageRef::new(seg_id, StorageId::new(0));
    let sref1 = StorageRef::new(seg_id, StorageId::new(1));

    // Run 200 ticks so router has distributed items unevenly
    // (round-robin index is non-zero).
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let s0_before = universe.storage_item_count(sref0).unwrap();
    let s1_before = universe.storage_item_count(sref1).unwrap();
    assert!(
        s0_before + s1_before > 0,
        "router should have distributed items"
    );
    // RR distribution should land items in BOTH outputs by tick 200 (otherwise
    // we wouldn't actually be testing a non-zero round-robin index).
    assert!(
        s0_before > 0 && s1_before > 0,
        "Both RR outputs should have items so the round-robin index is \
         non-trivially non-zero: s0={s0_before}, s1={s1_before}"
    );

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Verify items in each storage match immediately after restore (before
    // running forward). Localizes snapshot-loss bugs.
    assert_eq!(
        s0_before,
        restored.storage_item_count(sref0).unwrap(),
        "Storage 0 item count must match immediately after roundtrip"
    );
    assert_eq!(
        s1_before,
        restored.storage_item_count(sref1).unwrap(),
        "Storage 1 item count must match immediately after roundtrip"
    );

    // Run both 300 more ticks.
    for tick in 0..300 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 100 == 99 {
            let orig0 = universe.storage_item_count(sref0).unwrap();
            let rest0 = restored.storage_item_count(sref0).unwrap();
            let orig1 = universe.storage_item_count(sref1).unwrap();
            let rest1 = restored.storage_item_count(sref1).unwrap();
            assert_eq!(
                orig0,
                rest0,
                "router RR divergence (storage 0) at tick {}",
                tick + 1
            );
            assert_eq!(
                orig1,
                rest1,
                "router RR divergence (storage 1) at tick {}",
                tick + 1
            );
        }
    }
}

// =========================================================================
// Energy Buffer Roundtrip (Priority 2)
// =========================================================================

/// Energy buffer with partial charge survives roundtrip.
#[test]
fn energy_buffer_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();

    // Add an energy buffer with large capacity, attach to power node.
    let buffer_id = universe.world_mut(world).unwrap().add_energy_buffer(50_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_energy_buffer(buffer_id, power_node)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Factory consumes some power, leaving surplus to charge the buffer.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30).with_power_consumer(power_node, 100))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run to charge the buffer.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let charge_before = universe
        .world(world)
        .and_then(|w| w.energy_buffer_charge(buffer_id))
        .unwrap();
    assert!(charge_before > 0, "buffer should have charged");

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    let charge_restored = restored
        .world(world)
        .and_then(|w| w.energy_buffer_charge(buffer_id))
        .unwrap();
    assert_eq!(
        charge_before, charge_restored,
        "buffer charge should match after roundtrip"
    );

    // Run both 200 more ticks.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig_charge = universe
        .world(world)
        .and_then(|w| w.energy_buffer_charge(buffer_id))
        .unwrap();
    let rest_charge = restored
        .world(world)
        .and_then(|w| w.energy_buffer_charge(buffer_id))
        .unwrap();
    assert_eq!(
        orig_charge, rest_charge,
        "buffer charge should track identically"
    );
}

// =========================================================================
// Cyclic Generator Roundtrip (Priority 2)
// =========================================================================

/// Solar-style cyclic generator position survives roundtrip.
#[test]
fn cyclic_generator_roundtrip() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();

    // Day/night cycle: 100 ticks, ramp at 10-20 and 80-90.
    let solar = PowerCycle::solar(100, 10, 20, 80, 90, 5);
    let cycle_id = universe
        .world_mut(power_node.world)
        .unwrap()
        .add_power_cycle(solar);

    // Add cyclic generator (peak 5000).
    universe
        .world_mut(power_node.world)
        .unwrap()
        .add_cyclic_generator(power_node, cycle_id, 5000)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Factory consuming power from cyclic network.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30).with_power_consumer(power_node, 100))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref = StorageRef::new(seg_id, StorageId::new(0));

    // Run to mid-cycle (tick 55 = in the "day" plateau).
    for _ in 0..55 {
        spatial.tick(&mut universe);
    }

    // Capture state at snapshot time so we can verify the restore preserved
    // it directly (rather than only catching corruption via post-restore
    // divergence after running both forward).
    let items_before = universe.storage_item_count(sref).unwrap();

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);
    assert_eq!(universe.current_tick(), restored.current_tick());
    assert_eq!(
        items_before,
        restored.storage_item_count(sref).unwrap(),
        "Storage item count must match immediately after roundtrip — \
         snapshot must preserve mid-cycle generator state and resulting \
         production output exactly"
    );

    // Run both through a full day/night cycle and compare.
    for tick in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 50 == 49 {
            let orig = universe.storage_item_count(sref).unwrap();
            let rest = restored.storage_item_count(sref).unwrap();
            assert_eq!(
                orig,
                rest,
                "cyclic generator divergence at tick {}",
                tick + 1
            );
        }
    }
}

// =========================================================================
// Active Power Buffer Roundtrip (Priority 2)
// =========================================================================

/// Active power buffer with charge_rate continues charging identically.
#[test]
fn active_power_buffer_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();

    // Active buffer: capacity=10000, charge_rate=100.
    let buffer_id = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10_000, 100);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_active_power_buffer(buffer_id, power_node)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30).with_power_consumer(power_node, 100))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run to partially charge the buffer.
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    let charge_before = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buffer_id))
        .unwrap();
    assert!(charge_before > 0, "active buffer should have charged");

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    let charge_restored = restored
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buffer_id))
        .unwrap();
    assert_eq!(
        charge_before, charge_restored,
        "active buffer charge should match"
    );

    // Run both 200 more ticks.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buffer_id))
        .unwrap();
    let rest = restored
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buffer_id))
        .unwrap();
    assert_eq!(
        orig, rest,
        "active buffer should charge identically after restore"
    );
}

// =========================================================================
// Passive Consumer Roundtrip (Priority 2)
// =========================================================================

/// Passive consumer drain continues correctly after roundtrip.
#[test]
fn passive_consumer_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();

    // Passive consumer draining 5000 from a 10000 generator → 50% satisfaction.
    let consumer_id = universe
        .world_mut(world)
        .unwrap()
        .add_passive_consumer(5_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_consumer(consumer_id, power_node)
        .unwrap();

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Factory on the same network.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30).with_power_consumer(power_node, 5_000))
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref = StorageRef::new(seg_id, StorageId::new(0));

    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Run both 200 more ticks.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig = universe.storage_item_count(sref).unwrap();
    let rest = restored.storage_item_count(sref).unwrap();
    assert_eq!(
        orig, rest,
        "passive consumer power sharing should be identical"
    );
}

// =========================================================================
// Storage LIFO Roundtrip (Priority 2)
// =========================================================================

/// LIFO storage drain order is preserved across roundtrip.
#[test]
fn storage_lifo_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Source → LIFO storage.
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(power_node, 100))
        .storage_with_mode(1000, cfg, StorageMode::Lifo)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref = StorageRef::new(seg_id, StorageId::new(0));

    // Fill some items.
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    let items_before = universe.storage_item_count(sref).unwrap();
    assert!(items_before > 0, "LIFO storage should have items");

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    let items_restored = restored.storage_item_count(sref).unwrap();
    assert_eq!(
        items_before, items_restored,
        "LIFO storage item count should match"
    );

    // Run both 200 more ticks.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    let orig = universe.storage_item_count(sref).unwrap();
    let rest = restored.storage_item_count(sref).unwrap();
    assert_eq!(
        orig, rest,
        "LIFO storage should produce identically after restore"
    );
}

// =========================================================================
// Belt Sleep/Wake State Roundtrip (Priority 2)
// =========================================================================

/// Belt sleep/wake scheduling survives roundtrip — sleeping belts wake
/// at the correct future tick.
#[test]
fn belt_sleep_wake_roundtrip() {
    let (mut universe, world, power_node, _network) = setup_powered_world(10_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Source → Processor → Storage, with belts that will alternate
    // between active (items flowing) and sleeping (idle).
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 30).with_power_consumer(power_node, 100))
        .factory(
            FactoryBuilder::processor(vec![(ITEM_A, 1)], vec![(ITEM_B, 1)], 60)
                .with_power_consumer(power_node, 100),
        )
        .storage(5000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let sref = StorageRef::new(seg_id, StorageId::new(0));

    // Run to establish sleep/wake patterns.
    for _ in 0..150 {
        spatial.tick(&mut universe);
    }

    // Roundtrip.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Run both 500 more ticks — belt wake scheduling must match exactly.
    for tick in 0..500 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);

        if tick % 100 == 99 {
            let orig = universe.storage_item_count(sref).unwrap();
            let rest = restored.storage_item_count(sref).unwrap();
            assert_eq!(
                orig,
                rest,
                "belt sleep/wake divergence at tick {}",
                tick + 1
            );
        }
    }
}

// =========================================================================
// Strong round-trip: per-Segment equality (issue #70)
// =========================================================================

/// Assert that two worlds are equivalent on every observable axis that affects
/// simulation: current tick, segment set, and per-segment core state via the
/// existing `Segment: PartialEq` impl (which skips derived caches).
fn assert_worlds_eq(a: &Universe, b: &Universe, context: &str) {
    assert_eq!(
        a.current_tick(),
        b.current_tick(),
        "{}: current_tick mismatch",
        context
    );
    assert_eq!(
        a.segment_count(),
        b.segment_count(),
        "{}: segment_count mismatch",
        context
    );

    let a_ids: Vec<_> = a.segment_ids().collect();
    let b_ids: Vec<_> = b.segment_ids().collect();
    assert_eq!(a_ids, b_ids, "{}: segment id sets differ", context);

    for id in a_ids {
        let a_seg = a.segment(id).expect("segment missing in a");
        let b_seg = b.segment(id).expect("segment missing in b");
        let a_lock = a_seg.lock().unwrap();
        let b_lock = b_seg.lock().unwrap();
        let diffs = a_lock.eq_diff(&b_lock);
        assert!(
            diffs.is_empty(),
            "{}: segment {:?} differs in fields: {:?}",
            context,
            id,
            diffs
        );
    }
}

/// Build a reasonably non-trivial universe: two segments, factories, storages,
/// power consumers, and a fluid network on one segment. Used as the substrate
/// for strong round-trip tests.
fn build_rich_world() -> (Universe, SpatialSim) {
    let (mut universe, world, power_node, _network) = setup_powered_world(100_000);
    let mut spatial = SpatialSim::new();
    let cfg = slot_cfg(&mut universe, u16::MAX);

    let seg1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 3, 40).with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::source(ITEM_B, 2, 50).with_power_consumer(power_node, 120))
        .storage(5000, cfg)
        .storage(5000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);
    spatial.add_segment(&mut universe, world, seg1).unwrap();

    let seg2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 20).with_power_consumer(power_node, 80))
        .storage(3000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    spatial.add_segment(&mut universe, world, seg2).unwrap();

    for _ in 0..200 {
        spatial.tick(&mut universe);
    }
    (universe, spatial)
}

#[test]
fn strong_roundtrip_segment_equality() {
    // Bitwise round-trip: snapshot → rkyv bytes → from_snapshot must produce
    // a universe whose segments are equal (per `Segment: PartialEq`) to the
    // original live universe. Any subsystem whose state is mutated by `run()`
    // but excluded from the snapshot would surface as a diff here.
    let (universe, spatial) = build_rich_world();
    let (restored, restored_spatial) = snapshot_roundtrip(&universe, &spatial);
    assert_worlds_eq(&universe, &restored, "in-memory snapshot round-trip");

    // Tick both forward and re-check for divergence.
    let mut universe = universe;
    let mut spatial = spatial;
    let mut restored = restored;
    let mut restored_spatial = restored_spatial;
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }
    assert_worlds_eq(&universe, &restored, "after 200 ticks post round-trip");
}

/// Build a universe that exercises drone logistics state: supplier + demander
/// segments sharing a drone network, with the supplier seeded with stock and
/// ticked far enough that drones are in flight and `pending_requests` /
/// `reserved_incoming` / `SupplierCache.entries` / `flight_arrays` all hold
/// non-trivial state at snapshot time.
fn build_rich_drone_world() -> (Universe, SpatialSim) {
    use factory_spatial_types::GlobalPosition;
    use factory_types::SegmentId;

    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Independent power network per segment (matches the drone/snapshot.rs
    // layout used by drone_mid_flight_roundtrip).
    let power_node_0 = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let power_net_0 = universe.network_for_node(power_node_0).unwrap();
    let gen_0 = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node_0.world)
        .unwrap()
        .attach_passive_generator(gen_0, power_node_0)
        .unwrap();

    let power_node_1 = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let power_net_1 = universe.network_for_node(power_node_1).unwrap();
    let gen_1 = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node_1.world)
        .unwrap()
        .attach_passive_generator(gen_1, power_node_1)
        .unwrap();

    let drone_network = spatial.add_drone_network();

    let supplier = super::super::common::build_drone_supplier_segment(
        SegmentId::new(0, 0),
        power_node_0,
        power_net_0,
        drone_network,
        ITEM_A,
        GlobalPosition::at_origin(0, 0),
        40,
        cfg,
    );
    spatial.add_segment(&mut universe, world, supplier).unwrap();

    let demander = super::super::common::build_drone_demander_segment(
        SegmentId::new(1, 0),
        power_net_1,
        drone_network,
        ITEM_A,
        GlobalPosition::at_origin(50, 0),
        cfg,
    );
    spatial.add_segment(&mut universe, world, demander).unwrap();

    // Tick past CAPACITY_BROADCAST_INTERVAL + scheduling + first flights so
    // the snapshot captures a system with populated `SupplierCache.entries`,
    // live `pending_requests`, non-zero `reserved_incoming`, and in-flight
    // drones in `flight_arrays`.
    for _ in 0..50 {
        spatial.tick(&mut universe);
    }
    (universe, spatial)
}

#[test]
fn strong_roundtrip_drone_state() {
    // Ensures the save/load round-trip covers drone-network and station
    // state that was previously lost (pending_requests was Skip'd, and
    // SupplierCache.entries was Skip'd). Segment::eq compares DroneQueues
    // and SegmentDroneState in full, so any regression in their
    // serialization surfaces here.
    let (universe, spatial) = build_rich_drone_world();
    let (restored, restored_spatial) = snapshot_roundtrip(&universe, &spatial);
    assert_worlds_eq(&universe, &restored, "in-memory drone round-trip");

    let mut universe = universe;
    let mut spatial = spatial;
    let mut restored = restored;
    let mut restored_spatial = restored_spatial;
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }
    assert_worlds_eq(
        &universe,
        &restored,
        "drone universe after 200 ticks post round-trip",
    );
}

// =========================================================================
// to_save_bytes / from_save_bytes round-trip (issue #70)
// =========================================================================

#[test]
fn save_bytes_roundtrip() {
    let (universe, spatial) = build_rich_world();

    let blob = spatial
        .to_save_bytes(&universe)
        .expect("to_save_bytes failed");
    assert!(!blob.is_empty(), "save blob should be non-empty");

    let (reloaded, _reloaded_spatial) =
        SpatialSim::from_save_bytes(&blob).expect("from_save_bytes failed");
    assert_worlds_eq(&universe, &reloaded, "save blob round-trip");
}

#[test]
fn save_bytes_two_clients_determinism() {
    let (universe, spatial) = build_rich_world();
    let blob = spatial.to_save_bytes(&universe).unwrap();

    let (mut a, mut a_spatial) = SpatialSim::from_save_bytes(&blob).unwrap();
    let (mut b, mut b_spatial) = SpatialSim::from_save_bytes(&blob).unwrap();

    for _ in 0..200 {
        a_spatial.tick(&mut a);
        b_spatial.tick(&mut b);
    }

    assert_worlds_eq(&a, &b, "two worlds loaded from same blob, ticked 200");
}

#[test]
fn save_bytes_rejects_bad_magic() {
    use factory_core::world::SaveError;

    match SpatialSim::from_save_bytes(b"NOTASAVEnope\x00\x00\x00\x00") {
        Err(SaveError::BadMagic) => {}
        other => panic!("expected BadMagic, got {:?}", other.err()),
    }
}

#[test]
fn save_bytes_rejects_short_blob() {
    use factory_core::world::SaveError;

    // Too short to even contain the magic + version header.
    match SpatialSim::from_save_bytes(b"short") {
        Err(SaveError::BadMagic) => {}
        other => panic!("expected BadMagic for short blob, got {:?}", other.err()),
    }
}

#[test]
fn save_bytes_rejects_version_mismatch() {
    use factory_core::world::{SAVE_MAGIC, SAVE_VERSION, SaveError};

    let mut blob = Vec::new();
    blob.extend_from_slice(SAVE_MAGIC);
    blob.extend_from_slice(&SAVE_VERSION.wrapping_add(999).to_le_bytes());
    // Gzip body not reached — version check fails first.
    blob.extend_from_slice(&[0u8; 16]);

    match SpatialSim::from_save_bytes(&blob) {
        Err(SaveError::VersionMismatch { found, expected }) => {
            assert_eq!(expected, SAVE_VERSION);
            assert_eq!(found, SAVE_VERSION.wrapping_add(999));
        }
        other => panic!("expected VersionMismatch, got {:?}", other.err()),
    }
}

#[test]
fn save_bytes_rejects_truncated_gzip() {
    use factory_core::world::SaveError;

    // Valid header, then a few bytes of junk gzip body. Gzip decode should
    // fail with SaveError::Io (which, for this API, means "malformed
    // compressed payload" — the API does not touch the filesystem).
    let (universe, spatial) = build_rich_world();
    let mut blob = spatial.to_save_bytes(&universe).unwrap();
    let header_len = 8 + 4;
    blob.truncate(header_len + 4);

    match SpatialSim::from_save_bytes(&blob).err() {
        Some(SaveError::Io(_)) => {}
        other => panic!("expected Io for truncated gzip, got {:?}", other),
    }
}

// =========================================================================
// Multi-World Snapshot
// =========================================================================
//
// gh #93: snapshot/save-load works across N worlds. Each world has its own
// power graph; the universe-scoped reverse index `segment_to_world` is the
// only thing that ties segments back to their world.

/// Builds a 2-world universe, each world with its own powered source factory
/// and storage. Returns the universe plus per-world segment ids and storage
/// refs so callers can compare across the roundtrip.
fn build_two_world_universe() -> (
    Universe,
    SpatialSim,
    factory_types::WorldId,
    factory_types::WorldId,
    factory_types::SegmentId,
    factory_types::SegmentId,
    StorageRef,
    StorageRef,
) {
    use factory_spatial_types::WorldCoords;

    let (mut universe, world, node_a, _net_a) = setup_powered_world(50_000);
    let mut spatial = SpatialSim::new();
    let world_a = world;
    let world_b = universe.add_world(WorldCoords::default());
    let (node_b, _net_b) =
        super::super::common::add_power_network_in(&mut universe, world_b, 50_000);

    let cfg = slot_cfg(&mut universe, u16::MAX);

    let seg_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 30).with_power_consumer(node_a, 100))
        .storage(2000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_a);
    let seg_a_id = spatial.add_segment(&mut universe, world_a, seg_a).unwrap();

    let seg_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 4, 30).with_power_consumer(node_b, 100))
        .storage(2000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_b);
    let seg_b_id = spatial.add_segment(&mut universe, world_b, seg_b).unwrap();

    let store_a = StorageRef::new(seg_a_id, StorageId::new(0));
    let store_b = StorageRef::new(seg_b_id, StorageId::new(0));

    (
        universe, spatial, world_a, world_b, seg_a_id, seg_b_id, store_a, store_b,
    )
}

/// Replaces the previous `snapshot_panics_on_multi_world`. A 2-world universe
/// must survive snapshot → rkyv → from_snapshot with byte-equal `state_hash`
/// and preserved per-world topology (`segment_to_world`, world coords,
/// per-world power networks).
#[test]
fn snapshot_round_trips_multi_world() {
    let (mut universe, mut spatial, world_a, world_b, seg_a_id, seg_b_id, store_a, store_b) =
        build_two_world_universe();

    // Run a bit so each world has nontrivial production state.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let items_a = universe.storage_item_count(store_a).unwrap();
    let items_b = universe.storage_item_count(store_b).unwrap();
    assert!(items_a > 0, "world A should have produced items");
    assert!(items_b > 0, "world B should have produced items");

    let hash_before = spatial.state_hash(&universe);
    let (restored, restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    assert_eq!(
        restored_spatial.state_hash(&restored),
        hash_before,
        "state_hash must be invariant across snapshot round-trip"
    );

    // Topology assertions — `segment_to_world` is the structural piece this
    // phase is fixing.
    assert_eq!(restored.world_for_segment(seg_a_id), Some(world_a));
    assert_eq!(restored.world_for_segment(seg_b_id), Some(world_b));
    assert_eq!(restored.worlds().count(), 2);

    // Storage state survived intact.
    assert_eq!(restored.storage_item_count(store_a).unwrap(), items_a);
    assert_eq!(restored.storage_item_count(store_b).unwrap(), items_b);
}

/// Per-world `state_hash` determinism (gh #67, gh #93): two
/// identically-constructed 2-world universes — one sequential, one
/// parallel — must produce byte-identical per-world hashes at every
/// tick. Also asserts that the two worlds within a universe hash to
/// different values once they've each produced state, which catches a
/// "we hashed the wrong world's snapshot" bug, and that an unknown
/// `WorldId` returns `None`.
#[test]
fn world_state_hash_per_world_determinism() {
    use factory_spatial_types::WorldCoords;

    fn build(
        thread_count: usize,
    ) -> (
        Universe,
        SpatialSim,
        factory_types::WorldId,
        factory_types::WorldId,
    ) {
        let mut universe = Universe::new_with_threads(thread_count);
        let mut spatial = SpatialSim::new();
        let world_a = universe.add_world(WorldCoords::default());
        let (node_a, _) =
            super::super::common::add_power_network_in(&mut universe, world_a, 50_000);
        let world_b = universe.add_world(WorldCoords::default());
        let (node_b, _) =
            super::super::common::add_power_network_in(&mut universe, world_b, 50_000);

        let cfg = slot_cfg(&mut universe, u16::MAX);

        let seg_a = SegmentBuilder::new()
            .factory(FactoryBuilder::source(ITEM_A, 2, 30).with_power_consumer(node_a, 100))
            .storage(2000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world_a);
        spatial.add_segment(&mut universe, world_a, seg_a).unwrap();

        let seg_b = SegmentBuilder::new()
            .factory(FactoryBuilder::source(ITEM_B, 4, 30).with_power_consumer(node_b, 100))
            .storage(2000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world_b);
        spatial.add_segment(&mut universe, world_b, seg_b).unwrap();

        (universe, spatial, world_a, world_b)
    }

    let (mut seq, mut seq_spatial, seq_a, seq_b) = build(1);
    let (mut par, mut par_spatial, par_a, par_b) = build(4);

    // Worlds get the same ids in both universes since they're allocated
    // in the same order; relying on that to compare hashes by id.
    assert_eq!(seq_a, par_a);
    assert_eq!(seq_b, par_b);

    // Initial per-world hashes must match across thread counts.
    assert_eq!(seq.world_state_hash(seq_a), par.world_state_hash(par_a));
    assert_eq!(seq.world_state_hash(seq_b), par.world_state_hash(par_b));

    // Unknown world id returns None.
    assert!(seq.world_state_hash(factory_types::WorldId(999)).is_none());

    let tick_count = 500;
    for tick in 0..tick_count {
        seq_spatial.tick(&mut seq);
        par_spatial.tick(&mut par);
        assert_eq!(
            seq.world_state_hash(seq_a),
            par.world_state_hash(par_a),
            "world A state_hash diverged at tick {tick}"
        );
        assert_eq!(
            seq.world_state_hash(seq_b),
            par.world_state_hash(par_b),
            "world B state_hash diverged at tick {tick}"
        );
    }

    // After both worlds have run with different recipes (ITEM_A vs
    // ITEM_B), their per-world hashes must differ — sanity check that
    // we're not accidentally hashing the same world twice.
    assert_ne!(
        seq.world_state_hash(seq_a),
        seq.world_state_hash(seq_b),
        "world A and B hashed identically — likely hashing the wrong world's snapshot"
    );
}

/// Coverage check (gh #93 review): `World::state_hash` must observe
/// segment-local state, not just the per-world power topology. Builds
/// two worlds whose power state is byte-identical (same generator
/// power, same consumer count and draw, same node-graph shape) but
/// whose segment recipes differ. A power-only hash would tie the two
/// worlds; a proper per-world hash distinguishes them.
#[test]
fn world_state_hash_observes_segment_state() {
    use factory_spatial_types::WorldCoords;

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world_a = universe.add_world(WorldCoords::default());
    let (node_a, _) = super::super::common::add_power_network_in(&mut universe, world_a, 50_000);
    let world_b = universe.add_world(WorldCoords::default());
    let (node_b, _) = super::super::common::add_power_network_in(&mut universe, world_b, 50_000);

    let cfg = slot_cfg(&mut universe, u16::MAX);

    // Identical structure (same recipe duration, same power draw),
    // different *item type* — that delta lives in segment state, not
    // in any per-world power field.
    let seg_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 30).with_power_consumer(node_a, 100))
        .storage(2000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_a);
    spatial.add_segment(&mut universe, world_a, seg_a).unwrap();

    let seg_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 2, 30).with_power_consumer(node_b, 100))
        .storage(2000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world_b);
    spatial.add_segment(&mut universe, world_b, seg_b).unwrap();

    assert_ne!(
        universe.world_state_hash(world_a),
        universe.world_state_hash(world_b),
        "world_state_hash collapsed two worlds whose only difference is segment-local recipe \
         — segment state is missing from the hash"
    );

    // Tick a few times so the factories produce items into storage.
    // After production, the storage contents differ — also segment
    // state — so the hashes must continue to diverge as state evolves.
    for _ in 0..50 {
        spatial.tick(&mut universe);
    }
    assert_ne!(
        universe.world_state_hash(world_a),
        universe.world_state_hash(world_b),
        "world_state_hash collapsed two worlds whose storage contents differ"
    );
}

/// Determinism: a 2-world universe and a snapshot-restored copy must produce
/// byte-identical state when run forward an equal number of ticks.
#[test]
fn snapshot_multi_world_determinism() {
    let (mut universe, mut spatial, _world_a, _world_b, _seg_a_id, _seg_b_id, store_a, store_b) =
        build_two_world_universe();

    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
        assert_eq!(
            spatial.state_hash(&universe),
            restored_spatial.state_hash(&restored),
            "multi-world state diverged after restore at tick {}",
            universe.current_tick()
        );
    }

    assert_eq!(
        universe.storage_item_count(store_a).unwrap(),
        restored.storage_item_count(store_a).unwrap()
    );
    assert_eq!(
        universe.storage_item_count(store_b).unwrap(),
        restored.storage_item_count(store_b).unwrap()
    );
}
