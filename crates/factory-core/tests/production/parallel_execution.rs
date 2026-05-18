//! Integration test for parallel segment execution.
//!
//! Tests that two identical segments running in parallel produce
//! identical results per tick (deterministic execution).
//!
//! Both segments share the same power network (with 2x capacity)
//! to test parallel power distribution.

use super::super::common::{
    BeltOrderChecker, ITEM_A, ITEM_B, ITEM_C, add_power_network_in,
    build_dual_source_dual_processor_segment, run_checked_multi,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{PowerNodeRef, SlotLimitConfigId, StorageId, StorageRef, WorldId};

// Factory timing
const CYCLE_TICKS: u16 = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Helper to build the production segment with shared constants.
fn build_production_segment(
    power_node_id: PowerNodeRef,
    cfg: SlotLimitConfigId,
    universe: &Universe,
    world: WorldId,
) -> factory_core::world::segment::Segment {
    build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        power_node_id,
        cfg,
        universe,
        world,
    )
}

#[test]
fn parallel_segments_produce_identical_results_per_tick() {
    let mut universe = Universe::new_with_threads(2);
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());

    // Create shared power node (8 factories total across 2 segments at 100 energy each = 800 J/tick)
    let (power_node_id, network_id) =
        add_power_network_in(&mut universe, world, ENERGY_PER_TICK * 8);
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create two identical segments
    let segment_0 = build_production_segment(power_node_id, cfg, &universe, world);
    let segment_1 = build_production_segment(power_node_id, cfg, &universe, world);

    let seg_0_id = spatial
        .add_segment(&mut universe, world, segment_0)
        .unwrap();
    let seg_1_id = spatial
        .add_segment(&mut universe, world, segment_1)
        .unwrap();

    // Run 100 ticks, verifying per-tick equivalence
    let mut checker = BeltOrderChecker::from_world(&universe, &[seg_0_id, seg_1_id]);
    for tick in 0..100 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        // Get storage item counts for both segments
        let storage_0 = universe
            .storage_item_count(StorageRef::new(seg_0_id, StorageId::new(0)))
            .unwrap();
        let storage_1 = universe
            .storage_item_count(StorageRef::new(seg_1_id, StorageId::new(0)))
            .unwrap();

        assert_eq!(
            storage_0, storage_1,
            "Segments diverged at tick {}: segment 0 has {} items, segment 1 has {} items",
            tick, storage_0, storage_1
        );
    }

    // Verify power satisfaction
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE,
        "Power network should have 100% satisfaction"
    );

    // Verify final state has production
    let final_storage = universe
        .storage_item_count(StorageRef::new(seg_0_id, StorageId::new(0)))
        .unwrap();
    assert!(
        final_storage > 0,
        "Segments should have produced items, got {}",
        final_storage
    );
}

#[test]
fn parallel_execution_matches_sequential() {
    // Run the same scenario sequentially and in parallel, verify same results

    // Sequential run
    let mut world_seq = Universe::new_sequential();
    let mut spatial_seq = SpatialSim::new();
    let world_seq_id = world_seq.add_world(factory_spatial_types::WorldCoords::default());
    let (power_node_seq, _network_id_seq) =
        add_power_network_in(&mut world_seq, world_seq_id, ENERGY_PER_TICK * 8);
    let cfg_seq = world_seq.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_0_seq = build_production_segment(power_node_seq, cfg_seq, &world_seq, world_seq_id);
    let seg_0_id_seq = spatial_seq
        .add_segment(&mut world_seq, world_seq_id, segment_0_seq)
        .unwrap();
    let segment_1_seq = build_production_segment(power_node_seq, cfg_seq, &world_seq, world_seq_id);
    let seg_1_id_seq = spatial_seq
        .add_segment(&mut world_seq, world_seq_id, segment_1_seq)
        .unwrap();

    run_checked_multi(
        &mut world_seq,
        &mut spatial_seq,
        &[seg_0_id_seq, seg_1_id_seq],
        100,
    );

    let seq_storage_0 = world_seq
        .storage_item_count(StorageRef::new(seg_0_id_seq, StorageId::new(0)))
        .unwrap();
    let seq_storage_1 = world_seq
        .storage_item_count(StorageRef::new(seg_1_id_seq, StorageId::new(0)))
        .unwrap();

    // Parallel run
    let mut world_par = Universe::new_with_threads(2);
    let mut spatial_par = SpatialSim::new();
    let world_par_id = world_par.add_world(factory_spatial_types::WorldCoords::default());
    let (power_node_par, _network_id_par) =
        add_power_network_in(&mut world_par, world_par_id, ENERGY_PER_TICK * 8);
    let cfg_par = world_par.add_slot_limit_config(SlotLimitConfig::unlimited());
    let segment_0_par = build_production_segment(power_node_par, cfg_par, &world_par, world_par_id);
    let seg_0_id_par = spatial_par
        .add_segment(&mut world_par, world_par_id, segment_0_par)
        .unwrap();
    let segment_1_par = build_production_segment(power_node_par, cfg_par, &world_par, world_par_id);
    let seg_1_id_par = spatial_par
        .add_segment(&mut world_par, world_par_id, segment_1_par)
        .unwrap();

    run_checked_multi(
        &mut world_par,
        &mut spatial_par,
        &[seg_0_id_par, seg_1_id_par],
        100,
    );

    let par_storage_0 = world_par
        .storage_item_count(StorageRef::new(seg_0_id_par, StorageId::new(0)))
        .unwrap();
    let par_storage_1 = world_par
        .storage_item_count(StorageRef::new(seg_1_id_par, StorageId::new(0)))
        .unwrap();

    // Compare results
    assert_eq!(
        seq_storage_0, par_storage_0,
        "Segment 0: sequential {} vs parallel {}",
        seq_storage_0, par_storage_0
    );
    assert_eq!(
        seq_storage_1, par_storage_1,
        "Segment 1: sequential {} vs parallel {}",
        seq_storage_1, par_storage_1
    );
}
