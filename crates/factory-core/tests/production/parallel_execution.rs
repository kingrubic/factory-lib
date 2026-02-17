//! Integration test for parallel segment execution.
//!
//! Tests that two identical segments running in parallel produce
//! identical results per tick (deterministic execution).
//!
//! Both segments share the same power network (with 2x capacity)
//! to test parallel power distribution.

use super::super::common::{
    BeltOrderChecker, ITEM_A, ITEM_B, ITEM_C, add_power_network,
    build_dual_source_dual_processor_segment, run_checked_multi,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::world::World;
use factory_types::{PowerNodeId, SlotLimitConfigId, StorageId, StorageRef};

// Factory timing
const CYCLE_TICKS: u64 = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Helper to build the production segment with shared constants.
fn build_production_segment(
    power_node_id: PowerNodeId,
    cfg: SlotLimitConfigId,
    world: &World,
) -> factory_core::world::segment::Segment {
    build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        power_node_id,
        cfg,
        world,
    )
}

#[test]
fn parallel_segments_produce_identical_results_per_tick() {
    let mut world = World::new_with_threads(2);

    // Create shared power node (8 factories total across 2 segments at 100 energy each = 800 J/tick)
    let (power_node_id, network_id) = add_power_network(&mut world, ENERGY_PER_TICK * 8);
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create two identical segments
    let segment_0 = build_production_segment(power_node_id, cfg, &world);
    let segment_1 = build_production_segment(power_node_id, cfg, &world);

    let seg_0_id = world.add_segment(segment_0).unwrap();
    let seg_1_id = world.add_segment(segment_1).unwrap();

    // Verify wave count - independent segments should be in wave 0
    assert_eq!(
        world.wave_count(),
        1,
        "Independent segments should all be in a single wave"
    );

    // Run 100 ticks, verifying per-tick equivalence
    let mut checker = BeltOrderChecker::from_world(&world, &[seg_0_id, seg_1_id]);
    for tick in 0..100 {
        world.run();
        checker.verify_world(&world);

        // Get storage item counts for both segments
        let storage_0 = world
            .storage_item_count(StorageRef::new(seg_0_id, StorageId::new(0, 0)))
            .unwrap();
        let storage_1 = world
            .storage_item_count(StorageRef::new(seg_1_id, StorageId::new(0, 0)))
            .unwrap();

        assert_eq!(
            storage_0, storage_1,
            "Segments diverged at tick {}: segment 0 has {} items, segment 1 has {} items",
            tick, storage_0, storage_1
        );
    }

    // Verify power satisfaction
    assert_eq!(
        world.power_satisfaction(network_id),
        POWER_SCALE,
        "Power network should have 100% satisfaction"
    );

    // Verify final state has production
    let final_storage = world
        .storage_item_count(StorageRef::new(seg_0_id, StorageId::new(0, 0)))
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
    let mut world_seq = World::new_sequential();
    let (power_node_seq, _network_id_seq) = add_power_network(&mut world_seq, ENERGY_PER_TICK * 8);
    let cfg_seq = world_seq.add_slot_limit_config(SlotLimitConfig::unlimited());
    let seg_0_id_seq = world_seq
        .add_segment(build_production_segment(
            power_node_seq,
            cfg_seq,
            &world_seq,
        ))
        .unwrap();
    let seg_1_id_seq = world_seq
        .add_segment(build_production_segment(
            power_node_seq,
            cfg_seq,
            &world_seq,
        ))
        .unwrap();

    run_checked_multi(&mut world_seq, &[seg_0_id_seq, seg_1_id_seq], 100);

    let seq_storage_0 = world_seq
        .storage_item_count(StorageRef::new(seg_0_id_seq, StorageId::new(0, 0)))
        .unwrap();
    let seq_storage_1 = world_seq
        .storage_item_count(StorageRef::new(seg_1_id_seq, StorageId::new(0, 0)))
        .unwrap();

    // Parallel run
    let mut world_par = World::new_with_threads(2);
    let (power_node_par, _network_id_par) = add_power_network(&mut world_par, ENERGY_PER_TICK * 8);
    let cfg_par = world_par.add_slot_limit_config(SlotLimitConfig::unlimited());
    let seg_0_id_par = world_par
        .add_segment(build_production_segment(
            power_node_par,
            cfg_par,
            &world_par,
        ))
        .unwrap();
    let seg_1_id_par = world_par
        .add_segment(build_production_segment(
            power_node_par,
            cfg_par,
            &world_par,
        ))
        .unwrap();

    run_checked_multi(&mut world_par, &[seg_0_id_par, seg_1_id_par], 100);

    let par_storage_0 = world_par
        .storage_item_count(StorageRef::new(seg_0_id_par, StorageId::new(0, 0)))
        .unwrap();
    let par_storage_1 = world_par
        .storage_item_count(StorageRef::new(seg_1_id_par, StorageId::new(0, 0)))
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
