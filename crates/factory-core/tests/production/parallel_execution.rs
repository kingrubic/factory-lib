//! Integration test for parallel segment execution.
//!
//! Tests that two identical segments running in parallel produce
//! identical results per tick (deterministic execution).
//!
//! Both segments share the same power network (with 2x capacity)
//! to test parallel power distribution.

use super::super::common::build_dual_source_dual_processor_segment;
use factory_core::power::POWER_SCALE;
use factory_core::world::World;
use factory_types::{ItemType, PowerNodeId};

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Factory timing
const CYCLE_TICKS: u64 = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Helper to build the production segment with shared constants.
fn build_production_segment(power_node_id: PowerNodeId) -> factory_core::world::segment::Segment {
    build_dual_source_dual_processor_segment(
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        power_node_id,
    )
}

#[test]
fn parallel_segments_produce_identical_results_per_tick() {
    let mut world = World::new_with_threads(2);

    // Create shared power node (8 factories total across 2 segments at 100 energy each = 800 J/tick)
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, ENERGY_PER_TICK * 8)
        .expect("network should exist");

    // Create two identical segments
    let segment_0 = build_production_segment(power_node_id);
    let segment_1 = build_production_segment(power_node_id);

    let seg_0_id = world.add_segment(segment_0).unwrap();
    let seg_1_id = world.add_segment(segment_1).unwrap();

    // Verify wave count - independent segments should be in wave 0
    assert_eq!(
        world.wave_count(),
        1,
        "Independent segments should all be in a single wave"
    );

    // Run 100 ticks, verifying per-tick equivalence
    for tick in 0..100 {
        world.run();

        // Get storage item counts for both segments
        let storage_0 = world.storage_item_count(seg_0_id, 0).unwrap();
        let storage_1 = world.storage_item_count(seg_1_id, 0).unwrap();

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
    let final_storage = world.storage_item_count(seg_0_id, 0).unwrap();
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
    let power_node_seq = world_seq.add_power_node();
    let network_id_seq = world_seq
        .network_for_node(power_node_seq)
        .expect("power node should have network");
    world_seq
        .add_constant_generator(network_id_seq, ENERGY_PER_TICK * 8)
        .expect("network should exist");
    let seg_0_id_seq = world_seq
        .add_segment(build_production_segment(power_node_seq))
        .unwrap();
    let seg_1_id_seq = world_seq
        .add_segment(build_production_segment(power_node_seq))
        .unwrap();

    for _ in 0..100 {
        world_seq.run();
    }

    let seq_storage_0 = world_seq.storage_item_count(seg_0_id_seq, 0).unwrap();
    let seq_storage_1 = world_seq.storage_item_count(seg_1_id_seq, 0).unwrap();

    // Parallel run
    let mut world_par = World::new_with_threads(2);
    let power_node_par = world_par.add_power_node();
    let network_id_par = world_par
        .network_for_node(power_node_par)
        .expect("power node should have network");
    world_par
        .add_constant_generator(network_id_par, ENERGY_PER_TICK * 8)
        .expect("network should exist");
    let seg_0_id_par = world_par
        .add_segment(build_production_segment(power_node_par))
        .unwrap();
    let seg_1_id_par = world_par
        .add_segment(build_production_segment(power_node_par))
        .unwrap();

    for _ in 0..100 {
        world_par.run();
    }

    let par_storage_0 = world_par.storage_item_count(seg_0_id_par, 0).unwrap();
    let par_storage_1 = world_par.storage_item_count(seg_1_id_par, 0).unwrap();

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
