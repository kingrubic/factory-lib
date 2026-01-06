//! Integration test for parallel segment execution.
//!
//! Tests that two identical segments running in parallel produce
//! identical results per tick (deterministic execution).
//!
//! Both segments share the same power network (with 2x capacity)
//! to test parallel power distribution.

use factory_core::power::{POWER_SCALE, PowerNetworkId};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::utils::create_power_network;
use factory_core::world::World;
use factory_core::world::segment::Segment;
use factory_types::{ItemType, Ticks};

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Factory timing
const CYCLE_TICKS: Ticks = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Builds a factory segment with the production chain using SegmentBuilder.
///
/// Layout:
/// - Factory 0 (Source A): 2 outputs -> C1 input 0, C2 input 0
/// - Factory 1 (Source B): 2 outputs -> C1 input 1, C2 input 1
/// - Factory 2 (Processor C1): 2 inputs -> 1 output -> Storage
/// - Factory 3 (Processor C2): 2 inputs -> 1 output -> Storage
fn build_production_segment(network_id: PowerNetworkId) -> Segment {
    SegmentBuilder::new()
        // Factory 0: Source A (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(ITEM_A, 2, CYCLE_TICKS)
                .with_output_connections(2)
                .with_power(ENERGY_PER_TICK, network_id),
        )
        // Factory 1: Source B (outputs to C1 and C2)
        .factory(
            FactoryBuilder::source(ITEM_B, 2, CYCLE_TICKS)
                .with_output_connections(2)
                .with_power(ENERGY_PER_TICK, network_id),
        )
        // Factory 2: Processor C1 (2 inputs: A, B)
        .factory(
            FactoryBuilder::processor(
                vec![(ITEM_A, 1), (ITEM_B, 1)],
                vec![(ITEM_C, 1)],
                CYCLE_TICKS,
            )
            .with_power(ENERGY_PER_TICK, network_id),
        )
        // Factory 3: Processor C2 (2 inputs: A, B)
        .factory(
            FactoryBuilder::processor(
                vec![(ITEM_A, 1), (ITEM_B, 1)],
                vec![(ITEM_C, 1)],
                CYCLE_TICKS,
            )
            .with_power(ENERGY_PER_TICK, network_id),
        )
        // Storage for output
        .storage(1000)
        // Connections: Source A -> C1, C2
        .connect_factories(0, 0, 2, 0) // A out 0 -> C1 in 0
        .connect_factories(0, 1, 3, 0) // A out 1 -> C2 in 0
        // Connections: Source B -> C1, C2
        .connect_factories(1, 0, 2, 1) // B out 0 -> C1 in 1
        .connect_factories(1, 1, 3, 1) // B out 1 -> C2 in 1
        // Connections: Processors -> Storage
        .connect_factory_to_storage(2, 0)
        .connect_factory_to_storage(3, 0)
        .build()
}

#[test]
fn parallel_segments_produce_identical_results_per_tick() {
    let mut world = World::new_with_threads(2);

    // Create shared power network with 2x capacity (8 factories total across 2 segments)
    let network_id = world.add_power_network(create_power_network(ENERGY_PER_TICK, 8));

    // Create two identical segments
    let segment_0 = build_production_segment(network_id);
    let segment_1 = build_production_segment(network_id);

    let seg_0_id = world.add_segment(segment_0);
    let seg_1_id = world.add_segment(segment_1);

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
        let storage_0 =
            world.segment(seg_0_id).unwrap().lock().unwrap().storages()[0].total_item_count();
        let storage_1 =
            world.segment(seg_1_id).unwrap().lock().unwrap().storages()[0].total_item_count();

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
    let final_storage =
        world.segment(seg_0_id).unwrap().lock().unwrap().storages()[0].total_item_count();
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
    let network_id_seq = world_seq.add_power_network(create_power_network(ENERGY_PER_TICK, 8));
    let seg_0_id_seq = world_seq.add_segment(build_production_segment(network_id_seq));
    let seg_1_id_seq = world_seq.add_segment(build_production_segment(network_id_seq));

    for _ in 0..100 {
        world_seq.run();
    }

    let seq_storage_0 = world_seq
        .segment(seg_0_id_seq)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    let seq_storage_1 = world_seq
        .segment(seg_1_id_seq)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    // Parallel run
    let mut world_par = World::new_with_threads(2);
    let network_id_par = world_par.add_power_network(create_power_network(ENERGY_PER_TICK, 8));
    let seg_0_id_par = world_par.add_segment(build_production_segment(network_id_par));
    let seg_1_id_par = world_par.add_segment(build_production_segment(network_id_par));

    for _ in 0..100 {
        world_par.run();
    }

    let par_storage_0 = world_par
        .segment(seg_0_id_par)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    let par_storage_1 = world_par
        .segment(seg_1_id_par)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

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
