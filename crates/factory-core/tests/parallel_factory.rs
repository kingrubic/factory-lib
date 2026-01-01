//! Integration test for parallel segment execution.
//!
//! Tests that two identical segments running in parallel produce
//! identical results per tick (deterministic execution).
//!
//! Both segments share the same power network (with 2x capacity)
//! to test parallel power distribution.

use factory_core::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage,
};
use factory_core::power::{ConstantGeneratorConfig, POWER_SCALE, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_types::StorageId;
use factory_types::{ITEM_SIZE, ItemBatch, ItemType, Ticks};

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Factory timing
const CYCLE_TICKS: Ticks = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Creates a source factory with two outputs (for splitting to two processors).
fn source_factory_dual_output(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            output_connections: vec![
                BufferedOutputConnection::new(20, 1, None),
                BufferedOutputConnection::new(20, 1, None),
            ],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a dual-input processor factory.
fn processor_factory_dual_input(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input2_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: 1,
                },
            ],
            input_connections: vec![
                BufferedInputConnection::new(20, None),
                BufferedInputConnection::new(20, None),
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Builds a factory segment with the production chain.
fn build_production_segment(network_id: factory_core::power::PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source A
    source_factory_dual_output(
        &mut factory_arrays,
        ITEM_A,
        2,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 1: Source B
    source_factory_dual_output(
        &mut factory_arrays,
        ITEM_B,
        2,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 2: Processor C1
    processor_factory_dual_input(
        &mut factory_arrays,
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 3: Processor C2
    processor_factory_dual_input(
        &mut factory_arrays,
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Create belts
    let belts: Vec<Belt> = (0..6)
        .map(|_| Belt::new(ITEM_SIZE * 4, ITEM_SIZE))
        .collect();

    // Create storage (storage can accept multiple input edges)
    let storage = Storage::new(1000, u16::MAX);

    // Create edges
    let edges = vec![
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Input,
                0,
            ),
        ),
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                1,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(3, 0)),
                GraphConnectionKind::Input,
                0,
            ),
        ),
        GraphEdge::new(
            BeltId::new(2, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Input,
                1,
            ),
        ),
        GraphEdge::new(
            BeltId::new(3, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                1,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(3, 0)),
                GraphConnectionKind::Input,
                1,
            ),
        ),
        // Processor 2 output -> Storage
        GraphEdge::new(
            BeltId::new(4, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
        ),
        // Processor 3 output -> Storage (same storage - storage allows multiple inputs)
        GraphEdge::new(
            BeltId::new(5, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(3, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        edges,
    )
}

/// Creates a power network with sufficient capacity for two segments.
fn create_power_network_2x() -> PowerNetwork {
    let mut network = PowerNetwork::new();
    // 4 factories per segment * 2 segments * 100 energy/tick = 800 energy/tick needed
    // Add 1000 to have headroom
    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: 1000,
    });
    network
}

#[test]
fn parallel_segments_produce_identical_results_per_tick() {
    let mut world = World::new_with_threads(2);

    // Create shared power network with 2x capacity
    let network_id = world.add_power_network(create_power_network_2x());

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
    let network_id_seq = world_seq.add_power_network(create_power_network_2x());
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
    let network_id_par = world_par.add_power_network(create_power_network_2x());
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
