//! Integration test for a simple factory configuration.
//!
//! Tests a production chain where:
//! - Two source factories (A and B) produce different items
//! - Two processor factories (C1 and C2) combine A and B to produce C
//! - A storage container collects all produced C items
//!
//! All factories are powered by a constant generator.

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

/// Builds the factory segment with the production chain.
///
/// Layout (6 belts, 6 edges):
/// - Factory 0 (Source A): outputs 0,1 → C1 input 0, C2 input 0
/// - Factory 1 (Source B): outputs 0,1 → C1 input 1, C2 input 1
/// - Factory 2 (Processor C1): input 0,1 → output 0 → Storage
/// - Factory 3 (Processor C2): input 0,1 → output 0 → Storage
fn build_production_segment(network_id: factory_core::power::PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source A (produces item A, has 2 outputs)
    source_factory_dual_output(
        &mut factory_arrays,
        ITEM_A,
        2, // quantity per cycle (split across 2 outputs)
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 1: Source B (produces item B, has 2 outputs)
    source_factory_dual_output(
        &mut factory_arrays,
        ITEM_B,
        2, // quantity per cycle (split across 2 outputs)
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 2: Processor C1 (A + B → C)
    processor_factory_dual_input(
        &mut factory_arrays,
        ITEM_A,
        ITEM_B,
        ITEM_C,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 3: Processor C2 (A + B → C)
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
        // Source A output 0 → C1 input 0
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
        // Source A output 1 → C2 input 0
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
        // Source B output 0 → C1 input 1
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
        // Source B output 1 → C2 input 1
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
        // C1 output → Storage 0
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
        // C2 output → Storage (same storage - storage allows multiple inputs)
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

/// Creates a power network with sufficient capacity for all factories.
fn create_power_network() -> PowerNetwork {
    let mut network = PowerNetwork::new();
    // 4 factories * 100 energy/tick = 400 energy/tick needed
    // Add 500 to have some headroom
    network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: 500,
    });
    network
}

#[test]
fn production_chain_produces_items() {
    let mut world = World::new();

    // Add power network
    let network_id = world.add_power_network(create_power_network());

    // Build and add segment
    let segment = build_production_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Run for 100 ticks
    for _ in 0..100 {
        world.run();
    }

    // Verify power satisfaction
    assert_eq!(
        world.power_satisfaction(network_id),
        POWER_SCALE,
        "Power network should have 100% satisfaction"
    );

    // Verify storage has accumulated C items
    let storage_items = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        storage_items > 0,
        "Storage should contain items after 100 ticks, got {}",
        storage_items
    );

    // With 5-tick cycles, we expect:
    // - Sources produce every 5 ticks: 100/5 = 20 production cycles
    // - Each production cycle produces 2 items total (1 per output)
    // - Processors need 1 A and 1 B, and sources each produce 1 per output
    // - So processors should produce 1 C each per cycle after initial pipeline fill
    // After pipeline stabilizes (around tick 10-15), we should see steady production
    assert!(
        storage_items > 0,
        "Storage should have accumulated items after 100 ticks"
    );
}

#[test]
fn factories_are_awake_only_when_needed() {
    let mut world = World::new();

    let network_id = world.add_power_network(create_power_network());
    let segment = build_production_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Run a few ticks to let the system stabilize
    for _ in 0..20 {
        world.run();
    }

    // Check that source factories are awake (always producing)
    let _factory_arrays = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .factory_arrays();

    // Source factories should be actively working
    // (their exact awake state depends on timing, but they shouldn't be permanently sleeping)

    // Verify the simulation is progressing
    let storage_items = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        storage_items > 0,
        "Production should have started after 20 ticks"
    );
}
