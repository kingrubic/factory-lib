//! Test for densely connected segments to reproduce belt bug.
//!
//! This test creates:
//! - 50 source factories (producers) producing 50 different raw materials
//! - 1 processor factory that requires all 50 inputs
//!
//! This should trigger a bug in the belt code under certain conditions.

use factory_core::logistics::{Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage};
use factory_core::power::{ConstantGeneratorConfig, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::segment::{
    ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId,
};
use factory_types::{ITEM_SIZE, ItemBatch, Ticks};

const NUM_PRODUCERS: usize = 50;
const CYCLE_TICKS: Ticks = 10;
const ENERGY_PER_TICK: u64 = 100;

/// Creates a test with 50 producers and 1 consumer that needs all 50 inputs
#[test]
fn dense_connection_50_inputs() {
    let mut world = World::new();

    // Create power network
    let mut power_network = PowerNetwork::new();
    power_network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 2,
        buffer_capacity: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 100,
        refill_threshold: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 10,
    });
    let network_id = world.add_power_network(power_network);

    // Build segment
    let segment = build_dense_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Run for a few ticks
    for tick in 0..100 {
        println!("Tick {}", tick);
        world.run();
    }

    // Check that we didn't crash and produced something
    let storage_items = world.segment(segment_id).unwrap().storages()[0].total_item_count();
    println!("Storage accumulated {} items after 100 ticks", storage_items);
}

/// Creates a test with different belt speeds to see if that triggers the bug
#[test]
fn dense_connection_various_belt_speeds() {
    let mut world = World::new();

    // Create power network
    let mut power_network = PowerNetwork::new();
    power_network.add_constant_generator(ConstantGeneratorConfig {
        output_per_tick: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 2,
        buffer_capacity: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 100,
        refill_threshold: (NUM_PRODUCERS + 1) as u64 * ENERGY_PER_TICK * 10,
    });
    let network_id = world.add_power_network(power_network);

    // Build segment with various belt speeds
    let segment = build_dense_segment_with_speeds(network_id);
    let segment_id = world.add_segment(segment);

    // Run for a few ticks
    for tick in 0..100 {
        println!("Tick {}", tick);
        world.run();
    }

    // Check that we didn't crash and produced something
    let storage_items = world.segment(segment_id).unwrap().storages()[0].total_item_count();
    println!("Storage accumulated {} items after 100 ticks with various belt speeds", storage_items);
}

/// Builds a segment with NUM_PRODUCERS source factories and 1 processor
fn build_dense_segment(network_id: factory_core::power::PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    for item_type in 1..=NUM_PRODUCERS as u16 {
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
                ticks_per_cycle: CYCLE_TICKS,
            },
            FactoryPowerParams {
                energy_per_tick: ENERGY_PER_TICK,
                energy_buffer_capacity: ENERGY_PER_TICK * 10,
                network_id,
            },
        );
    }

    // Create 1 processor factory that needs all 50 inputs
    let input_requirements: Vec<ItemBatch> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| ItemBatch {
            item_type,
            quantity: 1,
        })
        .collect();

    let input_connections: Vec<BufferedInputConnection> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| BufferedInputConnection::new(20, Some(vec![item_type])))
        .collect();

    factory_arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements,
            input_connections,
            output_products: vec![ItemBatch {
                item_type: 100,  // Output item
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            energy_buffer_capacity: ENERGY_PER_TICK * 10,
            network_id,
        },
    );

    // Create belts - one for each producer -> processor connection, plus one for output
    let mut belts: Vec<Belt> = (0..NUM_PRODUCERS)
        .map(|_| Belt::new(ITEM_SIZE * 4, ITEM_SIZE))
        .collect();

    // Add output belt
    belts.push(Belt::new(ITEM_SIZE * 4, ITEM_SIZE));

    // Create storage
    let storage = Storage::new(10000, u16::MAX);

    // Create edges: each producer -> processor
    let mut edges: Vec<Edge> = Vec::new();
    for producer_idx in 0..NUM_PRODUCERS {
        edges.push(Edge::new(
            BeltId(producer_idx),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(producer_idx)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(NUM_PRODUCERS)),  // The processor
                kind: ConnectionKind::Input,
                index: producer_idx,
            },
        ));
    }

    // Add edge from processor to storage
    edges.push(Edge::new(
        BeltId(NUM_PRODUCERS),
        ConnectionHandle {
            node: NodeId::Factory(FactoryId(NUM_PRODUCERS)),
            kind: ConnectionKind::Output,
            index: 0,
        },
        ConnectionHandle {
            node: NodeId::Storage(StorageId(0)),
            kind: ConnectionKind::Input,
            index: 0,
        },
    ));

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        edges,
    )
}

/// Builds a segment with various belt speeds to test different conditions
fn build_dense_segment_with_speeds(network_id: factory_core::power::PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    for item_type in 1..=NUM_PRODUCERS as u16 {
        factory_arrays.add_factory_with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![],
                output_products: vec![ItemBatch {
                    item_type,
                    quantity: 1,
                }],
                output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
                ticks_per_cycle: CYCLE_TICKS,
            },
            FactoryPowerParams {
                energy_per_tick: ENERGY_PER_TICK,
                energy_buffer_capacity: ENERGY_PER_TICK * 10,
                network_id,
            },
        );
    }

    // Create 1 processor factory that needs all 50 inputs
    let input_requirements: Vec<ItemBatch> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| ItemBatch {
            item_type,
            quantity: 1,
        })
        .collect();

    let input_connections: Vec<BufferedInputConnection> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| BufferedInputConnection::new(20, Some(vec![item_type])))
        .collect();

    factory_arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements,
            input_connections,
            output_products: vec![ItemBatch {
                item_type: 100,  // Output item
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            energy_buffer_capacity: ENERGY_PER_TICK * 10,
            network_id,
        },
    );

    // Create belts with DIFFERENT SPEEDS - this might trigger the bug
    let mut belts: Vec<Belt> = Vec::new();
    for i in 0..NUM_PRODUCERS {
        // Vary the belt speeds: some slow, some medium, some fast
        let speed = match i % 5 {
            0 => 1,              // Very slow
            1 => ITEM_SIZE / 4,  // Slow
            2 => ITEM_SIZE / 2,  // Medium
            3 => ITEM_SIZE,      // Normal
            4 => ITEM_SIZE * 2,  // Fast
            _ => ITEM_SIZE,
        };
        belts.push(Belt::new(ITEM_SIZE * 10, speed));
    }

    // Add output belt
    belts.push(Belt::new(ITEM_SIZE * 4, ITEM_SIZE));

    // Create storage
    let storage = Storage::new(10000, u16::MAX);

    // Create edges: each producer -> processor
    let mut edges: Vec<Edge> = Vec::new();
    for producer_idx in 0..NUM_PRODUCERS {
        edges.push(Edge::new(
            BeltId(producer_idx),
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(producer_idx)),
                kind: ConnectionKind::Output,
                index: 0,
            },
            ConnectionHandle {
                node: NodeId::Factory(FactoryId(NUM_PRODUCERS)),  // The processor
                kind: ConnectionKind::Input,
                index: producer_idx,
            },
        ));
    }

    // Add edge from processor to storage
    edges.push(Edge::new(
        BeltId(NUM_PRODUCERS),
        ConnectionHandle {
            node: NodeId::Factory(FactoryId(NUM_PRODUCERS)),
            kind: ConnectionKind::Output,
            index: 0,
        },
        ConnectionHandle {
            node: NodeId::Storage(StorageId(0)),
            kind: ConnectionKind::Input,
            index: 0,
        },
    ));

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        edges,
    )
}
