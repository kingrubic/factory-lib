//! Test for densely connected segments to reproduce belt bug.
//!
//! This test creates:
//! - 50 source factories (producers) producing 50 different raw materials
//! - 1 processor factory that requires all 50 inputs
//! - Large storage to collect outputs
//!
//! Factories have no power requirements - they run freely.
//! This should trigger a bug in the belt code under certain conditions.

use factory_core::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage,
};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId};
use factory_core::world::World;
use factory_core::world::segment::{
    ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId,
};
use factory_types::{ITEM_SIZE, ItemBatch, Ticks};

const NUM_PRODUCERS: usize = 50;
const CYCLE_TICKS: Ticks = 10;
const SIMULATION_TICKS: u64 = 2500;
const LARGE_STORAGE_CAPACITY: u32 = 1_000_000;

/// Creates a test with 50 producers and 1 consumer that needs all 50 inputs
/// Runs for 2500 ticks with large storage and no power requirements.
#[test]
fn dense_connection_50_inputs() {
    let mut world = World::new();

    // Build segment (no power network needed - factories run freely)
    let segment = build_dense_segment();
    let segment_id = world.add_segment(segment);

    // Run for many ticks to trigger potential bugs
    for tick in 0..SIMULATION_TICKS {
        if tick % 500 == 0 {
            println!("Tick {}", tick);
        }
        world.run();
    }

    // Check that we didn't crash and produced something
    let storage_items = world.segment(segment_id).unwrap().storages()[0].total_item_count();
    println!(
        "Storage accumulated {} items after {} ticks",
        storage_items, SIMULATION_TICKS
    );

    // With 50 producers each producing 1 item per 10 ticks,
    // and a processor that consumes all 50 to make 1 output per 10 ticks,
    // we expect roughly SIMULATION_TICKS / CYCLE_TICKS = 250 items (minus startup time)
    assert!(
        storage_items > 0,
        "Expected some items in storage after {} ticks",
        SIMULATION_TICKS
    );
}

/// Creates a test with different belt speeds to see if that triggers the bug
#[test]
fn dense_connection_various_belt_speeds() {
    let mut world = World::new();

    // Build segment with various belt speeds (no power network)
    let segment = build_dense_segment_with_speeds();
    let segment_id = world.add_segment(segment);

    // Run for many ticks
    for tick in 0..SIMULATION_TICKS {
        if tick % 500 == 0 {
            println!("Tick {}", tick);
        }
        world.run();
    }

    // Check that we didn't crash and produced something
    let storage_items = world.segment(segment_id).unwrap().storages()[0].total_item_count();
    println!(
        "Storage accumulated {} items after {} ticks with various belt speeds",
        storage_items, SIMULATION_TICKS
    );

    assert!(
        storage_items > 0,
        "Expected some items in storage after {} ticks",
        SIMULATION_TICKS
    );
}

/// Builds a segment with NUM_PRODUCERS source factories and 1 processor
/// No power requirements - factories run freely.
fn build_dense_segment() -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    // No power requirements
    for item_type in 1..=NUM_PRODUCERS as u16 {
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        });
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

    factory_arrays.add_factory(FactoryCoreParams {
        input_requirements,
        input_connections,
        output_products: vec![ItemBatch {
            item_type: 100, // Output item
            quantity: 1,
        }],
        output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        ticks_per_cycle: CYCLE_TICKS,
    });

    // Create belts - one for each producer -> processor connection, plus one for output
    let mut belts: Vec<Belt> = (0..NUM_PRODUCERS)
        .map(|_| Belt::new(ITEM_SIZE * 4, ITEM_SIZE))
        .collect();

    // Add output belt
    belts.push(Belt::new(ITEM_SIZE * 4, ITEM_SIZE));

    // Create large storage
    let storage = Storage::new(LARGE_STORAGE_CAPACITY, u16::MAX);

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
                node: NodeId::Factory(FactoryId(NUM_PRODUCERS)), // The processor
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
/// No power requirements - factories run freely.
fn build_dense_segment_with_speeds() -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    for item_type in 1..=NUM_PRODUCERS as u16 {
        factory_arrays.add_factory(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        });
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

    factory_arrays.add_factory(FactoryCoreParams {
        input_requirements,
        input_connections,
        output_products: vec![ItemBatch {
            item_type: 100, // Output item
            quantity: 1,
        }],
        output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
        ticks_per_cycle: CYCLE_TICKS,
    });

    // Create belts with DIFFERENT SPEEDS - this tests various timing scenarios
    let mut belts: Vec<Belt> = Vec::new();
    for i in 0..NUM_PRODUCERS {
        // Vary the belt speeds: some slower, some medium, some fast
        // Minimum speed of ITEM_SIZE/4 ensures items can traverse in reasonable time
        let speed = match i % 5 {
            0 => ITEM_SIZE / 4, // Slow (takes 4 ticks per item)
            1 => ITEM_SIZE / 2, // Medium-slow
            2 => ITEM_SIZE,     // Normal
            3 => ITEM_SIZE * 2, // Fast
            4 => ITEM_SIZE * 4, // Very fast
            _ => ITEM_SIZE,
        };
        belts.push(Belt::new(ITEM_SIZE * 10, speed));
    }

    // Add output belt
    belts.push(Belt::new(ITEM_SIZE * 4, ITEM_SIZE));

    // Create large storage
    let storage = Storage::new(LARGE_STORAGE_CAPACITY, u16::MAX);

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
                node: NodeId::Factory(FactoryId(NUM_PRODUCERS)), // The processor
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
