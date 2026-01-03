//! Stress test for factory-core with multiple segments.
//!
//! This test creates a complex multi-segment world to stress the runtime.
//!
//! ## Architecture
//!
//! **Segment 1**:
//! - 50 parallel linear pipelines (550 factories total)
//! - Each pipeline: Producer → Layer1 → Layer2 → ... → Layer10 → Storage
//! - Different item types per pipeline
//! - Powered by dedicated power network
//!
//! **Segment 2**:
//! - Identical to Segment 1 with separate power network
//! - Different item type offset
//!
//! **Segment 3**:
//! - Connected via cross-segment edges from segments 1 and 2
//! - 50 merger factories (combine same items from both segments)
//! - 5 reduction factories (10 inputs each, 10:1 ratio)
//! - 1 final factory (combines 5 inputs)
//! - Ends in storage
//! - Higher ticks per cycle (endgame components)
//!
//! ## Features Demonstrated
//! - Multi-segment worlds with cross-segment edges
//! - Parallel execution (4 threads)
//! - Power network management across segments
//! - Complex item flow graphs

use factory_core::execution::BufferedNodeId;
use factory_core::logistics::{
    Belt, BeltId, BufferRef, BufferedInputConnection, BufferedOutputConnection,
    ConnectionBufferArrays, ConnectionBufferId, RouterArrays, Storage,
};
use factory_core::power::PowerNetwork;
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::{Segment, StorageId};
use factory_types::{ITEM_SIZE, ItemBatch, ItemType, SegmentId, Ticks};

// Configuration constants
const NUM_PRODUCERS: usize = 50;
const NUM_LAYERS: usize = 10;
const PRODUCER_CYCLE_TICKS: Ticks = 10;
const PROCESSOR_CYCLE_TICKS: Ticks = 10;
const ENDGAME_CYCLE_TICKS: Ticks = 15;
const ENERGY_PER_TICK: u64 = 100;
const BELT_LENGTH: u32 = ITEM_SIZE * 30;

fn dummy_pool_ref(idx: u32) -> BufferRef {
    BufferRef::Pool(ConnectionBufferId::new(idx, 0))
}

/// Creates a producer factory that requires no inputs and produces one output type.
fn create_producer(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: PRODUCER_CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
    )
}

/// Creates a processor factory with one input and one output (linear pipeline).
fn create_linear_processor(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: 1,
            }],
            input_connections: vec![BufferedInputConnection::new(50, None)],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
    )
}

/// Creates a multi-input processor factory.
fn create_multi_input_processor(
    arrays: &mut FactoryArrays,
    input_types: &[ItemType],
    input_quantities: &[u32],
    output_type: ItemType,
    output_quantity: u32,
    cycle_ticks: Ticks,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    let input_requirements: Vec<ItemBatch> = input_types
        .iter()
        .zip(input_quantities.iter())
        .map(|(&item_type, &quantity)| ItemBatch {
            item_type,
            quantity,
        })
        .collect();

    let input_connections: Vec<BufferedInputConnection> = input_types
        .iter()
        .map(|_| BufferedInputConnection::new(100, None))
        .collect();

    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements,
            input_connections,
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK * 2,
            network_id,
        },
    )
}

/// Builds a segment with parallel linear pipelines (one per item type).
///
/// Each pipeline: Producer → Layer1 → Layer2 → ... → Layer10 → Storage
/// Cross-segment edges pull items from the storage (not directly from factories).
/// This creates 50 independent pipelines, which is a realistic stress test.
fn build_linear_pipeline_segment(
    segment_id: SegmentId,
    item_type_offset: ItemType,
    network_id: factory_core::power::PowerNetworkId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create 50 parallel pipelines
    for pipeline_idx in 0..NUM_PRODUCERS {
        // Layer 0: Producer
        let layer0_item = item_type_offset + (pipeline_idx * 100) as ItemType;
        create_producer(&mut factory_arrays, layer0_item, network_id);

        // Layers 1-10: Processors in a linear chain
        for layer in 1..=NUM_LAYERS {
            let input_item = layer0_item + (layer - 1) as ItemType;
            let output_item = layer0_item + layer as ItemType;
            create_linear_processor(
                &mut factory_arrays,
                input_item,
                output_item,
                PROCESSOR_CYCLE_TICKS,
                network_id,
            );
        }
    }

    // Total factories: 50 pipelines * 11 factories per pipeline = 550 factories
    // Total belts: 50 pipelines * 11 connections = 550 belts (including last factory to storage)
    let total_belts = NUM_PRODUCERS * (NUM_LAYERS + 1);

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    // One storage per pipeline to capture items
    let storages: Vec<Storage> = (0..NUM_PRODUCERS)
        .map(|_| Storage::new(10000, u16::MAX))
        .collect();

    // Create edges - linear connections within each pipeline
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    for pipeline_idx in 0..NUM_PRODUCERS {
        let pipeline_start = pipeline_idx * (NUM_LAYERS + 1);

        // Connect producer to first processor, then each processor to the next
        for layer in 0..NUM_LAYERS {
            let src_factory_id = FactoryId::new((pipeline_start + layer) as u32, 0);
            let dst_factory_id = FactoryId::new((pipeline_start + layer + 1) as u32, 0);

            edges.push(GraphEdge::new(
                BeltId::new(belt_idx, 0),
                GraphConnectionHandle::new(
                    GraphNode::Factory(src_factory_id),
                    GraphConnectionKind::Output,
                    0,
                ),
                GraphConnectionHandle::new(
                    GraphNode::Factory(dst_factory_id),
                    GraphConnectionKind::Input,
                    0,
                ),
                dummy_pool_ref(belt_idx * 2),
                dummy_pool_ref(belt_idx * 2 + 1),
            ));
            belt_idx += 1;
        }

        // Connect last factory (Layer 10) to storage
        let last_factory_id = FactoryId::new((pipeline_start + NUM_LAYERS) as u32, 0);
        let storage_id = StorageId::new(pipeline_idx as u32, 0);
        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(last_factory_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(storage_id),
                GraphConnectionKind::Input,
                0,
            ),
            dummy_pool_ref(belt_idx * 2),
            BufferRef::Storage(storage_id),
        ));
        belt_idx += 1;
    }

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        storages,
        ConnectionBufferArrays::new(),
        edges,
    )
}

/// Builds segment 3 which merges outputs from segments 1 and 2.
fn build_merging_segment(
    segment_id: SegmentId,
    network_id: factory_core::power::PowerNetworkId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Create 50 merger factories (one for each item type from segments 1 and 2)
    // Each merger takes 2 inputs (one from segment 1, one from segment 2)
    // Segment 1 produces items: 10000 + (i * 100 + 10) = 10010, 10110, 10210, ...
    // Segment 2 produces items: 20000 + (i * 100 + 10) = 20010, 20110, 20210, ...
    let merger_item_base = 30000 as ItemType;
    for i in 0..NUM_PRODUCERS {
        let seg1_input_item = 10000 + (i * 100 + NUM_LAYERS) as ItemType;
        let seg2_input_item = 20000 + (i * 100 + NUM_LAYERS) as ItemType;
        create_multi_input_processor(
            &mut factory_arrays,
            &[seg1_input_item, seg2_input_item], // Different types from each segment
            &[1, 1],
            merger_item_base + i as ItemType,
            1,
            PROCESSOR_CYCLE_TICKS,
            network_id,
        );
    }

    // Create reduction layer: 5 factories, each taking 10 inputs (quantity 1 each)
    let reduction_item_base = 40000 as ItemType;
    for i in 0..5 {
        let inputs: Vec<ItemType> = (0..10)
            .map(|j| merger_item_base + (i * 10 + j) as ItemType)
            .collect();
        let input_quantities = vec![1; 10]; // 1 of each input (fast throughput)
        create_multi_input_processor(
            &mut factory_arrays,
            &inputs,
            &input_quantities,
            reduction_item_base + i as ItemType,
            1,
            ENDGAME_CYCLE_TICKS,
            network_id,
        );
    }

    // Final factory: takes 5 inputs (quantity 1 each), produces 1 output
    let final_inputs: Vec<ItemType> = (0..5)
        .map(|i| reduction_item_base + i as ItemType)
        .collect();
    let final_output = 50000 as ItemType;
    create_multi_input_processor(
        &mut factory_arrays,
        &final_inputs,
        &[1; 5],
        final_output,
        1,
        ENDGAME_CYCLE_TICKS,
        network_id,
    );

    // Belts: 50 (mergers to reduction) + 5 (reduction to final) + 1 (final to storage) = 56
    let total_belts = 50 + 5 + 1;

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE))
        .collect();

    let storage = Storage::new(10000, u16::MAX);

    // Create edges
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    // Connect mergers to reduction layer
    let reduction_start_idx = NUM_PRODUCERS;
    for i in 0..NUM_PRODUCERS {
        let merger_id = FactoryId::new(i as u32, 0);
        let reduction_idx = i / 10;
        let input_idx = i % 10;
        let reduction_id = FactoryId::new((reduction_start_idx + reduction_idx) as u32, 0);

        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(merger_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(reduction_id),
                GraphConnectionKind::Input,
                input_idx,
            ),
            dummy_pool_ref(belt_idx * 2),
            dummy_pool_ref(belt_idx * 2 + 1),
        ));
        belt_idx += 1;
    }

    // Connect reduction layer to final factory
    let final_factory_id = FactoryId::new((reduction_start_idx + 5) as u32, 0);
    for i in 0..5 {
        let reduction_id = FactoryId::new((reduction_start_idx + i) as u32, 0);
        edges.push(GraphEdge::new(
            BeltId::new(belt_idx, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(reduction_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(final_factory_id),
                GraphConnectionKind::Input,
                i,
            ),
            dummy_pool_ref(belt_idx * 2),
            dummy_pool_ref(belt_idx * 2 + 1),
        ));
        belt_idx += 1;
    }

    // Connect final factory to storage
    let storage_id = StorageId::new(0, 0);
    edges.push(GraphEdge::new(
        BeltId::new(belt_idx, 0),
        GraphConnectionHandle::new(
            GraphNode::Factory(final_factory_id),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Storage(storage_id),
            GraphConnectionKind::Input,
            0,
        ),
        dummy_pool_ref(belt_idx * 2),
        BufferRef::Storage(storage_id),
    ));

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        edges,
    )
}

/// Creates a power network with sufficient capacity for a segment.
fn create_segment_power_network(num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required_power = (num_factories as u64) * ENERGY_PER_TICK;
    let with_headroom = (required_power as f64 * 1.2) as u64;

    network.add_constant_generator(with_headroom);
    network
}

#[test]
fn stress_test_dense_world() {
    // Use parallel execution with 4 threads
    let mut world = World::new_with_threads(4);

    // Create power networks
    let seg1_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg2_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg3_factories = NUM_PRODUCERS + 5 + 1; // mergers + reduction + final

    let power_net_1 = world.add_power_network(create_segment_power_network(seg1_factories));
    let power_net_2 = world.add_power_network(create_segment_power_network(seg2_factories));

    // Segment 3 uses 2x power per factory (multi-input processors)
    let seg3_power_requirement = (seg3_factories as u64) * (ENERGY_PER_TICK * 2);
    let seg3_power_with_headroom = (seg3_power_requirement as f64 * 1.2) as u64;
    let mut power_net_3_network = PowerNetwork::new();
    power_net_3_network.add_constant_generator(seg3_power_with_headroom);
    let power_net_3 = world.add_power_network(power_net_3_network);

    // Build segments
    let segment_1 = build_linear_pipeline_segment(SegmentId(0), 10000, power_net_1);
    let seg_1_id = world.add_segment(segment_1);

    let segment_2 = build_linear_pipeline_segment(SegmentId(1), 20000, power_net_2);
    let seg_2_id = world.add_segment(segment_2);

    let segment_3 = build_merging_segment(SegmentId(2), power_net_3);
    let seg_3_id = world.add_segment(segment_3);

    // Add cross-segment edges from segments 1 and 2 storages to segment 3 mergers
    // Each merger in segment 3 has 2 inputs:
    //   - Input 0: from segment 1's storage (pipeline i)
    //   - Input 1: from segment 2's storage (pipeline i)
    for pipeline_idx in 0..NUM_PRODUCERS {
        let storage_id = factory_types::StorageId::new(pipeline_idx as u32, 0);
        let merger_id = FactoryId::new(pipeline_idx as u32, 0);

        // Segment 1 storage → Segment 3 merger input 0
        world.connect_segments(
            seg_1_id,
            BufferedNodeId::Storage(storage_id),
            0, // output index
            seg_3_id,
            BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
            0, // input index
        );

        // Segment 2 storage → Segment 3 merger input 1
        world.connect_segments(
            seg_2_id,
            BufferedNodeId::Storage(storage_id),
            0, // output index
            seg_3_id,
            BufferedNodeId::Factory(factory_types::FactoryId::new(merger_id.index, 0)),
            1, // input index
        );
    }

    // Run simulation for 1000 ticks
    // With 11 factories at 10 ticks each = 110 ticks minimum for factory processing
    // Belt travel adds ~30 ticks per belt (BELT_LENGTH / ITEM_SIZE), 11 belts = ~330 ticks
    // Total ~440 ticks for first item to reach storage in segments 1/2
    let num_ticks = 1000;
    for _ in 0..num_ticks {
        world.run();
    }

    // Verify results

    // Check segment 1 belt/buffer/storage state
    let seg1 = world.segment(seg_1_id).unwrap();
    let seg1_guard = seg1.lock().unwrap();
    let seg1_belt_items: u32 = seg1_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let seg1_factory_outputs: u32 = (0..seg1_factories)
        .map(|i| {
            seg1_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg1_storage_items: u32 = seg1_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();

    // Check segment 2 belt/buffer/storage state
    let seg2 = world.segment(seg_2_id).unwrap();
    let seg2_guard = seg2.lock().unwrap();
    let seg2_belt_items: u32 = seg2_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let seg2_factory_outputs: u32 = (0..seg2_factories)
        .map(|i| {
            seg2_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg2_storage_items: u32 = seg2_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();

    // Check segment 3 (cross-segment destination)
    // Segment 3 receives items from storages in segments 1 and 2
    let seg3 = world.segment(seg_3_id).unwrap();
    let seg3_guard = seg3.lock().unwrap();
    let seg3_storage_items = seg3_guard.storages()[0].total_item_count();
    let seg3_belt_items: u32 = seg3_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    // Count ALL factory buffers (inputs and outputs) in segment 3
    let seg3_total_factory_count = seg3_guard.factory_arrays().len();
    let seg3_factory_inputs: u32 = (0..seg3_total_factory_count)
        .map(|i| {
            seg3_guard
                .factory_arrays()
                .input_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();
    let seg3_factory_outputs: u32 = (0..seg3_total_factory_count)
        .map(|i| {
            seg3_guard
                .factory_arrays()
                .output_connections(FactoryId::new(i as u32, 0))
                .iter()
                .map(|c| c.buffered_item_count() as u32)
                .sum::<u32>()
        })
        .sum();

    // Verify items are flowing through the system
    // With cross-segment edges, items flow from segments 1/2 to segment 3 via storages.
    // Items may not accumulate in segments 1/2 if the cross-segment edges pull them immediately.
    let seg1_total = seg1_belt_items + seg1_factory_outputs + seg1_storage_items;
    let seg2_total = seg2_belt_items + seg2_factory_outputs + seg2_storage_items;
    let seg3_total_items =
        seg3_storage_items as u32 + seg3_belt_items + seg3_factory_inputs + seg3_factory_outputs;

    // Check that items exist somewhere in the system (production is working)
    let grand_total = seg1_total + seg2_total + seg3_total_items;
    assert!(
        grand_total > 0,
        "Items should exist somewhere in the system, got {} total (seg1={}, seg2={}, seg3={})",
        grand_total,
        seg1_total,
        seg2_total,
        seg3_total_items
    );

    // Verify items reached segment 3 via cross-segment edges
    assert!(
        seg3_total_items > 0,
        "Segment 3 should have received items via cross-segment edges, got {} total (storage={}, belts={}, inputs={}, outputs={})",
        seg3_total_items,
        seg3_storage_items,
        seg3_belt_items,
        seg3_factory_inputs,
        seg3_factory_outputs
    );
}
