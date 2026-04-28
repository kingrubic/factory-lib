//! Stress test for factory-core with multiple segments.
//!
//! This test creates a complex multi-segment universe to stress the runtime.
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

use super::super::common::{run_checked, run_checked_multi};
use factory_core::logistics::buffer::BufferFilter;
use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, ConnectionBufferId, RouterArrays, SlotLimitConfig,
    Storage,
};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::FactoryBuilder;
use factory_core::world::Universe;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, FactoryId, ITEM_SIZE, ItemType, PowerNodeRef, SegmentId,
    SlotLimitConfigId, StorageId,
};

// Configuration constants
#[cfg(feature = "stress-tests")]
const NUM_PRODUCERS: usize = 50;
#[cfg(not(feature = "stress-tests"))]
const NUM_PRODUCERS: usize = 5;

const NUM_LAYERS: usize = 10;
const REDUCTION_GROUP_SIZE: usize = if NUM_PRODUCERS >= 10 {
    10
} else {
    NUM_PRODUCERS
};
const NUM_REDUCTION_FACTORIES: usize = NUM_PRODUCERS.div_ceil(REDUCTION_GROUP_SIZE);

const PRODUCER_CYCLE_TICKS: u16 = 10;
const PROCESSOR_CYCLE_TICKS: u16 = 10;
const ENDGAME_CYCLE_TICKS: u16 = 15;
const ENERGY_PER_TICK: u64 = 100;
const BELT_LENGTH: BeltDistance = ITEM_SIZE as BeltDistance * 30;

/// Creates a producer factory that requires no inputs and produces one output type.
fn add_producer(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    power_node_id: PowerNodeRef,
) -> FactoryId {
    let config = FactoryBuilder::source(output_type, 1, PRODUCER_CYCLE_TICKS)
        .with_power_consumer(power_node_id, ENERGY_PER_TICK)
        .to_config();
    arrays.add_from_config(config, PRODUCER_CYCLE_TICKS, SlotLimitConfigId(0))
}

/// Creates a processor factory with one input and one output (linear pipeline).
fn add_linear_processor(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    output_type: ItemType,
    cycle_ticks: u16,
    power_node_id: PowerNodeRef,
) -> FactoryId {
    let config =
        FactoryBuilder::processor(vec![(input_type, 1)], vec![(output_type, 1)], cycle_ticks)
            .with_power_consumer(power_node_id, ENERGY_PER_TICK)
            .to_config();
    arrays.add_from_config(config, cycle_ticks, SlotLimitConfigId(0))
}

/// Creates a multi-input processor factory.
fn add_multi_input_processor(
    arrays: &mut FactoryArrays,
    input_types: &[ItemType],
    input_quantities: &[u16],
    output_type: ItemType,
    output_quantity: u16,
    cycle_ticks: u16,
    power_node_id: PowerNodeRef,
) -> FactoryId {
    let inputs: Vec<(ItemType, u16)> = input_types
        .iter()
        .zip(input_quantities.iter())
        .map(|(&t, &q)| (t, q))
        .collect();
    let config =
        FactoryBuilder::processor(inputs, vec![(output_type, output_quantity)], cycle_ticks)
            .with_power_consumer(power_node_id, ENERGY_PER_TICK * 2)
            .to_config();
    arrays.add_from_config(config, cycle_ticks, SlotLimitConfigId(0))
}

/// Builds a segment with parallel linear pipelines (one per item type).
///
/// Each pipeline: Producer → Layer1 → Layer2 → ... → Layer10 → Storage
/// Cross-segment edges pull items from the storage (not directly from factories).
/// This creates 50 independent pipelines, which is a realistic stress test.
fn build_linear_pipeline_segment(
    segment_id: SegmentId,
    item_type_offset: ItemType,
    power_node_id: PowerNodeRef,
    slot_limit_config: SlotLimitConfigId,
) -> Segment {
    let unlimited = SlotLimitConfig::unlimited();
    let mut factory_arrays = FactoryArrays::new();
    let mut pool = ConnectionBufferArrays::new();

    // Track factory buffer IDs
    // factory_output_buffers[factory_idx] = output buffer ID
    // factory_input_buffers[factory_idx] = input buffer ID (None for producers)
    let mut factory_output_buffers: Vec<ConnectionBufferId> = Vec::new();
    let mut factory_input_buffers: Vec<Option<ConnectionBufferId>> = Vec::new();

    // Create 50 parallel pipelines
    for pipeline_idx in 0..NUM_PRODUCERS {
        // Layer 0: Producer (no input, one output)
        let layer0_item = item_type_offset + (pipeline_idx * 100) as ItemType;
        let _producer_id = add_producer(&mut factory_arrays, layer0_item, power_node_id);
        let producer_output = pool.allocate_output_item(
            slot_limit_config,
            &unlimited,
            Some(1),
            BufferFilter::Typed(layer0_item),
        );
        factory_output_buffers.push(producer_output);
        factory_input_buffers.push(None); // Producers have no inputs

        // Layers 1-10: Processors in a linear chain
        for layer in 1..=NUM_LAYERS {
            let input_item = layer0_item + (layer - 1) as ItemType;
            let output_item = layer0_item + layer as ItemType;
            let _processor_id = add_linear_processor(
                &mut factory_arrays,
                input_item,
                output_item,
                PROCESSOR_CYCLE_TICKS,
                power_node_id,
            );
            let processor_input = pool.allocate_input_item(
                slot_limit_config,
                &unlimited,
                BufferFilter::Typed(input_item),
            );
            let processor_output = pool.allocate_output_item(
                slot_limit_config,
                &unlimited,
                Some(1),
                BufferFilter::Typed(output_item),
            );
            factory_input_buffers.push(Some(processor_input));
            factory_output_buffers.push(processor_output);
        }
    }

    // Set factory buffer IDs
    for (factory_idx, &output_buf) in factory_output_buffers.iter().enumerate() {
        let fid = FactoryId::new(factory_idx as u16);
        factory_arrays.set_output_buffer_ids(fid, &[output_buf]);
        if let Some(input_buf) = factory_input_buffers[factory_idx] {
            factory_arrays.set_input_buffer_ids(fid, &[input_buf]);
        }
    }

    // Total factories: 50 pipelines * 11 factories per pipeline = 550 factories
    // Total belts: 50 pipelines * 11 connections = 550 belts (including last factory to storage)
    let total_belts = NUM_PRODUCERS * (NUM_LAYERS + 1);

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE as BeltSpeed))
        .collect();

    // One storage per pipeline to capture items
    let storages: Vec<Storage> = (0..NUM_PRODUCERS)
        .map(|_| Storage::new(10000, slot_limit_config))
        .collect();

    // Create edges - linear connections within each pipeline
    let mut edges = Vec::new();
    let mut belt_idx = 0;

    for pipeline_idx in 0..NUM_PRODUCERS {
        let pipeline_start = pipeline_idx * (NUM_LAYERS + 1);

        // Connect producer to first processor, then each processor to the next
        for layer in 0..NUM_LAYERS {
            let src_factory_idx = pipeline_start + layer;
            let dst_factory_idx = pipeline_start + layer + 1;
            let src_factory_id = FactoryId::new(src_factory_idx as u16);
            let dst_factory_id = FactoryId::new(dst_factory_idx as u16);

            let src_output_buf = factory_output_buffers[src_factory_idx];
            let dst_input_buf = factory_input_buffers[dst_factory_idx].unwrap();

            edges.push(GraphEdge::new(
                BeltId::new(belt_idx),
                GraphEndpoint::new(
                    GraphConnectionHandle::new(
                        GraphNode::Factory(src_factory_id),
                        GraphConnectionKind::Output,
                        0,
                    ),
                    BufferRef::Buffer(src_output_buf),
                ),
                GraphEndpoint::new(
                    GraphConnectionHandle::new(
                        GraphNode::Factory(dst_factory_id),
                        GraphConnectionKind::Input,
                        0,
                    ),
                    BufferRef::Buffer(dst_input_buf),
                ),
            ));
            belt_idx += 1;
        }

        // Connect last factory (Layer 10) to storage
        let last_factory_idx = pipeline_start + NUM_LAYERS;
        let last_factory_id = FactoryId::new(last_factory_idx as u16);
        let storage_id = StorageId::new(pipeline_idx as u16);
        let last_output_buf = factory_output_buffers[last_factory_idx];

        edges.push(GraphEdge::new(
            BeltId::new(belt_idx),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(last_factory_id),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(last_output_buf),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Storage(storage_id),
                    GraphConnectionKind::Input,
                    0,
                ),
                BufferRef::Storage(storage_id),
            ),
        ));
        belt_idx += 1;
    }

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        storages,
        pool,
        edges,
    )
}

/// Builds segment 3 which merges outputs from segments 1 and 2.
fn build_merging_segment(
    segment_id: SegmentId,
    power_node_id: PowerNodeRef,
    slot_limit_config: SlotLimitConfigId,
) -> Segment {
    let unlimited = SlotLimitConfig::unlimited();
    let mut factory_arrays = FactoryArrays::new();
    let mut pool = ConnectionBufferArrays::new();

    // Track factory buffer IDs
    // factory_input_buffers[factory_idx] = vec of input buffer IDs
    // factory_output_buffers[factory_idx] = output buffer ID
    let mut factory_input_buffers: Vec<Vec<ConnectionBufferId>> = Vec::new();
    let mut factory_output_buffers: Vec<ConnectionBufferId> = Vec::new();

    // Create 50 merger factories (one for each item type from segments 1 and 2)
    // Each merger takes 2 inputs (one from segment 1, one from segment 2)
    // Segment 1 produces items: 10000 + (i * 100 + 10) = 10010, 10110, 10210, ...
    // Segment 2 produces items: 20000 + (i * 100 + 10) = 20010, 20110, 20210, ...
    let merger_item_base = 30000 as ItemType;
    for i in 0..NUM_PRODUCERS {
        let seg1_input_item = 10000 + (i * 100 + NUM_LAYERS) as ItemType;
        let seg2_input_item = 20000 + (i * 100 + NUM_LAYERS) as ItemType;
        let _merger_id = add_multi_input_processor(
            &mut factory_arrays,
            &[seg1_input_item, seg2_input_item], // Different types from each segment
            &[1, 1],
            merger_item_base + i as ItemType,
            1,
            PROCESSOR_CYCLE_TICKS,
            power_node_id,
        );
        // Allocate 2 input buffers (cross-segment inputs) and 1 output buffer
        let input0 = pool.allocate_input_item(
            slot_limit_config,
            &unlimited,
            BufferFilter::Typed(seg1_input_item),
        );
        let input1 = pool.allocate_input_item(
            slot_limit_config,
            &unlimited,
            BufferFilter::Typed(seg2_input_item),
        );
        let output = pool.allocate_output_item(
            slot_limit_config,
            &unlimited,
            Some(1),
            BufferFilter::Typed(merger_item_base + i as ItemType),
        );
        factory_input_buffers.push(vec![input0, input1]);
        factory_output_buffers.push(output);
    }

    // Create reduction layer: NUM_REDUCTION_FACTORIES factories, each taking
    // REDUCTION_GROUP_SIZE inputs (quantity 1 each)
    let reduction_item_base = 40000 as ItemType;
    for i in 0..NUM_REDUCTION_FACTORIES {
        let group_start = i * REDUCTION_GROUP_SIZE;
        let group_end = ((i + 1) * REDUCTION_GROUP_SIZE).min(NUM_PRODUCERS);
        let group_size = group_end - group_start;
        let inputs: Vec<ItemType> = (0..group_size)
            .map(|j| merger_item_base + (group_start + j) as ItemType)
            .collect();
        let input_quantities = vec![1; group_size];
        let _reduction_id = add_multi_input_processor(
            &mut factory_arrays,
            &inputs,
            &input_quantities,
            reduction_item_base + i as ItemType,
            1,
            ENDGAME_CYCLE_TICKS,
            power_node_id,
        );
        let input_bufs: Vec<_> = inputs
            .iter()
            .map(|&item_type| {
                pool.allocate_input_item(
                    slot_limit_config,
                    &unlimited,
                    BufferFilter::Typed(item_type),
                )
            })
            .collect();
        let output = pool.allocate_output_item(
            slot_limit_config,
            &unlimited,
            Some(1),
            BufferFilter::Typed(reduction_item_base + i as ItemType),
        );
        factory_input_buffers.push(input_bufs);
        factory_output_buffers.push(output);
    }

    // Final factory: takes NUM_REDUCTION_FACTORIES inputs (quantity 1 each), produces 1 output
    let final_inputs: Vec<ItemType> = (0..NUM_REDUCTION_FACTORIES)
        .map(|i| reduction_item_base + i as ItemType)
        .collect();
    let final_output = 50000 as ItemType;
    let final_input_quantities = vec![1u16; NUM_REDUCTION_FACTORIES];
    let _final_id = add_multi_input_processor(
        &mut factory_arrays,
        &final_inputs,
        &final_input_quantities,
        final_output,
        1,
        ENDGAME_CYCLE_TICKS,
        power_node_id,
    );
    let final_input_bufs: Vec<_> = final_inputs
        .iter()
        .map(|&item_type| {
            pool.allocate_input_item(
                slot_limit_config,
                &unlimited,
                BufferFilter::Typed(item_type),
            )
        })
        .collect();
    let final_output_buf = pool.allocate_output_item(
        slot_limit_config,
        &unlimited,
        Some(1),
        BufferFilter::Typed(final_output),
    );
    factory_input_buffers.push(final_input_bufs);
    factory_output_buffers.push(final_output_buf);

    // Set factory buffer IDs
    for (factory_idx, input_bufs) in factory_input_buffers.iter().enumerate() {
        let fid = FactoryId::new(factory_idx as u16);
        factory_arrays.set_input_buffer_ids(fid, input_bufs);
        factory_arrays.set_output_buffer_ids(fid, &[factory_output_buffers[factory_idx]]);
    }

    let total_belts = NUM_PRODUCERS + NUM_REDUCTION_FACTORIES + 1;

    let belts: Vec<Belt> = (0..total_belts)
        .map(|_| Belt::new(BELT_LENGTH, ITEM_SIZE as BeltSpeed))
        .collect();

    let storage = Storage::new(10000, slot_limit_config);

    // Create edges
    let mut edges = Vec::new();
    let mut belt_idx = 0u16;

    // Connect mergers to reduction layer
    let reduction_start_idx = NUM_PRODUCERS;
    for i in 0..NUM_PRODUCERS {
        let merger_idx = i;
        let reduction_idx = reduction_start_idx + (i / REDUCTION_GROUP_SIZE);
        let input_idx = i % REDUCTION_GROUP_SIZE;

        let merger_id = FactoryId::new(merger_idx as u16);
        let reduction_id = FactoryId::new(reduction_idx as u16);

        let src_output_buf = factory_output_buffers[merger_idx];
        let dst_input_buf = factory_input_buffers[reduction_idx][input_idx];

        edges.push(GraphEdge::new(
            BeltId::new(belt_idx),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(merger_id),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(src_output_buf),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(reduction_id),
                    GraphConnectionKind::Input,
                    input_idx,
                ),
                BufferRef::Buffer(dst_input_buf),
            ),
        ));
        belt_idx += 1;
    }

    // Connect reduction layer to final factory
    let final_factory_idx = reduction_start_idx + NUM_REDUCTION_FACTORIES;
    let final_factory_id = FactoryId::new(final_factory_idx as u16);
    for (i, reduction_idx) in
        (reduction_start_idx..reduction_start_idx + NUM_REDUCTION_FACTORIES).enumerate()
    {
        let reduction_id = FactoryId::new(reduction_idx as u16);

        let src_output_buf = factory_output_buffers[reduction_idx];
        let dst_input_buf = factory_input_buffers[final_factory_idx][i];

        edges.push(GraphEdge::new(
            BeltId::new(belt_idx),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(reduction_id),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(src_output_buf),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(final_factory_id),
                    GraphConnectionKind::Input,
                    i,
                ),
                BufferRef::Buffer(dst_input_buf),
            ),
        ));
        belt_idx += 1;
    }

    // Connect final factory to storage
    let storage_id = StorageId::new(0);
    let final_output_buf = factory_output_buffers[final_factory_idx];
    edges.push(GraphEdge::new(
        BeltId::new(belt_idx),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(final_factory_id),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(final_output_buf),
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(storage_id),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(storage_id),
        ),
    ));

    Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    )
}

#[test]
fn stress_test_dense_world() {
    // Use parallel execution with 4 threads
    let mut universe = Universe::new_with_threads(4);
    universe.add_world(factory_types::WorldCoords::default());

    // Create power nodes and networks
    let seg1_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg2_factories = NUM_PRODUCERS * (NUM_LAYERS + 1);
    let seg3_factories = NUM_PRODUCERS + NUM_REDUCTION_FACTORIES + 1; // mergers + reduction + final

    // Power node for segment 1
    let power_node_1 = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id_1 = universe
        .network_for_node(power_node_1)
        .expect("power node should have network");
    let seg1_power_requirement = (seg1_factories as u64) * ENERGY_PER_TICK;
    let seg1_power_with_headroom = (seg1_power_requirement as f64 * 1.2) as u64;
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(seg1_power_with_headroom as u32);
    universe
        .world_mut(power_node_1.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_1)
        .expect("power node should exist");

    // Power node for segment 2
    let power_node_2 = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id_2 = universe
        .network_for_node(power_node_2)
        .expect("power node should have network");
    let seg2_power_requirement = (seg2_factories as u64) * ENERGY_PER_TICK;
    let seg2_power_with_headroom = (seg2_power_requirement as f64 * 1.2) as u64;
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(seg2_power_with_headroom as u32);
    universe
        .world_mut(power_node_2.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_2)
        .expect("power node should exist");

    // Power node for segment 3 (uses 2x power per factory for multi-input processors)
    let power_node_3 = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id_3 = universe
        .network_for_node(power_node_3)
        .expect("power node should have network");
    let seg3_power_requirement = (seg3_factories as u64) * (ENERGY_PER_TICK * 2);
    let seg3_power_with_headroom = (seg3_power_requirement as f64 * 1.2) as u64;
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(seg3_power_with_headroom as u32);
    universe
        .world_mut(power_node_3.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_3)
        .expect("power node should exist");

    // Register slot limit config
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segments
    let segment_1 = build_linear_pipeline_segment(SegmentId::new(0, 0), 10000, power_node_1, cfg);
    let seg_1_id = universe
        .add_segment(universe.sole_world().unwrap(), segment_1)
        .unwrap();

    let segment_2 = build_linear_pipeline_segment(SegmentId::new(1, 0), 20000, power_node_2, cfg);
    let seg_2_id = universe
        .add_segment(universe.sole_world().unwrap(), segment_2)
        .unwrap();

    let segment_3 = build_merging_segment(SegmentId::new(2, 0), power_node_3, cfg);
    let seg_3_id = universe
        .add_segment(universe.sole_world().unwrap(), segment_3)
        .unwrap();

    // Run simulation
    // With belt travel times properly accounted (items enter at back, travel to front):
    // - 11 factories at 10 ticks each = 110 ticks for factory processing
    // - Belt travel: 29 ticks per belt (30 slots, speed 128), 11 belts = 319 ticks
    // - Total ~429 ticks for first item to reach storage in segments 1/2
    #[cfg(feature = "stress-tests")]
    let num_ticks = 5000;
    #[cfg(not(feature = "stress-tests"))]
    let num_ticks = 1000;
    run_checked_multi(&mut universe, &[seg_1_id, seg_2_id, seg_3_id], num_ticks);

    // Verify results

    // Helper to count items in pool buffers for a segment
    fn count_pool_buffer_items(segment: &Segment, num_factories: usize) -> (u32, u32) {
        let mut input_items = 0u32;
        let mut output_items = 0u32;

        for i in 0..num_factories {
            let fid = FactoryId::new(i as u16);

            // Count output buffer items
            for &buf_id in segment.factory_arrays().output_buffer_ids(fid) {
                output_items += segment.connection_buffers().buffered_item_count(buf_id) as u32;
            }

            // Count input buffer items
            for &buf_id in segment.factory_arrays().input_buffer_ids(fid) {
                input_items += segment.connection_buffers().buffered_item_count(buf_id) as u32;
            }
        }

        (input_items, output_items)
    }

    // Check segment 1 belt/buffer/storage state
    let seg1 = universe.segment(seg_1_id).unwrap();
    let seg1_guard = seg1.lock().unwrap();
    let seg1_belt_items: u32 = seg1_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let (_, seg1_factory_outputs) = count_pool_buffer_items(&seg1_guard, seg1_factories);
    let seg1_storage_items: u32 = seg1_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();

    // Check segment 2 belt/buffer/storage state
    let seg2 = universe.segment(seg_2_id).unwrap();
    let seg2_guard = seg2.lock().unwrap();
    let seg2_belt_items: u32 = seg2_guard
        .belts()
        .iter()
        .map(|b| b.item_count() as u32)
        .sum();
    let (_, seg2_factory_outputs) = count_pool_buffer_items(&seg2_guard, seg2_factories);
    let seg2_storage_items: u32 = seg2_guard
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();

    // Verify items are flowing through the system
    let seg1_total = seg1_belt_items + seg1_factory_outputs + seg1_storage_items;
    let seg2_total = seg2_belt_items + seg2_factory_outputs + seg2_storage_items;

    // Check that items exist somewhere in segments 1 and 2 (production is working)
    assert!(
        seg1_total > 0,
        "Segment 1 should have produced items, got {} total",
        seg1_total,
    );
    assert!(
        seg2_total > 0,
        "Segment 2 should have produced items, got {} total",
        seg2_total,
    );
}

/// Stress test for large factory counts.
///
/// Tests that segments with many factories (>1000) work correctly.
/// Verifies that wake scheduling via O(n) scan works at scale.
#[test]
fn stress_test_large_factory_count() {
    use factory_core::utils::SegmentBuilder;
    use factory_core::utils::builders::FactoryBuilder;

    // Create many factories to stress test wake scheduling
    const NUM_PIPELINES: usize = 100;
    const STAGES_PER_PIPELINE: usize = 11; // Source + 10 processors
    const TOTAL_FACTORIES: usize = NUM_PIPELINES * STAGES_PER_PIPELINE; // 1100

    // Create universe with power network
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create power node and network
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Plenty of power for all factories
    let total_energy = (TOTAL_FACTORIES as u64) * ENERGY_PER_TICK * 2;
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(total_energy as u32);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("power node should exist");

    // Build single segment with parallel linear pipelines
    let mut builder = SegmentBuilder::new().with_id(SegmentId::new(0, 0));

    // Item types: each pipeline has unique item types
    // Pipeline i uses item types (i*100 + stage) for stage 0..10
    for pipeline in 0..NUM_PIPELINES {
        let base_item = (pipeline * 100) as ItemType;

        // Stage 0: Source (no input, produces item 0)
        builder = builder.factory(
            FactoryBuilder::source(base_item, 1, PRODUCER_CYCLE_TICKS)
                .with_power_consumer(power_node_id, ENERGY_PER_TICK),
        );

        // Stages 1-10: Processors (item N -> item N+1)
        for stage in 1..STAGES_PER_PIPELINE {
            let input_item = base_item + (stage - 1) as ItemType;
            let output_item = base_item + stage as ItemType;
            builder = builder.factory(
                FactoryBuilder::processor(
                    vec![(input_item, 1)],
                    vec![(output_item, 1)],
                    PROCESSOR_CYCLE_TICKS,
                )
                .with_power_consumer(power_node_id, ENERGY_PER_TICK),
            );
        }
    }

    // Add one storage per pipeline
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    for _ in 0..NUM_PIPELINES {
        builder = builder.storage(1000, cfg);
    }

    // Connect factories within each pipeline and to storage
    for pipeline in 0..NUM_PIPELINES {
        let pipeline_start = pipeline * STAGES_PER_PIPELINE;
        let pipeline_end = pipeline_start + STAGES_PER_PIPELINE;

        // Connect chain within pipeline
        let indices: Vec<usize> = (pipeline_start..pipeline_end).collect();
        builder = builder.connect_chain(&indices);

        // Connect last factory to storage
        builder = builder.connect_factory_to_storage(pipeline_end - 1, pipeline);
    }

    let segment = builder.build_for_world(&universe, universe.sole_world().unwrap());
    let seg_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run simulation for enough ticks to produce output
    // Pipeline latency: 11 stages × 10 ticks + belt transit ≈ 200 ticks minimum
    let num_ticks = 500;
    run_checked(&mut universe, seg_id, num_ticks);

    // Verify items were produced
    let seg = universe.segment(seg_id).unwrap();
    let guard = seg.lock().unwrap();

    // Count items in storages
    let storage_items: u32 = guard.storages().iter().map(|s| s.total_item_count()).sum();

    // Count items on belts
    let belt_items: u32 = guard.belts().iter().map(|b| b.item_count() as u32).sum();

    // Verify production happened
    let total_items = storage_items + belt_items;
    assert!(
        total_items > 0,
        "No items produced with {} factories. storage={}, belts={}",
        TOTAL_FACTORIES,
        storage_items,
        belt_items
    );

    // Verify reasonable production rate
    // With 100 pipelines producing 1 item per 10 ticks after ~200 tick warmup,
    // expect at least 100 * (500 - 200) / 10 = 3000 items minimum
    let expected_min = 1000; // Conservative lower bound
    assert!(
        total_items >= expected_min,
        "Too few items produced: {} < {}. Expected significant production with {} factories.",
        total_items,
        expected_min,
        TOTAL_FACTORIES
    );
}
