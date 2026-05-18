//! Stress test for high fan-in belt configurations.
//!
//! 50 source factories each producing a different item type all converge on a
//! single processor factory that requires all 50 inputs per cycle. This creates
//! heavy contention on connection buffers and exercises belt scheduling under
//! extreme convergence ratios (50:1). Factories run without power requirements.

use super::super::common::run_checked;
use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig,
    SlotLimitConfigRegistry, Storage,
};
use factory_core::production::FactoryArrays;
use factory_core::production::factory::{FactoryConfig, Recipe};
use factory_core::world::Universe;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_spatial::SpatialSim;
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, FactoryId, ITEM_SIZE, ItemBatch, PowerRole, SlotLimitConfigId,
    StorageId,
};

#[cfg(feature = "stress-tests")]
const NUM_PRODUCERS: usize = 50;
#[cfg(not(feature = "stress-tests"))]
const NUM_PRODUCERS: usize = 10;

const CYCLE_TICKS: u16 = 10;

#[cfg(feature = "stress-tests")]
const SIMULATION_TICKS: u32 = 2500;
#[cfg(not(feature = "stress-tests"))]
const SIMULATION_TICKS: u32 = 200;

const LARGE_STORAGE_CAPACITY: u32 = 1_000_000;

/// Creates a test with 50 producers and 1 consumer that needs all 50 inputs
/// Runs for 2500 ticks with large storage and no power requirements.
#[test]
fn dense_connection_50_inputs() {
    let mut universe = Universe::new();
    // factory-spatial Step 5c-ii (Pass 3, §3.3): a paired
    // `SpatialSim::new()` — `run_checked` ticks via `SpatialSim::tick`,
    // which `expect`s a `segment_spatial` entry per segment, so the
    // segment must be added through `spatial.add_segment` (delegates
    // to `Universe::add_segment` then seeds the spatial state). For
    // this NON-drone stress segment the empty server `SpatialSim` is
    // byte-identical to the pre-move `universe.run()`.
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segment (no power network needed - factories run freely)
    let segment = build_dense_segment(cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for many ticks to exercise belt scheduling under high fan-in
    run_checked(&mut universe, &mut spatial, segment_id, SIMULATION_TICKS);

    // Check that we didn't crash and produced something
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    // With 50 producers each producing 1 item per 10 ticks,
    // and a processor that consumes all 50 to make 1 output per 10 ticks,
    // we expect roughly SIMULATION_TICKS / CYCLE_TICKS = 250 items (minus startup time)
    assert!(
        storage_items > 0,
        "Expected some items in storage after {} ticks",
        SIMULATION_TICKS
    );
}

/// Same high fan-in scenario with mixed belt speeds to exercise timing edge cases
#[test]
fn dense_connection_various_belt_speeds() {
    let mut universe = Universe::new();
    // factory-spatial Step 5c-ii (Pass 3, §3.3): paired `SpatialSim`
    // (see `dense_connection_50_inputs` for the seed rationale).
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Build segment with various belt speeds (no power network)
    let segment = build_dense_segment_with_speeds(cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for many ticks
    run_checked(&mut universe, &mut spatial, segment_id, SIMULATION_TICKS);

    // Check that we didn't crash and produced something
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    assert!(
        storage_items > 0,
        "Expected some items in storage after {} ticks",
        SIMULATION_TICKS
    );
}

/// Builds a segment with NUM_PRODUCERS source factories and 1 processor
/// No power requirements - factories run freely.
fn build_dense_segment(slot_limit_cfg: SlotLimitConfigId) -> Segment {
    let (_registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut factory_arrays = FactoryArrays::new();
    let mut pool = ConnectionBufferArrays::new();

    // Track buffer IDs for each producer's output
    let mut producer_output_buffers = Vec::new();
    // Track buffer IDs for processor's inputs
    let mut processor_input_buffers = Vec::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    // No power requirements
    for item_type in 1..=NUM_PRODUCERS as u16 {
        // Allocate output buffer for this producer (for belt endpoints)
        let output_buffer = pool.allocate_output_item(
            slot_limit_cfg,
            Some(1),
            factory_core::logistics::buffer::BufferFilter::Typed(item_type),
        );
        producer_output_buffers.push(output_buffer);

        // Allocate input buffer for processor (for belt endpoints)
        let input_buffer = pool.allocate_input_item(
            slot_limit_cfg,
            factory_core::logistics::buffer::BufferFilter::Typed(item_type),
        );
        processor_input_buffers.push(input_buffer);

        factory_arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![],
                    vec![ItemBatch {
                        item_type,
                        quantity: 1,
                    }],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
                fluid_inputs: Vec::new(),
                fluid_outputs: Vec::new(),
            },
            CYCLE_TICKS,
            slot_limit_cfg,
        );
    }

    // Allocate output buffer for processor (for belt endpoints)
    let processor_output_buffer = pool.allocate_output_item(
        slot_limit_cfg,
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(100),
    );

    // Create 1 processor factory that needs all 50 inputs
    let input_requirements: Vec<ItemBatch> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| ItemBatch {
            item_type,
            quantity: 1,
        })
        .collect();

    let processor_id = factory_arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                input_requirements,
                vec![ItemBatch {
                    item_type: 100, // Output item
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        CYCLE_TICKS,
        slot_limit_cfg,
    );

    // Set factory buffer IDs (for pool-based execution path)
    for (producer_idx, &output_buf) in producer_output_buffers.iter().enumerate() {
        let producer_id = FactoryId::new(producer_idx as u16);
        factory_arrays.set_output_buffer_ids(producer_id, &[output_buf]);
    }
    factory_arrays.set_input_buffer_ids(processor_id, &processor_input_buffers);
    factory_arrays.set_output_buffer_ids(processor_id, &[processor_output_buffer]);

    // Create belts - one for each producer -> processor connection, plus one for output
    let mut belts: Vec<Belt> = (0..NUM_PRODUCERS)
        .map(|_| Belt::new(ITEM_SIZE as BeltDistance * 4, ITEM_SIZE as BeltSpeed))
        .collect();

    // Add output belt
    belts.push(Belt::new(
        ITEM_SIZE as BeltDistance * 4,
        ITEM_SIZE as BeltSpeed,
    ));

    // Create large storage
    let storage = Storage::new(LARGE_STORAGE_CAPACITY, slot_limit_cfg);

    // Create edges: each producer -> processor
    let mut edges: Vec<GraphEdge> = Vec::new();
    for producer_idx in 0..NUM_PRODUCERS {
        edges.push(GraphEdge::new(
            BeltId::new(producer_idx as u16),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(producer_idx as u16)),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(producer_output_buffers[producer_idx]),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(NUM_PRODUCERS as u16)), // The processor
                    GraphConnectionKind::Input,
                    producer_idx,
                ),
                BufferRef::Buffer(processor_input_buffers[producer_idx]),
            ),
        ));
    }

    // Add edge from processor to storage
    let storage_id = StorageId::new(0);
    edges.push(GraphEdge::new(
        BeltId::new(NUM_PRODUCERS as u16),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(NUM_PRODUCERS as u16)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(processor_output_buffer),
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

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    )
}

/// Builds a segment with various belt speeds to test different conditions
/// No power requirements - factories run freely.
fn build_dense_segment_with_speeds(slot_limit_cfg: SlotLimitConfigId) -> Segment {
    let (_registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut factory_arrays = FactoryArrays::new();
    let mut pool = ConnectionBufferArrays::new();

    // Track buffer IDs for each producer's output
    let mut producer_output_buffers = Vec::new();
    // Track buffer IDs for processor's inputs
    let mut processor_input_buffers = Vec::new();

    // Create NUM_PRODUCERS source factories (item types 1..=50)
    for item_type in 1..=NUM_PRODUCERS as u16 {
        // Allocate output buffer for this producer (for belt endpoints)
        let output_buffer = pool.allocate_output_item(
            slot_limit_cfg,
            Some(1),
            factory_core::logistics::buffer::BufferFilter::Typed(item_type),
        );
        producer_output_buffers.push(output_buffer);

        // Allocate input buffer for processor (for belt endpoints)
        let input_buffer = pool.allocate_input_item(
            slot_limit_cfg,
            factory_core::logistics::buffer::BufferFilter::Typed(item_type),
        );
        processor_input_buffers.push(input_buffer);

        factory_arrays.add_from_config(
            FactoryConfig {
                recipe: Some(Recipe::new(
                    vec![],
                    vec![ItemBatch {
                        item_type,
                        quantity: 1,
                    }],
                )),
                power_role: PowerRole::None,
                power_node_id: None,
                network_id: None,
                fluid_inputs: Vec::new(),
                fluid_outputs: Vec::new(),
            },
            CYCLE_TICKS,
            slot_limit_cfg,
        );
    }

    // Allocate output buffer for processor (for belt endpoints)
    let processor_output_buffer = pool.allocate_output_item(
        slot_limit_cfg,
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(100),
    );

    // Create 1 processor factory that needs all 50 inputs
    let input_requirements: Vec<ItemBatch> = (1..=NUM_PRODUCERS as u16)
        .map(|item_type| ItemBatch {
            item_type,
            quantity: 1,
        })
        .collect();

    let processor_id = factory_arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                input_requirements,
                vec![ItemBatch {
                    item_type: 100, // Output item
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        CYCLE_TICKS,
        slot_limit_cfg,
    );

    // Set factory buffer IDs (for pool-based execution path)
    for (producer_idx, &output_buf) in producer_output_buffers.iter().enumerate() {
        let producer_id = FactoryId::new(producer_idx as u16);
        factory_arrays.set_output_buffer_ids(producer_id, &[output_buf]);
    }
    factory_arrays.set_input_buffer_ids(processor_id, &processor_input_buffers);
    factory_arrays.set_output_buffer_ids(processor_id, &[processor_output_buffer]);

    // Create belts with DIFFERENT SPEEDS - this tests various timing scenarios
    // Note: Belt speed cannot exceed ITEM_SIZE due to router throughput limits
    let mut belts: Vec<Belt> = Vec::new();
    for i in 0..NUM_PRODUCERS {
        // Vary the belt speeds within valid range (1 to ITEM_SIZE)
        let speed: BeltSpeed = match i % 4 {
            0 => (ITEM_SIZE / 4) as BeltSpeed, // Slow (takes 4 ticks per item)
            1 => (ITEM_SIZE / 2) as BeltSpeed, // Medium-slow
            2 => ITEM_SIZE as BeltSpeed,       // Normal (max speed)
            3 => (ITEM_SIZE / 8) as BeltSpeed, // Very slow
            _ => ITEM_SIZE as BeltSpeed,
        };
        belts.push(Belt::new(ITEM_SIZE as BeltDistance * 10, speed));
    }

    // Add output belt
    belts.push(Belt::new(
        ITEM_SIZE as BeltDistance * 4,
        ITEM_SIZE as BeltSpeed,
    ));

    // Create large storage
    let storage = Storage::new(LARGE_STORAGE_CAPACITY, slot_limit_cfg);

    // Create edges: each producer -> processor
    let mut edges: Vec<GraphEdge> = Vec::new();
    for producer_idx in 0..NUM_PRODUCERS {
        edges.push(GraphEdge::new(
            BeltId::new(producer_idx as u16),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(producer_idx as u16)),
                    GraphConnectionKind::Output,
                    0,
                ),
                BufferRef::Buffer(producer_output_buffers[producer_idx]),
            ),
            GraphEndpoint::new(
                GraphConnectionHandle::new(
                    GraphNode::Factory(FactoryId::new(NUM_PRODUCERS as u16)), // The processor
                    GraphConnectionKind::Input,
                    producer_idx,
                ),
                BufferRef::Buffer(processor_input_buffers[producer_idx]),
            ),
        ));
    }

    // Add edge from processor to storage
    let storage_id = StorageId::new(0);
    edges.push(GraphEdge::new(
        BeltId::new(NUM_PRODUCERS as u16),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(NUM_PRODUCERS as u16)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(processor_output_buffer),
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

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    )
}
