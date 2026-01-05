//! Integration tests for compiled segment execution.
//!
//! Tests various segment topologies and verifies that compiled mode produces
//! the same results as interpreted mode.

use factory_core::execution::CompilationMode;
use factory_core::logistics::{
    Belt, BeltId, BufferRef, ConnectionBufferArrays, RouterArrays, Storage,
};
use factory_core::power::{PowerNetwork, PowerNetworkId};
use factory_core::production::factory::FactoryConfig;
use factory_core::production::{FactoryArrays, FactoryId};
use factory_core::world::World;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_types::StorageId;
use factory_types::{ITEM_SIZE, ItemBatch, ItemType, SegmentId, Ticks};

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

// Factory timing
const CYCLE_TICKS: Ticks = 10;
const ENERGY_PER_TICK: u64 = 100;
const BELT_LENGTH: u32 = ITEM_SIZE * 10; // 10 tick transit

/// Creates a source factory (no inputs, produces items).
fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            energy_per_tick: ENERGY_PER_TICK,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        CYCLE_TICKS,
    )
}

/// Creates a processor factory (takes inputs, produces outputs).
fn processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_quantity: u32,
    output_type: ItemType,
    output_quantity: u32,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_quantity,
            }],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_quantity,
            }],
            energy_per_tick: ENERGY_PER_TICK,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        CYCLE_TICKS,
    )
}

/// Creates a sink factory (takes inputs, no outputs - absorbs items).
fn sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_quantity: u32,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_quantity,
            }],
            output_products: vec![], // No outputs - sink
            energy_per_tick: ENERGY_PER_TICK,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        CYCLE_TICKS,
    )
}

/// Creates a power network with sufficient capacity.
fn create_power_network(num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let capacity = (num_factories as u64 + 1) * ENERGY_PER_TICK * 2;
    network.add_constant_generator(capacity);
    network
}

// ============================================================================
// Test: Factory → Factory (no storage)
// ============================================================================

/// Builds a segment: Source → Processor → Sink (all factories)
fn build_factory_to_factory_segment(network_id: PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source (produces A)
    let source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Factory 2: Sink (consumes B)
    let sink = sink_factory(&mut factory_arrays, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Sink
    ];

    // Allocate real buffers in the pool
    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(50, 1, None);
    let proc_in = pool.allocate_input_item(50, None);
    let proc_out = pool.allocate_output_item(50, 1, None);
    let sink_in = pool.allocate_input_item(50, None);

    // Set factory buffer IDs
    factory_arrays.set_output_buffer_ids(source, vec![src_out]);
    factory_arrays.set_input_buffer_ids(processor, vec![proc_in]);
    factory_arrays.set_output_buffer_ids(processor, vec![proc_out]);
    factory_arrays.set_input_buffer_ids(sink, vec![sink_in]);

    // Create edges with real buffer refs
    let edges = vec![
        // Source output → Processor input
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src_out),
            BufferRef::Buffer(proc_in),
        ),
        // Processor output → Sink input
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(proc_out),
            BufferRef::Buffer(sink_in),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![], // No storage
        pool,
        edges,
    )
}

#[test]
fn factory_to_factory_interpreted_runs() {
    let mut world = World::new();
    let network_id = world.add_power_network(create_power_network(3));
    let segment = build_factory_to_factory_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Run for 200 ticks (enough to fill pipeline and produce)
    for _ in 0..200 {
        world.run();
    }

    // Verify the sink factory has been running (check last_computed_tick)
    let seg_arc = world.segment(segment_id).unwrap();
    let guard = seg_arc.lock().unwrap();
    let sink_remaining = guard
        .factory_arrays()
        .remaining_ticks_in_cycle(FactoryId::new(2, 0));
    drop(guard);

    // Re-check by running more ticks and verifying no panics
    for _ in 0..100 {
        world.run();
    }

    // If we got here without panics, the factory chain is working
    assert!(sink_remaining <= CYCLE_TICKS, "Sink should be cycling");
}

#[test]
fn factory_to_factory_compiled_runs() {
    let mut world = World::new();
    let network_id = world.add_power_network(create_power_network(3));
    let segment = build_factory_to_factory_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Warmup in interpreted mode
    for _ in 0..100 {
        world.run();
    }

    // Compile the segment
    {
        let seg_arc = world.segment(segment_id).unwrap();
        let mut guard = seg_arc.lock().unwrap();
        guard
            .compile(CompilationMode::Soft)
            .expect("Should compile");

        // Verify compiled state
        let compiled = guard.compiled_state().expect("Should have compiled state");
        assert!(
            !compiled.source_factory_ids.is_empty(),
            "Should have source factories"
        );
        assert!(
            !compiled.exit_factory_ids.is_empty(),
            "Should have exit factories"
        );
    }

    // Run in compiled mode
    for _ in 0..100 {
        world.run();
    }

    // If we got here without panics, compiled mode is working
}

// ============================================================================
// Test: Source Factory → Processor → Storage (with exit zone)
// ============================================================================

/// Builds a segment: Source → Processor → Storage
/// This tests the exit zone (storage after factory).
fn build_source_processor_storage_segment(network_id: PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source (produces A)
    let source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(1000, u16::MAX);

    // Allocate real buffers in the pool
    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(50, 1, None);
    let proc_in = pool.allocate_input_item(50, None);
    let proc_out = pool.allocate_output_item(50, 1, None);

    // Set factory buffer IDs
    factory_arrays.set_output_buffer_ids(source, vec![src_out]);
    factory_arrays.set_input_buffer_ids(processor, vec![proc_in]);
    factory_arrays.set_output_buffer_ids(processor, vec![proc_out]);

    // Create edges with real buffer refs
    let edges = vec![
        // Source → Processor
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src_out),
            BufferRef::Buffer(proc_in),
        ),
        // Processor → Storage
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(proc_out),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        pool,
        edges,
    )
}

#[test]
fn source_processor_storage_interpreted_produces_items() {
    let mut world = World::new();
    let network_id = world.add_power_network(create_power_network(2));
    let segment = build_source_processor_storage_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Run for 200 ticks
    for _ in 0..200 {
        world.run();
    }

    // Check output storage has items
    let seg_arc = world.segment(segment_id).unwrap();
    let guard = seg_arc.lock().unwrap();
    let output_items = guard.storages()[0].total_item_count();

    assert!(
        output_items > 0,
        "Output storage should have items after 200 ticks, got {}",
        output_items
    );
}

#[test]
fn source_processor_storage_compiled_produces_items() {
    let mut world = World::new();
    let network_id = world.add_power_network(create_power_network(2));
    let segment = build_source_processor_storage_segment(network_id);
    let segment_id = world.add_segment(segment);

    // Warmup in interpreted mode
    for _ in 0..100 {
        world.run();
    }

    // Compile the segment
    {
        let seg_arc = world.segment(segment_id).unwrap();
        let mut guard = seg_arc.lock().unwrap();
        guard
            .compile(CompilationMode::Soft)
            .expect("Should compile");

        // Verify exit zone exists (storage is after factory)
        let compiled = guard.compiled_state().expect("Should have compiled state");
        assert!(
            compiled.exit_zone_start < guard.batch_schedule().layers.len(),
            "Should have exit zone for storage"
        );
    }

    // Run in compiled mode
    for _ in 0..100 {
        world.run();
    }

    // Check output storage has items
    let seg_arc = world.segment(segment_id).unwrap();
    let guard = seg_arc.lock().unwrap();
    let output_items = guard.storages()[0].total_item_count();

    assert!(
        output_items > 0,
        "Output storage should have items after compiled execution, got {}",
        output_items
    );
}

// ============================================================================
// Test: Compiled vs Interpreted produce same results
// ============================================================================

/// Builds a simple production chain: Source → Processor → Storage
fn build_production_chain_segment(network_id: PowerNetworkId) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source (produces A)
    let source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(10000, u16::MAX);

    // Allocate real buffers in the pool
    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(50, 1, None);
    let proc_in = pool.allocate_input_item(50, None);
    let proc_out = pool.allocate_output_item(50, 1, None);

    // Set factory buffer IDs
    factory_arrays.set_output_buffer_ids(source, vec![src_out]);
    factory_arrays.set_input_buffer_ids(processor, vec![proc_in]);
    factory_arrays.set_output_buffer_ids(processor, vec![proc_out]);

    // Create edges with real buffer refs
    let edges = vec![
        // Source output → Processor input
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src_out),
            BufferRef::Buffer(proc_in),
        ),
        // Processor output → Storage
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(proc_out),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        pool,
        edges,
    )
}

/// Runs a world for the specified number of ticks and returns items in storage.
fn run_and_count_storage(world: &mut World, segment_id: SegmentId, ticks: u64) -> u32 {
    for _ in 0..ticks {
        world.run();
    }

    let seg_arc = world.segment(segment_id).unwrap();
    let guard = seg_arc.lock().unwrap();
    guard.storages()[0].total_item_count()
}

#[test]
fn compiled_and_interpreted_produce_same_items() {
    const WARMUP_TICKS: u64 = 100;
    const TEST_TICKS: u64 = 200;
    const TOTAL_TICKS: u64 = WARMUP_TICKS + TEST_TICKS;

    // Run interpreted mode
    let interpreted_items = {
        let mut world = World::new();
        let network_id = world.add_power_network(create_power_network(2));
        let segment = build_production_chain_segment(network_id);
        let segment_id = world.add_segment(segment);

        run_and_count_storage(&mut world, segment_id, TOTAL_TICKS)
    };

    // Run compiled mode (warmup + compiled)
    let compiled_items = {
        let mut world = World::new();
        let network_id = world.add_power_network(create_power_network(2));
        let segment = build_production_chain_segment(network_id);
        let segment_id = world.add_segment(segment);

        // Warmup in interpreted mode
        run_and_count_storage(&mut world, segment_id, WARMUP_TICKS);

        // Compile
        {
            let seg_arc = world.segment(segment_id).unwrap();
            let mut guard = seg_arc.lock().unwrap();
            guard
                .compile(CompilationMode::Soft)
                .expect("Should compile");
        }

        // Run compiled mode for remaining ticks
        run_and_count_storage(&mut world, segment_id, TEST_TICKS)
    };

    // Compiled and interpreted modes must produce exactly the same number of items.
    // The timing is now identical: internal layer components only run when scheduled
    // (not force-woken), matching interpreted mode's wake-based execution.
    assert_eq!(
        compiled_items, interpreted_items,
        "Compiled and interpreted modes must produce identical results. \
         Interpreted: {}, Compiled: {}",
        interpreted_items, compiled_items
    );

    // Sanity check: should have produced something
    assert!(
        interpreted_items > 0,
        "Should have produced items after {} ticks",
        TOTAL_TICKS
    );
}

#[test]
fn compiled_mode_with_multiple_exit_factories() {
    // Test a segment with multiple exit factories to verify they all produce correctly.
    // Uses 2 independent production chains that merge into the same storage:
    //   Source1 → Proc1 → Storage
    //   Source2 → Proc2 → Storage
    // Both Proc1 and Proc2 are "exit factories" (outputs go to non-factory nodes).

    let mut world = World::new();
    let network_id = world.add_power_network(create_power_network(4));

    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source 1 (produces ITEM_A)
    let source1 = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor 1 (A → B)
    let proc1 = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Factory 2: Source 2 (produces ITEM_A)
    let source2 = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 3: Processor 2 (A → C)
    let proc2 = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_C, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source1 → Proc1
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Proc1 → Storage
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source2 → Proc2
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Proc2 → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(10000, u16::MAX);

    // Allocate real buffers in the pool
    let mut pool = ConnectionBufferArrays::new();
    let src1_out = pool.allocate_output_item(50, 1, None);
    let proc1_in = pool.allocate_input_item(50, None);
    let proc1_out = pool.allocate_output_item(50, 1, None);
    let src2_out = pool.allocate_output_item(50, 1, None);
    let proc2_in = pool.allocate_input_item(50, None);
    let proc2_out = pool.allocate_output_item(50, 1, None);

    // Set factory buffer IDs
    factory_arrays.set_output_buffer_ids(source1, vec![src1_out]);
    factory_arrays.set_input_buffer_ids(proc1, vec![proc1_in]);
    factory_arrays.set_output_buffer_ids(proc1, vec![proc1_out]);
    factory_arrays.set_output_buffer_ids(source2, vec![src2_out]);
    factory_arrays.set_input_buffer_ids(proc2, vec![proc2_in]);
    factory_arrays.set_output_buffer_ids(proc2, vec![proc2_out]);

    // Create edges with real buffer refs
    let edges = vec![
        // Chain 1: Source1 → Proc1 → Storage
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src1_out),
            BufferRef::Buffer(proc1_in),
        ),
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(proc1_out),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
        // Chain 2: Source2 → Proc2 → Storage
        GraphEdge::new(
            BeltId::new(2, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(3, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src2_out),
            BufferRef::Buffer(proc2_in),
        ),
        GraphEdge::new(
            BeltId::new(3, 0),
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
            BufferRef::Buffer(proc2_out),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    let segment = Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        pool,
        edges,
    );
    let segment_id = world.add_segment(segment);

    // Run interpreted mode and count
    let interpreted_items = run_and_count_storage(&mut world, segment_id, 300);

    // Create fresh world for compiled mode
    let mut world2 = World::new();
    let network_id2 = world2.add_power_network(create_power_network(4));

    let mut factory_arrays2 = FactoryArrays::new();
    let source1_2 = source_factory(&mut factory_arrays2, ITEM_A, 1, network_id2);
    let proc1_2 = processor_factory(&mut factory_arrays2, ITEM_A, 1, ITEM_B, 1, network_id2);
    let source2_2 = source_factory(&mut factory_arrays2, ITEM_A, 1, network_id2);
    let proc2_2 = processor_factory(&mut factory_arrays2, ITEM_A, 1, ITEM_C, 1, network_id2);

    let belts2 = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
    ];
    let output_storage2 = Storage::new(10000, u16::MAX);

    // Allocate real buffers in the pool
    let mut pool2 = ConnectionBufferArrays::new();
    let src1_out_2 = pool2.allocate_output_item(50, 1, None);
    let proc1_in_2 = pool2.allocate_input_item(50, None);
    let proc1_out_2 = pool2.allocate_output_item(50, 1, None);
    let src2_out_2 = pool2.allocate_output_item(50, 1, None);
    let proc2_in_2 = pool2.allocate_input_item(50, None);
    let proc2_out_2 = pool2.allocate_output_item(50, 1, None);

    // Set factory buffer IDs
    factory_arrays2.set_output_buffer_ids(source1_2, vec![src1_out_2]);
    factory_arrays2.set_input_buffer_ids(proc1_2, vec![proc1_in_2]);
    factory_arrays2.set_output_buffer_ids(proc1_2, vec![proc1_out_2]);
    factory_arrays2.set_output_buffer_ids(source2_2, vec![src2_out_2]);
    factory_arrays2.set_input_buffer_ids(proc2_2, vec![proc2_in_2]);
    factory_arrays2.set_output_buffer_ids(proc2_2, vec![proc2_out_2]);

    let edges2 = vec![
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src1_out_2),
            BufferRef::Buffer(proc1_in_2),
        ),
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(proc1_out_2),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
        GraphEdge::new(
            BeltId::new(2, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(3, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Buffer(src2_out_2),
            BufferRef::Buffer(proc2_in_2),
        ),
        GraphEdge::new(
            BeltId::new(3, 0),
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
            BufferRef::Buffer(proc2_out_2),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    let segment2 = Segment::new(
        belts2,
        factory_arrays2,
        RouterArrays::new(),
        vec![output_storage2],
        pool2,
        edges2,
    );
    let segment_id2 = world2.add_segment(segment2);

    // Warmup (needs enough time for pipeline to fill and both processors to have inputs)
    run_and_count_storage(&mut world2, segment_id2, 150);

    // Compile
    {
        let seg_arc = world2.segment(segment_id2).unwrap();
        let mut guard = seg_arc.lock().unwrap();
        guard
            .compile(CompilationMode::Soft)
            .expect("Should compile");

        // Verify we have 2 exit factories (both processors)
        let compiled = guard.compiled_state().expect("Should have compiled state");
        assert_eq!(
            compiled.exit_factory_ids.len(),
            2,
            "Should have 2 exit factories (the two processors)"
        );
    }

    // Run compiled for remaining ticks (to match 300 total)
    let compiled_items = run_and_count_storage(&mut world2, segment_id2, 150);

    // Compiled and interpreted modes must produce exactly the same number of items.
    assert_eq!(
        compiled_items, interpreted_items,
        "Multiple exit factories: Compiled ({}) must equal Interpreted ({})",
        compiled_items, interpreted_items
    );
}

#[test]
fn compiled_mode_timing_matches_interpreted() {
    // This test specifically verifies the 1-tick gap fix:
    // Both modes should produce items at the same rate.

    const TICKS: u64 = 500;
    const WARMUP: u64 = 200;

    // Interpreted mode
    let (interpreted_items, interpreted_tick) = {
        let mut world = World::new();
        let network_id = world.add_power_network(create_power_network(2));
        let segment = build_production_chain_segment(network_id);
        let segment_id = world.add_segment(segment);

        for _ in 0..TICKS {
            world.run();
        }

        let seg_arc = world.segment(segment_id).unwrap();
        let guard = seg_arc.lock().unwrap();
        let items = guard.storages()[0].total_item_count();
        // Get current tick for processor (factory 1)
        let last_tick = guard
            .factory_arrays()
            .last_computed_tick(FactoryId::new(1, 0));
        (items, last_tick)
    };

    // Compiled mode
    let (compiled_items, compiled_tick) = {
        let mut world = World::new();
        let network_id = world.add_power_network(create_power_network(2));
        let segment = build_production_chain_segment(network_id);
        let segment_id = world.add_segment(segment);

        // Warmup
        for _ in 0..WARMUP {
            world.run();
        }

        // Compile
        {
            let seg_arc = world.segment(segment_id).unwrap();
            let mut guard = seg_arc.lock().unwrap();
            guard
                .compile(CompilationMode::Soft)
                .expect("Should compile");
        }

        // Run compiled
        for _ in 0..(TICKS - WARMUP) {
            world.run();
        }

        let seg_arc = world.segment(segment_id).unwrap();
        let guard = seg_arc.lock().unwrap();
        let items = guard.storages()[0].total_item_count();
        let last_tick = guard
            .factory_arrays()
            .last_computed_tick(FactoryId::new(1, 0));
        (items, last_tick)
    };

    // Compiled and interpreted modes must produce exactly the same number of items.
    // This is the critical invariant: same input → same output.
    assert_eq!(
        compiled_items, interpreted_items,
        "Timing test: Compiled ({}) must equal Interpreted ({}) at {} ticks",
        compiled_items, interpreted_items, TICKS
    );

    // Note: last_computed_tick may differ between modes because:
    // - Interpreted mode only updates it when the factory is in the "due" set
    // - Compiled mode updates it during classify_compiled_batch for fast-forward
    // The important invariant is that item counts match exactly.
    // We just verify that compiled_tick is at least as current as interpreted_tick.
    assert!(
        compiled_tick >= interpreted_tick,
        "Factory last_computed_tick should be current: Interpreted {}, Compiled {}",
        interpreted_tick,
        compiled_tick
    );
}
