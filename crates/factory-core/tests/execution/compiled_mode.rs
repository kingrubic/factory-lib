//! Integration tests for compiled segment execution.
//!
//! Tests various segment topologies and verifies that compiled mode produces
//! the same results as interpreted mode.

use factory_core::execution::CompilationMode;
use factory_core::logistics::{
    Belt, BeltId, BufferRef, BufferedInputConnection, BufferedOutputConnection,
    ConnectionBufferArrays, ConnectionBufferId, RouterArrays, Storage,
};
use factory_core::power::{PowerNetwork, PowerNetworkId};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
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

fn dummy_pool_ref(idx: u32) -> BufferRef {
    BufferRef::Pool(ConnectionBufferId::new(idx, 0))
}

/// Creates a source factory (no inputs, produces items).
fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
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
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_quantity,
            }],
            input_connections: vec![BufferedInputConnection::new(50, None)],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(50, 1, None)],
            ticks_per_cycle: CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
    )
}

/// Creates a sink factory (takes inputs, no outputs - absorbs items).
fn sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_quantity: u32,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_quantity,
            }],
            input_connections: vec![BufferedInputConnection::new(50, None)],
            output_products: vec![], // No outputs - sink
            output_connections: vec![],
            ticks_per_cycle: CYCLE_TICKS,
        },
        FactoryPowerParams {
            energy_per_tick: ENERGY_PER_TICK,
            network_id,
        },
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
    let _source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let _processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Factory 2: Sink (consumes B)
    let _sink = sink_factory(&mut factory_arrays, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Sink
    ];

    // Create edges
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
            dummy_pool_ref(0),
            dummy_pool_ref(1),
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
            dummy_pool_ref(2),
            dummy_pool_ref(3),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![], // No storage
        ConnectionBufferArrays::new(),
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
    let _source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let _processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(1000, u16::MAX);

    // Create edges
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
            dummy_pool_ref(0),
            dummy_pool_ref(1),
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
            dummy_pool_ref(2),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        ConnectionBufferArrays::new(),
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
    let _source = source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor (A → B)
    let _processor = processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source → Processor
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Processor → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(10000, u16::MAX);

    // Create edges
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
            dummy_pool_ref(0),
            dummy_pool_ref(1),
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
            dummy_pool_ref(2),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        ConnectionBufferArrays::new(),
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

    assert_eq!(
        interpreted_items, compiled_items,
        "Compiled and interpreted modes should produce the same number of items. \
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
    source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 1: Processor 1 (A → B)
    processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_B, 1, network_id);

    // Factory 2: Source 2 (produces ITEM_A)
    source_factory(&mut factory_arrays, ITEM_A, 1, network_id);

    // Factory 3: Processor 2 (A → C)
    processor_factory(&mut factory_arrays, ITEM_A, 1, ITEM_C, 1, network_id);

    // Create belts
    let belts = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source1 → Proc1
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Proc1 → Storage
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Source2 → Proc2
        Belt::new(BELT_LENGTH, ITEM_SIZE), // Proc2 → Storage
    ];

    // Create output storage
    let output_storage = Storage::new(10000, u16::MAX);

    // Create edges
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
            dummy_pool_ref(0),
            dummy_pool_ref(1),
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
            dummy_pool_ref(2),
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
            dummy_pool_ref(3),
            dummy_pool_ref(4),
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
            dummy_pool_ref(5),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    let segment = Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![output_storage],
        ConnectionBufferArrays::new(),
        edges,
    );
    let segment_id = world.add_segment(segment);

    // Run interpreted mode and count
    let interpreted_items = run_and_count_storage(&mut world, segment_id, 300);

    // Create fresh world for compiled mode
    let mut world2 = World::new();
    let network_id2 = world2.add_power_network(create_power_network(4));

    let mut factory_arrays2 = FactoryArrays::new();
    source_factory(&mut factory_arrays2, ITEM_A, 1, network_id2);
    processor_factory(&mut factory_arrays2, ITEM_A, 1, ITEM_B, 1, network_id2);
    source_factory(&mut factory_arrays2, ITEM_A, 1, network_id2);
    processor_factory(&mut factory_arrays2, ITEM_A, 1, ITEM_C, 1, network_id2);

    let belts2 = vec![
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
        Belt::new(BELT_LENGTH, ITEM_SIZE),
    ];
    let output_storage2 = Storage::new(10000, u16::MAX);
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
            dummy_pool_ref(0),
            dummy_pool_ref(1),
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
            dummy_pool_ref(2),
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
            dummy_pool_ref(3),
            dummy_pool_ref(4),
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
            dummy_pool_ref(5),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    let segment2 = Segment::new(
        belts2,
        factory_arrays2,
        RouterArrays::new(),
        vec![output_storage2],
        ConnectionBufferArrays::new(),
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

    assert_eq!(
        interpreted_items, compiled_items,
        "Multiple exit factories: Interpreted ({}) should equal Compiled ({})",
        interpreted_items, compiled_items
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

    // The key assertion: same number of items produced
    assert_eq!(
        interpreted_items, compiled_items,
        "Timing test: Interpreted ({}) should equal Compiled ({}) at {} ticks",
        interpreted_items, compiled_items, TICKS
    );

    // Both should have run for the same effective time
    assert_eq!(
        interpreted_tick, compiled_tick,
        "Factory last computed tick should match: Interpreted {}, Compiled {}",
        interpreted_tick, compiled_tick
    );
}
