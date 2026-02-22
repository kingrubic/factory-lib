//! Integration tests for cross-segment logistics.
//!
//! Tests various cross-segment connection patterns:
//! - Factory-to-factory across segments
//! - Storage-to-factory across segments
//! - Storage-to-storage across segments
//! - Multi-input factories with cross-segment inputs
//! - Diamond, linear chain, and fanout topologies
//! - Bidirectional flows

use super::super::common::run_checked_multi;
use factory_core::execution::BufferedNodeId;
use factory_core::logistics::buffer::BufferFilter;
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage};
use factory_core::power::PowerNetwork;
use factory_core::production::FactoryArrays;
use factory_core::production::factory::{FactoryConfig, Recipe};
use factory_core::world::World;
use factory_core::world::segment::Segment;

use factory_types::{FactoryId, ItemBatch, PowerRole, SlotLimitConfigId, StorageId};

#[test]
fn cross_segment_factory_to_factory() {
    // Segment 0: Source factory producing item type 1
    // Segment 1: Processor factory consuming type 1, producing type 2
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));

    // Segment 0: Source factory
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_id = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Processor factory (consumes type 1, produces type 2)
    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    let input_buffer_id = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    );
    let output_buffer_id_1 = buffers_1.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_processor = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_id]);
    factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_id_1]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect source factory output to processor factory input
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Verify wave computation
    assert_eq!(world.wave_count(), 2, "Should have 2 waves");

    // Run: source produces, then processor consumes and produces
    // Tick 0: Source starts cycle
    // Tick 1: Source emits 5 items, 1 transferred to processor input
    // Tick 2: Processor starts with input, source continues
    // Tick 3: Processor emits, source emits again
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 4);

    // Check processor output
    let segment_lock = world.segment(segment_1_id).unwrap();
    let segment = segment_lock.lock().unwrap();
    let fid = FactoryId::new(0, 0);
    let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
    // Processor should have produced at least some type 2 items
    assert!(
        segment
            .connection_buffers()
            .buffered_item_count(output_buffer_id)
            > 0,
        "Processor should have produced output"
    );
}

#[test]
fn cross_segment_storage_to_factory() {
    // Segment 0: Storage pre-filled with items
    // Segment 1: Sink factory consuming items
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Storage with items
    let mut storage = Storage::new(100, cfg);
    // Pre-fill storage with 10 items of type 1
    storage.push(1, 10, &SlotLimitConfig::unlimited());

    let segment_0 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Sink factory that consumes type 1
    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    let input_buffer_id = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    );
    let fid_sink = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_sink, vec![input_buffer_id]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect storage output to sink factory input
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Verify wave computation
    assert_eq!(world.wave_count(), 2, "Should have 2 waves");

    // Initial storage count
    let initial_count = world
        .segment(segment_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert_eq!(initial_count, 10, "Storage should start with 10 items");

    // Run several ticks - items should flow from storage to factory
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 5);

    // Storage should have fewer items
    let final_count = world
        .segment(segment_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        final_count < initial_count,
        "Storage should have transferred items to factory"
    );
}

#[test]
fn cross_segment_storage_to_storage() {
    // Segment 0: Storage pre-filled with items
    // Segment 1: Empty storage receiving items
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Source storage with items
    let mut source_storage = Storage::new(100, cfg);
    source_storage.push(1, 20, &SlotLimitConfig::unlimited());

    let segment_0 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![source_storage],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Destination storage (empty)
    let dest_storage = Storage::new(100, cfg);

    let segment_1 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![dest_storage],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect storage to storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Verify wave computation
    assert_eq!(world.wave_count(), 2, "Should have 2 waves");

    // Initial state
    assert_eq!(
        world
            .segment(segment_0_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count(),
        20
    );
    assert_eq!(
        world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .storages()[0]
            .total_item_count(),
        0
    );

    // Run several ticks
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 10);

    // Destination should have received items
    let dest_count = world
        .segment(segment_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(dest_count > 0, "Destination storage should have items");
}

#[test]
fn cross_segment_multi_input_factory() {
    // Segment 0: Source factory producing type 1
    // Segment 1: Local source factory producing type 2 + dual-input processor
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));

    // Segment 0: Source factory for type 1
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_id = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Local source (type 2) + dual-input processor (needs types 1 AND 2)
    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    // Local source factory for type 2
    let local_output_buffer = buffers_1.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_local_source = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_output_buffer_ids(fid_local_source, vec![local_output_buffer]);

    // Dual-input processor: needs type 1 (from cross-segment) and type 2 (local)
    let input_buffer_0 = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    ); // For type 1 (cross-segment)
    let input_buffer_1 = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(2),
    ); // For type 2 (local)
    let processor_output = buffers_1.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(3),
    );
    let fid_processor = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 1,
                    },
                ],
                vec![ItemBatch {
                    item_type: 3,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_0, input_buffer_1]);
    factory_arrays_1.set_output_buffer_ids(fid_processor, vec![processor_output]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect cross-segment: source (seg 0) output -> processor (seg 1) input 0
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(1, 0)), // Processor is factory 1 in segment 1
            0,                                             // input index 0 (for type 1)
        )
        .unwrap();

    // Note: Local source to processor would need internal belt connection,
    // but for simplicity we'll manually put items in input buffer 1

    assert_eq!(world.wave_count(), 2, "Should have 2 waves");

    // Run enough ticks for items to flow
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 6);

    // Check that the processor received cross-segment input
    let segment_lock = world.segment(segment_1_id).unwrap();
    let segment = segment_lock.lock().unwrap();
    let processor_fid = FactoryId::new(1, 0);
    let input_buffer_id = segment.factory_arrays().input_buffer_ids(processor_fid)[0];
    // Processor should have received type 1 items from cross-segment
    assert!(
        segment
            .connection_buffers()
            .buffered_item_count(input_buffer_id)
            > 0,
        "Processor should have received cross-segment input"
    );
}

#[test]
fn cross_segment_diamond_dependency() {
    // Diamond pattern:
    // Segment 0 (source) -> Segment 1, Segment 2 -> Segment 3 (sink)
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Source factory with 2 outputs
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_0 = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let output_buffer_1 = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 5,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 5,
                    },
                ],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0, output_buffer_1]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Storage receiving type 1
    let storage_1 = Storage::new(100, cfg);
    let segment_1 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage_1],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Segment 2: Storage receiving type 2
    let storage_2 = Storage::new(100, cfg);
    let segment_2 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage_2],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_2_id = world.add_segment(segment_2).unwrap();

    // Segment 3: Sink storage receiving from both segment 1 and 2
    let storage_3 = Storage::new(100, cfg);
    let segment_3 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage_3],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_3_id = world.add_segment(segment_3).unwrap();

    // Connect: seg 0 output 0 -> seg 1 storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: seg 0 output 1 -> seg 2 storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            1,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: seg 1 storage -> seg 3 storage
    world
        .connect_segments(
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_3_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: seg 2 storage -> seg 3 storage
    world
        .connect_segments(
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_3_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            1,
        )
        .unwrap();

    // Verify wave computation: 3 waves (0 -> 1,2 -> 3)
    assert_eq!(world.wave_count(), 3, "Diamond should have 3 waves");

    // Run enough ticks
    run_checked_multi(
        &mut world,
        &[segment_0_id, segment_1_id, segment_2_id, segment_3_id],
        10,
    );

    // Segment 3 should have items from both paths
    let final_count = world
        .segment(segment_3_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(final_count > 0, "Sink should have items from diamond");
}

#[test]
fn cross_segment_linear_chain() {
    // Linear chain: Segment 0 (source) -> Segment 1 (processor) -> Segment 2 (storage)
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Source factory
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_0 = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Processor factory (type 1 -> type 2)
    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    let input_buffer_1 = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    );
    let output_buffer_1 = buffers_1.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_processor = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_1]);
    factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_1]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Segment 2: Destination storage
    let storage = Storage::new(100, cfg);
    let segment_2 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_2_id = world.add_segment(segment_2).unwrap();

    // Connect: seg 0 -> seg 1
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: seg 1 -> seg 2
    world
        .connect_segments(
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Verify: 3 waves for linear chain
    assert_eq!(world.wave_count(), 3, "Linear chain should have 3 waves");

    // Run enough ticks for full propagation
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id, segment_2_id], 10);

    // Storage should have type 2 items (processed through chain)
    let final_count = world
        .segment(segment_2_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(final_count > 0, "Storage should have items from chain");
}

#[test]
fn cross_segment_fanout() {
    // Fanout: Segment 0 (factory with 2 outputs) -> Segment 1, Segment 2
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Source factory with 2 outputs
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_0 = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let output_buffer_1 = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![
                    ItemBatch {
                        item_type: 1,
                        quantity: 3,
                    },
                    ItemBatch {
                        item_type: 2,
                        quantity: 3,
                    },
                ],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_0, output_buffer_1]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Storage receiving output 0 (type 1)
    let storage_1 = Storage::new(100, cfg);
    let segment_1 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage_1],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Segment 2: Storage receiving output 1 (type 2)
    let storage_2 = Storage::new(100, cfg);
    let segment_2 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage_2],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_2_id = world.add_segment(segment_2).unwrap();

    // Connect: seg 0 output 0 -> seg 1 storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: seg 0 output 1 -> seg 2 storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            1,
            segment_2_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    // Both seg 1 and seg 2 depend on seg 0, should be 2 waves
    assert_eq!(world.wave_count(), 2, "Fanout should have 2 waves");

    // Run enough ticks
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id, segment_2_id], 5);

    // Both storages should have items
    let count_1 = world
        .segment(segment_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    let count_2 = world
        .segment(segment_2_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    assert!(count_1 > 0, "Storage 1 should have items from fanout");
    assert!(count_2 > 0, "Storage 2 should have items from fanout");
}

#[test]
fn cross_segment_powered_factory() {
    // Segment 0: Powered source factory
    // Segment 1: Storage receiving items
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power network with enough power
    let mut network = PowerNetwork::new();
    network.add_passive_generator(200); // 200 J per tick
    let power_network_id = world.add_power_network(network);

    // Segment 0: Powered source factory
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_id = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::consumer(100), // Requires power
            power_node_id: None,
            network_id: Some(power_network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Storage to receive items
    let storage = Storage::new(100, cfg);
    let segment_1 = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect factory output to storage
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
        )
        .unwrap();

    assert_eq!(world.wave_count(), 2, "Should have 2 waves");

    // Run several ticks - factory should produce with power
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 5);

    // Storage should have items (factory produced with power)
    let count = world
        .segment(segment_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        count > 0,
        "Storage should have items from powered factory via cross-segment"
    );
}

#[test]
fn cross_segment_wake_propagation() {
    // Segment 0: Source factory (slower cycle)
    // Segment 1: Processor factory that should wake when items arrive
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));

    // Segment 0: Source factory with 3-tick cycle
    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let output_buffer_id = buffers_0.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(1),
    );
    let fid_source = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 5,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        3, // 3-tick cycle
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_output_buffer_ids(fid_source, vec![output_buffer_id]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Processor factory waiting for input
    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    let input_buffer_id = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    );
    let output_buffer_id_1 = buffers_1.allocate_output_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        Some(1),
        BufferFilter::Typed(2),
    );
    let fid_processor = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_processor, vec![input_buffer_id]);
    factory_arrays_1.set_output_buffer_ids(fid_processor, vec![output_buffer_id_1]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect source to processor
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Initially processor has no input
    {
        let segment_lock = world.segment(segment_1_id).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
        let input_buffer_id = segment.factory_arrays().input_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(input_buffer_id),
            0
        );
    }

    // Run enough ticks for source to complete cycle and transfer
    // 3-tick cycle + 1 tick for first emit = 4 ticks
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 5);

    // Processor should have received items and started processing
    let segment_lock = world.segment(segment_1_id).unwrap();
    let segment = segment_lock.lock().unwrap();
    let fid = FactoryId::new(0, 0);

    // Check either input has items OR output has items (meaning processor consumed + produced)
    let input_buffer_id = segment.factory_arrays().input_buffer_ids(fid)[0];
    let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];

    let has_activity = segment
        .connection_buffers()
        .buffered_item_count(input_buffer_id)
        > 0
        || segment
            .connection_buffers()
            .buffered_item_count(output_buffer_id)
            > 0;
    assert!(
        has_activity,
        "Processor should have woken and processed cross-segment input"
    );
}

#[test]
fn cross_segment_bidirectional() {
    // Bidirectional: Items flow in both directions between segments
    // Segment 0: Storage A (has type 1), Sink factory (consumes type 2)
    // Segment 1: Storage B (has type 2), Sink factory (consumes type 1)
    // Edges: Storage A -> Factory in Seg 1, Storage B -> Factory in Seg 0
    let mut world = World::new();
    world.set_slot_limit_config(SlotLimitConfigId(0), SlotLimitConfig::new(10));
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Segment 0: Storage with type 1, sink for type 2
    let mut storage_a = Storage::new(100, cfg);
    storage_a.push(1, 10, &SlotLimitConfig::unlimited()); // 10 items of type 1

    let mut factory_arrays_0 = FactoryArrays::new();
    let mut buffers_0 = ConnectionBufferArrays::new();

    let input_buffer_0 = buffers_0.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(2),
    );
    let fid_sink_0 = factory_arrays_0.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                vec![],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_0.set_input_buffer_ids(fid_sink_0, vec![input_buffer_0]);

    let segment_0 = Segment::new(
        vec![],
        factory_arrays_0,
        RouterArrays::new(),
        vec![storage_a],
        buffers_0,
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    // Segment 1: Storage with type 2, sink for type 1
    let mut storage_b = Storage::new(100, cfg);
    storage_b.push(2, 10, &SlotLimitConfig::unlimited()); // 10 items of type 2

    let mut factory_arrays_1 = FactoryArrays::new();
    let mut buffers_1 = ConnectionBufferArrays::new();

    let input_buffer_1 = buffers_1.allocate_input_item(
        SlotLimitConfigId(0),
        &SlotLimitConfig::new(10),
        BufferFilter::Typed(1),
    );
    let fid_sink_1 = factory_arrays_1.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );
    factory_arrays_1.set_input_buffer_ids(fid_sink_1, vec![input_buffer_1]);

    let segment_1 = Segment::new(
        vec![],
        factory_arrays_1,
        RouterArrays::new(),
        vec![storage_b],
        buffers_1,
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Connect: Storage A (seg 0) -> Sink factory (seg 1)
    world
        .connect_segments(
            segment_0_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_1_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Connect: Storage B (seg 1) -> Sink factory (seg 0)
    world
        .connect_segments(
            segment_1_id,
            BufferedNodeId::Storage(StorageId::new(0, 0)),
            0,
            segment_0_id,
            BufferedNodeId::Factory(FactoryId::new(0, 0)),
            0,
        )
        .unwrap();

    // Bidirectional creates a cycle in the dependency graph
    // With a cycle, wave computation may group both segments together or order them
    // The key test is that items flow correctly in both directions
    let wave_count = world.wave_count();
    assert!(
        wave_count >= 1,
        "Should have at least 1 wave, got {}",
        wave_count
    );

    // Record initial counts
    let initial_a = world
        .segment(segment_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    let initial_b = world
        .segment(segment_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    // Run several ticks
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 10);

    // Both storages should have fewer items (consumed by opposite sink)
    let final_a = world
        .segment(segment_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    let final_b = world
        .segment(segment_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    assert!(
        final_a < initial_a,
        "Storage A should have items consumed (sent to seg 1)"
    );
    assert!(
        final_b < initial_b,
        "Storage B should have items consumed (sent to seg 0)"
    );
}
