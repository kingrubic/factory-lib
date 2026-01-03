//! Tests for full state serialization with runtime state preservation.

use factory_core::logistics::{
    Belt, BeltEndpoints, BufferRef, BufferedInputConnection, BufferedOutputConnection,
    ConnectionBufferArrays, ConnectionBufferId, RouterArrays, RouterId, Stack, Storage,
};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId};

fn dummy_pool_ref(idx: u32) -> BufferRef {
    BufferRef::Pool(ConnectionBufferId::new(idx, 0))
}
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_core::world::serde::SegmentSchema;
use factory_types::{BeltId, ITEM_SIZE, ItemBatch, StorageId};

#[test]
fn test_full_state_serialization_roundtrip() {
    // Create a small factory setup:
    // - A source factory (produces items with no inputs)
    // - A belt from source to processing factory
    // - A processing factory
    // - A belt from processing factory to storage
    // - A storage container

    let mut factory_arrays = FactoryArrays::new();
    let fid0 = factory_arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![],
        input_connections: vec![],
        output_products: vec![ItemBatch {
            item_type: 1,
            quantity: 2,
        }],
        output_connections: vec![BufferedOutputConnection::new(20, 2, None)],
        ticks_per_cycle: 3,
    });

    let fid1 = factory_arrays.add_factory(FactoryCoreParams {
        input_requirements: vec![ItemBatch {
            item_type: 1,
            quantity: 2,
        }],
        input_connections: vec![BufferedInputConnection::new(10, None)],
        output_products: vec![ItemBatch {
            item_type: 2,
            quantity: 1,
        }],
        output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
        ticks_per_cycle: 2,
    });

    let belts = vec![
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
    ];

    let storage = Storage::new(10, 64);

    let graph_edges = vec![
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
    ];

    let mut segment = Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        graph_edges,
    );

    // Run the segment for several ticks to build up state
    for _ in 0..15 {
        segment.run(&[]);
    }

    // Verify some state was accumulated
    let source_output_count =
        segment.factory_arrays().output_connections(fid0)[0].buffered_item_count();
    let processing_input_count =
        segment.factory_arrays().input_connections(fid1)[0].buffered_item_count();
    let remaining_ticks_0 = segment.factory_arrays().remaining_ticks_in_cycle(fid0);
    let remaining_ticks_1 = segment.factory_arrays().remaining_ticks_in_cycle(fid1);

    // Serialize to YAML
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize back
    let restored = Segment::from_yaml(&yaml).expect("should deserialize");

    // Verify state is preserved
    let restored_fid0 = FactoryId::new(0, 0);
    let restored_fid1 = FactoryId::new(1, 0);

    assert_eq!(
        restored.factory_arrays().output_connections(restored_fid0)[0].buffered_item_count(),
        source_output_count,
        "Source factory output buffer should match"
    );
    assert_eq!(
        restored.factory_arrays().input_connections(restored_fid1)[0].buffered_item_count(),
        processing_input_count,
        "Processing factory input buffer should match"
    );
    assert_eq!(
        restored
            .factory_arrays()
            .remaining_ticks_in_cycle(restored_fid0),
        remaining_ticks_0,
        "Source factory remaining ticks should match"
    );
    assert_eq!(
        restored
            .factory_arrays()
            .remaining_ticks_in_cycle(restored_fid1),
        remaining_ticks_1,
        "Processing factory remaining ticks should match"
    );

    // Verify belt state is preserved by checking item counts
    assert_eq!(
        segment.belts()[0].item_count(),
        restored.belts()[0].item_count(),
        "Belt 0 item count should match"
    );
    assert_eq!(
        segment.belts()[1].item_count(),
        restored.belts()[1].item_count(),
        "Belt 1 item count should match"
    );

    // Verify storage state is preserved
    assert_eq!(
        segment.storages()[0].total_item_count(),
        restored.storages()[0].total_item_count(),
        "Storage item count should match"
    );

    // Now run both segments for a few more ticks and verify they stay in sync
    let mut segment_copy = segment;
    let mut restored_copy = restored;

    for _ in 0..10 {
        segment_copy.run(&[]);
        restored_copy.run(&[]);
    }

    // After running more ticks, both should be in the same state
    assert_eq!(
        segment_copy.factory_arrays().output_connections(fid0)[0].buffered_item_count(),
        restored_copy.factory_arrays().output_connections(fid0)[0].buffered_item_count(),
        "After additional ticks, source output buffers should match"
    );
    assert_eq!(
        segment_copy.factory_arrays().input_connections(fid1)[0].buffered_item_count(),
        restored_copy.factory_arrays().input_connections(fid1)[0].buffered_item_count(),
        "After additional ticks, processing input buffers should match"
    );
    assert_eq!(
        segment_copy.storages()[0].total_item_count(),
        restored_copy.storages()[0].total_item_count(),
        "After additional ticks, storage should match"
    );

    // Serialize both and compare schemas to ensure full equality
    let schema_orig = SegmentSchema::from_segment(&segment_copy);
    let schema_restored = SegmentSchema::from_segment(&restored_copy);
    assert_eq!(
        schema_orig, schema_restored,
        "Full schemas should match after running additional ticks"
    );
}

#[test]
fn test_router_state_serialization_roundtrip() {
    // Test that router round-robin indices are preserved
    let belts = vec![
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
    ];

    // Router with round-robin inputs and outputs (buffer-model)
    let mut router_arrays = RouterArrays::new();
    router_arrays.add_buffer_only_with_state(0, 2, 0, 2, 1, 1, true);

    let factory_arrays = FactoryArrays::new();
    let segment = Segment::new(
        belts,
        factory_arrays,
        router_arrays,
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Serialize
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize
    let restored = Segment::from_yaml(&yaml).expect("should deserialize");

    // Verify router indices are preserved
    let orig_indices = segment.router_arrays().rr_indices(RouterId::new(0, 0));
    let restored_indices = restored.router_arrays().rr_indices(RouterId::new(0, 0));

    assert_eq!(
        orig_indices, restored_indices,
        "Router RR indices should be preserved"
    );
}

#[test]
fn test_belt_items_serialization_roundtrip() {
    // Create a belt with items on it
    let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);

    // Add some items
    belt.add_item(Stack::new(1, 5));
    belt.run_with_endpoints(2, BeltEndpoints::disconnected());
    belt.add_item(Stack::new(2, 3));
    belt.run_with_endpoints(1, BeltEndpoints::disconnected());
    belt.add_item(Stack::new(1, 5));

    let factory_arrays = FactoryArrays::new();
    let segment = Segment::new(
        vec![belt],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Verify belt has items
    assert!(
        segment.belts()[0].item_count() > 0,
        "Belt should have items"
    );

    // Serialize
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize
    let restored = Segment::from_yaml(&yaml).expect("should deserialize");

    // Verify belt state is preserved
    assert_eq!(
        segment.belts()[0].item_count(),
        restored.belts()[0].item_count(),
        "Belt item count should match"
    );
    assert_eq!(
        segment.belts()[0].empty_space_front(),
        restored.belts()[0].empty_space_front(),
        "Belt empty_space_front should match"
    );
    assert_eq!(
        segment.belts()[0].empty_space_back(),
        restored.belts()[0].empty_space_back(),
        "Belt empty_space_back should match"
    );

    // Compare full schemas
    let schema1 = SegmentSchema::from_segment(&segment);
    let schema2 = SegmentSchema::from_segment(&restored);
    assert_eq!(schema1, schema2, "Full schemas should match");
}

#[test]
fn test_storage_contents_serialization_roundtrip() {
    // Create a storage with items
    let storage = Storage::with_contents(
        10,
        64,
        vec![
            Stack {
                item_type: 1,
                item_count: 32,
                multiplicity: 1,
            },
            Stack {
                item_type: 2,
                item_count: 16,
                multiplicity: 1,
            },
            Stack {
                item_type: 1,
                item_count: 48,
                multiplicity: 1,
            },
        ],
    );

    let factory_arrays = FactoryArrays::new();
    let segment = Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Verify storage has contents
    assert_eq!(
        segment.storages()[0].total_item_count(),
        96,
        "Storage should have items"
    );

    // Serialize
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize
    let restored = Segment::from_yaml(&yaml).expect("should deserialize");

    // Verify storage state is preserved
    assert_eq!(
        segment.storages()[0].total_item_count(),
        restored.storages()[0].total_item_count(),
        "Storage item count should match"
    );
    assert_eq!(
        segment.storages()[0].used_slots(),
        restored.storages()[0].used_slots(),
        "Storage used slots should match"
    );

    // Compare full schemas
    let schema1 = SegmentSchema::from_segment(&segment);
    let schema2 = SegmentSchema::from_segment(&restored);
    assert_eq!(schema1, schema2, "Full schemas should match");
}
