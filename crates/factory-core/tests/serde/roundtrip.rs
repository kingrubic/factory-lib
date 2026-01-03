//! Basic roundtrip serialization tests.

use factory_core::logistics::{
    Belt, BufferRef, BufferedInputConnection, BufferedOutputConnection, ConnectionBufferArrays,
    ConnectionBufferId, RouterArrays, RouterId, Storage,
};
use factory_core::power::PowerNetworkId;
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_core::world::serde::SegmentSchema;
use factory_types::{BeltId, ITEM_SIZE, ItemBatch, StorageId};

fn dummy_pool_ref(idx: u32) -> BufferRef {
    BufferRef::Pool(ConnectionBufferId::new(idx, 0))
}

/// Creates a simple segment for testing: storage -> factory -> storage
fn create_simple_segment() -> Segment {
    let input_storage = Storage::new(100, 64);
    let output_storage = Storage::new(100, 64);
    let input_storage_id = StorageId::new(0, 0);
    let output_storage_id = StorageId::new(1, 0);

    let mut factory_arrays = FactoryArrays::new();
    factory_arrays.add_factory(FactoryCoreParams {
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
        ticks_per_cycle: 5,
    });

    let belts = vec![
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // input belt
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE), // output belt
    ];

    let graph_edges = vec![
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Storage(input_storage_id),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(input_storage_id),
            dummy_pool_ref(0),
        ),
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(output_storage_id),
                GraphConnectionKind::Input,
                0,
            ),
            dummy_pool_ref(1),
            BufferRef::Storage(output_storage_id),
        ),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![input_storage, output_storage],
        ConnectionBufferArrays::new(),
        graph_edges,
    )
}

#[test]
fn test_segment_serialization_roundtrip() {
    let segment = create_simple_segment();

    // Serialize to YAML
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize back
    let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

    // Re-serialize to compare
    let yaml2 = deserialized.to_yaml().expect("should serialize again");

    // The YAML should be identical
    assert_eq!(yaml, yaml2);
}

#[test]
fn test_schema_equality() {
    let segment = create_simple_segment();
    let schema1 = SegmentSchema::from_segment(&segment);
    let schema2 = SegmentSchema::from_segment(&segment);

    assert_eq!(schema1, schema2);
}

#[test]
fn test_factory_power_settings_roundtrip() {
    // Create a factory with power settings
    let mut factory_arrays = FactoryArrays::new();
    factory_arrays.add_factory_with_power(
        FactoryCoreParams {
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
            ticks_per_cycle: 5,
        },
        FactoryPowerParams {
            energy_per_tick: 100,
            network_id: PowerNetworkId(42),
        },
    );

    let segment = Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Serialize to YAML
    let yaml = segment.to_yaml().expect("should serialize");

    // Deserialize back
    let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

    // Check that power settings are preserved
    let original_fid = FactoryId::new(0, 0);
    let original_config = segment.factory_arrays().config(original_fid).unwrap();
    let deserialized_fid = FactoryId::new(0, 0);
    let deserialized_config = deserialized
        .factory_arrays()
        .config(deserialized_fid)
        .unwrap();

    assert_eq!(
        original_config.energy_per_tick, deserialized_config.energy_per_tick,
        "energy_per_tick should be preserved"
    );
    assert_eq!(
        original_config.network_id, deserialized_config.network_id,
        "network_id should be preserved"
    );

    // Also verify via schema comparison
    let schema1 = SegmentSchema::from_segment(&segment);
    let schema2 = SegmentSchema::from_segment(&deserialized);
    assert_eq!(schema1, schema2, "Schemas should be equal after roundtrip");
}

#[test]
fn test_factory_without_power_roundtrip() {
    // Create a factory WITHOUT power settings
    let mut factory_arrays = FactoryArrays::new();
    factory_arrays.add_factory(FactoryCoreParams {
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
        ticks_per_cycle: 5,
    });

    let segment = Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Serialize to YAML
    let yaml = segment.to_yaml().expect("should serialize");

    // Verify power field is not in the YAML
    assert!(
        !yaml.contains("power:"),
        "power field should not be present for non-powered factory"
    );

    // Deserialize back
    let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

    // Check that the factory has no power settings
    let fid = FactoryId::new(0, 0);
    let config = deserialized.factory_arrays().config(fid).unwrap();
    assert_eq!(
        config.energy_per_tick, 0,
        "energy_per_tick should be 0 for non-powered factory"
    );
    assert_eq!(
        config.network_id, None,
        "network_id should be None for non-powered factory"
    );
}

#[test]
fn test_router_config_roundtrip() {
    // Test that buffer-model routers serialize/deserialize correctly
    let belts = vec![
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
        Belt::new(ITEM_SIZE * 4, ITEM_SIZE),
    ];

    // Buffer-model router with 1 priority input and 2 rr outputs
    let mut router_arrays = RouterArrays::new();
    router_arrays.add_buffer_only(1, 0, 0, 2);

    let factory_arrays = FactoryArrays::new();
    let segment = Segment::new(
        belts,
        factory_arrays,
        router_arrays,
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Serialize to YAML
    let yaml = segment.to_yaml().expect("should serialize");

    // Verify the YAML contains connection counts
    assert!(
        yaml.contains("priority_input_count: 1"),
        "YAML should contain priority_input_count"
    );
    assert!(
        yaml.contains("rr_output_count: 2"),
        "YAML should contain rr_output_count"
    );

    // Deserialize back
    let deserialized = Segment::from_yaml(&yaml).expect("should deserialize");

    // Verify the deserialized router uses buffer model
    let rid = RouterId::new(0, 0);
    assert!(
        deserialized.router_arrays().uses_buffer_model(rid),
        "Deserialized router should use buffer model"
    );

    // Verify connection counts match
    assert_eq!(
        deserialized
            .router_arrays()
            .priority_input_connections(rid)
            .len(),
        1
    );
    assert_eq!(
        deserialized
            .router_arrays()
            .rr_output_connections(rid)
            .len(),
        2
    );

    // Re-serialize to compare schemas
    let schema1 = SegmentSchema::from_segment(&segment);
    let schema2 = SegmentSchema::from_segment(&deserialized);
    assert_eq!(schema1, schema2, "Schemas should be equal after roundtrip");
}
