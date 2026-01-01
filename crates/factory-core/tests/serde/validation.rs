//! Tests for YAML validation and error handling.

use factory_core::world::segment::Segment;
use factory_core::world::serde::SegmentSerdeError;

#[test]
fn test_invalid_factory_input_connection_index() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements:
  - item_type: 1
    quantity: 1
  input_connections:
  - item_limit: 10
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 0
  to:
    node: factory_0
    kind: input
    index: 5  # Invalid: factory only has 1 input connection (index 0)
sinks:
- factory_0
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject invalid input connection index"),
        Err(SegmentSerdeError::InvalidConnectionIndex {
            node,
            kind,
            index,
            max,
        }) => {
            assert_eq!(node, "factory_0");
            assert_eq!(kind, "input");
            assert_eq!(index, 5);
            assert_eq!(max, 1);
        }
        Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
    }
}

#[test]
fn test_invalid_factory_output_connection_index() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: factory_0
    kind: output
    index: 3  # Invalid: factory only has 1 output connection (index 0)
  to:
    node: storage_0
    kind: input
    index: 0
sinks:
- storage_0
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject invalid output connection index"),
        Err(SegmentSerdeError::InvalidConnectionIndex {
            node,
            kind,
            index,
            max,
        }) => {
            assert_eq!(node, "factory_0");
            assert_eq!(kind, "output");
            assert_eq!(index, 3);
            assert_eq!(max, 1);
        }
        Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
    }
}

#[test]
fn test_invalid_storage_connection_index() {
    let yaml = r#"
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
- name: storage_1
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 1  # Invalid: storage only has virtual index 0
  to:
    node: storage_1
    kind: input
    index: 0
sinks:
- storage_1
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject invalid storage connection index"),
        Err(SegmentSerdeError::InvalidConnectionIndex {
            node,
            kind,
            index,
            max,
        }) => {
            assert_eq!(node, "storage_0");
            assert_eq!(kind, "output");
            assert_eq!(index, 1);
            assert_eq!(max, 1);
        }
        Err(e) => panic!("Expected InvalidConnectionIndex error, got: {:?}", e),
    }
}

#[test]
fn test_valid_edge_at_boundary_index() {
    // Test that index == max-1 is valid (boundary condition)
    let yaml = r#"
factories:
- name: factory_0
  input_requirements:
  - item_type: 1
    quantity: 1
  input_connections:
  - item_limit: 10
  - item_limit: 10
  - item_limit: 10
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
storages:
- name: storage_0
  capacity: 100
  default_stack_limit: 64
belts:
- name: belt_0
  length: 512
  speed: 128
edges:
- belt: belt_0
  from:
    node: storage_0
    kind: output
    index: 0
  to:
    node: factory_0
    kind: input
    index: 2  # Valid: factory has 3 input connections (indices 0-2)
sinks:
- factory_0
"#;

    let result = Segment::from_yaml(yaml);
    assert!(
        result.is_ok(),
        "Should accept valid boundary index: {:?}",
        result.err()
    );
}

#[test]
fn test_reject_buffer_exceeds_limit() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    buffer:
      item_type: 1
      item_count: 20
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject buffer exceeding item_limit"),
        Err(SegmentSerdeError::BufferExceedsLimit {
            buffer_count,
            item_limit,
            ..
        }) => {
            assert_eq!(buffer_count, 20);
            assert_eq!(item_limit, 10);
        }
        Err(e) => panic!("Expected BufferExceedsLimit error, got: {:?}", e),
    }
}

#[test]
fn test_reject_buffer_violates_filter() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    item_filter: [1, 2, 3]
    buffer:
      item_type: 99
      item_count: 5
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject buffer with item_type not in filter"),
        Err(SegmentSerdeError::BufferViolatesFilter {
            item_type,
            allowed_types,
            ..
        }) => {
            assert_eq!(item_type, 99);
            assert_eq!(allowed_types, vec![1, 2, 3]);
        }
        Err(e) => panic!("Expected BufferViolatesFilter error, got: {:?}", e),
    }
}

#[test]
fn test_reject_invalid_remaining_ticks() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
  remaining_ticks_in_cycle: 10
sinks:
- factory_0
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject remaining_ticks_in_cycle >= ticks_per_cycle"),
        Err(SegmentSerdeError::InvalidRemainingTicks {
            remaining,
            ticks_per_cycle,
            ..
        }) => {
            assert_eq!(remaining, 10);
            assert_eq!(ticks_per_cycle, 5);
        }
        Err(e) => panic!("Expected InvalidRemainingTicks error, got: {:?}", e),
    }
}

#[test]
fn test_accept_valid_remaining_ticks() {
    // remaining_ticks_in_cycle can be 0 to ticks_per_cycle - 1
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections: []
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
  remaining_ticks_in_cycle: 4
sinks:
- factory_0
"#;

    let result = Segment::from_yaml(yaml);
    assert!(
        result.is_ok(),
        "Should accept remaining_ticks_in_cycle < ticks_per_cycle: {:?}",
        result.err()
    );
}

#[test]
fn test_reject_invalid_belt_state_items_exceed_length() {
    let yaml = r#"
belts:
- name: belt_0
  length: 128
  speed: 128
  items:
  - stack:
      item_type: 1
      item_count: 1
      multiplicity: 2
    # 2 items * 128 = 256 units, but belt length is only 128
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject items that exceed belt length"),
        Err(SegmentSerdeError::InvalidBeltState { belt, .. }) => {
            assert_eq!(belt, "belt_0");
        }
        Err(e) => panic!("Expected InvalidBeltState error, got: {:?}", e),
    }
}

#[test]
fn test_reject_invalid_belt_state_missing_next_item_dist() {
    let yaml = r#"
belts:
- name: belt_0
  length: 512
  speed: 128
  items:
  - stack:
      item_type: 1
      item_count: 1
    # Missing next_item_dist but not the last item
  - stack:
      item_type: 2
      item_count: 1
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject item without next_item_dist when not last"),
        Err(SegmentSerdeError::InvalidBeltState { belt, .. }) => {
            assert_eq!(belt, "belt_0");
        }
        Err(e) => panic!("Expected InvalidBeltState error, got: {:?}", e),
    }
}

#[test]
fn test_reject_invalid_router_rr_index() {
    let yaml = r#"
belts:
- name: belt_0
  length: 512
  speed: 128
- name: belt_1
  length: 512
  speed: 128
routers:
- name: router_0
  rr_input_belts:
  - belt_0
  - belt_1
  input_rr_index: 5
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject input_rr_index >= rr_input_belts.len()"),
        Err(SegmentSerdeError::InvalidRouterRrIndex {
            index, belt_count, ..
        }) => {
            assert_eq!(index, 5);
            assert_eq!(belt_count, 2);
        }
        Err(e) => panic!("Expected InvalidRouterRrIndex error, got: {:?}", e),
    }
}

#[test]
fn test_reject_storage_exceeds_capacity() {
    let yaml = r#"
storages:
- name: storage_0
  capacity: 2
  default_stack_limit: 64
  slots:
  - item_type: 1
    item_count: 10
  - item_type: 2
    item_count: 10
  - item_type: 3
    item_count: 10
"#;

    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject slots.len() > capacity"),
        Err(SegmentSerdeError::StorageExceedsCapacity {
            slot_count,
            capacity,
            ..
        }) => {
            assert_eq!(slot_count, 3);
            assert_eq!(capacity, 2);
        }
        Err(e) => panic!("Expected StorageExceedsCapacity error, got: {:?}", e),
    }
}

#[test]
fn test_accept_valid_buffer_with_multiplicity() {
    // Buffer with multiplicity should be validated against total items
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 20
    buffer:
      item_type: 1
      item_count: 5
      multiplicity: 3
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

    // 5 * 3 = 15, which is <= 20, so this should succeed
    let result = Segment::from_yaml(yaml);
    assert!(
        result.is_ok(),
        "Should accept buffer where item_count * multiplicity <= item_limit: {:?}",
        result.err()
    );
}

#[test]
fn test_reject_buffer_with_multiplicity_exceeds_limit() {
    let yaml = r#"
factories:
- name: factory_0
  input_requirements: []
  input_connections:
  - item_limit: 10
    buffer:
      item_type: 1
      item_count: 5
      multiplicity: 3
  output_products:
  - item_type: 2
    quantity: 1
  output_connections:
  - item_limit: 10
    output_stack_size: 1
  ticks_per_cycle: 5
sinks:
- factory_0
"#;

    // 5 * 3 = 15, which is > 10, so this should fail
    match Segment::from_yaml(yaml) {
        Ok(_) => panic!("Should reject buffer where item_count * multiplicity > item_limit"),
        Err(SegmentSerdeError::BufferExceedsLimit {
            buffer_count,
            item_limit,
            ..
        }) => {
            assert_eq!(buffer_count, 15);
            assert_eq!(item_limit, 10);
        }
        Err(e) => panic!("Expected BufferExceedsLimit error, got: {:?}", e),
    }
}
