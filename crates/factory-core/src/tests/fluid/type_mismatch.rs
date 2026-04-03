//! Tests for fluid network type mismatch on connection.
//!
//! These tests require the pub(crate) `set_fluid_type` method to set up
//! networks with different fluid types before testing connection logic.

use crate::fluid::FluidNodeError;
use crate::utils::builders::SegmentBuilder;
use crate::world::World;

#[test]
fn fluid_type_mismatch_prevents_connection() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Set different fluid types on the networks (e.g., water vs oil)
    world.set_fluid_type(net_a, 1).unwrap();
    world.set_fluid_type(net_b, 2).unwrap();

    // Attempting to connect should fail due to type mismatch
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(matches!(
        result,
        Err(FluidNodeError::FluidTypeMismatch { .. })
    ));
}

#[test]
fn fluid_merge_typed_with_typeless_succeeds() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _net_b) = world.add_fluid_node(seg_id).unwrap();

    // Set type on network A only
    world.set_fluid_type(net_a, 1).unwrap();

    // Network B is typeless - should merge successfully
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(result.is_ok());

    // Merged network should have type from A
    let merged_net = world.network_for_fluid_node(node_a).unwrap();
    let stats = world.fluid_network_stats(merged_net).unwrap();
    assert_eq!(stats.fluid_type, Some(1));
}

#[test]
fn fluid_merge_same_type_succeeds() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Set same fluid type on both networks
    world.set_fluid_type(net_a, 1).unwrap();
    world.set_fluid_type(net_b, 1).unwrap();

    // Should merge successfully
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(result.is_ok());
}

#[test]
fn fluid_typeless_with_typed_succeeds_and_inherits_type() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Set type on network B only (reverse of the other test)
    world.set_fluid_type(net_b, 1).unwrap();

    // Network A is typeless - should merge successfully
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(result.is_ok());

    // Merged network should have type from B
    let merged_net = world.network_for_fluid_node(node_a).unwrap();
    let stats = world.fluid_network_stats(merged_net).unwrap();
    assert_eq!(stats.fluid_type, Some(1));
}
