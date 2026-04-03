//! Integration tests for fluid node graph API.

use factory_core::fluid::{FLUID_SCALE, FluidNodeError};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{FactoryId, FactoryRef, FluidEntityId};

// =========================================================================
// Node CRUD Tests
// =========================================================================

#[test]
fn fluid_node_add_creates_singleton_network() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Each node should be in its own network
    assert_ne!(net_a, net_b);

    // Verify network lookup
    assert_eq!(world.network_for_fluid_node(node_a), Some(net_a));
    assert_eq!(world.network_for_fluid_node(node_b), Some(net_b));
}

#[test]
fn fluid_node_remove_clears_network() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, _network) = world.add_fluid_node(seg_id).unwrap();

    let result = world.remove_fluid_node(node);
    assert!(result.is_ok());

    // Node should no longer exist
    assert_eq!(world.network_for_fluid_node(node), None);
}

#[test]
fn fluid_node_remove_not_found() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, _) = world.add_fluid_node(seg_id).unwrap();
    world.remove_fluid_node(node).unwrap();

    // Removing again should fail
    let result = world.remove_fluid_node(node);
    assert_eq!(result, Err(FluidNodeError::NodeNotFound(node)));
}

// =========================================================================
// Connection / Merge Tests
// =========================================================================

#[test]
fn fluid_nodes_connect_merges_networks() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a_before) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b_before) = world.add_fluid_node(seg_id).unwrap();
    assert_ne!(net_a_before, net_b_before);

    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();

    // Should merge into lower ID network
    let expected_network = if net_a_before.0 < net_b_before.0 {
        net_a_before
    } else {
        net_b_before
    };
    assert_eq!(result.connection.resulting_network, expected_network);
    assert!(result.connection.absorbed_network.is_some());

    // Both nodes should now be in same network
    assert_eq!(world.network_for_fluid_node(node_a), Some(expected_network));
    assert_eq!(world.network_for_fluid_node(node_b), Some(expected_network));
}

#[test]
fn fluid_nodes_connect_already_connected_returns_error() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();

    // Connect once
    world.connect_fluid_nodes(node_a, node_b).unwrap();

    // Connect again - should return AlreadyConnected error
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(matches!(result, Err(FluidNodeError::AlreadyConnected)));
}

// Note: Type mismatch tests (fluid_type_mismatch_prevents_connection,
// fluid_merge_typed_with_typeless_succeeds, fluid_merge_same_type_succeeds)
// are in src/tests/fluid/type_mismatch.rs because they require access to
// the pub(crate) set_fluid_type method.

#[test]
fn fluid_merge_both_typeless_succeeds() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _net_b) = world.add_fluid_node(seg_id).unwrap();

    // Both networks are typeless - should merge successfully
    let result = world.connect_fluid_nodes(node_a, node_b);
    assert!(result.is_ok());
}

// =========================================================================
// Disconnection / Split Tests
// =========================================================================

#[test]
fn fluid_nodes_disconnect_splits_network() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();

    world.connect_fluid_nodes(node_a, node_b).unwrap();

    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(result.disconnection.did_split());
    assert_ne!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );

    // Nodes should now be in different networks
    let net_a_after = world.network_for_fluid_node(node_a).unwrap();
    let net_b_after = world.network_for_fluid_node(node_b).unwrap();
    assert_ne!(net_a_after, net_b_after);
}

#[test]
fn fluid_nodes_disconnect_without_split() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = world.add_fluid_node(seg_id).unwrap();

    // Create triangle: A-B, B-C, C-A
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    world.connect_fluid_nodes(node_b, node_c).unwrap();
    world.connect_fluid_nodes(node_c, node_a).unwrap();

    let network_before = world.network_for_fluid_node(node_a).unwrap();

    // Disconnect A-B (but A and B still connected via C)
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(!result.disconnection.did_split());
    assert_eq!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );
    assert_eq!(result.disconnection.network_a, network_before);
}

// =========================================================================
// Pool Conservation Tests (Merge)
// =========================================================================

#[test]
fn fluid_merge_conserves_pool_level() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Add tank capacity and fluid to both networks
    world.add_tank(node_a, 1000).unwrap();
    world.add_tank(node_b, 2000).unwrap();
    world.add_fluid_to_pool(net_a, 500).unwrap();
    world.add_fluid_to_pool(net_b, 800).unwrap();

    // fluid_pool_level returns (level, capacity)
    let (pre_level_a, _) = world.fluid_pool_level(net_a).unwrap();
    let (pre_level_b, _) = world.fluid_pool_level(net_b).unwrap();
    let pre_total = pre_level_a + pre_level_b;

    // Merge
    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();

    // Verify pool level is conserved
    let (merged_level, _) = world
        .fluid_pool_level(result.connection.resulting_network)
        .unwrap();
    assert_eq!(merged_level, pre_total);
}

#[test]
fn fluid_merge_conserves_capacity() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, net_a) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = world.add_fluid_node(seg_id).unwrap();

    // Add tank capacity to both networks
    world.add_tank(node_a, 1000).unwrap();
    world.add_tank(node_a, 500).unwrap();
    world.add_tank(node_b, 2000).unwrap();

    let pre_capacity_a = world.fluid_network_stats(net_a).unwrap().pool_capacity;
    let pre_capacity_b = world.fluid_network_stats(net_b).unwrap().pool_capacity;
    let pre_total = pre_capacity_a + pre_capacity_b;

    // Merge
    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();

    // Verify capacity is conserved
    let merged_capacity = world
        .fluid_network_stats(result.connection.resulting_network)
        .unwrap()
        .pool_capacity;
    assert_eq!(merged_capacity, pre_total);
}

// =========================================================================
// Pool Conservation Tests (Split)
// =========================================================================

#[test]
fn fluid_split_conserves_pool_level() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();

    // Connect and add tanks with equal capacity
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = world.network_for_fluid_node(node_a).unwrap();

    world.add_tank(node_a, 1000).unwrap();
    world.add_tank(node_b, 1000).unwrap();
    world.add_fluid_to_pool(network, 1000).unwrap();

    let (pre_level, _) = world.fluid_pool_level(network).unwrap();

    // Disconnect - should split
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Verify total pool level is conserved
    let (level_a, _) = world
        .fluid_pool_level(result.disconnection.network_a)
        .unwrap();
    let (level_b, _) = world
        .fluid_pool_level(result.disconnection.network_b)
        .unwrap();
    assert_eq!(level_a + level_b, pre_level);
}

#[test]
fn fluid_split_distributes_proportionally() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();

    // Connect
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = world.network_for_fluid_node(node_a).unwrap();

    // Node A has 3x the capacity of node B
    world.add_tank(node_a, 3000).unwrap();
    world.add_tank(node_b, 1000).unwrap();

    // Add fluid that can be distributed
    world.add_fluid_to_pool(network, 4000).unwrap();

    // Disconnect
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network has which node
    let net_with_a = world.network_for_fluid_node(node_a).unwrap();
    let net_with_b = world.network_for_fluid_node(node_b).unwrap();

    let (level_a, _) = world.fluid_pool_level(net_with_a).unwrap();
    let (level_b, _) = world.fluid_pool_level(net_with_b).unwrap();

    // With 3:1 capacity ratio, pool should split roughly 3000:1000
    // Allow some rounding tolerance
    assert!((2900..=3100).contains(&level_a), "level_a = {}", level_a);
    assert!((900..=1100).contains(&level_b), "level_b = {}", level_b);
    assert_eq!(level_a + level_b, 4000);
}

#[test]
fn fluid_split_zero_capacity_side_gets_zero_pool() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();

    // Connect
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = world.network_for_fluid_node(node_a).unwrap();

    // Only node A has capacity
    world.add_tank(node_a, 1000).unwrap();
    // Node B has no tanks

    world.add_fluid_to_pool(network, 500).unwrap();

    // Disconnect
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network has which node
    let net_with_a = world.network_for_fluid_node(node_a).unwrap();
    let net_with_b = world.network_for_fluid_node(node_b).unwrap();

    let (level_a, _) = world.fluid_pool_level(net_with_a).unwrap();
    let (level_b, _) = world.fluid_pool_level(net_with_b).unwrap();

    // All fluid should go to node A's side (has all the capacity)
    assert_eq!(level_a, 500);
    assert_eq!(level_b, 0);
}

// =========================================================================
// Tank Tests
// =========================================================================

#[test]
fn add_tank_increases_network_capacity() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, network) = world.add_fluid_node(seg_id).unwrap();

    let before = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 0);

    let tank_id = world.add_tank(node, 1000).unwrap();

    let after = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 1000);

    // Verify tank info
    assert_eq!(world.tank_capacity(seg_id, tank_id), Some(1000));
    assert_eq!(world.tank_node(seg_id, tank_id), Some(node));
}

#[test]
fn remove_tank_decreases_network_capacity() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, network) = world.add_fluid_node(seg_id).unwrap();

    let tank_a = world.add_tank(node, 1000).unwrap();
    let tank_b = world.add_tank(node, 500).unwrap();

    let before = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 1500);

    world.remove_tank(seg_id, tank_a).unwrap();

    let after = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 500);

    // Tank A should be gone
    assert_eq!(world.tank_capacity(seg_id, tank_a), None);

    // Tank B should still exist
    assert_eq!(world.tank_capacity(seg_id, tank_b), Some(500));
}

#[test]
fn remove_tank_not_found() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, _) = world.add_fluid_node(seg_id).unwrap();
    let tank_id = world.add_tank(node, 1000).unwrap();

    world.remove_tank(seg_id, tank_id).unwrap();

    // Removing again should fail
    let result = world.remove_tank(seg_id, tank_id);
    assert!(matches!(result, Err(FluidNodeError::EntityNotFound)));
}

// =========================================================================
// Passive Source Tests
// =========================================================================

#[test]
fn add_passive_source_increases_production() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, network) = world.add_fluid_node(seg_id).unwrap();

    // Add tank capacity so network can hold fluid
    world.add_tank(node, 10000).unwrap();

    let before = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 0);

    let source_id = world.add_passive_fluid_source(seg_id, 100).unwrap();
    world
        .attach_passive_fluid_source(seg_id, source_id, node)
        .unwrap();

    let after = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 100);

    // Verify source info
    assert_eq!(world.passive_source_rate(seg_id, source_id), Some(100));
    assert_eq!(world.passive_source_node(seg_id, source_id), Some(node));
}

#[test]
fn remove_passive_source_decreases_production() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, network) = world.add_fluid_node(seg_id).unwrap();
    world.add_tank(node, 10000).unwrap();

    let source_a = world.add_passive_fluid_source(seg_id, 100).unwrap();
    world
        .attach_passive_fluid_source(seg_id, source_a, node)
        .unwrap();
    let source_b = world.add_passive_fluid_source(seg_id, 50).unwrap();
    world
        .attach_passive_fluid_source(seg_id, source_b, node)
        .unwrap();

    let before = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 150);

    world.remove_passive_fluid_source(seg_id, source_a).unwrap();

    let after = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 50);

    // Source A should be gone
    assert_eq!(world.passive_source_rate(seg_id, source_a), None);

    // Source B should still exist
    assert_eq!(world.passive_source_rate(seg_id, source_b), Some(50));
}

// =========================================================================
// Node Query Tests
// =========================================================================

#[test]
fn fluid_nodes_in_network_query() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = world.add_fluid_node(seg_id).unwrap();

    // Connect A and B, leave C separate
    world.connect_fluid_nodes(node_a, node_b).unwrap();

    let network_ab = world.network_for_fluid_node(node_a).unwrap();
    let network_c = world.network_for_fluid_node(node_c).unwrap();

    let nodes_ab = world.fluid_nodes_in_network(network_ab);
    assert_eq!(nodes_ab.len(), 2);
    assert!(nodes_ab.contains(&node_a));
    assert!(nodes_ab.contains(&node_b));

    let nodes_c = world.fluid_nodes_in_network(network_c);
    assert_eq!(nodes_c.len(), 1);
    assert!(nodes_c.contains(&node_c));
}

// =========================================================================
// Node Removal Edge Cases
// =========================================================================

#[test]
fn fluid_node_remove_with_connections_splits() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    // Create chain: A - B - C
    let (node_a, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = world.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = world.add_fluid_node(seg_id).unwrap();

    world.connect_fluid_nodes(node_a, node_b).unwrap();
    world.connect_fluid_nodes(node_b, node_c).unwrap();

    let network_before = world.network_for_fluid_node(node_a).unwrap();
    assert_eq!(world.network_for_fluid_node(node_c), Some(network_before));

    // Remove middle node
    world.remove_fluid_node(node_b).unwrap();

    // A and C should now be in different networks
    let net_a = world.network_for_fluid_node(node_a).unwrap();
    let net_c = world.network_for_fluid_node(node_c).unwrap();
    assert_ne!(net_a, net_c);
}

#[test]
fn fluid_node_remove_with_entities_fails() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, _network) = world.add_fluid_node(seg_id).unwrap();

    // Add a tank to the node
    world.add_tank(node, 1000).unwrap();

    // Removing should fail because there are attached entities
    let result = world.remove_fluid_node(node);
    assert!(matches!(result, Err(FluidNodeError::HasAttachedEntities)));
}

#[test]
fn fluid_node_remove_after_detaching_entities_succeeds() {
    let mut world = World::new();
    let seg_id = world
        .add_segment(SegmentBuilder::new().build_with_world(&world))
        .unwrap();

    let (node, _network) = world.add_fluid_node(seg_id).unwrap();

    // Add and then remove a tank
    let tank_id = world.add_tank(node, 1000).unwrap();
    world.remove_tank(seg_id, tank_id).unwrap();

    // Now removal should succeed
    let result = world.remove_fluid_node(node);
    assert!(result.is_ok());
}

// =========================================================================
// Buffer Network ID Sync Tests
// =========================================================================

const WATER: u16 = 1;
const ITEM_A: u16 = 10;

/// Helper: creates a World with a factory attached to a fluid node via input port,
/// returning (world, node, network, factory_ref, segment_id).
fn world_with_fluid_input_factory() -> (
    World,
    factory_types::FluidNodeId,
    factory_types::FluidNetworkId,
    factory_types::FactoryRef,
    factory_types::SegmentId,
) {
    let mut world = World::new_sequential();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power (required for factory to run)
    let power_node = world.add_power_node();
    let _gen = world.add_passive_generator(10_000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Create factory segment first
    let tpc = 10u16;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Fluid node + network on same segment as factory
    let (fluid_node, fluid_net) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(fluid_node, 100_000).unwrap();

    let factory_ref =
        factory_types::FactoryRef::new(segment_id, factory_types::FactoryId::new(0, 0));

    // Attach the factory port to the node graph
    world
        .connect_fluid_input(factory_ref, 0, fluid_node)
        .unwrap();

    (world, fluid_node, fluid_net, factory_ref, segment_id)
}

#[test]
fn merge_updates_buffer_network_ids() {
    let (mut world, node_a, net_a, factory_ref, segment_id) = world_with_fluid_input_factory();

    // Create a second node with its own network
    let (node_b, _net_b) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(node_b, 100_000).unwrap();

    // Verify the factory's buffer is on net_a before merge
    {
        let seg = world.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_a));
    }

    // Connect nodes — one network gets absorbed
    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();
    let surviving = result.connection.resulting_network;

    // Verify the factory's buffer now references the surviving network
    {
        let seg = world.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(surviving));
    }
}

#[test]
fn split_updates_buffer_network_ids() {
    let (mut world, node_a, _net_a, factory_ref, segment_id) = world_with_fluid_input_factory();

    // Create a second node and connect
    let (node_b, _net_b) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(node_b, 100_000).unwrap();
    world.connect_fluid_nodes(node_a, node_b).unwrap();

    let merged_net = world.network_for_fluid_node(node_a).unwrap();

    // Verify buffer is on merged network
    {
        let seg = world.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(merged_net));
    }

    // Disconnect — should split
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network node_a ended up on
    let net_after = world.network_for_fluid_node(node_a).unwrap();

    // Verify the factory's buffer now references the correct split network
    {
        let seg = world.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_after));
    }
}

#[test]
fn merge_transfers_online_rates() {
    let (mut world, node_a, _net_a, _factory_ref, segment_id) = world_with_fluid_input_factory();

    // Add fluid so factory can consume and go online
    let net = world.network_for_fluid_node(node_a).unwrap();
    world.add_fluid_to_pool(net, 50_000).unwrap();

    // Run enough ticks for the buffer to fill (200 mB over 10-tick cycle = 20 mB/tick)
    // Need at least 10 ticks for the factory to accumulate enough fluid to start
    for _ in 0..15 {
        world.run();
    }

    // Create second node
    let (node_b, net_b) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(node_b, 100_000).unwrap();

    // Before merge, net_b should have 0 consumption
    let stats_b = world.fluid_network_stats(net_b).unwrap();
    assert_eq!(stats_b.consumption, 0);

    // Connect — merge
    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();
    let surviving = result.connection.resulting_network;

    // The surviving network should have the online consumption from the factory
    let stats = world.fluid_network_stats(surviving).unwrap();
    // The factory has fluid_input with volume_per_cycle=200, cycle_ticks=10
    // rate = ceil(200 * 1024 / 10) = 20480, unscaled = 20480/1024 = 20
    assert!(
        stats.consumption > 0,
        "surviving network should have online consumption from factory, got {}",
        stats.consumption
    );
}

#[test]
fn split_transfers_online_rates() {
    let (mut world, node_a, _net_a, _factory_ref, segment_id) = world_with_fluid_input_factory();

    // Add fluid so factory can consume and stay online
    let net = world.network_for_fluid_node(node_a).unwrap();
    world.add_fluid_to_pool(net, 50_000).unwrap();

    // Run enough ticks for the buffer to fill and factory to go online
    for _ in 0..15 {
        world.run();
    }

    // Create second node and connect
    let (node_b, _) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(node_b, 100_000).unwrap();
    world.connect_fluid_nodes(node_a, node_b).unwrap();

    let merged = world.network_for_fluid_node(node_a).unwrap();

    // Factory should be reporting consumption on the merged network
    let stats_before = world.fluid_network_stats(merged).unwrap();
    assert!(
        stats_before.consumption > 0,
        "factory should be online and consuming before split"
    );

    // Disconnect
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // The network containing node_a (with the factory) should retain consumption
    let net_with_factory = world.network_for_fluid_node(node_a).unwrap();
    let stats_a = world.fluid_network_stats(net_with_factory).unwrap();

    // The network containing node_b (no factory) should have 0 consumption
    let net_without = world.network_for_fluid_node(node_b).unwrap();
    let stats_b = world.fluid_network_stats(net_without).unwrap();

    assert!(
        stats_a.consumption > 0,
        "factory's network should retain consumption: factory_net={}",
        stats_a.consumption,
    );
    assert_eq!(
        stats_b.consumption, 0,
        "node_b network should have 0 consumption"
    );
}

#[test]
fn nway_split_updates_buffer_network_ids() {
    let mut world = World::new_sequential();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power
    let power_node = world.add_power_node();
    let _gen = world.add_passive_generator(10_000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Create factory segment first (fluid nodes must be on same segment)
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Three fluid nodes: A - B - C (B is bridge) — all on factory segment
    let (node_a, net_a) = world.add_fluid_node(segment_id).unwrap();
    let (node_b, _) = world.add_fluid_node(segment_id).unwrap();
    let (node_c, _) = world.add_fluid_node(segment_id).unwrap();

    world.add_tank(node_a, 100_000).unwrap();
    world.add_tank(node_b, 100_000).unwrap();
    world.add_tank(node_c, 100_000).unwrap();

    world.connect_fluid_nodes(node_a, node_b).unwrap();
    world.connect_fluid_nodes(node_b, node_c).unwrap();

    let merged_net = world.network_for_fluid_node(node_a).unwrap();

    let factory_ref =
        factory_types::FactoryRef::new(segment_id, factory_types::FactoryId::new(0, 0));

    world.connect_fluid_input(factory_ref, 0, node_a).unwrap();

    // Remove bridge node B — splits into {A} and {C}
    // First detach B's tank
    let entities_b = world.entities_on_fluid_node(node_b);
    for entity in &entities_b {
        if let FluidEntityId::Tank(_, tank_id) = entity {
            world.remove_tank(segment_id, *tank_id).unwrap();
        }
    }
    let result = world.remove_fluid_node(node_b).unwrap();
    assert_eq!(result.resulting_networks.len(), 2);

    // Verify factory's buffer references node_a's new network
    let net_a_after = world.network_for_fluid_node(node_a).unwrap();
    assert_ne!(
        net_a_after, merged_net,
        "should have new network ID after split"
    );
    assert_ne!(net_a_after, net_a, "should have fresh network ID");

    {
        let seg = world.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_a_after));
    }

    // Affected factories should include our factory
    assert!(
        result.affected_factories.contains(&factory_ref),
        "affected_factories should contain the factory on node_a"
    );
}

#[test]
fn merge_affected_factories_correct() {
    let (mut world, node_a, _net_a, _factory_ref, segment_id) = world_with_fluid_input_factory();

    let (node_b, _) = world.add_fluid_node(segment_id).unwrap();

    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();

    // After merge, affected_factories should include all factories on the
    // resulting network (both surviving and absorbed sides) so that client
    // caches can sync satisfaction changes.
    if result.connection.absorbed_network.is_some() {
        // Factory on node_a survives the merge — it should still be in
        // affected_factories since its satisfaction may have changed.
        assert_eq!(result.affected_factories.len(), 1);
    }

    // Basic sanity: no duplicates
    let mut seen = std::collections::HashSet::new();
    for f in &result.affected_factories {
        assert!(seen.insert(*f), "duplicate in affected_factories");
    }
}

#[test]
fn entities_visibility_apis() {
    let (world, node_a, net_a, factory_ref, _) = world_with_fluid_input_factory();

    let expected = FluidEntityId::FactoryInput(factory_ref, 0);

    // Factory entity is on an implicit node (not the pipe junction node_a),
    // so entities_on_fluid_node(node_a) should NOT contain it.
    let entities = world.entities_on_fluid_node(node_a);
    assert!(
        !entities.contains(&expected),
        "pipe junction should not directly contain factory entity (it's on an implicit node)"
    );

    // But entities_in_fluid_network should include it (implicit node is in same network)
    let entities = world.entities_in_fluid_network(net_a);
    assert!(
        entities.contains(&expected),
        "entities_in_network should contain factory input"
    );

    // fluid_network_ids should include net_a
    let ids = world.fluid_network_ids();
    assert!(
        ids.contains(&net_a),
        "fluid_network_ids should contain net_a"
    );
}

// =========================================================================
// Merge Satisfaction Flush
// =========================================================================

/// When a consumer network merges with a producer network via
/// `connect_fluid_nodes`, the surviving network's satisfaction should
/// be correct immediately — without requiring `world.run()`.
#[test]
fn fluid_connect_nodes_flushes_satisfaction_on_merge() {
    let mut world = World::new_sequential();

    let power_node = world.add_power_node();
    let _gen = world.add_passive_generator(10_000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create factory segment first (fluid nodes must be on same segment)
    let tpc = 10;
    let vpc: u16 = 100;
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, vpc, 500),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Node A: consumer side — factory consuming fluid, no source
    let (node_a, _net_a) = world.add_fluid_node(segment_id).unwrap();
    world.add_tank(node_a, 10_000).unwrap();

    // Node B: producer side — passive source, no consumer
    let (node_b, _net_b) = world.add_fluid_node(segment_id).unwrap();
    let _src = world.add_passive_fluid_source(segment_id, 500).unwrap();
    world
        .attach_passive_fluid_source(segment_id, _src, node_b)
        .unwrap();
    world.add_tank(node_b, 10_000).unwrap();
    world
        .add_fluid_to_pool(world.network_for_fluid_node(node_b).unwrap(), 5_000)
        .unwrap();

    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0, 0));
    world.connect_fluid_input(factory_ref, 0, node_a).unwrap();

    // Run a few ticks to establish steady state
    for _ in 0..20 {
        world.run();
    }

    // Before merge: consumer network has no production → 0% satisfaction
    let net_a = world.network_for_fluid_node(node_a).unwrap();
    let sat_before = world.fluid_satisfaction(net_a);
    assert_eq!(
        sat_before, 0,
        "Consumer network should have 0% satisfaction before merge"
    );

    // Connect nodes — consumer's network gains producer's passive source + pool
    world.connect_fluid_nodes(node_a, node_b).unwrap();

    // WITHOUT running another tick, check satisfaction on the surviving network
    let surviving_net = world.network_for_fluid_node(node_a).unwrap();
    let sat_after = world.fluid_satisfaction(surviving_net);
    assert_eq!(
        sat_after, FLUID_SCALE,
        "Satisfaction should be 100% immediately after merge with producer"
    );
}
