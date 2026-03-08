//! Integration tests for fluid node graph API.

use factory_core::fluid::FluidNodeError;
use factory_core::world::World;

// =========================================================================
// Node CRUD Tests
// =========================================================================

#[test]
fn fluid_node_add_creates_singleton_network() {
    let mut world = World::new();

    let (node_a, net_a) = world.add_fluid_node();
    let (node_b, net_b) = world.add_fluid_node();

    // Each node should be in its own network
    assert_ne!(net_a, net_b);

    // Verify network lookup
    assert_eq!(world.network_for_fluid_node(node_a), Some(net_a));
    assert_eq!(world.network_for_fluid_node(node_b), Some(net_b));
}

#[test]
fn fluid_node_remove_clears_network() {
    let mut world = World::new();

    let (node, _network) = world.add_fluid_node();

    let result = world.remove_fluid_node(node);
    assert!(result.is_ok());

    // Node should no longer exist
    assert_eq!(world.network_for_fluid_node(node), None);
}

#[test]
fn fluid_node_remove_not_found() {
    let mut world = World::new();

    let (node, _) = world.add_fluid_node();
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

    let (node_a, net_a_before) = world.add_fluid_node();
    let (node_b, net_b_before) = world.add_fluid_node();
    assert_ne!(net_a_before, net_b_before);

    let result = world.connect_fluid_nodes(node_a, node_b).unwrap();

    // Should merge into lower ID network
    let expected_network = if net_a_before.0 < net_b_before.0 {
        net_a_before
    } else {
        net_b_before
    };
    assert_eq!(result.resulting_network, expected_network);
    assert!(result.absorbed_network.is_some());

    // Both nodes should now be in same network
    assert_eq!(world.network_for_fluid_node(node_a), Some(expected_network));
    assert_eq!(world.network_for_fluid_node(node_b), Some(expected_network));
}

#[test]
fn fluid_nodes_connect_already_connected_returns_error() {
    let mut world = World::new();

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();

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

    let (node_a, _net_a) = world.add_fluid_node();
    let (node_b, _net_b) = world.add_fluid_node();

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

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();

    world.connect_fluid_nodes(node_a, node_b).unwrap();

    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(result.did_split());
    assert_ne!(result.network_a, result.network_b);

    // Nodes should now be in different networks
    let net_a_after = world.network_for_fluid_node(node_a).unwrap();
    let net_b_after = world.network_for_fluid_node(node_b).unwrap();
    assert_ne!(net_a_after, net_b_after);
}

#[test]
fn fluid_nodes_disconnect_without_split() {
    let mut world = World::new();

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();
    let (node_c, _) = world.add_fluid_node();

    // Create triangle: A-B, B-C, C-A
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    world.connect_fluid_nodes(node_b, node_c).unwrap();
    world.connect_fluid_nodes(node_c, node_a).unwrap();

    let network_before = world.network_for_fluid_node(node_a).unwrap();

    // Disconnect A-B (but A and B still connected via C)
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(!result.did_split());
    assert_eq!(result.network_a, result.network_b);
    assert_eq!(result.network_a, network_before);
}

// =========================================================================
// Pool Conservation Tests (Merge)
// =========================================================================

#[test]
fn fluid_merge_conserves_pool_level() {
    let mut world = World::new();

    let (node_a, net_a) = world.add_fluid_node();
    let (node_b, net_b) = world.add_fluid_node();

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
    let (merged_level, _) = world.fluid_pool_level(result.resulting_network).unwrap();
    assert_eq!(merged_level, pre_total);
}

#[test]
fn fluid_merge_conserves_capacity() {
    let mut world = World::new();

    let (node_a, net_a) = world.add_fluid_node();
    let (node_b, net_b) = world.add_fluid_node();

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
        .fluid_network_stats(result.resulting_network)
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

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();

    // Connect and add tanks with equal capacity
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = world.network_for_fluid_node(node_a).unwrap();

    world.add_tank(node_a, 1000).unwrap();
    world.add_tank(node_b, 1000).unwrap();
    world.add_fluid_to_pool(network, 1000).unwrap();

    let (pre_level, _) = world.fluid_pool_level(network).unwrap();

    // Disconnect - should split
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.did_split());

    // Verify total pool level is conserved
    let (level_a, _) = world.fluid_pool_level(result.network_a).unwrap();
    let (level_b, _) = world.fluid_pool_level(result.network_b).unwrap();
    assert_eq!(level_a + level_b, pre_level);
}

#[test]
fn fluid_split_distributes_proportionally() {
    let mut world = World::new();

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();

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
    assert!(result.did_split());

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

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();

    // Connect
    world.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = world.network_for_fluid_node(node_a).unwrap();

    // Only node A has capacity
    world.add_tank(node_a, 1000).unwrap();
    // Node B has no tanks

    world.add_fluid_to_pool(network, 500).unwrap();

    // Disconnect
    let result = world.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.did_split());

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

    let (node, network) = world.add_fluid_node();

    let before = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 0);

    let tank_id = world.add_tank(node, 1000).unwrap();

    let after = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 1000);

    // Verify tank info
    assert_eq!(world.tank_capacity(tank_id), Some(1000));
    assert_eq!(world.tank_node(tank_id), Some(node));
}

#[test]
fn remove_tank_decreases_network_capacity() {
    let mut world = World::new();

    let (node, network) = world.add_fluid_node();

    let tank_a = world.add_tank(node, 1000).unwrap();
    let tank_b = world.add_tank(node, 500).unwrap();

    let before = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 1500);

    world.remove_tank(tank_a).unwrap();

    let after = world.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 500);

    // Tank A should be gone
    assert_eq!(world.tank_capacity(tank_a), None);

    // Tank B should still exist
    assert_eq!(world.tank_capacity(tank_b), Some(500));
}

#[test]
fn remove_tank_not_found() {
    let mut world = World::new();

    let (node, _) = world.add_fluid_node();
    let tank_id = world.add_tank(node, 1000).unwrap();

    world.remove_tank(tank_id).unwrap();

    // Removing again should fail
    let result = world.remove_tank(tank_id);
    assert!(matches!(result, Err(FluidNodeError::EntityNotFound)));
}

// =========================================================================
// Passive Source Tests
// =========================================================================

#[test]
fn add_passive_source_increases_production() {
    let mut world = World::new();

    let (node, network) = world.add_fluid_node();

    // Add tank capacity so network can hold fluid
    world.add_tank(node, 10000).unwrap();

    let before = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 0);

    let source_id = world.add_passive_fluid_source_to_node(node, 100).unwrap();

    let after = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 100);

    // Verify source info
    assert_eq!(world.passive_source_rate(source_id), Some(100));
    assert_eq!(world.passive_source_node(source_id), Some(node));
}

#[test]
fn remove_passive_source_decreases_production() {
    let mut world = World::new();

    let (node, network) = world.add_fluid_node();
    world.add_tank(node, 10000).unwrap();

    let source_a = world.add_passive_fluid_source_to_node(node, 100).unwrap();
    let source_b = world.add_passive_fluid_source_to_node(node, 50).unwrap();

    let before = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 150);

    world
        .remove_passive_fluid_source_from_node(source_a)
        .unwrap();

    let after = world.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 50);

    // Source A should be gone
    assert_eq!(world.passive_source_rate(source_a), None);

    // Source B should still exist
    assert_eq!(world.passive_source_rate(source_b), Some(50));
}

// =========================================================================
// Node Query Tests
// =========================================================================

#[test]
fn fluid_nodes_in_network_query() {
    let mut world = World::new();

    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();
    let (node_c, _) = world.add_fluid_node();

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

    // Create chain: A - B - C
    let (node_a, _) = world.add_fluid_node();
    let (node_b, _) = world.add_fluid_node();
    let (node_c, _) = world.add_fluid_node();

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

    let (node, _network) = world.add_fluid_node();

    // Add a tank to the node
    world.add_tank(node, 1000).unwrap();

    // Removing should fail because there are attached entities
    let result = world.remove_fluid_node(node);
    assert!(matches!(result, Err(FluidNodeError::HasAttachedEntities)));
}

#[test]
fn fluid_node_remove_after_detaching_entities_succeeds() {
    let mut world = World::new();

    let (node, _network) = world.add_fluid_node();

    // Add and then remove a tank
    let tank_id = world.add_tank(node, 1000).unwrap();
    world.remove_tank(tank_id).unwrap();

    // Now removal should succeed
    let result = world.remove_fluid_node(node);
    assert!(result.is_ok());
}
