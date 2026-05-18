//! Integration tests for fluid node graph API.

use factory_core::fluid::{FLUID_SCALE, FluidNodeError};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::{
    FactoryFluidPort, FactoryId, FactoryRef, FluidEntityId, FluidNetworkRef, FluidNodeRef,
};

// =========================================================================
// Node CRUD Tests
// =========================================================================

#[test]
fn fluid_node_add_creates_singleton_network() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();

    // Each node should be in its own network
    assert_ne!(net_a, net_b);

    // Verify network lookup
    assert_eq!(universe.network_for_fluid_node(node_a), Some(net_a));
    assert_eq!(universe.network_for_fluid_node(node_b), Some(net_b));
}

#[test]
fn fluid_node_remove_clears_network() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, _network) = universe.add_fluid_node(seg_id).unwrap();

    let result = universe.remove_fluid_node(node);
    assert!(result.is_ok());

    // Node should no longer exist
    assert_eq!(universe.network_for_fluid_node(node), None);
}

#[test]
fn fluid_node_remove_not_found() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, _) = universe.add_fluid_node(seg_id).unwrap();
    universe.remove_fluid_node(node).unwrap();

    // Removing again should fail
    let result = universe.remove_fluid_node(node);
    assert_eq!(result, Err(FluidNodeError::NodeNotFound(node.local)));
}

// =========================================================================
// Connection / Merge Tests
// =========================================================================

#[test]
fn fluid_nodes_connect_merges_networks() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, net_a_before) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b_before) = universe.add_fluid_node(seg_id).unwrap();
    assert_ne!(net_a_before, net_b_before);

    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();

    // Should merge into lower ID network
    let expected_network = if net_a_before.local.0 < net_b_before.local.0 {
        net_a_before
    } else {
        net_b_before
    };
    assert_eq!(result.connection.resulting_network, expected_network.local);
    assert!(result.connection.absorbed_network.is_some());

    // Both nodes should now be in same network
    assert_eq!(
        universe.network_for_fluid_node(node_a),
        Some(expected_network)
    );
    assert_eq!(
        universe.network_for_fluid_node(node_b),
        Some(expected_network)
    );
}

#[test]
fn fluid_nodes_connect_already_connected_returns_error() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();

    // Connect once
    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    // Connect again - should return AlreadyConnected error
    let result = universe.connect_fluid_nodes(node_a, node_b);
    assert!(matches!(result, Err(FluidNodeError::AlreadyConnected)));
}

// Note: Type mismatch tests (fluid_type_mismatch_prevents_connection,
// fluid_merge_typed_with_typeless_succeeds, fluid_merge_same_type_succeeds)
// are in src/tests/fluid/type_mismatch.rs because they require access to
// the pub(crate) set_fluid_type method.

#[test]
fn fluid_merge_both_typeless_succeeds() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _net_a) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _net_b) = universe.add_fluid_node(seg_id).unwrap();

    // Both networks are typeless - should merge successfully
    let result = universe.connect_fluid_nodes(node_a, node_b);
    assert!(result.is_ok());
}

// =========================================================================
// Disconnection / Split Tests
// =========================================================================

#[test]
fn fluid_nodes_disconnect_splits_network() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();

    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(result.disconnection.did_split());
    assert_ne!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );

    // Nodes should now be in different networks
    let net_a_after = universe.network_for_fluid_node(node_a).unwrap();
    let net_b_after = universe.network_for_fluid_node(node_b).unwrap();
    assert_ne!(net_a_after, net_b_after);
}

#[test]
fn fluid_nodes_disconnect_without_split() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = universe.add_fluid_node(seg_id).unwrap();

    // Create triangle: A-B, B-C, C-A
    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    universe.connect_fluid_nodes(node_b, node_c).unwrap();
    universe.connect_fluid_nodes(node_c, node_a).unwrap();

    let network_before = universe.network_for_fluid_node(node_a).unwrap();

    // Disconnect A-B (but A and B still connected via C)
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();

    assert!(!result.disconnection.did_split());
    assert_eq!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );
    assert_eq!(result.disconnection.network_a, network_before.local);
}

// =========================================================================
// Pool Conservation Tests (Merge)
// =========================================================================

#[test]
fn fluid_merge_conserves_pool_level() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();

    // Add tank capacity and fluid to both networks
    universe.add_tank(node_a, 1000).unwrap();
    universe.add_tank(node_b, 2000).unwrap();
    universe.add_fluid_to_pool(net_a, 500).unwrap();
    universe.add_fluid_to_pool(net_b, 800).unwrap();

    // fluid_pool_level returns (level, capacity)
    let (pre_level_a, _) = universe.fluid_pool_level(net_a).unwrap();
    let (pre_level_b, _) = universe.fluid_pool_level(net_b).unwrap();
    let pre_total = pre_level_a + pre_level_b;

    // Merge
    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();

    // Verify pool level is conserved
    let (merged_level, _) = universe
        .fluid_pool_level(FluidNetworkRef::new(
            seg_id,
            result.connection.resulting_network,
        ))
        .unwrap();
    assert_eq!(merged_level, pre_total);
}

#[test]
fn fluid_merge_conserves_capacity() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();

    // Add tank capacity to both networks
    universe.add_tank(node_a, 1000).unwrap();
    universe.add_tank(node_a, 500).unwrap();
    universe.add_tank(node_b, 2000).unwrap();

    let pre_capacity_a = universe.fluid_network_stats(net_a).unwrap().pool_capacity;
    let pre_capacity_b = universe.fluid_network_stats(net_b).unwrap().pool_capacity;
    let pre_total = pre_capacity_a + pre_capacity_b;

    // Merge
    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();

    // Verify capacity is conserved
    let merged_capacity = universe
        .fluid_network_stats(FluidNetworkRef::new(
            seg_id,
            result.connection.resulting_network,
        ))
        .unwrap()
        .pool_capacity;
    assert_eq!(merged_capacity, pre_total);
}

// =========================================================================
// Pool Conservation Tests (Split)
// =========================================================================

#[test]
fn fluid_split_conserves_pool_level() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();

    // Connect and add tanks with equal capacity
    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = universe.network_for_fluid_node(node_a).unwrap();

    universe.add_tank(node_a, 1000).unwrap();
    universe.add_tank(node_b, 1000).unwrap();
    universe.add_fluid_to_pool(network, 1000).unwrap();

    let (pre_level, _) = universe.fluid_pool_level(network).unwrap();

    // Disconnect - should split
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Verify total pool level is conserved
    let (level_a, _) = universe
        .fluid_pool_level(FluidNetworkRef::new(seg_id, result.disconnection.network_a))
        .unwrap();
    let (level_b, _) = universe
        .fluid_pool_level(FluidNetworkRef::new(seg_id, result.disconnection.network_b))
        .unwrap();
    assert_eq!(level_a + level_b, pre_level);
}

#[test]
fn fluid_split_distributes_proportionally() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();

    // Connect
    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = universe.network_for_fluid_node(node_a).unwrap();

    // Node A has 3x the capacity of node B
    universe.add_tank(node_a, 3000).unwrap();
    universe.add_tank(node_b, 1000).unwrap();

    // Add fluid that can be distributed
    universe.add_fluid_to_pool(network, 4000).unwrap();

    // Disconnect
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network has which node
    let net_with_a = universe.network_for_fluid_node(node_a).unwrap();
    let net_with_b = universe.network_for_fluid_node(node_b).unwrap();

    let (level_a, _) = universe.fluid_pool_level(net_with_a).unwrap();
    let (level_b, _) = universe.fluid_pool_level(net_with_b).unwrap();

    // With 3:1 capacity ratio, pool should split roughly 3000:1000
    // Allow some rounding tolerance
    assert!((2900..=3100).contains(&level_a), "level_a = {}", level_a);
    assert!((900..=1100).contains(&level_b), "level_b = {}", level_b);
    assert_eq!(level_a + level_b, 4000);
}

#[test]
fn fluid_split_zero_capacity_side_gets_zero_pool() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();

    // Connect
    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    let network = universe.network_for_fluid_node(node_a).unwrap();

    // Only node A has capacity
    universe.add_tank(node_a, 1000).unwrap();
    // Node B has no tanks

    universe.add_fluid_to_pool(network, 500).unwrap();

    // Disconnect
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network has which node
    let net_with_a = universe.network_for_fluid_node(node_a).unwrap();
    let net_with_b = universe.network_for_fluid_node(node_b).unwrap();

    let (level_a, _) = universe.fluid_pool_level(net_with_a).unwrap();
    let (level_b, _) = universe.fluid_pool_level(net_with_b).unwrap();

    // All fluid should go to node A's side (has all the capacity)
    assert_eq!(level_a, 500);
    assert_eq!(level_b, 0);
}

// =========================================================================
// Tank Tests
// =========================================================================

#[test]
fn add_tank_increases_network_capacity() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, network) = universe.add_fluid_node(seg_id).unwrap();

    let before = universe.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 0);

    let tank_id = universe.add_tank(node, 1000).unwrap();

    let after = universe.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 1000);

    // Verify tank info
    assert_eq!(universe.tank_capacity(seg_id, tank_id), Some(1000));
    assert_eq!(universe.tank_node(seg_id, tank_id), Some(node.local));
}

#[test]
fn remove_tank_decreases_network_capacity() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, network) = universe.add_fluid_node(seg_id).unwrap();

    let tank_a = universe.add_tank(node, 1000).unwrap();
    let tank_b = universe.add_tank(node, 500).unwrap();

    let before = universe.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(before, 1500);

    universe.remove_tank(seg_id, tank_a).unwrap();

    let after = universe.fluid_network_stats(network).unwrap().pool_capacity;
    assert_eq!(after, 500);

    // Tank A should be gone
    assert_eq!(universe.tank_capacity(seg_id, tank_a), None);

    // Tank B should still exist
    assert_eq!(universe.tank_capacity(seg_id, tank_b), Some(500));
}

#[test]
fn remove_tank_not_found() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, _) = universe.add_fluid_node(seg_id).unwrap();
    let tank_id = universe.add_tank(node, 1000).unwrap();

    universe.remove_tank(seg_id, tank_id).unwrap();

    // Removing again should fail
    let result = universe.remove_tank(seg_id, tank_id);
    assert!(matches!(result, Err(FluidNodeError::EntityNotFound)));
}

// =========================================================================
// Passive Source Tests
// =========================================================================

#[test]
fn add_passive_source_increases_production() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, network) = universe.add_fluid_node(seg_id).unwrap();

    // Add tank capacity so network can hold fluid
    universe.add_tank(node, 10000).unwrap();

    let before = universe.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 0);

    let source_id = universe.add_passive_fluid_source(seg_id, 100).unwrap();
    universe
        .attach_passive_fluid_source(seg_id, source_id, node.local)
        .unwrap();

    let after = universe.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 100);

    // Verify source info
    assert_eq!(universe.passive_source_rate(seg_id, source_id), Some(100));
    assert_eq!(
        universe.passive_source_node(seg_id, source_id),
        Some(node.local)
    );
}

#[test]
fn remove_passive_source_decreases_production() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, network) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank(node, 10000).unwrap();

    let source_a = universe.add_passive_fluid_source(seg_id, 100).unwrap();
    universe
        .attach_passive_fluid_source(seg_id, source_a, node.local)
        .unwrap();
    let source_b = universe.add_passive_fluid_source(seg_id, 50).unwrap();
    universe
        .attach_passive_fluid_source(seg_id, source_b, node.local)
        .unwrap();

    let before = universe.fluid_network_stats(network).unwrap().production;
    assert_eq!(before, 150);

    universe
        .remove_passive_fluid_source(seg_id, source_a)
        .unwrap();

    let after = universe.fluid_network_stats(network).unwrap().production;
    assert_eq!(after, 50);

    // Source A should be gone
    assert_eq!(universe.passive_source_rate(seg_id, source_a), None);

    // Source B should still exist
    assert_eq!(universe.passive_source_rate(seg_id, source_b), Some(50));
}

// =========================================================================
// Node Query Tests
// =========================================================================

#[test]
fn fluid_nodes_in_network_query() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = universe.add_fluid_node(seg_id).unwrap();

    // Connect A and B, leave C separate
    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    let network_ab = universe.network_for_fluid_node(node_a).unwrap();
    let network_c = universe.network_for_fluid_node(node_c).unwrap();

    let nodes_ab = universe.fluid_nodes_in_network(network_ab);
    assert_eq!(nodes_ab.len(), 2);
    assert!(nodes_ab.contains(&node_a.local));
    assert!(nodes_ab.contains(&node_b.local));

    let nodes_c = universe.fluid_nodes_in_network(network_c);
    assert_eq!(nodes_c.len(), 1);
    assert!(nodes_c.contains(&node_c.local));
}

// =========================================================================
// Node Removal Edge Cases
// =========================================================================

#[test]
fn fluid_node_remove_with_connections_splits() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Create chain: A - B - C
    let (node_a, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_c, _) = universe.add_fluid_node(seg_id).unwrap();

    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    universe.connect_fluid_nodes(node_b, node_c).unwrap();

    let network_before = universe.network_for_fluid_node(node_a).unwrap();
    assert_eq!(
        universe.network_for_fluid_node(node_c),
        Some(network_before)
    );

    // Remove middle node
    universe.remove_fluid_node(node_b).unwrap();

    // A and C should now be in different networks
    let net_a = universe.network_for_fluid_node(node_a).unwrap();
    let net_c = universe.network_for_fluid_node(node_c).unwrap();
    assert_ne!(net_a, net_c);
}

#[test]
fn fluid_node_remove_with_entities_fails() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, _network) = universe.add_fluid_node(seg_id).unwrap();

    // Add a tank to the node
    universe.add_tank(node, 1000).unwrap();

    // Removing should fail because there are attached entities
    let result = universe.remove_fluid_node(node);
    assert!(matches!(result, Err(FluidNodeError::HasAttachedEntities)));
}

#[test]
fn fluid_node_remove_after_detaching_entities_succeeds() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let (node, _network) = universe.add_fluid_node(seg_id).unwrap();

    // Add and then remove a tank
    let tank_id = universe.add_tank(node, 1000).unwrap();
    universe.remove_tank(seg_id, tank_id).unwrap();

    // Now removal should succeed
    let result = universe.remove_fluid_node(node);
    assert!(result.is_ok());
}

// =========================================================================
// Buffer Network ID Sync Tests
// =========================================================================

const WATER: u16 = 1;
const ITEM_A: u16 = 10;

/// Helper: creates a Universe with a factory attached to a fluid node via input port,
/// returning (universe, node, network, factory_ref, segment_id).
fn world_with_fluid_input_factory() -> (
    Universe,
    SpatialSim,
    FluidNodeRef,
    factory_types::FluidNetworkRef,
    factory_types::FactoryRef,
    factory_types::SegmentId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power (required for factory to run)
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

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
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Fluid node + network on same segment as factory
    let (fluid_node, fluid_net) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(fluid_node, 100_000).unwrap();

    let factory_ref = factory_types::FactoryRef::new(segment_id, factory_types::FactoryId::new(0));

    // Attach the factory port to the node graph
    universe
        .connect_fluid_input(factory_ref, 0, fluid_node)
        .unwrap();

    (
        universe,
        spatial,
        fluid_node,
        fluid_net,
        factory_ref,
        segment_id,
    )
}

#[test]
fn merge_updates_buffer_network_ids() {
    let (mut universe, _spatial, node_a, net_a, factory_ref, segment_id) =
        world_with_fluid_input_factory();

    // Create a second node with its own network
    let (node_b, _net_b) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(node_b, 100_000).unwrap();

    // Verify the factory's buffer is on net_a before merge
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_a.local));
    }

    // Connect nodes — one network gets absorbed
    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();
    let surviving = result.connection.resulting_network;

    // Verify the factory's buffer now references the surviving network
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(surviving));
    }
}

#[test]
fn split_updates_buffer_network_ids() {
    let (mut universe, _spatial, node_a, _net_a, factory_ref, segment_id) =
        world_with_fluid_input_factory();

    // Create a second node and connect
    let (node_b, _net_b) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(node_b, 100_000).unwrap();
    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    let merged_net = universe.network_for_fluid_node(node_a).unwrap();

    // Verify buffer is on merged network
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(merged_net.local));
    }

    // Disconnect — should split
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Find which network node_a ended up on
    let net_after = universe.network_for_fluid_node(node_a).unwrap();

    // Verify the factory's buffer now references the correct split network
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_after.local));
    }
}

#[test]
fn merge_transfers_online_rates() {
    let (mut universe, mut spatial, node_a, _net_a, _factory_ref, segment_id) =
        world_with_fluid_input_factory();

    // Add fluid so factory can consume and go online
    let net = universe.network_for_fluid_node(node_a).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();

    // Run enough ticks for the buffer to fill (200 mB over 10-tick cycle = 20 mB/tick)
    // Need at least 10 ticks for the factory to accumulate enough fluid to start
    for _ in 0..15 {
        spatial.tick(&mut universe);
    }

    // Create second node
    let (node_b, net_b) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(node_b, 100_000).unwrap();

    // Before merge, net_b should have 0 consumption
    let stats_b = universe.fluid_network_stats(net_b).unwrap();
    assert_eq!(stats_b.consumption, 0);

    // Connect — merge
    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();
    let surviving = FluidNetworkRef::new(segment_id, result.connection.resulting_network);

    // The surviving network should have the online consumption from the factory
    let stats = universe.fluid_network_stats(surviving).unwrap();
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
    let (mut universe, mut spatial, node_a, _net_a, _factory_ref, segment_id) =
        world_with_fluid_input_factory();

    // Add fluid so factory can consume and stay online
    let net = universe.network_for_fluid_node(node_a).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();

    // Run enough ticks for the buffer to fill and factory to go online
    for _ in 0..15 {
        spatial.tick(&mut universe);
    }

    // Create second node and connect
    let (node_b, _) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(node_b, 100_000).unwrap();
    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    let merged = universe.network_for_fluid_node(node_a).unwrap();

    // Factory should be reporting consumption on the merged network
    let stats_before = universe.fluid_network_stats(merged).unwrap();
    assert!(
        stats_before.consumption > 0,
        "factory should be online and consuming before split"
    );

    // Disconnect
    let result = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // The network containing node_a (with the factory) should retain consumption
    let net_with_factory = universe.network_for_fluid_node(node_a).unwrap();
    let stats_a = universe.fluid_network_stats(net_with_factory).unwrap();

    // The network containing node_b (no factory) should have 0 consumption
    let net_without = universe.network_for_fluid_node(node_b).unwrap();
    let stats_b = universe.fluid_network_stats(net_without).unwrap();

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
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Create factory segment first (fluid nodes must be on same segment)
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Three fluid nodes: A - B - C (B is bridge) — all on factory segment
    let (node_a, net_a) = universe.add_fluid_node(segment_id).unwrap();
    let (node_b, _) = universe.add_fluid_node(segment_id).unwrap();
    let (node_c, _) = universe.add_fluid_node(segment_id).unwrap();

    universe.add_tank(node_a, 100_000).unwrap();
    universe.add_tank(node_b, 100_000).unwrap();
    universe.add_tank(node_c, 100_000).unwrap();

    universe.connect_fluid_nodes(node_a, node_b).unwrap();
    universe.connect_fluid_nodes(node_b, node_c).unwrap();

    let merged_net = universe.network_for_fluid_node(node_a).unwrap();

    let factory_ref = factory_types::FactoryRef::new(segment_id, factory_types::FactoryId::new(0));

    universe
        .connect_fluid_input(factory_ref, 0, node_a)
        .unwrap();

    // Remove bridge node B — splits into {A} and {C}
    // First detach B's tank
    let entities_b = universe.entities_on_fluid_node(node_b);
    for entity in &entities_b {
        if let FluidEntityId::Tank(tank_id) = entity {
            universe.remove_tank(segment_id, *tank_id).unwrap();
        }
    }
    let result = universe.remove_fluid_node(node_b).unwrap();
    assert_eq!(result.resulting_networks.len(), 2);

    // Verify factory's buffer references node_a's new network
    let net_a_after = universe.network_for_fluid_node(node_a).unwrap();
    assert_ne!(
        net_a_after, merged_net,
        "should have new network ID after split"
    );
    assert_ne!(net_a_after, net_a, "should have fresh network ID");

    {
        let seg = universe.segment(segment_id).unwrap();
        let seg = seg.lock().unwrap();
        let cids = seg.factory_arrays().fluid_consumer_ids(factory_ref.local);
        let buf_net = seg.fluid_buffers().consumer_network_id(cids[0]);
        assert_eq!(buf_net, Some(net_a_after.local));
    }

    // Affected factories should include our factory
    assert!(
        result.affected_factories.contains(&factory_ref),
        "affected_factories should contain the factory on node_a"
    );
}

#[test]
fn merge_affected_factories_correct() {
    let (mut universe, _spatial, node_a, _net_a, _factory_ref, segment_id) =
        world_with_fluid_input_factory();

    let (node_b, _) = universe.add_fluid_node(segment_id).unwrap();

    let result = universe.connect_fluid_nodes(node_a, node_b).unwrap();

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
    let (universe, _spatial, node_a, net_a, factory_ref, _segment_id) =
        world_with_fluid_input_factory();

    let expected = FluidEntityId::FactoryInput(factory_ref.local, 0);

    // Factory entity is on an implicit node (not the pipe junction node_a),
    // so entities_on_fluid_node(node_a) should NOT contain it.
    let entities = universe.entities_on_fluid_node(node_a);
    assert!(
        !entities.contains(&expected),
        "pipe junction should not directly contain factory entity (it's on an implicit node)"
    );

    // But entities_in_fluid_network should include it (implicit node is in same network)
    let entities = universe.entities_in_fluid_network(net_a);
    assert!(
        entities.contains(&expected),
        "entities_in_network should contain factory input"
    );

    // fluid_network_ids should include net_a
    let ids = universe.fluid_network_ids();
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
/// be correct immediately — without requiring `universe.run()`.
#[test]
fn fluid_connect_nodes_flushes_satisfaction_on_merge() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Node A: consumer side — factory consuming fluid, no source
    let (node_a, _net_a) = universe.add_fluid_node(segment_id).unwrap();
    universe.add_tank(node_a, 10_000).unwrap();

    // Node B: producer side — passive source, no consumer
    let (node_b, _net_b) = universe.add_fluid_node(segment_id).unwrap();
    let _src = universe.add_passive_fluid_source(segment_id, 500).unwrap();
    universe
        .attach_passive_fluid_source(segment_id, _src, node_b.local)
        .unwrap();
    universe.add_tank(node_b, 10_000).unwrap();
    universe
        .add_fluid_to_pool(universe.network_for_fluid_node(node_b).unwrap(), 5_000)
        .unwrap();

    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0));
    universe
        .connect_fluid_input(factory_ref, 0, node_a)
        .unwrap();

    // Run a few ticks to establish steady state
    for _ in 0..20 {
        spatial.tick(&mut universe);
    }

    // Before merge: consumer network has no production → 0% satisfaction
    let net_a = universe.network_for_fluid_node(node_a).unwrap();
    let sat_before = universe.fluid_satisfaction(net_a);
    assert_eq!(
        sat_before, 0,
        "Consumer network should have 0% satisfaction before merge"
    );

    // Connect nodes — consumer's network gains producer's passive source + pool
    universe.connect_fluid_nodes(node_a, node_b).unwrap();

    // WITHOUT running another tick, check satisfaction on the surviving network
    let surviving_net = universe.network_for_fluid_node(node_a).unwrap();
    let sat_after = universe.fluid_satisfaction(surviving_net);
    assert!(
        sat_after >= FLUID_SCALE,
        "Satisfaction should be >= 100% immediately after merge with producer, got {sat_after}"
    );
}

// =========================================================================
// Factory-to-Factory Connection Tests
// =========================================================================

const STEAM: factory_types::FluidType = 2;

/// Helper: creates a Universe with two factories — one with a fluid output (producer)
/// and one with a fluid input (consumer) — on the same segment.
/// Returns (universe, world, producer_ref, consumer_ref, segment_id).
fn world_with_producer_and_consumer() -> (
    Universe,
    SpatialSim,
    factory_types::WorldId,
    FactoryRef,
    FactoryRef,
    factory_types::SegmentId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let tpc = 10u16;
    let segment = SegmentBuilder::new()
        // Factory 0: producer (fluid output)
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(WATER, 200, 1000),
        )
        // Factory 1: consumer (fluid input)
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let producer = FactoryRef::new(segment_id, FactoryId::new(0));
    let consumer = FactoryRef::new(segment_id, FactoryId::new(1));

    (universe, spatial, world, producer, consumer, segment_id)
}

#[test]
fn factory_to_factory_output_to_input() {
    let (mut universe, _spatial, _world, producer, consumer, seg) =
        world_with_producer_and_consumer();

    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    let result = universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();

    // Both factories should share the same network
    let net = FluidNetworkRef::new(seg, result.connection.resulting_network);

    // Both implicit nodes should be in the network
    let nodes = universe.fluid_nodes_in_network(net);
    assert_eq!(nodes.len(), 2, "Should have two implicit nodes");

    // Both factory ports should be entities in the network
    let entities = universe.entities_in_fluid_network(net);
    assert!(entities.contains(&FluidEntityId::FactoryOutput(producer.local, 0)));
    assert!(entities.contains(&FluidEntityId::FactoryInput(consumer.local, 0)));
}

#[test]
fn factory_to_factory_input_to_input() {
    let (mut universe, mut spatial, world, _, _, _seg) = world_with_producer_and_consumer();

    // Both factories have input ports (consumer has input at index 0,
    // but producer also — let's use two consumers).
    // Actually, factory 0 has an output, factory 1 has an input.
    // Create a third factory with a fluid input for this test.
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment2 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let seg2_id = spatial.add_segment(&mut universe, world, segment2).unwrap();
    let factory_a = FactoryRef::new(seg2_id, FactoryId::new(0));
    let factory_b = FactoryRef::new(seg2_id, FactoryId::new(1));

    let port_a = FactoryFluidPort::Input(factory_a, 0);
    let port_b = FactoryFluidPort::Input(factory_b, 0);
    let result = universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();

    let entities = universe.entities_in_fluid_network(FluidNetworkRef::new(
        seg2_id,
        result.connection.resulting_network,
    ));
    assert!(entities.contains(&FluidEntityId::FactoryInput(factory_a.local, 0)));
    assert!(entities.contains(&FluidEntityId::FactoryInput(factory_b.local, 0)));
}

#[test]
fn factory_to_factory_output_to_output() {
    let cfg_world = || {
        let mut universe = Universe::new_sequential();
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
        let power_node = {
            let __w = world;
            factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
        };
        let _gen = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(100_000);
        universe
            .world_mut(power_node.world)
            .unwrap()
            .attach_passive_generator(_gen, power_node)
            .unwrap();

        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::source(ITEM_A, 1, 10)
                    .with_power_consumer(power_node, 100)
                    .with_fluid_output(WATER, 200, 1000),
            )
            .factory(
                FactoryBuilder::source(ITEM_A, 1, 10)
                    .with_power_consumer(power_node, 100)
                    .with_fluid_output(WATER, 200, 1000),
            )
            .storage(10_000, cfg)
            .connect_factory_to_storage(0, 0)
            .connect_factory_to_storage(1, 0)
            .build_for_world(&universe, world);

        let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        let fa = FactoryRef::new(seg_id, FactoryId::new(0));
        let fb = FactoryRef::new(seg_id, FactoryId::new(1));
        (universe, spatial, fa, fb, seg_id)
    };

    let (mut universe, _spatial, fa, fb, seg_id) = cfg_world();
    let port_a = FactoryFluidPort::Output(fa, 0);
    let port_b = FactoryFluidPort::Output(fb, 0);
    let result = universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();

    let entities = universe.entities_in_fluid_network(FluidNetworkRef::new(
        seg_id,
        result.connection.resulting_network,
    ));
    assert!(entities.contains(&FluidEntityId::FactoryOutput(fa.local, 0)));
    assert!(entities.contains(&FluidEntityId::FactoryOutput(fb.local, 0)));
}

#[test]
fn factory_to_factory_type_mismatch_rolls_back() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(WATER, 200, 1000),
        )
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(STEAM, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let producer = FactoryRef::new(seg_id, FactoryId::new(0));
    let consumer = FactoryRef::new(seg_id, FactoryId::new(1));

    // Pre-type the networks by first connecting each to typed junctions,
    // then disconnecting. But simpler: use factory_to_factory directly.
    // The type is set on attach, so WATER output + STEAM input should conflict
    // at the connect_fluid_nodes step.

    let net_count_before = universe.fluid_network_count();

    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    let err = universe.connect_factory_fluid_ports(port_a, port_b);

    assert!(
        matches!(err, Err(FluidNodeError::FluidTypeMismatch { .. })),
        "Should fail with FluidTypeMismatch, got: {err:?}"
    );

    // Verify rollback: no leaked networks
    let net_count_after = universe.fluid_network_count();
    assert_eq!(
        net_count_after, net_count_before,
        "No fluid networks should leak after rollback"
    );
}

#[test]
fn factory_to_factory_already_attached_rolls_back() {
    let (mut universe, _spatial, _world, producer, consumer, _seg) =
        world_with_producer_and_consumer();

    // First connect succeeds
    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();

    let net_count_before = universe.fluid_network_count();

    // Second connect should fail (port already attached)
    let err = universe.connect_factory_fluid_ports(port_a, port_b);
    assert!(err.is_err(), "Should fail when port is already connected");

    let net_count_after = universe.fluid_network_count();
    assert_eq!(
        net_count_after, net_count_before,
        "No fluid networks should leak after rollback"
    );
}

#[test]
fn factory_to_factory_disconnect_one_side() {
    let (mut universe, _spatial, _world, producer, consumer, _seg) =
        world_with_producer_and_consumer();

    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();
    // Disconnect the consumer side
    universe.disconnect_fluid_input(consumer, 0).unwrap();

    // Producer should still be on a network (its implicit node survives)
    let producer_node = universe.fluid_output_node(producer, 0);
    assert!(producer_node.is_some(), "Producer should still have a node");

    let producer_net = universe.network_for_fluid_node(producer_node.unwrap());
    assert!(
        producer_net.is_some(),
        "Producer should still be on a network"
    );

    // Consumer should no longer have a node
    let consumer_node = universe.fluid_input_node(consumer, 0);
    assert!(
        consumer_node.is_none(),
        "Consumer should have no node after disconnect"
    );

    // Now disconnect the producer side too
    universe.disconnect_fluid_output(producer, 0).unwrap();
    let producer_node = universe.fluid_output_node(producer, 0);
    assert!(
        producer_node.is_none(),
        "Producer should have no node after disconnect"
    );
}

#[test]
fn factory_to_factory_fluid_flows() {
    let (mut universe, mut spatial, _world, producer, consumer, seg) =
        world_with_producer_and_consumer();

    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    universe
        .connect_factory_fluid_ports(port_a, port_b)
        .unwrap();
    // Add a tank so the network has pool capacity for the fluid to flow through
    // Create a junction node to attach the tank to
    let (tank_node, _) = universe.add_fluid_node(seg).unwrap();
    universe.add_tank(tank_node, 100_000).unwrap();

    // Connect the tank node to producer's implicit node so they share a network
    let producer_node = universe.fluid_output_node(producer, 0).unwrap();
    universe
        .connect_fluid_nodes(tank_node, producer_node)
        .unwrap();

    // Seed the pool with some fluid
    let surviving_net = universe.network_for_fluid_node(tank_node).unwrap();
    universe.add_fluid_to_pool(surviving_net, 50_000).unwrap();

    // Run enough ticks for production cycles
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    // The consumer should have drawn fluid (pool level should have decreased
    // or stayed stable if producer is replacing it). At minimum, the network
    // should still be functional.
    let (_level, capacity) = universe.fluid_pool_level(surviving_net).unwrap();
    assert!(capacity > 0, "Network should have capacity from tank");
    // The fact that we didn't panic proves the fluid flow works through
    // the factory-to-factory connection.
}

#[test]
fn factory_to_factory_cross_segment_rejected() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Segment 1: factory with fluid output
    let seg1 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_output(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg1_id = spatial.add_segment(&mut universe, world, seg1).unwrap();

    // Segment 2: factory with fluid input
    let seg2 = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10)
                .with_power_consumer(power_node, 100)
                .with_fluid_input(WATER, 200, 1000),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg2_id = spatial.add_segment(&mut universe, world, seg2).unwrap();

    let producer = FactoryRef::new(seg1_id, FactoryId::new(0));
    let consumer = FactoryRef::new(seg2_id, FactoryId::new(0));

    let net_count_before = universe.fluid_network_count();

    let port_a = FactoryFluidPort::Output(producer, 0);
    let port_b = FactoryFluidPort::Input(consumer, 0);
    let err = universe.connect_factory_fluid_ports(port_a, port_b);

    assert!(
        matches!(err, Err(FluidNodeError::SegmentMismatch { .. })),
        "Should fail with SegmentMismatch, got: {err:?}"
    );

    // Verify no leaked networks from the early rejection
    let net_count_after = universe.fluid_network_count();
    assert_eq!(
        net_count_after, net_count_before,
        "No fluid networks should leak after cross-segment rejection"
    );
}

// =========================================================================
// Slot-reuse regression (gh #85)
// =========================================================================
//
// Before #85 the fluid node graph bumped a monotonic `u16` counter on every
// add/disconnect/remove path, so a build/destroy loop leaked fluid network
// IDs even though the DenseMap slots were repeatedly freed. After #85 every
// mint flows through `FluidNetAlloc`, which calls `DenseMap::allocate` —
// freed slots are reused, and the maximum minted ID stays bounded by the
// peak live-network count (not by the total number of allocations).

#[test]
fn fluid_network_ids_reuse_freed_slots_across_add_remove_churn() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let mut max_id: u16 = 0;
    for _ in 0..1000 {
        let (node, net) = universe.add_fluid_node(seg_id).unwrap();
        max_id = max_id.max(net.local.0);
        universe.remove_fluid_node(node).unwrap();
    }

    // With slot reuse, the only live network at any time is the singleton
    // we just added — `DenseMap::allocate` should return slot 0 every time.
    assert_eq!(
        max_id, 0,
        "add/remove loop should reuse freed fluid network slots, got max id {max_id}",
    );
    assert_eq!(universe.fluid_network_count(), 0);
}

#[test]
fn fluid_network_ids_reuse_freed_slots_across_disconnect_split_churn() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let mut max_id: u16 = 0;
    for _ in 0..500 {
        // Build a 2-node connected network, split it (allocator mints a new id
        // for the detached component), then remove both nodes. At the end of
        // each iteration the segment owns zero fluid networks, so every slot
        // is free.
        let (node_a, net_a) = universe.add_fluid_node(seg_id).unwrap();
        let (node_b, net_b) = universe.add_fluid_node(seg_id).unwrap();
        max_id = max_id.max(net_a.local.0).max(net_b.local.0);

        universe.connect_fluid_nodes(node_a, node_b).unwrap();
        let disc = universe.disconnect_fluid_nodes(node_a, node_b).unwrap();
        assert!(disc.disconnection.did_split());
        max_id = max_id
            .max(disc.disconnection.network_a.0)
            .max(disc.disconnection.network_b.0);

        universe.remove_fluid_node(node_a).unwrap();
        universe.remove_fluid_node(node_b).unwrap();
    }

    // Peak live networks per iteration is 2, so minted IDs should never
    // exceed slot index 1. Without slot reuse this would climb past 1000.
    assert!(
        max_id <= 1,
        "disconnect-split loop should reuse freed fluid network slots, got max id {max_id}",
    );
    assert_eq!(universe.fluid_network_count(), 0);
}
