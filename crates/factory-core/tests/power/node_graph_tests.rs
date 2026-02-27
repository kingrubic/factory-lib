//! Integration tests for power node graph API.

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::production::FactoryArrays;
use factory_core::production::factory::{FactoryConfig, Recipe};
use factory_core::utils::{factories_only_segment, powered_source_factory};
use factory_core::world::World;
use factory_types::{
    FactoryId, FactoryRef, PowerRole, PoweredEntityId, SegmentId, SlotLimitConfigId,
};

/// Helper to create an unpowered factory with energy requirements.
fn unpowered_factory_with_energy(arrays: &mut FactoryArrays, watts: u64) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(vec![], vec![])),
            power_role: PowerRole::consumer(watts),
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        1, // cycle_ticks
        SlotLimitConfigId(0),
    )
}

#[test]
fn power_node_add_creates_singleton_network() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    let net_a = world.network_for_node(node_a).unwrap();
    let net_b = world.network_for_node(node_b).unwrap();

    // Each node should be in its own network
    assert_ne!(net_a, net_b);
}

#[test]
fn power_nodes_connect_merges_networks() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    let net_a_before = world.network_for_node(node_a).unwrap();
    let net_b_before = world.network_for_node(node_b).unwrap();
    assert_ne!(net_a_before, net_b_before);

    let result = world.connect_power_nodes(node_a, node_b).unwrap();

    // Should merge into lower ID network
    let expected_network = if net_a_before.0 < net_b_before.0 {
        net_a_before
    } else {
        net_b_before
    };
    assert_eq!(result.connection.resulting_network, expected_network);
    assert!(result.connection.absorbed_network.is_some());

    // Both nodes should now be in same network
    assert_eq!(world.network_for_node(node_a), Some(expected_network));
    assert_eq!(world.network_for_node(node_b), Some(expected_network));
}

#[test]
fn power_nodes_disconnect_splits_network() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    world.connect_power_nodes(node_a, node_b).unwrap();

    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();

    assert!(result.disconnection.did_split());
    assert_ne!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );

    // Nodes should now be in different networks
    let net_a_after = world.network_for_node(node_a).unwrap();
    let net_b_after = world.network_for_node(node_b).unwrap();
    assert_ne!(net_a_after, net_b_after);
}

#[test]
fn power_nodes_disconnect_without_split() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();

    // Create triangle: A-B, B-C, C-A
    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();
    world.connect_power_nodes(node_c, node_a).unwrap();

    let network_before = world.network_for_node(node_a).unwrap();

    // Disconnect A-B (but A and B still connected via C)
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();

    assert!(!result.disconnection.did_split());
    assert_eq!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );
    assert_eq!(result.disconnection.network_a, network_before);
}

#[test]
fn power_node_attach_entity() {
    let mut world = World::new();

    let node = world.add_power_node();
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0, 0));
    let entity = PoweredEntityId::Factory(factory_ref);

    world.attach_to_power_node(entity, node).unwrap();

    let network = world.network_for_node(node).unwrap();
    assert_eq!(world.network_for_entity(entity), Some(network));

    let entities = world.entities_on_node(node);
    assert_eq!(entities.len(), 1);
    assert_eq!(entities[0], entity);
}

#[test]
fn power_node_detach_entity() {
    let mut world = World::new();

    let node = world.add_power_node();
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0, 0));
    let entity = PoweredEntityId::Factory(factory_ref);

    world.attach_to_power_node(entity, node).unwrap();
    world.detach_from_power(entity).unwrap();

    assert_eq!(world.network_for_entity(entity), None);
    assert!(world.entities_on_node(node).is_empty());
}

#[test]
fn power_node_remove_detaches_entities() {
    let mut world = World::new();

    let node = world.add_power_node();
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0, 0));
    let entity = PoweredEntityId::Factory(factory_ref);

    world.attach_to_power_node(entity, node).unwrap();
    world.remove_power_node(node).unwrap();

    assert_eq!(world.network_for_entity(entity), None);
}

#[test]
fn power_node_remove_with_connections_splits() {
    let mut world = World::new();

    // Create chain: A - B - C
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();

    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();

    let network_before = world.network_for_node(node_a).unwrap();
    assert_eq!(world.network_for_node(node_c), Some(network_before));

    // Remove middle node
    world.remove_power_node(node_b).unwrap();

    // A and C should now be in different networks
    let net_a = world.network_for_node(node_a).unwrap();
    let net_c = world.network_for_node(node_c).unwrap();
    assert_ne!(net_a, net_c);
}

#[test]
fn power_nodes_in_network_query() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();

    // Connect A and B, leave C separate
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network_ab = world.network_for_node(node_a).unwrap();
    let network_c = world.network_for_node(node_c).unwrap();

    let nodes_ab = world.nodes_in_network(network_ab);
    assert_eq!(nodes_ab.len(), 2);
    assert!(nodes_ab.contains(&node_a));
    assert!(nodes_ab.contains(&node_b));

    let nodes_c = world.nodes_in_network(network_c);
    assert_eq!(nodes_c.len(), 1);
    assert!(nodes_c.contains(&node_c));
}

#[test]
fn power_node_entity_follows_network_merge() {
    let mut world = World::new();

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0, 0));
    let entity = PoweredEntityId::Factory(factory_ref);

    // Attach entity to node A
    world.attach_to_power_node(entity, node_a).unwrap();

    // Connect A and B - networks merge
    let result = world.connect_power_nodes(node_a, node_b).unwrap();

    // Entity should now be on the merged network
    assert_eq!(
        world.network_for_entity(entity),
        Some(result.connection.resulting_network)
    );
}

// === Auto-Sync Tests ===
// These tests verify that factory configs are automatically updated when power topology changes.

#[test]
fn network_merge_syncs_factory_configs() {
    let mut world = World::new();

    // Create two separate power nodes with different networks
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    let network_a = world.network_for_node(node_a).unwrap();
    let network_b = world.network_for_node(node_b).unwrap();
    assert_ne!(network_a, network_b);

    // Create a segment with factories on different networks
    let mut factory_arrays = FactoryArrays::new();

    // Factory 1 on network A
    powered_source_factory(&mut factory_arrays, 1, 10, 1, 100, network_a);

    // Factory 2 on network B
    powered_source_factory(&mut factory_arrays, 2, 10, 1, 150, network_b);

    let segment = factories_only_segment(factory_arrays);
    let segment_id = world.add_segment(segment).unwrap();

    // Verify initial state
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        let config2 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(1, 0))
            .unwrap();
        assert_eq!(config1.network_id, Some(network_a));
        assert_eq!(config2.network_id, Some(network_b));
    }

    // Connect the power nodes - networks merge
    let result = world.connect_power_nodes(node_a, node_b).unwrap();
    let merged_network = result.connection.resulting_network;

    // Verify both factories now have the merged network
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        let config2 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(1, 0))
            .unwrap();
        assert_eq!(config1.network_id, Some(merged_network));
        assert_eq!(config2.network_id, Some(merged_network));
    }
}

#[test]
fn network_split_syncs_factory_configs() {
    let mut world = World::new();

    // Create three power nodes in a chain: A - B - C
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();

    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();

    let network_before = world.network_for_node(node_a).unwrap();
    assert_eq!(world.network_for_node(node_c), Some(network_before));

    // Create factories attached to nodes A and C
    let mut factory_arrays = FactoryArrays::new();

    // Factory 1 on network_before with 100 energy/tick
    powered_source_factory(&mut factory_arrays, 1, 10, 1, 100, network_before);

    // Factory 2 on network_before with 150 energy/tick
    powered_source_factory(&mut factory_arrays, 2, 10, 1, 150, network_before);

    let segment = factories_only_segment(factory_arrays);
    let segment_id = world.add_segment(segment).unwrap();

    let factory_1 = FactoryId::new(0, 0);
    let factory_2 = FactoryId::new(1, 0);
    let factory_ref_1 = FactoryRef::new(segment_id, factory_1);
    let factory_ref_2 = FactoryRef::new(segment_id, factory_2);

    // Attach factories to nodes
    world
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref_1), node_a)
        .unwrap();
    world
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref_2), node_c)
        .unwrap();

    // Disconnect A-B, splitting the network
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Verify factories have been synced to their respective networks
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock.factory_arrays().config(factory_1).unwrap();
        let config2 = seg_lock.factory_arrays().config(factory_2).unwrap();

        // One should be on network_a, the other on network_b
        let network_1 = config1.network_id.unwrap();
        let network_2 = config2.network_id.unwrap();
        assert_ne!(network_1, network_2);

        // Verify they match the node networks
        assert_eq!(network_1, world.network_for_node(node_a).unwrap());
        assert_eq!(network_2, world.network_for_node(node_c).unwrap());
    }
}

#[test]
fn attach_detach_syncs_factory_config() {
    let mut world = World::new();

    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();

    // Create a factory with no power but with energy requirements
    let mut factory_arrays = FactoryArrays::new();
    unpowered_factory_with_energy(&mut factory_arrays, 100);

    let segment = factories_only_segment(factory_arrays);
    let segment_id = world.add_segment(segment).unwrap();
    let factory_id = FactoryId::new(0, 0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Verify initial unpowered state
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, None);
    }

    // Attach to power node
    world
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref), node)
        .unwrap();

    // Verify factory config was synced
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, Some(network));
    }

    // Detach from power
    world
        .detach_from_power(PoweredEntityId::Factory(factory_ref))
        .unwrap();

    // Verify factory config was synced back to None
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, None);
    }
}

// === Generator Tests ===
// Tests for factories that produce power (power_output_per_tick > 0, energy_per_tick = 0)

#[test]
fn generator_auto_attaches_during_segment_insertion() {
    use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut world = World::new();
    let power_node_id = world.add_power_node();
    let network_id = world.network_for_node(power_node_id).unwrap();

    // Create a segment with a generator that has power_node_id set
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(1, 1, 5).with_power_producer(power_node_id, 1000), // power_output = 1000
        )
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    world.insert_segment(SegmentId::new(0, 0), segment).unwrap();

    // Verify generator was attached to network
    let seg = world.segment(SegmentId::new(0, 0)).unwrap();
    let seg_lock = seg.lock().unwrap();
    let config = seg_lock
        .factory_arrays()
        .config(FactoryId::new(0, 0))
        .unwrap();
    assert_eq!(config.network_id, Some(network_id));
    assert!(config.power_role.is_producer());
    assert_eq!(config.power_role.watts(), 1000);
}

#[test]
fn generator_follows_network_merge() {
    use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut world = World::new();

    // Create two separate power nodes
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    let network_a = world.network_for_node(node_a).unwrap();
    let network_b = world.network_for_node(node_b).unwrap();
    assert_ne!(network_a, network_b);

    // Create segment with generator on node_a
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(1, 1, 5).with_power_producer(node_a, 1000))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    world.insert_segment(SegmentId::new(0, 0), segment).unwrap();

    // Verify initial network
    {
        let seg = world.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        assert_eq!(config.network_id, Some(network_a));
    }

    // Merge networks
    let result = world.connect_power_nodes(node_a, node_b).unwrap();

    // Verify generator's network_id was updated
    {
        let seg = world.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        assert_eq!(config.network_id, Some(result.connection.resulting_network));
    }
}

#[test]
fn generator_follows_network_split() {
    use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut world = World::new();

    // Create chain: A - B - C
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();

    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();

    let network_before = world.network_for_node(node_a).unwrap();

    // Create segment with two generators: one on A, one on C
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(1, 1, 5).with_power_producer(node_a, 1000))
        .factory(FactoryBuilder::source(2, 1, 5).with_power_producer(node_c, 2000))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build();

    world.insert_segment(SegmentId::new(0, 0), segment).unwrap();

    // Verify both factories on same network initially
    {
        let seg = world.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config0 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        let config1 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(1, 0))
            .unwrap();
        assert_eq!(config0.network_id, Some(network_before));
        assert_eq!(config1.network_id, Some(network_before));
    }

    // Split by disconnecting A-B
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Verify generators are now on different networks
    {
        let seg = world.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config0 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(0, 0))
            .unwrap();
        let config1 = seg_lock
            .factory_arrays()
            .config(FactoryId::new(1, 0))
            .unwrap();

        // They should be on different networks now
        assert_ne!(config0.network_id, config1.network_id);

        // One should be on network_a, one on network_b
        let expected_networks: std::collections::HashSet<_> = [
            Some(result.disconnection.network_a),
            Some(result.disconnection.network_b),
        ]
        .into_iter()
        .collect();
        let actual_networks: std::collections::HashSet<_> =
            [config0.network_id, config1.network_id]
                .into_iter()
                .collect();
        assert_eq!(expected_networks, actual_networks);
    }
}

#[test]
fn reject_power_independent_factory_attachment() {
    use factory_core::power::PowerNodeError;

    let mut world = World::new();
    let node = world.add_power_node();

    // Create segment with factory that has no power requirements and no power output
    let mut factory_arrays = FactoryArrays::new();
    factory_arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(vec![], vec![])),
            power_role: PowerRole::None, // No participation in power
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        1,
        SlotLimitConfigId(0),
    );

    let segment = factories_only_segment(factory_arrays);
    let segment_id = world.add_segment(segment).unwrap();

    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0, 0));
    let entity = PoweredEntityId::Factory(factory_ref);

    // Should reject attachment since factory doesn't participate in power
    let result = world.attach_to_power_node(entity, node);
    assert_eq!(result, Err(PowerNodeError::PowerNotRequired));
}
