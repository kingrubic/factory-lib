//! Integration tests for power node graph API.

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_types::{FactoryId, FactoryRef, PowerRole, PoweredEntityId, SegmentId};

#[test]
fn power_node_add_creates_singleton_network() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let net_a = universe.network_for_node(node_a).unwrap();
    let net_b = universe.network_for_node(node_b).unwrap();

    // Each node should be in its own network
    assert_ne!(net_a, net_b);
}

#[test]
fn power_nodes_connect_merges_networks() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let net_a_before = universe.network_for_node(node_a).unwrap();
    let net_b_before = universe.network_for_node(node_b).unwrap();
    assert_ne!(net_a_before, net_b_before);

    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Should merge into lower ID network
    let expected_network = if net_a_before.local.0 < net_b_before.local.0 {
        net_a_before
    } else {
        net_b_before
    };
    assert_eq!(result.connection.resulting_network, expected_network.local);
    assert!(result.connection.absorbed_network.is_some());

    // Both nodes should now be in same network
    assert_eq!(universe.network_for_node(node_a), Some(expected_network));
    assert_eq!(universe.network_for_node(node_b), Some(expected_network));
}

#[test]
fn power_nodes_disconnect_splits_network() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    assert!(result.disconnection.did_split());
    assert_ne!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );

    // Nodes should now be in different networks
    let net_a_after = universe.network_for_node(node_a).unwrap();
    let net_b_after = universe.network_for_node(node_b).unwrap();
    assert_ne!(net_a_after, net_b_after);
}

#[test]
fn power_nodes_disconnect_without_split() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_c = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Create triangle: A-B, B-C, C-A
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    universe
        .world_mut(node_b.world)
        .unwrap()
        .connect_power_nodes(node_b, node_c)
        .unwrap();
    universe
        .world_mut(node_c.world)
        .unwrap()
        .connect_power_nodes(node_c, node_a)
        .unwrap();

    let network_before = universe.network_for_node(node_a).unwrap();

    // Disconnect A-B (but A and B still connected via C)
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    assert!(!result.disconnection.did_split());
    assert_eq!(
        result.disconnection.network_a,
        result.disconnection.network_b
    );
    assert_eq!(result.disconnection.network_a, network_before.local);
}

#[test]
fn power_node_attach_entity() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0));
    let entity = PoweredEntityId::Factory(factory_ref);

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_to_power_node(entity, node)
        .unwrap();

    let network = universe.network_for_node(node).unwrap();
    assert_eq!(
        universe
            .world(universe.sole_world().unwrap())
            .and_then(|w| w.network_for_entity(entity)),
        Some(network)
    );

    let entities = universe
        .world(node.world)
        .map(|w| w.entities_on_node(node))
        .unwrap_or_default();
    assert_eq!(entities.len(), 1);
    assert_eq!(entities[0], entity);
}

#[test]
fn power_node_detach_entity() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0));
    let entity = PoweredEntityId::Factory(factory_ref);

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_to_power_node(entity, node)
        .unwrap();
    universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .detach_from_power(entity)
        .unwrap();

    assert_eq!(
        universe
            .world(universe.sole_world().unwrap())
            .and_then(|w| w.network_for_entity(entity)),
        None
    );
    assert!(
        universe
            .world(node.world)
            .map(|w| w.entities_on_node(node))
            .unwrap_or_default()
            .is_empty()
    );
}

#[test]
fn power_node_remove_detaches_entities() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0));
    let entity = PoweredEntityId::Factory(factory_ref);

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_to_power_node(entity, node)
        .unwrap();
    universe
        .world_mut(node.world)
        .unwrap()
        .remove_power_node(node)
        .unwrap();

    assert_eq!(
        universe
            .world(universe.sole_world().unwrap())
            .and_then(|w| w.network_for_entity(entity)),
        None
    );
}

#[test]
fn power_node_remove_with_connections_splits() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create chain: A - B - C
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_c = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    universe
        .world_mut(node_b.world)
        .unwrap()
        .connect_power_nodes(node_b, node_c)
        .unwrap();

    let network_before = universe.network_for_node(node_a).unwrap();
    assert_eq!(universe.network_for_node(node_c), Some(network_before));

    // Remove middle node
    universe
        .world_mut(node_b.world)
        .unwrap()
        .remove_power_node(node_b)
        .unwrap();

    // A and C should now be in different networks
    let net_a = universe.network_for_node(node_a).unwrap();
    let net_c = universe.network_for_node(node_c).unwrap();
    assert_ne!(net_a, net_c);
}

#[test]
fn power_nodes_in_network_query() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_c = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Connect A and B, leave C separate
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    let network_ab = universe.network_for_node(node_a).unwrap();
    let network_c = universe.network_for_node(node_c).unwrap();

    let nodes_ab = universe
        .world(network_ab.world)
        .map(|w| w.nodes_in_network(network_ab))
        .unwrap_or_default();
    assert_eq!(nodes_ab.len(), 2);
    assert!(nodes_ab.contains(&node_a));
    assert!(nodes_ab.contains(&node_b));

    let nodes_c = universe
        .world(network_c.world)
        .map(|w| w.nodes_in_network(network_c))
        .unwrap_or_default();
    assert_eq!(nodes_c.len(), 1);
    assert!(nodes_c.contains(&node_c));
}

#[test]
fn power_node_entity_follows_network_merge() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let seg = SegmentId::new(0, 0);
    let factory_ref = FactoryRef::new(seg, FactoryId::new(0));
    let entity = PoweredEntityId::Factory(factory_ref);

    // Attach entity to node A
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_to_power_node(entity, node_a)
        .unwrap();

    // Connect A and B - networks merge
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Entity should now be on the merged network
    let world_id = universe.sole_world().unwrap();
    assert_eq!(
        universe
            .world(world_id)
            .and_then(|w| w.network_for_entity(entity)),
        Some(factory_types::PowerNetworkRef::new(
            world_id,
            result.connection.resulting_network
        ))
    );
}

// === Auto-Sync Tests ===
// These tests verify that factory configs are automatically updated when power topology changes.

#[test]
fn network_merge_syncs_factory_configs() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create two separate power nodes with different networks
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let network_a = universe.network_for_node(node_a).unwrap();
    let network_b = universe.network_for_node(node_b).unwrap();
    assert_ne!(network_a, network_b);

    // Create a segment with factories on different networks
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 10, 1).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(2, 10, 1).with_power_consumer(node_b, 150))
        .build_for_world(&universe, universe.sole_world().unwrap());
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Verify initial state
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        let config2 = seg_lock.factory_arrays().config(FactoryId::new(1)).unwrap();
        assert_eq!(config1.network_id, Some(network_a.local));
        assert_eq!(config2.network_id, Some(network_b.local));
    }

    // Connect the power nodes - networks merge
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    let merged_network = result.connection.resulting_network;

    // Verify both factories now have the merged network
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        let config2 = seg_lock.factory_arrays().config(FactoryId::new(1)).unwrap();
        assert_eq!(config1.network_id, Some(merged_network));
        assert_eq!(config2.network_id, Some(merged_network));
    }
}

#[test]
fn network_split_syncs_factory_configs() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create three power nodes in a chain: A - B - C
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_c = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    universe
        .world_mut(node_b.world)
        .unwrap()
        .connect_power_nodes(node_b, node_c)
        .unwrap();

    let network_before = universe.network_for_node(node_a).unwrap();
    assert_eq!(universe.network_for_node(node_c), Some(network_before));

    // Create factories attached to nodes A and C
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 10, 1).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(2, 10, 1).with_power_consumer(node_c, 150))
        .build_for_world(&universe, universe.sole_world().unwrap());
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    let factory_1 = FactoryId::new(0);
    let factory_2 = FactoryId::new(1);

    // Factories are automatically attached to their power nodes during add_segment
    // (via power_node_id in the factory config).

    // Disconnect A-B, splitting the network
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(result.disconnection.did_split());

    // Verify factories have been synced to their respective networks
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config1 = seg_lock.factory_arrays().config(factory_1).unwrap();
        let config2 = seg_lock.factory_arrays().config(factory_2).unwrap();

        // One should be on network_a, the other on network_b
        let network_1 = config1.network_id.unwrap();
        let network_2 = config2.network_id.unwrap();
        assert_ne!(network_1, network_2);

        // Verify they match the node networks
        assert_eq!(network_1, universe.network_for_node(node_a).unwrap().local);
        assert_eq!(network_2, universe.network_for_node(node_c).unwrap().local);
    }
}

#[test]
fn attach_detach_syncs_factory_config() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();

    // Create a factory with no power node but with energy requirements
    let mut fb = FactoryBuilder::source(1, 1, 1);
    fb.power_role = PowerRole::consumer(100);
    let segment = SegmentBuilder::new().factory(fb).build();
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let factory_id = FactoryId::new(0);
    let factory_ref = FactoryRef::new(segment_id, factory_id);

    // Verify initial unpowered state
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, None);
    }

    // Attach to power node
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_to_power_node(PoweredEntityId::Factory(factory_ref), node)
        .unwrap();

    // Verify factory config was synced
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, Some(network.local));
    }

    // Detach from power
    universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .detach_from_power(PoweredEntityId::Factory(factory_ref))
        .unwrap();

    // Verify factory config was synced back to None
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(factory_id).unwrap();
        assert_eq!(config.network_id, None);
    }
}

// === Generator Tests ===
// Tests for factories that produce power (power_output_per_tick > 0, energy_per_tick = 0)

#[test]
fn generator_auto_attaches_during_segment_insertion() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe.network_for_node(power_node_id).unwrap();

    // Create a segment with a generator that has power_node_id set
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(
            FactoryBuilder::source(1, 1, 5).with_power_producer(power_node_id, 1000), // power_output = 1000
        )
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    universe
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
        .unwrap();

    // Verify generator was attached to network
    let seg = universe.segment(SegmentId::new(0, 0)).unwrap();
    let seg_lock = seg.lock().unwrap();
    let config = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
    assert_eq!(config.network_id, Some(network_id.local));
    assert!(config.power_role.is_producer());
    assert_eq!(config.power_role.power(), 1000);
}

#[test]
fn generator_follows_network_merge() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create two separate power nodes
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let network_a = universe.network_for_node(node_a).unwrap();
    let network_b = universe.network_for_node(node_b).unwrap();
    assert_ne!(network_a, network_b);

    // Create segment with generator on node_a
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(1, 1, 5).with_power_producer(node_a, 1000))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .build();

    universe
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
        .unwrap();

    // Verify initial network
    {
        let seg = universe.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        assert_eq!(config.network_id, Some(network_a.local));
    }

    // Merge networks
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Verify generator's network_id was updated
    {
        let seg = universe.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        assert_eq!(config.network_id, Some(result.connection.resulting_network));
    }
}

#[test]
fn generator_follows_network_split() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());

    // Create chain: A - B - C
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_c = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    universe
        .world_mut(node_b.world)
        .unwrap()
        .connect_power_nodes(node_b, node_c)
        .unwrap();

    let network_before = universe.network_for_node(node_a).unwrap();

    // Create segment with two generators: one on A, one on C
    let segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(1, 1, 5).with_power_producer(node_a, 1000))
        .factory(FactoryBuilder::source(2, 1, 5).with_power_producer(node_c, 2000))
        .storage(100, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build();

    universe
        .insert_segment(
            universe.sole_world().unwrap(),
            SegmentId::new(0, 0),
            segment,
        )
        .unwrap();

    // Verify both factories on same network initially
    {
        let seg = universe.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config0 = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        let config1 = seg_lock.factory_arrays().config(FactoryId::new(1)).unwrap();
        assert_eq!(config0.network_id, Some(network_before.local));
        assert_eq!(config1.network_id, Some(network_before.local));
    }

    // Split by disconnecting A-B
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(result.disconnection.did_split());

    // Verify generators are now on different networks
    {
        let seg = universe.segment(SegmentId::new(0, 0)).unwrap();
        let seg_lock = seg.lock().unwrap();
        let config0 = seg_lock.factory_arrays().config(FactoryId::new(0)).unwrap();
        let config1 = seg_lock.factory_arrays().config(FactoryId::new(1)).unwrap();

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

    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Create segment with factory that has no power requirements and no power output
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 1)) // No power participation
        .build();
    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    let factory_ref = FactoryRef::new(segment_id, FactoryId::new(0));
    let entity = PoweredEntityId::Factory(factory_ref);

    // Should reject attachment since factory doesn't participate in power
    let result = universe
        .world_mut(node.world)
        .unwrap()
        .attach_to_power_node(entity, node);
    assert_eq!(result, Err(PowerNodeError::PowerNotRequired));
}
