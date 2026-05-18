//! Tests for passive power consumers (always-on power drains).

use factory_core::power::POWER_SCALE;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;

// =========================================================================
// Basic Satisfaction Tests
// =========================================================================

#[test]
fn passive_consumer_drains_satisfaction() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    spatial.tick(&mut universe);
    // 100 prod / 100 cons = 100%
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Add another 100W consumer
    let consumer2 = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer2, node)
        .unwrap();
    spatial.tick(&mut universe);
    // 100 prod / 200 cons = 50%
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );
}

// =========================================================================
// Attach / Detach Lifecycle
// =========================================================================

#[test]
fn passive_consumer_attach_detach() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();
    spatial.tick(&mut universe);
    // 100 / 200 = 50%
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Detach
    universe
        .world_mut(world)
        .unwrap()
        .detach_passive_consumer(consumer)
        .unwrap();
    spatial.tick(&mut universe);
    // No consumers → 100%
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );
}

#[test]
fn passive_consumer_remove_while_attached() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Remove (should detach automatically)
    let power = universe
        .world_mut(world)
        .unwrap()
        .remove_passive_consumer(consumer);
    assert_eq!(power, Ok(200));
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );
}

// =========================================================================
// Update Power
// =========================================================================

#[test]
fn update_power_while_attached() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Double the drain
    universe
        .world_mut(world)
        .unwrap()
        .set_passive_consumer_power(consumer, 200)
        .unwrap();
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Reduce back
    universe
        .world_mut(world)
        .unwrap()
        .set_passive_consumer_power(consumer, 50)
        .unwrap();
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );
}

#[test]
fn update_power_while_detached() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(50);
    // Update power before attaching
    universe
        .world_mut(world)
        .unwrap()
        .set_passive_consumer_power(consumer, 200)
        .unwrap();

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();
    spatial.tick(&mut universe);
    // Should use the updated power
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );
}

// =========================================================================
// Info Query
// =========================================================================

#[test]
fn passive_consumer_info() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(42);
    let info = universe
        .world(world)
        .and_then(|w| w.passive_consumer_info(consumer))
        .unwrap();
    assert_eq!(info.power, 42);
    assert_eq!(info.node, None);
    assert_eq!(info.network, None);

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();
    let info = universe
        .world(world)
        .and_then(|w| w.passive_consumer_info(consumer))
        .unwrap();
    assert_eq!(info.power, 42);
    assert_eq!(info.node, Some(node.local));
    assert!(info.network.is_some());
}

// =========================================================================
// Pool Interaction
// =========================================================================

#[test]
fn passive_consumption_drains_battery_pool() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe.world_mut(world).unwrap().add_passive_generator(50);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // Add energy buffer (battery) with some charge
    let buf = universe.world_mut(world).unwrap().add_energy_buffer(10000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_energy_buffer(buf, node)
        .unwrap();

    // Passive consumer exceeds production
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    // Pool starts at 0, deficit = 50/tick, pool empty → brownout
    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );
}

// =========================================================================
// Network Stats
// =========================================================================

#[test]
fn network_stats_includes_passive_consumption() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(42);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    let stats = universe.network_stats(network).unwrap();
    assert_eq!(stats.passive_consumption, 42);
    assert_eq!(stats.consumption, 42); // Total includes passive
}

// =========================================================================
// Network Topology Tests
// =========================================================================

#[test]
fn passive_consumer_on_network_split() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node_a = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Connect nodes into one network
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();
    let network = universe.network_for_node(node_a).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Passive consumer on node_b
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_consumer(consumer, node_b)
        .unwrap();

    spatial.tick(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Split: disconnect nodes
    universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    // Consumer should now be on node_b's network (which has no generator)
    let network_b = universe.network_for_node(node_b).unwrap();
    let network_a = universe.network_for_node(node_a).unwrap();

    spatial.tick(&mut universe);
    // node_a has 100W generation, no consumers → 100%
    assert_eq!(
        universe
            .world(network_a.world)
            .map(|w| w.power_satisfaction(network_a))
            .unwrap_or(0),
        POWER_SCALE
    );
    // node_b has 100W passive consumption, no generation → 0%
    assert_eq!(
        universe
            .world(network_b.world)
            .map(|w| w.power_satisfaction(network_b))
            .unwrap_or(0),
        0
    );
}

#[test]
fn passive_consumer_on_node_removal() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(50);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    // Remove the node — consumer should be auto-detached
    universe
        .world_mut(node.world)
        .unwrap()
        .remove_power_node(node)
        .unwrap();

    // Consumer still exists but is detached
    let info = universe
        .world(world)
        .and_then(|w| w.passive_consumer_info(consumer))
        .unwrap();
    assert_eq!(info.node, None);
    assert_eq!(info.power, 50);
}
