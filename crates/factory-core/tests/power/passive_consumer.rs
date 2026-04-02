//! Tests for passive power consumers (always-on power drains).

use factory_core::power::POWER_SCALE;
use factory_core::world::World;

// =========================================================================
// Basic Satisfaction Tests
// =========================================================================

#[test]
fn passive_consumer_drains_satisfaction() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node).unwrap();

    world.run();
    // 100 prod / 100 cons = 100%
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Add another 100W consumer
    let consumer2 = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer2, node).unwrap();
    world.run();
    // 100 prod / 200 cons = 50%
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);
}

// =========================================================================
// Attach / Detach Lifecycle
// =========================================================================

#[test]
fn passive_consumer_attach_detach() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(200);
    world.attach_passive_consumer(consumer, node).unwrap();
    world.run();
    // 100 / 200 = 50%
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Detach
    world.detach_passive_consumer(consumer).unwrap();
    world.run();
    // No consumers → 100%
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);
}

#[test]
fn passive_consumer_remove_while_attached() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(200);
    world.attach_passive_consumer(consumer, node).unwrap();
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Remove (should detach automatically)
    let power = world.remove_passive_consumer(consumer);
    assert_eq!(power, Ok(200));
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);
}

// =========================================================================
// Update Power
// =========================================================================

#[test]
fn update_power_while_attached() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node).unwrap();
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Double the drain
    world.set_passive_consumer_power(consumer, 200).unwrap();
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Reduce back
    world.set_passive_consumer_power(consumer, 50).unwrap();
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);
}

#[test]
fn update_power_while_detached() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(50);
    // Update power before attaching
    world.set_passive_consumer_power(consumer, 200).unwrap();

    world.attach_passive_consumer(consumer, node).unwrap();
    world.run();
    // Should use the updated power
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);
}

// =========================================================================
// Info Query
// =========================================================================

#[test]
fn passive_consumer_info() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();

    let consumer = world.add_passive_consumer(42);
    let info = world.passive_consumer_info(consumer).unwrap();
    assert_eq!(info.power, 42);
    assert_eq!(info.node, None);
    assert_eq!(info.network, None);

    world.attach_passive_consumer(consumer, node).unwrap();
    let info = world.passive_consumer_info(consumer).unwrap();
    assert_eq!(info.power, 42);
    assert_eq!(info.node, Some(node));
    assert!(info.network.is_some());
}

// =========================================================================
// Pool Interaction
// =========================================================================

#[test]
fn passive_consumption_drains_battery_pool() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(50);
    world.attach_passive_generator(_gen, node).unwrap();

    // Add energy buffer (battery) with some charge
    let buf = world.add_energy_buffer(10000);
    world.attach_energy_buffer(buf, node).unwrap();

    // Passive consumer exceeds production
    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node).unwrap();

    // Pool starts at 0, deficit = 50/tick, pool empty → brownout
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);
}

// =========================================================================
// Network Stats
// =========================================================================

#[test]
fn network_stats_includes_passive_consumption() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(42);
    world.attach_passive_consumer(consumer, node).unwrap();

    let stats = world.network_stats(network).unwrap();
    assert_eq!(stats.passive_consumption, 42);
    assert_eq!(stats.consumption, 42); // Total includes passive
}

// =========================================================================
// Network Topology Tests
// =========================================================================

#[test]
fn passive_consumer_on_network_split() {
    let mut world = World::new_sequential();
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    // Connect nodes into one network
    world.connect_power_nodes(node_a, node_b).unwrap();
    let network = world.network_for_node(node_a).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node_a).unwrap();

    // Passive consumer on node_b
    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node_b).unwrap();

    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Split: disconnect nodes
    world.disconnect_power_nodes(node_a, node_b).unwrap();

    // Consumer should now be on node_b's network (which has no generator)
    let network_b = world.network_for_node(node_b).unwrap();
    let network_a = world.network_for_node(node_a).unwrap();

    world.run();
    // node_a has 100W generation, no consumers → 100%
    assert_eq!(world.power_satisfaction(network_a), POWER_SCALE);
    // node_b has 100W passive consumption, no generation → 0%
    assert_eq!(world.power_satisfaction(network_b), 0);
}

#[test]
fn passive_consumer_on_node_removal() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, node).unwrap();

    let consumer = world.add_passive_consumer(50);
    world.attach_passive_consumer(consumer, node).unwrap();

    // Remove the node — consumer should be auto-detached
    world.remove_power_node(node).unwrap();

    // Consumer still exists but is detached
    let info = world.passive_consumer_info(consumer).unwrap();
    assert_eq!(info.node, None);
    assert_eq!(info.power, 50);
}
