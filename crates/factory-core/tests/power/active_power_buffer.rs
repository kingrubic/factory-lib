//! Tests for active power buffers (locally-owned charge, network-driven charging).

use super::super::common::tick_core;
use factory_core::world::Universe;

// =========================================================================
// Charging Tests
// =========================================================================

#[test]
fn buffer_charges_proportional_to_satisfaction() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // capacity=10000, charge_rate=200 → 200/tick at 100% satisfaction
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    tick_core(&mut universe);
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert_eq!(
        charge, 200,
        "should charge 200 per tick at full satisfaction"
    );

    // Run a few more ticks
    for _ in 0..4 {
        tick_core(&mut universe);
    }
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert_eq!(charge, 1000, "5 ticks * 200 = 1000");
}

#[test]
fn buffer_charges_at_partial_satisfaction() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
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

    // Add a passive consumer to halve satisfaction
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    // charge_rate=200, at 50% satisfaction: 200 * 512 / 1024 = 100
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    tick_core(&mut universe);
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert_eq!(
        charge, 100,
        "should charge at half rate with 50% satisfaction"
    );
}

#[test]
fn buffer_caps_at_capacity() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // charge_rate=50 → 50/tick, capacity=100 → fills in 2 ticks
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(100, 50);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Run many ticks to overshoot capacity
    for _ in 0..100 {
        tick_core(&mut universe);
    }
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert_eq!(charge, 100, "charge should cap at capacity");
}

#[test]
fn charge_rate_determines_speed_not_capacity() {
    // Two buffers with same capacity but different charge rates
    // should charge at different speeds.
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let fast = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 500);
    let slow = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 50);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(fast, node)
        .unwrap();
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(slow, node)
        .unwrap();

    for _ in 0..10 {
        tick_core(&mut universe);
    }

    let fast_charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(fast))
        .unwrap();
    let slow_charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(slow))
        .unwrap();
    assert_eq!(fast_charge, 5000, "500/tick * 10 ticks");
    assert_eq!(slow_charge, 500, "50/tick * 10 ticks");
}

#[test]
fn charge_accumulates_across_satisfaction_changes() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // capacity=10000, charge_rate=200 → 200/tick at 100% satisfaction
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Charge 3 ticks at 100% satisfaction (no other consumers)
    for _ in 0..3 {
        tick_core(&mut universe);
    }
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        600
    );

    // Add passive consumer that halves satisfaction.
    // With buffer online: 200W / (200W buffer + 200W passive) = 50%
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    // Tick 4: satisfaction recomputed with passive. Buffer is already online
    // from tick 1, so now: 200/(200+200) = 50%. Charge += 100
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        600 + 100
    );

    // Tick 5: still 50%, charge += 100
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        600 + 200
    );

    // Remove the passive consumer — satisfaction goes back to 100%
    // (takes effect next tick since buffer is still online)
    universe
        .world_mut(world)
        .unwrap()
        .remove_passive_consumer(consumer)
        .unwrap();

    // Tick 6: only buffer demand remains → 200/(200) = 100%. Charge += 200
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        600 + 200 + 200
    );
}

// =========================================================================
// Drain API Tests
// =========================================================================

#[test]
fn drain_success_and_insufficient() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // charge_rate=200 → 200/tick at 100%
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Charge for 5 ticks → 1000
    for _ in 0..5 {
        tick_core(&mut universe);
    }
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert_eq!(charge, 1000);

    // Drain less than available — succeeds
    universe
        .world_mut(world)
        .unwrap()
        .drain_active_power_buffer(buf, 300)
        .unwrap();
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        700
    );

    // Drain more than available — fails, charge unchanged
    assert!(
        universe
            .world_mut(world)
            .unwrap()
            .drain_active_power_buffer(buf, 5000)
            .is_err()
    );
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        700
    );

    // Drain exactly remaining
    universe
        .world_mut(world)
        .unwrap()
        .drain_active_power_buffer(buf, 700)
        .unwrap();
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        0
    );
}

// =========================================================================
// Demand Reporting Tests
// =========================================================================

#[test]
fn charging_reports_demand_on_network() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // Add a passive consumer so we can observe satisfaction changes
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Tick 1: satisfaction computed with only passive demand (200W/200W = 100%),
    // then buffer reports online demand for next tick
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Tick 2: satisfaction now includes buffer demand
    // 200W prod / (200W buffer + 200W passive) = 50%
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2,
        "buffer demand should affect satisfaction on next tick"
    );
}

#[test]
fn goes_offline_when_full_resumes_after_drain() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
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

    // charge_rate=100 → 100/tick, capacity=1000 → fills in 10 ticks
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(1000, 100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Add passive consumer so we can observe satisfaction changes
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    // Tick 1: satisfaction computed with only passive (100%), buffer goes online
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Tick 2: satisfaction sees buffer demand → 100W / (100+100) = 50%
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Run until buffer is full
    for _ in 0..100 {
        tick_core(&mut universe);
    }
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        1000
    );

    // Buffer went offline when full. Satisfaction update takes effect next tick.
    // Run one more tick for the offline report to be reflected in satisfaction.
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE,
        "full buffer should stop demanding power"
    );

    // Drain enough that refilling takes multiple ticks (charge_rate=100/tick)
    universe
        .world_mut(world)
        .unwrap()
        .drain_active_power_buffer(buf, 500)
        .unwrap();

    // Tick: buffer resumes charging, reports online — takes effect next tick
    tick_core(&mut universe);
    // Tick: satisfaction now sees buffer demand again
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2,
        "should resume demand after drain"
    );
}

// =========================================================================
// Attach / Detach Lifecycle
// =========================================================================

#[test]
fn detach_retains_charge_reattach_continues() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    // charge_rate=200 → 200/tick
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Charge for 5 ticks
    for _ in 0..5 {
        tick_core(&mut universe);
    }
    let charge_before_detach = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert!(charge_before_detach > 0);

    // Detach — should return charge and retain it
    let returned_charge = universe
        .world_mut(world)
        .unwrap()
        .detach_active_power_buffer(buf)
        .unwrap();
    assert_eq!(returned_charge, charge_before_detach);

    // Charge should still be accessible
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        charge_before_detach
    );

    // Run a tick — charge should not increase while detached
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf))
            .unwrap(),
        charge_before_detach
    );

    // Reattach and charge more
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();
    tick_core(&mut universe);
    let charge_after_reattach = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert!(
        charge_after_reattach > charge_before_detach,
        "should resume charging after reattach"
    );
}

#[test]
fn remove_while_charging_cleans_up() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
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

    // Add passive consumer so we can observe satisfaction changes
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_consumer(consumer, node)
        .unwrap();

    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 100);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Tick 1: satisfaction sees only passive (100%), buffer goes online
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Tick 2: satisfaction sees buffer demand → 100/(100+100) = 50%
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Remove — should clean up demand (reports offline)
    let final_charge = universe
        .world_mut(world)
        .unwrap()
        .remove_active_power_buffer(buf);
    assert!(final_charge.is_ok());
    assert!(final_charge.unwrap() > 0);

    // Next tick: only passive consumer remains → 100W/100W = 100%
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE,
        "demand should be cleaned up after removal"
    );
}

// =========================================================================
// Network Topology Tests
// =========================================================================

#[test]
fn network_split_transfers_buffer_demand() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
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
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Active buffer on node_b
    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_active_power_buffer(buf, node_b)
        .unwrap();

    // Run a tick so demand is reported and buffer charges
    tick_core(&mut universe);
    let charge_before_split = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert!(charge_before_split > 0);

    // Split the networks
    universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    let network_b = universe.network_for_node(node_b).unwrap();

    // Buffer should now be on network_b
    let info = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_info(buf))
        .unwrap();
    assert_eq!(info.network, Some(network_b.local));

    // Charge should be retained through split
    assert_eq!(info.charge, charge_before_split);

    // node_b has no generator — buffer demand should cause 0% satisfaction
    tick_core(&mut universe);
    assert_eq!(
        universe
            .world(network_b.world)
            .map(|w| w.power_satisfaction(network_b))
            .unwrap_or(0),
        0,
        "buffer demand on network without generation should be 0%"
    );

    // node_a should be at 100% (no consumers)
    let network_a = universe.network_for_node(node_a).unwrap();
    assert_eq!(
        universe
            .world(network_a.world)
            .map(|w| w.power_satisfaction(network_a))
            .unwrap_or(0),
        POWER_SCALE
    );
}

#[test]
fn node_removal_detaches_buffer() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10000, 200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();

    // Charge one tick
    tick_core(&mut universe);
    let charge = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf))
        .unwrap();
    assert!(charge > 0);

    // Remove the node — buffer should be auto-detached with charge retained
    universe
        .world_mut(node.world)
        .unwrap()
        .remove_power_node(node)
        .unwrap();

    let info = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_info(buf))
        .unwrap();
    assert_eq!(info.node, None);
    assert_eq!(info.network, None);
    assert_eq!(
        info.charge, charge,
        "charge should be retained after node removal"
    );
}

// =========================================================================
// Info Query
// =========================================================================

#[test]
fn active_power_buffer_info_query() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let buf = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(5000, 200);
    let info = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_info(buf))
        .unwrap();
    assert_eq!(info.capacity, 5000);
    assert_eq!(info.charge_rate, 200);
    assert_eq!(info.charge, 0);
    assert_eq!(info.node, None);
    assert_eq!(info.network, None);

    universe
        .world_mut(node.world)
        .unwrap()
        .attach_active_power_buffer(buf, node)
        .unwrap();
    let info = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_info(buf))
        .unwrap();
    assert_eq!(info.node, Some(node.local));
    assert!(info.network.is_some());
}

// =========================================================================
// ABA gate: stale-generation drain against a reused slot (#186 follow-up)
// =========================================================================

/// The world-tier analog of the #119 station-generation gate: a
/// `DrainActivePowerBuffer` carrying a STALE generation (its buffer slot was
/// removed and reused by a NEW active power buffer) MUST be skipped at apply
/// — `drain_active_power_buffer_checked` debits nothing rather than draining
/// the new occupant. The control proves the same drain with the CURRENT
/// generation DOES debit, so the assertion isn't vacuous.
#[test]
fn stale_generation_drain_skips_reused_slot() {
    use factory_core::world::{ActivePowerBufferIdRef, PowerTopologyOp, WorldOp, apply_world_ops};
    use factory_types::ActivePowerBufferId;

    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, node)
        .unwrap();

    // Original buffer at slot 0, generation ZERO; charge it to 200.
    let buf0 = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10_000, 200);
    universe
        .world_mut(world)
        .unwrap()
        .attach_active_power_buffer(buf0, node)
        .unwrap();
    tick_core(&mut universe);

    // Remove it, then add a NEW buffer that reuses slot 0 with a bumped
    // generation. The freelist pop returns the just-freed index 0.
    universe
        .world_mut(world)
        .unwrap()
        .remove_active_power_buffer(buf0)
        .unwrap();
    let buf1 = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(10_000, 200);
    assert_eq!(
        buf1,
        ActivePowerBufferId::new(0),
        "the new buffer must reuse slot 0 (same index, bumped generation)",
    );
    universe
        .world_mut(world)
        .unwrap()
        .attach_active_power_buffer(buf1, node)
        .unwrap();
    tick_core(&mut universe);

    let charge_before = universe
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(buf1))
        .unwrap();
    assert!(charge_before > 0, "the reused buffer charged this tick");

    // --- Stale drain: generation ZERO against the now-generation-1 slot. ---
    let stale = WorldOp::PowerTopology(PowerTopologyOp::DrainActivePowerBuffer {
        id: ActivePowerBufferIdRef::External {
            id: ActivePowerBufferId::new(0),
            generation: 0,
        },
        amount: 50,
    });
    let result = apply_world_ops(&mut universe.world_mut(world).unwrap(), &[stale]);
    assert!(
        result.op_failures.is_empty(),
        "a gated drain is a silent skip, not an op_failure",
    );
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf1))
            .unwrap(),
        charge_before,
        "stale-generation drain debited the reused slot nothing (the gate skipped it)",
    );

    // --- Control: the CURRENT generation (1) DOES debit. ---
    let current = WorldOp::PowerTopology(PowerTopologyOp::DrainActivePowerBuffer {
        id: ActivePowerBufferIdRef::External {
            id: ActivePowerBufferId::new(0),
            generation: 1,
        },
        amount: 50,
    });
    let result = apply_world_ops(&mut universe.world_mut(world).unwrap(), &[current]);
    assert!(result.op_failures.is_empty());
    assert_eq!(
        universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(buf1))
            .unwrap(),
        charge_before - 50,
        "control: a correct-generation drain DOES debit by exactly the amount",
    );
}
