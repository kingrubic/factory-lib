//! Tests for active power buffers (locally-owned charge, network-driven charging).

use factory_core::world::World;

// =========================================================================
// Charging Tests
// =========================================================================

#[test]
fn buffer_charges_proportional_to_satisfaction() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    // capacity=10240, charge_rate=100
    // At 100% satisfaction: energy_per_tick = 10240 * 1024 / (10 * 1024) = 1024
    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    world.run();
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert_eq!(
        charge, 1024,
        "should charge 1024 per tick at full satisfaction"
    );

    // Run a few more ticks
    for _ in 0..4 {
        world.run();
    }
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert_eq!(charge, 5120, "5 ticks * 1024 = 5120");
}

#[test]
fn buffer_charges_at_partial_satisfaction() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 100).unwrap();

    // Add a passive consumer to halve satisfaction
    let consumer = world.add_passive_consumer(200);
    world.attach_passive_consumer(consumer, node).unwrap();

    // capacity=10240, at 50% satisfaction: 10240 * 512 / 10240 = 512
    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    world.run();
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert_eq!(
        charge, 512,
        "should charge at half rate with 50% satisfaction"
    );
}

#[test]
fn buffer_caps_at_capacity() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    // Small capacity, will fill quickly
    // energy_per_tick = 100 * 1024 / 10240 = 10 per tick
    let buf = world.add_active_power_buffer(100, 50);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Run many ticks to overshoot capacity
    for _ in 0..100 {
        world.run();
    }
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert_eq!(charge, 100, "charge should cap at capacity");
}

#[test]
fn fractional_accumulator_no_energy_loss() {
    // capacity=7 at 100%: per-tick = 7*1024/10240 = 0.7 (fractional).
    // The accumulator must carry the remainder so that after 10 ticks
    // the buffer is exactly full (7 energy).
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    let buf = world.add_active_power_buffer(7, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    for _ in 0..10 {
        world.run();
    }
    assert_eq!(
        world.active_power_buffer_charge(buf).unwrap(),
        7,
        "accumulator should carry fractional energy without loss"
    );

    // Verify intermediate values are consistent: drain and refill
    world.drain_active_power_buffer(buf, 7).unwrap();
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 0);

    // Tick-by-tick accumulation for capacity=7 at 100% satisfaction:
    // energy_scaled = 7 * 1024 = 7168 per tick, DIVISOR = 10240
    // tick 1: accum=7168,  add=0, rem=7168
    // tick 2: accum=14336, add=1, rem=4096
    // tick 3: accum=11264, add=1, rem=1024
    // tick 4: accum=8192,  add=0, rem=8192
    // tick 5: accum=15360, add=1, rem=5120
    let expected_after = [0, 1, 2, 2, 3];
    for (i, &expected) in expected_after.iter().enumerate() {
        world.run();
        assert_eq!(
            world.active_power_buffer_charge(buf).unwrap(),
            expected,
            "charge mismatch at tick {}",
            i + 1,
        );
    }
}

#[test]
fn charge_accumulates_across_satisfaction_changes() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 100).unwrap();

    // capacity=10240, at 100% satisfaction: 1024/tick
    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Charge 3 ticks at 100% satisfaction (no other consumers)
    for _ in 0..3 {
        world.run();
    }
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 3072);

    // Add passive consumer that halves satisfaction (takes effect 1 tick later
    // because buffer demand was reported on tick 1).
    // With buffer online: 100W / (100W buffer + 100W passive) = 50%
    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node).unwrap();

    // Tick 4: satisfaction recomputed with passive. Buffer is already online
    // from tick 1, so now: 100/(100+100) = 50%. Charge += 512
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 3072 + 512);

    // Tick 5: still 50%, charge += 512
    world.run();
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 3072 + 1024);

    // Remove the passive consumer — satisfaction goes back to 100%
    // (takes effect next tick since buffer is still online)
    world.remove_passive_consumer(consumer).unwrap();

    // Tick 6: only buffer demand remains → 100/(100) = 100%. Charge += 1024
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);
    assert_eq!(
        world.active_power_buffer_charge(buf).unwrap(),
        3072 + 1024 + 1024
    );
}

// =========================================================================
// Drain API Tests
// =========================================================================

#[test]
fn drain_success_and_insufficient() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Charge for a few ticks
    for _ in 0..5 {
        world.run();
    }
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert_eq!(charge, 5120);

    // Drain less than available — succeeds
    world.drain_active_power_buffer(buf, 1000).unwrap();
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 4120);

    // Drain more than available — fails, charge unchanged
    assert!(world.drain_active_power_buffer(buf, 5000).is_err());
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 4120);

    // Drain exactly remaining
    world.drain_active_power_buffer(buf, 4120).unwrap();
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 0);
}

// =========================================================================
// Demand Reporting Tests
// =========================================================================

#[test]
fn charging_reports_demand_on_network() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Add a passive consumer so we can observe satisfaction changes
    let consumer = world.add_passive_consumer(200);
    world.attach_passive_consumer(consumer, node).unwrap();

    let buf = world.add_active_power_buffer(10240, 200);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Tick 1: satisfaction computed with only passive demand (200W/200W = 100%),
    // then buffer reports online demand for next tick
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Tick 2: satisfaction now includes buffer demand
    // 200W prod / (200W buffer + 200W passive) = 50%
    world.run();
    assert_eq!(
        world.power_satisfaction(network),
        POWER_SCALE / 2,
        "buffer demand should affect satisfaction on next tick"
    );
}

#[test]
fn goes_offline_when_full_resumes_after_drain() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 50).unwrap();

    // Small capacity that fills quickly
    // energy_per_tick = 100 * 1024 / 10240 = 10
    let buf = world.add_active_power_buffer(100, 50);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Add passive consumer so we can observe satisfaction changes
    let consumer = world.add_passive_consumer(50);
    world.attach_passive_consumer(consumer, node).unwrap();

    // Tick 1: satisfaction computed with only passive (100%), buffer goes online
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Tick 2: satisfaction sees buffer demand → 50W / (50+50) = 50%
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Run until buffer is full
    for _ in 0..100 {
        world.run();
    }
    assert_eq!(world.active_power_buffer_charge(buf).unwrap(), 100);

    // Buffer went offline when full. Satisfaction update takes effect next tick.
    // Run one more tick for the offline report to be reflected in satisfaction.
    world.run();
    assert_eq!(
        world.power_satisfaction(network),
        POWER_SCALE,
        "full buffer should stop demanding power"
    );

    // Drain some charge
    world.drain_active_power_buffer(buf, 50).unwrap();

    // Tick: buffer resumes charging, reports online — takes effect next tick
    world.run();
    // Tick: satisfaction now sees buffer demand again
    world.run();
    assert_eq!(
        world.power_satisfaction(network),
        POWER_SCALE / 2,
        "should resume demand after drain"
    );
}

// =========================================================================
// Attach / Detach Lifecycle
// =========================================================================

#[test]
fn detach_retains_charge_reattach_continues() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Charge for 5 ticks
    for _ in 0..5 {
        world.run();
    }
    let charge_before_detach = world.active_power_buffer_charge(buf).unwrap();
    assert!(charge_before_detach > 0);

    // Detach — should return charge and retain it
    let returned_charge = world.detach_active_power_buffer(buf).unwrap();
    assert_eq!(returned_charge, charge_before_detach);

    // Charge should still be accessible
    assert_eq!(
        world.active_power_buffer_charge(buf).unwrap(),
        charge_before_detach
    );

    // Run a tick — charge should not increase while detached
    world.run();
    assert_eq!(
        world.active_power_buffer_charge(buf).unwrap(),
        charge_before_detach
    );

    // Reattach and charge more
    world.attach_active_power_buffer(buf, node).unwrap();
    world.run();
    let charge_after_reattach = world.active_power_buffer_charge(buf).unwrap();
    assert!(
        charge_after_reattach > charge_before_detach,
        "should resume charging after reattach"
    );
}

#[test]
fn remove_while_charging_cleans_up() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 100).unwrap();

    // Add passive consumer so we can observe satisfaction changes
    let consumer = world.add_passive_consumer(100);
    world.attach_passive_consumer(consumer, node).unwrap();

    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Tick 1: satisfaction sees only passive (100%), buffer goes online
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Tick 2: satisfaction sees buffer demand → 100/(100+100) = 50%
    world.run();
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Remove — should clean up demand (reports offline)
    let final_charge = world.remove_active_power_buffer(buf);
    assert!(final_charge.is_ok());
    assert!(final_charge.unwrap() > 0);

    // Next tick: only passive consumer remains → 100W/100W = 100%
    world.run();
    assert_eq!(
        world.power_satisfaction(network),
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

    let mut world = World::new_sequential();
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();

    // Connect nodes into one network
    world.connect_power_nodes(node_a, node_b).unwrap();
    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    // Active buffer on node_b
    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node_b).unwrap();

    // Run a tick so demand is reported and buffer charges
    world.run();
    let charge_before_split = world.active_power_buffer_charge(buf).unwrap();
    assert!(charge_before_split > 0);

    // Split the networks
    world.disconnect_power_nodes(node_a, node_b).unwrap();

    let network_b = world.network_for_node(node_b).unwrap();

    // Buffer should now be on network_b
    let info = world.active_power_buffer_info(buf).unwrap();
    assert_eq!(info.network, Some(network_b));

    // Charge should be retained through split
    assert_eq!(info.charge, charge_before_split);

    // node_b has no generator — buffer demand should cause 0% satisfaction
    world.run();
    assert_eq!(
        world.power_satisfaction(network_b),
        0,
        "buffer demand on network without generation should be 0%"
    );

    // node_a should be at 100% (no consumers)
    let network_a = world.network_for_node(node_a).unwrap();
    assert_eq!(world.power_satisfaction(network_a), POWER_SCALE);
}

#[test]
fn node_removal_detaches_buffer() {
    let mut world = World::new_sequential();
    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 1000).unwrap();

    let buf = world.add_active_power_buffer(10240, 100);
    world.attach_active_power_buffer(buf, node).unwrap();

    // Charge one tick
    world.run();
    let charge = world.active_power_buffer_charge(buf).unwrap();
    assert!(charge > 0);

    // Remove the node — buffer should be auto-detached with charge retained
    world.remove_power_node(node).unwrap();

    let info = world.active_power_buffer_info(buf).unwrap();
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
    let mut world = World::new_sequential();
    let node = world.add_power_node();

    let buf = world.add_active_power_buffer(5000, 200);
    let info = world.active_power_buffer_info(buf).unwrap();
    assert_eq!(info.capacity, 5000);
    assert_eq!(info.charge_rate, 200);
    assert_eq!(info.charge, 0);
    assert_eq!(info.node, None);
    assert_eq!(info.network, None);

    world.attach_active_power_buffer(buf, node).unwrap();
    let info = world.active_power_buffer_info(buf).unwrap();
    assert_eq!(info.node, Some(node));
    assert!(info.network.is_some());
}
