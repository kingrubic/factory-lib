//! Tests for power bootstrap scenarios with fuel generators.
//!
//! These tests verify that:
//! 1. Factories can make progress at partial power satisfaction (< 100%)
//! 2. Fuel generators can add capacity to improve satisfaction
//! 3. Power accumulation works correctly over time

use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{FactoryId, ItemType};

// Item type constants
const COAL: ItemType = 50;
const ITEM_A: ItemType = 1;

/// Tests that factories make progress at partial power satisfaction.
///
/// Setup:
/// - Constant generator provides 50 power
/// - Consumer factory needs 100 power per tick
/// - Initial satisfaction = 50% (512/1024)
///
/// Expected behavior:
/// - Factory runs at half speed (accumulates power over time)
/// - Eventually produces items (takes ~2x as long as full power)
#[test]
fn factory_produces_at_partial_satisfaction() {
    let mut world = World::new();

    // Create power node and network with weak constant generator
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 50)
        .expect("network should exist"); // Only 50% of what consumer needs

    // Build segment with a consumer that needs 100 power
    let segment = SegmentBuilder::new()
        // Factory 0: consumer - needs 100 power, 5-tick cycle
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_node(100, power_node_id))
        // Storage 0: output
        .storage(1000)
        // Connect: Consumer → Storage
        .connect_factory_to_storage(0, 0)
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Verify initial satisfaction is 50%
    world.run();
    let initial_satisfaction = world.power_satisfaction(network_id);
    assert_eq!(
        initial_satisfaction,
        POWER_SCALE / 2,
        "Initial satisfaction should be 50% (512), got {}",
        initial_satisfaction
    );

    // Run for enough ticks that even at 50% speed, we should produce items
    // At full power: 5 ticks per cycle
    // At 50% power: ~10 ticks per cycle
    // Run for 25 ticks to ensure at least 1-2 items produced
    for _ in 0..25 {
        world.run();
    }

    // Verify items were produced
    let storage_items = world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert!(
        storage_items > 0,
        "Factory should produce items at 50% satisfaction, got {}",
        storage_items
    );
}

/// Tests that a coal producer at partial power eventually bootstraps full power.
///
/// Setup:
/// - Constant generator provides 50 power (50% of consumer need)
/// - Coal producer needs 100 power, produces coal
/// - Fuel generator consumes coal, produces 200 power
///
/// Expected behavior:
/// 1. Initially: satisfaction = 50% (only constant gen)
/// 2. Coal producer runs slowly at 50% speed
/// 3. Coal eventually reaches fuel generator
/// 4. Fuel generator starts → satisfaction jumps to 100%+
#[test]
fn partial_power_bootstraps_to_full_power() {
    let mut world = World::new();

    // Create power node and network with weak constant generator
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 50)
        .expect("network should exist"); // Only 50% of what coal producer needs

    // Build segment:
    // CoalProducer(needs 100) → FuelGenerator(produces 200)
    let segment = SegmentBuilder::new()
        // Factory 0: coal producer - needs 100 power, produces coal
        .factory(FactoryBuilder::source(COAL, 1, 5).with_power_node(100, power_node_id))
        // Factory 1: fuel generator - consumes coal, produces 200 power
        .factory(
            FactoryBuilder::sink(vec![(COAL, 1)], 5)
                .with_power_node(0, power_node_id)
                .with_power_output(200),
        )
        // Connect: CoalProducer output 0 → FuelGenerator input 0
        .connect_factories(0, 0, 1, 0)
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Track satisfaction progression
    let mut saw_partial_satisfaction = false;
    let mut saw_full_satisfaction = false;

    // Initial satisfaction should be 50%
    world.run();
    let initial_satisfaction = world.power_satisfaction(network_id);
    if initial_satisfaction < POWER_SCALE {
        saw_partial_satisfaction = true;
    }

    // Run simulation - coal producer needs ~10 ticks at 50% to complete first cycle
    // Then coal travels to fuel gen, fuel gen starts cycle
    for _ in 0..50 {
        world.run();

        let satisfaction = world.power_satisfaction(network_id);
        if satisfaction < POWER_SCALE {
            saw_partial_satisfaction = true;
        }
        if satisfaction == POWER_SCALE {
            saw_full_satisfaction = true;
        }
    }

    // Verify we saw the progression
    assert!(
        saw_partial_satisfaction,
        "Should have seen partial satisfaction (< 100%) initially"
    );
    assert!(
        saw_full_satisfaction,
        "Should have reached 100% satisfaction once fuel generator came online"
    );

    // Verify fuel generator is online
    let segment_arc = world.segment(segment_id).unwrap();
    let guard = segment_arc.lock().unwrap();
    let gen_id = FactoryId::new(1, 0);
    assert!(
        guard.factory_arrays().is_online(gen_id),
        "Fuel generator should be online"
    );
}

/// Tests that a fuel generator adds capacity when it comes online.
///
/// Setup:
/// - Constant generator providing 100% power for initial demand
/// - Coal source storage (pre-populated)
/// - Fuel generator that consumes coal
/// - Consumer factory that needs more power than constant generator alone provides
///
/// Expected behavior:
/// 1. Initially: satisfaction = 100% (constant gen covers initial demand, no consumer yet)
/// 2. Fuel flows to generator, generator starts
/// 3. Power capacity increases (constant + fuel generator)
/// 4. Even with additional consumers, satisfaction remains high
#[test]
fn fuel_generator_adds_capacity() {
    let mut world = World::new();

    // Create power node and network with constant generator
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 100)
        .expect("network should exist"); // Constant 100

    // Build segment:
    // Storage(coal) → FuelGenerator(produces 200 power) + Consumer(needs 100)
    let segment = SegmentBuilder::new()
        // Storage 0: coal source (100 items)
        .storage_with_items(COAL, 100)
        // Factory 0: fuel generator - consumes coal, produces 200 power
        .factory(
            FactoryBuilder::sink(vec![(COAL, 1)], 5)
                .with_power_node(0, power_node_id)
                .with_power_output(200),
        )
        // Factory 1: consumer - needs 100 power
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_node(100, power_node_id))
        // Storage 1: output for consumer
        .storage(1000)
        // Connect: Storage0 → FuelGenerator
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Track states
    let mut saw_fuel_generator_online = false;
    let mut saw_100_satisfaction_with_gen_online = false;

    // Run simulation
    for _ in 0..50 {
        world.run();

        let segment_arc = world.segment(segment_id).unwrap();
        let guard = segment_arc.lock().unwrap();
        let gen_id = FactoryId::new(0, 0);
        let is_online = guard.factory_arrays().is_online(gen_id);
        drop(guard);

        let satisfaction = world.power_satisfaction(network_id);

        if is_online {
            saw_fuel_generator_online = true;
            if satisfaction == POWER_SCALE {
                saw_100_satisfaction_with_gen_online = true;
            }
        }
    }

    assert!(
        saw_fuel_generator_online,
        "Fuel generator should have come online"
    );
    assert!(
        saw_100_satisfaction_with_gen_online,
        "Should have 100% satisfaction when fuel generator is online"
    );

    // Verify consumer produced items
    let segment_arc = world.segment(segment_id).unwrap();
    let guard = segment_arc.lock().unwrap();
    let storage_items = guard.storages()[1].total_item_count();
    assert!(
        storage_items > 0,
        "Consumer should have produced items, got {}",
        storage_items
    );
}

/// Tests that satisfaction improves when fuel generator comes online
/// in a power-constrained scenario.
///
/// Setup:
/// - Two consumers need 200 total power
/// - Constant generator provides only 200 (exactly enough)
/// - Adding a fuel generator increases capacity headroom
#[test]
fn fuel_generator_increases_capacity_headroom() {
    let mut world = World::new();

    // Create power node and network with constant generator providing exactly enough
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    world
        .add_constant_generator(network_id, 200)
        .expect("network should exist"); // Covers 2 consumers exactly

    // Build segment with consumers and a fuel generator
    let segment = SegmentBuilder::new()
        // Storage 0: coal source
        .storage_with_items(COAL, 100)
        // Factory 0: fuel generator
        .factory(
            FactoryBuilder::sink(vec![(COAL, 1)], 5)
                .with_power_node(0, power_node_id)
                .with_power_output(150),
        )
        // Factory 1: consumer 1
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_node(100, power_node_id))
        // Factory 2: consumer 2
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_node(100, power_node_id))
        // Storage 1: output
        .storage(1000)
        // Connect: Storage0 → FuelGenerator
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer1 → Storage1
        .connect_factory_to_storage(1, 1)
        .build();

    let segment_id = world.add_segment(segment).unwrap();

    // Initial satisfaction should be 100% (200/200)
    world.run();
    let initial_satisfaction = world.power_satisfaction(network_id);
    assert_eq!(
        initial_satisfaction, POWER_SCALE,
        "Initial satisfaction should be 100%"
    );

    // Run until fuel generator comes online
    let mut saw_generator_online = false;
    for _ in 0..50 {
        world.run();

        let segment_arc = world.segment(segment_id).unwrap();
        let guard = segment_arc.lock().unwrap();
        let gen_id = FactoryId::new(0, 0);
        if guard.factory_arrays().is_online(gen_id) {
            saw_generator_online = true;
            break;
        }
    }

    assert!(
        saw_generator_online,
        "Fuel generator should have come online"
    );

    // Satisfaction should still be 100% (now with extra headroom)
    let final_satisfaction = world.power_satisfaction(network_id);
    assert_eq!(
        final_satisfaction, POWER_SCALE,
        "Satisfaction should remain 100% with extra capacity"
    );
}
