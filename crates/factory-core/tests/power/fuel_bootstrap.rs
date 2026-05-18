//! Tests for fuel generator power bootstrap.
//!
//! These tests verify that fuel generators can bootstrap a power network
//! from zero satisfaction when fuel arrives.

use super::super::common::BeltOrderChecker;
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_types::ItemType;

// Item type constants
const FUEL: ItemType = 100;
const ITEM_A: ItemType = 1;

// Power constants
const GENERATOR_POWER_OUTPUT: u64 = 500;
const CONSUMER_ENERGY_PER_TICK: u64 = 100;

// Timing
const GENERATOR_CYCLE_TICKS: u16 = 5;
const CONSUMER_CYCLE_TICKS: u16 = 5;

/// Tests that a fuel generator enables powered factories to run.
///
/// Setup:
/// - Storage 0: pre-populated with FUEL
/// - Factory 0: fuel generator (consumes FUEL, produces power, no item outputs)
/// - Factory 1: consumer (produces ITEM_A, needs power)
/// - Storage 1: collects output from consumer
///
/// Expected behavior:
/// 1. Initially satisfaction = 0 (no power production)
/// 2. Fuel travels through belt to generator
/// 3. Generator starts cycle → reports capacity online → satisfaction jumps to 100%
/// 4. Consumer factory starts producing
#[test]
fn fuel_generator_enables_powered_factories() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node and network with NO passive generators
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build segment:
    // Storage0(fuel) → PowerProducer → Network ← Consumer → Storage1
    let segment = SegmentBuilder::new()
        // Storage 0: fuel source (100 fuel items - enough for the full test)
        .storage_with_items(cfg, FUEL, 100)
        // Factory 0: fuel generator - consumes fuel, produces power
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: consumer - produces items, needs power
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE_TICKS)
                .with_power_consumer(power_node_id, CONSUMER_ENERGY_PER_TICK),
        )
        // Storage 1: output collection
        .storage(1000, cfg)
        // Connect: Storage0 → PowerProducer (input 0)
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Track intermediate states
    let mut saw_zero_satisfaction = false;
    let mut saw_full_satisfaction = false;

    // Initial state: no power yet
    let initial_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    if initial_satisfaction == 0 {
        saw_zero_satisfaction = true;
    }

    // Run simulation and track satisfaction progression
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for tick in 0..100 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);
        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);

        if tick < 5 && satisfaction == 0 {
            saw_zero_satisfaction = true;
        }
        if satisfaction == POWER_SCALE {
            saw_full_satisfaction = true;
        }
    }

    // Verify intermediate states
    assert!(
        saw_zero_satisfaction,
        "Should have started with zero satisfaction (no power production)"
    );
    assert!(
        saw_full_satisfaction,
        "Should have reached 100% satisfaction once fuel generator started"
    );

    // Verify final state
    let final_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        final_satisfaction, POWER_SCALE,
        "Final satisfaction should be 100%"
    );

    // Verify consumer produced items
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[1]
        .total_item_count();
    // Consumer cycle=5, ~19 completions after generator bootstraps power (~tick 7).
    assert!(
        storage_items >= 15,
        "Consumer should have produced items once power was available, got {}",
        storage_items
    );
}

/// Tests that without fuel, there is no power and no production.
#[test]
fn no_power_without_fuel() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node and network with NO passive generators
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build segment same as above but with EMPTY fuel storage
    let segment = SegmentBuilder::new()
        // Storage 0: EMPTY fuel source
        .storage(1000, cfg)
        // Factory 0: fuel generator - consumes fuel, produces power
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: consumer - produces items, needs power
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE_TICKS)
                .with_power_consumer(power_node_id, CONSUMER_ENERGY_PER_TICK),
        )
        // Storage 1: output collection
        .storage(1000, cfg)
        // Connect: Storage0 → PowerProducer (input 0)
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run simulation
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        // Satisfaction should always be 0 (no fuel = no power)
        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);
        assert_eq!(satisfaction, 0, "Satisfaction should remain 0 without fuel");
    }

    // Verify no items were produced
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[1]
        .total_item_count();
    assert_eq!(
        storage_items, 0,
        "No items should be produced without power"
    );
}

/// Tests that a consumer attached to a power node with no generators remains idle.
///
/// This tests the simplest "no power" case: a network with zero generation capacity.
/// Unlike `no_power_without_fuel` which has a fuel generator that lacks fuel,
/// this test has NO generators at all (neither constant nor fuel-based).
#[test]
fn consumer_on_empty_network_remains_idle() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node - network has zero generation capacity
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build segment with only a consumer (no generators)
    let segment = SegmentBuilder::new()
        // Factory 0: consumer - produces items, needs power
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE_TICKS)
                .with_power_consumer(power_node_id, CONSUMER_ENERGY_PER_TICK),
        )
        // Storage 0: output collection
        .storage(1000, cfg)
        // Connect: Consumer → Storage
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run simulation
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);

        // Satisfaction should always be 0 (no generators at all)
        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);
        assert_eq!(
            satisfaction, 0,
            "Satisfaction should remain 0 with no generators"
        );
    }

    // Verify no items were produced
    let storage_items = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();
    assert_eq!(
        storage_items, 0,
        "No items should be produced without any power generation"
    );
}

/// Tests the full fuel lifecycle: generator bootstraps power, consumer produces,
/// fuel depletes, generator goes offline, satisfaction drops to 0%, consumer stops.
///
/// This verifies the reverse of `fuel_generator_enables_powered_factories`:
/// once fuel runs out, the network loses all generation capacity and consumers
/// go idle with no progress.
#[test]
fn fuel_depletion_stops_consumer_production() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Build segment with LIMITED fuel (3 items = 3 generator cycles)
    let segment = SegmentBuilder::new()
        // Storage 0: limited fuel (3 items)
        .storage_with_items(cfg, FUEL, 3)
        // Factory 0: fuel generator - consumes fuel, produces power
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE_TICKS)
                .with_power_producer(power_node_id, GENERATOR_POWER_OUTPUT),
        )
        // Factory 1: consumer - produces items, needs power
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE_TICKS)
                .with_power_consumer(power_node_id, CONSUMER_ENERGY_PER_TICK),
        )
        // Storage 1: output collection
        .storage(1000, cfg)
        // Connect: Storage0 → Generator (input 0)
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    let mut saw_full_satisfaction = false;
    let mut saw_zero_after_full = false;

    // Phase 1: Run through bootstrap, production, and depletion
    for _ in 0..100 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);
        let satisfaction = universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0);

        if satisfaction == POWER_SCALE {
            saw_full_satisfaction = true;
        }
        if saw_full_satisfaction && satisfaction == 0 {
            saw_zero_after_full = true;
        }
    }

    assert!(
        saw_full_satisfaction,
        "Power should have reached 100% once fuel generator started"
    );
    assert!(
        saw_zero_after_full,
        "Satisfaction should have dropped to 0% after fuel ran out"
    );

    // Verify consumer DID produce some items during the powered phase
    let items_after_depletion = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[1]
        .total_item_count();
    assert!(
        items_after_depletion > 0,
        "Consumer should have produced items while power was available"
    );

    // Final satisfaction must be 0
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        0,
        "Satisfaction should be 0% after fuel depletion"
    );

    // Phase 2: Verify consumer is truly idle — no new items produced
    let snapshot = items_after_depletion;
    for _ in 0..50 {
        spatial.tick(&mut universe);
        checker.verify_world(&universe);
    }

    let items_final = universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[1]
        .total_item_count();
    assert_eq!(
        items_final, snapshot,
        "Consumer should not produce new items after fuel depletion (had {}, now {})",
        snapshot, items_final
    );
}
