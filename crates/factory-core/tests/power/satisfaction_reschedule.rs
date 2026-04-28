//! Tests for eager factory wake rescheduling when power satisfaction increases.
//!
//! When power satisfaction increases, mid-cycle factories should reschedule
//! their wake times to complete earlier rather than waiting for their
//! originally scheduled wake time.

use super::super::common::BeltOrderChecker;
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_types::{ItemType, StorageId, StorageRef};

const ITEM_A: ItemType = 1;

/// Tests that mid-cycle factories reschedule when power satisfaction increases.
///
/// Scenario:
/// 1. Factory starts at 50% power with 100-tick cycle
/// 2. After ~10 ticks, satisfaction jumps to 100% (add another generator)
/// 3. Factory should complete in ~105 ticks total, not 200
///
/// Without eager rescheduling, the factory would wake at its original
/// scheduled time (calculated at 50% satisfaction), delaying completion.
#[test]
fn satisfaction_increase_reschedules_mid_cycle_factories() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create power node with initial 50% capacity
    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Start with 50% power (generator provides 50, consumer needs 100)
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist");

    // Build segment with a consumer factory that has a 100-tick cycle
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node_id, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run a few ticks to let factory start its cycle at 50% satisfaction
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..10 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Verify we're at 50% satisfaction
    let satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        satisfaction,
        POWER_SCALE / 2,
        "Should be at 50% satisfaction, got {}",
        satisfaction
    );

    // Add more power -> satisfaction jumps to 100%
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist");

    // Run one tick to trigger the satisfaction increase detection
    universe.run();
    checker.verify_world(&universe);

    let new_satisfaction = universe
        .world(network_id.world)
        .map(|w| w.power_satisfaction(network_id))
        .unwrap_or(0);
    assert_eq!(
        new_satisfaction, POWER_SCALE,
        "Should be at 100% satisfaction after adding generator"
    );

    // Factory should now complete faster than originally scheduled.
    // At 50% for ~10 ticks = 5 effective ticks of progress
    // Remaining ~95 ticks at 100% = 95 effective ticks
    // Total: should complete in ~105 ticks, not 200

    let mut ticks_run = 11; // Already ran 11 ticks (10 + 1)
    for _ in 0..150 {
        universe.run();
        checker.verify_world(&universe);
        ticks_run += 1;

        let items = universe
            .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
            .unwrap();
        if items > 0 {
            break;
        }
    }

    // Should complete well before 200 ticks (the original 50% schedule)
    // With eager rescheduling, expect ~105-110 ticks
    assert!(
        ticks_run < 130,
        "Factory should complete in ~105 ticks with eager rescheduling, got {}",
        ticks_run
    );

    // Also verify it didn't complete impossibly fast (sanity check)
    assert!(
        ticks_run > 90,
        "Factory completion time {} is too fast (expected ~105)",
        ticks_run
    );
}

/// Tests that satisfaction increases during continuous production still work.
///
/// This tests multiple satisfaction jumps across multiple factory cycles
/// to ensure the rescheduling mechanism is robust.
#[test]
fn multiple_satisfaction_increases_reschedule_correctly() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node_id = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");

    // Start with 25% power
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(25);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist");

    // Factory with 40-tick cycle at full power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 40).with_power_consumer(power_node_id, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until factory starts
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Verify 25% satisfaction
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE / 4
    );

    // Jump to 50%
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(25);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist");
    universe.run();
    checker.verify_world(&universe);
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Run a bit more
    for _ in 0..10 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Jump to 100%
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("network should exist");
    universe.run();
    checker.verify_world(&universe);
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Count ticks until first production
    let mut total_ticks = 17; // Already ran 17 ticks
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
        total_ticks += 1;

        let items = universe
            .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
            .unwrap();
        if items > 0 {
            break;
        }
    }

    // Should complete much faster than 160 ticks (40 ticks at 25%)
    // Rough estimate: 5 ticks at 25% (1.25 effective) + 10 ticks at 50% (5 effective)
    //                 + remaining at 100% (~34 ticks for ~34 effective)
    // Total: ~50 ticks, definitely under 80
    assert!(
        total_ticks < 80,
        "Factory should complete much faster than 160 ticks, got {}",
        total_ticks
    );
}
