//! Tests for `satisfaction_changed_bitmap` on `Segment`.
//!
//! Verifies that `Universe::run()` correctly populates the segment's
//! `satisfaction_changed_bitmap` when power satisfaction changes,
//! ensuring client caches can detect and sync stale satisfaction data.

use super::super::common::BeltOrderChecker;
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_types::{FactoryId, ItemType};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

/// Adding a generator between ticks causes satisfaction to increase.
/// The affected consumer factories must appear in `satisfaction_changed_bitmap`.
#[test]
fn satisfaction_increase_populates_changed_factories() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();

    // Start with 50% power
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let factory_id = FactoryId::new(0);

    // Run a few ticks so factory is mid-cycle at 50%
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Add more power → satisfaction jumps to 100%
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    universe.run();
    checker.verify_world(&universe);

    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    let seg = universe.segment(segment_id).expect("segment should exist");
    let seg = seg.lock().unwrap();
    assert!(
        seg.satisfaction_changed_bitmap().get(factory_id.idx()),
        "Consumer factory must appear in satisfaction_changed_bitmap on increase"
    );
}

/// Removing a generator between ticks causes satisfaction to decrease.
/// The affected consumer factories must appear in `satisfaction_changed_bitmap`.
#[test]
fn satisfaction_decrease_populates_changed_factories() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();

    // Start with 100% power (two 50W generators so we can remove one)
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let gen_to_remove = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(gen_to_remove, power_node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let factory_id = FactoryId::new(0);

    // Run a few ticks so factory is mid-cycle at 100%
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    // Remove half the power → satisfaction drops to 50%
    universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .remove_passive_generator(gen_to_remove)
        .unwrap();

    universe.run();
    checker.verify_world(&universe);

    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    let seg = universe.segment(segment_id).expect("segment should exist");
    let seg = seg.lock().unwrap();
    assert!(
        seg.satisfaction_changed_bitmap().get(factory_id.idx()),
        "Consumer factory must appear in satisfaction_changed_bitmap on decrease"
    );
}

/// When satisfaction doesn't change between ticks, `satisfaction_changed_bitmap`
/// should be empty (no spurious entries).
#[test]
fn stable_satisfaction_has_empty_changed_factories() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Let factory stabilise
    for _ in 0..5 {
        universe.run();
    }

    // Run another tick with no power changes
    universe.run();

    let seg = universe.segment(segment_id).expect("segment should exist");
    let seg = seg.lock().unwrap();
    assert_eq!(
        seg.satisfaction_changed_bitmap().count_ones(),
        0,
        "No factories should appear in satisfaction_changed_bitmap when satisfaction is stable"
    );
}

/// Two networks with different satisfaction changes in the same tick.
/// Network A increases, network B decreases. Both sets of consumer factories
/// must appear in `satisfaction_changed_bitmap`.
#[test]
fn multi_network_mixed_changes_populates_both() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: starts at 50%, will increase to 100%
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_a = universe.network_for_node(node_a).unwrap();
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Network B: starts at 100%, will decrease to 50%
    // (two 50W generators so we can remove one)
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_b = universe.network_for_node(node_b).unwrap();
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_generator(_gen, node_b)
        .unwrap();
    let gen_b_to_remove = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_generator(gen_b_to_remove, node_b)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 100).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let factory_a = FactoryId::new(0);
    let factory_b = FactoryId::new(1);

    // Run a few ticks to stabilise
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Network A: add power (50% → 100%)
    // Network B: remove power (100% → 50%)
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();
    universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .remove_passive_generator(gen_b_to_remove)
        .unwrap();

    universe.run();
    checker.verify_world(&universe);

    assert_eq!(
        universe
            .world(network_a.world)
            .map(|w| w.power_satisfaction(network_a))
            .unwrap_or(0),
        POWER_SCALE
    );
    assert_eq!(
        universe
            .world(network_b.world)
            .map(|w| w.power_satisfaction(network_b))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    let seg = universe.segment(segment_id).expect("segment should exist");
    let seg = seg.lock().unwrap();
    assert!(
        seg.satisfaction_changed_bitmap().get(factory_a.idx()),
        "Factory A (network increased) must be in satisfaction_changed_bitmap"
    );
    assert!(
        seg.satisfaction_changed_bitmap().get(factory_b.idx()),
        "Factory B (network decreased) must be in satisfaction_changed_bitmap"
    );
}

/// Non-consumer factories (no power role) should NOT appear in
/// `satisfaction_changed_bitmap` — only consumers are included.
#[test]
fn non_consumer_factories_excluded_from_changed() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();

    // Start with 50% satisfaction for the consumer
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Factory 0: consumer on the power network
    // Factory 1: no power role (unpowered, runs freely)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();
    let consumer_id = FactoryId::new(0);
    let unpowered_id = FactoryId::new(1);

    // Stabilise
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }
    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE / 2
    );

    // Increase satisfaction to 100%
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    universe.run();
    checker.verify_world(&universe);

    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE
    );

    let seg = universe.segment(segment_id).expect("segment should exist");
    let seg = seg.lock().unwrap();
    assert!(
        seg.satisfaction_changed_bitmap().get(consumer_id.idx()),
        "Consumer factory should be in satisfaction_changed_bitmap"
    );
    assert!(
        !seg.satisfaction_changed_bitmap().get(unpowered_id.idx()),
        "Unpowered factory should NOT be in satisfaction_changed_bitmap"
    );
}
