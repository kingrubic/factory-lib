//! Tests for `satisfaction_changed_factories` in `EntitiesToSync`.
//!
//! Verifies that `World::run()` correctly populates the
//! `satisfaction_changed_factories` field when power satisfaction changes,
//! ensuring client caches can detect and sync stale satisfaction data.

use super::super::common::BeltOrderChecker;
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::World;
use factory_types::{FactoryId, ItemType};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

/// Adding a generator between ticks causes satisfaction to increase.
/// The affected consumer factories must appear in `satisfaction_changed_factories`.
#[test]
fn satisfaction_increase_populates_changed_factories() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();

    // Start with 50% power
    world.add_passive_generator(network, 50).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    let factory_id = FactoryId::new(0, 0);

    // Run a few ticks so factory is mid-cycle at 50%
    let mut checker = BeltOrderChecker::from_world(&world, &[segment_id]);
    for _ in 0..5 {
        world.run();
        checker.verify_world(&world);
    }
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Add more power → satisfaction jumps to 100%
    world.add_passive_generator(network, 50).unwrap();

    let results = world.run();
    checker.verify_world(&world);

    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    let entities = results
        .get(&segment_id)
        .expect("segment should have results");
    assert!(
        entities
            .satisfaction_changed_factories
            .contains(&factory_id),
        "Consumer factory must appear in satisfaction_changed_factories on increase"
    );
}

/// Removing a generator between ticks causes satisfaction to decrease.
/// The affected consumer factories must appear in `satisfaction_changed_factories`.
#[test]
fn satisfaction_decrease_populates_changed_factories() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();

    // Start with 100% power
    world.add_passive_generator(network, 100).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    let factory_id = FactoryId::new(0, 0);

    // Run a few ticks so factory is mid-cycle at 100%
    let mut checker = BeltOrderChecker::from_world(&world, &[segment_id]);
    for _ in 0..5 {
        world.run();
        checker.verify_world(&world);
    }
    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    // Remove half the power → satisfaction drops to 50%
    world.remove_passive_generator(network, 50).unwrap();

    let results = world.run();
    checker.verify_world(&world);

    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    let entities = results
        .get(&segment_id)
        .expect("segment should have results");
    assert!(
        entities
            .satisfaction_changed_factories
            .contains(&factory_id),
        "Consumer factory must appear in satisfaction_changed_factories on decrease"
    );
}

/// When satisfaction doesn't change between ticks, `satisfaction_changed_factories`
/// should be empty (no spurious entries).
#[test]
fn stable_satisfaction_has_empty_changed_factories() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    world.add_passive_generator(network, 100).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Let factory stabilise
    for _ in 0..5 {
        world.run();
    }

    // Run another tick with no power changes
    let results = world.run();

    let changed = results
        .get(&segment_id)
        .map(|e| &e.satisfaction_changed_factories)
        .cloned()
        .unwrap_or_default();

    assert!(
        changed.is_empty(),
        "No factories should appear in satisfaction_changed_factories when satisfaction is stable, got {:?}",
        changed
    );
}

/// Two networks with different satisfaction changes in the same tick.
/// Network A increases, network B decreases. Both sets of consumer factories
/// must appear in `satisfaction_changed_factories`.
#[test]
fn multi_network_mixed_changes_populates_both() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: starts at 50%, will increase to 100%
    let node_a = world.add_power_node();
    let network_a = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network_a, 50).unwrap();

    // Network B: starts at 100%, will decrease to 50%
    let node_b = world.add_power_node();
    let network_b = world.network_for_node(node_b).unwrap();
    world.add_passive_generator(network_b, 100).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 100).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    let factory_a = FactoryId::new(0, 0);
    let factory_b = FactoryId::new(1, 0);

    // Run a few ticks to stabilise
    let mut checker = BeltOrderChecker::from_world(&world, &[segment_id]);
    for _ in 0..5 {
        world.run();
        checker.verify_world(&world);
    }

    // Network A: add power (50% → 100%)
    // Network B: remove power (100% → 50%)
    world.add_passive_generator(network_a, 50).unwrap();
    world.remove_passive_generator(network_b, 50).unwrap();

    let results = world.run();
    checker.verify_world(&world);

    assert_eq!(world.power_satisfaction(network_a), POWER_SCALE);
    assert_eq!(world.power_satisfaction(network_b), POWER_SCALE / 2);

    let entities = results
        .get(&segment_id)
        .expect("segment should have results");
    assert!(
        entities.satisfaction_changed_factories.contains(&factory_a),
        "Factory A (network increased) must be in satisfaction_changed_factories"
    );
    assert!(
        entities.satisfaction_changed_factories.contains(&factory_b),
        "Factory B (network decreased) must be in satisfaction_changed_factories"
    );
}

/// Non-consumer factories (no power role) should NOT appear in
/// `satisfaction_changed_factories` — only consumers are included.
#[test]
fn non_consumer_factories_excluded_from_changed() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();

    // Start with 50% satisfaction for the consumer
    world.add_passive_generator(network, 50).unwrap();

    // Factory 0: consumer on the power network
    // Factory 1: no power role (unpowered, runs freely)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();
    let consumer_id = FactoryId::new(0, 0);
    let unpowered_id = FactoryId::new(1, 0);

    // Stabilise
    let mut checker = BeltOrderChecker::from_world(&world, &[segment_id]);
    for _ in 0..5 {
        world.run();
        checker.verify_world(&world);
    }
    assert_eq!(world.power_satisfaction(network), POWER_SCALE / 2);

    // Increase satisfaction to 100%
    world.add_passive_generator(network, 50).unwrap();

    let results = world.run();
    checker.verify_world(&world);

    assert_eq!(world.power_satisfaction(network), POWER_SCALE);

    let entities = results
        .get(&segment_id)
        .expect("segment should have results");
    assert!(
        entities
            .satisfaction_changed_factories
            .contains(&consumer_id),
        "Consumer factory should be in satisfaction_changed_factories"
    );
    assert!(
        !entities
            .satisfaction_changed_factories
            .contains(&unpowered_id),
        "Unpowered factory should NOT be in satisfaction_changed_factories"
    );
}
