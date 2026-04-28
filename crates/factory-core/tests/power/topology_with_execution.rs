//! Tests for power network topology mutations (split, merge, node removal)
//! with actively running factories.
//!
//! These tests verify that factories behave correctly when the power network
//! topology changes while they are mid-cycle — covering satisfaction changes,
//! online consumption transfer, factory wake/stall behavior, and multi-segment
//! scenarios.

use super::super::common::{BeltOrderChecker, run_checked, run_checked_multi};
use factory_core::logistics::SlotLimitConfig;
use factory_core::power::POWER_SCALE;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_types::{FactoryId, FactoryRef, ItemType, PoweredEntityId, StorageId, StorageRef};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

// =========================================================================
// Section 1: Network Split with Active Factories
// =========================================================================

/// After a split, factories on the side that loses the generator should stall
/// while factories on the generator's side continue producing.
#[test]
fn split_drops_satisfaction_for_factories_losing_generator() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two power nodes, connected into one network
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

    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);

    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Segment: factory 0 (consumer on node_a) → storage 0
    //          factory 1 (consumer on node_b) → storage 1
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until both factories are producing (5-tick cycle + belt transit ≈ 8 ticks)
    run_checked(&mut universe, segment_id, 30);

    let items_a_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_b_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should have produced items");
    assert!(items_b_before > 0, "Factory B should have produced items");

    // Split the network
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(result.disconnection.did_split());

    // Check satisfaction on both sides
    let net_a = universe.network_for_node(node_a).unwrap();
    let net_b = universe.network_for_node(node_b).unwrap();
    assert_ne!(net_a, net_b);

    // Run one tick so satisfaction recalculates
    run_checked(&mut universe, segment_id, 1);

    let sat_a = universe
        .world(net_a.world)
        .map(|w| w.power_satisfaction(net_a))
        .unwrap_or(0);
    let sat_b = universe
        .world(net_b.world)
        .map(|w| w.power_satisfaction(net_b))
        .unwrap_or(0);
    assert_eq!(
        sat_a, POWER_SCALE,
        "Node A side should have 100% (has generator)"
    );
    assert_eq!(sat_b, 0, "Node B side should have 0% (no generator)");

    // Run more ticks — factory A should keep producing, factory B should stall
    run_checked(&mut universe, segment_id, 50);

    let items_a_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_b_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();

    assert!(
        items_a_after > items_a_before,
        "Factory A should continue producing after split"
    );
    assert_eq!(
        items_b_after, items_b_before,
        "Factory B should stop producing after losing power (got {} before, {} after)",
        items_b_before, items_b_after
    );
}

/// Verify that online consumption transfers correctly to the new network
/// when factories are mid-cycle during a split.
#[test]
fn split_transfers_online_consumption_correctly() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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

    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(300);

    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Factory 0: consumer on node_a (100W), factory 1: consumer on node_b (150W)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 10).with_power_consumer(node_b, 150))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until both factories are online (mid-cycle)
    run_checked(&mut universe, segment_id, 10);

    // Verify both factories are online
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        assert!(
            seg_lock
                .factory_arrays()
                .state(FactoryId::new(0))
                .unwrap()
                .is_online,
            "Factory 0 should be online"
        );
        assert!(
            seg_lock
                .factory_arrays()
                .state(FactoryId::new(1))
                .unwrap()
                .is_online,
            "Factory 1 should be online"
        );
    }

    // Split
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(result.disconnection.did_split());

    // The affected factories should include the factory on node_b
    assert!(
        !result.affected_factories.is_empty(),
        "Split should report affected factories"
    );

    // Run one tick for satisfaction recalc
    run_checked(&mut universe, segment_id, 1);

    // Network A: 300W gen, 100W consumption → 100%
    let net_a = universe.network_for_node(node_a).unwrap();
    let sat_a = universe
        .world(net_a.world)
        .map(|w| w.power_satisfaction(net_a))
        .unwrap_or(0);
    assert_eq!(
        sat_a, POWER_SCALE,
        "Network A should have 100% satisfaction"
    );

    // Network B: 0W gen, 150W consumption → 0%
    let net_b = universe.network_for_node(node_b).unwrap();
    let sat_b = universe
        .world(net_b.world)
        .map(|w| w.power_satisfaction(net_b))
        .unwrap_or(0);
    assert_eq!(
        sat_b, 0,
        "Network B should have 0% satisfaction (no generator)"
    );
}

/// A factory mid-cycle when it loses power via split should never complete
/// its cycle (stall indefinitely).
#[test]
fn split_mid_cycle_factory_stalls_without_power() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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

    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100);

    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Long-cycle consumer on node_b
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until factory starts its cycle
    run_checked(&mut universe, segment_id, 5);

    // Verify factory is mid-cycle
    {
        let seg = universe.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let remaining = seg_lock
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId::new(0));
        assert!(remaining > 0, "Factory should be mid-cycle");
    }

    // Split — consumer loses power
    universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    // Run 200 more ticks — factory should never complete
    run_checked(&mut universe, segment_id, 200);

    let items = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert_eq!(items, 0, "Factory should never complete without power");
}

/// Disconnecting nodes that have an alternate path should not split the network
/// and running factories should be unaffected.
#[test]
fn split_without_actual_split_no_effect_on_running_factories() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Triangle: A-B, B-C, C-A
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
    universe
        .world_mut(node_c.world)
        .unwrap()
        .connect_power_nodes(node_c, node_a)
        .unwrap();

    let network = universe.network_for_node(node_a).unwrap();
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Consumer on node_c
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_c, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until factory is producing
    run_checked(&mut universe, segment_id, 30);

    let items_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(items_before > 0, "Factory should be producing");

    // Disconnect A-B (no split — still connected via C)
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(!result.disconnection.did_split());

    // Satisfaction should be unchanged
    let sat = universe
        .world(network.world)
        .map(|w| w.power_satisfaction(network))
        .unwrap_or(0);
    assert_eq!(sat, POWER_SCALE, "Satisfaction should remain 100%");

    // Run more ticks — factory should keep producing at the same rate
    run_checked(&mut universe, segment_id, 30);

    let items_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(
        items_after > items_before,
        "Factory should continue producing after non-splitting disconnect"
    );
}

// =========================================================================
// Section 2: Network Merge with Active Factories
// =========================================================================

/// Merging a powered network into an underpowered factory's network should
/// improve satisfaction and speed up the factory's cycle.
///
/// Both networks' passive generators are preserved during merge (transferred
/// via `sync_network_merge`). The lower-ID network survives.
#[test]
fn merge_improves_satisfaction_for_underpowered_factory() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create node_b FIRST so it gets the lower PowerNetworkId.
    // Its network will survive the merge, preserving its 100W generator.
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_generator(_gen, node_b)
        .unwrap();

    // Node A: weak generator (50W), consumer needs 100W → 50% satisfaction
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let net_a = universe.network_for_node(node_a).unwrap();
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(50);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Consumer with 100-tick cycle on node_a at 50% power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run 10 ticks — factory starts at 50% satisfaction
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..10 {
        universe.run();
        checker.verify_world(&universe);
    }

    let sat_before = universe
        .world(net_a.world)
        .map(|w| w.power_satisfaction(net_a))
        .unwrap_or(0);
    assert_eq!(sat_before, POWER_SCALE / 2, "Should be at 50% before merge");

    // Merge networks: net_b (lower ID, 100W gen) absorbs net_a (higher ID, 50W gen transferred).
    // Surviving network has 150W gen, 100W consumption → 100%.
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Run one tick for satisfaction recalc
    universe.run();
    checker.verify_world(&universe);

    let merged_net = universe.network_for_node(node_a).unwrap();
    let sat_after = universe
        .world(merged_net.world)
        .map(|w| w.power_satisfaction(merged_net))
        .unwrap_or(0);
    assert_eq!(sat_after, POWER_SCALE, "Should be at 100% after merge");

    // Count ticks to first production
    let mut ticks_run = 11;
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

    // At 50% for ~10 ticks = ~5 effective ticks
    // Remaining ~95 ticks at 100% = 95 effective ticks
    // Total: ~106 ticks, definitely under 130
    assert!(
        ticks_run < 130,
        "Factory should complete faster after merge (got {} ticks)",
        ticks_run
    );
    // Sanity: shouldn't be impossibly fast
    assert!(
        ticks_run > 90,
        "Factory completion time {} is too fast",
        ticks_run
    );
}

/// Merging a well-powered network with an unpowered one should dilute
/// satisfaction, slowing the first factory and waking the second.
#[test]
fn merge_dilutes_satisfaction_for_well_powered_factory() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Node A: 100W generator, 100W consumer → 100%
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Node B: no generator, 100W consumer → 0%
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Factory 0 on node_a, factory 1 on node_b, each with storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 10).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run — factory A produces, factory B is stalled
    run_checked(&mut universe, segment_id, 30);

    let items_a_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_b_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should produce at 100%");
    assert_eq!(items_b_before, 0, "Factory B should be stalled at 0%");

    // Merge: 100W gen, 200W cons → 50%
    // Node A has lower ID, so net_a survives. Node B has no generator to lose.
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Run more ticks
    run_checked(&mut universe, segment_id, 50);

    let merged_net = universe.network_for_node(node_a).unwrap();
    let sat = universe
        .world(merged_net.world)
        .map(|w| w.power_satisfaction(merged_net))
        .unwrap_or(0);
    assert_eq!(sat, POWER_SCALE / 2, "Merged network should be at 50%");

    // Factory B should now have produced items (woke from 0 → 50%)
    let items_b_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(
        items_b_after > 0,
        "Factory B should start producing after merge gives it power"
    );

    // Factory A should still produce (slower, but still active)
    let items_a_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(
        items_a_after > items_a_before,
        "Factory A should continue producing (at reduced rate)"
    );
}

/// Merging two fully-powered networks with online factories should maintain
/// 100% satisfaction and uninterrupted production.
///
/// Both networks' passive generators are preserved during merge
/// (400W total gen / 200W total consumption = 100%).
#[test]
fn merge_transfers_online_consumption_from_absorbed_network() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: 200W gen, 100W consumer
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Network B: 200W gen, 100W consumer
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_generator(_gen, node_b)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until both are producing
    run_checked(&mut universe, segment_id, 30);

    let items_a_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_b_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(items_a_before > 0);
    assert!(items_b_before > 0);

    // Merge: net_a (lower ID) survives with 200W gen. net_b absorbed (200W gen transferred).
    // Result: 400W gen / 200W cons → still 100%.
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Run one tick
    run_checked(&mut universe, segment_id, 1);

    let merged_net = universe.network_for_node(node_a).unwrap();
    let sat = universe
        .world(merged_net.world)
        .map(|w| w.power_satisfaction(merged_net))
        .unwrap_or(0);
    assert_eq!(sat, POWER_SCALE, "Merged network should remain at 100%");

    // Run more ticks — both should keep producing
    run_checked(&mut universe, segment_id, 30);

    let items_a_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_b_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(
        items_a_after > items_a_before,
        "Factory A should continue producing after merge"
    );
    assert!(
        items_b_after > items_b_before,
        "Factory B should continue producing after merge"
    );
}

// =========================================================================
// Section 3: Node Removal with Active Factories
// =========================================================================

/// Removing a power node that a mid-cycle factory is attached to.
///
/// With node-scoped passive generators, removing the node also removes the
/// generator. The factory retains its stale config pointing to the old
/// network, but the network now has 0 production and the factory stalls.
#[test]
fn remove_node_detaches_mid_cycle_factory() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until factory is producing
    run_checked(&mut universe, segment_id, 30);

    let items_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(items_before > 0, "Factory should have produced items");

    // Remove the node — factory becomes detached, generator is also removed
    universe
        .world_mut(node.world)
        .unwrap()
        .remove_power_node(node)
        .unwrap();

    // Run more ticks — the factory has stale network config but the network
    // now has 0 production (generator was removed with the node), so the
    // factory stalls. The universe doesn't panic.
    run_checked(&mut universe, segment_id, 50);

    let items_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();

    // The factory stalls because removing the node also removed its generator.
    assert_eq!(
        items_after, items_before,
        "Factory should stall after node (and its generator) is removed"
    );
}

/// Removing the middle node in a chain should cause remaining nodes to get
/// new network IDs. Since `remove_power_node` does NOT sync factory configs,
/// factories retain stale network references.
///
/// This test uses `disconnect_power_nodes` instead to properly split the
/// network and demonstrate correct behavior with factory config syncing.
#[test]
fn disconnect_middle_splits_and_factories_continue_with_local_generators() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Chain: A - B - C. Generator only on A's side.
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

    // Generator on the unified network (ends up on the original network,
    // which is node_a's since it has the lowest ID)
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Consumer on A and consumer on C
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_c, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until both are producing
    run_checked(&mut universe, segment_id, 30);

    let items_a_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_c_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should be producing");
    assert!(items_c_before > 0, "Factory C should be producing");

    // Disconnect A-B: splits the network.
    // Node A's side keeps the original network (with generators).
    // Node B+C's side gets a new network with no generators.
    let result = universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();
    assert!(result.disconnection.did_split());

    // Run more ticks
    run_checked(&mut universe, segment_id, 50);

    let net_a_after = universe.network_for_node(node_a).unwrap();
    let net_c_after = universe.network_for_node(node_c).unwrap();
    assert_ne!(
        net_a_after, net_c_after,
        "A and C should be on different networks"
    );

    // A side has generator → continues
    let sat_a = universe
        .world(net_a_after.world)
        .map(|w| w.power_satisfaction(net_a_after))
        .unwrap_or(0);
    assert_eq!(
        sat_a, POWER_SCALE,
        "A side should have 100% (has generator)"
    );

    // C side has no generator → stalls
    let sat_c = universe
        .world(net_c_after.world)
        .map(|w| w.power_satisfaction(net_c_after))
        .unwrap_or(0);
    assert_eq!(sat_c, 0, "C side should have 0% (no generator)");

    let items_a_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    let items_c_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(
        items_a_after > items_a_before,
        "Factory A should continue producing (has generator)"
    );
    assert_eq!(
        items_c_after, items_c_before,
        "Factory C should stall (lost generator after split)"
    );
}

/// Removing a node should properly reconcile the surviving network.
///
/// The passive generator is registered on `node_b` (the surviving node).
/// When `node_a` is removed, `node_b`'s network keeps its generator and
/// the factory continues producing at full power.
#[test]
fn remove_node_surviving_network_inherits_generator() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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

    let network = universe.network_for_node(node_a).unwrap();
    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(node_b.world)
        .unwrap()
        .attach_passive_generator(_gen, node_b)
        .unwrap();

    // Consumer on node_b
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until factory is producing
    run_checked(&mut universe, segment_id, 30);

    let items_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(items_before > 0, "Factory should be producing");

    // Remove node_a → node_b's network keeps its generator
    universe
        .world_mut(node_a.world)
        .unwrap()
        .remove_power_node(node_a)
        .unwrap();

    let net_b = universe.network_for_node(node_b).unwrap();
    assert_ne!(net_b, network, "Node B should be on a new network ID");

    // Run more ticks
    run_checked(&mut universe, segment_id, 30);

    // The surviving network keeps the generator → full satisfaction
    let sat_b = universe
        .world(net_b.world)
        .map(|w| w.power_satisfaction(net_b))
        .unwrap_or(0);
    assert_eq!(sat_b, 1024, "Surviving network keeps its generator");

    // Factory continues producing
    let items_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0)))
        .unwrap();
    assert!(
        items_after > items_before,
        "Factory continues producing on surviving network"
    );
}

// =========================================================================
// Section 4: Multi-Segment Scenarios
// =========================================================================

/// A network split should affect factories across different segments correctly.
#[test]
fn split_affects_factories_across_segments() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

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

    let _gen = universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .add_passive_generator(200);

    universe
        .world_mut(node_a.world)
        .unwrap()
        .attach_passive_generator(_gen, node_a)
        .unwrap();

    // Segment 1: consumer on node_a
    let segment1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    // Segment 2: consumer on node_b
    let segment2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let seg1_id = universe
        .add_segment(universe.sole_world().unwrap(), segment1)
        .unwrap();
    let seg2_id = universe
        .add_segment(universe.sole_world().unwrap(), segment2)
        .unwrap();

    // Run until both are producing
    run_checked_multi(&mut universe, &[seg1_id, seg2_id], 30);

    let items_s1_before = universe
        .storage_item_count(StorageRef::new(seg1_id, StorageId::new(0)))
        .unwrap();
    let items_s2_before = universe
        .storage_item_count(StorageRef::new(seg2_id, StorageId::new(0)))
        .unwrap();
    assert!(items_s1_before > 0, "Segment 1 factory should produce");
    assert!(items_s2_before > 0, "Segment 2 factory should produce");

    // Split
    universe
        .world_mut(node_a.world)
        .unwrap()
        .disconnect_power_nodes(node_a, node_b)
        .unwrap();

    // Run more ticks
    run_checked_multi(&mut universe, &[seg1_id, seg2_id], 50);

    let items_s1_after = universe
        .storage_item_count(StorageRef::new(seg1_id, StorageId::new(0)))
        .unwrap();
    let items_s2_after = universe
        .storage_item_count(StorageRef::new(seg2_id, StorageId::new(0)))
        .unwrap();

    assert!(
        items_s1_after > items_s1_before,
        "Segment 1 factory should continue (has generator)"
    );
    assert_eq!(
        items_s2_after, items_s2_before,
        "Segment 2 factory should stall (lost generator)"
    );
}

// =========================================================================
// Section 5: Fuel Generator Merge (Late Network Join)
// =========================================================================

const FUEL: ItemType = 100;
const GENERATOR_POWER: u64 = 500;
const CONSUMER_POWER: u64 = 100;
const GENERATOR_CYCLE: u16 = 5;
const CONSUMER_CYCLE: u16 = 5;

/// A fuel generator and consumer on separate, disconnected power nodes should
/// produce nothing until connected via `connect_power_nodes`. Once connected,
/// the consumer should immediately start producing.
///
/// This reproduces the player-reported bug where:
/// 1. Build miner (consumer) on node B
/// 2. Build biomass generator on node A, hand-feed it fuel
/// 3. Place power pole connecting A and B
/// 4. Expected: miner gets power immediately
///
/// The root cause was that `sync_network_merge` did not transfer
/// `online_fuel_capacity` from the absorbed network, and `connect_power_nodes`
/// only woke consumers on the absorbed network (not the surviving one).
#[test]
fn fuel_generator_merge_provides_power_to_consumer() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two disconnected power nodes
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    }; // generator's node
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    }; // consumer's node

    let net_b = universe.network_for_node(node_b).unwrap();

    // Segment: fuel storage → fuel generator (on node_a)
    //          consumer/miner (on node_b) → output storage
    let segment = SegmentBuilder::new()
        // Storage 0: fuel source (enough for the full test)
        .storage_with_items(cfg, FUEL, 100)
        // Factory 0: fuel generator — consumes fuel, produces power on node_a
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE)
                .with_power_producer(node_a, GENERATOR_POWER),
        )
        // Factory 1: consumer/miner — produces ITEM_A, needs power from node_b
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE)
                .with_power_consumer(node_b, CONSUMER_POWER),
        )
        // Storage 1: output collection
        .storage(1000, cfg)
        // Connect: Storage0 → Generator (input 0)
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run 20 ticks — generator starts consuming fuel on its isolated network,
    // consumer has 0% satisfaction (no generators on its network)
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..20 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Consumer should have produced nothing (0% satisfaction)
    let items_before = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert_eq!(
        items_before, 0,
        "Consumer should produce nothing without power connection"
    );
    assert_eq!(
        universe
            .world(net_b.world)
            .map(|w| w.power_satisfaction(net_b))
            .unwrap_or(0),
        0,
        "Consumer network should have 0% satisfaction"
    );

    // Connect the two nodes — merge networks
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Run 50 more ticks — consumer should now have power and produce items
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }

    let merged_net = universe.network_for_node(node_b).unwrap();
    let sat_after = universe
        .world(merged_net.world)
        .map(|w| w.power_satisfaction(merged_net))
        .unwrap_or(0);
    assert_eq!(
        sat_after, POWER_SCALE,
        "Merged network should have 100% satisfaction"
    );

    let items_after = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();
    assert!(
        items_after >= 5,
        "Consumer should have produced items after merge, got {}",
        items_after
    );
}

/// After a fuel generator runs out of fuel, satisfaction should drop to 0%
/// and the consumer should stop producing. This verifies there is no phantom
/// power from underflowed `online_fuel_capacity`.
///
/// The bug was: `sync_network_merge` didn't transfer `online_fuel_capacity`,
/// so when the generator went offline on the surviving network (which never
/// had the capacity added), `fetch_sub` wrapped to ~u64::MAX, creating
/// phantom infinite power.
#[test]
fn fuel_generator_merge_power_stops_when_fuel_depleted() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two disconnected power nodes
    let node_a = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    }; // generator's node
    let node_b = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    }; // consumer's node

    // Segment with limited fuel (3 items = 3 generator cycles of 5 ticks each = 15 ticks of power)
    let segment = SegmentBuilder::new()
        // Storage 0: limited fuel (3 items)
        .storage_with_items(cfg, FUEL, 3)
        // Factory 0: fuel generator on node_a
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE)
                .with_power_producer(node_a, GENERATOR_POWER),
        )
        // Factory 1: consumer on node_b
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE)
                .with_power_consumer(node_b, CONSUMER_POWER),
        )
        // Storage 1: output collection
        .storage(1000, cfg)
        // Connect: Storage0 → Generator
        .connect_storage_to_factory(0, 0, 0)
        // Connect: Consumer → Storage1
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run a few ticks to let generator start
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..10 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Connect nodes
    universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .unwrap();

    // Run enough ticks for fuel to deplete and power to stop.
    // 3 fuel items × 5 tick cycle = 15 ticks of generator operation.
    // Plus belt transit time. Run 200 ticks to be safe.
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
    }

    // After fuel depletion, satisfaction should be 0%
    let merged_net = universe.network_for_node(node_b).unwrap();
    let final_sat = universe
        .world(merged_net.world)
        .map(|w| w.power_satisfaction(merged_net))
        .unwrap_or(0);
    assert_eq!(
        final_sat, 0,
        "Satisfaction should be 0% after fuel depletion (no phantom power)"
    );

    // Record items, run more ticks, verify no new production
    let items_snapshot = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();

    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }

    let items_final = universe
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1)))
        .unwrap();

    assert_eq!(
        items_final, items_snapshot,
        "Consumer should stop producing after fuel depletion (got {} before, {} after)",
        items_snapshot, items_final
    );
}

// =========================================================================
// Section 6: Detach / Disconnect with Running Fuel Generators
// =========================================================================

/// Detaching a running fuel generator from its power node should correctly
/// report its capacity offline, causing satisfaction to drop to 0%.
///
/// Without the fix, `detach_from_power` only reported consumers offline,
/// so detaching a mid-cycle producer left its capacity on the network.
/// When the generator later went idle, `report_capacity_offline` subtracted
/// from a network that no longer had the matching `report_capacity_online`,
/// causing an atomic underflow to `u64::MAX` (phantom infinite power).
#[test]
fn detach_running_fuel_generator_reports_capacity_offline() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(node).unwrap();

    // Segment: fuel storage → fuel generator (on node)
    //          consumer (on node) → output storage
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, FUEL, 100)
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE)
                .with_power_producer(node, GENERATOR_POWER),
        )
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE)
                .with_power_consumer(node, CONSUMER_POWER),
        )
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until generator is mid-cycle and satisfaction is 100%
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..30 {
        universe.run();
        checker.verify_world(&universe);
    }

    assert_eq!(
        universe
            .world(network.world)
            .map(|w| w.power_satisfaction(network))
            .unwrap_or(0),
        POWER_SCALE,
        "Network should be at 100% satisfaction before detach"
    );

    // Detach the running generator
    let gen_ref = FactoryRef::new(segment_id, FactoryId::new(0));
    universe
        .world_mut(universe.sole_world().unwrap())
        .unwrap()
        .detach_from_power(PoweredEntityId::Factory(gen_ref))
        .expect("detach should succeed");

    // Run a few ticks for satisfaction to recalculate
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }

    let sat_after = universe
        .world(network.world)
        .map(|w| w.power_satisfaction(network))
        .unwrap_or(0);
    assert_eq!(
        sat_after, 0,
        "Satisfaction should be 0% after detaching generator (got {}, not u64::MAX underflow)",
        sat_after
    );

    // Run more ticks to confirm stability (no panics from underflow)
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }
}

/// Disconnecting two power nodes that splits a running fuel generator away
/// from a consumer should transfer the generator's online capacity to the
/// new network, leaving the consumer's network at 0% satisfaction.
///
/// Without the fix, `disconnect_power_nodes` only transferred online
/// consumption but not online fuel capacity, causing the old network to
/// retain phantom capacity from the departed generator.
#[test]
fn disconnect_splits_network_with_running_fuel_generator() {
    let mut universe = Universe::new();
    universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two connected nodes — one network
    let node_gen = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_con = {
        let __w = universe.sole_world().unwrap();
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    universe
        .world_mut(node_gen.world)
        .unwrap()
        .connect_power_nodes(node_gen, node_con)
        .unwrap();

    // Segment: fuel storage → fuel generator (on node_gen)
    //          consumer (on node_con) → output storage
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, FUEL, 100)
        .factory(
            FactoryBuilder::sink(vec![(FUEL, 1)], GENERATOR_CYCLE)
                .with_power_producer(node_gen, GENERATOR_POWER),
        )
        .factory(
            FactoryBuilder::source(ITEM_A, 1, CONSUMER_CYCLE)
                .with_power_consumer(node_con, CONSUMER_POWER),
        )
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, universe.sole_world().unwrap());

    let segment_id = universe
        .add_segment(universe.sole_world().unwrap(), segment)
        .unwrap();

    // Run until generator is mid-cycle and consumer is producing
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..30 {
        universe.run();
        checker.verify_world(&universe);
    }

    let merged_net = universe.network_for_node(node_con).unwrap();
    assert_eq!(
        universe
            .world(merged_net.world)
            .map(|w| w.power_satisfaction(merged_net))
            .unwrap_or(0),
        POWER_SCALE,
        "Merged network should have 100% satisfaction before disconnect"
    );

    // Disconnect — splits generator and consumer into separate networks
    universe
        .world_mut(node_gen.world)
        .unwrap()
        .disconnect_power_nodes(node_gen, node_con)
        .unwrap();

    // Run a few ticks for satisfaction to recalculate
    for _ in 0..5 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Consumer's network (node_con) should have 0% — no generators
    let consumer_net = universe.network_for_node(node_con).unwrap();
    let consumer_sat = universe
        .world(consumer_net.world)
        .map(|w| w.power_satisfaction(consumer_net))
        .unwrap_or(0);
    assert_eq!(
        consumer_sat, 0,
        "Consumer network should be 0% after split (got {}, not u64::MAX underflow)",
        consumer_sat
    );

    // Generator's network (node_gen) should retain capacity
    let gen_net = universe.network_for_node(node_gen).unwrap();
    let gen_sat = universe
        .world(gen_net.world)
        .map(|w| w.power_satisfaction(gen_net))
        .unwrap_or(0);
    assert_eq!(
        gen_sat, POWER_SCALE,
        "Generator network should be at 100% (no consumers, fully satisfied)"
    );

    // Run more ticks to confirm stability
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }
}
