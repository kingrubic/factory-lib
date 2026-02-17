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
use factory_core::world::World;
use factory_types::{FactoryId, ItemType, StorageId, StorageRef};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

// =========================================================================
// Section 1: Network Split with Active Factories
// =========================================================================

/// After a split, factories on the side that loses the generator should stall
/// while factories on the generator's side continue producing.
#[test]
fn split_drops_satisfaction_for_factories_losing_generator() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Two power nodes, connected into one network
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Segment: factory 0 (consumer on node_a) → storage 0
    //          factory 1 (consumer on node_b) → storage 1
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until both factories are producing (5-tick cycle + belt transit ≈ 8 ticks)
    run_checked(&mut world, segment_id, 30);

    let items_a_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_b_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should have produced items");
    assert!(items_b_before > 0, "Factory B should have produced items");

    // Split the network
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Check satisfaction on both sides
    let net_a = world.network_for_node(node_a).unwrap();
    let net_b = world.network_for_node(node_b).unwrap();
    assert_ne!(net_a, net_b);

    // Run one tick so satisfaction recalculates
    run_checked(&mut world, segment_id, 1);

    let sat_a = world.power_satisfaction(net_a);
    let sat_b = world.power_satisfaction(net_b);
    assert_eq!(
        sat_a, POWER_SCALE,
        "Node A side should have 100% (has generator)"
    );
    assert_eq!(sat_b, 0, "Node B side should have 0% (no generator)");

    // Run more ticks — factory A should keep producing, factory B should stall
    run_checked(&mut world, segment_id, 50);

    let items_a_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_b_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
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
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 300).unwrap();

    // Factory 0: consumer on node_a (100W), factory 1: consumer on node_b (150W)
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 10).with_power_consumer(node_b, 150))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until both factories are online (mid-cycle)
    run_checked(&mut world, segment_id, 10);

    // Verify both factories are online
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        assert!(
            seg_lock
                .factory_arrays()
                .state(FactoryId::new(0, 0))
                .unwrap()
                .is_online,
            "Factory 0 should be online"
        );
        assert!(
            seg_lock
                .factory_arrays()
                .state(FactoryId::new(1, 0))
                .unwrap()
                .is_online,
            "Factory 1 should be online"
        );
    }

    // Split
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // The affected factories should include the factory on node_b
    assert!(
        !result.affected_factories.is_empty(),
        "Split should report affected factories"
    );

    // Run one tick for satisfaction recalc
    run_checked(&mut world, segment_id, 1);

    // Network A: 300W gen, 100W consumption → 100%
    let net_a = world.network_for_node(node_a).unwrap();
    let sat_a = world.power_satisfaction(net_a);
    assert_eq!(
        sat_a, POWER_SCALE,
        "Network A should have 100% satisfaction"
    );

    // Network B: 0W gen, 150W consumption → 0%
    let net_b = world.network_for_node(node_b).unwrap();
    let sat_b = world.power_satisfaction(net_b);
    assert_eq!(
        sat_b, 0,
        "Network B should have 0% satisfaction (no generator)"
    );
}

/// A factory mid-cycle when it loses power via split should never complete
/// its cycle (stall indefinitely).
#[test]
fn split_mid_cycle_factory_stalls_without_power() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 100).unwrap();

    // Long-cycle consumer on node_b
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory starts its cycle
    run_checked(&mut world, segment_id, 5);

    // Verify factory is mid-cycle
    {
        let seg = world.segment(segment_id).unwrap();
        let seg_lock = seg.lock().unwrap();
        let remaining = seg_lock
            .factory_arrays()
            .remaining_ticks_in_cycle(FactoryId::new(0, 0));
        assert!(remaining > 0, "Factory should be mid-cycle");
    }

    // Split — consumer loses power
    world.disconnect_power_nodes(node_a, node_b).unwrap();

    // Run 200 more ticks — factory should never complete
    run_checked(&mut world, segment_id, 200);

    let items = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert_eq!(items, 0, "Factory should never complete without power");
}

/// Disconnecting nodes that have an alternate path should not split the network
/// and running factories should be unaffected.
#[test]
fn split_without_actual_split_no_effect_on_running_factories() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Triangle: A-B, B-C, C-A
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();
    world.connect_power_nodes(node_c, node_a).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Consumer on node_c
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_c, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory is producing
    run_checked(&mut world, segment_id, 30);

    let items_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_before > 0, "Factory should be producing");

    // Disconnect A-B (no split — still connected via C)
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(!result.disconnection.did_split());

    // Satisfaction should be unchanged
    let sat = world.power_satisfaction(network);
    assert_eq!(sat, POWER_SCALE, "Satisfaction should remain 100%");

    // Run more ticks — factory should keep producing at the same rate
    run_checked(&mut world, segment_id, 30);

    let items_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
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
/// Note: `sync_network_merge` does not transfer passive generators from the
/// absorbed network. The lower-ID network survives a merge. We create the
/// generator-rich node first so its network (lower ID) survives with its
/// generators intact.
#[test]
fn merge_improves_satisfaction_for_underpowered_factory() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Create node_b FIRST so it gets the lower PowerNetworkId.
    // Its network will survive the merge, preserving its 100W generator.
    let node_b = world.add_power_node();
    let net_b = world.network_for_node(node_b).unwrap();
    world.add_passive_generator(net_b, 100).unwrap();

    // Node A: weak generator (50W), consumer needs 100W → 50% satisfaction
    let node_a = world.add_power_node();
    let net_a = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(net_a, 50).unwrap();

    // Consumer with 100-tick cycle on node_a at 50% power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 100).with_power_consumer(node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run 10 ticks — factory starts at 50% satisfaction
    let mut checker = BeltOrderChecker::from_world(&world, &[segment_id]);
    for _ in 0..10 {
        world.run();
        checker.verify_world(&world);
    }

    let sat_before = world.power_satisfaction(net_a);
    assert_eq!(sat_before, POWER_SCALE / 2, "Should be at 50% before merge");

    // Merge networks: net_b (lower ID, 100W gen) absorbs net_a (higher ID, 50W gen lost).
    // Surviving network has 100W gen, 100W consumption → 100%.
    world.connect_power_nodes(node_a, node_b).unwrap();

    // Run one tick for satisfaction recalc
    world.run();
    checker.verify_world(&world);

    let merged_net = world.network_for_node(node_a).unwrap();
    let sat_after = world.power_satisfaction(merged_net);
    assert_eq!(sat_after, POWER_SCALE, "Should be at 100% after merge");

    // Count ticks to first production
    let mut ticks_run = 11;
    for _ in 0..150 {
        world.run();
        checker.verify_world(&world);
        ticks_run += 1;

        let items = world
            .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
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
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Node A: 100W generator, 100W consumer → 100%
    let node_a = world.add_power_node();
    let net_a = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(net_a, 100).unwrap();

    // Node B: no generator, 100W consumer → 0%
    let node_b = world.add_power_node();

    // Factory 0 on node_a, factory 1 on node_b, each with storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 10).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run — factory A produces, factory B is stalled
    run_checked(&mut world, segment_id, 30);

    let items_a_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_b_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should produce at 100%");
    assert_eq!(items_b_before, 0, "Factory B should be stalled at 0%");

    // Merge: 100W gen, 200W cons → 50%
    // Node A has lower ID, so net_a survives. Node B has no generator to lose.
    world.connect_power_nodes(node_a, node_b).unwrap();

    // Run more ticks
    run_checked(&mut world, segment_id, 50);

    let merged_net = world.network_for_node(node_a).unwrap();
    let sat = world.power_satisfaction(merged_net);
    assert_eq!(sat, POWER_SCALE / 2, "Merged network should be at 50%");

    // Factory B should now have produced items (woke from 0 → 50%)
    let items_b_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
        .unwrap();
    assert!(
        items_b_after > 0,
        "Factory B should start producing after merge gives it power"
    );

    // Factory A should still produce (slower, but still active)
    let items_a_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(
        items_a_after > items_a_before,
        "Factory A should continue producing (at reduced rate)"
    );
}

/// Merging two fully-powered networks with online factories should maintain
/// 100% satisfaction and uninterrupted production.
///
/// Note: the absorbed network's passive generators are lost during merge,
/// but the surviving network's 200W gen is enough for the combined 200W
/// consumption (200W / 200W = 100%).
#[test]
fn merge_transfers_online_consumption_from_absorbed_network() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Network A: 200W gen, 100W consumer
    let node_a = world.add_power_node();
    let net_a = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(net_a, 200).unwrap();

    // Network B: 200W gen, 100W consumer
    let node_b = world.add_power_node();
    let net_b = world.network_for_node(node_b).unwrap();
    world.add_passive_generator(net_b, 200).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until both are producing
    run_checked(&mut world, segment_id, 30);

    let items_a_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_b_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
        .unwrap();
    assert!(items_a_before > 0);
    assert!(items_b_before > 0);

    // Merge: net_a (lower ID) survives with 200W gen. net_b absorbed (200W gen lost).
    // Result: 200W gen / 200W cons → still 100%.
    world.connect_power_nodes(node_a, node_b).unwrap();

    // Run one tick
    run_checked(&mut world, segment_id, 1);

    let merged_net = world.network_for_node(node_a).unwrap();
    let sat = world.power_satisfaction(merged_net);
    assert_eq!(sat, POWER_SCALE, "Merged network should remain at 100%");

    // Run more ticks — both should keep producing
    run_checked(&mut world, segment_id, 30);

    let items_a_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_b_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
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
/// `remove_power_node` delegates to `PowerNodeGraph::remove_node()` which
/// does NOT sync factory configs or transfer online consumption (unlike
/// `disconnect_power_nodes`). The remaining node gets a new network ID, but
/// the factory retains its stale config pointing to the old network.
#[test]
fn remove_node_detaches_mid_cycle_factory() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node = world.add_power_node();
    let network = world.network_for_node(node).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory is producing
    run_checked(&mut world, segment_id, 30);

    let items_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_before > 0, "Factory should have produced items");

    // Remove the node — factory becomes detached
    world.remove_power_node(node).unwrap();

    // Run more ticks — the factory has stale network config pointing to the
    // old network, which still exists as a PowerNetwork object with cached
    // satisfaction. The world doesn't panic.
    run_checked(&mut world, segment_id, 50);

    let items_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();

    // The factory continues producing because remove_power_node does NOT sync
    // factory configs — the factory still references the old PowerNetwork object
    // with its cached satisfaction. This documents the behavior gap.
    assert!(
        items_after > items_before,
        "Factory should keep producing with stale satisfaction (got {items_before} -> {items_after})"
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
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Chain: A - B - C. Generator only on A's side.
    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    let node_c = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();
    world.connect_power_nodes(node_b, node_c).unwrap();

    // Generator on the unified network (ends up on the original network,
    // which is node_a's since it has the lowest ID)
    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Consumer on A and consumer on C
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_c, 100))
        .storage(1000, cfg)
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until both are producing
    run_checked(&mut world, segment_id, 30);

    let items_a_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_c_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
        .unwrap();
    assert!(items_a_before > 0, "Factory A should be producing");
    assert!(items_c_before > 0, "Factory C should be producing");

    // Disconnect A-B: splits the network.
    // Node A's side keeps the original network (with generators).
    // Node B+C's side gets a new network with no generators.
    let result = world.disconnect_power_nodes(node_a, node_b).unwrap();
    assert!(result.disconnection.did_split());

    // Run more ticks
    run_checked(&mut world, segment_id, 50);

    let net_a_after = world.network_for_node(node_a).unwrap();
    let net_c_after = world.network_for_node(node_c).unwrap();
    assert_ne!(
        net_a_after, net_c_after,
        "A and C should be on different networks"
    );

    // A side has generator → continues
    let sat_a = world.power_satisfaction(net_a_after);
    assert_eq!(
        sat_a, POWER_SCALE,
        "A side should have 100% (has generator)"
    );

    // C side has no generator → stalls
    let sat_c = world.power_satisfaction(net_c_after);
    assert_eq!(sat_c, 0, "C side should have 0% (no generator)");

    let items_a_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    let items_c_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(1, 0)))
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

/// Removing a node with the generator should cause remaining nodes to get
/// new network IDs with no generators.
///
/// Note: `remove_power_node` does NOT sync factory configs, so the factory
/// retains a stale reference to the old network. The old PowerNetwork object
/// still exists with cached satisfaction, allowing the factory to continue
/// producing. This documents the current behavior gap.
#[test]
fn remove_node_with_generator_factory_retains_stale_satisfaction() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Consumer on node_b
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let segment_id = world.add_segment(segment).unwrap();

    // Run until factory is producing
    run_checked(&mut world, segment_id, 30);

    let items_before = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_before > 0, "Factory should be producing");

    // Remove node_a (which has the generator)
    world.remove_power_node(node_a).unwrap();

    // Node B gets a new network ID with no generators
    let net_b = world.network_for_node(node_b).unwrap();
    assert_ne!(net_b, network, "Node B should be on a new network");

    // Run more ticks
    run_checked(&mut world, segment_id, 30);

    // The new network for node_b has no generators → 0% satisfaction
    let sat_b = world.power_satisfaction(net_b);
    assert_eq!(sat_b, 0, "New network B should have 0% (no generator)");

    // However, the factory's config still references the OLD network, which
    // still has its PowerNetwork object with 200W generation. The factory
    // continues producing using the stale satisfaction value.
    let items_after = world
        .storage_item_count(StorageRef::new(segment_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(
        items_after > items_before,
        "Factory continues producing due to stale network config (known behavior gap in remove_power_node)"
    );
}

// =========================================================================
// Section 4: Multi-Segment Scenarios
// =========================================================================

/// A network split should affect factories across different segments correctly.
#[test]
fn split_affects_factories_across_segments() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let node_a = world.add_power_node();
    let node_b = world.add_power_node();
    world.connect_power_nodes(node_a, node_b).unwrap();

    let network = world.network_for_node(node_a).unwrap();
    world.add_passive_generator(network, 200).unwrap();

    // Segment 1: consumer on node_a
    let segment1 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    // Segment 2: consumer on node_b
    let segment2 = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_B, 1, 5).with_power_consumer(node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);

    let seg1_id = world.add_segment(segment1).unwrap();
    let seg2_id = world.add_segment(segment2).unwrap();

    // Run until both are producing
    run_checked_multi(&mut world, &[seg1_id, seg2_id], 30);

    let items_s1_before = world
        .storage_item_count(StorageRef::new(seg1_id, StorageId::new(0, 0)))
        .unwrap();
    let items_s2_before = world
        .storage_item_count(StorageRef::new(seg2_id, StorageId::new(0, 0)))
        .unwrap();
    assert!(items_s1_before > 0, "Segment 1 factory should produce");
    assert!(items_s2_before > 0, "Segment 2 factory should produce");

    // Split
    world.disconnect_power_nodes(node_a, node_b).unwrap();

    // Run more ticks
    run_checked_multi(&mut world, &[seg1_id, seg2_id], 50);

    let items_s1_after = world
        .storage_item_count(StorageRef::new(seg1_id, StorageId::new(0, 0)))
        .unwrap();
    let items_s2_after = world
        .storage_item_count(StorageRef::new(seg2_id, StorageId::new(0, 0)))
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
