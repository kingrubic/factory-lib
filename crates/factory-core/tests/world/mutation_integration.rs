//! Integration tests for mutations applied through `Universe::commit_segment_batch`.
//!
//! These tests verify that belt topology mutations (extend, shrink) and
//! factory removal with combined power+fluid cleanup work correctly when
//! executed through the Universe API path rather than direct Segment access.

use super::super::common::{ITEM_A, ITEM_B, run_checked, with_segment};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::BeltEnd;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_spatial::SpatialSim;
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, FactoryId, FactoryRef, FluidType, ITEM_SIZE, StorageRef,
};

const WATER: FluidType = 1;

// =========================================================================
// Belt Extend / Shrink Through Universe
// =========================================================================

/// Extending a belt mid-simulation: disconnect the source end, extend, reconnect.
///
/// Source -> Belt -> Storage; disconnect back end, extend, reconnect, verify flow resumes.
#[test]
fn extend_belt_mid_simulation_preserves_flow() {
    use factory_core::world::mutation::ConnectionTarget;

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage = StorageRef::new(segment_id, factory_types::StorageId::new(0));
    let belt_id = BeltId::new(0);

    // Run 50 ticks — items flow to storage
    run_checked(&mut universe, &mut spatial, segment_id, 50);
    let items_before = universe.storage_item_count(storage).unwrap();
    assert!(items_before > 0, "items should flow to storage");

    {
        let mut batch = SegmentMutationBatch::new();
        batch.disconnect_belt_end(belt_id, BeltEnd::Back);
        // Disconnect back end (factory side), extend, then reconnect
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.connect_dangling_end(
            belt_id,
            BeltEnd::Back,
            ConnectionTarget::factory(FactoryId::new(0), 0),
        );
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Verify belt is longer
    let new_length = with_segment(&universe, segment_id, |seg| {
        seg.belts()[belt_id.idx()].length()
    });
    // Original was ITEM_SIZE (from SegmentBuilder default), now +2*ITEM_SIZE
    assert_eq!(
        new_length,
        ITEM_SIZE as BeltDistance * 3,
        "belt should be extended"
    );

    // Run 50 more ticks — items should continue flowing
    run_checked(&mut universe, &mut spatial, segment_id, 50);
    let items_after = universe.storage_item_count(storage).unwrap();
    assert!(
        items_after > items_before,
        "items should continue flowing after extend: before={items_before}, after={items_after}"
    );
}

/// Shrinking a belt mid-simulation displaces items but flow resumes.
///
/// Source -> long Belt -> Storage; shrink the belt, verify items continue.
#[test]
fn shrink_belt_mid_simulation_resumes_flow() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Use a longer belt so shrinking doesn't remove the whole thing
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .edge(
            factory_core::utils::builders::EdgeSpec::factory_to_storage(0, 0)
                .with_belt(ITEM_SIZE as BeltDistance * 6, ITEM_SIZE as BeltSpeed),
        )
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let storage = StorageRef::new(segment_id, factory_types::StorageId::new(0));
    let belt_id = BeltId::new(0);

    // Run 50 ticks — items flow to storage
    run_checked(&mut universe, &mut spatial, segment_id, 50);
    let items_before = universe.storage_item_count(storage).unwrap();
    assert!(items_before > 0, "items should flow to storage");

    // Shrink the belt from the back by 2 item slots
    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Verify belt is shorter
    let new_length = with_segment(&universe, segment_id, |seg| {
        seg.belts()[belt_id.idx()].length()
    });
    assert_eq!(
        new_length,
        ITEM_SIZE as BeltDistance * 4,
        "belt should be shrunk"
    );

    // Any displaced items are reported in belt_modifications
    // (they might be empty if no items were in the shrunk region)
    let _ = &commit.belt_modifications;

    // Run 100 more ticks — items should continue flowing
    run_checked(&mut universe, &mut spatial, segment_id, 100);
    let items_after = universe.storage_item_count(storage).unwrap();
    assert!(
        items_after > items_before,
        "items should continue flowing after shrink: before={items_before}, after={items_after}"
    );
}

// =========================================================================
// Factory Removal: Combined Power + Fluid Cleanup
// =========================================================================

/// Removing a factory with both power consumption and fluid consumption
/// correctly cleans up fluid network stats and the remaining factory
/// continues producing with both power and fluid.
#[test]
fn remove_factory_cleans_up_power_and_fluid() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let power_per_factory: u64 = 200;
    let tpc = 10;
    let vpc = 100;

    // Two factories, each with power AND fluid requirements
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, tpc)
                .with_power_consumer(power_node, power_per_factory)
                .with_fluid_input(WATER, vpc, 500),
        )
        .factory(
            FactoryBuilder::source(ITEM_B, 1, tpc)
                .with_power_consumer(power_node, power_per_factory)
                .with_fluid_input(WATER, vpc, 500),
        )
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let fluid_net = universe.add_fluid_network(segment_id).unwrap();
    universe.add_tank_capacity(fluid_net, 100_000).unwrap();
    universe.add_fluid_to_pool(fluid_net, 50_000).unwrap();
    universe
        .add_passive_production_to_network(fluid_net, 500)
        .unwrap();

    let f0 = FactoryRef::new(segment_id, FactoryId::new(0));
    let f1 = FactoryRef::new(segment_id, FactoryId::new(1));
    universe
        .attach_fluid_input_to_network(f0, 0, fluid_net)
        .unwrap();
    universe
        .attach_fluid_input_to_network(f1, 0, fluid_net)
        .unwrap();

    // Run until factories are online and producing
    for _ in 0..30 {
        spatial.tick(&mut universe);
    }

    // Snapshot fluid stats before removal
    let fluid_stats_before = universe.fluid_network_stats(fluid_net).unwrap();
    assert!(
        fluid_stats_before.consumption > 0,
        "should have fluid consumption from 2 factories"
    );

    // Verify both factories are producing
    let items_before_removal = universe
        .storage_item_count(StorageRef::new(
            segment_id,
            factory_types::StorageId::new(0),
        ))
        .unwrap();
    assert!(
        items_before_removal > 0,
        "factories should have produced items"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_factory(FactoryId::new(0));
        // Remove factory 0
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run a tick to process side effects
    spatial.tick(&mut universe);

    // Fluid consumption should decrease (one consumer removed)
    let fluid_stats_after = universe.fluid_network_stats(fluid_net).unwrap();
    assert!(
        fluid_stats_after.consumption < fluid_stats_before.consumption,
        "fluid consumption should decrease: before={}, after={}",
        fluid_stats_before.consumption,
        fluid_stats_after.consumption
    );

    // Remaining factory (factory 1) should continue producing with both power and fluid
    let items_before = universe
        .storage_item_count(StorageRef::new(
            segment_id,
            factory_types::StorageId::new(0),
        ))
        .unwrap();
    for _ in 0..50 {
        spatial.tick(&mut universe);
    }
    let items_after = universe
        .storage_item_count(StorageRef::new(
            segment_id,
            factory_types::StorageId::new(0),
        ))
        .unwrap();
    assert!(
        items_after > items_before,
        "remaining factory should continue producing: before={items_before}, after={items_after}"
    );
}

/// Removing a power-producing factory (fuel generator) correctly reports
/// capacity offline to the power network.
#[test]
fn remove_fuel_generator_reports_offline() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let power_network = universe.network_for_node(power_node).unwrap();
    // No passive generator — only the fuel generator supplies power

    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let generator_power: u64 = 500;

    // Factory 0: fuel generator (power producer, source factory)
    // Factory 1: consumer that depends on the generator
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(ITEM_A, 1, 10).with_power_producer(power_node, generator_power),
        )
        .factory(FactoryBuilder::source(ITEM_B, 1, 10).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run until the generator is online
    for _ in 0..30 {
        spatial.tick(&mut universe);
    }

    let stats_before = universe.network_stats(power_network).unwrap();
    assert!(
        stats_before.production > 0,
        "fuel generator should contribute production"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_factory(FactoryId::new(0));
        // Remove the fuel generator
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    spatial.tick(&mut universe);

    let stats_after = universe.network_stats(power_network).unwrap();
    assert!(
        stats_after.production < stats_before.production,
        "production should decrease after removing generator: before={}, after={}",
        stats_before.production,
        stats_after.production
    );
}
