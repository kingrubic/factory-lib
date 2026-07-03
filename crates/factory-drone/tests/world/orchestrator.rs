//! Integration tests for Universe orchestration.
//!
//! Tests Universe-level functionality:
//! - Segment execution with and without power
//! - Factory power stalls and wake behavior
//! - Segment mutation API
//! - Segment removal
//! - Power network query methods
//! - Drone logistics

use super::super::common::{add_linked_power_buffer, run_checked, run_checked_multi};
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::utils::WakeableArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{FactorySpec, SegmentMutationBatch, SlotBankSpec};
use factory_drone::SpatialSim;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FactoryId, ItemBatch, PowerNetworkId, PowerNodeId, SegmentId, SlotId,
    SlotLimitConfigId, TICK_NEVER,
};

// =========================================================================
// Universe execution tests
// =========================================================================

#[test]
fn world_runs_segment_without_power() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1))
        .build();

    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();
    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);

    // Check connection buffer for factory output
    let segment_lock = universe.segment(segment).unwrap();
    let segment = segment_lock.lock().unwrap();
    let fid = FactoryId::new(0);
    let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
    assert_eq!(
        segment
            .connection_buffers()
            .buffered_item_count(output_buffer_id),
        2
    );
}

#[test]
fn world_runs_segment_with_power() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap(); // 200 J per tick

    // Create a factory that requires power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world);

    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Generate power, start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);

    // Factory should have produced output (satisfaction = 100%)
    // Check connection buffer for factory output
    {
        let segment_lock = universe.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(output_buffer_id),
            2
        );
    }

    // Verify network satisfaction is 100% (production >= consumption)
    let power_network_id = universe.network_for_node(power_node).unwrap();
    assert_eq!(
        universe
            .world(power_network_id.world)
            .map(|w| w.power_satisfaction(power_network_id))
            .unwrap_or(0),
        factory_core::power::POWER_SCALE
    );
}

// =========================================================================
// Power stall and wake tests
// =========================================================================

#[test]
fn factory_stalls_without_power() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power node with NO generators
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Create a factory that requires power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world);

    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for 1 tick - no power, factory should stall
    spatial.tick(&mut universe);

    // Factory should NOT have produced output (stalled due to no power)
    // Check connection buffer for factory output
    {
        let segment_lock = universe.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(output_buffer_id),
            0
        );
    }
}

#[test]
fn factory_wakes_when_power_becomes_available() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power node with NO generators initially
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // Create a factory that requires power
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world);

    let fid = FactoryId::new(0);
    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Run for 1 tick - no power, factory should stall (satisfaction = 0)
    spatial.tick(&mut universe);

    // Helper to get output buffer item count
    let get_output_count = |universe: &Universe| -> u16 {
        let seg = universe.segment(segment).unwrap();
        let guard = seg.lock().unwrap();
        let buffer_ids = guard.factory_arrays().output_buffer_ids(fid);
        if let Some(&buf_id) = buffer_ids.first() {
            guard.connection_buffers().buffered_item_count(buf_id)
        } else {
            0
        }
    };

    // Factory should NOT have produced (no power)
    assert_eq!(get_output_count(&universe), 0);

    // Factory should be sleeping (no scheduled wake, waiting for power)
    assert!(
        universe
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .get_wake_at_tick(fid)
            == TICK_NEVER,
        "Factory should be sleeping when starved of power"
    );

    // Verify network satisfaction is 0% (no production)
    let power_network_id = universe.network_for_node(power_node).unwrap();
    assert_eq!(
        universe
            .world(power_network_id.world)
            .map(|w| w.power_satisfaction(power_network_id))
            .unwrap_or(0),
        0,
        "Network should have 0% satisfaction with no generators"
    );

    // Now add a generator to the power node
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks after power arrives:
    // Tick 2: Power available, factory wakes, starts cycle, remaining = 1
    // Tick 3: Complete cycle, emit output
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);

    // Factory should have produced output (power arrived, factory woke)
    assert_eq!(
        get_output_count(&universe),
        2,
        "Factory should produce after power becomes available"
    );

    // Verify network satisfaction is now 100%
    assert_eq!(
        universe
            .world(power_network_id.world)
            .map(|w| w.power_satisfaction(power_network_id))
            .unwrap_or(0),
        factory_core::power::POWER_SCALE,
        "Network should have 100% satisfaction with generator"
    );
}

// =========================================================================
// Segment mutation tests
// =========================================================================

#[test]
fn mutate_segment_adds_factory() {
    use factory_core::world::mutation::SegmentMutationBatch;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let segment = SegmentBuilder::new().build();
    let segment = universe.add_segment(world, segment).unwrap();

    // Initially empty
    assert_eq!(
        universe
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .len(),
        0
    );

    // Add a factory via mutation API (source factory: no inputs, produces
    // item_type 1, quantity 2, ticks_per_cycle = 7).
    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            7,
            1,
            1,
            SlotLimitConfigId(0),
        ));
        universe.commit_segment_batch(segment, batch)
    };

    let commit = result
        .expect("segment ID should resolve")
        .expect("commit should succeed");
    drop(commit);

    // Verify the committed factory matches what we asked for: count, recipe
    // outputs, and ticks_per_cycle. A previous version of this test only
    // asserted result.is_ok() and len()==1, which would silently pass even
    // if the mutation pipeline applied the wrong recipe.
    let segment_lock = universe.segment(segment).unwrap();
    let segment_guard = segment_lock.lock().unwrap();
    let arrays = segment_guard.factory_arrays();
    assert_eq!(arrays.len(), 1, "Segment should hold exactly one factory");

    let factory_id = FactoryId::new(0);
    assert_eq!(
        arrays.ticks_per_cycle(factory_id),
        7,
        "Committed factory should have the requested ticks_per_cycle"
    );
    let config = arrays
        .config(factory_id)
        .expect("Factory should have a config");
    let recipe = config
        .recipe
        .as_ref()
        .expect("Factory should have a recipe");
    assert!(
        recipe.input_requirements.is_empty(),
        "Source factory should have no input requirements, got {:?}",
        recipe.input_requirements
    );
    assert_eq!(
        recipe.output_products.len(),
        1,
        "Source factory should have one output product"
    );
    assert_eq!(recipe.output_products[0].item_type, 1);
    assert_eq!(recipe.output_products[0].quantity, 2);
}

#[test]
fn mutate_segment_invalid_id_returns_none() {
    use factory_core::world::mutation::SegmentMutationBatch;
    let mut universe = Universe::new();
    let _world = universe.add_world(factory_spatial::WorldCoords::default());
    // Try to mutate a non-existent segment
    let result = {
        let batch = SegmentMutationBatch::new();

        universe.commit_segment_batch(SegmentId::new(999, 0), batch)
    };

    assert!(result.is_none());
}

/// Asserts that pending → real id resolution works after
/// `commit_segment_batch`: builds a small batch (single factory),
/// commits it, and resolves the `PendingFactoryId` returned by
/// `add_factory` to the real `FactoryId` through `commit.factory(p)`.
/// Companion to `mutate_segment_adds_factory`, which exercises the
/// same path without the pending-id lookup.
#[test]
fn commit_segment_batch_matches_closure_form() {
    use factory_core::world::mutation::SegmentMutationBatch;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let segment = SegmentBuilder::new().build();
    let segment = universe.add_segment(world, segment).unwrap();

    // Build a batch outside the segment lock — the whole point of the
    // imperative API.
    let mut batch = SegmentMutationBatch::new();
    let pending_factory = batch.add_factory(FactorySpec::simple(
        vec![],
        vec![ItemBatch {
            item_type: 1,
            quantity: 2,
        }],
        7,
        1,
        1,
        SlotLimitConfigId(0),
    ));

    let commit = universe
        .commit_segment_batch(segment, batch)
        .expect("segment ID should resolve")
        .expect("commit should succeed");

    // Pending → real ID resolves through the position-indexed Vec.
    let real_factory = commit
        .factory(pending_factory)
        .expect("AddFactory at position 0 populates added_factories[0]");

    // Same observable segment state as `mutate_segment_adds_factory`
    // above: one factory with the requested ticks_per_cycle and recipe.
    let segment_lock = universe.segment(segment).unwrap();
    let segment_guard = segment_lock.lock().unwrap();
    let arrays = segment_guard.factory_arrays();
    assert_eq!(arrays.len(), 1);
    assert_eq!(arrays.ticks_per_cycle(real_factory), 7);
    let config = arrays.config(real_factory).expect("config present");
    let recipe = config.recipe.as_ref().expect("recipe present");
    assert!(recipe.input_requirements.is_empty());
    assert_eq!(recipe.output_products.len(), 1);
    assert_eq!(recipe.output_products[0].item_type, 1);
    assert_eq!(recipe.output_products[0].quantity, 2);
}

/// `commit_segment_batch` returns `None` for an unknown segment.
#[test]
fn commit_segment_batch_invalid_id_returns_none() {
    use factory_core::world::mutation::SegmentMutationBatch;

    let mut universe = Universe::new();
    let _world = universe.add_world(factory_spatial::WorldCoords::default());
    let result = universe.commit_segment_batch(SegmentId::new(999, 0), SegmentMutationBatch::new());

    assert!(result.is_none());
}

// =========================================================================
// Segment removal tests
// =========================================================================

#[test]
fn remove_segment_removes_from_world() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1))
        .build();
    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Verify factory exists
    assert_eq!(
        universe
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .len(),
        1
    );

    // Remove segment
    assert!(spatial.remove_segment(&mut universe, segment));

    // Segment should no longer exist
    assert!(universe.segment(segment).is_none());
    assert!(!universe.has_segment(segment));
}

#[test]
fn remove_segment_invalid_id_returns_none() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial::WorldCoords::default());
    assert!(!spatial.remove_segment(&mut universe, SegmentId::new(999, 0)));
}

#[test]
fn remove_segment_unregisters_power_consumers() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Create segment with powered factory
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 2, 1).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world);
    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    spatial.tick(&mut universe);
    spatial.tick(&mut universe);

    // Factory should have produced (power available)
    // Check connection buffer for factory output
    {
        let segment_lock = universe.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(output_buffer_id),
            2
        );
    }

    // Remove segment
    spatial.remove_segment(&mut universe, segment);

    // Universe should still run without crashing
    spatial.tick(&mut universe);
}

// =========================================================================
// Power network query tests
// =========================================================================

#[test]
fn world_power_network_query_methods() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Run one tick to update satisfaction
    spatial.tick(&mut universe);

    // Test query methods
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(300)
    );
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.consumption(network_id)),
        Some(0)
    );
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.capacity(network_id)),
        Some(300)
    );
    assert_eq!(
        universe
            .world(network_id.world)
            .map(|w| w.power_satisfaction(network_id))
            .unwrap_or(0),
        factory_core::power::POWER_SCALE
    );
}

#[test]
fn world_add_remove_passive_generator() {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create a power node (automatically creates a singleton network)
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe.network_for_node(power_node).unwrap();

    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(0)
    );

    // Add a generator via Universe method
    let gen1 = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(500);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(gen1, power_node)
        .unwrap();
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(500)
    );

    // Add another
    let gen2 = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(500);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(gen2, power_node)
        .unwrap();
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(1000)
    );

    // Remove one
    universe
        .world_mut(world)
        .unwrap()
        .remove_passive_generator(gen1)
        .unwrap();
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(500)
    );

    // Remove the other
    universe
        .world_mut(world)
        .unwrap()
        .remove_passive_generator(gen2)
        .unwrap();
    assert_eq!(
        universe
            .world(network_id.world)
            .and_then(|w| w.production(network_id)),
        Some(0)
    );

    // Try on non-existent node
    let fake_node = factory_types::PowerNodeRef::new(world, PowerNodeId(9999));
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    assert!(
        universe
            .world_mut(fake_node.world)
            .unwrap()
            .attach_passive_generator(_gen, fake_node)
            .is_err()
    );
}

#[test]
fn network_stats_returns_bundled_statistics() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(200);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    let consumer = universe.world_mut(world).unwrap().add_passive_consumer(50);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_consumer(consumer, power_node)
        .unwrap();

    // Run one tick to update satisfaction
    spatial.tick(&mut universe);

    let stats = universe
        .network_stats(network_id)
        .expect("network should exist");

    assert_eq!(stats.production, 300);
    assert_eq!(stats.consumption, 50);
    assert_eq!(stats.capacity, 300);
    assert_eq!(stats.satisfaction, POWER_SCALE); // 300 >= 50, so full satisfaction
    assert!(stats.is_full_power());
    assert_eq!(stats.surplus(), 250);
    assert_eq!(stats.deficit(), 0);
}

#[test]
fn network_stats_returns_none_for_missing_network() {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let fake_network = factory_types::PowerNetworkRef::new(world, PowerNetworkId(9999));

    assert!(universe.network_stats(fake_network).is_none());
}

#[test]
fn power_node_stats_looks_up_network() {
    use factory_core::power::POWER_SCALE;

    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Add a power node (this creates a singleton network)
    let node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    // The singleton network starts with 0 production/consumption = 0% satisfaction
    // (empty networks return 0% to distinguish "has power" from "just infrastructure")
    let stats = universe
        .world(node_id.world)
        .and_then(|w| w.power_node_stats(node_id))
        .expect("node should have a network");

    assert_eq!(stats.satisfaction, 0);
    assert!(!stats.is_full_power());

    // Add a generator to the node's network
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(500);
    universe
        .world_mut(node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, node_id)
        .unwrap();
    // Run one tick to update satisfaction
    spatial.tick(&mut universe);

    let stats = universe
        .world(node_id.world)
        .and_then(|w| w.power_node_stats(node_id))
        .unwrap();
    assert_eq!(stats.production, 500);
    assert_eq!(stats.capacity, 500);
    assert_eq!(stats.satisfaction, POWER_SCALE); // Has production, no consumption = 100%
}

#[test]
fn power_node_stats_returns_none_for_missing_node() {
    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let fake_node = factory_types::PowerNodeRef::new(world, PowerNodeId(9999));

    assert!(
        universe
            .world(fake_node.world)
            .and_then(|w| w.power_node_stats(fake_node))
            .is_none()
    );
}

#[test]
fn factory_builder_with_power_consumer() {
    use factory_types::PowerRole;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let node_ref = factory_types::PowerNodeRef::new(world, PowerNodeId(42));
    let builder =
        FactoryBuilder::processor(vec![(1, 2)], vec![(2, 1)], 10).with_power_consumer(node_ref, 50);

    // Check builder fields
    assert_eq!(builder.power_node_id, Some(node_ref.local));
    assert_eq!(builder.power_role, PowerRole::consumer(50));

    // Check that to_mutation_spec includes power_node_id
    let spec = builder.to_mutation_spec();
    assert_eq!(spec.power_node_id, Some(node_ref.local));
    assert_eq!(spec.power_role, PowerRole::consumer(50));
}

// =========================================================================
// Drone logistics tests
// =========================================================================

#[test]
fn drone_logistics_end_to_end() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Create drone network
    let _drone_network_id = spatial.add_drone_network();

    // Create segment with ID 0
    let segment = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();
    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Create supplier station at origin with items (using segment-local API)
    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(1, 100, false)],
        SlotLimitConfigId(0),
    );
    let supplier_global_id = {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: supplier_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(1),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(&mut universe, segment, batch)
            .unwrap()
            .unwrap();
        let local = result.slot_bank(pending).unwrap();
        factory_types::SlotBankRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };
    // #191: charged trip-energy buffer (distance-50 round trips cost 200).
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        segment,
        supplier_global_id.local,
        1000,
        1000,
    );

    // Add items to supplier
    super::super::common::slot_add_items_via_queue(
        &mut universe,
        supplier_global_id,
        SlotId(0),
        50,
    );

    // Create demander station at (30, 40) - distance 50
    let demander_config =
        SlotBankConfig::new(vec![SlotConfig::demand(1, 100)], SlotLimitConfigId(0));
    let demander_global_id = {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: demander_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(30, 40),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(1),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(&mut universe, segment, batch)
            .unwrap()
            .unwrap();
        let local = result.slot_bank(pending).unwrap();
        factory_types::SlotBankRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };
    // #191: the demander pays for its PULL flights' trip energy.
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        segment,
        demander_global_id.local,
        1000,
        1000,
    );

    // Initial state: demander has no items
    assert_eq!(
        universe
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .port_state()
            .slot_banks()
            .slot_state_item_count(demander_global_id.local.0 as usize, 0)
            .unwrap(),
        0
    );

    // Run universe for enough ticks to allow:
    // - Power distribution to stations
    // - Capacity broadcast (every 10 ticks)
    // - Trip scheduling (demander pulls from supplier via network)
    // - Flight there and back (distance 50: 30 + ceil(50*0.1) = 35 ticks one-way)
    run_checked(&mut universe, &mut spatial, segment, 100);

    // Demander should have received items
    let demander_items = universe
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_state_item_count(demander_global_id.local.0 as usize, 0)
        .unwrap();
    assert!(
        demander_items > 0,
        "Demander should have received items via drone, but has {}",
        demander_items
    );

    // Supplier should have fewer items
    let supplier_items = universe
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_state_item_count(supplier_global_id.local.0 as usize, 0)
        .unwrap();
    assert!(
        supplier_items < 50,
        "Supplier should have fewer items after shipping, but has {}",
        supplier_items
    );
}

#[test]
fn segment_local_capacity_broadcasting() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    // Create power via node-based API
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Create drone network
    let _drone_network_id = spatial.add_drone_network();

    // Create two segments (simulating parallel segments)
    let segment_0 = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();
    let segment_0_id = spatial
        .add_segment(&mut universe, world, segment_0)
        .unwrap();

    let segment_1 = SegmentBuilder::new().with_id(SegmentId::new(1, 0)).build();
    let segment_1_id = spatial
        .add_segment(&mut universe, world, segment_1)
        .unwrap();

    // Add a supplier station to segment 0 using segment-local API
    let item_type = 42;
    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(item_type, 100, false)],
        SlotLimitConfigId(0),
    );

    // Add station via the spatial-aware paired commit
    let supplier_global_id = {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: supplier_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(10, 20),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(&mut universe, segment_0_id, batch)
            .unwrap()
            .unwrap();
        let local = result.slot_bank(pending).unwrap();
        factory_types::SlotBankRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };

    // Add some items to the supplier slot
    super::super::common::slot_add_items_via_queue(
        &mut universe,
        supplier_global_id,
        SlotId(0),
        50,
    );

    // The per-segment cache is partitioned by network, so a segment
    // only receives broadcasts for networks it has a LIVE MEMBER station on.
    // Give segment 1 a net-0 demander so it receives net-0 broadcasts — but
    // for a DIFFERENT item (`item_type + 1`, unsupplied) so no flight ever
    // dispatches and the supplier's advertised capacity stays 50.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::demand(item_type + 1, 50)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(50, 50),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });
        spatial
            .commit_segment_batch_paired(&mut universe, segment_1_id, batch)
            .unwrap()
            .unwrap();
    }

    // Verify initial state: segment 1's cache should be empty
    assert!(
        spatial
            .segment_spatial(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_queues()
            // Per-network sub-caches — empty = no supplier in any.
            .supplier_caches()
            .values()
            .all(|c| c.is_empty()),
        "Segment 1 cache should be empty initially"
    );

    // Run universe for enough ticks to trigger capacity broadcast
    // (broadcast happens every CAPACITY_BROADCAST_INTERVAL ticks)
    run_checked_multi(
        &mut universe,
        &mut spatial,
        &[segment_0_id, segment_1_id],
        15,
    );

    // Now segment 1's cache should have the supplier's capacity. Segment 1
    // is a net-0 demander, so the broadcast populates its net-0
    // sub-cache.
    let segment_1_lock = spatial.segment_spatial(segment_1_id).unwrap();
    let segment_1_guard = segment_1_lock.lock().unwrap();
    let cache = segment_1_guard
        .drone_queues()
        .supplier_cache(DroneNetworkId(0))
        .expect("segment 1's net-0 sub-cache exists after the broadcast");

    // Try to find the supplier in segment 1's cache. The
    // construction-static coords live in a per-network registry the
    // scheduler joins in at match time; build the equivalent here from the
    // supplier's known coords (the station was added at at_origin(10, 20)).
    let demander_coords = GlobalPosition::at_origin(50, 50);
    let registry: std::collections::BTreeMap<factory_types::SlotBankRef, GlobalPosition> =
        std::iter::once((supplier_global_id, GlobalPosition::at_origin(10, 20))).collect();
    let found = cache.find_supplier(item_type, 1, demander_coords, &registry);

    assert!(
        found.is_some(),
        "Segment 1's cache should contain supplier from segment 0"
    );

    let candidate = found.unwrap();
    assert_eq!(
        candidate.station.segment,
        SegmentId::new(0, 0),
        "Supplier should be from segment 0"
    );
    assert_eq!(
        candidate.station.local, supplier_global_id.local,
        "Should find the correct supplier"
    );
    assert_eq!(candidate.slot, SlotId(0));
    assert_eq!(
        candidate.available, 50,
        "Cached capacity should match supplier items"
    );
}

// =========================================================================
// Multi-world tests
//
// These cover the runtime that multi-world `CompositionDriver::run` enables:
// - per-world segment-id allocation (regression for the pre-fix collision)
// - independent power phase per world
// - cross-world isolation under starvation
// - cross-world connection rejection
// =========================================================================

use factory_core::power::PowerNodeError;
use factory_spatial::WorldCoords;
use factory_types::{PowerNetworkRef, PowerNodeRef};

use super::super::common::add_power_network_in;

/// Helper: build a powered source factory for a specific world. The factory
/// produces 2 of `item_type` per cycle and consumes `consumer_power` per tick.
fn powered_source_segment(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    world_id: factory_types::WorldId,
    item_type: factory_types::ItemType,
    power_node: PowerNodeRef,
    consumer_power: u64,
) -> SegmentId {
    assert_eq!(
        power_node.world, world_id,
        "node must belong to target world"
    );
    let segment = SegmentBuilder::new()
        .factory(
            FactoryBuilder::source(item_type, 2, 1).with_power_consumer(power_node, consumer_power),
        )
        .build();
    spatial
        .add_segment(universe, world_id, segment)
        .expect("add_segment should succeed")
}

fn factory_output_count(universe: &Universe, segment_id: SegmentId) -> u16 {
    let seg = universe.segment(segment_id).unwrap();
    let guard = seg.lock().unwrap();
    let buf = guard.factory_arrays().output_buffer_ids(FactoryId::new(0))[0];
    guard.connection_buffers().buffered_item_count(buf)
}

/// Segments minted via `add_segment` get
/// universe-unique IDs, even when added to different worlds. If the
/// counter were per-world, two
/// worlds' first calls would both mint `SegmentId(0, 0)`, silently
/// corrupting `segment_to_world`.
#[test]
fn segment_ids_are_universe_unique_across_worlds() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let world_a = world;
    let world_b = universe.add_world(WorldCoords::default());

    let seg_a = spatial
        .add_segment(&mut universe, world_a, SegmentBuilder::new().build())
        .expect("add to world A");
    let seg_b = spatial
        .add_segment(&mut universe, world_b, SegmentBuilder::new().build())
        .expect("add to world B");

    assert_ne!(
        seg_a, seg_b,
        "segments in different worlds must get distinct IDs"
    );
    assert!(universe.has_segment(seg_a));
    assert!(universe.has_segment(seg_b));
    assert_eq!(universe.world_for_segment(seg_a), Some(world_a));
    assert_eq!(universe.world_for_segment(seg_b), Some(world_b));
}

/// A freshly-constructed `Universe` has no worlds.
/// Callers materialize them explicitly via [`Universe::add_world`]; there
/// is no implicit default.
#[test]
fn universe_new_creates_empty() {
    let universe = Universe::new();
    assert_eq!(universe.world_count(), 0);
    assert_eq!(universe.segment_count(), 0);
}

/// Two worlds, each with its own power node + generator + powered source
/// factory. After 5 ticks each factory should have produced output
/// independently.
#[test]
fn two_worlds_run_basic() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let world_a = world;
    let world_b = universe.add_world(WorldCoords::default());

    let (node_a, _net_a) = add_power_network_in(&mut universe, world_a, 1000);
    let (node_b, _net_b) = add_power_network_in(&mut universe, world_b, 1000);

    let seg_a = powered_source_segment(&mut universe, &mut spatial, world_a, 1, node_a, 100);
    let seg_b = powered_source_segment(&mut universe, &mut spatial, world_b, 2, node_b, 100);

    for _ in 0..5 {
        spatial.tick(&mut universe);
    }

    assert!(
        factory_output_count(&universe, seg_a) > 0,
        "world A factory should produce output"
    );
    assert!(
        factory_output_count(&universe, seg_b) > 0,
        "world B factory should produce output"
    );
}

/// Cross-world isolation: starving world A's network must not affect
/// world B's network. Catches per-world `PowerNetworkId` collisions —
/// without per-world routing, both worlds would allocate network id 0
/// and world B's factory would see world A's starved satisfaction.
#[test]
fn two_worlds_isolation_under_starvation() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let world_a = world;
    let world_b = universe.add_world(WorldCoords::default());

    // World A: power node, NO generator → 0% satisfaction.
    let node_a = {
        let __w = world_a;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let net_a = universe.network_for_node(node_a).unwrap();

    // World B: power node + generator → 100% satisfaction.
    let (node_b, net_b) = add_power_network_in(&mut universe, world_b, 1000);

    let seg_a = powered_source_segment(&mut universe, &mut spatial, world_a, 1, node_a, 100);
    let seg_b = powered_source_segment(&mut universe, &mut spatial, world_b, 2, node_b, 100);

    for _ in 0..5 {
        spatial.tick(&mut universe);
    }

    assert_eq!(
        universe
            .world(net_a.world)
            .map(|w| w.power_satisfaction(net_a))
            .unwrap_or(0),
        0,
        "world A network should be fully starved"
    );
    assert_eq!(
        universe
            .world(net_b.world)
            .map(|w| w.power_satisfaction(net_b))
            .unwrap_or(0),
        factory_core::power::POWER_SCALE,
        "world B network should be 100% satisfied"
    );

    assert_eq!(
        factory_output_count(&universe, seg_a),
        0,
        "world A factory must stall (no power)"
    );
    assert!(
        factory_output_count(&universe, seg_b) > 0,
        "world B factory must produce despite world A starvation"
    );
}

/// Multi-world determinism across thread counts. Builds the same two-world
/// layout twice (1 worker vs 4 workers) and compares per-world per-segment
/// factory output every tick. Complements
/// `world_state_hash_per_world_determinism` in `tests/world/snapshot.rs`,
/// which compares per-world hashes for the same scenario — keep both
/// because output counts catch divergences a hash collision could mask.
#[test]
fn two_worlds_determinism_threads() {
    fn build(thread_count: usize) -> (Universe, SpatialSim, SegmentId, SegmentId) {
        let mut universe = Universe::new_with_threads(thread_count);
        let mut spatial = SpatialSim::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let world_a = world;
        let world_b = universe.add_world(WorldCoords::default());
        let (node_a, _) = add_power_network_in(&mut universe, world_a, 1000);
        let (node_b, _) = add_power_network_in(&mut universe, world_b, 1000);
        let seg_a = powered_source_segment(&mut universe, &mut spatial, world_a, 1, node_a, 100);
        let seg_b = powered_source_segment(&mut universe, &mut spatial, world_b, 2, node_b, 100);
        (universe, spatial, seg_a, seg_b)
    }

    let (mut seq, mut seq_s, seq_a, seq_b) = build(1);
    let (mut par, mut par_s, par_a, par_b) = build(4);
    assert_eq!(seq_a, par_a);
    assert_eq!(seq_b, par_b);

    for tick in 0..20 {
        seq_s.tick(&mut seq);
        par_s.tick(&mut par);
        let so_a = factory_output_count(&seq, seq_a);
        let po_a = factory_output_count(&par, par_a);
        let so_b = factory_output_count(&seq, seq_b);
        let po_b = factory_output_count(&par, par_b);
        assert_eq!(so_a, po_a, "world A diverged at tick {tick}");
        assert_eq!(so_b, po_b, "world B diverged at tick {tick}");
    }
}

/// `add_world` plus `add_segment` should set up `segment_to_world` and
/// `segment(...)` resolution correctly.
#[test]
fn add_world_then_segment_lookup() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let new_world = universe.add_world(WorldCoords::default());
    let seg = spatial
        .add_segment(&mut universe, new_world, SegmentBuilder::new().build())
        .expect("add_segment should succeed");
    assert_eq!(universe.world_for_segment(seg), Some(new_world));
    assert!(universe.segment(seg).is_some(), "segment lookup must work");
}

/// Connecting two power nodes that belong to different worlds is rejected
/// with `CrossWorldConnection`. The world-local power-network invariant is
/// "Cross-World power connections are a type error" — we encode it at
/// runtime via `PowerNodeRef`.
#[test]
fn cross_world_power_connect_errors() {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let world_a = world;
    let world_b = universe.add_world(WorldCoords::default());
    let node_a = {
        let __w = world_a;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let node_b = {
        let __w = world_b;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };

    let err = universe
        .world_mut(node_a.world)
        .unwrap()
        .connect_power_nodes(node_a, node_b)
        .expect_err("cross-world connection must be rejected");
    let _ref = PowerNetworkRef::new(world_a, factory_types::PowerNetworkId(0));
    match err {
        PowerNodeError::CrossWorldConnection { a, b } => {
            assert_eq!(a, world_a);
            assert_eq!(b, world_b);
        }
        other => panic!("expected CrossWorldConnection, got {other:?}"),
    }
}

// =========================================================================
// Client-mirror universe (drone scheduler off)
// =========================================================================

/// A `SpatialSim` built via `SpatialSim::new_client_mirror()` is in
/// client-mirror mode, which gates the drone-network scheduler off in
/// `SpatialSim::tick` (the client-mirror mode
/// lives entirely on `SpatialSim`; `Universe` is mode-agnostic, so
/// `Universe::new_client()` is functionally identical to
/// `Universe::new()`). The segment-side pre-phase, parallel ticks, and
/// post-phase work all run normally — only the scheduler step is
/// skipped — so the returned `NetworkOutputs` carries empty
/// target-segment Vecs even when a network and a station are present.
///
/// This is the load-bearing observation that lets the client trust
/// `ServerTick.drone_outputs` as the only path drone messages enter
/// its segment queues (`docs/claude/drone-subsystem.md` §2).
#[test]
fn client_universe_run_is_no_op_for_drone_networks() {
    let mut universe = Universe::new_client();
    let mut spatial = SpatialSim::new_client_mirror();
    assert!(
        spatial.is_client_mirror(),
        "SpatialSim::new_client_mirror() must set client-mirror mode"
    );
    let world = universe.add_world(WorldCoords::default());
    // A drone network present so the scheduler-loop branch is reachable
    // — the gate must skip it regardless.
    let _net = spatial.add_drone_network();
    let seg = SegmentBuilder::new().build_for_world(&universe, world);
    let _seg_id = spatial
        .add_segment(&mut universe, world, seg)
        .expect("add_segment must succeed");

    // First tick exercises the gated path.
    let outputs = spatial.tick(&mut universe);
    assert!(
        outputs.flights.is_empty(),
        "client mode must produce no flights (got {})",
        outputs.flights.len()
    );
    assert!(
        outputs.demand_expirations.is_empty(),
        "client mode must produce no demand expirations"
    );

    // Server-mode counterpart: same setup, scheduler runs (outputs may
    // be empty too because there's no demand pressure, but the gate
    // is at least reached). Spot-check that the SpatialSim mode differs.
    let mut server_universe = Universe::new_sequential();
    let server_spatial = SpatialSim::new();
    let _ = server_universe.add_world(WorldCoords::default());
    assert!(
        !server_spatial.is_client_mirror(),
        "SpatialSim::new() must default to server mode"
    );
}

// =========================================================================
// Regression tests for the C1 (tick replay) + C2/C3 (cleanup → DemandExpired)
// + per-client filter behavior.
// =========================================================================

/// Sets up a single-segment server-mode universe with a supplier and
/// a demander station on a shared drone network. Returns the universe,
/// segment id, and the two `StationRef`s.
///
/// Used by the supplier-removal regression tests below. The two stations
/// share one segment so the safety-net trigger (`DEMAND_REQUEST_TIMEOUT`
/// in `generate_demand_requests` on the demander segment) fires inside
/// the same CompositionDriver::run loop the cleanup runs in.
fn setup_supplier_demander() -> (
    Universe,
    SpatialSim,
    SegmentId,
    factory_types::SlotBankRef,
    factory_types::SlotBankRef,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let gen_id = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(gen_id, power_node)
        .unwrap();

    let _drone_net = spatial.add_drone_network();

    let segment = SegmentBuilder::new().with_id(SegmentId::new(0, 0)).build();
    let segment = spatial.add_segment(&mut universe, world, segment).unwrap();

    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(1, 100, false)],
        SlotLimitConfigId(0),
    );
    let supplier_ref = {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: supplier_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(&mut universe, segment, batch)
            .unwrap()
            .unwrap();
        let local = result.slot_bank(pending).unwrap();
        factory_types::SlotBankRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };
    super::super::common::slot_add_items_via_queue(&mut universe, supplier_ref, SlotId(0), 50);
    // #191: charged trip-energy buffers for both stations (distance-50
    // round trips cost 200; the removal-regression tests need a flight
    // to actually dispatch).
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        segment,
        supplier_ref.local,
        1000,
        1000,
    );

    let demander_config =
        SlotBankConfig::new(vec![SlotConfig::demand(1, 100)], SlotLimitConfigId(0));
    let demander_ref = {
        let mut batch = SegmentMutationBatch::new();
        let pending = batch.add_slot_bank(SlotBankSpec {
            config: demander_config,
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(30, 40),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(1),
                global_drones: DroneModeConfig::default(),
            },
        });
        let result = spatial
            .commit_segment_batch_paired(&mut universe, segment, batch)
            .unwrap()
            .unwrap();
        let local = result.slot_bank(pending).unwrap();
        factory_types::SlotBankRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        segment,
        demander_ref.local,
        1000,
        1000,
    );

    (universe, spatial, segment, supplier_ref, demander_ref)
}

/// Supplier-removal mid-flight must release the
/// demander's reservation via the cancel lane so the
/// safety-net `debug_assert!(false)` in
/// `generate_demand_requests`'s `DEMAND_REQUEST_TIMEOUT` sweep
/// never trips.
///
/// If the cleanup failed to release the segment-side reservation, the
/// demander's `pending_requests` entry would stay live until the
/// 200-tick safety-net hit, panicking under `--features sanity-check`.
///
/// The cleanup composes a cancel carrying the demander's
/// segment; it is queued into
/// `pending_demand_expired_applies` keyed by `apply_at_tick`, and
/// `apply_due_demand_expirations` clears the reservation before the
/// safety-net threshold.
#[test]
fn supplier_removal_releases_demander_reservation_no_panic() {
    let (mut universe, mut spatial, segment, supplier_ref, demander_ref) =
        setup_supplier_demander();

    // Run enough ticks to dispatch a flight from supplier to demander
    // (capacity broadcast + scheduling + dispatch). The flight needs
    // travel_ticks to complete, but we only care that a pending_request
    // exists on the demander side for the supplier to be in-flight to.
    for _ in 0..30 {
        let _ = spatial.tick(&mut universe);
    }

    // Confirm the demander has a pending_request — if not, the test
    // setup didn't trigger a dispatch and the rest is meaningless.
    let pending_count_before = {
        let arc = spatial.segment_spatial(segment).unwrap();
        let seg = arc.lock().unwrap();
        seg.pending_requests().len()
    };
    assert!(
        pending_count_before > 0,
        "test setup should produce a pending request on the demander side; got 0",
    );

    // Remove the supplier mid-flight via the spatial-aware paired commit
    // — which drives core's commit (running `apply_commit_side_effects`
    // AFTER the segment commit, dispatching
    // `cleanup_drone_network_for_removed_station` for the tombstoned
    // station). The segment-only `begin_mutation` / `commit_default`
    // path skips side-effects, so without this the network cleanup never
    // runs and the bug doesn't reproduce.
    let mut batch = factory_core::world::SegmentMutationBatch::new();
    batch.remove_slot_bank(supplier_ref.local);
    spatial
        .commit_segment_batch_paired(&mut universe, segment, batch)
        .expect("segment must exist")
        .expect("commit must succeed");
    let _ = spatial.tick(&mut universe);

    // Run well past DEMAND_REQUEST_TIMEOUT (256 ticks) to confirm
    // the safety-net `debug_assert!(false)` doesn't trip.
    for _ in 0..(factory_drone::policy::DEMAND_REQUEST_TIMEOUT as usize + 64) {
        let _ = spatial.tick(&mut universe);
    }

    // Demander's `pending_requests` should be drained — either by the
    // cleanup-emitted cancel (the design) or by some legitimate
    // delivery path. Either way, no entry older than DEMAND_REQUEST_TIMEOUT
    // should remain.
    let pending_count_after = {
        let arc = spatial.segment_spatial(segment).unwrap();
        let seg = arc.lock().unwrap();
        seg.pending_requests().len()
    };
    assert_eq!(
        pending_count_after, 0,
        "demander's pending_requests should be cleared after supplier removal",
    );

    // Demander station must still be alive (we didn't remove it).
    let arc = universe.segment(segment).unwrap();
    let seg = arc.lock().unwrap();
    assert!(
        seg.port_state()
            .slot_banks()
            .slot_bank(demander_ref.local)
            .is_some(),
        "demander station must remain alive after supplier removal",
    );
}

/// C2 regression — owner-survives, mid-Outbound from-removed flights
/// convert to Returning and the legitimate Return event decrements
/// the owner's `in_flight` counter. Pre-fix, a `RequestCancelled`
/// envelope routed to the owner segment caused the client to drop
/// the matching Return event, leaking the in-flight count. With
/// the post-1.6 disposition matrix, `Converted` drops Pickup/
/// Delivery/Return and re-queues a Return at `new_return_tick`; the
/// re-queued Return decrements `in_flight_*_drones` on both sides.
///
/// Server-only test (single Universe). The C2 bug was server-and-client
/// divergence; with the apply-at-tick discipline the re-queued Return
/// fires identically on server and client.
#[test]
fn supplier_removal_drone_return_decrements_owner_in_flight() {
    let (mut universe, mut spatial, segment, supplier_ref, demander_ref) =
        setup_supplier_demander();

    // Get to a state where a flight is in progress.
    for _ in 0..30 {
        let _ = spatial.tick(&mut universe);
    }

    // Snapshot the demander's drone counts BEFORE removal. The
    // demander is the owner in the PULL setup (demander has 1 drone,
    // supplier has 2 drones; demander dispatches via PULL).
    let in_flight_before = spatial
        .with_segment_spatial(segment, |s| {
            s.station_index()
                .in_flight_drones_for_mode(demander_ref.local, factory_types::TransportMode::Local)
        })
        .unwrap_or(0);
    assert!(
        in_flight_before > 0,
        "demander (owner under PULL) should have at least one drone in flight; got {in_flight_before}",
    );

    // Remove the supplier — converts the in-flight Outbound to
    // Returning at current_tick + travel_ticks.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank(supplier_ref.local);
        spatial
            .commit_segment_batch_paired(&mut universe, segment, batch)
            .unwrap()
            .unwrap();
    }

    // Run enough ticks for the converted-Returning flight to arrive
    // at the owner. travel_ticks for distance 50 is ~35; give plenty
    // of headroom.
    for _ in 0..120 {
        let _ = spatial.tick(&mut universe);
    }

    let in_flight_after = spatial
        .with_segment_spatial(segment, |s| {
            s.station_index()
                .in_flight_drones_for_mode(demander_ref.local, factory_types::TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        in_flight_after, 0,
        "owner's in_flight count must decrement when the converted Returning flight arrives \
         (a cleanup that drops the Return event would leak this counter)",
    );
}

// =========================================================================
// Universe::remove_world_cache
// =========================================================================

#[test]
fn remove_world_cache_drops_empty_world() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    assert!(universe.world(world).is_some());

    let removed = spatial
        .remove_world_cache(&mut universe, world)
        .expect("first call returns Some for an existing world");
    assert_eq!(removed.world_id, world);
    assert!(
        removed.segments.is_empty(),
        "empty world removes with no segments"
    );
    assert!(
        universe.world(world).is_none(),
        "world entry is gone after remove_world_cache"
    );
}

#[test]
fn remove_world_cache_drops_segments_and_reverse_index() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let seg_a = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .unwrap();
    let seg_b = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .unwrap();

    // Sanity: both segments resolve back to the world via the reverse
    // index before removal.
    assert_eq!(universe.world_for_segment(seg_a), Some(world));
    assert_eq!(universe.world_for_segment(seg_b), Some(world));

    let removed = spatial
        .remove_world_cache(&mut universe, world)
        .expect("returns Some for an existing world");
    assert_eq!(removed.world_id, world);
    assert_eq!(
        removed.segments,
        vec![seg_a, seg_b],
        "segments returned in sorted (BTreeSet) order"
    );

    assert!(universe.world(world).is_none());
    assert_eq!(
        universe.world_for_segment(seg_a),
        None,
        "segment_to_world entry cleared on cache drop"
    );
    assert_eq!(universe.world_for_segment(seg_b), None);
}

#[test]
fn remove_world_cache_is_idempotent() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());

    assert!(spatial.remove_world_cache(&mut universe, world).is_some());
    assert!(
        spatial.remove_world_cache(&mut universe, world).is_none(),
        "second call on a missing world returns None"
    );
}

#[test]
fn remove_world_cache_preserves_drone_networks() {
    // Drone networks are universe-scoped — they must survive the
    // removal of any single world even when that world hosted all
    // their stations. (Servicing-station enumeration happens via the
    // station-cascade in UniverseOp::RemoveWorld, not here.)
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let net = spatial.add_drone_network();
    assert_eq!(spatial.drone_network_count(), 1);

    spatial.remove_world_cache(&mut universe, world);

    assert_eq!(
        spatial.drone_network_count(),
        1,
        "drone network survives world-cache drop"
    );
    assert!(
        spatial.drone_networks_iter().any(|(id, _)| id == net),
        "the surviving network is the one we added"
    );
}

#[test]
fn remove_world_cache_leaves_other_worlds_intact() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world_a = universe.add_world(factory_spatial::WorldCoords::default());
    let world_b = universe.add_world(factory_spatial::WorldCoords::default());
    let seg_a = spatial
        .add_segment(&mut universe, world_a, SegmentBuilder::new().build())
        .unwrap();
    let seg_b = spatial
        .add_segment(&mut universe, world_b, SegmentBuilder::new().build())
        .unwrap();

    spatial.remove_world_cache(&mut universe, world_a);

    assert!(universe.world(world_a).is_none());
    assert!(universe.world(world_b).is_some(), "sibling world untouched");
    assert_eq!(universe.world_for_segment(seg_a), None);
    assert_eq!(
        universe.world_for_segment(seg_b),
        Some(world_b),
        "sibling world's reverse-index entries untouched"
    );
}

/// Builds a `DemandRequest` whose demander station lives on `segment`.
fn demand_for_segment(
    network_id: DroneNetworkId,
    segment: SegmentId,
    sequence: u32,
) -> factory_drone::DemandRequest {
    factory_drone::DemandRequest {
        request_id: factory_types::RequestId::from_segment(segment, sequence),
        network_id,
        demander: factory_types::SlotBankRef {
            segment,
            local: factory_types::SlotBankId::new(0),
        },
        demander_slot: SlotId(0),
        item_type: 42,
        quantity: 10,
        min_batch: 1,
        tick: 0,
        available_local_drones: 2,
        available_global_drones: 0,
        available_energy: 1000,
    }
}

/// Pending-demand count for one network, via the public iterator.
fn pending_demands_for(spatial: &SpatialSim, network: DroneNetworkId) -> usize {
    let (_, arc) = spatial
        .drone_networks_iter()
        .find(|(id, _)| *id == network)
        .expect("network exists");
    arc.lock().unwrap().pending_demand_count()
}

/// On a client mirror, dropping a world's cache scrubs the drone
/// networks' demander/supplier-keyed bookkeeping for the removed
/// segments. Mirrors skip the station cascade (no scheduler, no
/// cancel emission), so without the scrub these entries would
/// dangle until a full resync.
#[test]
fn remove_world_cache_scrubs_drone_bookkeeping_on_mirror() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new_client_mirror();
    let world_a = universe.add_world(factory_spatial::WorldCoords::default());
    let world_b = universe.add_world(factory_spatial::WorldCoords::default());
    let seg_a = spatial
        .add_segment(&mut universe, world_a, SegmentBuilder::new().build())
        .unwrap();
    let seg_b = spatial
        .add_segment(&mut universe, world_b, SegmentBuilder::new().build())
        .unwrap();
    let net = spatial.add_drone_network();

    // Mirrors normally receive network state via resync; ingest
    // directly to seed entries naming both worlds' segments.
    {
        let (_, arc) = spatial
            .drone_networks_iter()
            .find(|(id, _)| *id == net)
            .expect("network exists");
        let mut network = arc.lock().unwrap();
        network.ingest_demand_requests(&[
            demand_for_segment(net, seg_a, 1),
            demand_for_segment(net, seg_b, 2),
        ]);
    }
    assert_eq!(pending_demands_for(&spatial, net), 2);

    spatial
        .remove_world_cache(&mut universe, world_b)
        .expect("world_b removed");

    assert_eq!(
        pending_demands_for(&spatial, net),
        1,
        "world_b's demand scrubbed, world_a's kept"
    );
}

/// The same mirror scrub fires on wholesale segment removal (the
/// `cleanup_drone_state_for_removed_segment` mirror arm).
#[test]
fn remove_segment_scrubs_drone_bookkeeping_on_mirror() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new_client_mirror();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let seg_a = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .unwrap();
    let seg_b = spatial
        .add_segment(&mut universe, world, SegmentBuilder::new().build())
        .unwrap();
    let net = spatial.add_drone_network();

    {
        let (_, arc) = spatial
            .drone_networks_iter()
            .find(|(id, _)| *id == net)
            .expect("network exists");
        let mut network = arc.lock().unwrap();
        network.ingest_demand_requests(&[
            demand_for_segment(net, seg_a, 1),
            demand_for_segment(net, seg_b, 2),
        ]);
    }

    assert!(spatial.remove_segment(&mut universe, seg_b));

    assert_eq!(
        pending_demands_for(&spatial, net),
        1,
        "removed segment's demand scrubbed, sibling kept"
    );
}
