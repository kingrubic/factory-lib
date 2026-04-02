//! Integration tests for World orchestration.
//!
//! Tests World-level functionality:
//! - Segment execution with and without power
//! - Factory power stalls and wake behavior
//! - Segment mutation API
//! - Segment removal
//! - Power network query methods
//! - Drone logistics

use super::super::common::{run_checked, run_checked_multi};
use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, SlotLimitConfig};
use factory_core::production::FactoryArrays;
use factory_core::production::factory::{FactoryConfig, Recipe};
use factory_core::utils::WakeableArrays;
use factory_core::utils::{factories_only_segment, powered_source_factory, source_factory};
use factory_core::world::World;
use factory_core::world::mutation::{FactorySpec, StationSpec};
use factory_core::world::segment::Segment;
use factory_types::{
    Coordinates, DroneNetworkId, FactoryId, ItemBatch, PowerNetworkId, PowerNodeId, PowerRole,
    SegmentId, SlotLimitConfigId, StationSlotId, TICK_NEVER,
};

// =========================================================================
// World execution tests
// =========================================================================

#[test]
fn world_runs_segment_without_power() {
    let mut world = World::new();

    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, 1, 2, 1);

    let segment = factories_only_segment(factory_arrays);

    let segment = world.add_segment(segment).unwrap();
    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    world.run();
    world.run();

    // Check connection buffer for factory output
    let segment_lock = world.segment(segment).unwrap();
    let segment = segment_lock.lock().unwrap();
    let fid = FactoryId::new(0, 0);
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
    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(200);
    world.attach_passive_generator(_gen, power_node).unwrap(); // 200 J per tick

    // Create a factory that requires power
    let mut factory_arrays = FactoryArrays::new();
    powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

    let segment = factories_only_segment(factory_arrays);

    let segment = world.add_segment(segment).unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Generate power, start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    world.run();
    world.run();

    // Factory should have produced output (satisfaction = 100%)
    // Check connection buffer for factory output
    {
        let segment_lock = world.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(output_buffer_id),
            2
        );
    }

    // Verify network satisfaction is 100% (production >= consumption)
    assert_eq!(
        world.power_satisfaction(power_network_id),
        factory_core::power::POWER_SCALE
    );
}

// =========================================================================
// Power stall and wake tests
// =========================================================================

#[test]
fn factory_stalls_without_power() {
    let mut world = World::new();

    // Create power node with NO generators
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();

    // Create a factory that requires power
    let mut factory_arrays = FactoryArrays::new();
    powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

    let segment = factories_only_segment(factory_arrays);

    let segment = world.add_segment(segment).unwrap();

    // Run for 1 tick - no power, factory should stall
    world.run();

    // Factory should NOT have produced output (stalled due to no power)
    // Check connection buffer for factory output
    {
        let segment_lock = world.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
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
    let mut world = World::new();

    // Create power node with NO generators initially
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();

    // Create a factory that requires power
    let mut factory_arrays = FactoryArrays::new();
    let mut buffers = ConnectionBufferArrays::new();

    // Allocate buffer for factory output
    let unlimited = SlotLimitConfig::unlimited();
    let output_buffer_id = buffers.allocate_output_item(
        SlotLimitConfigId(0),
        &unlimited,
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(1),
    );

    factory_arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
            )),
            power_role: PowerRole::consumer(100),
            power_node_id: None,
            network_id: Some(power_network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
        },
        1,
        SlotLimitConfigId(0),
    );

    // Set output buffer ID on factory
    let fid = FactoryId::new(0, 0);
    factory_arrays.set_output_buffer_ids(fid, &[output_buffer_id]);

    let segment = Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        buffers,
        vec![],
    );

    let segment = world.add_segment(segment).unwrap();

    // Run for 1 tick - no power, factory should stall (satisfaction = 0)
    world.run();

    // Helper to get output buffer item count
    let get_output_count = |world: &World| -> u16 {
        let seg = world.segment(segment).unwrap();
        let guard = seg.lock().unwrap();
        let buffer_ids = guard.factory_arrays().output_buffer_ids(fid);
        if let Some(&buf_id) = buffer_ids.first() {
            guard.connection_buffers().buffered_item_count(buf_id)
        } else {
            0
        }
    };

    // Factory should NOT have produced (no power)
    assert_eq!(get_output_count(&world), 0);

    // Factory should be sleeping (no scheduled wake, waiting for power)
    assert!(
        world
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
    assert_eq!(
        world.power_satisfaction(power_network_id),
        0,
        "Network should have 0% satisfaction with no generators"
    );

    // Now add a generator to the power node
    let _gen = world.add_passive_generator(200);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks after power arrives:
    // Tick 2: Power available, factory wakes, starts cycle, remaining = 1
    // Tick 3: Complete cycle, emit output
    world.run();
    world.run();

    // Factory should have produced output (power arrived, factory woke)
    assert_eq!(
        get_output_count(&world),
        2,
        "Factory should produce after power becomes available"
    );

    // Verify network satisfaction is now 100%
    assert_eq!(
        world.power_satisfaction(power_network_id),
        factory_core::power::POWER_SCALE,
        "Network should have 100% satisfaction with generator"
    );
}

// =========================================================================
// Segment mutation tests
// =========================================================================

#[test]
fn mutate_segment_adds_factory() {
    let mut world = World::new();

    let segment = Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment = world.add_segment(segment).unwrap();

    // Initially empty
    assert_eq!(
        world
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .len(),
        0
    );

    // Add a factory via mutation API (source factory: no inputs, produces item_type 1, quantity 2)
    let result = world.mutate_segment(segment, |mutation| {
        mutation.add_factory(FactorySpec::simple(
            vec![],
            vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            1,
            1,
            1,
            SlotLimitConfigId(0),
        ));
    });

    assert!(result.is_some());
    assert!(result.unwrap().is_ok());

    // Now has one factory
    assert_eq!(
        world
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .len(),
        1
    );
}

#[test]
fn mutate_segment_invalid_id_returns_none() {
    let mut world = World::new();

    // Try to mutate a non-existent segment
    let result = world.mutate_segment(SegmentId::new(999, 0), |_mutation| {});

    assert!(result.is_none());
}

// =========================================================================
// Segment removal tests
// =========================================================================

#[test]
fn remove_segment_removes_from_world() {
    let mut world = World::new();

    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, 1, 2, 1);

    let segment = factories_only_segment(factory_arrays);
    let segment = world.add_segment(segment).unwrap();

    // Verify factory exists
    assert_eq!(
        world
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .factory_arrays()
            .len(),
        1
    );

    // Remove segment
    assert!(world.remove_segment(segment));

    // Segment should no longer exist
    assert!(world.segment(segment).is_none());
    assert!(!world.has_segment(segment));
}

#[test]
fn remove_segment_invalid_id_returns_none() {
    let mut world = World::new();

    assert!(!world.remove_segment(SegmentId::new(999, 0)));
}

#[test]
fn remove_segment_unregisters_power_consumers() {
    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(200);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Create segment with powered factory
    let mut factory_arrays = FactoryArrays::new();
    powered_source_factory(&mut factory_arrays, 1, 2, 1, 100, power_network_id);

    let segment = factories_only_segment(factory_arrays);
    let segment = world.add_segment(segment).unwrap();

    // With atomic emit+start, a 1-tick cycle needs 2 ticks:
    // Tick 0: Start cycle, remaining = 1
    // Tick 1: Complete cycle, emit output
    world.run();
    world.run();

    // Factory should have produced (power available)
    // Check connection buffer for factory output
    {
        let segment_lock = world.segment(segment).unwrap();
        let segment = segment_lock.lock().unwrap();
        let fid = FactoryId::new(0, 0);
        let output_buffer_id = segment.factory_arrays().output_buffer_ids(fid)[0];
        assert_eq!(
            segment
                .connection_buffers()
                .buffered_item_count(output_buffer_id),
            2
        );
    }

    // Remove segment
    world.remove_segment(segment);

    // World should still run without crashing
    world.run();
}

// =========================================================================
// Power network query tests
// =========================================================================

#[test]
fn world_power_network_query_methods() {
    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, power_node).unwrap();
    let _gen = world.add_passive_generator(200);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Run one tick to update satisfaction
    world.run();

    // Test query methods
    assert_eq!(world.production(network_id), Some(300));
    assert_eq!(world.consumption(network_id), Some(0));
    assert_eq!(world.capacity(network_id), Some(300));
    assert_eq!(
        world.power_satisfaction(network_id),
        factory_core::power::POWER_SCALE
    );
}

#[test]
fn world_add_remove_passive_generator() {
    let mut world = World::new();

    // Create a power node (automatically creates a singleton network)
    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();

    assert_eq!(world.production(network_id), Some(0));

    // Add a generator via World method
    let gen1 = world.add_passive_generator(500);
    world.attach_passive_generator(gen1, power_node).unwrap();
    assert_eq!(world.production(network_id), Some(500));

    // Add another
    let gen2 = world.add_passive_generator(500);
    world.attach_passive_generator(gen2, power_node).unwrap();
    assert_eq!(world.production(network_id), Some(1000));

    // Remove one
    world.remove_passive_generator(gen1).unwrap();
    assert_eq!(world.production(network_id), Some(500));

    // Remove the other
    world.remove_passive_generator(gen2).unwrap();
    assert_eq!(world.production(network_id), Some(0));

    // Try on non-existent node
    let fake_node = PowerNodeId(9999);
    let _gen = world.add_passive_generator(100);
    assert!(world.attach_passive_generator(_gen, fake_node).is_err());
}

#[test]
fn network_stats_returns_bundled_statistics() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100);
    world.attach_passive_generator(_gen, power_node).unwrap();
    let _gen = world.add_passive_generator(200);
    world.attach_passive_generator(_gen, power_node).unwrap();
    let consumer = world.add_passive_consumer(50);
    world.attach_passive_consumer(consumer, power_node).unwrap();

    // Run one tick to update satisfaction
    world.run();

    let stats = world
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
    let world = World::new();
    let fake_network = PowerNetworkId(9999);

    assert!(world.network_stats(fake_network).is_none());
}

#[test]
fn power_node_stats_looks_up_network() {
    use factory_core::power::POWER_SCALE;

    let mut world = World::new();

    // Add a power node (this creates a singleton network)
    let node_id = world.add_power_node();

    // The singleton network starts with 0 production/consumption = 0% satisfaction
    // (empty networks return 0% to distinguish "has power" from "just infrastructure")
    let stats = world
        .power_node_stats(node_id)
        .expect("node should have a network");

    assert_eq!(stats.satisfaction, 0);
    assert!(!stats.is_full_power());

    // Add a generator to the node's network
    let _gen = world.add_passive_generator(500);
    world.attach_passive_generator(_gen, node_id).unwrap();
    // Run one tick to update satisfaction
    world.run();

    let stats = world.power_node_stats(node_id).unwrap();
    assert_eq!(stats.production, 500);
    assert_eq!(stats.capacity, 500);
    assert_eq!(stats.satisfaction, POWER_SCALE); // Has production, no consumption = 100%
}

#[test]
fn power_node_stats_returns_none_for_missing_node() {
    let world = World::new();
    let fake_node = PowerNodeId(9999);

    assert!(world.power_node_stats(fake_node).is_none());
}

#[test]
fn factory_builder_with_power_consumer() {
    use factory_core::utils::builders::FactoryBuilder;
    use factory_types::PowerRole;

    let node_id = PowerNodeId(42);
    let builder =
        FactoryBuilder::processor(vec![(1, 2)], vec![(2, 1)], 10).with_power_consumer(node_id, 50);

    // Check builder fields
    assert_eq!(builder.power_node_id, Some(node_id));
    assert_eq!(builder.power_role, PowerRole::consumer(50));

    // Check that to_mutation_spec includes power_node_id
    let spec = builder.to_mutation_spec();
    assert_eq!(spec.power_node_id, Some(node_id));
    assert_eq!(spec.power_role, PowerRole::consumer(50));
}

// =========================================================================
// Drone logistics tests
// =========================================================================

#[test]
fn drone_logistics_end_to_end() {
    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(1000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Create drone network
    let _drone_network_id = world.add_drone_network();

    // Create segment with ID 0
    let segment = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment = world.add_segment(segment).unwrap();

    // Create supplier station at origin with items (using segment-local API)
    let supplier_config = StationConfig::new(
        vec![StationSlotConfig::supply(1, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(1)
    .with_energy_buffer_capacity(1000);
    let supplier_global_id = {
        let seg_arc = world.segment(segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        let pending = mutation.add_station(StationSpec {
            config: supplier_config,
            coordinates: Coordinates::new(0, 0),
            network_id: DroneNetworkId(0),
            power_network_id: Some(power_network_id),
        });
        let result = mutation.commit_default().unwrap();
        let local = result.station(pending).unwrap();
        factory_types::StationRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };

    // Add items to supplier
    world
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .begin_mutation()
        .station_slot_add_items(supplier_global_id.local, StationSlotId(0), 50);

    // Create demander station at (30, 40) - distance 50
    let demander_config = StationConfig::new(
        vec![StationSlotConfig::demand(1, 100)],
        SlotLimitConfigId(0),
    )
    .with_drones(1)
    .with_energy_buffer_capacity(1000);
    let demander_global_id = {
        let seg_arc = world.segment(segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        let pending = mutation.add_station(StationSpec {
            config: demander_config,
            coordinates: Coordinates::new(30, 40),
            network_id: DroneNetworkId(0),
            power_network_id: Some(power_network_id),
        });
        let result = mutation.commit_default().unwrap();
        let local = result.station(pending).unwrap();
        factory_types::StationRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };

    // Initial state: demander has no items
    assert_eq!(
        world
            .segment(segment)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state()
            .station_arrays()
            .slot_states()
            .item_count(demander_global_id.local.0 as usize, 0)
            .unwrap(),
        0
    );

    // Run world for enough ticks to allow:
    // - Power distribution to stations
    // - Capacity broadcast (every 10 ticks)
    // - Trip scheduling (demander pulls from supplier via network)
    // - Flight there and back (distance 50: 30 + ceil(50*0.1) = 35 ticks one-way)
    run_checked(&mut world, segment, 100);

    // Demander should have received items
    let demander_items = world
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .item_count(demander_global_id.local.0 as usize, 0)
        .unwrap();
    assert!(
        demander_items > 0,
        "Demander should have received items via drone, but has {}",
        demander_items
    );

    // Supplier should have fewer items
    let supplier_items = world
        .segment(segment)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .item_count(supplier_global_id.local.0 as usize, 0)
        .unwrap();
    assert!(
        supplier_items < 50,
        "Supplier should have fewer items after shipping, but has {}",
        supplier_items
    );
}

#[test]
fn segment_local_capacity_broadcasting() {
    let mut world = World::new();

    // Create power via node-based API
    let power_node = world.add_power_node();
    let power_network_id = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(1000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    // Create drone network
    let _drone_network_id = world.add_drone_network();

    // Create two segments (simulating parallel segments)
    let segment_0 = Segment::with_id(
        SegmentId::new(0, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_0_id = world.add_segment(segment_0).unwrap();

    let segment_1 = Segment::with_id(
        SegmentId::new(1, 0),
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_1_id = world.add_segment(segment_1).unwrap();

    // Add a supplier station to segment 0 using segment-local API
    let item_type = 42;
    let supplier_config = StationConfig::new(
        vec![StationSlotConfig::supply(item_type, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(2)
    .with_energy_buffer_capacity(1000);

    // Get mutable segment and add station
    let supplier_global_id = {
        let seg_arc = world.segment(segment_0_id).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let mut mutation = seg.begin_mutation();
        let pending = mutation.add_station(StationSpec {
            config: supplier_config,
            coordinates: Coordinates::new(10, 20),
            network_id: DroneNetworkId(0),
            power_network_id: Some(power_network_id),
        });
        let result = mutation.commit_default().unwrap();
        let local = result.station(pending).unwrap();
        factory_types::StationRef {
            segment: SegmentId::new(0, 0),
            local,
        }
    };

    // Add some items to the supplier slot
    world
        .segment(segment_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .begin_mutation()
        .station_slot_add_items(supplier_global_id.local, StationSlotId(0), 50);

    // Verify initial state: segment 1's cache should be empty
    assert!(
        world
            .segment(segment_1_id)
            .unwrap()
            .lock()
            .unwrap()
            .drone_state()
            .drone_queues()
            .supplier_cache()
            .is_empty(),
        "Segment 1 cache should be empty initially"
    );

    // Run world for enough ticks to trigger capacity broadcast
    // (broadcast happens every CAPACITY_BROADCAST_INTERVAL ticks)
    run_checked_multi(&mut world, &[segment_0_id, segment_1_id], 15);

    // Now segment 1's cache should have the supplier's capacity
    let segment_1_lock = world.segment(segment_1_id).unwrap();
    let segment_1_guard = segment_1_lock.lock().unwrap();
    let cache = segment_1_guard
        .drone_state()
        .drone_queues()
        .supplier_cache();

    // Try to find the supplier in segment 1's cache
    let demander_coords = Coordinates::new(50, 50);
    let found = cache.find_supplier(item_type, 1, demander_coords);

    assert!(
        found.is_some(),
        "Segment 1's cache should contain supplier from segment 0"
    );

    let (found_station, found_slot, capacity) = found.unwrap();
    assert_eq!(
        found_station.segment,
        SegmentId::new(0, 0),
        "Supplier should be from segment 0"
    );
    assert_eq!(
        found_station.local, supplier_global_id.local,
        "Should find the correct supplier"
    );
    assert_eq!(found_slot, StationSlotId(0));
    assert_eq!(
        capacity.available, 50,
        "Cached capacity should match supplier items"
    );
}

// =========================================================================
// Buffer filter tests (removed: set_buffer_filters and
// set_factory_buffer_filters APIs were removed from World)
// =========================================================================
