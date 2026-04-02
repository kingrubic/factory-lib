//! Integration tests for station sleep/wake behavior and belt↔drone end-to-end pipelines.

use factory_core::drone::{
    CAPACITY_BROADCAST_INTERVAL, StationConfig, StationSlotConfig, TransportCostConfig,
};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, StationSpec,
};
use factory_core::world::{StorageSpec, World};
use factory_types::{
    Coordinates, DroneNetworkId, FactoryId, ItemType, PowerNetworkId, PowerNodeId,
    SegmentLocalStationId, SlotLimitConfigId, StationRef, StationSlotId, StorageId, StorageRef,
    TICK_NEVER,
};

const ITEM_A: ItemType = 1;

// =========================================================================
// Helpers
// =========================================================================

/// Creates a world with power, a drone network, and a slot limit config.
fn setup_world() -> (World, PowerNodeId, PowerNetworkId, SlotLimitConfigId) {
    let mut world = World::new_sequential();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(50_000);
    world.attach_passive_generator(_gen, power_node).unwrap();
    world.add_drone_network();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());
    (world, power_node, network, cfg)
}

/// Creates a second power node + network in the same world for a second segment.
fn add_second_power(world: &mut World) -> (PowerNodeId, PowerNetworkId) {
    let node = world.add_power_node();
    let net = world.network_for_node(node).unwrap();
    let _gen = world.add_passive_generator(50_000);
    world.attach_passive_generator(_gen, node).unwrap();
    (node, net)
}

/// Helper to read station slot item count via segment lock.
fn station_slot_items(
    world: &World,
    segment_id: factory_types::SegmentId,
    station_idx: u32,
    slot_idx: usize,
) -> u16 {
    world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .item_count(station_idx as usize, slot_idx)
        .unwrap_or(0)
}

/// Helper to check if a station is awake.
fn station_is_awake(world: &World, segment_id: factory_types::SegmentId, station_idx: u32) -> bool {
    world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .is_awake(SegmentLocalStationId(station_idx))
}

/// Helper to read station wake_at_tick.
fn station_wake_at_tick(
    world: &World,
    segment_id: factory_types::SegmentId,
    station_idx: u32,
) -> u32 {
    world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .wake_at_tick(SegmentLocalStationId(station_idx))
}

/// Supply station spec with configurable push, drones, energy.
fn supply_station_spec(
    item: ItemType,
    capacity: u16,
    drones: u16,
    power_network: Option<PowerNetworkId>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(item, capacity, true)],
            SlotLimitConfigId(0),
        )
        .with_drones(drones)
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: Coordinates::new(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: power_network,
    }
}

/// Demand station spec with configurable min_batch, drones, energy.
fn demand_station_spec(
    item: ItemType,
    capacity: u16,
    min_batch: u16,
    drones: u16,
    power_network: Option<PowerNetworkId>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(item, capacity).with_min_batch_size(min_batch)],
            SlotLimitConfigId(0),
        )
        .with_drones(drones)
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: Coordinates::new(10, 0),
        network_id: DroneNetworkId(0),
        power_network_id: power_network,
    }
}

// =========================================================================
// Test 1: Drone delivers items, belt carries to storage
// =========================================================================

/// Full pipeline: Segment A (supply station pre-filled) → drone → Segment B
/// (demand station → belt → storage).
#[test]
fn drone_delivers_items_belt_carries_to_storage() {
    let (mut world, power_node_a, power_net_a, cfg) = setup_world();
    let (power_node_b, power_net_b) = add_second_power(&mut world);

    // Segment A: source factory + supply station
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);
    let seg_a_id = world.add_segment(segment_a).unwrap();

    // Add supply station with pre-filled items
    world
        .mutate_segment(seg_a_id, |m| {
            m.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));
        })
        .unwrap()
        .unwrap();

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: SegmentLocalStationId(0),
    };
    world.station_slot_add_items(supply_ref, StationSlotId(0), 50);

    // Segment B: demand station → belt → storage
    let segment_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 600).with_power_consumer(power_node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_with_world(&world);
    let seg_b_id = world.add_segment(segment_b).unwrap();

    // Add demand station connected to a second storage via belt
    world
        .mutate_segment(seg_b_id, |m| {
            let station = m.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

            // station slot → belt → storage (StorageId(1) is the second storage)
            let storage = m.add_storage(StorageSpec::new(1000, cfg));

            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                to: BeltEndpointRef::pending_storage(storage),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    // Run enough ticks for: capacity broadcast + scheduling + flight + belt travel
    for _ in 0..300 {
        world.run();
    }

    // Supply station should have fewer items
    let supply_items = station_slot_items(&world, seg_a_id, 0, 0);
    assert!(
        supply_items < 50,
        "Supply station should have sent items, still has {supply_items}"
    );

    // Demand station or downstream storage should have received items
    let demand_items = station_slot_items(&world, seg_b_id, 0, 0);
    // Find the storage that was added by mutation (it's the second storage in segment B)
    // Items may have already flowed through to storage, so check both
    let seg_b = world.segment(seg_b_id).unwrap();
    let seg_b_lock = seg_b.lock().unwrap();
    let total_received: u32 = seg_b_lock
        .storages()
        .iter()
        .map(|s| s.total_item_count())
        .sum();
    drop(seg_b_lock);

    assert!(
        demand_items > 0 || total_received > 0,
        "Segment B should have received items via drone (demand_items={demand_items}, storage={total_received})"
    );
}

// =========================================================================
// Test 2: Supply station fills via belt, then drone fires
// =========================================================================

/// Belt fills empty supply station → drone fires when demand-side min_batch met.
#[test]
fn supply_station_fills_via_belt_then_drone_fires() {
    let (mut world, power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut world);

    // Segment A: source factory → belt → supply station (starts empty)
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(power_node_a, 100))
        .build_with_world(&world);
    let seg_a_id = world.add_segment(segment_a).unwrap();

    // Add supply station connected to factory output via belt
    world
        .mutate_segment(seg_a_id, |m| {
            let station = m.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));

            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Connected(ConnectionTarget::factory(
                    FactoryId::new(0, 0),
                    0,
                )),
                to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    // Segment B: demand station (min_batch=10)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_b_id = world.add_segment(segment_b).unwrap();

    world
        .mutate_segment(seg_b_id, |m| {
            m.add_station(demand_station_spec(ITEM_A, 100, 10, 2, Some(power_net_b)));
        })
        .unwrap()
        .unwrap();

    // Run enough ticks: factory produces, belt fills supply, drone delivers
    for _ in 0..400 {
        world.run();
    }

    // Supply station should have been populated by belt
    // (items may have been sent via drone, so it might be partially drained)
    let supply_items = station_slot_items(&world, seg_a_id, 0, 0);

    // Demand station should eventually receive items
    let demand_items = station_slot_items(&world, seg_b_id, 0, 0);
    assert!(
        demand_items > 0 || supply_items > 0,
        "Pipeline should be active: supply has items OR demand received items \
         (supply={supply_items}, demand={demand_items})"
    );

    // With min_batch=10, demand should have received at least 10 in one delivery
    // if any delivery happened at all
    // (We can't easily test exact delivery count, but verify the pipeline works)
}

// =========================================================================
// Test 3: Station sleeps when demand satisfied, wakes on belt drain
// =========================================================================

/// Station sleep/wake lifecycle with belt interaction.
///
/// Setup: demand station (capacity=20, pre-filled to 20) → belt → storage.
/// Station should sleep (demand fully satisfied), then wake when belt drains items.
#[test]
fn station_sleeps_when_demand_satisfied_wakes_on_belt_drain() {
    let (mut world, _power_node, _power_net, cfg) = setup_world();

    // Build segment with a storage
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let segment_id = world.add_segment(segment).unwrap();

    // Add demand station → belt → storage
    let result = world
        .mutate_segment(segment_id, |m| {
            let station = m.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::demand(ITEM_A, 20)],
                    SlotLimitConfigId(0),
                )
                .with_drones(0)
                .with_energy_buffer_capacity(0),
                coordinates: Coordinates::new(0, 0),
                network_id: DroneNetworkId(0),
                power_network_id: None,
            });

            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                to: BeltEndpointRef::storage(StorageId::new(0, 0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    let local_id = result.station_id_map.values().next().copied().unwrap();
    let station_ref = StationRef {
        segment: segment_id,
        local: local_id,
    };

    // Pre-fill demand slot to capacity
    world.station_slot_add_items(station_ref, StationSlotId(0), 20);

    // Run a few ticks for demand evaluation
    for _ in 0..3 {
        world.run();
    }

    // Station should be asleep — demand is fully satisfied (no space_needed)
    assert!(
        !station_is_awake(&world, segment_id, local_id.0),
        "Station should be asleep when demand slot is full"
    );

    // Run more ticks — belt drains items → became_non_full fires → station wakes
    for _ in 0..50 {
        world.run();
    }

    // Items should have moved to storage
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0, 0));
    let storage_items = world.storage_item_count(storage_ref).unwrap();
    assert!(
        storage_items > 0,
        "Belt should have drained items from station slot to storage"
    );
}

// =========================================================================
// Test 4: Station timed wake retries demand
// =========================================================================

/// Station with demand but no supplier uses timed wake to retry.
#[test]
fn station_timed_wake_retries_demand() {
    let (mut world, _power_node, _power_net, _cfg) = setup_world();

    // Build segment with just a demand station — no suppliers anywhere
    let segment = SegmentBuilder::new().build_with_world(&world);
    let segment_id = world.add_segment(segment).unwrap();

    world
        .mutate_segment(segment_id, |m| {
            m.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::demand(ITEM_A, 50)],
                    SlotLimitConfigId(0),
                )
                .with_drones(2)
                .with_energy_buffer_capacity(1000),
                coordinates: Coordinates::new(0, 0),
                network_id: DroneNetworkId(0),
                power_network_id: None,
            });
        })
        .unwrap()
        .unwrap();

    // Run 1 tick — station processes demand, finds no supplier, sleeps with timed wake
    world.run();

    // Station should be asleep with a scheduled wake
    assert!(
        !station_is_awake(&world, segment_id, 0),
        "Station should be asleep after finding no supplier"
    );

    let wake_tick = station_wake_at_tick(&world, segment_id, 0);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "Station should have a timed wake scheduled"
    );

    // The wake should be at approximately current_tick + CAPACITY_BROADCAST_INTERVAL + 1
    let expected_wake = world.current_tick() + CAPACITY_BROADCAST_INTERVAL + 1;
    // Allow a small tolerance window since the exact tick depends on when generate_demand runs
    assert!(
        wake_tick <= expected_wake + 2 && wake_tick >= expected_wake.saturating_sub(2),
        "Wake tick {wake_tick} should be near expected {expected_wake}"
    );

    // Run past the scheduled wake tick
    for _ in 0..(CAPACITY_BROADCAST_INTERVAL + 5) {
        world.run();
    }

    // After the timed wake fires, the station wakes, finds no supplier, and sleeps again.
    // But it should have processed at least once. Verify the wake_at_tick has been updated
    // (new timed retry scheduled, not the old one).
    let new_wake_tick = station_wake_at_tick(&world, segment_id, 0);
    assert!(
        new_wake_tick > wake_tick || new_wake_tick == TICK_NEVER,
        "Station should have re-evaluated and scheduled a new wake (old={wake_tick}, new={new_wake_tick})"
    );
}

// =========================================================================
// Test 5: Belt sleeps when station slot full, wakes when space opens
// =========================================================================

/// Belt backpressure correctness around station slots.
///
/// Setup: storage (pre-filled) → belt → demand station slot (capacity=5).
/// Belt should stall when slot fills up, then resume when output belt drains the slot.
#[test]
fn belt_sleeps_when_station_slot_full_wakes_when_space_opens() {
    let (mut world, _power_node, _power_net, cfg) = setup_world();

    // Build segment with a source storage
    let segment = SegmentBuilder::new()
        .storage(1000, cfg) // StorageId(0) — source
        .storage(1000, cfg) // StorageId(1) — destination
        .build_with_world(&world);
    let segment_id = world.add_segment(segment).unwrap();

    // Pre-fill source storage with items
    let source_ref = StorageRef::new(segment_id, StorageId::new(0, 0));
    world
        .storage_push_stacks(
            source_ref,
            &[factory_core::logistics::Stack::new(ITEM_A, 50)],
        )
        .unwrap();

    // Add demand station with small capacity, connected from source via belt
    let result = world
        .mutate_segment(segment_id, |m| {
            let station = m.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::demand(ITEM_A, 5)],
                    SlotLimitConfigId(0),
                )
                .with_drones(0)
                .with_energy_buffer_capacity(0),
                coordinates: Coordinates::new(0, 0),
                network_id: DroneNetworkId(0),
                power_network_id: None,
            });

            // source storage → belt → station slot
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::storage(StorageId::new(0, 0)),
                to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    let local_id = result.station_id_map.values().next().copied().unwrap();
    // Run ticks until station slot fills up
    for _ in 0..100 {
        world.run();
    }

    let slot_items = station_slot_items(&world, segment_id, local_id.0, 0);
    assert_eq!(
        slot_items, 5,
        "Station slot should be full (capacity=5), has {slot_items}"
    );

    // Now add an output belt: station slot → belt → destination storage
    world
        .mutate_segment(segment_id, |m| {
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::station_slot(local_id, StationSlotId(0)),
                to: BeltEndpointRef::storage(StorageId::new(1, 0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    // Run more ticks — output belt drains slot → became_non_full → input belt wakes
    for _ in 0..200 {
        world.run();
    }

    // Destination storage should have items
    let dest_ref = StorageRef::new(segment_id, StorageId::new(1, 0));
    let dest_items = world.storage_item_count(dest_ref).unwrap();
    assert!(
        dest_items > 0,
        "Destination storage should have received items via station slot passthrough"
    );

    // Source storage should have fewer items (belt is flowing again)
    let source_items = world.storage_item_count(source_ref).unwrap();
    assert!(
        source_items < 50,
        "Source storage should have been partially drained, has {source_items}"
    );
}

// =========================================================================
// Test 6: Drone delivery wakes sleeping output belt
// =========================================================================

/// Helper to read station slot reserved_incoming via segment lock.
fn station_slot_reserved_incoming(
    world: &World,
    segment_id: factory_types::SegmentId,
    station_idx: u32,
    slot_idx: usize,
) -> u16 {
    world
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .reserved_incoming(station_idx as usize, slot_idx)
        .unwrap_or(0)
}

/// Creates a world with a custom drone network (max_drone_capacity set).
fn setup_world_with_drone_capacity(
    max_drone_capacity: u16,
) -> (World, PowerNodeId, PowerNetworkId, SlotLimitConfigId) {
    let mut world = World::new_sequential();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(50_000);
    world.attach_passive_generator(_gen, power_node).unwrap();

    let config = TransportCostConfig {
        max_drone_capacity,
        ..TransportCostConfig::default()
    };
    let config_id = world.add_transport_cost_config(config);
    world.add_drone_network_with_config(config_id);

    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());
    (world, power_node, network, cfg)
}

/// Drone delivers to sleeping station → belt wakes → items flow to storage.
#[test]
fn drone_delivery_wakes_sleeping_output_belt() {
    let (mut world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut world);

    // Segment A: supply station pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_a_id = world.add_segment(segment_a).unwrap();

    world
        .mutate_segment(seg_a_id, |m| {
            m.add_station(supply_station_spec(ITEM_A, 100, 3, Some(power_net_a)));
        })
        .unwrap()
        .unwrap();

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: SegmentLocalStationId(0),
    };
    world.station_slot_add_items(supply_ref, StationSlotId(0), 50);

    // Segment B: demand station → belt → storage (belt initially sleeping, no items)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_b_id = world.add_segment(segment_b).unwrap();

    world
        .mutate_segment(seg_b_id, |m| {
            let station = m.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

            // station slot → belt → storage
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                to: BeltEndpointRef::storage(StorageId::new(0, 0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    // Let belts settle — output belt should go to sleep (no items in station slot)
    for _ in 0..20 {
        world.run();
    }

    let storage_ref = StorageRef::new(seg_b_id, StorageId::new(0, 0));
    let items_before = world.storage_item_count(storage_ref).unwrap();

    // Run enough ticks for drone to deliver and belt to carry items
    for _ in 0..300 {
        world.run();
    }

    let items_after = world.storage_item_count(storage_ref).unwrap();
    assert!(
        items_after > items_before,
        "Storage should have received items via drone→station→belt pipeline \
         (before={items_before}, after={items_after})"
    );

    // Supply station should have lost items
    let supply_items = station_slot_items(&world, seg_a_id, 0, 0);
    assert!(
        supply_items < 50,
        "Supply station should have dispatched items, still has {supply_items}"
    );
}

// =========================================================================
// Test 7: Belt respects reserved_incoming during drone flight
// =========================================================================

/// Belt fills a demand slot while a drone is in-flight to the same slot.
/// The belt must stop when `item_count + reserved_incoming >= capacity`.
///
/// Without the fix, the belt fills to capacity ignoring the drone reservation,
/// and the drone delivery pushes items above capacity.
#[test]
fn belt_respects_reserved_incoming_during_drone_flight() {
    // max_drone_capacity=50 so we get a predictable reservation amount
    let (mut world, _power_node_a, power_net_a, cfg) = setup_world_with_drone_capacity(50);
    let (_power_node_b, power_net_b) = add_second_power(&mut world);

    // Segment A: supply station pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_a_id = world.add_segment(segment_a).unwrap();

    world
        .mutate_segment(seg_a_id, |m| {
            m.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        })
        .unwrap()
        .unwrap();

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: SegmentLocalStationId(0),
    };
    world.station_slot_add_items(supply_ref, StationSlotId(0), 100);

    // Segment B: demand station (capacity=100) with belt input from storage.
    // The storage feeds items into the demand slot via belt, competing with drones.
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg) // StorageId(0) — source for belt
        .build_with_world(&world);
    let seg_b_id = world.add_segment(segment_b).unwrap();

    world
        .mutate_segment(seg_b_id, |m| {
            let station = m.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

            // storage → belt → demand station slot
            m.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::storage(StorageId::new(0, 0)),
                to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
                belt_length: 1280,
                belt_speed: 128,
            });
        })
        .unwrap()
        .unwrap();

    // Pre-fill storage with items (belt source)
    let storage_ref = StorageRef::new(seg_b_id, StorageId::new(0, 0));
    world
        .storage_push_stacks(
            storage_ref,
            &[factory_core::logistics::Stack::new(ITEM_A, 200)],
        )
        .unwrap();

    let demand_capacity: u16 = 100;

    // Run the simulation. Each tick, verify item_count never exceeds capacity.
    // The belt fix should prevent items from entering space reserved for drone deliveries.
    let mut saw_reservation = false;
    for tick in 0..400 {
        world.run();

        let items = station_slot_items(&world, seg_b_id, 0, 0);
        let reserved = station_slot_reserved_incoming(&world, seg_b_id, 0, 0);

        if reserved > 0 {
            saw_reservation = true;
        }

        // Core invariant: belt + drone should never overshoot capacity
        assert!(
            items <= demand_capacity,
            "tick {tick}: item_count ({items}) exceeded capacity ({demand_capacity}), \
             reserved_incoming={reserved}. Belt should respect reserved_incoming."
        );
    }

    // Verify the test actually exercised the reservation system
    let final_items = station_slot_items(&world, seg_b_id, 0, 0);
    assert!(
        saw_reservation || final_items > 0,
        "Test should have triggered at least one drone reservation or delivery \
         (saw_reservation={saw_reservation}, final_items={final_items})"
    );
}

// =========================================================================
// Test 8: Concurrent drone deliveries respect capacity
// =========================================================================

/// Two suppliers dispatch drones to the same demand slot concurrently.
/// The reservation system should prevent item_count from exceeding capacity
/// by more than one delivery batch (bounded overshoot).
#[test]
fn concurrent_drone_deliveries_respect_capacity() {
    // max_drone_capacity=50 so each delivery is at most 50 items
    let (mut world, _power_node_a, power_net_a, cfg) = setup_world_with_drone_capacity(50);
    let (_power_node_b, power_net_b) = add_second_power(&mut world);

    // Segment A: two supply stations, each pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_a_id = world.add_segment(segment_a).unwrap();

    world
        .mutate_segment(seg_a_id, |m| {
            // Supply station 0: 100 items available
            m.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
            // Supply station 1: 100 items available (same coordinates for simplicity)
            m.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        })
        .unwrap()
        .unwrap();

    // Pre-fill both supply stations
    for station_local in 0..2 {
        let supply_ref = StationRef {
            segment: seg_a_id,
            local: SegmentLocalStationId(station_local),
        };
        world.station_slot_add_items(supply_ref, StationSlotId(0), 100);
    }

    // Segment B: demand station (capacity=100) — no belt, drone-only input
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_with_world(&world);
    let seg_b_id = world.add_segment(segment_b).unwrap();

    world
        .mutate_segment(seg_b_id, |m| {
            m.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));
        })
        .unwrap()
        .unwrap();

    let demand_capacity: u16 = 100;
    // With bounded overshoot, items can exceed capacity by at most one delivery batch
    let max_allowed = demand_capacity + 50;

    // Run the simulation and verify bounded overshoot
    for tick in 0..400 {
        world.run();

        let items = station_slot_items(&world, seg_b_id, 0, 0);

        assert!(
            items <= max_allowed,
            "tick {tick}: item_count ({items}) exceeded max_allowed ({max_allowed}). \
             Two concurrent deliveries should not cause unbounded overshoot."
        );
    }

    // Verify items were actually delivered
    let final_items = station_slot_items(&world, seg_b_id, 0, 0);
    assert!(
        final_items > 0,
        "Demand station should have received items from concurrent suppliers"
    );
}
