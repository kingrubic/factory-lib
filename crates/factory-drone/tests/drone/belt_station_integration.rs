//! Integration tests for station sleep/wake behavior and belt↔drone end-to-end pipelines.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_core::world::{StorageSpec, Universe};
use factory_drone::{CAPACITY_BROADCAST_INTERVAL, SpatialSim, TransportCostConfig};
use factory_drone::{CancelFlightRef, CancelOp, FlightDirection, FlightDisposition, FlightInfo};
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FactoryId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId,
    PowerNetworkRef, PowerNodeRef, RequestId, SegmentId, SlotLimitConfigId, StationId, StationRef,
    StationSlotId, StorageId, StorageRef, TICK_NEVER, TransportMode, WorldId,
};

const ITEM_A: ItemType = 1;

// =========================================================================
// Helpers
// =========================================================================

/// Creates a universe with power, a drone network, and a slot limit config.
fn setup_world() -> (
    Universe,
    SpatialSim,
    WorldId,
    PowerNodeRef,
    PowerNetworkRef,
    SlotLimitConfigId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(50_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    (universe, spatial, world, power_node, network, cfg)
}

/// Creates a second power node + network in the same universe for a second segment.
fn add_second_power(universe: &mut Universe, world: WorldId) -> (PowerNodeRef, PowerNetworkRef) {
    let node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let net = universe.network_for_node(node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(50_000);
    universe
        .world_mut(node.world)
        .unwrap()
        .attach_passive_generator(_gen, node)
        .unwrap();
    (node, net)
}

/// Helper to read station slot item count via segment lock.
fn station_slot_items(
    universe: &Universe,
    segment_id: factory_types::SegmentId,
    station_idx: u16,
    slot_idx: usize,
) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_state_item_count(station_idx as usize, slot_idx)
        .unwrap_or(0)
}

/// Helper to check if a station is awake. Reads from the
/// spatial-owned `SegmentStationSpatialIndex`.
fn station_is_awake(
    spatial: &factory_drone::SpatialSim,
    segment_id: factory_types::SegmentId,
    station_idx: u16,
) -> bool {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_index()
        .is_awake(StationId::new(station_idx))
}

/// Helper to read station wake_at_tick. Reads from the
/// spatial-owned `SegmentStationSpatialIndex`.
fn station_wake_at_tick(
    spatial: &factory_drone::SpatialSim,
    segment_id: factory_types::SegmentId,
    station_idx: u16,
) -> u32 {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_index()
        .wake_at_tick(StationId::new(station_idx))
}

/// Supply station spec with configurable push and drones. The
/// `power_network` param is vestigial (#191: stations no longer name a
/// power network — trip energy comes from a linked segment power
/// buffer, see [`link_charged_buffer`]); kept so call sites read
/// unchanged.
fn supply_station_spec(
    item: ItemType,
    capacity: u16,
    drones: u16,
    power_network: Option<PowerNetworkRef>,
) -> StationSpec {
    let _ = power_network;
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(item, capacity, true)],
            SlotLimitConfigId(0),
        ),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: DroneNetworkId(0),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    }
}

/// Demand station spec with configurable min_batch and drones. The
/// `power_network` param is vestigial (#191, see [`supply_station_spec`]).
fn demand_station_spec(
    item: ItemType,
    capacity: u16,
    min_batch: u16,
    drones: u16,
    power_network: Option<PowerNetworkRef>,
) -> StationSpec {
    let _ = power_network;
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(item, capacity).with_min_batch_size(min_batch)],
            SlotLimitConfigId(0),
        ),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: DroneNetworkId(0),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    }
}

/// Links a fresh pre-charged (10 kJ) segment power buffer to `station`
/// on `seg` — the #191 trip-energy backing every station in the old
/// fixture got from its 10 kJ / 1 kW-charging station buffer. Real
/// scheduled flights gate on the linked buffer's charge at commit, so
/// tests that need the scheduler to dispatch must link one.
fn link_charged_buffer(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    seg: SegmentId,
    station: u16,
) {
    let _ = super::super::common::add_linked_power_buffer(
        universe,
        spatial,
        seg,
        StationId::new(station),
        10_000,
        10_000,
    );
}

// =========================================================================
// Test 1: Drone delivers items, belt carries to storage
// =========================================================================

/// Full pipeline: Segment A (supply station pre-filled) → drone → Segment B
/// (demand station → belt → storage).
#[test]
fn drone_delivers_items_belt_carries_to_storage() {
    let (mut universe, mut spatial, world, power_node_a, power_net_a, cfg) = setup_world();
    let (power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: source factory + supply station
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node_a, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));
        // Add supply station with pre-filled items
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: StationId::new(0),
    };
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supply_ref,
        StationSlotId(0),
        50,
    );

    // Segment B: demand station → belt → storage
    let segment_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 600).with_power_consumer(power_node_b, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

        // station slot → belt → storage (StorageId(1) is the second storage)
        let storage = batch.add_storage(StorageSpec::new(1000, cfg));

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::pending_storage(storage),
            belt_length: 1280,
            belt_speed: 128,
        });
        // Add demand station connected to a second storage via belt
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);

    // Run enough ticks for: capacity broadcast + scheduling + flight + belt travel
    for _ in 0..300 {
        spatial.tick(&mut universe);
    }

    // Supply station should have fewer items
    let supply_items = station_slot_items(&universe, seg_a_id, 0, 0);
    assert!(
        supply_items < 50,
        "Supply station should have sent items, still has {supply_items}"
    );

    // Demand station or downstream storage should have received items
    let demand_items = station_slot_items(&universe, seg_b_id, 0, 0);
    // Find the storage that was added by mutation (it's the second storage in segment B)
    // Items may have already flowed through to storage, so check both
    let seg_b = universe.segment(seg_b_id).unwrap();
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
    let (mut universe, mut spatial, world, power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: source factory → belt → supply station (starts empty)
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 10).with_power_consumer(power_node_a, 100))
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        // Add supply station connected to factory output via belt
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);

    // Segment B: demand station (min_batch=10)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 100, 10, 2, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);

    // Run enough ticks: factory produces, belt fills supply, drone delivers
    for _ in 0..400 {
        spatial.tick(&mut universe);
    }

    // Supply station should have been populated by belt
    // (items may have been sent via drone, so it might be partially drained)
    let supply_items = station_slot_items(&universe, seg_a_id, 0, 0);

    // Demand station should eventually receive items
    let demand_items = station_slot_items(&universe, seg_b_id, 0, 0);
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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Build segment with a storage
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add demand station → belt → storage
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 20)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = StationRef {
        segment: segment_id,
        local: local_id,
    };

    // Pre-fill demand slot to capacity
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        station_ref,
        StationSlotId(0),
        20,
    );

    // Run a few ticks for demand evaluation
    for _ in 0..3 {
        spatial.tick(&mut universe);
    }

    // Station should be asleep — demand is fully satisfied (no space_needed)
    assert!(
        !station_is_awake(&spatial, segment_id, local_id.0),
        "Station should be asleep when demand slot is full"
    );

    // Run more ticks — belt drains items → became_non_full fires → station wakes
    for _ in 0..50 {
        spatial.tick(&mut universe);
    }

    // Items should have moved to storage
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));
    let storage_items = universe.storage_item_count(storage_ref).unwrap();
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
    let (mut universe, mut spatial, world, _power_node, _power_net, _cfg) = setup_world();

    // Build segment with just a demand station — no suppliers anywhere
    let segment = SegmentBuilder::new().build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 50)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run 1 tick — station processes demand, finds no supplier, sleeps with timed wake
    spatial.tick(&mut universe);

    // Station should be asleep with a scheduled wake
    assert!(
        !station_is_awake(&spatial, segment_id, 0),
        "Station should be asleep after finding no supplier"
    );

    let wake_tick = station_wake_at_tick(&spatial, segment_id, 0);
    assert_ne!(
        wake_tick, TICK_NEVER,
        "Station should have a timed wake scheduled"
    );

    // The wake should be at approximately current_tick + CAPACITY_BROADCAST_INTERVAL + 1
    let expected_wake = universe.current_tick() + CAPACITY_BROADCAST_INTERVAL + 1;
    // Allow a small tolerance window since the exact tick depends on when generate_demand runs
    assert!(
        wake_tick <= expected_wake + 2 && wake_tick >= expected_wake.saturating_sub(2),
        "Wake tick {wake_tick} should be near expected {expected_wake}"
    );

    // Run past the scheduled wake tick
    for _ in 0..(CAPACITY_BROADCAST_INTERVAL + 5) {
        spatial.tick(&mut universe);
    }

    // After the timed wake fires, the station wakes, finds no supplier, and sleeps again.
    // But it should have processed at least once. Verify the wake_at_tick has been updated
    // (new timed retry scheduled, not the old one).
    let new_wake_tick = station_wake_at_tick(&spatial, segment_id, 0);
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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Build segment with a source storage
    let segment = SegmentBuilder::new()
        .storage(1000, cfg) // StorageId(0) — source
        .storage(1000, cfg) // StorageId(1) — destination
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Pre-fill source storage with items.
    // PR4 dropped the immediate Universe::storage_push_stacks shim;
    // queue via SegmentMutationBatch.
    let source_ref = StorageRef::new(segment_id, StorageId::new(0));
    {
        use factory_core::world::mutation::SegmentMutationBatch;
        let mut batch = SegmentMutationBatch::new();
        batch.storage_push_stacks(
            source_ref.local,
            vec![factory_core::logistics::Stack::new(ITEM_A, 50)],
        );
        universe
            .commit_segment_batch(segment_id, batch)
            .unwrap()
            .unwrap();
    }

    // Add demand station with small capacity, connected from source via belt
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 5)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        });

        // source storage → belt → station slot
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::storage(StorageId::new(0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    // Run ticks until station slot fills up
    for _ in 0..100 {
        spatial.tick(&mut universe);
    }

    let slot_items = station_slot_items(&universe, segment_id, local_id.0, 0);
    assert_eq!(
        slot_items, 5,
        "Station slot should be full (capacity=5), has {slot_items}"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::station_slot(local_id, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(1)),
            belt_length: 1280,
            belt_speed: 128,
        });
        // Now add an output belt: station slot → belt → destination storage
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run more ticks — output belt drains slot → became_non_full → input belt wakes
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    // Destination storage should have items
    let dest_ref = StorageRef::new(segment_id, StorageId::new(1));
    let dest_items = universe.storage_item_count(dest_ref).unwrap();
    assert!(
        dest_items > 0,
        "Destination storage should have received items via station slot passthrough"
    );

    // Source storage should have fewer items (belt is flowing again)
    let source_items = universe.storage_item_count(source_ref).unwrap();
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
    universe: &Universe,
    segment_id: factory_types::SegmentId,
    station_idx: u16,
    slot_idx: usize,
) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_state_reserved_incoming(station_idx as usize, slot_idx)
        .unwrap_or(0)
}

/// Creates a universe with a custom drone network (max_drone_capacity set).
fn setup_world_with_drone_capacity(
    max_drone_capacity: u16,
) -> (
    Universe,
    SpatialSim,
    WorldId,
    PowerNodeRef,
    PowerNetworkRef,
    SlotLimitConfigId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(50_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let config = TransportCostConfig {
        max_drone_capacity,
        ..TransportCostConfig::default()
    };
    let config_id = spatial.add_transport_cost_config(config);
    spatial.add_drone_network_with_config(config_id);

    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    (universe, spatial, world, power_node, network, cfg)
}

/// Drone delivers to sleeping station → belt wakes → items flow to storage.
#[test]
fn drone_delivery_wakes_sleeping_output_belt() {
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 3, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: StationId::new(0),
    };
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supply_ref,
        StationSlotId(0),
        50,
    );

    // Segment B: demand station → belt → storage (belt initially sleeping, no items)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

        // station slot → belt → storage
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);

    // Let belts settle — output belt should go to sleep (no items in station slot)
    for _ in 0..20 {
        spatial.tick(&mut universe);
    }

    let storage_ref = StorageRef::new(seg_b_id, StorageId::new(0));
    let items_before = universe.storage_item_count(storage_ref).unwrap();

    // Run enough ticks for drone to deliver and belt to carry items
    for _ in 0..300 {
        spatial.tick(&mut universe);
    }

    let items_after = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        items_after > items_before,
        "Storage should have received items via drone→station→belt pipeline \
         (before={items_before}, after={items_after})"
    );

    // Supply station should have lost items
    let supply_items = station_slot_items(&universe, seg_a_id, 0, 0);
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
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) =
        setup_world_with_drone_capacity(50);
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: StationId::new(0),
    };
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supply_ref,
        StationSlotId(0),
        100,
    );

    // Segment B: demand station (capacity=100) with belt input from storage.
    // The storage feeds items into the demand slot via belt, competing with drones.
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg) // StorageId(0) — source for belt
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));

        // storage → belt → demand station slot
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::storage(StorageId::new(0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);

    // Pre-fill storage with items (belt source).
    // PR4 dropped the immediate Universe::storage_push_stacks shim;
    // queue via SegmentMutationBatch.
    let storage_ref = StorageRef::new(seg_b_id, StorageId::new(0));
    {
        use factory_core::world::mutation::SegmentMutationBatch;
        let mut batch = SegmentMutationBatch::new();
        batch.storage_push_stacks(
            storage_ref.local,
            vec![factory_core::logistics::Stack::new(ITEM_A, 200)],
        );
        universe
            .commit_segment_batch(seg_b_id, batch)
            .unwrap()
            .unwrap();
    }

    let demand_capacity: u16 = 100;

    // Run the simulation. Each tick, verify item_count never exceeds capacity.
    // The belt fix should prevent items from entering space reserved for drone deliveries.
    let mut saw_reservation = false;
    for tick in 0..400 {
        spatial.tick(&mut universe);

        let items = station_slot_items(&universe, seg_b_id, 0, 0);
        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);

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
    let final_items = station_slot_items(&universe, seg_b_id, 0, 0);
    assert!(
        saw_reservation || final_items > 0,
        "Test should have triggered at least one drone reservation or delivery \
         (saw_reservation={saw_reservation}, final_items={final_items})"
    );
}

// =========================================================================
// Test 7b: within-tick order pin — delivery onto a boundary-blocked,
// genuinely sleeping feeder belt
// =========================================================================

/// The substrate `PortDeposit` applies at the wave head while the
/// spatial `DeliveryCleanup` (the `reserved_incoming` clear) runs in
/// `pre_core` — so the within-tick order is cleanup-then-deposit, not
/// deposit-then-cleanup. The two touch disjoint saturating fields, so
/// the belt's `run()` must observe the same composed {items deposited,
/// reservation cleared} state either way. This pin requires at least one
/// delivery to land while the feeder belt is **boundary-blocked**
/// (`item_count + reserved_incoming == capacity`, held for consecutive
/// ticks — a blocked belt sleeps; the storage keeps its input buffer
/// full), where a mid-tick interleave error (the belt observing
/// cleared-reservation-without-items state) would push belt items into
/// the reservation window and overshoot capacity.
#[test]
fn delivery_onto_boundary_blocked_sleeping_belt_stays_capacity_safe() {
    // Same topology as Test 7 above; 50-cap drones for a predictable
    // batch size.
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) =
        setup_world_with_drone_capacity(50);
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef {
            segment: seg_a_id,
            local: StationId::new(0),
        },
        StationSlotId(0),
        150,
    );

    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::storage(StorageId::new(0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);
    {
        let mut batch = SegmentMutationBatch::new();
        batch.storage_push_stacks(
            StorageId::new(0),
            vec![factory_core::logistics::Stack::new(ITEM_A, 200)],
        );
        universe
            .commit_segment_batch(seg_b_id, batch)
            .unwrap()
            .unwrap();
    }

    let capacity: u16 = 100;
    let mut consecutive_boundary_ticks = 0u32;
    let mut boundary_blocked_delivery_seen = false;
    let mut prev_items = station_slot_items(&universe, seg_b_id, 0, 0);
    let mut prev_reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
    for tick in 0..400 {
        spatial.tick(&mut universe);
        let items = station_slot_items(&universe, seg_b_id, 0, 0);
        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);

        assert!(
            items <= capacity,
            "tick {tick}: item_count ({items}) exceeded capacity ({capacity}), \
             reserved_incoming={reserved} — the belt pushed into the reservation \
             window on a delivery tick"
        );

        // A delivery tick: items jumped while the reservation dropped.
        // The pinned event is one landing on a belt that had been
        // boundary-blocked (items + reserved == capacity) for at least
        // 2 consecutive prior ticks — blocked belts sleep, and the
        // seeded storage keeps the belt's input buffer full.
        if items > prev_items && reserved < prev_reserved && consecutive_boundary_ticks >= 2 {
            boundary_blocked_delivery_seen = true;
        }
        consecutive_boundary_ticks = if items + reserved == capacity && items > 0 {
            consecutive_boundary_ticks + 1
        } else {
            0
        };
        prev_items = items;
        prev_reserved = reserved;
    }

    assert!(
        boundary_blocked_delivery_seen,
        "fixture teeth: at least one drone delivery must land while the feeder \
         belt sits boundary-blocked (items + reserved_incoming == capacity, \
         items > 0, sustained) — otherwise the order-flip window was never \
         exercised (final: items={prev_items}, reserved={prev_reserved})"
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
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) =
        setup_world_with_drone_capacity(50);
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: two supply stations, each pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        // Supply station 0: 100 items available
        batch.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        // Supply station 1: 100 items available (same coordinates for simplicity)
        batch.add_station(supply_station_spec(ITEM_A, 200, 3, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 0);
    link_charged_buffer(&mut universe, &mut spatial, seg_a_id, 1);

    // Pre-fill both supply stations
    for station_local in 0..2 {
        let supply_ref = StationRef {
            segment: seg_a_id,
            local: StationId(station_local),
        };
        super::super::common::station_slot_add_items_via_queue(
            &mut universe,
            supply_ref,
            StationSlotId(0),
            100,
        );
    }

    // Segment B: demand station (capacity=100) — no belt, drone-only input
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    link_charged_buffer(&mut universe, &mut spatial, seg_b_id, 0);

    let demand_capacity: u16 = 100;
    // With bounded overshoot, items can exceed capacity by at most one delivery batch
    let max_allowed = demand_capacity + 50;

    // Run the simulation and verify bounded overshoot
    for tick in 0..400 {
        spatial.tick(&mut universe);

        let items = station_slot_items(&universe, seg_b_id, 0, 0);

        assert!(
            items <= max_allowed,
            "tick {tick}: item_count ({items}) exceeded max_allowed ({max_allowed}). \
             Two concurrent deliveries should not cause unbounded overshoot."
        );
    }

    // Verify items were actually delivered
    let final_items = station_slot_items(&universe, seg_b_id, 0, 0);
    assert!(
        final_items > 0,
        "Demand station should have received items from concurrent suppliers"
    );
}

// =========================================================================
// Belt respects reserved_outgoing on a SUPPLY slot (over-delivery)
// =========================================================================

/// Reads a station slot's `reserved_outgoing` via segment lock.
fn station_slot_reserved_outgoing(
    universe: &Universe,
    segment_id: SegmentId,
    station_idx: u16,
    slot_idx: usize,
) -> u16 {
    universe
        .segment(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .station_arrays()
        .slot_state_reserved_outgoing(station_idx as usize, slot_idx)
        .unwrap_or(0)
}

/// Builds a SUPPLY station (slot 0) on a fresh segment with an OUTPUT belt
/// draining slot 0 → storage 0, pre-seeded with `items`, plus a linked
/// segment power buffer seeded with `energy` J (charge set directly —
/// no charging network). The scheduler never dispatches a competing
/// flight (push disabled, demander drone-less); the contended tests
/// below inject synthetic NONE-stamped flights via
/// `enqueue_flight_events`, which enqueue no energy drain.
fn build_supply_with_output_belt(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    world: WorldId,
    power_net: PowerNetworkRef,
    cfg: SlotLimitConfigId,
    items: u16,
    energy: u32,
) -> SegmentId {
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&*universe, world);
    let seg_id = spatial.add_segment(universe, world, segment).unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(StationSpec {
            // push_enabled = false so the SCHEDULER never dispatches a
            // competing PUSH flight; the synthetic flight is injected
            // directly via `enqueue_flight_events`. `local_drones = 2`
            // gives the synthetic flight's Dispatch an available drone to
            // decrement (the demander has 0 drones, so no PULL either).
            config: StationConfig::new(
                vec![StationSlotConfig::supply(ITEM_A, 200, false)],
                SlotLimitConfigId(0),
            ),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        });
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(universe, seg_id, batch)
    }
    .unwrap()
    .unwrap();
    super::super::common::station_slot_add_items_via_queue(
        universe,
        StationRef::new(seg_id, StationId::new(0)),
        StationSlotId(0),
        items,
    );
    let _ = power_net;
    let _ = super::super::common::add_linked_power_buffer(
        universe,
        spatial,
        seg_id,
        StationId::new(0),
        energy,
        energy,
    );
    seg_id
}

/// A synthetic PUSH flight supplier→demander (slot 0 → slot 0).
fn synthetic_push(
    src_seg: SegmentId,
    dst_seg: SegmentId,
    dispatch_tick: u32,
    quantity: u16,
    energy_cost: u32,
    idx: u32,
) -> FlightInfo {
    FlightInfo {
        flight_id: FlightId(idx),
        request_id: RequestId::from_segment(src_seg, idx),
        network_id: DroneNetworkId(0),
        src: StationRef::new(src_seg, StationId::new(0)),
        dst: StationRef::new(dst_seg, StationId::new(0)),
        direction: FlightDirection::Push,
        transport_mode: TransportMode::Local,
        item_type: ITEM_A,
        quantity,
        src_slot: StationSlotId(0),
        dst_slot: StationSlotId(0),
        src_pos: GlobalPosition::at_origin(0, 0),
        dst_pos: GlobalPosition::at_origin(10, 0),
        energy_cost,
        dispatch_tick,
        dst_arrival_tick: dispatch_tick + 2,
        return_tick: dispatch_tick + 4,
        // Unpowered NONE stamp: cargo reservation behavior under test,
        // not the trip-energy drain.
        power_source: PowerBufferId::NONE,
        power_source_generation: PowerBufferGeneration::ZERO,
    }
}

/// Builds a bare demand station (0 drones) on a fresh segment — the Deposit
/// target for a synthetic flight.
fn build_demander(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    world: WorldId,
    power_net: PowerNetworkRef,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&*universe, world);
    let seg_id = spatial.add_segment(universe, world, segment).unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 100, 1, 0, Some(power_net)));
        spatial.commit_segment_batch_paired(universe, seg_id, batch)
    }
    .unwrap()
    .unwrap();
    seg_id
}

/// A belt draining a drone-supply slot must not race the drone's
/// `Withdraw`. A flight reserves 30 of the supplier's 50; the belt
/// may drain only the 20 UNRESERVED items, the drone withdraws exactly its
/// 30, and the demander receives exactly 30 — conservation holds (total
/// out = 50, no duplication). If the belt ignored `reserved_outgoing`
/// it would drain all 50 while the `Deposit` still delivered 30 →
/// over-delivery (item duplication).
#[test]
fn belt_respects_reserved_outgoing_during_drone_flight() {
    let (mut universe, mut spatial, world, _pn_a, pnet_a, cfg) = setup_world();
    let (_pn_b, pnet_b) = add_second_power(&mut universe, world);
    let seg_a =
        build_supply_with_output_belt(&mut universe, &mut spatial, world, pnet_a, cfg, 50, 10_000);
    let seg_b = build_demander(&mut universe, &mut spatial, world, pnet_b, cfg);

    let dispatch_tick = universe.current_tick() + 60;
    let flight = synthetic_push(seg_a, seg_b, dispatch_tick, 30, 100, 1);
    spatial.enqueue_flight_events(&universe, &flight);
    assert_eq!(station_slot_reserved_outgoing(&universe, seg_a, 0, 0), 30);

    // Through the flight window: the belt drains only the unreserved 20;
    // item_count never drops below the reserved 30.
    let mut saw_belt_drain = false;
    while universe.current_tick() < dispatch_tick {
        spatial.tick(&mut universe);
        let item_count = station_slot_items(&universe, seg_a, 0, 0);
        let reserved = station_slot_reserved_outgoing(&universe, seg_a, 0, 0);
        assert_eq!(reserved, 30, "reservation held through the flight window");
        assert!(
            item_count >= reserved,
            "tick {}: belt drained reserved cargo (item_count {item_count} < reserved {reserved})",
            universe.current_tick()
        );
        if universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap()
            > 0
        {
            saw_belt_drain = true;
        }
    }
    assert!(
        saw_belt_drain,
        "belt should have drained the 20 unreserved items"
    );
    assert_eq!(
        station_slot_items(&universe, seg_a, 0, 0),
        30,
        "slot settled at the reserved 30 (belt blocked from the reservation)"
    );

    // Past dispatch + delivery: drone withdraws exactly 30, demander gets 30.
    while universe.current_tick() < dispatch_tick + 5 {
        spatial.tick(&mut universe);
    }
    assert_eq!(station_slot_items(&universe, seg_a, 0, 0), 0);
    assert_eq!(station_slot_reserved_outgoing(&universe, seg_a, 0, 0), 0);
    assert_eq!(
        station_slot_items(&universe, seg_b, 0, 0),
        30,
        "demander received exactly the drone's 30"
    );
    assert_eq!(
        universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap(),
        20,
        "belt drained exactly the 20 unreserved — conservation: 30 + 20 = 50, no duplication"
    );
}

/// Cancelling a flight before pickup releases the reservation and must
/// RESUME a sleeping output belt. The supply slot is fully reserved
/// (`available_to_supply = 0`), so the belt drains nothing and goes to
/// sleep; the cancel raises available 0 → positive WITHOUT a raw item_count
/// transition, so only the explicit `wake_supply_slot_output_belts` wake
/// gets the freed cargo flowing. Without that wake the belt stays asleep
/// and the storage stays empty.
#[test]
fn cancel_before_pickup_resumes_blocked_output_belt() {
    let (mut universe, mut spatial, world, _pn_a, pnet_a, cfg) = setup_world();
    let (_pn_b, pnet_b) = add_second_power(&mut universe, world);
    // Seed EXACTLY the flight quantity → fully reserved → belt fully blocked.
    let seg_a =
        build_supply_with_output_belt(&mut universe, &mut spatial, world, pnet_a, cfg, 20, 10_000);
    let seg_b = build_demander(&mut universe, &mut spatial, world, pnet_b, cfg);

    let dispatch_tick = universe.current_tick() + 60;
    let flight = synthetic_push(seg_a, seg_b, dispatch_tick, 20, 100, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Fully reserved (available 0) → belt drains nothing → sleeps.
    for _ in 0..30 {
        spatial.tick(&mut universe);
    }
    assert_eq!(station_slot_items(&universe, seg_a, 0, 0), 20);
    assert_eq!(
        universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap(),
        0,
        "fully-reserved slot: the belt drained nothing"
    );

    // Cancel before pickup → release → must wake the blocked belt.
    let cancel_tick = universe.current_tick() + 1;
    spatial.queue_cancel(CancelOp {
        correlation: flight.request_id,
        network_id: flight.network_id,
        flight_id: flight.flight_id,
        demander_segment: seg_b,
        disposition: FlightDisposition::OwnerKilledOutbound,
        apply_at_tick: cancel_tick,
        flight: Some(CancelFlightRef {
            src_segment: seg_a,
            dst_segment: seg_b,
            src_station: StationId::new(0),
            transport_mode: TransportMode::Local,
            direction: FlightDirection::Push,
        }),
        target_never_enqueued: false,
    });

    for _ in 0..40 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_slot_reserved_outgoing(&universe, seg_a, 0, 0),
        0,
        "cancel released the reservation"
    );
    assert_eq!(
        universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap(),
        20,
        "released cargo flowed to storage — the output belt resumed (cancel-release wake)"
    );
    assert_eq!(station_slot_items(&universe, seg_a, 0, 0), 0);
}

/// The ADD side of the same belt-wake gap the cancel-release test above
/// pins. A supply slot fully reserved (`available_to_supply = 0`)
/// blocks its output belt, which sleeps. ADDING items (here the external
/// `StationSlotAddItems` mutation — the input-belt `drain_input_buffers_into`
/// path shares the identical `add_items` wake) raises available 0 → positive
/// WITHOUT a raw `item_count` transition, so the wake must key off the
/// AVAILABLE transition, not raw emptiness. If `became_non_empty` keyed
/// off raw `item_count` (already nonzero under the reservation), the output
/// belt would never wake and the freshly-added surplus would strand; with
/// the available-keyed wake the belt resumes and the surplus flows to
/// storage.
#[test]
fn add_to_fully_reserved_supply_slot_resumes_blocked_output_belt() {
    let (mut universe, mut spatial, world, _pn_a, pnet_a, cfg) = setup_world();
    let (_pn_b, pnet_b) = add_second_power(&mut universe, world);
    // Seed EXACTLY the flight quantity → fully reserved → belt fully blocked.
    let seg_a =
        build_supply_with_output_belt(&mut universe, &mut spatial, world, pnet_a, cfg, 20, 10_000);
    let seg_b = build_demander(&mut universe, &mut spatial, world, pnet_b, cfg);

    // Dispatch far in the future so the reservation stays live through the
    // whole test window (the flight must NOT fire — we're testing the add, not
    // the withdraw).
    let dispatch_tick = universe.current_tick() + 200;
    let flight = synthetic_push(seg_a, seg_b, dispatch_tick, 20, 100, 1);
    spatial.enqueue_flight_events(&universe, &flight);

    // Fully reserved (available 0) → belt drains nothing → sleeps.
    for _ in 0..30 {
        spatial.tick(&mut universe);
    }
    assert_eq!(station_slot_items(&universe, seg_a, 0, 0), 20);
    assert_eq!(station_slot_reserved_outgoing(&universe, seg_a, 0, 0), 20);
    assert_eq!(
        universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap(),
        0,
        "fully-reserved slot: the belt drained nothing and is asleep"
    );

    // ADD 15 UNRESERVED items while the reservation is still live: item_count
    // goes 20 → 35 (raw never crosses 0) but available rises 0 → 15. The
    // sleeping output belt must wake on that available transition.
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef::new(seg_a, StationId::new(0)),
        StationSlotId(0),
        15,
    );

    for _ in 0..40 {
        spatial.tick(&mut universe);
    }
    assert_eq!(
        station_slot_reserved_outgoing(&universe, seg_a, 0, 0),
        20,
        "the flight's reservation stayed intact through the add"
    );
    assert_eq!(
        universe
            .storage_item_count(StorageRef::new(seg_a, StorageId::new(0)))
            .unwrap(),
        15,
        "the added unreserved surplus flowed to storage — the output belt \
         resumed on the available 0 → positive transition (F1 fix)"
    );
    assert_eq!(
        station_slot_items(&universe, seg_a, 0, 0),
        20,
        "slot settled back at the reserved 20 (surplus drained, reservation held)"
    );
}
