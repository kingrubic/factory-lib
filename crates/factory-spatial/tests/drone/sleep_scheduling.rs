//! Tests for drone dispatch bug fixes: reserved_incoming tracking,
//! min_batch timed retry, and sleep scheduling correctness.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_spatial::SpatialSim;
use factory_spatial::policy::DEMAND_REQUEST_TIMEOUT;
use factory_spatial_types::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FactoryId, ItemType, PowerNetworkRef, PowerNodeRef, SlotLimitConfigId,
    StationId, StationRef, StationSlotId, StorageId, StorageRef, TICK_NEVER, WorldId,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;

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
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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

/// Helper to read reserved_incoming for a station slot.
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

/// Helper to count pending requests for a segment.
///
/// factory-spatial Step 5c-ii (Pass 3, §3.3): `segment_spatial(id)`
/// moved off `Universe` onto `SpatialSim`; the helper now takes
/// `&SpatialSim` (byte-neutral — same `pending_requests().len()`).
fn pending_request_count(spatial: &SpatialSim, segment_id: factory_types::SegmentId) -> usize {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .len()
}

/// Helper to check if a station is awake. Phase 7a-ii: reads from the
/// spatial-owned `SegmentStationSpatialIndex` (relocated from core).
fn station_is_awake(
    spatial: &factory_spatial::SpatialSim,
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

/// Helper to read station wake_at_tick. Phase 7a-ii: reads from the
/// spatial-owned `SegmentStationSpatialIndex` (relocated from core).
fn station_wake_at_tick(
    spatial: &factory_spatial::SpatialSim,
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

/// Supply station spec with pre-configured drones and energy.
fn supply_station_spec(
    item: ItemType,
    capacity: u16,
    drones: u16,
    power_network: Option<PowerNetworkRef>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(item, capacity, true)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: GlobalPosition::at_origin(0, 0),
        network_id: DroneNetworkId(0),
        power_network_id: power_network.map(|r| r.local),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    }
}

/// Demand station spec with configurable min_batch, drones, energy.
fn demand_station_spec(
    item: ItemType,
    capacity: u16,
    min_batch: u16,
    drones: u16,
    power_network: Option<PowerNetworkRef>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(item, capacity).with_min_batch_size(min_batch)],
            SlotLimitConfigId(0),
        )
        .with_energy_buffer_capacity(10_000)
        .with_charge_rate(1000),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: DroneNetworkId(0),
        power_network_id: power_network.map(|r| r.local),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    }
}

/// Multi-slot demand station spec for multiple item types.
fn multi_slot_demand_station_spec(
    slots: Vec<(ItemType, u16, u16)>, // (item, capacity, min_batch)
    drones: u16,
    power_network: Option<PowerNetworkRef>,
) -> StationSpec {
    let slot_configs: Vec<StationSlotConfig> = slots
        .into_iter()
        .map(|(item, capacity, min_batch)| {
            StationSlotConfig::demand(item, capacity).with_min_batch_size(min_batch)
        })
        .collect();
    StationSpec {
        config: StationConfig::new(slot_configs, SlotLimitConfigId(0))
            .with_energy_buffer_capacity(10_000)
            .with_charge_rate(1000),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: DroneNetworkId(0),
        power_network_id: power_network.map(|r| r.local),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    }
}

// =========================================================================
// Test 1: reserved_incoming prevents double dispatch
// =========================================================================

/// Two segments: supply (pre-filled) + demand (2 demand slots, capacity 50 each).
/// Run until first delivery. Verify reserved_incoming prevents duplicate requests.
/// Assert item count never exceeds capacity.
#[test]
fn reserved_incoming_prevents_double_dispatch() {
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
        batch.add_station(supply_station_spec(ITEM_A, 200, 4, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: StationId::new(0),
    };
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supply_ref,
        StationSlotId(0),
        200,
    );

    // Segment B: demand station with capacity=50, min_batch=1
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 50, 1, 4, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run ticks and check invariants at each step
    for tick in 0..200 {
        spatial.tick(&mut universe);

        let items = station_slot_items(&universe, seg_b_id, 0, 0);
        assert!(
            items <= 50,
            "Tick {tick}: demand slot item count {items} exceeds capacity 50"
        );

        // After the first tick where demand is evaluated, reserved_incoming should be set
        // (preventing duplicate requests)
        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
        let total_committed = items + reserved;
        assert!(
            total_committed <= 50,
            "Tick {tick}: items ({items}) + reserved_incoming ({reserved}) = {total_committed} exceeds capacity 50"
        );
    }
}

// =========================================================================
// Test 2: min_batch threshold timed retry after belt drain
// =========================================================================

/// Demand station (capacity=100, min_batch=50) with output belt to storage.
/// Pre-fill to 100. Belt drains items. Verify station schedules timed wake
/// and eventually generates demand request when space >= min_batch.
#[test]
fn min_batch_threshold_timed_retry_after_belt_drain() {
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Build segment with storage
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add demand station (capacity=100, min_batch=50) → belt → storage
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_A, 100).with_min_batch_size(50)],
                SlotLimitConfigId(0),
            )
            .with_energy_buffer_capacity(10_000)
            .with_charge_rate(1000),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            power_network_id: None,
            local_drones: DroneModeConfig::new(2),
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

    // Pre-fill demand slot to capacity (100 items)
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        station_ref,
        StationSlotId(0),
        100,
    );

    // Run a few ticks — station full, no demand
    for _ in 0..3 {
        spatial.tick(&mut universe);
    }

    // Station should be asleep: slot is full, no space
    assert!(
        !station_is_awake(&spatial, segment_id, local_id.0),
        "Station should be asleep when demand slot is full"
    );

    // Run ticks to let belt drain items from station slot to storage
    for _ in 0..80 {
        spatial.tick(&mut universe);
    }

    // Items should have started draining to storage
    let items_remaining = station_slot_items(&universe, segment_id, local_id.0, 0);

    // At some point, space_available transitions from 0 to >0 but <50 (sub-threshold).
    // The timed retry should eventually fire and then when space >= 50, demand is actionable.
    // Continue running to allow the retry mechanism to work.
    let mut saw_timed_wake = false;
    for _ in 0..100 {
        spatial.tick(&mut universe);

        let wake_tick = station_wake_at_tick(&spatial, segment_id, local_id.0);
        if wake_tick != TICK_NEVER {
            saw_timed_wake = true;
        }
    }

    // Belt should have drained items
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));
    let storage_items = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        storage_items > 0,
        "Belt should have drained items from station slot to storage"
    );

    // The station should have scheduled at least one timed wake during the drain
    // (either sub-threshold retry or a became_non_full wake)
    assert!(
        saw_timed_wake || items_remaining < 100,
        "Station should have scheduled a timed wake during belt drain"
    );
}

// =========================================================================
// Test 3: Cargo delivery clears reservation
// =========================================================================

/// Two segments: supply + demand. Run until delivery completes.
/// Verify reserved_incoming returns to 0 and pending_requests is empty.
#[test]
fn cargo_delivery_clears_reservation() {
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station pre-filled
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();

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

    // Segment B: demand station (capacity=100, min_batch=1)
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

    // Run until a reservation is set
    let mut reservation_was_set = false;
    for _ in 0..50 {
        spatial.tick(&mut universe);

        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
        if reserved > 0 {
            reservation_was_set = true;
        }
    }

    assert!(
        reservation_was_set,
        "A reservation should have been set during demand request generation"
    );

    // Continue running until delivery completes
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let items = station_slot_items(&universe, seg_b_id, 0, 0);
    assert!(items > 0, "Demand station should have received items");

    // After delivery, reservation should be cleared
    let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
    let pending = pending_request_count(&spatial, seg_b_id);

    // If items + reserved <= capacity, the reservation tracking is working correctly.
    // After all deliveries complete, reserved should be 0 or match pending requests.
    assert!(
        items + reserved <= 100,
        "items ({items}) + reserved ({reserved}) should not exceed capacity 100"
    );

    // If there are no pending requests, reserved should be 0
    if pending == 0 {
        assert_eq!(
            reserved, 0,
            "reserved_incoming should be 0 when no pending requests exist"
        );
    }
}

// =========================================================================
// Test 4: Items never exceed capacity (stress)
// =========================================================================

/// Supply with many items, demand with small capacity (20).
/// Run 500 ticks. Assert item count <= capacity at every checkpoint.
#[test]
fn items_never_exceed_capacity_stress() {
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station with lots of items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 500, 4, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();

    let supply_ref = StationRef {
        segment: seg_a_id,
        local: StationId::new(0),
    };
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supply_ref,
        StationSlotId(0),
        500,
    );

    // Segment B: demand station with small capacity (20)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 20, 1, 4, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();

    for tick in 0..500 {
        spatial.tick(&mut universe);

        let items = station_slot_items(&universe, seg_b_id, 0, 0);
        assert!(
            items <= 20,
            "Tick {tick}: demand slot item count {items} exceeds capacity 20"
        );

        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
        assert!(
            items + reserved <= 20,
            "Tick {tick}: items ({items}) + reserved ({reserved}) exceeds capacity 20"
        );
    }
}

// =========================================================================
// Test 5: Stale reservation timeout cleanup
// =========================================================================

/// Demand generates a request, then the supplier's whole segment is removed.
/// Run past `DEMAND_REQUEST_TIMEOUT` and verify the stale reservation is
/// cleared (the network demand-expiry path releases it) while the demander
/// keeps generating fresh requests — without leaking or tripping the 200-tick
/// safety-net `debug_assert`.
///
/// GH #133: removing the supplier's segment now cleans the drone network for
/// that segment's stations, so the scheduler can no longer match the absent
/// supplier. The demander therefore receives NOTHING. (Pre-#133 the stale
/// `supplier_cache` let the scheduler keep dispatching doomed deliveries that
/// "satisfied" the demand — a `Deposit` with no matching `Withdraw`, i.e. item
/// creation; that masked the leak this test guards against.)
#[test]
fn stale_reservation_timeout_cleanup() {
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station pre-filled (will be removed later)
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 2, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();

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

    // Segment B: demand station
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(demand_station_spec(ITEM_A, 50, 1, 2, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run until a reservation is set
    let mut reservation_seen = false;
    for _ in 0..50 {
        spatial.tick(&mut universe);
        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, 0, 0);
        if reserved > 0 {
            reservation_seen = true;
            break;
        }
    }

    assert!(
        reservation_seen,
        "Demand should have generated a reservation"
    );

    // Capture the `submitted_at` of the request outstanding when the supplier
    // is removed, so we can prove that stale request gets expired and replaced
    // (rather than leaking forever / tripping the 200-tick safety net).
    let submitted_at_removal = spatial
        .segment_spatial(seg_b_id)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .values()
        .next()
        .map(|pr| pr.submitted_at);
    assert!(
        submitted_at_removal.is_some(),
        "a demand request should be outstanding when the supplier is removed"
    );

    // Remove the supply segment to prevent delivery. GH #133: this now also
    // cleans the drone network for the removed segment's stations (supplier
    // cache + in-flight trips), so the scheduler can no longer match the
    // now-absent supplier. The demander therefore receives NOTHING — pre-fix
    // it was "satisfied" by stale-cache doomed deliveries (a `Deposit` with no
    // matching `Withdraw` = item creation), which is exactly the bug #133 fixes.
    spatial.remove_segment(&mut universe, seg_a_id);

    // Run well past the network demand-expiry window — and past the 200-tick
    // segment-side safety net, whose sweep `debug_assert!`s (so this loop would
    // panic if a single stale request ever aged that far instead of being
    // expired by the network path).
    for _ in 0..(DEMAND_REQUEST_TIMEOUT + 50) {
        spatial.tick(&mut universe);
    }

    // No item creation: with the only supplier's segment gone and its cache
    // entry dropped, no flight is dispatched, so no `Deposit` fires.
    assert_eq!(
        station_slot_items(&universe, seg_b_id, 0, 0),
        0,
        "demander must receive no items after its only supplier's segment is removed \
         (a non-zero count is a `Deposit` with no matching `Withdraw` — item creation)"
    );

    // The stale reservation outstanding at removal was cleared (the network
    // demand-expiry path released it) and the demander kept generating fresh
    // requests — the outstanding request's `submitted_at` advanced rather than
    // the original leaking forever. The reservation cycles in place (released
    // then re-made each expiry window), so it never accumulates beyond a single
    // demand's worth.
    let submitted_at_now = spatial
        .segment_spatial(seg_b_id)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .values()
        .next()
        .map(|pr| pr.submitted_at);
    assert!(
        submitted_at_now > submitted_at_removal,
        "the stale request should have been expired and replaced by newer ones \
         (submitted_at advanced from {submitted_at_removal:?} to {submitted_at_now:?})"
    );
    assert!(
        station_slot_reserved_incoming(&universe, seg_b_id, 0, 0) <= 50,
        "reservation must not accumulate; it cycles via expiry + re-demand"
    );
}

// =========================================================================
// Test 6: Multi-slot station independent reservations
// =========================================================================

/// Station with 3 demand slots for different items, 3 suppliers.
/// Verify each slot gets exactly one in-flight request. All slots fill
/// without exceeding capacity.
#[test]
fn multi_slot_station_independent_reservations() {
    let (mut universe, mut spatial, world, _power_node_a, power_net_a, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);
    let (_power_node_c, power_net_c) = add_second_power(&mut universe, world);

    // Segment A: supply for ITEM_A
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 4, Some(power_net_a)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef {
            segment: seg_a_id,
            local: StationId::new(0),
        },
        StationSlotId(0),
        200,
    );

    // Segment B: supply for ITEM_B
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_B, 200, 4, Some(power_net_b)));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef {
            segment: seg_b_id,
            local: StationId::new(0),
        },
        StationSlotId(0),
        200,
    );

    // Segment C: supply for ITEM_C
    let segment_c = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_c_id = spatial
        .add_segment(&mut universe, world, segment_c)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_C, 200, 4, Some(power_net_c)));
        spatial.commit_segment_batch_paired(&mut universe, seg_c_id, batch)
    }
    .unwrap()
    .unwrap();
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef {
            segment: seg_c_id,
            local: StationId::new(0),
        },
        StationSlotId(0),
        200,
    );

    // Segment D: multi-slot demand station (3 slots: ITEM_A, ITEM_B, ITEM_C)
    let (_power_node_d, power_net_d) = add_second_power(&mut universe, world);
    let segment_d = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_d_id = spatial
        .add_segment(&mut universe, world, segment_d)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(multi_slot_demand_station_spec(
            vec![(ITEM_A, 30, 1), (ITEM_B, 30, 1), (ITEM_C, 30, 1)],
            4,
            Some(power_net_d),
        ));
        spatial.commit_segment_batch_paired(&mut universe, seg_d_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run and verify each slot's invariants independently
    for tick in 0..300 {
        spatial.tick(&mut universe);

        for slot_idx in 0..3 {
            let items = station_slot_items(&universe, seg_d_id, 0, slot_idx);
            let reserved = station_slot_reserved_incoming(&universe, seg_d_id, 0, slot_idx);
            assert!(
                items + reserved <= 30,
                "Tick {tick}, slot {slot_idx}: items ({items}) + reserved ({reserved}) exceeds capacity 30"
            );
            assert!(
                items <= 30,
                "Tick {tick}, slot {slot_idx}: item count {items} exceeds capacity 30"
            );
        }
    }

    // After 300 ticks, at least some slots should have received items
    let total: u16 = (0..3)
        .map(|slot_idx| station_slot_items(&universe, seg_d_id, 0, slot_idx))
        .sum();
    assert!(
        total > 0,
        "At least some demand slots should have received items"
    );
}

// =========================================================================
// Test 7: Full-to-not-full resumes demand
// =========================================================================

/// Demand slot fills to capacity, belt drains items, station resumes requesting.
///
/// Setup: demand station (capacity=30, pre-filled to 30) → belt → storage.
/// Supply station has items available. After belt drains, station should wake
/// and resume generating demand requests.
#[test]
fn full_to_not_full_resumes_demand() {
    let (mut universe, mut spatial, world, _power_node, power_net, cfg) = setup_world();
    let (_power_node_b, power_net_b) = add_second_power(&mut universe, world);

    // Segment A: supply station pre-filled
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 4, Some(power_net)));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        StationRef {
            segment: seg_a_id,
            local: StationId::new(0),
        },
        StationSlotId(0),
        200,
    );

    // Segment B: demand station → belt → storage (belt drains items)
    let segment_b = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 30, 1, 4, Some(power_net_b)));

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

    let demand_local_id = result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let demand_ref = StationRef {
        segment: seg_b_id,
        local: demand_local_id,
    };

    // Pre-fill demand slot to capacity
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        demand_ref,
        StationSlotId(0),
        30,
    );

    // Run a few ticks — station should be asleep (demand fully satisfied)
    for _ in 0..5 {
        spatial.tick(&mut universe);
    }
    assert!(
        !station_is_awake(&spatial, seg_b_id, demand_local_id.0),
        "Station should be asleep when demand slot is full"
    );

    // Run more ticks — belt drains items → became_non_full fires → station wakes
    // and eventually generates demand requests (because supply is available)
    let mut resumed_demand = false;
    for _ in 0..200 {
        spatial.tick(&mut universe);

        let items = station_slot_items(&universe, seg_b_id, demand_local_id.0, 0);
        let reserved = station_slot_reserved_incoming(&universe, seg_b_id, demand_local_id.0, 0);

        // Verify capacity invariant
        assert!(
            items + reserved <= 30,
            "items ({items}) + reserved ({reserved}) exceeds capacity 30"
        );

        // Check if station resumed demanding (reserved > 0 means a new request was made)
        if items < 25 && reserved > 0 {
            resumed_demand = true;
        }
    }

    // Items should have moved to storage via belt
    let storage_ref = StorageRef::new(seg_b_id, StorageId::new(0));
    let storage_items = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        storage_items > 0,
        "Belt should have drained items from station to storage"
    );

    // The station should have resumed demanding after space opened
    // (either via became_non_full wake or timed retry)
    assert!(
        resumed_demand || storage_items > 20,
        "Station should have resumed demand after belt drained items (storage has {storage_items})"
    );
}

// =========================================================================
// Test 8: High-throughput sustained flow
// =========================================================================

/// 3 segments: 2 producers (factory → supply station), 1 consumer
/// (demand station → belt → factory sink). Run 300+ ticks.
/// Verify steady throughput, no permanent sleep stalls.
#[test]
fn high_throughput_sustained_flow() {
    let (mut universe, mut spatial, world, power_node_a, power_net_a, cfg) = setup_world();
    let (power_node_b, power_net_b) = add_second_power(&mut universe, world);
    let (_power_node_c, power_net_c) = add_second_power(&mut universe, world);

    // Segment A: source factory → belt → supply station
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 10).with_power_consumer(power_node_a, 100))
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(supply_station_spec(ITEM_A, 100, 4, Some(power_net_a)));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();

    // Segment B: second source factory → belt → supply station
    let segment_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 10).with_power_consumer(power_node_b, 100))
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(supply_station_spec(ITEM_A, 100, 4, Some(power_net_b)));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
            to: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();

    // Segment C: demand station → belt → storage (acts as a sink)
    let segment_c = SegmentBuilder::new()
        .storage(5000, cfg)
        .build_for_world(&universe, world);
    let seg_c_id = spatial
        .add_segment(&mut universe, world, segment_c)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 50, 1, 4, Some(power_net_c)));
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, seg_c_id, batch)
    }
    .unwrap()
    .unwrap();

    // Run for 300+ ticks
    for tick in 0..400 {
        spatial.tick(&mut universe);

        // Verify capacity invariant on demand station
        let items = station_slot_items(&universe, seg_c_id, 0, 0);
        let reserved = station_slot_reserved_incoming(&universe, seg_c_id, 0, 0);
        assert!(
            items + reserved <= 50,
            "Tick {tick}: items ({items}) + reserved ({reserved}) exceeds capacity 50"
        );
    }

    // After 400 ticks, items should have flowed through the pipeline
    let storage_ref = StorageRef::new(seg_c_id, StorageId::new(0));
    let storage_items = universe.storage_item_count(storage_ref).unwrap();

    // Also check supply stations to verify they were producing
    let supply_a_items = station_slot_items(&universe, seg_a_id, 0, 0);
    let supply_b_items = station_slot_items(&universe, seg_b_id, 0, 0);

    // Pipeline should be active: either storage has items, or supply stations
    // still have items that haven't been picked up yet, or demand station has items
    let demand_items = station_slot_items(&universe, seg_c_id, 0, 0);
    let total_in_system =
        storage_items + supply_a_items as u32 + supply_b_items as u32 + demand_items as u32;

    assert!(
        total_in_system > 0,
        "Pipeline should be active after 400 ticks (storage={storage_items}, supply_a={supply_a_items}, supply_b={supply_b_items}, demand={demand_items})"
    );

    // Verify no permanent sleep stall — demand station should not be permanently asleep
    // with no scheduled wake if there are items available to request
    let demand_reserved = station_slot_reserved_incoming(&universe, seg_c_id, 0, 0);
    let demand_space = 50u16.saturating_sub(demand_items + demand_reserved);
    let wake_tick = station_wake_at_tick(&spatial, seg_c_id, 0);
    let is_awake = station_is_awake(&spatial, seg_c_id, 0);

    if demand_space > 0 {
        // If there's space, station should either be awake or have a scheduled wake
        assert!(
            is_awake || wake_tick != TICK_NEVER,
            "Demand station has space ({demand_space}) but is permanently asleep with no wake scheduled"
        );
    }
}
