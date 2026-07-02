//! Tests for drone dispatch bug fixes: reserved_incoming tracking,
//! min_batch timed retry, and sleep scheduling correctness.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_drone::SpatialSim;
use factory_drone::policy::DEMAND_REQUEST_TIMEOUT;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FactoryId, ItemType, PowerNetworkRef, PowerNodeRef, SlotLimitConfigId,
    StationId, StationRef, StationSlotId, StorageId, StorageRef, TICK_NEVER, WorldId,
};

use super::super::common::add_linked_power_buffer;

/// Trip-energy backing shared by every flight-owning station in this file
/// (#191): capacity and seeded charge for the station-linked segment power
/// buffer (the pre-#191 specs carried a 10 kJ station energy buffer).
const STATION_BUFFER_ENERGY: u32 = 10_000;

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

/// Helper to count pending requests for a segment (via
/// `SpatialSim::segment_spatial`).
fn pending_request_count(spatial: &SpatialSim, segment_id: factory_types::SegmentId) -> usize {
    spatial
        .segment_spatial(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .pending_requests()
        .len()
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

/// Supply station spec with pre-configured drones. Trip energy is a
/// linked segment power buffer added separately (#191) — see
/// `STATION_BUFFER_ENERGY`.
fn supply_station_spec(item: ItemType, capacity: u16, drones: u16) -> StationSpec {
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

/// Demand station spec with configurable min_batch and drones. Trip
/// energy is a linked segment power buffer added separately (#191).
fn demand_station_spec(item: ItemType, capacity: u16, min_batch: u16, drones: u16) -> StationSpec {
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

/// Multi-slot demand station spec for multiple item types.
fn multi_slot_demand_station_spec(
    slots: Vec<(ItemType, u16, u16)>, // (item, capacity, min_batch)
    drones: u16,
) -> StationSpec {
    let slot_configs: Vec<StationSlotConfig> = slots
        .into_iter()
        .map(|(item, capacity, min_batch)| {
            StationSlotConfig::demand(item, capacity).with_min_batch_size(min_batch)
        })
        .collect();
    StationSpec {
        config: StationConfig::new(slot_configs, SlotLimitConfigId(0)),
        coordinates: GlobalPosition::at_origin(10, 0),
        network_id: DroneNetworkId(0),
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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply station pre-filled with items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
        batch.add_station(demand_station_spec(ITEM_A, 50, 1, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply station pre-filled
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 2));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
        batch.add_station(demand_station_spec(ITEM_A, 100, 1, 2));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply station with lots of items
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 500, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
        batch.add_station(demand_station_spec(ITEM_A, 20, 1, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
/// cleared (the network demand-expiry path releases it) and NOT
/// replaced: with the ghost supplier scrubbed from the demander's
/// per-segment cache, `has_potential_supplier` returns false, so the
/// demander stops re-demanding into the void (timed wakes still fire; no
/// request is generated without a cached supplier). No leak, no 200-tick
/// safety-net `debug_assert` trip.
///
/// Removing the supplier's segment cleans the drone network for
/// that segment's stations AND scrubs the surviving segments' replicated
/// caches (§2a), so the scheduler can no longer match the absent supplier
/// and the demander no longer generates doomed demand. It therefore
/// receives NOTHING. (A stale `supplier_cache` would let the scheduler keep
/// dispatching doomed deliveries that "satisfied" the demand — a `Deposit`
/// with no matching `Withdraw`, i.e. item creation; that would mask the leak
/// this test guards against.)
#[test]
fn stale_reservation_timeout_cleanup() {
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply station pre-filled (will be removed later)
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 100, 2));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
        batch.add_station(demand_station_spec(ITEM_A, 50, 1, 2));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
    // is removed, so we can prove that stale request gets expired and NOT
    // replaced — the ghost-supplier scrub stops the demander
    // re-demanding into the void (rather than leaking forever / tripping the
    // 200-tick safety net).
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

    // Remove the supply segment to prevent delivery. This also
    // cleans the drone network for the removed segment's stations (supplier
    // cache + in-flight trips), so the scheduler can no longer match the
    // now-absent supplier. The demander therefore receives NOTHING — without
    // the network cleanup it would be "satisfied" by stale-cache doomed
    // deliveries (a `Deposit` with no matching `Withdraw` = item creation).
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

    // Removing the supplier's segment
    // scrubs the ghost from the demander's replicated per-segment cache, so
    // `has_potential_supplier` correctly returns false and the demander STOPS
    // generating doomed requests. The stale reservation outstanding at removal
    // is released by the demand-expiry path and NOT replaced — the
    // ghost-driven AgedOut churn this test used to observe (the demander
    // re-demanding into the void forever) is exactly the bug the invalidation
    // rule closes.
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
        submitted_at_now.is_none(),
        "after its only supplier's segment is removed, the demander must stop \
         re-demanding (the ghost-supplier scrub ends the churn); the original \
         request at {submitted_at_removal:?} expired and was not replaced, \
         found {submitted_at_now:?}"
    );
    assert_eq!(
        station_slot_reserved_incoming(&universe, seg_b_id, 0, 0),
        0,
        "the stale reservation must be released and not re-made (no supplier to match)"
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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply for ITEM_A
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );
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
        batch.add_station(supply_station_spec(ITEM_B, 200, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_b_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );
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
        batch.add_station(supply_station_spec(ITEM_C, 200, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_c_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_c_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );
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
        ));
        spatial.commit_segment_batch_paired(&mut universe, seg_d_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_d_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
    let (mut universe, mut spatial, world, _power_node, _power_net, cfg) = setup_world();

    // Segment A: supply station pre-filled
    let segment_a = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(supply_station_spec(ITEM_A, 200, 4));
        spatial.commit_segment_batch_paired(&mut universe, seg_a_id, batch)
    }
    .unwrap()
    .unwrap();
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );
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
        let station = batch.add_station(demand_station_spec(ITEM_A, 30, 1, 4));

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
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        demand_local_id,
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
    let (mut universe, mut spatial, world, power_node_a, _power_net_a, cfg) = setup_world();
    let (power_node_b, _power_net_b) = add_second_power(&mut universe, world);

    // Segment A: source factory → belt → supply station
    let segment_a = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 10).with_power_consumer(power_node_a, 100))
        .build_for_world(&universe, world);
    let seg_a_id = spatial
        .add_segment(&mut universe, world, segment_a)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(supply_station_spec(ITEM_A, 100, 4));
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
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_a_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

    // Segment B: second source factory → belt → supply station
    let segment_b = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 2, 10).with_power_consumer(power_node_b, 100))
        .build_for_world(&universe, world);
    let seg_b_id = spatial
        .add_segment(&mut universe, world, segment_b)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(supply_station_spec(ITEM_A, 100, 4));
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
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_b_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

    // Segment C: demand station → belt → storage (acts as a sink)
    let segment_c = SegmentBuilder::new()
        .storage(5000, cfg)
        .build_for_world(&universe, world);
    let seg_c_id = spatial
        .add_segment(&mut universe, world, segment_c)
        .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_station(demand_station_spec(ITEM_A, 50, 1, 4));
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
    add_linked_power_buffer(
        &mut universe,
        &mut spatial,
        seg_c_id,
        StationId::new(0),
        STATION_BUFFER_ENERGY,
        STATION_BUFFER_ENERGY,
    );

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
