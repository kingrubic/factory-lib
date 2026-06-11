//! Regression coverage: `DroneQueues` seed must equal the registered
//! `SegmentId`, so per-segment `RequestId` namespaces are distinct.
//!
//! The hazard these tests pin: if [`SpatialSim::add_segment`] /
//! `insert_segment` / `seed_segment_spatial` seeded
//! `DroneQueues.segment_index/segment_generation` from `segment.id()`
//! captured *before* `core.add_segment` calls `set_id`, then for any
//! caller building via [`SegmentBuilder::build_for_world`] (which
//! goes through `Segment::new()`) that pre-`set_id` id is always
//! `SegmentId::new(0, 0)`. Multiple segments would share the seed,
//! and their first emitted `RequestId`s would collide as
//! `(0, 0, 0)`, `(0, 0, 1)`, … The network's
//! `pending_demands: BTreeMap<RequestId, DemandRequest>` (and the
//! parallel `pending_dispatches`) silently overwrite duplicates on
//! `.insert()`, dropping the losing segments' demand requests. Those
//! orphan `PendingRequest`s sit in each segment's `pending_requests`
//! map until the safety-net at `DEMAND_REQUEST_TIMEOUT = 200` ticks
//! trips.
//!
//! The two tests below pin the invariant:
//! 1. `seed_matches_registered_segment_id` — direct invariant check
//!    on two `SegmentBuilder`-built segments.
//! 2. `multi_demander_supply_demand_does_not_trip_safety_net` —
//!    end-to-end: three segments share a drone network, one supplies
//!    two demand, the sim runs well past `DEMAND_REQUEST_TIMEOUT`,
//!    and no debug_assert fires.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{SlotLimitConfig, Stack};
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, PendingEdgeSpec, SegmentMutationBatch, StationSpec,
};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    BeltDistance, BeltSpeed, ItemType, PowerNodeRef, SlotLimitConfigId, StationId, StationSlotId,
    StorageId,
};

const ITEM_X: ItemType = 7;
const BELT_LEN: BeltDistance = 256;
const BELT_SPEED: BeltSpeed = 128;
const STATION_CAPACITY: u16 = 200;
const ENERGY_BUFFER: u32 = 10_000;
const CHARGE_RATE: u32 = 1_000;

/// Direct invariant check: two segments built via `SegmentBuilder`
/// must end up with distinct `DroneQueues` seeds matching their
/// registered `SegmentId`s (not the `(0, 0)` placeholder
/// `Segment::new()` defaults to). If the seed were captured before
/// registration assigns the real id, both seeds would be
/// `SegmentId::new(0, 0)`.
#[test]
fn seed_matches_registered_segment_id() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let seg0 = SegmentBuilder::new()
        .storage(STATION_CAPACITY as u32, cfg)
        .build_for_world(&universe, world);
    let seg0_id = spatial.add_segment(&mut universe, world, seg0).unwrap();

    let seg1 = SegmentBuilder::new()
        .storage(STATION_CAPACITY as u32, cfg)
        .build_for_world(&universe, world);
    let seg1_id = spatial.add_segment(&mut universe, world, seg1).unwrap();

    assert_ne!(seg0_id, seg1_id, "two add_segments must yield distinct ids");
    assert_eq!(seg0_id.index, 0);
    assert_eq!(seg1_id.index, 1);

    let seed0 = spatial
        .with_segment_spatial(seg0_id, |sp| sp.drone_queues().seed_segment_id())
        .expect("seg0 spatial state exists");
    let seed1 = spatial
        .with_segment_spatial(seg1_id, |sp| sp.drone_queues().seed_segment_id())
        .expect("seg1 spatial state exists");

    assert_eq!(
        seed0, seg0_id,
        "seg0's DroneQueues seed must equal its registered id"
    );
    assert_eq!(
        seed1, seg1_id,
        "seg1's DroneQueues seed must equal its registered id"
    );
}

/// End-to-end: a three-segment universe (one supplier + **two
/// demanders**) built via `SegmentBuilder` runs past
/// `DEMAND_REQUEST_TIMEOUT = 200` without tripping the safety-net
/// debug_assert in `generate_demand_requests`' retain closure
/// (`segment_spatial_state.rs`).
///
/// Two demanders is the minimal shape that exercises the
/// duplicate-`RequestId` collision: placeholder-seeded demanders
/// would both seed `(0, 0)` and emit their first `DemandRequest` as
/// `RequestId { 0, 0, 0 }`. The network's `pending_demands.insert(...)`
/// (`network.rs`) is a plain BTreeMap upsert with no collision
/// check, so the second insert overwrites the first — the loser's
/// demand is silently dropped, its `PendingRequest` is never matched
/// or cancelled via `DemandExpired`, and at tick 201 the safety-net
/// in `generate_demand_requests`' retain closure trips.
///
/// With registration-time seeding each segment seeds with its
/// registered id (`(0, 0)`, `(1, 0)`, `(2, 0)` respectively), so the
/// two demanders emit `RequestId { 1, 0, 0 }` and `{ 2, 0, 0 }` —
/// distinct keys, no collision, no orphans, no trip. Both demanders'
/// DroneQueues seeds are also asserted at end of run.
#[test]
fn multi_demander_supply_demand_does_not_trip_safety_net() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // One power node per segment, with a generous passive generator
    // so factories run at full power throughout the run.
    let pn0 = make_power(&mut universe, world);
    let pn1 = make_power(&mut universe, world);
    let pn2 = make_power(&mut universe, world);
    let drone_net = spatial.add_drone_network();

    // Segment 0 = supplier (preseeded supply station, no demand). Plenty
    // of drones so both demanders can be served in parallel post-fix.
    let supply_seg = SegmentBuilder::new()
        .storage(STATION_CAPACITY as u32, cfg)
        .build_for_world(&universe, world);
    let supply_seg_id = spatial
        .add_segment(&mut universe, world, supply_seg)
        .unwrap();
    add_station_with_drones(
        &mut spatial,
        &mut universe,
        supply_seg_id,
        StationSlotConfig::supply(ITEM_X, STATION_CAPACITY, true),
        StorageId::new(0),
        /* belt_storage_to_slot */ true,
        drone_net,
        pn0,
        GlobalPosition::at_origin(0, 0),
        /* drones */ 8,
    );
    seed_supply_station_items(&mut universe, supply_seg_id, STATION_CAPACITY);

    // Segments 1 and 2 = demanders. Pre-fix BOTH share the (0, 0)
    // DroneQueues seed and emit `RequestId { 0, 0, 0 }` on tick 0;
    // the network's BTreeMap overwrite drops the loser's demand.
    let demand_seg_1 = SegmentBuilder::new()
        .storage(STATION_CAPACITY as u32, cfg)
        .build_for_world(&universe, world);
    let demand_seg_1_id = spatial
        .add_segment(&mut universe, world, demand_seg_1)
        .unwrap();
    add_station_with_drones(
        &mut spatial,
        &mut universe,
        demand_seg_1_id,
        StationSlotConfig::demand(ITEM_X, STATION_CAPACITY),
        StorageId::new(0),
        /* belt_storage_to_slot */ false,
        drone_net,
        pn1,
        GlobalPosition::at_origin(50, 0),
        /* drones */ 2,
    );

    let demand_seg_2 = SegmentBuilder::new()
        .storage(STATION_CAPACITY as u32, cfg)
        .build_for_world(&universe, world);
    let demand_seg_2_id = spatial
        .add_segment(&mut universe, world, demand_seg_2)
        .unwrap();
    add_station_with_drones(
        &mut spatial,
        &mut universe,
        demand_seg_2_id,
        StationSlotConfig::demand(ITEM_X, STATION_CAPACITY),
        StorageId::new(0),
        /* belt_storage_to_slot */ false,
        drone_net,
        pn2,
        GlobalPosition::at_origin(100, 0),
        /* drones */ 2,
    );

    // Tick well past DEMAND_REQUEST_TIMEOUT (200). Pre-fix one of the
    // demanders will have an orphan `PendingRequest` from tick 0 that
    // never receives a `DemandExpired`, and the retain-closure
    // debug_assert at `segment_spatial_state.rs:536` panics at
    // tick ~201.
    for _ in 0..300 {
        spatial.tick(&mut universe);
    }

    // Both demanders' DroneQueues seeds must equal their registered
    // ids (the direct invariant). Pre-fix both would be `(0, 0)`.
    let demand_seed_1 = spatial
        .with_segment_spatial(demand_seg_1_id, |sp| sp.drone_queues().seed_segment_id())
        .expect("demander 1 spatial state exists");
    let demand_seed_2 = spatial
        .with_segment_spatial(demand_seg_2_id, |sp| sp.drone_queues().seed_segment_id())
        .expect("demander 2 spatial state exists");
    assert_eq!(
        demand_seed_1, demand_seg_1_id,
        "demander 1 DroneQueues seed must equal its registered id"
    );
    assert_eq!(
        demand_seed_2, demand_seg_2_id,
        "demander 2 DroneQueues seed must equal its registered id"
    );
    assert_ne!(
        demand_seed_1, demand_seed_2,
        "two demanders must have distinct DroneQueues seeds (else \
         RequestId collisions silently drop demand requests at the \
         network BTreeMap)"
    );
}

// =============================================================================
// Helpers
// =============================================================================

fn make_power(universe: &mut Universe, world: factory_types::WorldId) -> PowerNodeRef {
    let node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let _ = universe.network_for_node(node);
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(50_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, node)
        .unwrap();
    node
}

#[allow(clippy::too_many_arguments)]
fn add_station_with_drones(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    seg_id: factory_types::SegmentId,
    slot_config: StationSlotConfig,
    storage_id: StorageId,
    belt_storage_to_slot: bool,
    drone_net: factory_types::DroneNetworkId,
    power_node: PowerNodeRef,
    coords: GlobalPosition,
    drones: u16,
) {
    let power_local = universe.network_for_node(power_node).unwrap().local;
    let mut batch = SegmentMutationBatch::new();
    let station = batch.add_station(StationSpec {
        config: StationConfig::new(vec![slot_config], SlotLimitConfigId(0))
            .with_energy_buffer_capacity(ENERGY_BUFFER)
            .with_charge_rate(CHARGE_RATE),
        coordinates: coords,
        network_id: drone_net,
        power_network_id: Some(power_local),
        local_drones: DroneModeConfig::new(drones),
        global_drones: DroneModeConfig::default(),
    });
    let (from, to) = if belt_storage_to_slot {
        (
            BeltEndpointRef::storage(storage_id),
            BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
        )
    } else {
        (
            BeltEndpointRef::pending_station_slot(station, StationSlotId(0)),
            BeltEndpointRef::storage(storage_id),
        )
    };
    batch.add_edge(PendingEdgeSpec {
        from,
        to,
        belt_length: BELT_LEN,
        belt_speed: BELT_SPEED,
    });
    spatial
        .commit_segment_batch_paired(universe, seg_id, batch)
        .expect("segment exists")
        .expect("station commit");
}

fn seed_supply_station_items(
    universe: &mut Universe,
    seg_id: factory_types::SegmentId,
    count: u16,
) {
    // Push items into the supplier's backing storage so capacity broadcasts
    // have non-zero `available` and the demander's pending request can be
    // matched + dispatched. Without items the supplier's cache entry would
    // get evicted (cache.rs `available == 0` ⇒ remove) and the demand
    // request would expire via the normal DemandExpired path — exercising
    // a different surface than the seed-collision bug we want to assert.
    let mut batch = SegmentMutationBatch::new();
    batch.storage_push_stacks(StorageId::new(0), vec![Stack::new(ITEM_X, count)]);
    // Also push items into the supplier's station slot 0 so it has
    // something to broadcast immediately.
    batch.station_slot_add_items(StationId::new(0), StationSlotId(0), count);
    universe
        .commit_segment_batch(seg_id, batch)
        .expect("segment exists")
        .expect("seed succeeds");
}
