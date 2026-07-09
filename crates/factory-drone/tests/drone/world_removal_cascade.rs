//! World-removal cascade tests.
//!
//! Covers the post-2026-05-15 fix that deleted the buggy intra-W
//! `DemandExpired` filter from
//! `Universe::cascade_drone_state_for_removed_world`. The deleted
//! filter dropped cleanup entries whose `demander_segment` was in the
//! removed world — which broke cross-world PUSH cleanup because the
//! supplier in a surviving world needed the entry to re-queue its
//! drone's `Return` event on the supplier's segment.
//!
//! These tests exercise the cascade against a real cross-world
//! Outbound flight, then verify that the supplier in the surviving
//! world ends up with its drone counters restored after the flight's
//! re-queued return processes.

use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig, Storage,
};
use factory_core::port::{SlotBankConfig, SlotConfig};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::FactoryBuilder;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::segment::Segment;
use factory_core::world::{SlotBankSpec, Universe};
use factory_drone::{FlightStatus, SpatialSim};
use factory_spatial::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, CompactPower, DroneNetworkId, FactoryId, ITEM_SIZE, ItemType,
    PowerNetworkRef, PowerNodeRef, SegmentId, SlotBankId, SlotId, SlotLimitConfigId, StorageId,
    Ticks, TransportMode, WorldId,
};

use super::super::common::{TEST_CFG, add_linked_power_buffer};

const ITEM_X: ItemType = 1;
const CYCLE_TICKS: u16 = 5;
const ENERGY_PER_TICK: u64 = 100;
const SUPPLIER_DRONES: u16 = 2;
const SUPPLIER_INITIAL_ITEMS: u16 = 50;
const POWER_GEN: CompactPower = 5_000;

fn add_power_network(
    universe: &mut Universe,
    world_id: WorldId,
    power: CompactPower,
) -> (PowerNodeRef, PowerNetworkRef) {
    let node_ref = factory_types::PowerNodeRef::new(
        world_id,
        universe.world_mut(world_id).unwrap().add_power_node(),
    );
    let net_ref = universe.network_for_node(node_ref).expect("network exists");
    let mut world = universe.world_mut(world_id).unwrap();
    let generator = world.add_passive_generator(power);
    world
        .attach_passive_generator(generator, node_ref)
        .expect("attach generator");
    (node_ref, net_ref)
}

/// PUSH-enabled supplier segment: factory produces ITEM_X into storage;
/// supplier station has `push_enabled=true` and is pre-staged with
/// `initial_items` so it can dispatch immediately when a demander appears.
///
/// Attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
fn build_push_supplier_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_node: PowerNodeRef,
    drone_network: DroneNetworkId,
    coords: GlobalPosition,
    initial_items: u16,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let mut factory_arrays = FactoryArrays::new();
    let factory_0 = {
        let config = FactoryBuilder::source(ITEM_X, 1, CYCLE_TICKS)
            .with_power_consumer(power_node, ENERGY_PER_TICK)
            .to_config();
        factory_arrays.add_from_config(config, CYCLE_TICKS, SlotLimitConfigId(0))
    };

    let belts = vec![Belt::new(
        ITEM_SIZE as BeltDistance * 4,
        ITEM_SIZE as BeltSpeed,
    )];
    let storage = Storage::new(1000, cfg);

    let mut pool = ConnectionBufferArrays::new();
    let src_out = pool.allocate_output_item(
        SlotLimitConfigId(0),
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(ITEM_X),
    );
    factory_arrays.set_output_buffer_ids(factory_0, &[src_out]);

    let edges = vec![GraphEdge::new(
        BeltId::new(0),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(src_out),
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(StorageId::new(0)),
        ),
    )];

    let segment = Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("supplier segment add should succeed");

    // PUSH-enabled supplier: push_enabled=true so the supplier dispatches.
    // owner = src = supplier in this direction.
    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(ITEM_X, 100, true)],
        SlotLimitConfigId(0),
    );
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: supplier_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::new(SUPPLIER_DRONES),
            global_drones: DroneModeConfig::default(),
        },
    });
    if initial_items > 0 {
        batch.slot_add_items(pending, SlotId(0), initial_items);
    }
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("supplier segment present")
        .expect("supplier station add should commit");

    // #191: the PUSH owner pays the trip energy — back the supplier with
    // a charged linked segment power buffer.
    add_linked_power_buffer(core, spatial, seg_id, SlotBankId::new(0), 10_000, 10_000);

    seg_id
}

/// Attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
fn build_demander_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    drone_network: DroneNetworkId,
    coords: GlobalPosition,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let segment = Segment::with_id(
        segment_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(1000, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    let seg_id = spatial
        .add_segment(core, world, segment)
        .expect("demander segment add should succeed");

    // #191: no linked power buffer — the demander owns no drones (PUSH
    // receiver only; the supplier pays the trip energy).
    let demander_config =
        SlotBankConfig::new(vec![SlotConfig::demand(ITEM_X, 100)], SlotLimitConfigId(0));
    let mut batch = SegmentMutationBatch::new();
    batch.add_slot_bank(SlotBankSpec {
        config: demander_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: drone_network,
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        },
    });
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("demander segment present")
        .expect("demander station add should commit");

    seg_id
}

/// Drives `CompositionDriver::run` up to `max_ticks` and stops once exactly one
/// active flight exists and `current_tick < dst_arrival_tick` (i.e. the
/// flight is mid-Outbound). Returns `(network_id, flight_id)` for the
/// captured flight.
fn run_until_outbound_flight(
    universe: &mut Universe,
    spatial: &mut SpatialSim,
    max_ticks: Ticks,
) -> (
    DroneNetworkId,
    factory_types::FlightId,
    factory_drone::FlightInfo,
) {
    for _ in 0..max_ticks {
        spatial.tick(universe);
        let active: Vec<_> = spatial.active_flights().collect();
        if active.len() == 1 {
            let af = active[0];
            // Mid-Outbound: Dispatch event has fired (current_tick is
            // strictly past dispatch_tick — Dispatch is processed when
            // `run()` runs WHILE current_tick == dispatch_tick, and
            // `current_tick` increments at end-of-run, so we need
            // strict-greater-than) and the flight has not yet arrived
            // at dst. The Converted disposition only fires for
            // Outbound flights; cleanup_for_removed_station treats
            // Returning + non-owner-endpoint as a no-op.
            if universe.current_tick() > af.flight.dispatch_tick
                && universe.current_tick() < af.flight.dst_arrival_tick
            {
                return (af.flight.network_id, af.flight.flight_id, af.flight);
            }
        }
    }
    panic!(
        "no mid-Outbound flight after {} ticks (active_flights={})",
        max_ticks,
        spatial.active_flights().count()
    );
}

/// Cross-world PUSH world-removal test.
///
/// World A has supplier S_A (PUSH owner, `src`); world B has demander
/// S_B (`dst`). A PUSH flight `S_A → S_B` is dispatched, then world B
/// is removed mid-flight via `cascade_drone_state_for_removed_world` +
/// `remove_world_cache` (matching the production `UniverseOp::RemoveWorld`
/// apply path). The deleted intra-W filter would have dropped this
/// flight's cleanup signal (its `demander_segment` is in W) and the
/// supplier would have leaked the in-flight drone forever.
///
/// Asserts in three time slices:
///
/// 1. **Immediately after cascade** (before any further `run()`): the
///    universe's `active_flights` entry is still `Active` (the cascade
///    only emits cleanup into the buffer; apply runs one tick later
///    via `apply_due_demand_expirations`). Supplier station drone
///    counters are unchanged — drone is still physically in flight.
/// 2. **After apply_at_tick**: the queued cleanup runs.
///    `active_flights` transitions to
///    `ConvertedReturning { new_return_tick }`. The supplier segment
///    has a `Return` event queued at `new_return_tick`.
/// 3. **After new_return_tick + margin**: the supplier's `in_flight`
///    counter has drained to zero and `available_drones` is restored.
#[test]
fn cross_world_push_world_removal_supplier_recovers_drone() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let cfg = TEST_CFG;

    let world_a = universe.add_world(WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::new(1, 0, 0));

    let (sup_node, _sup_net) = add_power_network(&mut universe, world_a, POWER_GEN);
    let (_dem_node, _dem_net) = add_power_network(&mut universe, world_b, POWER_GEN);

    let drone_network = spatial.add_drone_network();

    let supplier_seg_id = build_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world_a,
        SegmentId::new(0, 0),
        sup_node,
        drone_network,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    let _demander_seg_id = build_demander_segment(
        &mut spatial,
        &mut universe,
        world_b,
        SegmentId::new(1, 0),
        drone_network,
        GlobalPosition::at_origin(80, 0),
        cfg,
    );

    // Drive ticks until we have a mid-Outbound flight from A to B.
    // Defaults: local_static_ticks=30, local_distance_per_tick=10 →
    // travel ~38 ticks one-way over distance 80; dispatch typically
    // ~10-20 ticks in.
    let (_network_id, _flight_id, flight_info) =
        run_until_outbound_flight(&mut universe, &mut spatial, 60);
    assert_eq!(flight_info.src.segment, supplier_seg_id);
    assert_eq!(flight_info.direction, factory_drone::FlightDirection::Push);

    // Pre-cascade snapshot of supplier station drone counters.
    let supplier_arc = universe.segment(supplier_seg_id).unwrap().clone();
    let supplier_local = {
        let seg = supplier_arc.lock().expect("supplier lock");
        // Single station in this segment.
        let stations = seg.port_state().slot_banks();
        use factory_core::utils::soa_lifecycle::TombstonedArrays;
        let idx = stations
            .is_alive()
            .iter_set_bits()
            .next()
            .expect("supplier alive");
        SlotBankId::new(idx as u16)
    };

    let supplier_in_flight_before = spatial
        .with_segment_spatial(supplier_seg_id, |s| {
            s.station_index()
                .in_flight_drones_for_mode(supplier_local, TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        supplier_in_flight_before, 1,
        "supplier should have exactly one drone in flight pre-cascade",
    );
    let supplier_available_before = spatial
        .with_segment_spatial(supplier_seg_id, |s| {
            s.station_index()
                .available_drones_for_mode(supplier_local, TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        supplier_available_before,
        SUPPLIER_DRONES - 1,
        "supplier available_drones should equal initial - in_flight",
    );

    // -----------------------------------------------------------------
    // Slice 1: immediately after cascade. The cascade emits cleanup
    // entries into the `pending_drone_demand_expirations` buffer for
    // apply-time processing one tick later (via the default
    // `drone_pipeline_delay = 1`). At this snapshot, `active_flights`
    // status is still `Active` and the supplier's drone counters are
    // unchanged.
    // -----------------------------------------------------------------
    spatial.cascade_drone_state_for_removed_world(&universe, world_b);
    spatial.remove_world_cache(&mut universe, world_b);

    let af = spatial
        .flight(flight_info.request_id)
        .expect("flight still in registry after cascade");
    assert_eq!(
        af.status,
        FlightStatus::Active,
        "active_flights status must not change at cascade time — \
         transition happens at apply_at_tick, not at cascade",
    );

    let supplier_in_flight_post_cascade = spatial
        .with_segment_spatial(supplier_seg_id, |s| {
            s.station_index()
                .in_flight_drones_for_mode(supplier_local, TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        supplier_in_flight_post_cascade, supplier_in_flight_before,
        "in_flight counter must NOT change immediately after cascade — \
         drone is still physically returning",
    );

    // -----------------------------------------------------------------
    // Slice 2: tick past apply_at_tick. `apply_due_demand_expirations`
    // runs, the active_flights entry transitions to
    // `ConvertedReturning { new_return_tick }`, and the supplier
    // segment gets a re-queued `Return` event at `new_return_tick`.
    // -----------------------------------------------------------------
    let apply_at_tick = universe.current_tick() + spatial.drone_pipeline_delay();
    while universe.current_tick() <= apply_at_tick {
        spatial.tick(&mut universe);
    }

    let af = spatial
        .flight(flight_info.request_id)
        .expect("flight still in registry post-apply");
    let new_return_tick = match af.status {
        FlightStatus::ConvertedReturning { new_return_tick } => new_return_tick,
        other => panic!("expected ConvertedReturning after apply_at_tick, got {other:?}"),
    };
    assert!(
        new_return_tick > universe.current_tick(),
        "new_return_tick {new_return_tick} must be in the future of \
         current_tick {}",
        universe.current_tick()
    );

    // -----------------------------------------------------------------
    // Slice 3: tick past new_return_tick. The re-queued Return event
    // fires on the supplier's segment and the drone counters restore.
    // -----------------------------------------------------------------
    while universe.current_tick() <= new_return_tick + 2 {
        spatial.tick(&mut universe);
    }

    let supplier_in_flight_after = spatial
        .with_segment_spatial(supplier_seg_id, |s| {
            s.station_index()
                .in_flight_drones_for_mode(supplier_local, TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        supplier_in_flight_after, 0,
        "supplier in_flight must drain to zero after the re-queued Return \
         processes (was {supplier_in_flight_before} pre-cascade)",
    );
    let supplier_available_after = spatial
        .with_segment_spatial(supplier_seg_id, |s| {
            s.station_index()
                .available_drones_for_mode(supplier_local, TransportMode::Local)
        })
        .unwrap_or(0);
    assert_eq!(
        supplier_available_after, SUPPLIER_DRONES,
        "supplier available_drones must restore to {SUPPLIER_DRONES} \
         after Return processes",
    );
}

/// Builds the two-world cross-world PUSH universe used by the
/// cascade-related panic tests below, drives ticks until a single
/// mid-Outbound flight exists, and runs the cascade for world B. After
/// this returns, the universe's cleanup buffer holds the cross-world
/// `Converted` entry — the precondition for the snapshot APIs'
/// "no mid-tick capture" assertion to fire.
fn build_universe_with_pending_drone_cleanup() -> (Universe, SpatialSim, WorldId) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _ = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let cfg = TEST_CFG;

    let world_a = universe.add_world(WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::new(1, 0, 0));

    let (sup_node, _sup_net) = add_power_network(&mut universe, world_a, POWER_GEN);
    let (_dem_node, _dem_net) = add_power_network(&mut universe, world_b, POWER_GEN);

    let drone_network = spatial.add_drone_network();

    let _supplier_seg_id = build_push_supplier_segment(
        &mut spatial,
        &mut universe,
        world_a,
        SegmentId::new(0, 0),
        sup_node,
        drone_network,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    let _demander_seg_id = build_demander_segment(
        &mut spatial,
        &mut universe,
        world_b,
        SegmentId::new(1, 0),
        drone_network,
        GlobalPosition::at_origin(80, 0),
        cfg,
    );

    let _ = run_until_outbound_flight(&mut universe, &mut spatial, 60);
    spatial.cascade_drone_state_for_removed_world(&universe, world_b);
    (universe, spatial, world_b)
}

/// `SpatialSim::spatial_snapshot()` must panic when the drone-cleanup
/// buffer is non-empty. Capturing a snapshot in this state would
/// silently drop the pending cleanup signals (the field is not
/// serialized), so the API hard-fails instead of allowing the silent
/// data loss.
///
/// The `pending_drone_demand_expirations`
/// drone-cleanup buffer + its mid-tick-capture guard live on
/// `SpatialSim`. `Universe::snapshot()` guards only
/// the `structural_log` half (empty after a cascade-only path, so it
/// would not fire here); the drone-cleanup-buffer half this test
/// exercises is asserted by the paired `SpatialSim::spatial_snapshot`.
#[test]
#[should_panic(expected = "SpatialSim::spatial_snapshot called mid-tick")]
fn snapshot_panics_with_pending_drone_cleanup() {
    let (universe, spatial, _world_b) = build_universe_with_pending_drone_cleanup();
    let _ = spatial.spatial_snapshot(&universe);
}

/// `SpatialSim::spatial_universe_context()` has the same precondition.
/// It's the wire-payload sibling of `spatial_snapshot()`; mid-tick
/// capture would corrupt the resync stream.
#[test]
#[should_panic(expected = "SpatialSim::spatial_universe_context called mid-tick")]
fn universe_context_snapshot_panics_with_pending_drone_cleanup() {
    let (universe, spatial, _world_b) = build_universe_with_pending_drone_cleanup();
    let _ = spatial.spatial_universe_context(&universe);
}

/// After a `tick()` call, the cleanup buffer drains. Snapshots in the
/// post-tick state are valid — no panic. Companion to the two panic
/// tests above.
#[test]
fn snapshot_succeeds_after_run_drains_cleanup_buffer() {
    let (mut universe, mut spatial, _world_b) = build_universe_with_pending_drone_cleanup();
    let _outputs = spatial.tick(&mut universe);
    // Buffer drained; both snapshot APIs are now valid.
    let _ = universe.snapshot();
    let _ = universe.universe_context_snapshot();
    let _ = spatial.spatial_snapshot(&universe);
    let _ = spatial.spatial_universe_context(&universe);
}
