//! Roundtrip tests for drone snapshot serialization.
//!
//! Tests that drone systems (networks, flights, stations) survive
//! snapshot serialization and that execution continues identically.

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
use factory_core::world::{SlotBankSpec, Universe, UniverseSnapshot};
use factory_drone::SpatialSim;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, DroneNetworkId, FactoryId, ITEM_SIZE, ItemType,
    PowerNetworkRef, PowerNodeRef, SegmentId, SlotBankId, SlotId, SlotLimitConfigId, StorageId,
    WorldId,
};

use super::super::common::add_linked_power_buffer;

const ITEM_C: ItemType = 3;
const CYCLE_TICKS: u16 = 5;
const ENERGY_PER_TICK: u64 = 100;

fn roundtrip_snapshot(snapshot: UniverseSnapshot) -> UniverseSnapshot {
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("rkyv serialization failed");
    rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
        .expect("rkyv deserialization failed")
}

fn snapshot_roundtrip(universe: &Universe, spatial: &SpatialSim) -> (Universe, SpatialSim) {
    // `Universe::from_snapshot` produces a
    // DRONE-FREE universe (the drone/spatial half rides the sibling
    // `SpatialSnapshot`). Capture it before consuming and re-apply
    // after rehydrate so drone state survives the round-trip — the
    // `to_save_bytes`/`from_save_bytes` path stitches both halves
    // internally, but the in-memory snapshot API is split.
    let snapshot = universe.snapshot();
    let spatial_snap = spatial.spatial_snapshot(universe);
    let restored = roundtrip_snapshot(snapshot);
    let restored = Universe::from_snapshot(restored);
    let mut restored_spatial = SpatialSim::new();
    restored_spatial.apply_spatial_snapshot(spatial_snap);
    (restored, restored_spatial)
}

fn create_segment_power_network(
    universe: &mut Universe,
    world: WorldId,
) -> (PowerNodeRef, PowerNetworkRef) {
    let power_node_id = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network_id = universe
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(500);
    universe
        .world_mut(power_node_id.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node_id)
        .expect("power node should exist");
    (power_node_id, network_id)
}

/// Builds a source segment with a supplier drone station.
///
/// Attaches via [`SpatialSim::add_segment`] + adds the station
/// through [`SpatialSim::commit_segment_batch_paired`]; returns the
/// assigned [`SegmentId`].
#[allow(clippy::too_many_arguments)]
fn build_supplier_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    power_node: PowerNodeRef,
    output: ItemType,
    coords: GlobalPosition,
    initial_items: u16,
    cfg: SlotLimitConfigId,
) -> SegmentId {
    let mut factory_arrays = FactoryArrays::new();
    let factory_0 = {
        let config = FactoryBuilder::source(output, 1, CYCLE_TICKS)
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
        factory_core::logistics::buffer::BufferFilter::Typed(output),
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

    let supplier_config = SlotBankConfig::new(
        vec![SlotConfig::supply(output, 100, false)],
        SlotLimitConfigId(0),
    );
    let mut batch = SegmentMutationBatch::new();
    let pending = batch.add_slot_bank(SlotBankSpec {
        config: supplier_config,
        seed: factory_spatial::TransportSeed {
            coordinates: coords,
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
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

    // #191: charged linked trip-energy buffer (also exercises the
    // power-buffer arrays across the snapshot round-trip).
    add_linked_power_buffer(core, spatial, seg_id, SlotBankId::new(0), 1000, 1000);

    seg_id
}

/// Attaches via [`SpatialSim::add_segment`] + adds the
/// stations through [`SpatialSim::commit_segment_batch_paired`]; returns
/// the assigned [`SegmentId`].
fn build_demander_segment(
    spatial: &mut SpatialSim,
    core: &mut Universe,
    world: WorldId,
    segment_id: SegmentId,
    demand_items: &[(ItemType, GlobalPosition)],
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

    let mut batch = SegmentMutationBatch::new();
    for (item_type, coords) in demand_items {
        let demander_config = SlotBankConfig::new(
            vec![SlotConfig::demand(*item_type, 100)],
            SlotLimitConfigId(0),
        );
        batch.add_slot_bank(SlotBankSpec {
            config: demander_config,
            seed: factory_spatial::TransportSeed {
                coordinates: *coords,
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            },
        });
    }
    spatial
        .commit_segment_batch_paired(core, seg_id, batch)
        .expect("demander segment present")
        .expect("demander station adds should commit");

    // #191: the demanders own the PULL drones — back each with a
    // charged linked trip-energy buffer.
    for i in 0..demand_items.len() {
        add_linked_power_buffer(core, spatial, seg_id, SlotBankId::new(i as u16), 1000, 1000);
    }

    seg_id
}

// =========================================================================
// Drone Mid-Flight Roundtrip
// =========================================================================

/// Drone in-flight at snapshot time completes delivery correctly after restore.
/// `pending_requests` is serialized alongside `reserved_incoming`, the network's
/// `pending_demands`/`pending_dispatches`, and `flight_arrays` — so the demander
/// and restored universe must stay bitwise-identical across the delivery window,
/// not just "close enough".
#[test]
fn drone_mid_flight_roundtrip() {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_0, _power_net_0) = create_segment_power_network(&mut universe, world);
    let (_power_node_1, _power_net_1) = create_segment_power_network(&mut universe, world);

    let _drone_network_id = spatial.add_drone_network();

    // Supplier with 20 initial items.
    let seg_0_id = build_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_0,
        ITEM_C,
        GlobalPosition::at_origin(0, 0),
        20,
        cfg,
    );

    // Demander at distance 50.
    let seg_1_id = build_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        &[(ITEM_C, GlobalPosition::at_origin(50, 0))],
        cfg,
    );

    // Run enough ticks for drones to start flying (capacity broadcast ~10 ticks
    // + scheduling + flight start).
    for _ in 0..50 {
        spatial.tick(&mut universe);
    }

    // Snapshot while drones are mid-flight.
    let (mut restored, mut restored_spatial) = snapshot_roundtrip(&universe, &spatial);

    // Pre-run bitwise check: every field that `Segment: PartialEq` covers
    // (including the serialized `pending_requests`, `reserved_incoming`, and
    // `DroneQueues.supplier_cache.entries`) must round-trip exactly.
    for seg_id in [seg_0_id, seg_1_id] {
        let orig = universe.segment(seg_id).unwrap();
        let rest = restored.segment(seg_id).unwrap();
        let orig_lock = orig.lock().unwrap();
        let rest_lock = rest.lock().unwrap();
        assert!(
            *orig_lock == *rest_lock,
            "segment {:?} diverged immediately after rkyv round-trip (fields: {:?})",
            seg_id,
            orig_lock.eq_diff(&rest_lock),
        );
    }

    // Run both 200 more ticks — drones should complete deliveries in lockstep.
    for _ in 0..200 {
        spatial.tick(&mut universe);
        restored_spatial.tick(&mut restored);
    }

    // Post-run bitwise check: simulation stayed in sync across the delivery
    // window. Any subsystem missing from the snapshot would surface here.
    for seg_id in [seg_0_id, seg_1_id] {
        let orig = universe.segment(seg_id).unwrap();
        let rest = restored.segment(seg_id).unwrap();
        let orig_lock = orig.lock().unwrap();
        let rest_lock = rest.lock().unwrap();
        assert!(
            *orig_lock == *rest_lock,
            "segment {:?} diverged after 200 ticks post round-trip (fields: {:?})",
            seg_id,
            orig_lock.eq_diff(&rest_lock),
        );
    }

    // Sanity: deliveries did actually happen (otherwise the test would
    // trivially pass on two empty worlds).
    let orig_demander = universe
        .segment(seg_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .slot_state_item_count(0, 0)
        .unwrap_or(0);
    assert!(
        orig_demander > 0,
        "test setup sanity: demander should have received items"
    );
}
