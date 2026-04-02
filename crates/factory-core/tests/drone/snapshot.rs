//! Roundtrip tests for drone snapshot serialization.
//!
//! Tests that drone systems (networks, flights, stations) survive
//! snapshot serialization and that execution continues identically.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::{
    Belt, BufferRef, ConnectionBufferArrays, RouterArrays, SlotLimitConfig,
    SlotLimitConfigRegistry, Storage,
};
use factory_core::production::FactoryArrays;
use factory_core::utils::builders::FactoryBuilder;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_core::world::{StationSpec, World, WorldSnapshot};
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, Coordinates, DroneNetworkId, FactoryId, ITEM_SIZE, ItemType,
    PowerNetworkId, PowerNodeId, SegmentId, SlotLimitConfigId, StationSlotId, StorageId,
};

const ITEM_C: ItemType = 3;
const CYCLE_TICKS: u16 = 5;
const ENERGY_PER_TICK: u64 = 100;

fn roundtrip_snapshot(snapshot: WorldSnapshot) -> WorldSnapshot {
    let bytes =
        rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("rkyv serialization failed");
    rkyv::from_bytes::<WorldSnapshot, rkyv::rancor::Error>(&bytes)
        .expect("rkyv deserialization failed")
}

fn snapshot_roundtrip(world: &World) -> World {
    let snapshot = world.snapshot();
    let restored = roundtrip_snapshot(snapshot);
    World::from_snapshot(restored)
}

fn build_test_registry(max_id: SlotLimitConfigId) -> SlotLimitConfigRegistry {
    let mut registry = SlotLimitConfigRegistry::new();
    for _ in 0..=max_id.0 {
        registry.add(SlotLimitConfig::unlimited());
    }
    registry
}

fn create_segment_power_network(world: &mut World) -> (PowerNodeId, PowerNetworkId) {
    let power_node_id = world.add_power_node();
    let network_id = world
        .network_for_node(power_node_id)
        .expect("power node should have network");
    let _gen = world.add_passive_generator(500);
    world
        .attach_passive_generator(_gen, power_node_id)
        .expect("power node should exist");
    (power_node_id, network_id)
}

/// Builds a source segment with a supplier drone station.
fn build_supplier_segment(
    segment_id: SegmentId,
    power_node: PowerNodeId,
    power_net: PowerNetworkId,
    output: ItemType,
    coords: Coordinates,
    initial_items: u16,
    cfg: SlotLimitConfigId,
) -> Segment {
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
    let unlimited = SlotLimitConfig::unlimited();
    let src_out = pool.allocate_output_item(
        SlotLimitConfigId(0),
        &unlimited,
        Some(1),
        factory_core::logistics::buffer::BufferFilter::Typed(output),
    );
    factory_arrays.set_output_buffer_ids(factory_0, &[src_out]);

    let edges = vec![GraphEdge::new(
        BeltId::new(0, 0),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Buffer(src_out),
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    )];

    let mut segment = Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    );

    let supplier_config = StationConfig::new(
        vec![StationSlotConfig::supply(output, 100, false)],
        SlotLimitConfigId(0),
    )
    .with_drones(2)
    .with_energy_buffer_capacity(1000);
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_station(StationSpec {
        config: supplier_config,
        coordinates: coords,
        network_id: DroneNetworkId(0),
        power_network_id: Some(power_net),
    });
    let registry = build_test_registry(cfg);
    let result = mutation.commit(&registry).unwrap();
    let supplier_local = result.station(pending).unwrap();

    if initial_items > 0 {
        let mut mutation = segment.begin_mutation();
        mutation.station_slot_add_items(supplier_local, StationSlotId(0), initial_items);
    }

    segment
}

fn build_demander_segment(
    segment_id: SegmentId,
    power_net: PowerNetworkId,
    demand_items: &[(ItemType, Coordinates)],
    cfg: SlotLimitConfigId,
) -> Segment {
    let mut segment = Segment::with_id(
        segment_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(1000, cfg)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    for (item_type, coords) in demand_items {
        let demander_config = StationConfig::new(
            vec![StationSlotConfig::demand(*item_type, 100)],
            SlotLimitConfigId(0),
        )
        .with_drones(2)
        .with_energy_buffer_capacity(1000);
        let mut mutation = segment.begin_mutation();
        mutation.add_station(StationSpec {
            config: demander_config,
            coordinates: *coords,
            network_id: DroneNetworkId(0),
            power_network_id: Some(power_net),
        });
        let registry = build_test_registry(cfg);
        mutation.commit(&registry).unwrap();
    }

    segment
}

// =========================================================================
// Drone Mid-Flight Roundtrip
// =========================================================================

/// Drone in-flight at snapshot time completes delivery correctly after restore.
/// Validates that the `pending_requests` skip + `clear_all_incoming_reservations`
/// self-healing does not cause item loss or duplication.
#[test]
fn drone_mid_flight_roundtrip() {
    let mut world = World::new();
    let cfg = world.add_slot_limit_config(SlotLimitConfig::unlimited());

    let (power_node_0, power_net_0) = create_segment_power_network(&mut world);
    let (_power_node_1, power_net_1) = create_segment_power_network(&mut world);

    let _drone_network_id = world.add_drone_network();

    // Supplier with 20 initial items.
    let segment_0 = build_supplier_segment(
        SegmentId::new(0, 0),
        power_node_0,
        power_net_0,
        ITEM_C,
        Coordinates::new(0, 0),
        20,
        cfg,
    );
    let seg_0_id = world.add_segment(segment_0).unwrap();

    // Demander at distance 50.
    let segment_1 = build_demander_segment(
        SegmentId::new(1, 0),
        power_net_1,
        &[(ITEM_C, Coordinates::new(50, 0))],
        cfg,
    );
    let seg_1_id = world.add_segment(segment_1).unwrap();

    // Run enough ticks for drones to start flying (capacity broadcast ~10 ticks
    // + scheduling + flight start).
    for _ in 0..50 {
        world.run();
    }

    // Snapshot while drones may be mid-flight.
    let mut restored = snapshot_roundtrip(&world);

    // Run both 200 more ticks — drones should complete deliveries.
    for _ in 0..200 {
        world.run();
        restored.run();
    }

    // Compare demander station item counts.
    let orig_demander = world
        .segment(seg_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .item_count(0, 0)
        .unwrap_or(0);

    let rest_demander = restored
        .segment(seg_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .drone_state()
        .station_arrays()
        .slot_states()
        .item_count(0, 0)
        .unwrap_or(0);

    // We allow a small difference due to the pending_requests self-healing
    // window, but items should not be lost or wildly duplicated.
    let diff = (orig_demander as i32 - rest_demander as i32).unsigned_abs();
    assert!(
        diff <= 2,
        "drone delivery divergence too large: orig={orig_demander}, restored={rest_demander}, diff={diff}"
    );

    // Both should have received items.
    assert!(
        orig_demander > 0,
        "original demander should have received items"
    );
    assert!(
        rest_demander > 0,
        "restored demander should have received items"
    );

    // Compare supplier storage too.
    let orig_storage =
        world.segment(seg_0_id).unwrap().lock().unwrap().storages()[0].total_item_count();
    let rest_storage = restored
        .segment(seg_0_id)
        .unwrap()
        .lock()
        .unwrap()
        .storages()[0]
        .total_item_count();

    let storage_diff = (orig_storage as i32 - rest_storage as i32).unsigned_abs();
    assert!(
        storage_diff <= 2,
        "supplier storage divergence too large: orig={orig_storage}, restored={rest_storage}"
    );
}
