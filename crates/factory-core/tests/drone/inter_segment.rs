//! Integration test for drone logistics between factory segments.
//!
//! Tests a multi-segment setup where:
//! - Segment 0: Produces item C and supplies it via drone station
//! - Segment 1: Produces item F and supplies it via drone station
//! - Segment 2: Demands C and F via drone stations
//!
//! Each segment has its own power network.

use factory_core::drone::station::{StationConfig, StationSlotConfig};
use factory_core::logistics::{
    Belt, BeltId, BufferRef, BufferedInputConnection, BufferedOutputConnection,
    ConnectionBufferArrays, RouterArrays, Storage,
};
use factory_core::power::{POWER_SCALE, PowerNetwork};
use factory_core::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use factory_core::world::World;
use factory_core::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode,
};
use factory_core::world::segment::Segment;
use factory_types::StorageId;
use factory_types::{
    Coordinates, DroneNetworkId, ITEM_SIZE, ItemBatch, ItemType, SegmentId, StationSlotId, Ticks,
};

// Item type constants
const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;
const ITEM_C: ItemType = 3;
const ITEM_D: ItemType = 4;
const ITEM_E: ItemType = 5;
const ITEM_F: ItemType = 6;

// Factory timing
const CYCLE_TICKS: Ticks = 5;
const ENERGY_PER_TICK: u64 = 100;

/// Creates a source factory with one output.
fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a dual-input processor factory.
fn processor_factory(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input2_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    energy_per_tick: u64,
    network_id: factory_core::power::PowerNetworkId,
) -> FactoryId {
    arrays.add_factory_with_power(
        FactoryCoreParams {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: 1,
                },
            ],
            input_connections: vec![
                BufferedInputConnection::new(20, None),
                BufferedInputConnection::new(20, None),
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            output_connections: vec![BufferedOutputConnection::new(20, 1, None)],
            ticks_per_cycle: cycle_ticks,
        },
        FactoryPowerParams {
            energy_per_tick,
            network_id,
        },
    )
}

/// Creates a power network for a single segment's factories and drones.
fn create_segment_power_network() -> PowerNetwork {
    let mut network = PowerNetwork::new();
    network.add_constant_generator(500);
    network
}

/// Builds a producer segment with a supplier drone station: SourceA + SourceB → Processor → Storage + Supplier.
fn build_producer_segment_with_supplier(
    segment_id: SegmentId,
    input1: ItemType,
    input2: ItemType,
    output: ItemType,
    network_id: factory_core::power::PowerNetworkId,
    station_coords: Coordinates,
    initial_items: u32,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();

    // Factory 0: Source for input1
    let factory_0 = source_factory(
        &mut factory_arrays,
        input1,
        1,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 1: Source for input2
    let factory_1 = source_factory(
        &mut factory_arrays,
        input2,
        1,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Factory 2: Processor
    let factory_2 = processor_factory(
        &mut factory_arrays,
        input1,
        input2,
        output,
        CYCLE_TICKS,
        ENERGY_PER_TICK,
        network_id,
    );

    // Create belts
    let belts: Vec<Belt> = (0..3)
        .map(|_| Belt::new(ITEM_SIZE * 4, ITEM_SIZE))
        .collect();

    // Create storage for produced items
    let storage = Storage::new(1000, u16::MAX);

    // Allocate real buffers in the pool
    let mut pool = ConnectionBufferArrays::new();

    // Source 1 output → Processor input 0
    let src1_out = pool.allocate_output(20, 1, None);
    let proc_in0 = pool.allocate_input(20, None);

    // Source 2 output → Processor input 1
    let src2_out = pool.allocate_output(20, 1, None);
    let proc_in1 = pool.allocate_input(20, None);

    // Processor output → Storage
    let proc_out = pool.allocate_output(20, 1, None);

    // Set factory buffer IDs
    factory_arrays.set_output_buffer_ids(factory_0, vec![src1_out]);
    factory_arrays.set_output_buffer_ids(factory_1, vec![src2_out]);
    factory_arrays.set_input_buffer_ids(factory_2, vec![proc_in0, proc_in1]);
    factory_arrays.set_output_buffer_ids(factory_2, vec![proc_out]);

    // Create edges with real buffer refs
    let edges = vec![
        // Source 1 → Processor input 0
        GraphEdge::new(
            BeltId::new(0, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(0, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Pool(src1_out),
            BufferRef::Pool(proc_in0),
        ),
        // Source 2 → Processor input 1
        GraphEdge::new(
            BeltId::new(1, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(1, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Input,
                1,
            ),
            BufferRef::Pool(src2_out),
            BufferRef::Pool(proc_in1),
        ),
        // Processor → Storage
        GraphEdge::new(
            BeltId::new(2, 0),
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(2, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            GraphConnectionHandle::new(
                GraphNode::Storage(StorageId::new(0, 0)),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Pool(proc_out),
            BufferRef::Storage(StorageId::new(0, 0)),
        ),
    ];

    let mut segment = Segment::with_id(
        segment_id,
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        pool,
        edges,
    );

    // Add supplier station for the produced output
    let supplier_config = StationConfig::new(vec![StationSlotConfig::supply(output, 100, false)])
        .with_drones(2)
        .with_drone_speed(10.0)
        .with_energy_per_distance(1)
        .with_energy_buffer_capacity(1000)
        .with_max_trip_distance(200.0);
    let supplier_id = segment.add_station(
        supplier_config,
        station_coords,
        DroneNetworkId(0),
        Some(network_id),
    );

    // Add initial items to supplier station
    if initial_items > 0 {
        segment.station_arrays_mut().add_items(
            supplier_id.local_id,
            StationSlotId(0),
            initial_items,
        );
    }

    segment
}

/// Builds a demander segment with drone stations for receiving items.
fn build_demander_segment(
    segment_id: SegmentId,
    network_id: factory_core::power::PowerNetworkId,
    demand_items: &[(ItemType, Coordinates)],
) -> Segment {
    let mut segment = Segment::with_id(
        segment_id,
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![Storage::new(1000, u16::MAX)],
        ConnectionBufferArrays::new(),
        vec![],
    );

    // Add demander stations for each item type
    for (item_type, coords) in demand_items {
        let demander_config = StationConfig::new(vec![StationSlotConfig::demand(*item_type, 100)])
            .with_drones(2)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000)
            .with_max_trip_distance(200.0);
        segment.add_station(
            demander_config,
            *coords,
            DroneNetworkId(0),
            Some(network_id),
        );
    }

    segment
}

#[test]
fn drone_transfers_items_between_segments() {
    let mut world = World::new();

    // Create separate power networks for each segment
    let power_net_0 = world.add_power_network(create_segment_power_network());
    let power_net_1 = world.add_power_network(create_segment_power_network());

    // Create drone network
    let _drone_network_id = world.add_drone_network();

    // Create segment 0: produces item C (from A + B), has supplier with initial items
    let segment_0 = build_producer_segment_with_supplier(
        SegmentId(0),
        ITEM_A,
        ITEM_B,
        ITEM_C,
        power_net_0,
        Coordinates::new(0.0, 0.0),
        20, // Start with 20 items in supplier
    );
    let seg_0_id = world.add_segment(segment_0);

    // Create segment 1: demander for item C
    let segment_1 = build_demander_segment(
        SegmentId(1),
        power_net_1,
        &[(ITEM_C, Coordinates::new(50.0, 0.0))],
    );
    let seg_1_id = world.add_segment(segment_1);

    // Run world for enough ticks to allow drone transfers
    // Drone speed=10, distance=50, so ~5 ticks one way, ~10 round trip
    // Plus capacity broadcast interval (~10 ticks) + scheduling + flight
    for _ in 0..100 {
        world.run();
    }

    // Check that segment 0 has produced items to storage
    let storage_0_items =
        world.segment(seg_0_id).unwrap().lock().unwrap().storages()[0].total_item_count();
    assert!(
        storage_0_items > 0,
        "Segment 0 should have produced items, got {}",
        storage_0_items
    );

    // Check that demander station received items
    let demander_items = world
        .segment(seg_1_id)
        .unwrap()
        .lock()
        .unwrap()
        .station_arrays()
        .slot_state(factory_types::SegmentLocalStationId(0), StationSlotId(0))
        .map(|s| s.item_count)
        .unwrap_or(0);

    assert!(
        demander_items > 0,
        "Demander should have received items via drone, got {}",
        demander_items
    );

    // Verify power networks are healthy
    assert_eq!(
        world.power_satisfaction(power_net_0),
        POWER_SCALE,
        "Power network 0 should have 100% satisfaction"
    );
    assert_eq!(
        world.power_satisfaction(power_net_1),
        POWER_SCALE,
        "Power network 1 should have 100% satisfaction"
    );
}

#[test]
fn multi_segment_production_chain() {
    let mut world = World::new();

    // Create power networks (one per segment)
    let power_net_0 = world.add_power_network(create_segment_power_network());
    let power_net_1 = world.add_power_network(create_segment_power_network());
    let power_net_2 = world.add_power_network(create_segment_power_network());

    // Create drone network
    let _drone_network_id = world.add_drone_network();

    // Segment 0: A + B → C with supplier station
    let segment_0 = build_producer_segment_with_supplier(
        SegmentId(0),
        ITEM_A,
        ITEM_B,
        ITEM_C,
        power_net_0,
        Coordinates::new(0.0, 0.0),
        15, // Start with 15 items
    );
    let seg_0_id = world.add_segment(segment_0);

    // Segment 1: D + E → F with supplier station
    let segment_1 = build_producer_segment_with_supplier(
        SegmentId(1),
        ITEM_D,
        ITEM_E,
        ITEM_F,
        power_net_1,
        Coordinates::new(100.0, 0.0),
        15, // Start with 15 items
    );
    let seg_1_id = world.add_segment(segment_1);

    // Segment 2: Demander for both C and F
    let segment_2 = build_demander_segment(
        SegmentId(2),
        power_net_2,
        &[
            (ITEM_C, Coordinates::new(50.0, 100.0)),
            (ITEM_F, Coordinates::new(50.0, 100.0)),
        ],
    );
    let seg_2_id = world.add_segment(segment_2);

    // Run for enough ticks to allow drone transfers
    for _ in 0..100 {
        world.run();
    }

    // Verify both producer segments are producing
    let storage_0_items =
        world.segment(seg_0_id).unwrap().lock().unwrap().storages()[0].total_item_count();
    let storage_1_items =
        world.segment(seg_1_id).unwrap().lock().unwrap().storages()[0].total_item_count();

    assert!(
        storage_0_items > 0,
        "Segment 0 should have produced C, got {}",
        storage_0_items
    );
    assert!(
        storage_1_items > 0,
        "Segment 1 should have produced F, got {}",
        storage_1_items
    );

    // Check that demander stations received items
    let segment_2_ref = world.segment(seg_2_id).unwrap();
    let segment_2_guard = segment_2_ref.lock().unwrap();
    let demander_c_items = segment_2_guard
        .station_arrays()
        .slot_state(factory_types::SegmentLocalStationId(0), StationSlotId(0))
        .map(|s| s.item_count)
        .unwrap_or(0);
    let demander_f_items = segment_2_guard
        .station_arrays()
        .slot_state(factory_types::SegmentLocalStationId(1), StationSlotId(0))
        .map(|s| s.item_count)
        .unwrap_or(0);

    assert!(
        demander_c_items > 0,
        "Demander for C should have items, got {}",
        demander_c_items
    );
    assert!(
        demander_f_items > 0,
        "Demander for F should have items, got {}",
        demander_f_items
    );
}
