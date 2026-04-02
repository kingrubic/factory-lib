//! Tests for station management through the World API.
//!
//! Verifies that `set_station_coords`, `station_coords`, and station query
//! methods work correctly through the World-level wrappers.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::World;
use factory_core::world::mutation::StationSpec;
use factory_types::{
    Coordinates, DroneNetworkId, ItemType, SlotLimitConfigId, StationRef, StationSlotId,
};

const ITEM_A: ItemType = 1;

fn setup_world_with_drone_network() -> (World, factory_types::PowerNetworkId) {
    let mut world = World::new_sequential();
    let power_node = world.add_power_node();
    let network = world.network_for_node(power_node).unwrap();
    let _gen = world.add_passive_generator(100_000);
    world.attach_passive_generator(_gen, power_node).unwrap();
    world.add_drone_network();
    world.add_slot_limit_config(SlotLimitConfig::unlimited());
    (world, network)
}

fn supply_station(
    item: ItemType,
    coords: Coordinates,
    power: Option<factory_types::PowerNetworkId>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::supply(item, 100, true)],
            SlotLimitConfigId(0),
        )
        .with_drones(2)
        .with_energy_buffer_capacity(10_000),
        coordinates: coords,
        network_id: DroneNetworkId(0),
        power_network_id: power,
    }
}

fn demand_station(
    item: ItemType,
    coords: Coordinates,
    power: Option<factory_types::PowerNetworkId>,
) -> StationSpec {
    StationSpec {
        config: StationConfig::new(
            vec![StationSlotConfig::demand(item, 100)],
            SlotLimitConfigId(0),
        )
        .with_drones(3)
        .with_energy_buffer_capacity(10_000),
        coordinates: coords,
        network_id: DroneNetworkId(0),
        power_network_id: power,
    }
}

// =========================================================================
// set_station_coords / station_coords
// =========================================================================

/// `set_station_coords` updates the coordinates and `station_coords` reads them back.
#[test]
fn set_and_get_station_coords() {
    let (mut world, power_net) = setup_world_with_drone_network();

    let segment = factory_core::world::Segment::with_id(
        factory_types::SegmentId::new(0, 0),
        vec![],
        factory_core::production::FactoryArrays::new(),
        factory_core::logistics::RouterArrays::new(),
        vec![],
        factory_core::logistics::ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = world.add_segment(segment).unwrap();

    // Add station at (10, 20)
    let result = world
        .mutate_segment(segment_id, |m| {
            m.add_station(supply_station(
                ITEM_A,
                Coordinates::new(10, 20),
                Some(power_net),
            ));
        })
        .unwrap()
        .unwrap();

    let station_local = *result.station_id_map.values().next().unwrap();
    let station_ref = StationRef::new(segment_id, station_local);

    // Verify initial coords
    let coords = world.station_coords(station_ref).unwrap();
    assert_eq!(coords, Coordinates::new(10, 20));

    // Update coords
    world.set_station_coords(station_ref, Coordinates::new(50, 100));

    // Verify updated coords
    let coords = world.station_coords(station_ref).unwrap();
    assert_eq!(coords, Coordinates::new(50, 100));
}

/// Changing station coordinates mid-simulation persists through ticks
/// and doesn't break the drone system.
///
/// Note: Distance-based routing behavior is tested in
/// `drone::inter_segment::distance_based_routing_across_segments`.
/// This test verifies the World API path for coord changes.
#[test]
fn coord_change_persists_through_simulation() {
    let (mut world, power_net) = setup_world_with_drone_network();

    let segment = factory_core::world::Segment::with_id(
        factory_types::SegmentId::new(0, 0),
        vec![],
        factory_core::production::FactoryArrays::new(),
        factory_core::logistics::RouterArrays::new(),
        vec![],
        factory_core::logistics::ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = world.add_segment(segment).unwrap();

    // Add supplier and demander stations
    let result = world
        .mutate_segment(segment_id, |m| {
            m.add_station(supply_station(
                ITEM_A,
                Coordinates::new(10, 0),
                Some(power_net),
            ));
            m.add_station(demand_station(
                ITEM_A,
                Coordinates::new(0, 0),
                Some(power_net),
            ));
        })
        .unwrap()
        .unwrap();

    let station_ids: Vec<_> = result.station_id_map.values().copied().collect();
    let supplier = StationRef::new(segment_id, station_ids[0]);
    let demander = StationRef::new(segment_id, station_ids[1]);

    // Seed supplier with items
    world.station_slot_add_items(supplier, StationSlotId(0), 50);

    // Run some ticks
    for _ in 0..20 {
        world.run();
    }

    // Change coords mid-simulation
    world.set_station_coords(supplier, Coordinates::new(500, 500));
    world.set_station_coords(demander, Coordinates::new(100, 100));

    // Verify coords persisted
    assert_eq!(
        world.station_coords(supplier).unwrap(),
        Coordinates::new(500, 500)
    );
    assert_eq!(
        world.station_coords(demander).unwrap(),
        Coordinates::new(100, 100)
    );

    // Run more ticks — should not panic
    for _ in 0..50 {
        world.run();
    }

    // Coords still correct after simulation ticks
    assert_eq!(
        world.station_coords(supplier).unwrap(),
        Coordinates::new(500, 500)
    );
}
