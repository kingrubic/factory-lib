//! Tests for station management through the Universe API.
//!
//! Verifies that `set_station_coords`, `station_coords`, and station query
//! methods work correctly through the Universe-level wrappers.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_core::world::mutation::StationSpec;
use factory_types::{
    DroneNetworkId, GlobalPosition, ItemType, SlotLimitConfigId, StationRef, StationSlotId, WorldId,
};

const ITEM_A: ItemType = 1;

fn setup_world_with_drone_network() -> (Universe, WorldId, factory_types::PowerNetworkRef) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(100_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    universe.add_drone_network();
    universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    (universe, world, network)
}

fn supply_station(
    item: ItemType,
    coords: GlobalPosition,
    power: Option<factory_types::PowerNetworkRef>,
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
        power_network_id: power.map(|r| r.local),
    }
}

fn demand_station(
    item: ItemType,
    coords: GlobalPosition,
    power: Option<factory_types::PowerNetworkRef>,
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
        power_network_id: power.map(|r| r.local),
    }
}

// =========================================================================
// set_station_coords / station_coords
// =========================================================================

/// `set_station_coords` updates the coordinates and `station_coords` reads them back.
#[test]
fn set_and_get_station_coords() {
    let (mut universe, world, power_net) = setup_world_with_drone_network();

    let segment = factory_core::world::Segment::with_id(
        factory_types::SegmentId::new(0, 0),
        vec![],
        factory_core::production::FactoryArrays::new(),
        factory_core::logistics::RouterArrays::new(),
        vec![],
        factory_core::logistics::ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Add station at (10, 20)
    let result = universe
        .mutate_segment(segment_id, |m| {
            m.add_station(supply_station(
                ITEM_A,
                GlobalPosition::at_origin(10, 20),
                Some(power_net),
            ));
        })
        .unwrap()
        .unwrap();

    let station_local = result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = StationRef::new(segment_id, station_local);

    // Verify initial coords
    let coords = universe.station_coords(station_ref).unwrap();
    assert_eq!(coords, GlobalPosition::at_origin(10, 20));

    // Update coords
    universe.set_station_coords(station_ref, GlobalPosition::at_origin(50, 100));

    // Verify updated coords
    let coords = universe.station_coords(station_ref).unwrap();
    assert_eq!(coords, GlobalPosition::at_origin(50, 100));
}

/// Changing station coordinates mid-simulation persists through ticks
/// and doesn't break the drone system.
///
/// Note: Distance-based routing behavior is tested in
/// `drone::inter_segment::distance_based_routing_across_segments`.
/// This test verifies the Universe API path for coord changes.
#[test]
fn coord_change_persists_through_simulation() {
    let (mut universe, world, power_net) = setup_world_with_drone_network();

    let segment = factory_core::world::Segment::with_id(
        factory_types::SegmentId::new(0, 0),
        vec![],
        factory_core::production::FactoryArrays::new(),
        factory_core::logistics::RouterArrays::new(),
        vec![],
        factory_core::logistics::ConnectionBufferArrays::new(),
        vec![],
    );
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Add supplier and demander stations
    let result = universe
        .mutate_segment(segment_id, |m| {
            m.add_station(supply_station(
                ITEM_A,
                GlobalPosition::at_origin(10, 0),
                Some(power_net),
            ));
            m.add_station(demand_station(
                ITEM_A,
                GlobalPosition::at_origin(0, 0),
                Some(power_net),
            ));
        })
        .unwrap()
        .unwrap();

    let station_ids: Vec<_> = result
        .added_stations
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .collect();
    let supplier = StationRef::new(segment_id, station_ids[0]);
    let demander = StationRef::new(segment_id, station_ids[1]);

    // Seed supplier with items
    super::super::common::station_slot_add_items_via_queue(
        &mut universe,
        supplier,
        StationSlotId(0),
        50,
    );

    // Run some ticks
    for _ in 0..20 {
        universe.run();
    }

    // Change coords mid-simulation
    universe.set_station_coords(supplier, GlobalPosition::at_origin(500, 500));
    universe.set_station_coords(demander, GlobalPosition::at_origin(100, 100));

    // Verify coords persisted
    assert_eq!(
        universe.station_coords(supplier).unwrap(),
        GlobalPosition::at_origin(500, 500)
    );
    assert_eq!(
        universe.station_coords(demander).unwrap(),
        GlobalPosition::at_origin(100, 100)
    );

    // Run more ticks — should not panic
    for _ in 0..50 {
        universe.run();
    }

    // Coords still correct after simulation ticks
    assert_eq!(
        universe.station_coords(supplier).unwrap(),
        GlobalPosition::at_origin(500, 500)
    );
}
