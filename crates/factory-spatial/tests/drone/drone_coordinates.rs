//! Integration tests for drone coordinate system and transport cost configuration.
//!
//! These tests verify the coordinate system and `TransportCostConfig` behavior.

use factory_spatial::{SpatialSim, TransportCostConfig};
use factory_spatial_types::{Fixed, GlobalPosition};

// Note: Tests for set_station_coords/station_coords require actual stations
// to be created via segment.add_station(). Those APIs are tested indirectly
// through the inter_segment tests which create full station infrastructure.

#[test]
fn transport_cost_config_local_same_global_position() {
    let config = TransportCostConfig::default_config();
    let distance = Some(Fixed::from_int(50));

    let cost = config.local_cost(distance);

    // local_static_energy=0, local_energy_per_distance=2
    // energy = 0 + ceil(50 * 2) = 100
    assert_eq!(cost.energy_cost, 100);

    // local_static_ticks=30, local_distance_per_tick=10
    // ticks = 30 + ceil(50 / 10) = 35
    assert_eq!(cost.travel_ticks, 35);
}

#[test]
fn transport_cost_config_local_cross_global_position_impossible() {
    let config = TransportCostConfig::default_config();
    let cost = config.local_cost(None);
    assert!(cost.is_impossible());
}

#[test]
fn transport_cost_config_global_cross_global_position() {
    let config = TransportCostConfig::default_config();
    // Cross-global-position: global_distance=5, default per-distance=0 so only static costs
    let cost = config.global_cost(Fixed::from_int(5));

    // global_static_energy=100, global_energy_per_distance=0
    assert_eq!(cost.energy_cost, 100);
    // global_static_ticks=30, global_distance_per_tick=0
    assert_eq!(cost.travel_ticks, 30);
}

#[test]
fn transport_cost_config_round_trip() {
    let config = TransportCostConfig::default_config();
    let one_way = config.local_cost(Some(Fixed::from_int(50)));
    let round_trip = one_way.round_trip();

    assert_eq!(round_trip.energy_cost, one_way.energy_cost * 2);
    assert_eq!(round_trip.travel_ticks, one_way.travel_ticks * 2);
}

#[test]
fn transport_cost_config_registry_via_world() {
    use factory_core::world::Universe;

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let config_id = spatial.add_transport_cost_config(TransportCostConfig {
        local_static_energy: 10,
        local_energy_per_distance: 5,
        local_static_ticks: 20,
        local_distance_per_tick: 5,
        global_static_energy: 200,
        global_energy_per_distance: 0,
        global_static_ticks: 15,
        global_distance_per_tick: 0,
        max_drone_capacity: 0,
    });

    let config = spatial.transport_cost_registry().get(config_id);
    assert_eq!(config.local_static_energy, 10);
    assert_eq!(config.global_static_energy, 200);

    // Create a drone network using this config
    let _network_id = spatial.add_drone_network_with_config(config_id);
    assert_eq!(spatial.drone_network_count(), 1);
}

#[test]
fn coordinates_distance_methods() {
    // 2-D local coordinates: (3, 4) to (0, 0)
    let coords_a = GlobalPosition::at_origin(3, 4);
    let coords_b = GlobalPosition::at_origin(0, 0);

    // Euclidean distance: sqrt(3^2 + 4^2) = 5 (exact triple).
    let euclidean = coords_a.local_distance_to(&coords_b).unwrap();
    assert_eq!(euclidean, Fixed::from_int(5));

    // Linear (Manhattan) distance: |3| + |4| = 7.
    let linear = coords_a.linear_local_distance_to(&coords_b).unwrap();
    assert_eq!(linear, Fixed::from_int(7));
}

#[test]
fn coordinates_distance_second_pair() {
    // 2-D local coordinates: (1, 2) to (4, 6) — the local frame is 2-D
    // (elevation is out of the routing metric; see the substrate plan).
    let coords_a = GlobalPosition::at_origin(1, 2);
    let coords_b = GlobalPosition::at_origin(4, 6);

    // Euclidean distance: sqrt(3^2 + 4^2) = 5 (exact triple).
    let euclidean = coords_a.local_distance_to(&coords_b).unwrap();
    assert_eq!(euclidean, Fixed::from_int(5));

    // Linear (Manhattan) distance: |3| + |4| = 7.
    let linear = coords_a.linear_local_distance_to(&coords_b).unwrap();
    assert_eq!(linear, Fixed::from_int(7));
}
