//! Integration tests for drone coordinate system and transport cost configuration.
//!
//! These tests verify the coordinate system and `TransportCostConfig` behavior.

use factory_core::drone::TransportCostConfig;
use factory_types::Coordinates;

// Note: Tests for set_station_coords/station_coords require actual stations
// to be created via segment.add_station(). Those APIs are tested indirectly
// through the inter_segment tests which create full station infrastructure.

#[test]
fn transport_cost_config_regular_same_dimension() {
    let config = TransportCostConfig::default_config();
    let distance = Some(50.0);

    let cost = config.regular_cost(distance);

    // regular_static_energy=0, regular_energy_per_distance=2
    // energy = 0 + ceil(50 * 2) = 100
    assert_eq!(cost.energy_cost, 100);

    // regular_static_ticks=30, regular_ticks_per_distance=0.1
    // ticks = 30 + ceil(50 * 0.1) = 35
    assert_eq!(cost.travel_ticks, 35);
}

#[test]
fn transport_cost_config_regular_cross_dimension_impossible() {
    let config = TransportCostConfig::default_config();
    let cost = config.regular_cost(None);
    assert!(cost.is_impossible());
}

#[test]
fn transport_cost_config_warp_cross_warp() {
    let config = TransportCostConfig::default_config();
    // Cross-warp: warp_distance=5.0, default per-distance=0 so only static costs
    let cost = config.warp_cost(5.0);

    // warp_static_energy=100, warp_energy_per_distance=0
    assert_eq!(cost.energy_cost, 100);
    // warp_static_ticks=30, warp_ticks_per_distance=0
    assert_eq!(cost.travel_ticks, 30);
}

#[test]
fn transport_cost_config_round_trip() {
    let config = TransportCostConfig::default_config();
    let one_way = config.regular_cost(Some(50.0));
    let round_trip = one_way.round_trip();

    assert_eq!(round_trip.energy_cost, one_way.energy_cost * 2);
    assert_eq!(round_trip.travel_ticks, one_way.travel_ticks * 2);
}

#[test]
fn transport_cost_config_registry_via_world() {
    use factory_core::world::World;

    let mut world = World::new_sequential();
    let config_id = world.add_transport_cost_config(TransportCostConfig {
        regular_static_energy: 10,
        regular_energy_per_distance: 5,
        regular_static_ticks: 20,
        regular_ticks_per_distance: 0.2,
        warp_static_energy: 200,
        warp_energy_per_distance: 0,
        warp_static_ticks: 15,
        warp_ticks_per_distance: 0.0,
    });

    let config = world.transport_cost_registry().get(config_id);
    assert_eq!(config.regular_static_energy, 10);
    assert_eq!(config.warp_static_energy, 200);

    // Create a drone network using this config
    let _network_id = world.add_drone_network_with_config(config_id);
    assert_eq!(world.drone_network_count(), 1);
}

#[test]
fn coordinates_distance_methods() {
    // 3D coordinates: (3, 4, 0) to (0, 0, 0)
    let coords_a = Coordinates::new_3d(3.0, 4.0, 0.0);
    let coords_b = Coordinates::new_3d(0.0, 0.0, 0.0);

    // Euclidean distance: sqrt(3^2 + 4^2 + 0^2) = 5.0
    let euclidean = coords_a.distance_to(&coords_b).unwrap();
    assert!((euclidean - 5.0).abs() < 0.01);

    // Linear (Manhattan) distance: |3| + |4| + |0| = 7.0
    let linear = coords_a.linear_distance_to(&coords_b).unwrap();
    assert!((linear - 7.0).abs() < 0.01);
}

#[test]
fn coordinates_3d_distance() {
    // 3D coordinates: (1, 2, 2) to (4, 6, 2)
    let coords_a = Coordinates::new_3d(1.0, 2.0, 2.0);
    let coords_b = Coordinates::new_3d(4.0, 6.0, 2.0);

    // Euclidean distance: sqrt(3^2 + 4^2 + 0^2) = 5.0
    let euclidean = coords_a.distance_to(&coords_b).unwrap();
    assert!((euclidean - 5.0).abs() < 0.01);

    // Linear (Manhattan) distance: |3| + |4| + |0| = 7.0
    let linear = coords_a.linear_distance_to(&coords_b).unwrap();
    assert!((linear - 7.0).abs() < 0.01);
}
