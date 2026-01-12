//! Integration tests for drone coordinate system and cost functions.
//!
//! These tests verify the coordinate system and custom cost functions.
//! Note: These tests focus on the coordinate/cost APIs rather than full station setup.

use factory_core::world::World;
use factory_types::{Coordinates, Energy, default_energy_cost, default_time_cost};

// Note: Tests for set_station_coords/station_coords require actual stations
// to be created via segment.add_station(). Those APIs are tested indirectly
// through the inter_segment tests which create full station infrastructure.

#[test]
fn default_energy_cost_same_dimension() {
    let coords_a = Coordinates::new(0.0, 0.0);
    let coords_b = Coordinates::new(30.0, 40.0); // Distance 50

    // Regular flight: linear distance * 100
    let cost = default_energy_cost(&coords_a, &coords_b, false);
    let linear_distance = coords_a.linear_distance_to(&coords_b).unwrap();
    assert_eq!(cost, (linear_distance * 100.0) as Energy);

    // Warp flight: fixed 1000
    let warp_cost = default_energy_cost(&coords_a, &coords_b, true);
    assert_eq!(warp_cost, 1000);
}

#[test]
fn default_energy_cost_cross_dimension() {
    let coords_a = Coordinates::with_dimension(0.0, 0.0, 0);
    let coords_b = Coordinates::with_dimension(10.0, 10.0, 1);

    // Regular flight across dimensions: impossible (Energy::MAX)
    let cost = default_energy_cost(&coords_a, &coords_b, false);
    assert_eq!(cost, Energy::MAX);

    // Warp flight across dimensions: fixed 1000
    let warp_cost = default_energy_cost(&coords_a, &coords_b, true);
    assert_eq!(warp_cost, 1000);
}

#[test]
fn default_time_cost_same_dimension() {
    let coords_a = Coordinates::new(0.0, 0.0);
    let coords_b = Coordinates::new(30.0, 40.0); // Euclidean distance 50

    // Regular flight: euclidean distance / 10, ceil
    let time = default_time_cost(&coords_a, &coords_b, false);
    let distance = coords_a.distance_to(&coords_b).unwrap();
    assert_eq!(time, (distance / 10.0).ceil() as u32);

    // Warp flight: fixed 10 ticks
    let warp_time = default_time_cost(&coords_a, &coords_b, true);
    assert_eq!(warp_time, 10);
}

#[test]
fn default_time_cost_cross_dimension() {
    let coords_a = Coordinates::with_dimension(0.0, 0.0, 0);
    let coords_b = Coordinates::with_dimension(10.0, 10.0, 1);

    // Regular flight across dimensions: impossible (u32::MAX)
    let time = default_time_cost(&coords_a, &coords_b, false);
    assert_eq!(time, u32::MAX);

    // Warp flight across dimensions: fixed 10 ticks
    let warp_time = default_time_cost(&coords_a, &coords_b, true);
    assert_eq!(warp_time, 10);
}

#[test]
fn custom_cost_functions() {
    // Custom cost function that doubles the default cost
    fn double_energy_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> Energy {
        default_energy_cost(from, to, is_warp) * 2
    }

    // Custom time function that halves the default time
    fn half_time_cost(from: &Coordinates, to: &Coordinates, is_warp: bool) -> u32 {
        default_time_cost(from, to, is_warp) / 2
    }

    let mut world = World::new();
    let network_id = world.add_drone_network();

    // Set custom cost functions
    world.set_energy_cost_fn(network_id, double_energy_cost);
    world.set_time_cost_fn(network_id, half_time_cost);

    // Verify functions were set
    let energy_fn = world.energy_cost_fn(network_id).unwrap();
    let time_fn = world.time_cost_fn(network_id).unwrap();

    let coords_a = Coordinates::new(0.0, 0.0);
    let coords_b = Coordinates::new(10.0, 0.0);

    // Verify custom functions produce expected results
    let energy = energy_fn(&coords_a, &coords_b, false);
    let default_energy = default_energy_cost(&coords_a, &coords_b, false);
    assert_eq!(energy, default_energy * 2);

    let time = time_fn(&coords_a, &coords_b, false);
    let default_time = default_time_cost(&coords_a, &coords_b, false);
    assert_eq!(time, default_time / 2);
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
