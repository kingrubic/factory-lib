//! Matching algorithms for finding suppliers and demanders.
//!
//! These algorithms operate on [`StationArrays`] to find the best match for
//! logistics requests based on distance (closest first).

use crate::drone::station::StationArrays;
use factory_types::{DroneNetworkId, ItemType, StationId, StationSlotId};

/// Result of a supplier match.
#[derive(Debug, Clone, Copy)]
pub struct SupplierMatch {
    /// Station ID of the supplier.
    pub station_id: StationId,
    /// Slot ID within the supplier station.
    pub slot_id: StationSlotId,
    /// Available quantity at the supplier.
    pub available: u16,
    /// Distance from the demander.
    pub distance: f32,
}

/// Result of a demander match.
#[derive(Debug, Clone, Copy)]
pub struct DemanderMatch {
    /// Station ID of the demander.
    pub station_id: StationId,
    /// Slot ID within the demander station.
    pub slot_id: StationSlotId,
    /// Available space at the demander.
    pub available_space: u16,
    /// Distance from the supplier.
    pub distance: f32,
}

/// Finds the closest supplier for a given item type and minimum quantity.
///
/// Returns the best match based on distance (closest first).
/// Only finds suppliers at the same global position as the demander.
pub fn find_closest_supplier(
    demander_id: StationId,
    item_type: ItemType,
    min_quantity: u16,
    network_id: DroneNetworkId,
    stations: &StationArrays,
) -> Option<SupplierMatch> {
    let demander_coords = stations.coordinates(demander_id);
    let mut best_match: Option<SupplierMatch> = None;

    for station_id in stations.stations_in_network(network_id) {
        // Skip self
        if station_id == demander_id {
            continue;
        }

        // Check if this station has a supply slot for the item type with enough items
        if let Some((slot_id, available)) =
            stations.find_supply_slot_for_item(station_id, item_type, min_quantity)
        {
            let supplier_coords = stations.coordinates(station_id);
            // distance_to returns None for different global positions
            let Some(distance) = demander_coords.distance_to(&supplier_coords) else {
                continue; // Skip suppliers at different global positions
            };

            // Check if this is closer than current best
            let is_better = match &best_match {
                None => true,
                Some(current) => distance < current.distance,
            };

            if is_better {
                best_match = Some(SupplierMatch {
                    station_id,
                    slot_id,
                    available,
                    distance,
                });
            }
        }
    }

    best_match
}

/// Finds the closest demander for a given item type.
///
/// Returns the best match based on distance (closest first).
/// Only finds demanders at the same global position as the supplier.
pub fn find_closest_demander(
    supplier_id: StationId,
    item_type: ItemType,
    network_id: DroneNetworkId,
    stations: &StationArrays,
) -> Option<DemanderMatch> {
    let supplier_coords = stations.coordinates(supplier_id);
    let mut best_match: Option<DemanderMatch> = None;

    for station_id in stations.stations_in_network(network_id) {
        // Skip self
        if station_id == supplier_id {
            continue;
        }

        // Check if this station has a demand slot for the item type with available space
        if let Some((slot_id, available_space)) =
            stations.find_demand_slot_for_item(station_id, item_type)
        {
            let demander_coords = stations.coordinates(station_id);
            // distance_to returns None for different global positions
            let Some(distance) = supplier_coords.distance_to(&demander_coords) else {
                continue; // Skip demanders at different global positions
            };

            // Check if this is closer than current best
            let is_better = match &best_match {
                None => true,
                Some(current) => distance < current.distance,
            };

            if is_better {
                best_match = Some(DemanderMatch {
                    station_id,
                    slot_id,
                    available_space,
                    distance,
                });
            }
        }
    }

    best_match
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::station::{StationConfig, StationSlotConfig};
    use factory_types::{Coordinates, SlotLimitConfigId};

    fn setup_test_stations() -> StationArrays {
        let mut stations = StationArrays::new();

        // Station 0 at origin - demander for item type 1
        let config0 = StationConfig::new(
            vec![StationSlotConfig::demand(1, 100)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));

        // Station 1 at (30, 40) - supplier for item type 1 (distance 50 from origin)
        let config1 = StationConfig::new(
            vec![StationSlotConfig::supply(1, 100, false)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        // Add some items to supply
        stations
            .slot_states_mut()
            .set_item_count(id1.0 as usize, 0, 50);

        // Station 2 at (10, 0) - supplier for item type 1 (distance 10 from origin, closer!)
        let config2 = StationConfig::new(
            vec![StationSlotConfig::supply(1, 100, false)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        let id2 = stations.add(config2, Coordinates::new(10.0, 0.0), DroneNetworkId(0));
        // Add some items to supply
        stations
            .slot_states_mut()
            .set_item_count(id2.0 as usize, 0, 30);

        stations
    }

    #[test]
    fn find_closest_supplier_returns_nearest() {
        let stations = setup_test_stations();

        // Demander is station 0, should find station 2 (closer) as supplier
        let result = find_closest_supplier(
            StationId(0),
            1, // item_type
            1, // min_quantity
            DroneNetworkId(0),
            &stations,
        );

        assert!(result.is_some());
        let m = result.unwrap();
        assert_eq!(m.station_id, StationId(2)); // Station 2 is closer
        assert!((m.distance - 10.0).abs() < 0.001);
    }

    #[test]
    fn find_closest_supplier_respects_min_quantity() {
        let mut stations = setup_test_stations();

        // Reduce station 2's supply to below min_quantity
        stations.slot_states_mut().set_item_count(2, 0, 5);

        // Now with min_quantity=10, should find station 1 instead
        let result = find_closest_supplier(
            StationId(0),
            1,
            10, // min_quantity
            DroneNetworkId(0),
            &stations,
        );

        assert!(result.is_some());
        let m = result.unwrap();
        assert_eq!(m.station_id, StationId(1)); // Station 1 has enough
    }

    #[test]
    fn find_closest_demander_works() {
        let mut stations = StationArrays::new();

        // Station 0 - supplier
        let config0 = StationConfig::new(
            vec![StationSlotConfig::supply(1, 100, true)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations
            .slot_states_mut()
            .set_item_count(id0.0 as usize, 0, 50);

        // Station 1 - demander far away
        let config1 = StationConfig::new(
            vec![StationSlotConfig::demand(1, 100)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        stations.add(config1, Coordinates::new(100.0, 0.0), DroneNetworkId(0));

        // Station 2 - demander closer
        let config2 = StationConfig::new(
            vec![StationSlotConfig::demand(1, 100)],
            SlotLimitConfigId(0),
        )
        .with_drones(5);
        stations.add(config2, Coordinates::new(20.0, 0.0), DroneNetworkId(0));

        let result = find_closest_demander(StationId(0), 1, DroneNetworkId(0), &stations);

        assert!(result.is_some());
        let m = result.unwrap();
        assert_eq!(m.station_id, StationId(2)); // Closer demander
    }
}
