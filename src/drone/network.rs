//! Drone network for coordinating logistics between stations.
//!
//! A drone network groups stations that can exchange items via drones.
//! Matching is distance-based: closest supplier/demander is preferred.

use crate::drone::station::StationArrays;
use crate::types::{DroneNetworkId, ItemType, StationId, StationSlotId, Ticks};

/// A network of logistics stations that can exchange items via drones.
///
/// Networks are independent - stations can only send drones to other stations
/// in the same network. Each network tracks its own current tick for scheduling.
#[derive(Debug)]
pub struct DroneNetwork {
    /// Network identifier.
    id: DroneNetworkId,
    /// Current simulation tick.
    current_tick: Ticks,
}

impl DroneNetwork {
    /// Creates a new drone network with the given ID.
    pub fn new(id: DroneNetworkId) -> Self {
        Self {
            id,
            current_tick: 0,
        }
    }

    /// Returns the network ID.
    pub fn id(&self) -> DroneNetworkId {
        self.id
    }

    /// Returns the current tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    /// Advances the network tick.
    pub fn advance_tick(&mut self) {
        self.current_tick = self.current_tick.wrapping_add(1);
    }

    /// Sets the current tick (for synchronization with World).
    pub fn set_tick(&mut self, tick: Ticks) {
        self.current_tick = tick;
    }
}

// =============================================================================
// Matching Algorithms
// =============================================================================

/// Result of a supplier match.
#[derive(Debug, Clone, Copy)]
pub struct SupplierMatch {
    /// Station ID of the supplier.
    pub station_id: StationId,
    /// Slot ID within the supplier station.
    pub slot_id: StationSlotId,
    /// Available quantity at the supplier.
    pub available: u32,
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
    pub available_space: u32,
    /// Distance from the supplier.
    pub distance: f32,
}

/// Finds the closest supplier for a given item type and minimum quantity.
///
/// Returns the best match based on distance (closest first).
pub fn find_closest_supplier(
    demander_id: StationId,
    item_type: ItemType,
    min_quantity: u32,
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
            let distance = demander_coords.distance_to(&supplier_coords);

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

        // Skip stations with no available drones (can't receive push if busy)
        // Actually, for push we check if the demander has space, not drones
        // The supplier is the one sending the drone

        // Check if this station has a demand slot for the item type with available space
        if let Some((slot_id, available_space)) =
            stations.find_demand_slot_for_item(station_id, item_type)
        {
            let demander_coords = stations.coordinates(station_id);
            let distance = supplier_coords.distance_to(&demander_coords);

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

/// Finds a backhaul opportunity: a supply slot at the destination that matches
/// a demand slot at the drone's owner station.
///
/// Returns (item_type, quantity, source_slot, dest_slot) if a backhaul is possible.
pub fn find_backhaul_opportunity(
    at_station: StationId,
    owner_station: StationId,
    stations: &StationArrays,
) -> Option<(ItemType, u32, StationSlotId, StationSlotId)> {
    let at_config = stations.config(at_station)?;
    let owner_config = stations.config(owner_station)?;

    // For each supply slot at the current station
    for (i, slot_config) in at_config.slots.iter().enumerate() {
        if !slot_config.is_supply() {
            continue;
        }

        let at_slot_id = StationSlotId(i);
        let at_state = stations.slot_state(at_station, at_slot_id)?;
        let available = at_state.available_to_supply();

        // Need at least min_batch_size to ship
        if available < slot_config.min_batch_size {
            continue;
        }

        // Check if owner has a demand slot for this item type with space
        for (j, owner_slot_config) in owner_config.slots.iter().enumerate() {
            if !owner_slot_config.is_demand() {
                continue;
            }
            if owner_slot_config.item_type != slot_config.item_type {
                continue;
            }

            let owner_slot_id = StationSlotId(j);
            let owner_state = stations.slot_state(owner_station, owner_slot_id)?;
            let space = owner_state.available_to_receive(owner_slot_config.capacity);

            if space > 0 {
                // Found a backhaul opportunity
                let quantity = available.min(space).min(slot_config.min_batch_size.max(1));
                return Some((slot_config.item_type, quantity, at_slot_id, owner_slot_id));
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::station::{StationConfig, StationSlotConfig};
    use crate::types::Coordinates;

    fn setup_test_stations() -> StationArrays {
        let mut stations = StationArrays::new();

        // Station 0 at origin - demander for item type 1
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)]).with_drones(5);
        stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));

        // Station 1 at (30, 40) - supplier for item type 1 (distance 50 from origin)
        let config1 =
            StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)]).with_drones(5);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        // Add some items to supply
        if let Some(state) = stations.slot_state_mut(id1, StationSlotId(0)) {
            state.item_count = 50;
        }

        // Station 2 at (10, 0) - supplier for item type 1 (distance 10 from origin, closer!)
        let config2 =
            StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)]).with_drones(5);
        let id2 = stations.add(config2, Coordinates::new(10.0, 0.0), DroneNetworkId(0));
        // Add some items to supply
        if let Some(state) = stations.slot_state_mut(id2, StationSlotId(0)) {
            state.item_count = 30;
        }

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
        if let Some(state) = stations.slot_state_mut(StationId(2), StationSlotId(0)) {
            state.item_count = 5;
        }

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
        let config0 =
            StationConfig::new(vec![StationSlotConfig::supply(1, 100, true)]).with_drones(5);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        if let Some(state) = stations.slot_state_mut(id0, StationSlotId(0)) {
            state.item_count = 50;
        }

        // Station 1 - demander far away
        let config1 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)]).with_drones(5);
        stations.add(config1, Coordinates::new(100.0, 0.0), DroneNetworkId(0));

        // Station 2 - demander closer
        let config2 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)]).with_drones(5);
        stations.add(config2, Coordinates::new(20.0, 0.0), DroneNetworkId(0));

        let result = find_closest_demander(StationId(0), 1, DroneNetworkId(0), &stations);

        assert!(result.is_some());
        let m = result.unwrap();
        assert_eq!(m.station_id, StationId(2)); // Closer demander
    }
}
