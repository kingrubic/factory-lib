//! Supplier capacity cache for network-level demand matching.
//!
//! Each drone network maintains an authoritative cache of supplier capacities,
//! updated from segment capacity broadcasts at the sync barrier. The network
//! uses this cache to match demand requests to the closest suitable suppliers.
//!
//! This enables parallel execution: segments can run independently while the
//! network processes requests using its (slightly stale) cached view of capacities.

use std::collections::HashMap;

use crate::drone::messages::CapacityUpdate;
use factory_types::{Coordinates, Energy, GlobalStationId, ItemType, StationSlotId, Ticks};

/// Cached capacity information for a supplier slot.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CachedCapacity {
    /// Quantity available at this supplier slot.
    pub available: u32,
    /// Supplier station's coordinates (for distance calculation).
    pub coordinates: Coordinates,
    /// Tick when this capacity was cached.
    pub cached_at: Ticks,
    /// Whether this slot has push mode enabled.
    pub push_enabled: bool,
    /// Number of regular drones available at this station.
    pub available_drones: u16,
    /// Number of warp drones available at this station.
    pub available_warp_drones: u16,
    /// Energy available at this station (shared between modes).
    pub available_energy: Energy,
    /// Regular drone speed.
    pub drone_speed: f32,
    /// Warp drone speed.
    pub warp_drone_speed: f32,
    /// Energy cost per unit distance for regular drones.
    pub energy_per_distance: Energy,
    /// Fixed energy cost for warp trips.
    pub warp_energy_cost: Energy,
    /// Fixed travel time for warp trips.
    pub warp_travel_ticks: Ticks,
}

/// Per-network cache of supplier capacities.
///
/// Owned by DroneNetwork, not segments. Updated at sync barrier from segment
/// capacity broadcasts. The network uses this cache to match demand requests
/// to the closest suppliers with sufficient capacity.
#[derive(Debug, Default, PartialEq)]
pub struct SupplierCache {
    /// Map: (ItemType, GlobalStationId, SlotId) → CachedCapacity
    /// Key includes slot_id to distinguish multiple supply slots for same item type.
    entries: HashMap<(ItemType, GlobalStationId, StationSlotId), CachedCapacity>,
}

impl SupplierCache {
    /// Creates a new empty supplier cache.
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Find best supplier for item type (closest to demander with sufficient capacity).
    ///
    /// Returns the closest supplier that has at least `min_qty` items available.
    /// The demander's coordinates are used to calculate distances.
    ///
    /// Only finds suppliers in the same dimension as the demander (for Regular transport).
    /// For cross-dimension transport, use `find_warp_supplier`.
    ///
    /// Returns `None` if no suitable supplier is found.
    pub fn find_supplier(
        &self,
        item_type: ItemType,
        min_qty: u32,
        demander_coords: Coordinates,
    ) -> Option<(GlobalStationId, StationSlotId, &CachedCapacity)> {
        let mut best: Option<(GlobalStationId, StationSlotId, &CachedCapacity, f32)> = None;

        for ((cached_item_type, station_id, slot_id), capacity) in &self.entries {
            // Filter by item type and minimum quantity
            if *cached_item_type != item_type {
                continue;
            }
            if capacity.available < min_qty {
                continue;
            }

            // distance_to returns None for different dimensions (Regular transport)
            let Some(distance) = demander_coords.distance_to(&capacity.coordinates) else {
                continue;
            };

            match &best {
                None => {
                    best = Some((*station_id, *slot_id, capacity, distance));
                }
                Some((_, _, _, best_distance)) if distance < *best_distance => {
                    best = Some((*station_id, *slot_id, capacity, distance));
                }
                _ => {}
            }
        }

        best.map(|(station_id, slot_id, capacity, _)| (station_id, slot_id, capacity))
    }

    /// Find best supplier for item type, including cross-dimension suppliers for warp.
    ///
    /// Unlike `find_supplier`, this considers suppliers in ANY dimension.
    /// - Same-dimension suppliers are preferred and sorted by distance.
    /// - Cross-dimension suppliers are returned if no same-dimension supplier is found.
    ///
    /// This enables warp transport to work across dimensions.
    ///
    /// Note: This function does NOT check drone availability. The network's scheduling
    /// logic determines whether PULL (demander dispatches) or PUSH (supplier dispatches)
    /// is feasible based on who has drones available.
    pub fn find_supplier_any_dimension(
        &self,
        item_type: ItemType,
        min_qty: u32,
        demander_coords: Coordinates,
    ) -> Option<(GlobalStationId, StationSlotId, &CachedCapacity)> {
        // First, try same-dimension suppliers (prefer regular transport)
        if let Some(result) = self.find_supplier(item_type, min_qty, demander_coords) {
            return Some(result);
        }

        // No same-dimension supplier found, look for cross-dimension suppliers
        let mut best: Option<(GlobalStationId, StationSlotId, &CachedCapacity)> = None;

        for ((cached_item_type, station_id, slot_id), capacity) in &self.entries {
            if *cached_item_type != item_type {
                continue;
            }
            if capacity.available < min_qty {
                continue;
            }
            // Must be cross-dimension (same-dimension already handled above)
            if demander_coords.same_dimension(&capacity.coordinates) {
                continue;
            }
            // Take first match (no meaningful distance ordering for cross-dimension)
            if best.is_none() {
                best = Some((*station_id, *slot_id, capacity));
            }
        }

        best
    }

    /// Find all suppliers for item type, sorted by distance to demander.
    ///
    /// Returns all suppliers that have at least `min_qty` items available,
    /// sorted by distance (closest first).
    ///
    /// Only returns suppliers in the same dimension as the demander.
    pub fn find_suppliers_sorted(
        &self,
        item_type: ItemType,
        min_qty: u32,
        demander_coords: Coordinates,
    ) -> Vec<(GlobalStationId, StationSlotId, CachedCapacity, f32)> {
        let mut results: Vec<_> = self
            .entries
            .iter()
            .filter(|((cached_item_type, _, _), capacity)| {
                *cached_item_type == item_type && capacity.available >= min_qty
            })
            .filter_map(|((_, station_id, slot_id), capacity)| {
                // Only include suppliers in the same dimension
                let distance = demander_coords.distance_to(&capacity.coordinates)?;
                Some((*station_id, *slot_id, *capacity, distance))
            })
            .collect();

        results.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
        results
    }

    /// Find push-capable suppliers for item type, sorted by distance to demander.
    ///
    /// Returns suppliers that:
    /// - Have push_enabled = true
    /// - Have at least `min_qty` items available
    /// - Have at least one drone available
    /// - Have sufficient energy for the trip (based on distance)
    /// - Are in the same dimension as the demander
    ///
    /// Results are sorted by distance (closest first).
    pub fn find_push_suppliers(
        &self,
        item_type: ItemType,
        min_qty: u32,
        demander_coords: Coordinates,
        min_energy_needed: impl Fn(f32, Energy) -> Energy, // (distance, energy_per_distance) -> energy
    ) -> Vec<(GlobalStationId, StationSlotId, CachedCapacity, f32)> {
        let mut results: Vec<_> = self
            .entries
            .iter()
            .filter_map(|((cached_item_type, station_id, slot_id), capacity)| {
                if *cached_item_type != item_type {
                    return None;
                }
                if capacity.available < min_qty {
                    return None;
                }
                if !capacity.push_enabled {
                    return None;
                }
                if capacity.available_drones == 0 {
                    return None;
                }
                // distance_to returns None for different dimensions
                let distance = demander_coords.distance_to(&capacity.coordinates)?;
                // Check energy - supplier needs enough for round-trip
                let energy_needed = min_energy_needed(distance, capacity.energy_per_distance);
                if capacity.available_energy < energy_needed {
                    return None;
                }
                Some((*station_id, *slot_id, *capacity, distance))
            })
            .collect();

        results.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
        results
    }

    /// Find push-capable suppliers including cross-dimension for warp transport.
    ///
    /// Like `find_push_suppliers`, but also considers cross-dimension suppliers
    /// that have warp drones available. Same-dimension suppliers are preferred
    /// and returned first (sorted by distance), followed by cross-dimension suppliers.
    ///
    /// For cross-dimension suppliers:
    /// - Must have `available_warp_drones > 0`
    /// - Must have sufficient energy for warp round-trip (`warp_energy_cost * 2`)
    ///
    /// Returns suppliers with distance (f32::MAX for cross-dimension to sort them last).
    pub fn find_push_suppliers_any_dimension(
        &self,
        item_type: ItemType,
        min_qty: u32,
        demander_coords: Coordinates,
        min_energy_needed: impl Fn(f32, Energy) -> Energy, // (distance, energy_per_distance) -> energy
    ) -> Vec<(GlobalStationId, StationSlotId, CachedCapacity, f32)> {
        // First, get same-dimension suppliers (existing behavior)
        let mut results =
            self.find_push_suppliers(item_type, min_qty, demander_coords, &min_energy_needed);

        // Then add cross-dimension suppliers with warp capability
        let cross_dim: Vec<_> = self
            .entries
            .iter()
            .filter_map(|((cached_item_type, station_id, slot_id), capacity)| {
                if *cached_item_type != item_type {
                    return None;
                }
                if capacity.available < min_qty {
                    return None;
                }
                if !capacity.push_enabled {
                    return None;
                }
                // Must be cross-dimension (same-dimension handled above)
                if demander_coords.same_dimension(&capacity.coordinates) {
                    return None;
                }
                // Cross-dimension requires warp drones
                if capacity.available_warp_drones == 0 {
                    return None;
                }
                // Check energy for warp round-trip
                let warp_round_trip_energy = capacity.warp_energy_cost * 2;
                if capacity.available_energy < warp_round_trip_energy {
                    return None;
                }
                // Use f32::MAX as distance to sort cross-dimension last
                Some((*station_id, *slot_id, *capacity, f32::MAX))
            })
            .collect();

        results.extend(cross_dim);
        results
    }

    /// Update cache from segment capacity broadcasts.
    ///
    /// Each update replaces the existing entry (if any) for that supplier/slot combination.
    /// Called at the sync barrier when the network ingests capacity updates from segments.
    pub fn apply_updates(&mut self, updates: &[CapacityUpdate], current_tick: Ticks) {
        for update in updates {
            let key = (update.item_type, update.supplier, update.slot_id);
            let capacity = CachedCapacity {
                available: update.available,
                coordinates: update.coordinates,
                cached_at: current_tick,
                push_enabled: update.push_enabled,
                available_drones: update.available_drones,
                available_warp_drones: update.available_warp_drones,
                available_energy: update.available_energy,
                drone_speed: update.drone_speed,
                warp_drone_speed: update.warp_drone_speed,
                energy_per_distance: update.energy_per_distance,
                warp_energy_cost: update.warp_energy_cost,
                warp_travel_ticks: update.warp_travel_ticks,
            };

            if update.available > 0 {
                self.entries.insert(key, capacity);
            } else {
                // Remove entries with zero capacity
                self.entries.remove(&key);
            }
        }
    }

    /// Decrements cached capacity for a supplier slot.
    ///
    /// Called by the network after accepting a request to prevent over-commitment
    /// when multiple requests target the same supplier in the same tick.
    /// Removes the entry if capacity drops to zero.
    pub fn decrement_capacity(
        &mut self,
        item_type: ItemType,
        supplier: GlobalStationId,
        slot_id: StationSlotId,
        quantity: u32,
    ) {
        let key = (item_type, supplier, slot_id);
        if let Some(capacity) = self.entries.get_mut(&key) {
            capacity.available = capacity.available.saturating_sub(quantity);
            if capacity.available == 0 {
                self.entries.remove(&key);
            }
        }
    }

    /// Invalidate stale entries (TTL-based).
    ///
    /// Removes all entries older than `ttl` ticks.
    pub fn invalidate_stale(&mut self, current_tick: Ticks, ttl: Ticks) {
        self.entries
            .retain(|_, capacity| current_tick.saturating_sub(capacity.cached_at) < ttl);
    }

    /// Returns the number of cached entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns true if the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Clears all cached entries.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{DroneNetworkId, SegmentId, SegmentLocalStationId};

    fn make_station(segment: usize, local: u32) -> GlobalStationId {
        GlobalStationId {
            segment_id: SegmentId::new(segment as u16, 0),
            local_id: SegmentLocalStationId(local),
        }
    }

    /// Creates a CapacityUpdate for testing with default push-related fields.
    fn make_capacity_update(
        supplier: GlobalStationId,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u32,
        coordinates: Coordinates,
        tick: Ticks,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id,
            item_type,
            available,
            coordinates,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_drones: 2,
            available_warp_drones: 0,
            available_energy: 1000,
            drone_speed: 10.0,
            warp_drone_speed: 5.0,
            energy_per_distance: 1,
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
        }
    }

    #[test]
    fn empty_cache_returns_none() {
        let cache = SupplierCache::new();
        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_none());
    }

    #[test]
    fn find_single_supplier() {
        let mut cache = SupplierCache::new();

        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_some());

        let (station_id, slot_id, capacity) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
        assert_eq!(slot_id, StationSlotId(0));
        assert_eq!(capacity.available, 100);
    }

    #[test]
    fn find_closest_supplier() {
        let mut cache = SupplierCache::new();

        let updates = vec![
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::new(100.0, 0.0), // Far
                0,
            ),
            make_capacity_update(
                make_station(1, 0),
                StationSlotId(0),
                42,
                50,
                Coordinates::new(10.0, 0.0), // Close
                0,
            ),
        ];

        cache.apply_updates(&updates, 0);

        // Demander at origin should find closer supplier
        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_some());

        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(1, 0));
    }

    #[test]
    fn filter_by_min_quantity() {
        let mut cache = SupplierCache::new();

        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            10,
            Coordinates::new(10.0, 0.0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Should find with min_qty = 10
        let result = cache.find_supplier(42, 10, Coordinates::new(0.0, 0.0));
        assert!(result.is_some());

        // Should not find with min_qty = 11
        let result = cache.find_supplier(42, 11, Coordinates::new(0.0, 0.0));
        assert!(result.is_none());
    }

    #[test]
    fn zero_capacity_removes_entry() {
        let mut cache = SupplierCache::new();

        // Add entry
        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        )];
        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 1);

        // Update with zero capacity
        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            0,
            Coordinates::new(10.0, 0.0),
            1,
        )];
        cache.apply_updates(&updates, 1);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn invalidate_stale_entries() {
        let mut cache = SupplierCache::new();

        let updates = [
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::new(10.0, 0.0),
                0,
            ),
            make_capacity_update(
                make_station(1, 0),
                StationSlotId(0),
                42,
                50,
                Coordinates::new(20.0, 0.0),
                5,
            ),
        ];

        cache.apply_updates(&updates[0..1], 0);
        cache.apply_updates(&updates[1..2], 5);
        assert_eq!(cache.len(), 2);

        // Invalidate entries older than 3 ticks (at tick 7)
        cache.invalidate_stale(7, 3);

        // First entry (cached at 0) should be removed, second (cached at 5) should remain
        assert_eq!(cache.len(), 1);

        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_some());
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(1, 0));
    }

    #[test]
    fn multiple_slots_same_item() {
        let mut cache = SupplierCache::new();

        // Same station, same item, different slots
        let updates = vec![
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::new(10.0, 0.0),
                0,
            ),
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(1),
                42,
                200,
                Coordinates::new(10.0, 0.0),
                0,
            ),
        ];

        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn decrement_capacity_reduces_available() {
        let mut cache = SupplierCache::new();

        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Decrement by 30
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 30);

        // Should now have 70 available
        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_some());
        let (_, _, capacity) = result.unwrap();
        assert_eq!(capacity.available, 70);

        // Should not find if we need more than 70
        let result = cache.find_supplier(42, 71, Coordinates::new(0.0, 0.0));
        assert!(result.is_none());
    }

    #[test]
    fn decrement_capacity_removes_when_zero() {
        let mut cache = SupplierCache::new();

        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            50,
            Coordinates::new(10.0, 0.0),
            0,
        )];

        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 1);

        // Decrement by exactly 50
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 50);

        // Entry should be removed
        assert_eq!(cache.len(), 0);
        let result = cache.find_supplier(42, 1, Coordinates::new(0.0, 0.0));
        assert!(result.is_none());
    }

    #[test]
    fn decrement_capacity_saturates_at_zero() {
        let mut cache = SupplierCache::new();

        let updates = vec![make_capacity_update(
            make_station(0, 0),
            StationSlotId(0),
            42,
            30,
            Coordinates::new(10.0, 0.0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Decrement by more than available
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 100);

        // Entry should be removed (saturated to 0)
        assert_eq!(cache.len(), 0);
    }

    /// Creates a CapacityUpdate with custom warp drone settings.
    fn make_capacity_update_with_warp(
        supplier: GlobalStationId,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u32,
        coordinates: Coordinates,
        tick: Ticks,
        available_warp_drones: u16,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier,
            slot_id,
            item_type,
            available,
            coordinates,
            network_id: DroneNetworkId(0),
            tick,
            push_enabled: false,
            available_drones: 0,
            available_warp_drones,
            available_energy: 1000,
            drone_speed: 10.0,
            warp_drone_speed: 5.0,
            energy_per_distance: 1,
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
        }
    }

    #[test]
    fn find_supplier_any_dimension_same_dimension_first() {
        let mut cache = SupplierCache::new();

        // Same dimension supplier (preferred)
        let updates = vec![make_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            0,
            2, // warp drones
        )];

        cache.apply_updates(&updates, 0);

        // Demander in same dimension should find it
        let result =
            cache.find_supplier_any_dimension(42, 1, Coordinates::with_dimension(0.0, 0.0, 0));
        assert!(result.is_some());
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_any_dimension_cross_dimension() {
        let mut cache = SupplierCache::new();

        // Supplier in dimension 0
        let updates = vec![make_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            0,
            2, // warp drones
        )];

        cache.apply_updates(&updates, 0);

        // Demander in dimension 1 should find cross-dimension supplier
        let result =
            cache.find_supplier_any_dimension(42, 1, Coordinates::with_dimension(0.0, 0.0, 1));
        assert!(
            result.is_some(),
            "Should find cross-dimension supplier for warp"
        );
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_any_dimension_cross_dim_no_supplier_drones() {
        let mut cache = SupplierCache::new();

        // Supplier in dimension 0 with NO drones at all
        // The cache should still return this - it's the network's job to decide
        // whether PULL (demander dispatches) or PUSH (supplier dispatches) is viable.
        let updates = vec![make_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            0,
            0, // NO warp drones (but demander might have warp drones for PULL)
        )];

        cache.apply_updates(&updates, 0);

        // Demander in dimension 1 SHOULD find supplier - drone check is not the cache's job
        // The network determines if PULL/PUSH is feasible based on who has drones.
        let result =
            cache.find_supplier_any_dimension(42, 1, Coordinates::with_dimension(0.0, 0.0, 1));
        assert!(
            result.is_some(),
            "Should find cross-dimension supplier (demander might have warp drones for PULL)"
        );
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_prefers_same_dimension() {
        let mut cache = SupplierCache::new();

        // Supplier in dimension 0 (same as demander)
        // Supplier in dimension 1 (different from demander)
        let updates = vec![
            make_capacity_update_with_warp(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::with_dimension(100.0, 0.0, 0), // dimension 0, far
                0,
                2,
            ),
            make_capacity_update_with_warp(
                make_station(1, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::with_dimension(10.0, 0.0, 1), // dimension 1, close but different dim
                0,
                2,
            ),
        ];

        cache.apply_updates(&updates, 0);

        // Demander in dimension 0 should prefer same-dimension supplier even if farther
        let result =
            cache.find_supplier_any_dimension(42, 1, Coordinates::with_dimension(0.0, 0.0, 0));
        assert!(result.is_some());
        let (station_id, _, _) = result.unwrap();
        assert_eq!(
            station_id,
            make_station(0, 0),
            "Should prefer same-dimension supplier"
        );
    }

    // =========================================================================
    // Tests for find_push_suppliers_any_dimension
    // =========================================================================

    #[allow(clippy::too_many_arguments)]
    fn make_push_capacity_update_with_warp(
        station: GlobalStationId,
        slot: StationSlotId,
        item_type: ItemType,
        available: u32,
        coords: Coordinates,
        available_drones: u16,
        available_warp_drones: u16,
        available_energy: Energy,
        warp_energy_cost: Energy,
    ) -> CapacityUpdate {
        CapacityUpdate {
            supplier: station,
            slot_id: slot,
            item_type,
            available,
            coordinates: coords,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: true, // Push-enabled
            available_drones,
            available_warp_drones,
            available_energy,
            drone_speed: 10.0,
            warp_drone_speed: 5.0,
            energy_per_distance: 1,
            warp_energy_cost,
            warp_travel_ticks: 10,
        }
    }

    #[test]
    fn find_push_suppliers_any_dimension_same_dimension() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier in same dimension with regular drones
        let updates = vec![make_push_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            2,                                         // regular drones
            0,                                         // no warp drones
            1000,                                      // enough energy
            100,                                       // warp cost (not used for same-dim)
        )];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Demander in same dimension should find the supplier
        let results = cache.find_push_suppliers_any_dimension(
            42,
            1,
            Coordinates::with_dimension(0.0, 0.0, 0),
            round_trip_energy,
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_dimension_cross_dimension() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier in dimension 0 with WARP drones
        let updates = vec![make_push_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            0,                                         // no regular drones
            2,                                         // warp drones available
            500, // enough energy for warp round-trip (100 * 2 = 200)
            100, // warp cost
        )];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Demander in dimension 1 should find cross-dimension supplier via warp
        let results = cache.find_push_suppliers_any_dimension(
            42,
            1,
            Coordinates::with_dimension(0.0, 0.0, 1), // different dimension
            round_trip_energy,
        );
        assert_eq!(
            results.len(),
            1,
            "Should find cross-dimension push supplier"
        );
        assert_eq!(results[0].0, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_dimension_requires_warp_drones_for_cross_dim() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier in dimension 0 with NO warp drones
        let updates = vec![make_push_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            2,                                         // regular drones only
            0,                                         // NO warp drones
            500,                                       // energy
            100,                                       // warp cost
        )];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Demander in dimension 1 should NOT find supplier (no warp drones)
        let results = cache.find_push_suppliers_any_dimension(
            42,
            1,
            Coordinates::with_dimension(0.0, 0.0, 1), // different dimension
            round_trip_energy,
        );
        assert!(
            results.is_empty(),
            "Should not find cross-dimension push supplier without warp drones"
        );
    }

    #[test]
    fn find_push_suppliers_any_dimension_requires_energy_for_warp() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier with warp drones but insufficient energy
        let updates = vec![make_push_capacity_update_with_warp(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            Coordinates::with_dimension(10.0, 0.0, 0), // dimension 0
            0,                                         // no regular drones
            2,                                         // warp drones
            150, // NOT enough for warp round-trip (100 * 2 = 200)
            100, // warp cost
        )];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Demander in dimension 1 should NOT find supplier (insufficient energy)
        let results = cache.find_push_suppliers_any_dimension(
            42,
            1,
            Coordinates::with_dimension(0.0, 0.0, 1), // different dimension
            round_trip_energy,
        );
        assert!(
            results.is_empty(),
            "Should not find cross-dimension push supplier with insufficient energy"
        );
    }

    #[test]
    fn find_push_suppliers_any_dimension_prefers_same_dimension() {
        let mut cache = SupplierCache::new();

        // Same-dimension supplier (should be preferred/first)
        // Cross-dimension supplier with warp (should be included but after same-dim)
        let updates = vec![
            make_push_capacity_update_with_warp(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::with_dimension(50.0, 0.0, 0), // dimension 0, far
                2,                                         // regular drones
                0,                                         // no warp
                1000,                                      // energy
                100,                                       // warp cost
            ),
            make_push_capacity_update_with_warp(
                make_station(1, 0),
                StationSlotId(0),
                42,
                100,
                Coordinates::with_dimension(10.0, 0.0, 1), // dimension 1
                0,                                         // no regular drones
                2,                                         // warp drones
                1000,                                      // energy
                100,                                       // warp cost
            ),
        ];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Demander in dimension 0 should get both suppliers, with same-dimension first
        let results = cache.find_push_suppliers_any_dimension(
            42,
            1,
            Coordinates::with_dimension(0.0, 0.0, 0),
            round_trip_energy,
        );
        assert_eq!(
            results.len(),
            2,
            "Should find both same-dimension and cross-dimension suppliers"
        );
        assert_eq!(
            results[0].0,
            make_station(0, 0),
            "Same-dimension supplier should be first"
        );
        assert_eq!(
            results[1].0,
            make_station(1, 0),
            "Cross-dimension supplier should be second"
        );
        // Cross-dimension should have f32::MAX distance to sort last
        assert_eq!(results[1].3, f32::MAX);
    }
}
