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
use factory_types::{Coordinates, GlobalStationId, ItemType, StationSlotId, Ticks};

/// Cached capacity information for a supplier slot.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CachedCapacity {
    /// Quantity available at this supplier slot.
    pub available: u32,
    /// Supplier station's coordinates (for distance calculation).
    pub coordinates: Coordinates,
    /// Tick when this capacity was cached.
    pub cached_at: Ticks,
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

            let distance = demander_coords.distance_to(&capacity.coordinates);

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

    /// Find all suppliers for item type, sorted by distance to demander.
    ///
    /// Returns all suppliers that have at least `min_qty` items available,
    /// sorted by distance (closest first).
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
            .map(|((_, station_id, slot_id), capacity)| {
                let distance = demander_coords.distance_to(&capacity.coordinates);
                (*station_id, *slot_id, *capacity, distance)
            })
            .collect();

        results.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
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
            segment_id: SegmentId(segment),
            local_id: SegmentLocalStationId(local),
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

        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 100,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];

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
            CapacityUpdate {
                supplier: make_station(0, 0),
                slot_id: StationSlotId(0),
                item_type: 42,
                available: 100,
                coordinates: Coordinates::new(100.0, 0.0), // Far
                network_id: DroneNetworkId(0),
                tick: 0,
            },
            CapacityUpdate {
                supplier: make_station(1, 0),
                slot_id: StationSlotId(0),
                item_type: 42,
                available: 50,
                coordinates: Coordinates::new(10.0, 0.0), // Close
                network_id: DroneNetworkId(0),
                tick: 0,
            },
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

        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 10,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];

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
        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 100,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];
        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 1);

        // Update with zero capacity
        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 0,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 1,
        }];
        cache.apply_updates(&updates, 1);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn invalidate_stale_entries() {
        let mut cache = SupplierCache::new();

        let updates = [
            CapacityUpdate {
                supplier: make_station(0, 0),
                slot_id: StationSlotId(0),
                item_type: 42,
                available: 100,
                coordinates: Coordinates::new(10.0, 0.0),
                network_id: DroneNetworkId(0),
                tick: 0,
            },
            CapacityUpdate {
                supplier: make_station(1, 0),
                slot_id: StationSlotId(0),
                item_type: 42,
                available: 50,
                coordinates: Coordinates::new(20.0, 0.0),
                network_id: DroneNetworkId(0),
                tick: 5,
            },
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
            CapacityUpdate {
                supplier: make_station(0, 0),
                slot_id: StationSlotId(0),
                item_type: 42,
                available: 100,
                coordinates: Coordinates::new(10.0, 0.0),
                network_id: DroneNetworkId(0),
                tick: 0,
            },
            CapacityUpdate {
                supplier: make_station(0, 0),
                slot_id: StationSlotId(1),
                item_type: 42,
                available: 200,
                coordinates: Coordinates::new(10.0, 0.0),
                network_id: DroneNetworkId(0),
                tick: 0,
            },
        ];

        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn decrement_capacity_reduces_available() {
        let mut cache = SupplierCache::new();

        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 100,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];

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

        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 50,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];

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

        let updates = vec![CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 30,
            coordinates: Coordinates::new(10.0, 0.0),
            network_id: DroneNetworkId(0),
            tick: 0,
        }];

        cache.apply_updates(&updates, 0);

        // Decrement by more than available
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 100);

        // Entry should be removed (saturated to 0)
        assert_eq!(cache.len(), 0);
    }
}
