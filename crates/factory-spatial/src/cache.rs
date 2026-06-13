//! Supplier capacity cache for network-level demand matching.
//!
//! Each drone network maintains an authoritative cache of supplier capacities,
//! updated from segment capacity broadcasts at the sync barrier. The network
//! uses this cache to match demand requests to the closest suitable suppliers.
//!
//! This enables parallel execution: segments can run independently while the
//! network processes requests using its (slightly stale) cached view of capacities.

use std::collections::BTreeMap;

use crate::transport::TransportDistance;
use factory_spatial_types::CapacityUpdate;
use factory_spatial_types::GlobalPosition;
use factory_types::{CompactEnergy, ItemType, StationRef, StationSlotId, Ticks, TransportMode};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Cached capacity information for a supplier slot.
///
/// Cost parameters (energy per distance, global costs) are per-network via
/// `TransportCostConfig`, not stored here.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CachedCapacity {
    /// Quantity available at this supplier slot.
    pub available: u16,
    /// Supplier station's coordinates (for distance calculation).
    pub coordinates: GlobalPosition,
    /// Tick when this capacity was cached.
    pub cached_at: Ticks,
    /// Whether this slot has push mode enabled.
    pub push_enabled: bool,
    /// Number of local drones available at this station.
    pub available_local_drones: u16,
    /// Number of global drones available at this station.
    pub available_global_drones: u16,
    /// Energy available at this station (shared between modes).
    pub available_energy: CompactEnergy,
}

/// Per-network cache of supplier capacities.
///
/// Owned by DroneNetwork, not segments. Updated at sync barrier from segment
/// capacity broadcasts. The network uses this cache to match demand requests
/// to the closest suppliers with sufficient capacity.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SupplierCache {
    /// Map: (ItemType, StationRef, SlotId) → CachedCapacity
    /// Key includes slot_id to distinguish multiple supply slots for same item type.
    ///
    /// **BTreeMap** (not HashMap) for deterministic iteration order. The
    /// `find_supplier*` methods break distance ties by iteration order; with
    /// HashMap that order is seeded per-process and would desync lockstep
    /// peers.
    ///
    /// Serialized: this cache is consulted by the drone network's scheduling
    /// loop (`fulfill_demand` in `network.rs`), so any save/load that zeroed
    /// it would produce divergent dispatch decisions during the window before
    /// the next `CAPACITY_BROADCAST_INTERVAL`.
    entries: BTreeMap<(ItemType, StationRef, StationSlotId), CachedCapacity>,
}

impl SupplierCache {
    /// Creates a new empty supplier cache.
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Find best supplier for item type (closest to demander with sufficient capacity).
    ///
    /// Returns the closest supplier that has at least `min_qty` items available.
    /// The demander's coordinates are used to calculate distances.
    ///
    /// Only finds suppliers at the same global position as the demander (for Local transport).
    /// For cross-global-position transport, use `find_supplier_any_global_position`.
    ///
    /// Returns `None` if no suitable supplier is found.
    pub fn find_supplier(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
    ) -> Option<(StationRef, StationSlotId, &CachedCapacity)> {
        let mut best: Option<(StationRef, StationSlotId, &CachedCapacity, f32)> = None;

        for ((cached_item_type, station_id, slot_id), capacity) in &self.entries {
            // Filter by item type and minimum quantity
            if *cached_item_type != item_type {
                continue;
            }
            if capacity.available < min_qty {
                continue;
            }

            // distance_to returns None for different global positions (Local transport)
            let Some(distance) = demander_coords.local_distance_to(&capacity.coordinates) else {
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

    /// Find best supplier for item type, including cross-global-position suppliers for global transport.
    ///
    /// Unlike `find_supplier`, this considers suppliers at ANY global position.
    /// - Same-global-position suppliers are preferred and sorted by local distance.
    /// - Cross-global-position suppliers are returned if no same-global-position supplier is found,
    ///   sorted by global distance (closest first).
    ///
    /// Note: This function does NOT check drone availability. The network's scheduling
    /// logic determines whether PULL (demander dispatches) or PUSH (supplier dispatches)
    /// is feasible based on who has drones available.
    pub fn find_supplier_any_global_position(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
    ) -> Option<(StationRef, StationSlotId, &CachedCapacity)> {
        // First, try same-global-position suppliers (prefer local transport)
        if let Some(result) = self.find_supplier(item_type, min_qty, demander_coords) {
            return Some(result);
        }

        // No same-global-position supplier found, look for cross-global-position suppliers (closest first)
        let mut best: Option<(StationRef, StationSlotId, &CachedCapacity, f32)> = None;

        for ((cached_item_type, station_id, slot_id), capacity) in &self.entries {
            if *cached_item_type != item_type {
                continue;
            }
            if capacity.available < min_qty {
                continue;
            }
            // Must be cross-global-position (same-global-position already handled above)
            if demander_coords.same_world(&capacity.coordinates) {
                continue;
            }
            let global_dist = demander_coords.world_distance_to(&capacity.coordinates);
            let is_closer = match &best {
                None => true,
                Some((_, _, _, best_dist)) => global_dist < *best_dist,
            };
            if is_closer {
                best = Some((*station_id, *slot_id, capacity, global_dist));
            }
        }

        best.map(|(station_id, slot_id, capacity, _)| (station_id, slot_id, capacity))
    }

    /// Find all suppliers for item type, sorted by distance to demander.
    ///
    /// Returns all suppliers that have at least `min_qty` items available,
    /// sorted by distance (closest first).
    ///
    /// Only returns suppliers at the same global position as the demander.
    pub fn find_suppliers_sorted(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
    ) -> Vec<(StationRef, StationSlotId, CachedCapacity, f32)> {
        let mut results: Vec<_> = self
            .entries
            .iter()
            .filter(|((cached_item_type, _, _), capacity)| {
                *cached_item_type == item_type && capacity.available >= min_qty
            })
            .filter_map(|((_, station_id, slot_id), capacity)| {
                // Only include suppliers at the same global position
                let distance = demander_coords.local_distance_to(&capacity.coordinates)?;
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
    /// - Have at least one drone available (local or global)
    /// - Have sufficient energy for the trip (checked via `min_energy_needed` closure)
    /// - Are at the same global position as the demander
    ///
    /// The `min_energy_needed` closure takes a `TransportDistance` and returns
    /// the minimum energy needed for a round-trip.
    ///
    /// Results are sorted by distance (closest first).
    pub fn find_push_suppliers(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        min_energy_needed: impl Fn(TransportDistance) -> CompactEnergy,
    ) -> Vec<(StationRef, StationSlotId, CachedCapacity, f32)> {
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
                if capacity.available_local_drones == 0 && capacity.available_global_drones == 0 {
                    return None;
                }
                // distance_to returns None for different global positions
                let local_distance = demander_coords.local_distance_to(&capacity.coordinates)?;
                // Check energy - supplier needs enough for round-trip
                let energy_needed = min_energy_needed(TransportDistance::Local(local_distance));
                if capacity.available_energy < energy_needed {
                    return None;
                }
                Some((*station_id, *slot_id, *capacity, local_distance))
            })
            .collect();

        results.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
        results
    }

    /// Find push-capable suppliers including cross-global-position for global transport.
    ///
    /// Like `find_push_suppliers`, but also considers cross-global-position suppliers
    /// that have global drones available. Same-global-position suppliers are preferred
    /// and returned first (sorted by local distance), followed by cross-global-position suppliers
    /// (sorted by global distance).
    ///
    /// The `min_energy_needed` closure takes a `TransportDistance` and returns the
    /// minimum energy needed for a round-trip.
    pub fn find_push_suppliers_any_global_position(
        &self,
        item_type: ItemType,
        min_qty: u16,
        demander_coords: GlobalPosition,
        min_energy_needed: impl Fn(TransportDistance) -> CompactEnergy,
    ) -> Vec<(StationRef, StationSlotId, CachedCapacity, f32)> {
        // First, get same-global-position suppliers (existing behavior)
        let mut results =
            self.find_push_suppliers(item_type, min_qty, demander_coords, &min_energy_needed);

        // Then add cross-global-position suppliers with global capability
        let mut cross_global: Vec<_> = self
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
                // Must be cross-global-position (same-global-position handled above)
                if demander_coords.same_world(&capacity.coordinates) {
                    return None;
                }
                // Cross-global-position requires global drones
                if capacity.available_global_drones == 0 {
                    return None;
                }
                let global_distance = demander_coords.world_distance_to(&capacity.coordinates);
                // Check energy for global round-trip
                let energy_needed = min_energy_needed(TransportDistance::Global(global_distance));
                if capacity.available_energy < energy_needed {
                    return None;
                }
                Some((*station_id, *slot_id, *capacity, global_distance))
            })
            .collect();

        // Sort cross-global-position suppliers by global distance (closest first)
        cross_global.sort_by(|a, b| a.3.partial_cmp(&b.3).unwrap_or(std::cmp::Ordering::Equal));
        results.extend(cross_global);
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
                available_local_drones: update.available_local_drones,
                available_global_drones: update.available_global_drones,
                available_energy: update.available_energy,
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
        supplier: StationRef,
        slot_id: StationSlotId,
        quantity: u16,
    ) {
        let key = (item_type, supplier, slot_id);
        if let Some(capacity) = self.entries.get_mut(&key) {
            capacity.available = capacity.available.saturating_sub(quantity);
            if capacity.available == 0 {
                self.entries.remove(&key);
            }
        }
    }

    /// Decrements the cached drone availability for `supplier`'s
    /// `mode` channel across every cache entry that names this
    /// supplier. Walks all slots because every entry shares the
    /// supplier-level drone counters; saturating-sub guards against
    /// double-decrement if the cache is stale.
    ///
    /// Used by `fulfill_demand` (PUSH path) at schedule time so a
    /// supplier with one drone can match at most one demand per
    /// scheduling pass — over-scheduling is prevented up front rather
    /// than recovered from via `DispatchFailure` after the fact.
    pub fn decrement_drone_availability(&mut self, supplier: StationRef, mode: TransportMode) {
        for ((_, sup, _), capacity) in self.entries.iter_mut() {
            if *sup == supplier {
                match mode {
                    TransportMode::Local => {
                        capacity.available_local_drones =
                            capacity.available_local_drones.saturating_sub(1);
                    }
                    TransportMode::Global => {
                        capacity.available_global_drones =
                            capacity.available_global_drones.saturating_sub(1);
                    }
                }
            }
        }
    }

    /// Decrements the cached energy reserve for `supplier` across
    /// every cache entry that names this supplier. Same rationale as
    /// `decrement_drone_availability` — prevents the scheduler from
    /// matching against energy that's already been booked in the
    /// same pass.
    pub fn decrement_energy_reserve(&mut self, supplier: StationRef, amount: CompactEnergy) {
        for ((_, sup, _), capacity) in self.entries.iter_mut() {
            if *sup == supplier {
                capacity.available_energy = capacity.available_energy.saturating_sub(amount);
            }
        }
    }

    /// Drops every cache entry whose supplier matches `removed`.
    ///
    /// Called from station-removal cleanup: the supplier station is
    /// being tombstoned, so any cached capacity rows referencing it
    /// would otherwise let the scheduler match new demands to a
    /// non-existent supplier and emit dispatches against it. Cheap
    /// `BTreeMap::retain` walk; the cache is small per network.
    pub fn drop_supplier_entries(&mut self, removed: StationRef) {
        self.entries
            .retain(|(_, station, _), _| *station != removed);
    }

    /// Drops every entry for the `(station, slot)` pair regardless of
    /// item type, returning the dropped-entry count.
    ///
    /// The slot-keyed sibling of [`Self::drop_supplier_entries`], used
    /// by the config-change invalidation scrub (§2g): when a supply
    /// slot is re-typed (`SetItemType`) or its mode leaves Supply
    /// (`SetMode`), the old item-keyed row would otherwise strand
    /// forever — the periodic rebroadcast keys updates by the slot's
    /// *current* item type and never revisits the old key. Retaining on
    /// the `(station, slot)` key components drops the stale row whatever
    /// its (now-unknown) old item type was.
    pub fn drop_supplier_slot_entries(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
    ) -> usize {
        let before = self.entries.len();
        self.entries
            .retain(|(_, s, sl), _| !(*s == station && *sl == slot));
        before - self.entries.len()
    }

    /// Drops every entry whose supplier station lives on one of the
    /// `removed` segments, returning the dropped-entry count.
    ///
    /// The segment-keyed sibling of the per-station
    /// [`Self::drop_supplier_entries`], used by the wholesale-removal
    /// scrub ([`crate::network::DroneNetwork::scrub_for_removed_segments`]).
    pub fn scrub_for_removed_segments(
        &mut self,
        removed: &std::collections::BTreeSet<factory_types::SegmentId>,
    ) -> usize {
        let before = self.entries.len();
        self.entries
            .retain(|(_, station, _), _| !removed.contains(&station.segment));
        before - self.entries.len()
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
    use factory_spatial_types::{LocalCoords, WorldCoords};
    use factory_types::{DroneNetworkId, SegmentId, StationId};

    fn make_station(segment: usize, local: u16) -> StationRef {
        StationRef {
            segment: SegmentId::new(segment as u16, 0),
            local: StationId::new(local),
        }
    }

    /// Creates a CapacityUpdate for testing with default push-related fields.
    fn make_capacity_update(
        supplier: StationRef,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u16,
        coordinates: GlobalPosition,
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
            available_local_drones: 2,
            available_global_drones: 0,
            available_energy: 1000,
        }
    }

    #[test]
    fn empty_cache_returns_none() {
        let cache = SupplierCache::new();
        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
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
            GlobalPosition::at_origin(10, 0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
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
                GlobalPosition::at_origin(100, 0), // Far
                0,
            ),
            make_capacity_update(
                make_station(1, 0),
                StationSlotId(0),
                42,
                50,
                GlobalPosition::at_origin(10, 0), // Close
                0,
            ),
        ];

        cache.apply_updates(&updates, 0);

        // Demander at origin should find closer supplier
        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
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
            GlobalPosition::at_origin(10, 0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Should find with min_qty = 10
        let result = cache.find_supplier(42, 10, GlobalPosition::at_origin(0, 0));
        assert!(result.is_some());

        // Should not find with min_qty = 11
        let result = cache.find_supplier(42, 11, GlobalPosition::at_origin(0, 0));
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
            GlobalPosition::at_origin(10, 0),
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
            GlobalPosition::at_origin(10, 0),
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
                GlobalPosition::at_origin(10, 0),
                0,
            ),
            make_capacity_update(
                make_station(1, 0),
                StationSlotId(0),
                42,
                50,
                GlobalPosition::at_origin(20, 0),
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

        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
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
                GlobalPosition::at_origin(10, 0),
                0,
            ),
            make_capacity_update(
                make_station(0, 0),
                StationSlotId(1),
                42,
                200,
                GlobalPosition::at_origin(10, 0),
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
            GlobalPosition::at_origin(10, 0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Decrement by 30
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 30);

        // Should now have 70 available
        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
        assert!(result.is_some());
        let (_, _, capacity) = result.unwrap();
        assert_eq!(capacity.available, 70);

        // Should not find if we need more than 70
        let result = cache.find_supplier(42, 71, GlobalPosition::at_origin(0, 0));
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
            GlobalPosition::at_origin(10, 0),
            0,
        )];

        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 1);

        // Decrement by exactly 50
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 50);

        // Entry should be removed
        assert_eq!(cache.len(), 0);
        let result = cache.find_supplier(42, 1, GlobalPosition::at_origin(0, 0));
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
            GlobalPosition::at_origin(10, 0),
            0,
        )];

        cache.apply_updates(&updates, 0);

        // Decrement by more than available
        cache.decrement_capacity(42, make_station(0, 0), StationSlotId(0), 100);

        // Entry should be removed (saturated to 0)
        assert_eq!(cache.len(), 0);
    }

    /// Creates a CapacityUpdate with custom global drone settings.
    fn make_capacity_update_with_global(
        supplier: StationRef,
        slot_id: StationSlotId,
        item_type: ItemType,
        available: u16,
        coordinates: GlobalPosition,
        tick: Ticks,
        available_global_drones: u16,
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
            available_local_drones: 0,
            available_global_drones,
            available_energy: 1000,
        }
    }

    #[test]
    fn find_supplier_any_global_position_same_global_position_first() {
        let mut cache = SupplierCache::new();

        // Same global position supplier (preferred)
        let updates = vec![make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            0,
            2, // global drones
        )];

        cache.apply_updates(&updates, 0);

        // Demander in same global position should find it
        let result = cache.find_supplier_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
        );
        assert!(result.is_some());
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_any_global_position_cross_global() {
        let mut cache = SupplierCache::new();

        // Supplier at global position 0
        let updates = vec![make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            0,
            2, // global drones
        )];

        cache.apply_updates(&updates, 0);

        // Demander at global position 1 should find cross-global-position supplier
        let result = cache.find_supplier_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
        );
        assert!(
            result.is_some(),
            "Should find cross-global-position supplier for global transport"
        );
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_any_global_position_cross_dim_no_supplier_drones() {
        let mut cache = SupplierCache::new();

        // Supplier at global position 0 with NO drones at all
        // The cache should still return this - it's the network's job to decide
        // whether PULL (demander dispatches) or PUSH (supplier dispatches) is viable.
        let updates = vec![make_capacity_update_with_global(
            make_station(0, 0),
            StationSlotId(0),
            42,
            100,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            0,
            0, // NO global drones (but demander might have global drones for PULL)
        )];

        cache.apply_updates(&updates, 0);

        // Demander at global position 1 SHOULD find supplier - drone check is not the cache's job
        // The network determines if PULL/PUSH is feasible based on who has drones.
        let result = cache.find_supplier_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)),
        );
        assert!(
            result.is_some(),
            "Should find cross-global-position supplier (demander might have global drones for PULL)"
        );
        let (station_id, _, _) = result.unwrap();
        assert_eq!(station_id, make_station(0, 0));
    }

    #[test]
    fn find_supplier_prefers_same_global_position() {
        let mut cache = SupplierCache::new();

        // Supplier at global position 0 (same as demander)
        // Supplier at global position 1 (different from demander)
        let updates = vec![
            make_capacity_update_with_global(
                make_station(0, 0),
                StationSlotId(0),
                42,
                100,
                GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(100, 0)), // global position 0, far
                0,
                2,
            ),
            make_capacity_update_with_global(
                make_station(1, 0),
                StationSlotId(0),
                42,
                100,
                GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(10, 0)), // global position 1, close but different global pos
                0,
                2,
            ),
        ];

        cache.apply_updates(&updates, 0);

        // Demander at global position 0 should prefer same-global-position supplier even if farther
        let result = cache.find_supplier_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
        );
        assert!(result.is_some());
        let (station_id, _, _) = result.unwrap();
        assert_eq!(
            station_id,
            make_station(0, 0),
            "Should prefer same-global-position supplier"
        );
    }

    // =========================================================================
    // Tests for find_push_suppliers_any_global_position
    // =========================================================================

    fn base_push_capacity_update() -> CapacityUpdate {
        CapacityUpdate {
            supplier: make_station(0, 0),
            slot_id: StationSlotId(0),
            item_type: 0,
            available: 0,
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: true,
            available_local_drones: 0,
            available_global_drones: 0,
            available_energy: 0,
        }
    }

    #[test]
    fn find_push_suppliers_any_global_position_same_global_position() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier at same global position with local drones
        let updates = vec![CapacityUpdate {
            item_type: 42,
            available: 100,
            coordinates: GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            available_local_drones: 2, // local drones
            available_energy: 1000,    // enough energy
            ..base_push_capacity_update()
        }];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: TransportDistance| -> CompactEnergy {
            match distance {
                TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
                TransportDistance::Global(_) => 200,
            }
        };

        // Demander in same global position should find the supplier
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_global_position_cross_global() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier at global position 0 with global drones
        let updates = vec![CapacityUpdate {
            item_type: 42,
            available: 100,
            coordinates: GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            available_global_drones: 2, // global drones available
            available_energy: 500,      // enough energy for global round-trip (100 * 2 = 200)
            ..base_push_capacity_update()
        }];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: TransportDistance| -> CompactEnergy {
            match distance {
                TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
                TransportDistance::Global(_) => 200,
            }
        };

        // Demander at global position 1 should find cross-global-position supplier via global transport
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)), // different global posension
            round_trip_energy,
        );
        assert_eq!(
            results.len(),
            1,
            "Should find cross-global-position push supplier"
        );
        assert_eq!(results[0].0, make_station(0, 0));
    }

    #[test]
    fn find_push_suppliers_any_global_position_requires_global_drones_for_cross_global() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier at global position 0 with NO global drones
        let updates = vec![CapacityUpdate {
            item_type: 42,
            available: 100,
            coordinates: GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            available_local_drones: 2, // local drones only
            available_energy: 500,     // energy
            ..base_push_capacity_update()
        }];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: TransportDistance| -> CompactEnergy {
            match distance {
                TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
                TransportDistance::Global(_) => 200,
            }
        };

        // Demander at global position 1 should NOT find supplier (no global drones)
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)), // different global posension
            round_trip_energy,
        );
        assert!(
            results.is_empty(),
            "Should not find cross-global-position push supplier without global drones"
        );
    }

    #[test]
    fn find_push_suppliers_any_global_position_requires_energy_for_global() {
        let mut cache = SupplierCache::new();

        // Push-enabled supplier with global drones but insufficient energy
        let updates = vec![CapacityUpdate {
            item_type: 42,
            available: 100,
            coordinates: GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(10, 0)), // global position 0
            available_global_drones: 2, // global drones
            available_energy: 150,      // NOT enough for global round-trip (100 * 2 = 200)
            ..base_push_capacity_update()
        }];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: TransportDistance| -> CompactEnergy {
            match distance {
                TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
                TransportDistance::Global(_) => 200,
            }
        };

        // Demander at global position 1 should NOT find supplier (insufficient energy)
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(1, 0, 0), LocalCoords::new(0, 0)), // different global posension
            round_trip_energy,
        );
        assert!(
            results.is_empty(),
            "Should not find cross-global-position push supplier with insufficient energy"
        );
    }

    #[test]
    fn find_push_suppliers_any_global_position_prefers_same_global_position() {
        let mut cache = SupplierCache::new();

        // Same-global-position supplier (should be preferred/first)
        // Cross-global-position supplier with global (should be included but after same-global-pos)
        let updates = vec![
            CapacityUpdate {
                item_type: 42,
                available: 100,
                coordinates: GlobalPosition::new(
                    WorldCoords::new(0, 0, 0),
                    LocalCoords::new(50, 0),
                ), // global position 0, far
                available_local_drones: 2, // local drones
                available_energy: 1000,    // energy
                ..base_push_capacity_update()
            },
            CapacityUpdate {
                supplier: make_station(1, 0),
                item_type: 42,
                available: 100,
                coordinates: GlobalPosition::new(
                    WorldCoords::new(1, 0, 0),
                    LocalCoords::new(10, 0),
                ), // global position 1
                available_global_drones: 2, // global drones
                available_energy: 1000,     // energy
                ..base_push_capacity_update()
            },
        ];

        cache.apply_updates(&updates, 0);

        let round_trip_energy = |distance: TransportDistance| -> CompactEnergy {
            match distance {
                TransportDistance::Local(d) => (d * 2.0).ceil() as CompactEnergy,
                TransportDistance::Global(_) => 200,
            }
        };

        // Demander at global position 0 should get both suppliers, with same-global-position first
        let results = cache.find_push_suppliers_any_global_position(
            42,
            1,
            GlobalPosition::new(WorldCoords::new(0, 0, 0), LocalCoords::new(0, 0)),
            round_trip_energy,
        );
        assert_eq!(
            results.len(),
            2,
            "Should find both same-global-position and cross-global-position suppliers"
        );
        assert_eq!(
            results[0].0,
            make_station(0, 0),
            "Same-global-position supplier should be first"
        );
        assert_eq!(
            results[1].0,
            make_station(1, 0),
            "Cross-global-position supplier should be second"
        );
        // Cross-global-position should have actual global distance (global coords (0,0,0) vs (1,0,0) = 1.0)
        assert!((results[1].3 - 1.0).abs() < 0.01);
    }

    #[test]
    fn scrub_for_removed_segments_drops_only_matching_suppliers() {
        let mut cache = SupplierCache::new();
        let removed_supplier = make_station(0, 0);
        let surviving_supplier = make_station(1, 0);
        let updates = vec![
            make_capacity_update(
                removed_supplier,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                removed_supplier,
                StationSlotId(1),
                7,
                50,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                surviving_supplier,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ];
        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 3);

        let removed: std::collections::BTreeSet<SegmentId> =
            std::iter::once(removed_supplier.segment).collect();
        let dropped = cache.scrub_for_removed_segments(&removed);

        assert_eq!(dropped, 2, "both slots on the removed segment drop");
        assert_eq!(cache.len(), 1);
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(10, 0))
                .is_some_and(|(station, _, _)| station == surviving_supplier),
            "the surviving segment's supplier remains findable"
        );
    }

    /// `drop_supplier_slot_entries` (§2g config-change scrub) drops
    /// exactly the named `(station, slot)` row regardless of item type,
    /// leaving sibling slots on the same station and the same slot id on
    /// other stations untouched; a re-drop reports zero (idempotent).
    #[test]
    fn drop_supplier_slot_entries_drops_only_the_named_slot() {
        let mut cache = SupplierCache::new();
        let station = make_station(0, 0);
        let other_station = make_station(1, 0);
        let updates = vec![
            make_capacity_update(
                station,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                station,
                StationSlotId(1),
                7,
                50,
                GlobalPosition::at_origin(0, 0),
                0,
            ),
            make_capacity_update(
                other_station,
                StationSlotId(0),
                42,
                100,
                GlobalPosition::at_origin(10, 0),
                0,
            ),
        ];
        cache.apply_updates(&updates, 0);
        assert_eq!(cache.len(), 3);

        let dropped = cache.drop_supplier_slot_entries(station, StationSlotId(0));
        assert_eq!(dropped, 1, "exactly the (station, slot 0) row drops");
        assert_eq!(cache.len(), 2);

        assert!(
            cache
                .find_supplier(7, 1, GlobalPosition::at_origin(0, 0))
                .is_some_and(|(s, slot, _)| s == station && slot == StationSlotId(1)),
            "the station's sibling slot is untouched"
        );
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(10, 0))
                .is_some_and(|(s, _, _)| s == other_station),
            "the same slot id on a different station is untouched"
        );
        assert!(
            cache
                .find_supplier(42, 1, GlobalPosition::at_origin(0, 0))
                .is_some_and(|(s, _, _)| s == other_station),
            "with the closer item-42 slot dropped, the match falls through \
             to the farther station — proving the dropped row is gone"
        );

        assert_eq!(
            cache.drop_supplier_slot_entries(station, StationSlotId(0)),
            0,
            "re-dropping an already-scrubbed slot reports zero"
        );
    }
}
