//! Drone network for coordinating logistics between stations.
//!
//! A drone network groups stations that can exchange items via drones.
//! Matching is distance-based: closest supplier/demander is preferred.
//!
//! The network owns an authoritative SupplierCache that is updated from segment
//! capacity broadcasts at the sync barrier. This enables parallel execution:
//! segments can run independently while the network processes requests using
//! its (slightly stale) cached view of capacities.

use std::collections::HashMap;

use crate::drone::cache::SupplierCache;
use crate::drone::flight::FlightArrays;
use crate::drone::messages::{
    CapacityUpdate, CargoDelivery, CargoPickup, DemandRequest, DispatchFailure,
    DispatchNotification, DroneReturn,
};
use crate::drone::station::StationArrays;
use crate::drone::transport::{TripParams, determine_transport_mode, trip_cost_for_mode};
use factory_types::{
    DroneNetworkId, Energy, GlobalStationId, ItemType, RequestId, SegmentId, StationId,
    StationSlotId, Ticks, TransportMode,
};

/// Batch of cargo pickups to route to supplier segments.
pub type CargoPickupBatch = Vec<(SegmentId, CargoPickup)>;

/// Batch of cargo deliveries to route to destination segments.
pub type CargoDeliveryBatch = Vec<(SegmentId, CargoDelivery)>;

/// Batch of drone returns to route to owner segments.
pub type DroneReturnBatch = Vec<(SegmentId, DroneReturn)>;

/// Batch of dispatch notifications to route to dispatcher segments.
pub type DispatchNotificationBatch = Vec<(SegmentId, DispatchNotification)>;

/// A network of logistics stations that can exchange items via drones.
///
/// Networks are independent - stations can only send drones to other stations
/// in the same network. Each network tracks its own current tick for scheduling.
///
/// The network maintains an authoritative supplier cache for matching demand
/// requests to the closest suitable suppliers, and owns its own FlightArrays
/// for tracking in-flight drones (enabling parallel network processing).
#[derive(Debug)]
pub struct DroneNetwork {
    /// Network identifier.
    id: DroneNetworkId,
    /// Current simulation tick.
    current_tick: Ticks,
    /// Authoritative supplier cache for this network.
    /// Updated at sync barrier from segment capacity broadcasts.
    supplier_cache: SupplierCache,
    /// Network-local flight tracking (SoA storage for in-flight drones).
    flight_arrays: FlightArrays,
    /// Pending demand requests awaiting scheduling.
    /// Key: (demander, slot_id) prevents duplicates for same demander/slot.
    pending_demands: HashMap<(GlobalStationId, StationSlotId), DemandRequest>,
    /// Dispatched demands awaiting confirmation or failure.
    /// Tracks demands that were dispatched but not yet confirmed delivered.
    /// On dispatch failure, moved back to pending_demands for re-scheduling.
    pending_dispatches: HashMap<RequestId, DemandRequest>,
}

impl DroneNetwork {
    /// Creates a new drone network with the given ID.
    pub fn new(id: DroneNetworkId) -> Self {
        Self {
            id,
            current_tick: 0,
            supplier_cache: SupplierCache::new(),
            flight_arrays: FlightArrays::new(),
            pending_demands: HashMap::new(),
            pending_dispatches: HashMap::new(),
        }
    }

    /// Returns a reference to the flight arrays.
    pub fn flight_arrays(&self) -> &FlightArrays {
        &self.flight_arrays
    }

    /// Returns a mutable reference to the flight arrays.
    pub fn flight_arrays_mut(&mut self) -> &mut FlightArrays {
        &mut self.flight_arrays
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

    /// Returns a reference to the supplier cache.
    pub fn supplier_cache(&self) -> &SupplierCache {
        &self.supplier_cache
    }

    /// Ingests capacity updates from segment broadcasts.
    ///
    /// Called at the sync barrier to update the network's authoritative cache
    /// with the latest supplier capacities from all segments.
    pub fn ingest_capacity_updates(&mut self, updates: &[CapacityUpdate]) {
        self.supplier_cache
            .apply_updates(updates, self.current_tick);
    }

    /// Invalidates stale cache entries older than the specified TTL.
    pub fn invalidate_stale_cache(&mut self, ttl: Ticks) {
        self.supplier_cache.invalidate_stale(self.current_tick, ttl);
    }

    // =========================================================================
    // NEW: Demand-based scheduling (replaces LogisticsRequest processing)
    // =========================================================================

    /// Ingests demand requests from segments.
    ///
    /// Adds new demands to pending_demands. Duplicate requests for the same
    /// (demander, slot) are replaced with the newer request.
    pub fn ingest_demand_requests(&mut self, requests: &[DemandRequest]) {
        for request in requests {
            if request.network_id != self.id {
                continue; // Ignore requests for other networks
            }
            let key = (request.demander, request.demander_slot);
            self.pending_demands.insert(key, *request);
        }
    }

    /// Returns the number of pending demand requests.
    pub fn pending_demand_count(&self) -> usize {
        self.pending_demands.len()
    }

    /// Schedules trips for pending demands using PULL-first, PUSH-fallback strategy.
    ///
    /// Returns dispatch notifications and pickups:
    /// - dispatches: routed to the dispatcher's segment (demander for PULL, supplier for PUSH)
    /// - pickups: routed to the supplier's segment to decrement inventory
    ///
    /// Two-phase scheduling:
    /// 1. PULL phase: Demands where demander has available drones dispatch from demander
    /// 2. PUSH phase: Remaining demands try to find push-enabled suppliers with drones
    pub fn schedule_trips(&mut self) -> (DispatchNotificationBatch, CargoPickupBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();

        // Phase 1: PULL - demanders with available drones
        let (pull_dispatches, pull_pickups) = self.schedule_pull_trips();
        dispatches.extend(pull_dispatches);
        pickups.extend(pull_pickups);

        // Phase 2: PUSH - suppliers with drones for remaining demands
        let (push_dispatches, push_pickups) = self.schedule_push_trips();
        dispatches.extend(push_dispatches);
        pickups.extend(push_pickups);

        (dispatches, pickups)
    }

    /// Phase 1: Schedule PULL trips for demanders that have available drones.
    ///
    /// Considers both Regular and Warp transport modes. Regular is preferred for
    /// same-dimension trips (lower energy cost). Warp is required for cross-dimension
    /// trips or when no regular drone is available.
    fn schedule_pull_trips(&mut self) -> (DispatchNotificationBatch, CargoPickupBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut fulfilled_keys = Vec::new();

        // Collect demands where demander has available drones (regular or warp)
        for (key, request) in &self.pending_demands {
            // Skip if demander has no drones at all
            if !request.has_available_drone && !request.has_available_warp_drone {
                continue;
            }

            // Find closest supplier with sufficient capacity.
            // Uses find_supplier_any_dimension to include cross-dimension suppliers
            // for warp transport when no same-dimension supplier is available.
            let supplier_match = self.supplier_cache.find_supplier_any_dimension(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
            );

            let Some((supplier_id, supplier_slot, capacity)) = supplier_match else {
                continue; // No supplier found, try again next tick
            };

            // Build trip parameters for mode selection
            let trip_params = TripParams::new(
                request.demander_coords,
                capacity.coordinates,
                request.drone_speed,
                request.energy_per_distance,
                request.warp_drone_speed,
                request.warp_energy_cost,
                request.warp_travel_ticks,
            );

            // Determine transport mode using the transport module
            let Some(transport_mode) = determine_transport_mode(
                &trip_params,
                request.has_available_drone,
                request.has_available_warp_drone,
                request.available_energy,
            ) else {
                continue; // No viable mode (insufficient energy or no appropriate drone)
            };

            // Calculate actual trip cost for the selected mode
            let trip_cost = trip_cost_for_mode(&trip_params, transport_mode).round_trip();
            let energy_cost = trip_cost.energy_cost;
            let travel_ticks = trip_cost.travel_ticks / 2; // One-way travel time
            let arrival_tick = self.current_tick.wrapping_add(travel_ticks);

            // Determine quantity (min of requested, available, and min_batch threshold)
            let quantity = request.quantity.min(capacity.available);
            if quantity < request.min_batch {
                continue; // Not enough to meet min_batch threshold
            }

            // Determine drone speed for this trip based on mode
            let drone_speed = match transport_mode {
                TransportMode::Regular => request.drone_speed,
                TransportMode::Warp => request.warp_drone_speed,
            };

            // Create flight record (drone owner = demander)
            let flight_id = self.flight_arrays.start_flight_with_mode(
                request.demander, // owner (drone returns here)
                supplier_id,      // from (pickup location)
                request.demander, // to (delivery destination)
                request.item_type,
                quantity,
                supplier_slot,
                request.demander_slot,
                arrival_tick,
                travel_ticks,
                self.id,
                transport_mode,
            );

            // Create dispatch notification for demander
            dispatches.push((
                request.demander.segment_id,
                DispatchNotification {
                    request_id: request.request_id,
                    dispatcher: request.demander, // Demander dispatches in PULL mode
                    energy_cost,
                    supplier: supplier_id,
                    supplier_slot,
                    demander: request.demander,
                    demander_slot: request.demander_slot,
                    item_type: request.item_type,
                    quantity,
                    arrival_tick,
                    flight_id,
                    drone_speed,
                    drone_owner: request.demander, // Drone returns to demander
                    transport_mode,
                },
            ));

            // Create pickup notification for supplier
            pickups.push((
                supplier_id.segment_id,
                CargoPickup {
                    supplier: supplier_id,
                    slot_id: supplier_slot,
                    item_type: request.item_type,
                    quantity,
                },
            ));

            // Decrement cached capacity to prevent over-commitment
            self.supplier_cache.decrement_capacity(
                request.item_type,
                supplier_id,
                supplier_slot,
                quantity,
            );

            fulfilled_keys.push((*key, request.request_id));
        }

        // Move fulfilled demands to pending_dispatches for failure tracking
        for (key, request_id) in fulfilled_keys {
            if let Some(demand) = self.pending_demands.remove(&key) {
                self.pending_dispatches.insert(request_id, demand);
            }
        }

        (dispatches, pickups)
    }

    /// Phase 2: Schedule PUSH trips for demands without demander drones.
    ///
    /// Find push-enabled suppliers that have:
    /// - The requested item type
    /// - Available drones (regular or warp)
    /// - Sufficient energy for the round trip
    ///
    /// Considers both Regular and Warp transport modes for push deliveries.
    fn schedule_push_trips(&mut self) -> (DispatchNotificationBatch, CargoPickupBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut fulfilled_keys = Vec::new();

        // Helper to calculate round-trip energy for regular transport
        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Collect demands without demander drones
        for (key, request) in &self.pending_demands {
            // Skip demands that have regular drones (handled in PULL phase)
            // Also skip if they have warp drones (PULL phase handles warp too now)
            if request.has_available_drone || request.has_available_warp_drone {
                continue; // Already tried in PULL phase
            }

            // Find push-capable suppliers including cross-dimension with warp drones.
            // Same-dimension suppliers are preferred and returned first.
            let push_suppliers = self.supplier_cache.find_push_suppliers_any_dimension(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
                round_trip_energy,
            );

            // Try each supplier in order of distance
            for (supplier_id, supplier_slot, capacity, _distance) in push_suppliers {
                // Build trip parameters for mode selection
                let trip_params = TripParams::new(
                    capacity.coordinates,
                    request.demander_coords,
                    capacity.drone_speed,
                    capacity.energy_per_distance,
                    capacity.warp_drone_speed,
                    capacity.warp_energy_cost,
                    capacity.warp_travel_ticks,
                );

                // Determine transport mode using supplier's drone availability
                let Some(transport_mode) = determine_transport_mode(
                    &trip_params,
                    capacity.available_drones > 0,
                    capacity.available_warp_drones > 0,
                    capacity.available_energy,
                ) else {
                    continue; // No viable mode for this supplier
                };

                // Calculate actual trip cost for the selected mode
                let trip_cost = trip_cost_for_mode(&trip_params, transport_mode).round_trip();
                let energy_cost = trip_cost.energy_cost;
                let travel_ticks = trip_cost.travel_ticks / 2; // One-way travel time
                let arrival_tick = self.current_tick.wrapping_add(travel_ticks);

                // Determine quantity
                let quantity = request.quantity.min(capacity.available);
                if quantity < request.min_batch {
                    continue; // Not enough to meet min_batch threshold
                }

                // Determine drone speed for this trip based on mode
                let drone_speed = match transport_mode {
                    TransportMode::Regular => capacity.drone_speed,
                    TransportMode::Warp => capacity.warp_drone_speed,
                };

                // Create flight record (drone owner = supplier in PUSH mode)
                let flight_id = self.flight_arrays.start_flight_with_mode(
                    supplier_id,      // owner (drone returns here)
                    supplier_id,      // from (pickup location)
                    request.demander, // to (delivery destination)
                    request.item_type,
                    quantity,
                    supplier_slot,
                    request.demander_slot,
                    arrival_tick,
                    travel_ticks,
                    self.id,
                    transport_mode,
                );

                // Create dispatch notification for supplier (PUSH mode)
                dispatches.push((
                    supplier_id.segment_id,
                    DispatchNotification {
                        request_id: request.request_id,
                        dispatcher: supplier_id, // Supplier dispatches in PUSH mode
                        energy_cost,
                        supplier: supplier_id,
                        supplier_slot,
                        demander: request.demander,
                        demander_slot: request.demander_slot,
                        item_type: request.item_type,
                        quantity,
                        arrival_tick,
                        flight_id,
                        drone_speed,
                        drone_owner: supplier_id, // Drone returns to supplier
                        transport_mode,
                    },
                ));

                // Create pickup notification
                pickups.push((
                    supplier_id.segment_id,
                    CargoPickup {
                        supplier: supplier_id,
                        slot_id: supplier_slot,
                        item_type: request.item_type,
                        quantity,
                    },
                ));

                // Decrement cached capacity
                self.supplier_cache.decrement_capacity(
                    request.item_type,
                    supplier_id,
                    supplier_slot,
                    quantity,
                );

                fulfilled_keys.push((*key, request.request_id));
                break; // Found a supplier, stop looking
            }
        }

        // Move fulfilled demands to pending_dispatches for failure tracking
        for (key, request_id) in fulfilled_keys {
            if let Some(demand) = self.pending_demands.remove(&key) {
                self.pending_dispatches.insert(request_id, demand);
            }
        }

        (dispatches, pickups)
    }

    /// Handles dispatch failures by re-scheduling failed demands.
    ///
    /// When a segment cannot execute a dispatch (no drone or insufficient energy),
    /// it sends a DispatchFailure back to the network. This method moves the
    /// original demand back to pending_demands for the next scheduling cycle.
    pub fn handle_dispatch_failures(&mut self, failures: &[DispatchFailure]) {
        for failure in failures {
            if let Some(demand) = self.pending_dispatches.remove(&failure.request_id) {
                // Move back to pending_demands for re-scheduling
                let key = (demand.demander, demand.demander_slot);
                self.pending_demands.insert(key, demand);
            }
        }
    }

    /// Advances in-flight drones and processes arrivals.
    ///
    /// Returns cargo deliveries and drone returns to route to destination segments.
    pub fn advance_flights(
        &mut self,
        current_tick: Ticks,
    ) -> (CargoDeliveryBatch, DroneReturnBatch) {
        use crate::drone::flight::DroneFlightState;

        let mut cargo_deliveries = Vec::new();
        let mut drone_returns = Vec::new();

        // Process outbound arrivals (drones reaching destination)
        let arrived = self.flight_arrays.process_outbound_arrivals(current_tick);
        for flight_id in arrived {
            let Some(dest_station) = self.flight_arrays.to_station(flight_id) else {
                continue;
            };
            let Some(dest_slot) = self.flight_arrays.dest_slot(flight_id) else {
                continue;
            };
            let Some(item_type) = self.flight_arrays.item_type(flight_id) else {
                continue;
            };
            let Some(quantity) = self.flight_arrays.quantity(flight_id) else {
                continue;
            };

            // Create cargo delivery for destination segment
            cargo_deliveries.push((
                dest_station.segment_id,
                CargoDelivery {
                    dest_station,
                    dest_slot,
                    item_type,
                    quantity,
                },
            ));

            // Use stored travel time for return journey (same as outbound)
            let travel_ticks = self.flight_arrays.travel_ticks(flight_id).unwrap_or(1);
            let return_arrival = current_tick.wrapping_add(travel_ticks);

            // Transition flight to returning state
            self.flight_arrays
                .set_state(flight_id, DroneFlightState::Returning);
            self.flight_arrays
                .set_arrival_tick(flight_id, return_arrival);
        }

        // Process return arrivals (drones returning to owner)
        let completed = self.flight_arrays.process_return_arrivals(current_tick);
        for flight in completed {
            // Create drone return notification for owner segment
            drone_returns.push((
                flight.owner_station.segment_id,
                DroneReturn {
                    owner_station: flight.owner_station,
                    transport_mode: flight.transport_mode,
                },
            ));

            // Complete the flight (free the slot)
            self.flight_arrays.complete_flight(flight.flight_id);
        }

        (cargo_deliveries, drone_returns)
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
/// Only finds suppliers in the same dimension as the demander.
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
            // distance_to returns None for different dimensions
            let Some(distance) = demander_coords.distance_to(&supplier_coords) else {
                continue; // Skip suppliers in different dimensions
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
/// Only finds demanders in the same dimension as the supplier.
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
            // distance_to returns None for different dimensions
            let Some(distance) = supplier_coords.distance_to(&demander_coords) else {
                continue; // Skip demanders in different dimensions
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
    use crate::drone::messages::CapacityUpdate;
    use crate::drone::station::{StationConfig, StationSlotConfig};
    use factory_types::{Coordinates, GlobalStationId};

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

    // =========================================================================
    // Network-Controlled Scheduling Tests (PULL/PUSH modes)
    // =========================================================================

    /// Creates a DemandRequest for testing.
    #[allow(clippy::too_many_arguments)]
    fn make_demand_request(
        request_id: factory_types::RequestId,
        demander: GlobalStationId,
        demander_slot: StationSlotId,
        demander_coords: Coordinates,
        item_type: ItemType,
        quantity: u32,
        has_available_drone: bool,
        available_energy: Energy,
    ) -> DemandRequest {
        DemandRequest {
            request_id,
            network_id: DroneNetworkId(0),
            demander,
            demander_slot,
            demander_coords,
            item_type,
            quantity,
            min_batch: 1,
            tick: 0,
            has_available_drone,
            has_available_warp_drone: false,
            drone_speed: 10.0,
            warp_drone_speed: 5.0,
            energy_per_distance: 1,
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
            available_energy,
        }
    }

    #[test]
    fn schedule_trips_pull_mode_demander_dispatches() {
        use factory_types::{RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a supplier with items
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        )];
        network.ingest_capacity_updates(&updates);

        // Create a demand request from a demander WITH drones (PULL mode)
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };

        let demand = make_demand_request(
            RequestId(1),
            demander,
            StationSlotId(0),
            Coordinates::new(0.0, 0.0),
            42,
            10,
            true, // has_available_drone = true (PULL mode)
            1000, // available_energy
        );
        network.ingest_demand_requests(&[demand]);

        assert_eq!(network.pending_demand_count(), 1);

        // Schedule trips
        let (dispatches, pickups) = network.schedule_trips();

        // In PULL mode, demander should be the dispatcher
        assert_eq!(dispatches.len(), 1);
        let (segment_id, dispatch) = &dispatches[0];
        assert_eq!(segment_id.0, 0); // Demander's segment
        assert_eq!(dispatch.dispatcher, demander); // Demander dispatches
        assert_eq!(dispatch.supplier, supplier);
        assert_eq!(dispatch.demander, demander);
        assert_eq!(dispatch.drone_owner, demander); // Drone returns to demander

        // Verify pickup was generated for supplier
        assert_eq!(pickups.len(), 1);
        assert_eq!(pickups[0].1.supplier, supplier);

        // Pending demands should be cleared after scheduling
        assert_eq!(network.pending_demand_count(), 0);

        // Flight should be created
        assert_eq!(network.flight_arrays().active_count(), 1);
    }

    #[test]
    fn schedule_trips_push_mode_supplier_dispatches() {
        use factory_types::{RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a push-enabled supplier with drones and energy
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(1),
            local_id: SegmentLocalStationId(0),
        };

        let mut capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        );
        capacity_update.push_enabled = true;
        capacity_update.available_drones = 5;
        capacity_update.available_energy = 1000;
        capacity_update.drone_speed = 10.0;
        capacity_update.energy_per_distance = 1;

        network.ingest_capacity_updates(&[capacity_update]);

        // Create a demand request from a demander WITHOUT drones (PUSH mode)
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };

        let demand = make_demand_request(
            RequestId(1),
            demander,
            StationSlotId(0),
            Coordinates::new(0.0, 0.0),
            42,
            10,
            false, // has_available_drone = false (triggers PUSH)
            0,     // no energy needed since supplier dispatches
        );
        network.ingest_demand_requests(&[demand]);

        // Schedule trips - PULL phase will skip (no drone), PUSH phase should match
        let (dispatches, pickups) = network.schedule_trips();

        // In PUSH mode, supplier should be the dispatcher
        assert_eq!(dispatches.len(), 1);
        let (segment_id, dispatch) = &dispatches[0];
        assert_eq!(segment_id.0, 1); // Supplier's segment
        assert_eq!(dispatch.dispatcher, supplier); // Supplier dispatches
        assert_eq!(dispatch.supplier, supplier);
        assert_eq!(dispatch.demander, demander);
        assert_eq!(dispatch.drone_owner, supplier); // Drone returns to supplier

        // Verify pickup was generated for supplier
        assert_eq!(pickups.len(), 1);
        assert_eq!(pickups[0].1.supplier, supplier);

        // Pending demands should be cleared
        assert_eq!(network.pending_demand_count(), 0);
    }

    #[test]
    fn schedule_trips_mixed_pull_and_push() {
        use factory_types::{RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a push-enabled supplier with drones
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(2),
            local_id: SegmentLocalStationId(0),
        };

        let mut capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100, // Enough for both demands
            Coordinates::new(10.0, 0.0),
            0,
        );
        capacity_update.push_enabled = true;
        capacity_update.available_drones = 5;
        capacity_update.available_energy = 2000;
        capacity_update.drone_speed = 10.0;
        capacity_update.energy_per_distance = 1;
        network.ingest_capacity_updates(&[capacity_update]);

        // Demander 1: HAS drones (PULL mode)
        let demander1 = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };

        // Demander 2: NO drones (PUSH mode)
        let demander2 = GlobalStationId {
            segment_id: factory_types::SegmentId(1),
            local_id: SegmentLocalStationId(0),
        };

        let demands = vec![
            make_demand_request(
                RequestId(1),
                demander1,
                StationSlotId(0),
                Coordinates::new(0.0, 0.0),
                42,
                10,
                true, // has drone (PULL)
                1000,
            ),
            make_demand_request(
                RequestId(2),
                demander2,
                StationSlotId(0),
                Coordinates::new(5.0, 0.0),
                42,
                10,
                false, // no drone (PUSH)
                0,
            ),
        ];
        network.ingest_demand_requests(&demands);

        assert_eq!(network.pending_demand_count(), 2);

        // Schedule trips
        let (dispatches, pickups) = network.schedule_trips();

        // Should have 2 dispatches
        assert_eq!(dispatches.len(), 2);
        assert_eq!(pickups.len(), 2);

        // Find dispatch for demander1 (PULL mode)
        let pull_dispatch = dispatches.iter().find(|(_, d)| d.demander == demander1);
        assert!(
            pull_dispatch.is_some(),
            "Should have dispatch for demander1"
        );
        let (_, pull_d) = pull_dispatch.unwrap();
        assert_eq!(pull_d.dispatcher, demander1); // Demander dispatches in PULL
        assert_eq!(pull_d.drone_owner, demander1);

        // Find dispatch for demander2 (PUSH mode)
        let push_dispatch = dispatches.iter().find(|(_, d)| d.demander == demander2);
        assert!(
            push_dispatch.is_some(),
            "Should have dispatch for demander2"
        );
        let (_, push_d) = push_dispatch.unwrap();
        assert_eq!(push_d.dispatcher, supplier); // Supplier dispatches in PUSH
        assert_eq!(push_d.drone_owner, supplier);

        // All demands should be cleared
        assert_eq!(network.pending_demand_count(), 0);
    }

    #[test]
    fn schedule_trips_no_push_without_push_enabled() {
        use factory_types::{RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a supplier WITHOUT push_enabled
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(1),
            local_id: SegmentLocalStationId(0),
        };

        let capacity_update = make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            Coordinates::new(10.0, 0.0),
            0,
        ); // push_enabled = false by default
        network.ingest_capacity_updates(&[capacity_update]);

        // Create a demand request from a demander WITHOUT drones
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };

        let demand = make_demand_request(
            RequestId(1),
            demander,
            StationSlotId(0),
            Coordinates::new(0.0, 0.0),
            42,
            10,
            false, // no drone - needs PUSH
            0,
        );
        network.ingest_demand_requests(&[demand]);

        // Schedule trips - PULL phase skips (no drone), PUSH phase skips (not push_enabled)
        let (dispatches, pickups) = network.schedule_trips();

        // No dispatches since PUSH is not enabled on supplier
        assert_eq!(dispatches.len(), 0);
        assert_eq!(pickups.len(), 0);

        // Demand should remain pending
        assert_eq!(network.pending_demand_count(), 1);
    }

    #[test]
    fn schedule_trips_exact_energy_cost() {
        use factory_types::{RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a supplier at distance 50 from demander
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            Coordinates::new(50.0, 0.0), // Distance 50
            0,
        )];
        network.ingest_capacity_updates(&updates);

        // Demander with energy_per_distance = 2
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };

        let mut demand = make_demand_request(
            RequestId(1),
            demander,
            StationSlotId(0),
            Coordinates::new(0.0, 0.0),
            42,
            10,
            true,
            1000,
        );
        demand.energy_per_distance = 2; // 2 energy per unit distance
        network.ingest_demand_requests(&[demand]);

        let (dispatches, _) = network.schedule_trips();

        assert_eq!(dispatches.len(), 1);
        let (_, dispatch) = &dispatches[0];

        // Energy cost = distance * 2 (round trip) * energy_per_distance
        // = 50 * 2 * 2 = 200
        assert_eq!(dispatch.energy_cost, 200);
    }
}
