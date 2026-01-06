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
    DispatchNotification, DroneReturn, LogisticsRequest, LogisticsResponse, RejectionReason,
};
use crate::drone::station::StationArrays;
use factory_types::{
    DroneNetworkId, Energy, GlobalStationId, ItemType, RequestId, SegmentId, StationId,
    StationSlotId, Ticks,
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
    fn schedule_pull_trips(&mut self) -> (DispatchNotificationBatch, CargoPickupBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut fulfilled_keys = Vec::new();

        // Collect demands where demander has available drones
        for (key, request) in &self.pending_demands {
            if !request.has_available_drone {
                continue;
            }

            // Find closest supplier with sufficient capacity
            let supplier_match = self.supplier_cache.find_supplier(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
            );

            let Some((supplier_id, supplier_slot, capacity)) = supplier_match else {
                continue; // No supplier found, try again next tick
            };

            // Calculate actual trip energy cost
            let distance = request.demander_coords.distance_to(&capacity.coordinates);
            let round_trip_distance = distance * 2.0;
            let energy_cost =
                (round_trip_distance * request.energy_per_distance as f32).ceil() as Energy;

            // Check if demander has enough energy
            if energy_cost > request.available_energy {
                continue; // Insufficient energy, try again next tick
            }

            // Calculate travel time and arrival tick
            let travel_ticks = if request.drone_speed > 0.0 {
                (distance / request.drone_speed).ceil() as Ticks
            } else {
                1 // Minimum 1 tick travel time
            };
            let arrival_tick = self.current_tick.wrapping_add(travel_ticks);

            // Determine quantity (min of requested, available, and min_batch threshold)
            let quantity = request.quantity.min(capacity.available);
            if quantity < request.min_batch {
                continue; // Not enough to meet min_batch threshold
            }

            // Create flight record (drone owner = demander)
            let flight_id = self.flight_arrays.start_flight(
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
                    drone_speed: request.drone_speed,
                    drone_owner: request.demander, // Drone returns to demander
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
    /// - Available drones
    /// - Sufficient energy for the round trip
    fn schedule_push_trips(&mut self) -> (DispatchNotificationBatch, CargoPickupBatch) {
        let mut dispatches = Vec::new();
        let mut pickups = Vec::new();
        let mut fulfilled_keys = Vec::new();

        // Helper to calculate round-trip energy
        let round_trip_energy = |distance: f32, energy_per_distance: Energy| -> Energy {
            (distance * 2.0 * energy_per_distance as f32).ceil() as Energy
        };

        // Collect demands without demander drones
        for (key, request) in &self.pending_demands {
            // Skip demands that already have drones (should be handled in PULL phase)
            // but include those that failed PULL due to no supplier
            // Actually, we want demands where demander has NO drones
            if request.has_available_drone {
                continue; // Already tried in PULL phase
            }

            // Find push-capable suppliers
            let push_suppliers = self.supplier_cache.find_push_suppliers(
                request.item_type,
                request.quantity.min(request.min_batch),
                request.demander_coords,
                round_trip_energy,
            );

            // Try each supplier in order of distance
            for (supplier_id, supplier_slot, capacity, distance) in push_suppliers {
                // Calculate energy cost
                let energy_cost = round_trip_energy(distance, capacity.energy_per_distance);

                // Calculate travel time and arrival tick
                let travel_ticks = if capacity.drone_speed > 0.0 {
                    (distance / capacity.drone_speed).ceil() as Ticks
                } else {
                    1
                };
                let arrival_tick = self.current_tick.wrapping_add(travel_ticks);

                // Determine quantity
                let quantity = request.quantity.min(capacity.available);
                if quantity < request.min_batch {
                    continue; // Not enough to meet min_batch threshold
                }

                // Create flight record (drone owner = supplier in PUSH mode)
                let flight_id = self.flight_arrays.start_flight(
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
                        drone_speed: capacity.drone_speed,
                        drone_owner: supplier_id, // Drone returns to supplier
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

    // =========================================================================
    // LEGACY: LogisticsRequest processing (to be removed after migration)
    // =========================================================================

    /// Processes logistics requests from segments.
    ///
    /// For each request:
    /// - Finds the closest supplier with sufficient capacity using the authoritative cache
    /// - Calculates actual energy cost based on distance
    /// - Creates a flight or rejects the request
    ///
    /// Returns (responses, pickups) where:
    /// - responses are routed back to the demander's segment
    /// - pickups are routed to the supplier's segment to decrement inventory
    pub fn process_requests(
        &mut self,
        requests: &[LogisticsRequest],
    ) -> (Vec<(SegmentId, LogisticsResponse)>, CargoPickupBatch) {
        let mut responses = Vec::with_capacity(requests.len());
        let mut pickups = Vec::with_capacity(requests.len());

        for request in requests {
            // Reject requests for other networks
            if request.network_id != self.id {
                responses.push((
                    request.demander.segment_id,
                    LogisticsResponse::Rejected {
                        request_id: request.request_id,
                        reason: RejectionReason::NetworkMismatch,
                        energy_refund: request.energy_budget,
                    },
                ));
                continue;
            }

            let (response, pickup) = self.process_single_request(request);

            responses.push((request.demander.segment_id, response));
            if let Some(p) = pickup {
                pickups.push(p);
            }
        }

        (responses, pickups)
    }

    /// Processes a single logistics request.
    /// Returns (response, optional pickup) - pickup is Some when request is fulfilled.
    fn process_single_request(
        &mut self,
        request: &LogisticsRequest,
    ) -> (LogisticsResponse, Option<(SegmentId, CargoPickup)>) {
        // Find closest supplier with sufficient capacity
        let supplier_match = self.supplier_cache.find_supplier(
            request.item_type,
            request.quantity,
            request.demander_coords,
        );

        let Some((supplier_id, supplier_slot, capacity)) = supplier_match else {
            // No supplier found
            return (
                LogisticsResponse::Rejected {
                    request_id: request.request_id,
                    reason: RejectionReason::SupplierNotFound,
                    energy_refund: request.energy_budget,
                },
                None,
            );
        };

        // Calculate actual trip energy cost
        let distance = request.demander_coords.distance_to(&capacity.coordinates);
        let round_trip_distance = distance * 2.0;
        let energy_used =
            (round_trip_distance * request.energy_per_distance as f32).ceil() as Energy;

        // Check if the prepaid budget covers the actual cost
        if energy_used > request.energy_budget {
            // Insufficient energy - shouldn't happen with max budget pre-pay
            // but reject with full refund just in case
            return (
                LogisticsResponse::Rejected {
                    request_id: request.request_id,
                    reason: RejectionReason::SupplierNotFound, // Could add InsufficientEnergy
                    energy_refund: request.energy_budget,
                },
                None,
            );
        }

        // Calculate travel time and arrival tick
        let travel_ticks = if request.drone_speed > 0.0 {
            (distance / request.drone_speed).ceil() as Ticks
        } else {
            1 // Minimum 1 tick travel time
        };
        let arrival_tick = self.current_tick.wrapping_add(travel_ticks);

        // Create flight record
        let flight_id = self.flight_arrays.start_flight(
            request.demander, // owner (drone returns here after delivery)
            supplier_id,      // from (pickup location)
            request.demander, // to (delivery destination)
            request.item_type,
            request.quantity,
            supplier_slot,
            request.demander_slot,
            arrival_tick,
            travel_ticks,
            self.id,
        );

        // Create pickup notification for supplier segment
        let pickup = CargoPickup {
            supplier: supplier_id,
            slot_id: supplier_slot,
            item_type: request.item_type,
            quantity: request.quantity,
        };

        // Decrement cached capacity to prevent over-commitment from other requests this tick
        self.supplier_cache.decrement_capacity(
            request.item_type,
            supplier_id,
            supplier_slot,
            request.quantity,
        );

        // Return fulfilled response with actual energy used
        // Segment will refund (budget - energy_used) to the station
        (
            LogisticsResponse::Fulfilled {
                request_id: request.request_id,
                supplier: supplier_id,
                supplier_slot,
                quantity: request.quantity,
                arrival_tick,
                flight_id,
                energy_used,
            },
            Some((supplier_id.segment_id, pickup)),
        )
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
            available_energy: 1000,
            drone_speed: 10.0,
            energy_per_distance: 1,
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

    #[test]
    fn process_requests_matches_closest_supplier() {
        use factory_types::{GlobalStationId, RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up supplier cache with two suppliers at different distances
        let supplier_near = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(1),
        };
        let supplier_far = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(2),
        };

        let updates = vec![
            make_capacity_update(
                supplier_near,
                StationSlotId(0),
                42,
                100,
                Coordinates::new(10.0, 0.0), // Close to demander
                0,
            ),
            make_capacity_update(
                supplier_far,
                StationSlotId(0),
                42,
                200,
                Coordinates::new(100.0, 0.0), // Far from demander
                0,
            ),
        ];
        network.ingest_capacity_updates(&updates);

        // Create a request from a demander at origin
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };
        let request = LogisticsRequest {
            request_id: RequestId(1),
            network_id: DroneNetworkId(0),
            demander,
            demander_slot: StationSlotId(0),
            demander_coords: Coordinates::new(0.0, 0.0),
            item_type: 42,
            quantity: 10,
            energy_budget: 1000, // Plenty of energy
            tick: 0,
            energy_per_distance: 1,
            drone_speed: 10.0,
        };

        let (responses, pickups) = network.process_requests(&[request]);

        assert_eq!(responses.len(), 1);
        let (segment_id, response) = &responses[0];
        assert_eq!(segment_id.0, 0);

        match response {
            LogisticsResponse::Fulfilled {
                supplier,
                energy_used,
                ..
            } => {
                // Should match the closer supplier
                assert_eq!(*supplier, supplier_near);
                // Energy should be based on round-trip distance (10.0 * 2 * 1 = 20)
                assert_eq!(*energy_used, 20);
            }
            LogisticsResponse::Rejected { .. } => {
                panic!("Expected Fulfilled, got Rejected");
            }
        }

        // Verify a flight was created
        assert_eq!(network.flight_arrays().active_count(), 1);

        // Verify a pickup was generated for the supplier
        assert_eq!(pickups.len(), 1);
        let (pickup_segment, pickup) = &pickups[0];
        assert_eq!(pickup_segment.0, 0);
        assert_eq!(pickup.supplier, supplier_near);
        assert_eq!(pickup.quantity, 10);
    }

    #[test]
    fn process_requests_rejects_when_no_supplier() {
        use factory_types::{GlobalStationId, RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Empty cache - no suppliers

        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };
        let request = LogisticsRequest {
            request_id: RequestId(1),
            network_id: DroneNetworkId(0),
            demander,
            demander_slot: StationSlotId(0),
            demander_coords: Coordinates::new(0.0, 0.0),
            item_type: 42,
            quantity: 10,
            energy_budget: 1000,
            tick: 0,
            energy_per_distance: 1,
            drone_speed: 10.0,
        };

        let (responses, pickups) = network.process_requests(&[request]);

        assert_eq!(responses.len(), 1);
        let (_, response) = &responses[0];

        match response {
            LogisticsResponse::Rejected {
                reason,
                energy_refund,
                ..
            } => {
                assert_eq!(*reason, RejectionReason::SupplierNotFound);
                assert_eq!(*energy_refund, 1000); // Full refund
            }
            LogisticsResponse::Fulfilled { .. } => {
                panic!("Expected Rejected, got Fulfilled");
            }
        }

        // No flight should be created
        assert_eq!(network.flight_arrays().active_count(), 0);

        // No pickups for rejected request
        assert_eq!(pickups.len(), 0);
    }

    #[test]
    fn process_requests_prevents_over_commitment() {
        use factory_types::{GlobalStationId, RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up a supplier with only 15 items
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            15, // Only 15 available
            Coordinates::new(10.0, 0.0),
            0,
        )];
        network.ingest_capacity_updates(&updates);

        // Create TWO requests for 10 items each (total 20, but only 15 available)
        let demander1 = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };
        let demander2 = GlobalStationId {
            segment_id: factory_types::SegmentId(1),
            local_id: SegmentLocalStationId(0),
        };

        let requests = vec![
            LogisticsRequest {
                request_id: RequestId(1),
                network_id: DroneNetworkId(0),
                demander: demander1,
                demander_slot: StationSlotId(0),
                demander_coords: Coordinates::new(0.0, 0.0),
                item_type: 42,
                quantity: 10,
                energy_budget: 1000,
                tick: 0,
                energy_per_distance: 1,
                drone_speed: 10.0,
            },
            LogisticsRequest {
                request_id: RequestId(2),
                network_id: DroneNetworkId(0),
                demander: demander2,
                demander_slot: StationSlotId(0),
                demander_coords: Coordinates::new(0.0, 0.0),
                item_type: 42,
                quantity: 10,
                energy_budget: 1000,
                tick: 0,
                energy_per_distance: 1,
                drone_speed: 10.0,
            },
        ];

        let (responses, pickups) = network.process_requests(&requests);

        // Should have 2 responses
        assert_eq!(responses.len(), 2);

        // First request should be fulfilled (10 items, leaving 5)
        let fulfilled_count = responses
            .iter()
            .filter(|(_, r)| matches!(r, LogisticsResponse::Fulfilled { .. }))
            .count();

        // Second request should be rejected (only 5 left, needs 10)
        let rejected_count = responses
            .iter()
            .filter(|(_, r)| matches!(r, LogisticsResponse::Rejected { .. }))
            .count();

        assert_eq!(
            fulfilled_count, 1,
            "Exactly one request should be fulfilled"
        );
        assert_eq!(rejected_count, 1, "Exactly one request should be rejected");

        // Only one pickup should have been generated
        assert_eq!(pickups.len(), 1);

        // Only one flight should have been created
        assert_eq!(network.flight_arrays().active_count(), 1);
    }

    #[test]
    fn advance_flights_uses_correct_travel_time() {
        use crate::drone::flight::DroneFlightState;
        use factory_types::{GlobalStationId, RequestId, SegmentLocalStationId};

        let mut network = DroneNetwork::new(DroneNetworkId(0));

        // Set up supplier at distance 100 from origin
        // With drone_speed = 10, travel_ticks = ceil(100/10) = 10
        let supplier = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(1),
        };

        let updates = vec![make_capacity_update(
            supplier,
            StationSlotId(0),
            42,
            100,
            Coordinates::new(100.0, 0.0), // Distance 100 from origin
            0,
        )];
        network.ingest_capacity_updates(&updates);

        // Create a request from a demander at origin with drone_speed = 10
        let demander = GlobalStationId {
            segment_id: factory_types::SegmentId(0),
            local_id: SegmentLocalStationId(0),
        };
        let request = LogisticsRequest {
            request_id: RequestId(1),
            network_id: DroneNetworkId(0),
            demander,
            demander_slot: StationSlotId(0),
            demander_coords: Coordinates::new(0.0, 0.0),
            item_type: 42,
            quantity: 10,
            energy_budget: 10000, // Plenty of energy
            tick: 0,
            energy_per_distance: 1,
            drone_speed: 10.0, // 10 units per tick → travel_ticks = 10 for distance 100
        };

        // Process request at tick 0
        network.set_tick(0);
        let (responses, _) = network.process_requests(&[request]);

        // Verify request was fulfilled
        assert_eq!(responses.len(), 1);
        let flight_id = match &responses[0].1 {
            LogisticsResponse::Fulfilled {
                flight_id,
                arrival_tick,
                ..
            } => {
                // Outbound should arrive at tick 10 (0 + 10)
                assert_eq!(*arrival_tick, 10, "Outbound arrival should be at tick 10");
                *flight_id
            }
            LogisticsResponse::Rejected { .. } => panic!("Expected Fulfilled, got Rejected"),
        };

        // Verify flight is outbound with correct arrival_tick and travel_ticks
        assert_eq!(
            network.flight_arrays().state(flight_id),
            Some(DroneFlightState::Outbound)
        );
        assert_eq!(network.flight_arrays().arrival_tick(flight_id), Some(10));
        assert_eq!(network.flight_arrays().travel_ticks(flight_id), Some(10));

        // Advance to tick 10: outbound arrives, return journey starts
        let (cargo_deliveries, drone_returns) = network.advance_flights(10);

        // Verify cargo was delivered
        assert_eq!(cargo_deliveries.len(), 1);
        assert_eq!(drone_returns.len(), 0); // Not returned yet

        // Verify flight is now returning with arrival at tick 20 (10 + 10)
        assert_eq!(
            network.flight_arrays().state(flight_id),
            Some(DroneFlightState::Returning)
        );
        assert_eq!(
            network.flight_arrays().arrival_tick(flight_id),
            Some(20),
            "Return arrival should be at tick 20 (10 + travel_ticks 10)"
        );

        // Advance to tick 20: drone returns
        let (cargo_deliveries, drone_returns) = network.advance_flights(20);

        // Verify drone returned
        assert_eq!(cargo_deliveries.len(), 0);
        assert_eq!(drone_returns.len(), 1);
        assert_eq!(drone_returns[0].1.owner_station, demander);

        // Flight should be completed
        assert!(!network.flight_arrays().is_active(flight_id));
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
            drone_speed: 10.0,
            energy_per_distance: 1,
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
