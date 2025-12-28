//! In-flight drone tracking and cargo management.
//!
//! Tracks drones currently in transit between stations, including their cargo
//! and optional backhaul loads.

use crate::types::{DroneNetworkId, FlightId, GlobalStationId, ItemType, StationSlotId, Ticks};

// =============================================================================
// Flight State
// =============================================================================

/// State of a drone in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DroneFlightState {
    /// Flying to destination with cargo.
    #[default]
    Outbound,
    /// At destination, waiting for space to deliver.
    WaitingToDeliver,
    /// At destination, loading backhaul cargo.
    LoadingBackhaul,
    /// Returning to owner station (with or without backhaul).
    /// Arrival tick is stored in the `arrival_ticks` array, not here.
    Returning,
}

/// Cargo carried by a drone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroneCargo {
    /// Item type being carried.
    pub item_type: ItemType,
    /// Quantity being carried.
    pub quantity: u32,
    /// Source station slot.
    pub source_slot: StationSlotId,
    /// Destination station slot.
    pub dest_slot: StationSlotId,
}

/// Information about a completed flight.
#[derive(Debug, Clone)]
pub struct CompletedFlight {
    /// Flight ID.
    pub flight_id: FlightId,
    /// Station that owns the drone.
    pub owner_station: GlobalStationId,
    /// Source station of the trip.
    pub from_station: GlobalStationId,
    /// Destination station of the trip.
    pub to_station: GlobalStationId,
    /// Item type delivered.
    pub item_type: ItemType,
    /// Quantity delivered.
    pub quantity: u32,
    /// Destination slot.
    pub dest_slot: StationSlotId,
    /// Backhaul item type (if any).
    pub backhaul_item_type: Option<ItemType>,
    /// Backhaul quantity.
    pub backhaul_quantity: u32,
    /// Backhaul destination slot at owner station.
    pub backhaul_dest_slot: Option<StationSlotId>,
    /// Network this flight belongs to.
    pub network_id: DroneNetworkId,
}

// =============================================================================
// FlightArrays - SoA Storage
// =============================================================================

/// SoA (Structure-of-Arrays) storage for in-flight drones.
/// Indexed by FlightId.
#[derive(Debug, Default)]
pub struct FlightArrays {
    // === HOT PATH (checked every tick) ===
    /// Tick when this flight arrives at destination (outbound) or owner (returning).
    arrival_ticks: Vec<Ticks>,
    /// Is this flight slot active?
    is_active: Vec<bool>,
    /// Current state of the flight.
    states: Vec<DroneFlightState>,

    // === WARM PATH (on arrival) ===
    /// One-way travel time in ticks (for return journey calculation).
    travel_ticks: Vec<Ticks>,
    /// Station that owns the drone (where it returns to).
    owner_stations: Vec<GlobalStationId>,
    /// Source station (where cargo was picked up).
    from_stations: Vec<GlobalStationId>,
    /// Destination station (where cargo is being delivered).
    to_stations: Vec<GlobalStationId>,
    /// Item type being carried.
    item_types: Vec<ItemType>,
    /// Quantity being carried.
    quantities: Vec<u32>,
    /// Source slot ID.
    source_slots: Vec<StationSlotId>,
    /// Destination slot ID.
    dest_slots: Vec<StationSlotId>,
    /// Network this flight belongs to.
    network_ids: Vec<DroneNetworkId>,

    // === BACKHAUL CARGO ===
    /// Backhaul item type (None if no backhaul).
    backhaul_item_types: Vec<Option<ItemType>>,
    /// Backhaul quantity.
    backhaul_quantities: Vec<u32>,
    /// Backhaul destination slot at owner station.
    backhaul_dest_slots: Vec<Option<StationSlotId>>,

    // === FREE LIST ===
    /// Reusable flight slot indices.
    free_slots: Vec<FlightId>,
}

impl FlightArrays {
    /// Creates a new empty flight arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of flight slots (including inactive).
    pub fn capacity(&self) -> usize {
        self.is_active.len()
    }

    /// Returns the number of active flights.
    pub fn active_count(&self) -> usize {
        self.is_active.iter().filter(|&&a| a).count()
    }

    /// Starts a new flight and returns its ID.
    #[allow(clippy::too_many_arguments)]
    pub fn start_flight(
        &mut self,
        owner_station: GlobalStationId,
        from_station: GlobalStationId,
        to_station: GlobalStationId,
        item_type: ItemType,
        quantity: u32,
        source_slot: StationSlotId,
        dest_slot: StationSlotId,
        arrival_tick: Ticks,
        travel_ticks: Ticks,
        network_id: DroneNetworkId,
    ) -> FlightId {
        // Reuse a free slot if available
        if let Some(id) = self.free_slots.pop() {
            let idx = id.0;
            self.arrival_ticks[idx] = arrival_tick;
            self.is_active[idx] = true;
            self.states[idx] = DroneFlightState::Outbound;
            self.travel_ticks[idx] = travel_ticks;
            self.owner_stations[idx] = owner_station;
            self.from_stations[idx] = from_station;
            self.to_stations[idx] = to_station;
            self.item_types[idx] = item_type;
            self.quantities[idx] = quantity;
            self.source_slots[idx] = source_slot;
            self.dest_slots[idx] = dest_slot;
            self.network_ids[idx] = network_id;
            self.backhaul_item_types[idx] = None;
            self.backhaul_quantities[idx] = 0;
            self.backhaul_dest_slots[idx] = None;
            return id;
        }

        // Allocate a new slot
        let id = FlightId(self.is_active.len());
        self.arrival_ticks.push(arrival_tick);
        self.is_active.push(true);
        self.states.push(DroneFlightState::Outbound);
        self.travel_ticks.push(travel_ticks);
        self.owner_stations.push(owner_station);
        self.from_stations.push(from_station);
        self.to_stations.push(to_station);
        self.item_types.push(item_type);
        self.quantities.push(quantity);
        self.source_slots.push(source_slot);
        self.dest_slots.push(dest_slot);
        self.network_ids.push(network_id);
        self.backhaul_item_types.push(None);
        self.backhaul_quantities.push(0);
        self.backhaul_dest_slots.push(None);
        id
    }

    /// Returns whether a flight is active.
    pub fn is_active(&self, id: FlightId) -> bool {
        self.is_active.get(id.0).copied().unwrap_or(false)
    }

    /// Returns the state of a flight.
    pub fn state(&self, id: FlightId) -> Option<DroneFlightState> {
        if !self.is_active(id) {
            return None;
        }
        self.states.get(id.0).copied()
    }

    /// Sets the state of a flight.
    pub fn set_state(&mut self, id: FlightId, state: DroneFlightState) {
        if let Some(slot) = self.states.get_mut(id.0) {
            *slot = state;
        }
    }

    /// Returns the arrival tick for a flight.
    pub fn arrival_tick(&self, id: FlightId) -> Option<Ticks> {
        if !self.is_active(id) {
            return None;
        }
        self.arrival_ticks.get(id.0).copied()
    }

    /// Sets the arrival tick for a flight (used when transitioning to Returning).
    pub fn set_arrival_tick(&mut self, id: FlightId, tick: Ticks) {
        if let Some(slot) = self.arrival_ticks.get_mut(id.0) {
            *slot = tick;
        }
    }

    /// Returns the one-way travel time in ticks for a flight.
    pub fn travel_ticks(&self, id: FlightId) -> Option<Ticks> {
        if !self.is_active(id) {
            return None;
        }
        self.travel_ticks.get(id.0).copied()
    }

    /// Returns the owner station for a flight.
    pub fn owner_station(&self, id: FlightId) -> Option<GlobalStationId> {
        if !self.is_active(id) {
            return None;
        }
        self.owner_stations.get(id.0).copied()
    }

    /// Returns the destination station for a flight.
    pub fn to_station(&self, id: FlightId) -> Option<GlobalStationId> {
        if !self.is_active(id) {
            return None;
        }
        self.to_stations.get(id.0).copied()
    }

    /// Returns the destination slot for a flight.
    pub fn dest_slot(&self, id: FlightId) -> Option<StationSlotId> {
        if !self.is_active(id) {
            return None;
        }
        self.dest_slots.get(id.0).copied()
    }

    /// Returns the item type being carried.
    pub fn item_type(&self, id: FlightId) -> Option<ItemType> {
        if !self.is_active(id) {
            return None;
        }
        self.item_types.get(id.0).copied()
    }

    /// Returns the quantity being carried.
    pub fn quantity(&self, id: FlightId) -> Option<u32> {
        if !self.is_active(id) {
            return None;
        }
        self.quantities.get(id.0).copied()
    }

    /// Sets backhaul cargo for a flight.
    pub fn set_backhaul(
        &mut self,
        id: FlightId,
        item_type: ItemType,
        quantity: u32,
        dest_slot: StationSlotId,
    ) {
        let idx = id.0;
        if idx >= self.backhaul_item_types.len() {
            return;
        }
        self.backhaul_item_types[idx] = Some(item_type);
        self.backhaul_quantities[idx] = quantity;
        self.backhaul_dest_slots[idx] = Some(dest_slot);
    }

    /// Returns backhaul info for a flight.
    pub fn backhaul(&self, id: FlightId) -> Option<(ItemType, u32, StationSlotId)> {
        let idx = id.0;
        if idx >= self.backhaul_item_types.len() {
            return None;
        }
        let item_type = self.backhaul_item_types[idx]?;
        let quantity = self.backhaul_quantities[idx];
        let dest_slot = self.backhaul_dest_slots[idx]?;
        Some((item_type, quantity, dest_slot))
    }

    /// Processes arrivals for the current tick.
    /// Returns a list of flights that have arrived at their destination (outbound).
    pub fn process_outbound_arrivals(&mut self, current_tick: Ticks) -> Vec<FlightId> {
        let mut arrived = Vec::new();

        for i in 0..self.is_active.len() {
            if !self.is_active[i] {
                continue;
            }
            if self.states[i] != DroneFlightState::Outbound {
                continue;
            }
            if self.arrival_ticks[i] <= current_tick {
                arrived.push(FlightId(i));
            }
        }

        arrived
    }

    /// Processes return arrivals for the current tick.
    /// Returns completed flight info for drones that have returned to their owner.
    pub fn process_return_arrivals(&mut self, current_tick: Ticks) -> Vec<CompletedFlight> {
        let mut completed = Vec::new();

        for i in 0..self.is_active.len() {
            if !self.is_active[i] {
                continue;
            }
            if self.states[i] == DroneFlightState::Returning
                && self.arrival_ticks[i] <= current_tick
            {
                completed.push(CompletedFlight {
                    flight_id: FlightId(i),
                    owner_station: self.owner_stations[i],
                    from_station: self.from_stations[i],
                    to_station: self.to_stations[i],
                    item_type: self.item_types[i],
                    quantity: self.quantities[i],
                    dest_slot: self.dest_slots[i],
                    backhaul_item_type: self.backhaul_item_types[i],
                    backhaul_quantity: self.backhaul_quantities[i],
                    backhaul_dest_slot: self.backhaul_dest_slots[i],
                    network_id: self.network_ids[i],
                });
            }
        }

        completed
    }

    /// Completes a flight, freeing its slot for reuse.
    pub fn complete_flight(&mut self, id: FlightId) {
        let idx = id.0;
        if idx >= self.is_active.len() {
            return;
        }
        if self.is_active[idx] {
            self.is_active[idx] = false;
            self.free_slots.push(id);
        }
    }

    /// Returns all active flight IDs.
    pub fn active_flights(&self) -> Vec<FlightId> {
        self.is_active
            .iter()
            .enumerate()
            .filter(|(_, active)| **active)
            .map(|(i, _)| FlightId(i))
            .collect()
    }

    /// Returns all flights in WaitingToDeliver state.
    pub fn waiting_to_deliver(&self) -> Vec<FlightId> {
        self.is_active
            .iter()
            .enumerate()
            .filter(|(i, active)| **active && self.states[*i] == DroneFlightState::WaitingToDeliver)
            .map(|(i, _)| FlightId(i))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{SegmentId, SegmentLocalStationId};

    /// Helper to create a GlobalStationId for tests.
    fn station(segment: usize, local: u32) -> GlobalStationId {
        GlobalStationId {
            segment_id: SegmentId(segment),
            local_id: SegmentLocalStationId(local),
        }
    }

    #[test]
    fn start_and_complete_flight() {
        let mut flights = FlightArrays::new();

        let id = flights.start_flight(
            station(0, 0),     // owner
            station(0, 1),     // from
            station(0, 0),     // to
            1,                 // item_type
            100,               // quantity
            StationSlotId(0),  // source_slot
            StationSlotId(1),  // dest_slot
            10,                // arrival_tick
            1,                 // travel_ticks
            DroneNetworkId(0), // network
        );

        assert!(flights.is_active(id));
        assert_eq!(flights.state(id), Some(DroneFlightState::Outbound));
        assert_eq!(flights.arrival_tick(id), Some(10));
        assert_eq!(flights.active_count(), 1);

        flights.complete_flight(id);
        assert!(!flights.is_active(id));
        assert_eq!(flights.active_count(), 0);
    }

    #[test]
    fn slot_reuse() {
        let mut flights = FlightArrays::new();

        let id1 = flights.start_flight(
            station(0, 0),
            station(0, 1),
            station(0, 0),
            1,
            100,
            StationSlotId(0),
            StationSlotId(1),
            10,
            1,
            DroneNetworkId(0),
        );

        flights.complete_flight(id1);

        // Next flight should reuse the same slot
        let id2 = flights.start_flight(
            station(0, 2),
            station(0, 3),
            station(0, 2),
            2,
            200,
            StationSlotId(0),
            StationSlotId(1),
            20,
            1,
            DroneNetworkId(0),
        );

        assert_eq!(id1.0, id2.0); // Same slot reused
        assert_eq!(flights.capacity(), 1); // No new allocation
    }

    #[test]
    fn backhaul_cargo() {
        let mut flights = FlightArrays::new();

        let id = flights.start_flight(
            station(0, 0),
            station(0, 1),
            station(0, 0),
            1,
            100,
            StationSlotId(0),
            StationSlotId(1),
            10,
            1,
            DroneNetworkId(0),
        );

        assert!(flights.backhaul(id).is_none());

        flights.set_backhaul(id, 2, 50, StationSlotId(2));

        let backhaul = flights.backhaul(id).unwrap();
        assert_eq!(backhaul.0, 2); // item_type
        assert_eq!(backhaul.1, 50); // quantity
        assert_eq!(backhaul.2, StationSlotId(2)); // dest_slot
    }

    #[test]
    fn process_arrivals() {
        let mut flights = FlightArrays::new();

        // Create three flights with different arrival times
        let _id1 = flights.start_flight(
            station(0, 0),
            station(0, 1),
            station(0, 0),
            1,
            100,
            StationSlotId(0),
            StationSlotId(1),
            5,
            1,
            DroneNetworkId(0),
        );

        let _id2 = flights.start_flight(
            station(0, 0),
            station(0, 2),
            station(0, 0),
            2,
            200,
            StationSlotId(0),
            StationSlotId(1),
            10,
            1,
            DroneNetworkId(0),
        );

        let _id3 = flights.start_flight(
            station(0, 0),
            station(0, 3),
            station(0, 0),
            3,
            300,
            StationSlotId(0),
            StationSlotId(1),
            15,
            1,
            DroneNetworkId(0),
        );

        // At tick 7, only id1 should have arrived
        let arrived = flights.process_outbound_arrivals(7);
        assert_eq!(arrived.len(), 1);

        // At tick 12, id1 and id2 should have arrived
        let arrived = flights.process_outbound_arrivals(12);
        assert_eq!(arrived.len(), 2);
    }

    #[test]
    fn travel_ticks_stored_and_retrieved() {
        let mut flights = FlightArrays::new();

        // Create flight with specific travel_ticks
        let id = flights.start_flight(
            station(0, 0),
            station(0, 1),
            station(0, 0),
            1,
            100,
            StationSlotId(0),
            StationSlotId(1),
            10,
            5, // travel_ticks = 5
            DroneNetworkId(0),
        );

        // Verify travel_ticks is stored correctly
        assert_eq!(flights.travel_ticks(id), Some(5));

        // Verify travel_ticks survives state transitions
        flights.set_state(id, DroneFlightState::Returning);
        assert_eq!(flights.travel_ticks(id), Some(5));

        // Verify travel_ticks returns None for inactive flight
        flights.complete_flight(id);
        assert_eq!(flights.travel_ticks(id), None);
    }
}
