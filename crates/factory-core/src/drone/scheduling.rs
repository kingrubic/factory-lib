//! Drone trip scheduling logic.
//!
//! Implements the hybrid pull/push scheduling algorithm:
//! 1. PULL phase: Demanders with available drones find closest suppliers
//! 2. PUSH phase: Suppliers with push-enabled slots and available drones find closest demanders

use crate::drone::flight::{DroneFlightState, FlightArrays};
use crate::drone::network::{
    find_backhaul_opportunity, find_closest_demander, find_closest_supplier,
};
use crate::drone::station::StationArrays;
use crate::world::segment::Segment;
use factory_types::{
    DroneNetworkId, Energy, GlobalStationId, SegmentId, SegmentLocalStationId, StationId, Ticks,
};

/// Converts a world-level StationId to a GlobalStationId.
///
/// Uses SegmentId(0) as the default segment for backwards compatibility
/// with the old world-level scheduling. This is a temporary shim until
/// the new segment-local scheduling is fully implemented.
fn to_global(station_id: StationId) -> GlobalStationId {
    GlobalStationId {
        segment_id: SegmentId(0),
        local_id: SegmentLocalStationId(station_id.0 as u32),
    }
}

/// Converts a GlobalStationId back to a world-level StationId.
///
/// Ignores the segment_id and uses only the local_id. This is a temporary
/// shim for backwards compatibility with the old world-level StationArrays.
fn from_global(global_id: GlobalStationId) -> StationId {
    StationId(global_id.local_id.0 as usize)
}

/// Result of scheduling a single trip.
#[derive(Debug, Clone)]
pub struct ScheduledTrip {
    /// Supplier station (where cargo comes from).
    pub supplier: StationId,
    /// Demander station (where cargo goes to).
    pub demander: StationId,
    /// Station that initiated the trip (owns the drone).
    pub initiator: StationId,
    /// Energy cost for the trip.
    pub energy_cost: u64,
}

/// Checks if a station can afford a trip with the given energy cost.
/// Uses segment power buffers if bound, otherwise returns false.
fn can_afford_trip_with_segments(
    station_id: StationId,
    energy_cost: Energy,
    stations: &StationArrays,
    segments: &[Segment],
) -> bool {
    let Some(segment_id) = stations.segment_id(station_id) else {
        return false; // Not bound to segment, can't afford
    };
    let Some(consumer_id) = stations.power_consumer_id(station_id) else {
        return false; // No power consumer registered
    };
    let Some(segment) = segments.get(segment_id.0) else {
        return false;
    };
    segment.power_buffers().buffer_level(consumer_id) >= energy_cost
}

/// Deducts energy from a station's segment power buffer.
/// Returns true if successful.
fn deduct_energy_with_segments(
    station_id: StationId,
    energy_cost: Energy,
    stations: &StationArrays,
    segments: &mut [Segment],
) -> bool {
    let Some(segment_id) = stations.segment_id(station_id) else {
        return false;
    };
    let Some(consumer_id) = stations.power_consumer_id(station_id) else {
        return false;
    };
    let Some(segment) = segments.get_mut(segment_id.0) else {
        return false;
    };
    segment
        .power_buffers_mut()
        .consume_amount(consumer_id, energy_cost)
}

/// Refunds energy to a station's segment power buffer (for rollback).
fn refund_energy_with_segments(
    station_id: StationId,
    energy_cost: Energy,
    stations: &StationArrays,
    segments: &mut [Segment],
) {
    let Some(segment_id) = stations.segment_id(station_id) else {
        return;
    };
    let Some(consumer_id) = stations.power_consumer_id(station_id) else {
        return;
    };
    let Some(segment) = segments.get_mut(segment_id.0) else {
        return;
    };
    segment
        .power_buffers_mut()
        .add_energy(consumer_id, energy_cost);
}

/// Schedules drone trips for a single network.
///
/// Returns the number of trips scheduled.
pub fn schedule_trips_for_network(
    network_id: DroneNetworkId,
    current_tick: Ticks,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
    segments: &mut [Segment],
) -> usize {
    let mut trips_scheduled = 0;

    // Phase 1: PULL - demanders initiate trips
    trips_scheduled += schedule_pull_trips(network_id, current_tick, stations, flights, segments);

    // Phase 2: PUSH - suppliers initiate trips (fallback)
    trips_scheduled += schedule_push_trips(network_id, current_tick, stations, flights, segments);

    trips_scheduled
}

/// Schedule pull-based trips (demanders initiate).
fn schedule_pull_trips(
    network_id: DroneNetworkId,
    current_tick: Ticks,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
    segments: &mut [Segment],
) -> usize {
    let mut trips_scheduled = 0;

    // Get all stations with available drones in this network
    let demanders = stations.stations_with_available_drones(network_id);

    for demander_id in demanders {
        // Try to schedule trips while this demander has drones
        while stations.available_drones(demander_id) > 0 {
            // Find a demand slot that needs items
            let Some((dest_slot, item_type, needed)) =
                stations.find_demand_slot_needing_items(demander_id)
            else {
                break;
            };

            // Get the min_batch_size for this slot
            let min_batch = stations
                .slot_config(demander_id, dest_slot)
                .map(|c| c.min_batch_size)
                .unwrap_or(1);

            // Find the closest supplier with enough items
            let Some(supplier_match) =
                find_closest_supplier(demander_id, item_type, min_batch, network_id, stations)
            else {
                break;
            };

            // Calculate trip cost
            let energy_cost = stations.trip_energy_cost(demander_id, supplier_match.distance);

            // Check if demander can afford the trip
            if !can_afford_trip_with_segments(demander_id, energy_cost, stations, segments) {
                break;
            }

            // Determine quantity to ship
            let quantity = supplier_match.available.min(needed).min(min_batch.max(1));

            // Execute the trip
            if initiate_trip(
                supplier_match.station_id,
                supplier_match.slot_id,
                demander_id,
                dest_slot,
                demander_id, // initiator
                item_type,
                quantity,
                energy_cost,
                current_tick,
                network_id,
                stations,
                flights,
                segments,
            ) {
                trips_scheduled += 1;
            } else {
                break;
            }
        }
    }

    trips_scheduled
}

/// Schedule push-based trips (suppliers initiate).
fn schedule_push_trips(
    network_id: DroneNetworkId,
    current_tick: Ticks,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
    segments: &mut [Segment],
) -> usize {
    let mut trips_scheduled = 0;

    // Get all stations with push-enabled supply slots and available drones
    let suppliers = stations.stations_with_push_enabled(network_id);

    for supplier_id in suppliers {
        // Only push if supplier has available drones
        while stations.available_drones(supplier_id) > 0 {
            // Find a supply slot with items to push
            let Some((source_slot, item_type, available)) =
                stations.find_supply_slot_with_items(supplier_id)
            else {
                break;
            };

            // Check if this slot has push enabled
            let is_push_enabled = stations
                .slot_config(supplier_id, source_slot)
                .map(|c| c.is_push_enabled())
                .unwrap_or(false);

            if !is_push_enabled {
                continue;
            }

            // Find the closest demander needing this item
            let Some(demander_match) =
                find_closest_demander(supplier_id, item_type, network_id, stations)
            else {
                break;
            };

            // Calculate trip cost
            let energy_cost = stations.trip_energy_cost(supplier_id, demander_match.distance);

            // Check if supplier can afford the trip
            if !can_afford_trip_with_segments(supplier_id, energy_cost, stations, segments) {
                break;
            }

            // Get min_batch for supplier slot
            let min_batch = stations
                .slot_config(supplier_id, source_slot)
                .map(|c| c.min_batch_size)
                .unwrap_or(1);

            // Determine quantity to ship
            let quantity = available
                .min(demander_match.available_space)
                .min(min_batch.max(1));

            // Execute the trip
            if initiate_trip(
                supplier_id,
                source_slot,
                demander_match.station_id,
                demander_match.slot_id,
                supplier_id, // initiator
                item_type,
                quantity,
                energy_cost,
                current_tick,
                network_id,
                stations,
                flights,
                segments,
            ) {
                trips_scheduled += 1;
            } else {
                break;
            }
        }
    }

    trips_scheduled
}

/// Initiates a single trip.
///
/// Returns true if the trip was successfully initiated.
#[allow(clippy::too_many_arguments)]
fn initiate_trip(
    supplier_id: StationId,
    source_slot: factory_types::StationSlotId,
    demander_id: StationId,
    dest_slot: factory_types::StationSlotId,
    initiator_id: StationId,
    item_type: factory_types::ItemType,
    quantity: u32,
    energy_cost: u64,
    current_tick: Ticks,
    network_id: DroneNetworkId,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
    segments: &mut [Segment],
) -> bool {
    // 1. Reserve items at supplier
    if let Some(state) = stations.slot_state_mut(supplier_id, source_slot) {
        state.reserve_outgoing(quantity);
    } else {
        return false;
    }

    // 2. Reserve space at demander
    if let Some(state) = stations.slot_state_mut(demander_id, dest_slot) {
        state.reserve_incoming(quantity);
    } else {
        // Rollback supplier reservation
        if let Some(state) = stations.slot_state_mut(supplier_id, source_slot) {
            state.reserved_outgoing = state.reserved_outgoing.saturating_sub(quantity);
        }
        return false;
    }

    // 3. Remove items from supplier slot
    if let Some(state) = stations.slot_state_mut(supplier_id, source_slot) {
        state.remove_items(quantity);
    }

    // 4. Deduct energy from initiator (using segment power buffers)
    if !deduct_energy_with_segments(initiator_id, energy_cost, stations, segments) {
        // Rollback: add items back to supplier, clear reservations
        if let Some(state) = stations.slot_state_mut(supplier_id, source_slot) {
            state.add_items(quantity);
        }
        if let Some(state) = stations.slot_state_mut(demander_id, dest_slot) {
            state.clear_incoming_reservation(quantity);
        }
        return false;
    }

    // 5. Dispatch drone from initiator
    if !stations.dispatch_drone(initiator_id) {
        // Rollback: refund energy, add items back, clear reservations
        refund_energy_with_segments(initiator_id, energy_cost, stations, segments);
        if let Some(state) = stations.slot_state_mut(supplier_id, source_slot) {
            state.add_items(quantity);
        }
        if let Some(state) = stations.slot_state_mut(demander_id, dest_slot) {
            state.clear_incoming_reservation(quantity);
        }
        return false;
    }

    // 6. Calculate travel time and arrival tick
    let travel_ticks = stations.travel_ticks(supplier_id, demander_id);
    let arrival_tick = current_tick.wrapping_add(travel_ticks);

    // 7. Create flight record
    flights.start_flight(
        to_global(initiator_id), // owner (drone returns here)
        to_global(supplier_id),
        to_global(demander_id),
        item_type,
        quantity,
        source_slot,
        dest_slot,
        arrival_tick,
        travel_ticks,
        network_id,
    );

    true
}

/// Processes arrived flights: delivers cargo, checks for backhaul, starts return journey.
pub fn process_arrived_flights(
    current_tick: Ticks,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
) {
    // Get flights that have arrived at their destination
    let arrived = flights.process_outbound_arrivals(current_tick);

    for flight_id in arrived {
        let Some(dest_global) = flights.to_station(flight_id) else {
            continue;
        };
        let Some(dest_slot) = flights.dest_slot(flight_id) else {
            continue;
        };
        let Some(quantity) = flights.quantity(flight_id) else {
            continue;
        };
        let Some(owner_global) = flights.owner_station(flight_id) else {
            continue;
        };

        // Convert GlobalStationId to StationId for use with world-level StationArrays
        let dest_station = from_global(dest_global);
        let owner_station = from_global(owner_global);

        // Deliver cargo to destination slot
        if let Some(state) = stations.slot_state_mut(dest_station, dest_slot) {
            state.add_items(quantity);
            state.clear_incoming_reservation(quantity);
        }

        // Check for backhaul opportunity
        if let Some((bh_item_type, bh_quantity, bh_source_slot, bh_dest_slot)) =
            find_backhaul_opportunity(dest_station, owner_station, stations)
        {
            // Reserve and remove items at current location
            if let Some(state) = stations.slot_state_mut(dest_station, bh_source_slot) {
                state.reserve_outgoing(bh_quantity);
                state.remove_items(bh_quantity);
            }

            // Reserve space at owner station
            if let Some(state) = stations.slot_state_mut(owner_station, bh_dest_slot) {
                state.reserve_incoming(bh_quantity);
            }

            // Set backhaul cargo on flight
            flights.set_backhaul(flight_id, bh_item_type, bh_quantity, bh_dest_slot);
        }

        // Calculate return journey time
        let travel_ticks = stations.travel_ticks(dest_station, owner_station);
        let return_arrival = current_tick.wrapping_add(travel_ticks);

        // Transition flight to returning state
        flights.set_state(flight_id, DroneFlightState::Returning);
        flights.set_arrival_tick(flight_id, return_arrival);
    }
}

/// Processes completed return flights: delivers backhaul, returns drone to owner.
pub fn process_return_arrivals(
    current_tick: Ticks,
    stations: &mut StationArrays,
    flights: &mut FlightArrays,
) {
    let completed = flights.process_return_arrivals(current_tick);

    for flight in completed {
        // Convert GlobalStationId to StationId for use with world-level StationArrays
        let owner_station = from_global(flight.owner_station);

        // Deliver backhaul cargo if any
        if let Some(bh_dest_slot) = flight.backhaul_dest_slot
            && flight.backhaul_item_type.is_some()
            && let Some(state) = stations.slot_state_mut(owner_station, bh_dest_slot)
        {
            state.add_items(flight.backhaul_quantity);
            state.clear_incoming_reservation(flight.backhaul_quantity);
        }

        // Return drone to owner station
        stations.return_drone(owner_station);

        // Wake the owner station (drone returned)
        stations.wake(owner_station);

        // Complete the flight (free the slot)
        flights.complete_flight(flight.flight_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::station::{StationConfig, StationSlotConfig};
    use crate::logistics::RouterArrays;
    use crate::production::FactoryArrays;
    use crate::world::segment::Segment;
    use factory_types::{Coordinates, SegmentId};

    /// Creates test infrastructure: stations, flights, and segment with power buffers.
    fn setup_supplier_demander() -> (StationArrays, FlightArrays, Vec<Segment>) {
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander at origin - only 1 drone to simplify testing
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));

        // Bind station to segment and register as power consumer
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0].power_buffers_mut().add_station_consumer(
            None, // No power network in tests
            1000, id0,
        );
        stations.set_power_consumer_id(id0, consumer_id0);
        // Add energy directly to segment power buffer
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id0, 500);

        // Station 1: Supplier at (30, 40) - distance 50, push disabled
        let config1 = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)]) // push disabled
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));

        // Bind station to segment and register as power consumer
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id1, 500);

        // Add items to supplier
        if let Some(state) = stations.slot_state_mut(id1, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        (stations, FlightArrays::new(), segments)
    }

    #[test]
    fn pull_scheduling_creates_flight() {
        let (mut stations, mut flights, mut segments) = setup_supplier_demander();

        let trips = schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // Only 1 trip because demander has only 1 drone
        assert_eq!(trips, 1);
        assert_eq!(flights.active_count(), 1);

        // Demander should have no drones left
        assert_eq!(stations.available_drones(StationId(0)), 0);

        // Supplier should have items reserved/removed
        let state = stations
            .slot_state(StationId(1), factory_types::StationSlotId(0))
            .unwrap();
        assert!(state.item_count < 50);
    }

    #[test]
    fn push_scheduling_when_demander_has_no_drones() {
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander with NO drones
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(0) // No drones!
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id0);
        stations.set_power_consumer_id(id0, consumer_id0);

        // Station 1: Supplier with push enabled and only 1 drone
        let config1 = StationConfig::new(vec![StationSlotConfig::supply(1, 100, true)])
            .with_drones(1) // Only 1 drone
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id1, 500);
        if let Some(state) = stations.slot_state_mut(id1, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        let mut flights = FlightArrays::new();
        let trips = schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // Push should have created 1 trip from supplier
        assert_eq!(trips, 1);
        assert_eq!(flights.active_count(), 1);

        // Supplier should have dispatched its drone
        assert_eq!(stations.available_drones(StationId(1)), 0);
    }

    #[test]
    fn flight_arrival_and_delivery() {
        let (mut stations, mut flights, mut segments) = setup_supplier_demander();

        // Schedule a trip
        schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // Check initial demander state
        let demander_state = stations
            .slot_state(StationId(0), factory_types::StationSlotId(0))
            .unwrap();
        assert_eq!(demander_state.item_count, 0);
        assert!(demander_state.reserved_incoming > 0);

        // Fast forward to after arrival (travel time is 50/10 = 5 ticks)
        process_arrived_flights(10, &mut stations, &mut flights);

        // Demander should have received items
        let demander_state = stations
            .slot_state(StationId(0), factory_types::StationSlotId(0))
            .unwrap();
        assert!(demander_state.item_count > 0);
        assert_eq!(demander_state.reserved_incoming, 0);

        // Flight should be in Returning state
        let flight_id = factory_types::FlightId(0);
        assert!(matches!(
            flights.state(flight_id),
            Some(DroneFlightState::Returning)
        ));
    }

    #[test]
    fn drone_returns_to_owner() {
        let (mut stations, mut flights, mut segments) = setup_supplier_demander();

        // Initial drone count
        assert_eq!(stations.available_drones(StationId(0)), 1);

        // Schedule a trip (demander initiates)
        schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );
        assert_eq!(stations.available_drones(StationId(0)), 0);

        // Process arrival
        process_arrived_flights(10, &mut stations, &mut flights);

        // Process return (return time is another 5 ticks)
        process_return_arrivals(20, &mut stations, &mut flights);

        // Drone should be back
        assert_eq!(stations.available_drones(StationId(0)), 1);
        assert_eq!(flights.active_count(), 0);
    }

    #[test]
    fn no_trip_when_power_insufficient() {
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander at origin - no energy!
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(5)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id0);
        stations.set_power_consumer_id(id0, consumer_id0);
        // Don't add energy - station can't afford any trips!

        // Station 1: Supplier at (30, 40) - distance 50
        let config1 = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        if let Some(state) = stations.slot_state_mut(id1, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        let mut flights = FlightArrays::new();
        let trips = schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // No trips should be scheduled (demander has no energy)
        assert_eq!(trips, 0);
        assert_eq!(flights.active_count(), 0);
    }

    #[test]
    fn no_trip_when_no_matching_supplier() {
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander for item type 1
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(5)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id0);
        stations.set_power_consumer_id(id0, consumer_id0);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id0, 500);

        // Station 1: Supplier for item type 2 (different type!)
        let config1 = StationConfig::new(vec![StationSlotConfig::supply(2, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id1, 500);
        if let Some(state) = stations.slot_state_mut(id1, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        let mut flights = FlightArrays::new();
        let trips = schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // No trips - demander wants type 1, supplier has type 2
        assert_eq!(trips, 0);
    }

    #[test]
    fn backhaul_loads_cargo_on_return_push_mode() {
        // Backhaul only works in push mode: supplier sends drone to demander,
        // and on return, the drone can pick up cargo from the demander
        // to bring back to the supplier.
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander for type 1, AND supplier for type 2 (backhaul cargo)
        // No drones - relies on station 1 to push
        let config0 = StationConfig::new(vec![
            StationSlotConfig::demand(1, 100),
            StationSlotConfig::supply(2, 100, false), // Backhaul: will be picked up on return
        ])
        .with_drones(0) // No drones here
        .with_drone_speed(10.0)
        .with_energy_per_distance(1)
        .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id0);
        stations.set_power_consumer_id(id0, consumer_id0);

        // Station 1: Supplier for type 1 (primary cargo)
        // Has drones and push enabled to initiate trips
        // Demand slot for type 2 added AFTER initial scheduling to avoid pull interference
        let config1 = StationConfig::new(vec![
            StationSlotConfig::supply(1, 100, true), // push enabled!
            StationSlotConfig::demand(2, 100),       // Will receive backhaul cargo
        ])
        .with_drones(1)
        .with_drone_speed(10.0)
        .with_energy_per_distance(1)
        .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(30.0, 40.0), DroneNetworkId(0));
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id1, 500);

        // Add items: station 1 has type 1 to push
        // Don't add type 2 items to station 0 YET - add after scheduling to avoid pull
        if let Some(state) = stations.slot_state_mut(StationId(1), factory_types::StationSlotId(0))
        {
            state.item_count = 50; // Station 1 has type 1 to push
        }

        let mut flights = FlightArrays::new();

        // Schedule trips: station 1 pushes type 1 to station 0
        // Pull phase will find nothing because station 0's type 2 slot is empty
        schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );
        assert_eq!(flights.active_count(), 1, "Push should have created 1 trip");

        // NOW add type 2 items to station 0 for backhaul (after scheduling)
        if let Some(state) = stations.slot_state_mut(StationId(0), factory_types::StationSlotId(1))
        {
            state.item_count = 30; // Station 0 has type 2 for backhaul
        }

        // Check initial state: station 0 has 30 of type 2
        let initial_type2 = stations
            .slot_state(StationId(0), factory_types::StationSlotId(1))
            .unwrap()
            .item_count;
        assert_eq!(initial_type2, 30);

        // Process arrival at destination (station 0)
        // Drone delivers type 1 cargo to station 0
        // Then looks for backhaul: station 0 has supply of type 2, station 1 has demand for type 2
        // So backhaul should be loaded!
        process_arrived_flights(10, &mut stations, &mut flights);

        // Type 2 items should have been picked up from station 0
        let remaining_type2 = stations
            .slot_state(StationId(0), factory_types::StationSlotId(1))
            .unwrap()
            .item_count;
        assert!(
            remaining_type2 < initial_type2,
            "Backhaul cargo should have been picked up"
        );

        // The flight should be returning (with backhaul cargo)
        let flight_id = factory_types::FlightId(0);
        assert!(matches!(
            flights.state(flight_id),
            Some(DroneFlightState::Returning)
        ));

        // Process return to station 1
        process_return_arrivals(20, &mut stations, &mut flights);

        // Station 1 should have received backhaul items (type 2)
        let supplier_type2 = stations
            .slot_state(StationId(1), factory_types::StationSlotId(1))
            .unwrap()
            .item_count;
        assert!(
            supplier_type2 > 0,
            "Backhaul cargo should have been delivered to supplier"
        );

        // Drone should be back at station 1
        assert_eq!(stations.available_drones(StationId(1)), 1);
    }

    #[test]
    fn multiple_stations_prefer_closest() {
        let mut stations = StationArrays::new();

        // Create an empty segment for power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let mut segments = vec![segment];
        let segment_id = SegmentId(0);

        // Station 0: Demander at origin
        let config0 = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id0 = stations.add(config0, Coordinates::new(0.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id0, segment_id);
        let consumer_id0 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id0);
        stations.set_power_consumer_id(id0, consumer_id0);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id0, 500);

        // Station 1: Supplier FAR away at (100, 0) - distance 100
        let config1 = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id1 = stations.add(config1, Coordinates::new(100.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id1, segment_id);
        let consumer_id1 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id1);
        stations.set_power_consumer_id(id1, consumer_id1);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id1, 500);
        if let Some(state) = stations.slot_state_mut(id1, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        // Station 2: Supplier CLOSE at (10, 0) - distance 10
        let config2 = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let id2 = stations.add(config2, Coordinates::new(10.0, 0.0), DroneNetworkId(0));
        stations.bind_to_segment(id2, segment_id);
        let consumer_id2 = segments[0]
            .power_buffers_mut()
            .add_station_consumer(None, 1000, id2);
        stations.set_power_consumer_id(id2, consumer_id2);
        segments[0]
            .power_buffers_mut()
            .add_energy(consumer_id2, 500);
        if let Some(state) = stations.slot_state_mut(id2, factory_types::StationSlotId(0)) {
            state.item_count = 50;
        }

        let mut flights = FlightArrays::new();
        schedule_trips_for_network(
            DroneNetworkId(0),
            0,
            &mut stations,
            &mut flights,
            &mut segments,
        );

        // Should have picked the closer supplier (station 2)
        // Check that station 2's items were reserved/removed, not station 1's
        let state1 = stations
            .slot_state(StationId(1), factory_types::StationSlotId(0))
            .unwrap();
        let state2 = stations
            .slot_state(StationId(2), factory_types::StationSlotId(0))
            .unwrap();

        // Station 1 (far) should still have all items
        assert_eq!(state1.item_count, 50, "Far station should not be used");
        // Station 2 (close) should have fewer items
        assert!(state2.item_count < 50, "Close station should be used");
    }
}
