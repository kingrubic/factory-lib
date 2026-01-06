//! IPC message types for queue-based drone logistics.
//!
//! These messages enable parallel execution of segment processing and drone network routing
//! by decoupling communication through MPMC queues.

use factory_types::{
    Coordinates, DroneNetworkId, Energy, FlightId, GlobalStationId, ItemType, RequestId,
    StationSlotId, Ticks, TransportMode,
};

// =============================================================================
// Capacity Updates (Supplier → Network → All Segments)
// =============================================================================

/// Capacity update from a supplier station to the network.
///
/// Broadcast periodically (every N ticks) to advertise available items.
/// The network aggregates these and broadcasts to all segment supplier caches.
///
/// Includes station-level drone/energy info for PUSH scheduling.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CapacityUpdate {
    /// The supplier station broadcasting this capacity.
    pub supplier: GlobalStationId,
    /// Which slot at the station has this capacity.
    pub slot_id: StationSlotId,
    /// The type of item available.
    pub item_type: ItemType,
    /// Quantity available for pickup.
    pub available: u32,
    /// Supplier station's coordinates (for distance calculation).
    pub coordinates: Coordinates,
    /// Which drone network this supplier belongs to.
    pub network_id: DroneNetworkId,
    /// Tick when this update was generated.
    pub tick: Ticks,
    /// Whether this slot has push mode enabled.
    pub push_enabled: bool,
    /// Number of regular drones available at this station.
    pub available_drones: u16,
    /// Number of warp drones available at this station.
    pub available_warp_drones: u16,
    /// Energy available in this station's buffer (shared across all modes).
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

// =============================================================================
// Logistics Requests (Demander Segment → Network)
// =============================================================================

/// Logistics request from a demanding station to the network.
///
/// The segment has already:
/// - Pre-paid worst-case energy budget from the station's power buffer
/// - Dispatched a drone from the station's available fleet
///
/// Note: No target_supplier - the network does matching using its authoritative cache.
/// The network will refund excess energy after calculating actual trip distance.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LogisticsRequest {
    /// Unique identifier for tracking this request.
    pub request_id: RequestId,
    /// Which drone network this request targets.
    pub network_id: DroneNetworkId,
    /// The demanding station.
    pub demander: GlobalStationId,
    /// Which slot at the demander needs items.
    pub demander_slot: StationSlotId,
    /// Demander station's coordinates (for network to calculate distances).
    pub demander_coords: Coordinates,
    /// Type of item requested.
    pub item_type: ItemType,
    /// Quantity requested.
    pub quantity: u32,
    /// Maximum energy budget (worst-case prepaid by segment).
    /// Network will refund (budget - actual_cost) on fulfillment.
    pub energy_budget: Energy,
    /// Tick when this request was submitted.
    pub tick: Ticks,
    /// Energy cost per unit distance for this station's drones.
    pub energy_per_distance: Energy,
    /// Drone speed (distance units per tick) for this station.
    pub drone_speed: f32,
}

// =============================================================================
// Demand Requests (Demander Segment → Network) - NEW
// =============================================================================

/// Demand request from a station needing items.
///
/// Unlike `LogisticsRequest`, this does NOT imply drone dispatch.
/// The network decides who dispatches (demander for PULL, supplier for PUSH)
/// and notifies the appropriate segment via `DispatchNotification`.
///
/// Priority model:
/// 1. PULL: If demander has available drones, demander dispatches
/// 2. PUSH: If demander has no drones, push-enabled supplier dispatches
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DemandRequest {
    /// Unique identifier for tracking this request.
    pub request_id: RequestId,
    /// Which drone network this request targets.
    pub network_id: DroneNetworkId,
    /// The demanding station.
    pub demander: GlobalStationId,
    /// Which slot at the demander needs items.
    pub demander_slot: StationSlotId,
    /// Demander station's coordinates (for distance calculation).
    pub demander_coords: Coordinates,
    /// Type of item requested.
    pub item_type: ItemType,
    /// Quantity requested.
    pub quantity: u32,
    /// Minimum batch size threshold.
    pub min_batch: u32,
    /// Tick when this request was submitted.
    pub tick: Ticks,
    /// Whether demander has available regular drones.
    pub has_available_drone: bool,
    /// Whether demander has available warp drones.
    pub has_available_warp_drone: bool,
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
    /// Available energy in demander's power buffer.
    pub available_energy: Energy,
}

// =============================================================================
// Dispatch Notification (Network → Dispatcher Segment) - NEW
// =============================================================================

/// Network tells a segment to dispatch a drone.
///
/// Sent after the network successfully matches a demand to a supplier.
/// The dispatcher may be the demander (PULL) or supplier (PUSH).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DispatchNotification {
    /// The request this dispatch fulfills.
    pub request_id: RequestId,
    /// Which station should dispatch the drone.
    pub dispatcher: GlobalStationId,
    /// Exact energy cost for the round trip.
    pub energy_cost: Energy,
    /// The supplier station (pickup location).
    pub supplier: GlobalStationId,
    /// Which slot to pick up from.
    pub supplier_slot: StationSlotId,
    /// The demander station (delivery location).
    pub demander: GlobalStationId,
    /// Which slot to deliver to.
    pub demander_slot: StationSlotId,
    /// Type of item being transported.
    pub item_type: ItemType,
    /// Quantity being transported.
    pub quantity: u32,
    /// Tick when cargo will arrive at demander.
    pub arrival_tick: Ticks,
    /// Flight identifier for tracking.
    pub flight_id: FlightId,
    /// Drone speed for this trip.
    pub drone_speed: f32,
    /// Where the drone returns after delivery.
    pub drone_owner: GlobalStationId,
    /// Transport mode for this trip (Regular or Warp).
    pub transport_mode: TransportMode,
}

// =============================================================================
// Dispatch Failure (Dispatcher Segment → Network) - NEW
// =============================================================================

/// Segment reports it cannot execute a dispatch.
///
/// Sent when a segment receives a `DispatchNotification` but cannot dispatch
/// (no drone available or insufficient energy). Network will re-schedule.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DispatchFailure {
    /// The request that failed to dispatch.
    pub request_id: RequestId,
    /// Why the dispatch failed.
    pub reason: DispatchFailureReason,
}

/// Reasons why a dispatch might fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchFailureReason {
    /// Station has no drones available.
    NoDroneAvailable,
    /// Station has insufficient energy in buffer.
    InsufficientEnergy,
}

// =============================================================================
// Logistics Responses (Network → Demander Segment)
// =============================================================================

/// Response from the network to a logistics request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LogisticsResponse {
    /// Request was fulfilled - drone is in flight.
    Fulfilled {
        /// The request that was fulfilled.
        request_id: RequestId,
        /// The supplier station that will provide items.
        supplier: GlobalStationId,
        /// Which slot at the supplier to pick up from.
        supplier_slot: StationSlotId,
        /// Quantity that will be delivered.
        quantity: u32,
        /// Tick when cargo will arrive at demander.
        arrival_tick: Ticks,
        /// Flight identifier for tracking.
        flight_id: FlightId,
        /// Actual energy cost for this trip.
        /// Segment should refund (energy_budget - energy_used) to the station.
        energy_used: Energy,
    },
    /// Request was rejected - energy will be refunded.
    Rejected {
        /// The request that was rejected.
        request_id: RequestId,
        /// Reason for rejection.
        reason: RejectionReason,
        /// Energy to refund to the station's buffer.
        energy_refund: Energy,
    },
}

/// Reasons why a logistics request might be rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionReason {
    /// The target supplier no longer has the requested items.
    SupplierEmpty,
    /// The target supplier doesn't exist or isn't accessible.
    SupplierNotFound,
    /// The supplier's slot is no longer in supply mode.
    SlotModeChanged,
    /// The request targeted a different network than expected.
    NetworkMismatch,
    /// Stale request (too old to process).
    RequestExpired,
}

// =============================================================================
// Cargo Pickup (Network → Supplier Segment)
// =============================================================================

/// Cargo pickup notification when a flight is scheduled.
///
/// This is sent immediately when the network creates a flight to reserve items
/// from the supplier. The supplier segment should decrement its inventory.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CargoPickup {
    /// The supplier station to pick up from.
    pub supplier: GlobalStationId,
    /// Which slot to pick up from.
    pub slot_id: StationSlotId,
    /// Type of item being picked up.
    pub item_type: ItemType,
    /// Quantity being picked up.
    pub quantity: u32,
}

// =============================================================================
// Cargo Delivery (Network → Destination Segment)
// =============================================================================

/// Cargo delivery notification when a drone arrives at its destination.
///
/// This is separate from `LogisticsResponse::Fulfilled` because:
/// - Fulfilled is immediate acknowledgment (prevents re-submission)
/// - CargoDelivery is actual arrival after flight time (triggers item addition)
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CargoDelivery {
    /// The destination station receiving cargo.
    pub dest_station: GlobalStationId,
    /// Which slot receives the items.
    pub dest_slot: StationSlotId,
    /// Type of item being delivered.
    pub item_type: ItemType,
    /// Quantity being delivered.
    pub quantity: u32,
}

// =============================================================================
// Drone Return (Network → Owner Segment)
// =============================================================================

/// Notification that a drone has returned to its owner station.
///
/// Separate from cargo delivery because drones return to their owner,
/// which may be different from the cargo destination.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DroneReturn {
    /// The station that owns this drone.
    pub owner_station: GlobalStationId,
    /// Transport mode of the returning drone (Regular or Warp).
    pub transport_mode: TransportMode,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{SegmentId, SegmentLocalStationId};

    #[test]
    fn capacity_update_creation() {
        let update = CapacityUpdate {
            supplier: GlobalStationId {
                segment_id: SegmentId(0),
                local_id: SegmentLocalStationId(1),
            },
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 100,
            coordinates: Coordinates::new(10.0, 20.0),
            network_id: DroneNetworkId(0),
            tick: 1000,
            push_enabled: true,
            available_drones: 5,
            available_warp_drones: 2,
            available_energy: 1000,
            drone_speed: 10.0,
            warp_drone_speed: 5.0,
            energy_per_distance: 2,
            warp_energy_cost: 100,
            warp_travel_ticks: 10,
        };

        assert_eq!(update.item_type, 42);
        assert_eq!(update.available, 100);
        assert!(update.push_enabled);
        assert_eq!(update.available_drones, 5);
        assert_eq!(update.available_warp_drones, 2);
    }

    #[test]
    fn logistics_request_creation() {
        let request = LogisticsRequest {
            request_id: RequestId(1),
            network_id: DroneNetworkId(0),
            demander: GlobalStationId {
                segment_id: SegmentId(0),
                local_id: SegmentLocalStationId(0),
            },
            demander_slot: StationSlotId(0),
            demander_coords: Coordinates::new(5.0, 10.0),
            item_type: 42,
            quantity: 10,
            energy_budget: 500,
            tick: 1000,
            energy_per_distance: 1,
            drone_speed: 10.0,
        };

        assert_eq!(request.quantity, 10);
        assert_eq!(request.energy_budget, 500);
    }

    #[test]
    fn logistics_response_fulfilled() {
        let response = LogisticsResponse::Fulfilled {
            request_id: RequestId(1),
            supplier: GlobalStationId {
                segment_id: SegmentId(1),
                local_id: SegmentLocalStationId(0),
            },
            supplier_slot: StationSlotId(0),
            quantity: 10,
            arrival_tick: 1050,
            flight_id: FlightId(0),
            energy_used: 300,
        };

        if let LogisticsResponse::Fulfilled {
            arrival_tick,
            energy_used,
            ..
        } = response
        {
            assert_eq!(arrival_tick, 1050);
            assert_eq!(energy_used, 300);
        } else {
            panic!("Expected Fulfilled variant");
        }
    }

    #[test]
    fn logistics_response_rejected() {
        let response = LogisticsResponse::Rejected {
            request_id: RequestId(1),
            reason: RejectionReason::SupplierEmpty,
            energy_refund: 500,
        };

        if let LogisticsResponse::Rejected {
            reason,
            energy_refund,
            ..
        } = response
        {
            assert_eq!(reason, RejectionReason::SupplierEmpty);
            assert_eq!(energy_refund, 500);
        } else {
            panic!("Expected Rejected variant");
        }
    }
}
