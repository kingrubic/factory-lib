//! IPC message types for queue-based drone logistics.
//!
//! These messages enable parallel execution of segment processing and drone network routing
//! by decoupling communication through MPMC queues.

use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, GlobalPosition, ItemType, RequestId, StationRef,
    StationSlotId, Ticks, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

// =============================================================================
// Capacity Updates (Supplier → Network → All Segments)
// =============================================================================

/// Capacity update from a supplier station to the network.
///
/// Broadcast periodically (every N ticks) to advertise available items.
/// The network aggregates these and broadcasts to all segment supplier caches.
///
/// Includes station-level drone/energy info for PUSH scheduling.
/// Cost parameters (energy per distance) are per-network via
/// `TransportCostConfig`, not per-station.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CapacityUpdate {
    /// The supplier station broadcasting this capacity.
    pub supplier: StationRef,
    /// Which slot at the station has this capacity.
    pub slot_id: StationSlotId,
    /// The type of item available.
    pub item_type: ItemType,
    /// Quantity available for pickup.
    pub available: u16,
    /// Supplier station's coordinates (for distance calculation).
    pub coordinates: GlobalPosition,
    /// Which drone network this supplier belongs to.
    pub network_id: DroneNetworkId,
    /// Tick when this update was generated.
    pub tick: Ticks,
    /// Whether this slot has push mode enabled.
    pub push_enabled: bool,
    /// Number of local drones available at this station.
    pub available_local_drones: u16,
    /// Number of global drones available at this station.
    pub available_global_drones: u16,
    /// Energy available in this station's buffer (shared across all modes).
    pub available_energy: CompactEnergy,
}

// =============================================================================
// Demand Requests (Demander Segment → Network)
// =============================================================================

/// Demand request from a station needing items.
///
/// This does NOT imply drone dispatch - it's a declaration of need.
/// The network decides who dispatches (demander for PULL, supplier for PUSH)
/// and notifies the appropriate segment via `DispatchNotification`.
///
/// Cost parameters (energy per distance) are per-network via
/// `TransportCostConfig`, not per-station.
///
/// Priority model:
/// 1. PULL: If demander has available drones, demander dispatches
/// 2. PUSH: If demander has no drones, push-enabled supplier dispatches
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DemandRequest {
    /// Unique identifier for tracking this request.
    pub request_id: RequestId,
    /// Which drone network this request targets.
    pub network_id: DroneNetworkId,
    /// The demanding station.
    pub demander: StationRef,
    /// Which slot at the demander needs items.
    pub demander_slot: StationSlotId,
    /// Demander station's coordinates (for distance calculation).
    pub demander_coords: GlobalPosition,
    /// Type of item requested.
    pub item_type: ItemType,
    /// Quantity requested.
    pub quantity: u16,
    /// Minimum batch size threshold.
    pub min_batch: u16,
    /// Tick when this request was submitted.
    pub tick: Ticks,
    /// Whether demander has available local drones.
    pub has_available_local_drone: bool,
    /// Whether demander has available global drones.
    pub has_available_global_drone: bool,
    /// Available energy in demander's power buffer.
    pub available_energy: CompactEnergy,
}

// =============================================================================
// Dispatch Notification (Network → Dispatcher Segment) - NEW
// =============================================================================

/// Network tells a segment to dispatch a drone.
///
/// Sent after the network successfully matches a demand to a supplier.
/// The dispatcher may be the demander (PULL) or supplier (PUSH).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DispatchNotification {
    /// The request this dispatch fulfills.
    pub request_id: RequestId,
    /// Which station should dispatch the drone.
    pub dispatcher: StationRef,
    /// Exact energy cost for the round trip.
    pub energy_cost: CompactEnergy,
    /// The supplier station (pickup location).
    pub supplier: StationRef,
    /// Which slot to pick up from.
    pub supplier_slot: StationSlotId,
    /// The demander station (delivery location).
    pub demander: StationRef,
    /// Which slot to deliver to.
    pub demander_slot: StationSlotId,
    /// Type of item being transported.
    pub item_type: ItemType,
    /// Quantity being transported.
    pub quantity: u16,
    /// Tick when cargo will arrive at demander.
    pub arrival_tick: Ticks,
    /// Flight identifier for tracking.
    pub flight_id: FlightId,
    /// Where the drone returns after delivery.
    pub drone_owner: StationRef,
    /// Transport mode for this trip (Local or Global).
    pub transport_mode: TransportMode,
}

// =============================================================================
// Dispatch Failure (Dispatcher Segment → Network) - NEW
// =============================================================================

/// Segment reports it cannot execute a dispatch.
///
/// Sent when a segment receives a `DispatchNotification` but cannot dispatch
/// (no drone available or insufficient energy). Network will re-schedule.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DispatchFailure {
    /// The request that failed to dispatch.
    pub request_id: RequestId,
    /// Which drone network this failure belongs to.
    pub network_id: DroneNetworkId,
    /// Why the dispatch failed.
    pub reason: DispatchFailureReason,
}

/// Reasons why a dispatch might fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum DispatchFailureReason {
    /// Station has no drones available.
    NoDroneAvailable,
    /// Station has insufficient energy in buffer.
    InsufficientEnergy,
}

// =============================================================================
// Demand Expired (Network → Demander Segment)
// =============================================================================

/// Network informs a demander segment that a `DemandRequest` has been
/// dropped from `pending_demands` without being scheduled.
///
/// Emitted when a request has aged past the network's expiry threshold
/// without any supplier being matched (typically: supplier slot empty,
/// supplier offline, or item unavailable on the network). The originating
/// segment uses this to drop its `pending_requests` entry and release the
/// slot's incoming reservation so the station can re-issue when items can
/// flow again.
///
/// This is the network → segment counterpart to the segment-side timeout
/// sweep in `mod.rs`, and is the primary cancellation path. The segment's
/// own timeout sweep (`DEMAND_REQUEST_TIMEOUT`) is a strictly later safety
/// net for true pipeline message loss.
///
/// Unlike `CargoDelivery` / `CargoPickup` / `DroneReturn` /
/// `DispatchNotification`, this message intentionally carries no
/// `StationRef`: a `RequestId` is uniquely identifying on its own, and the
/// orchestrator's `expire_old_demands` already buckets each entry by the
/// originating `SegmentId` (read from `pending_demands[id].demander.segment`)
/// before pushing to that segment's queue. Consequently
/// `drain_incoming_demand_expirations` does not need the defensive
/// "drop messages routed to the wrong segment" filter that its peers run.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DemandExpired {
    /// The request that was dropped without dispatch.
    pub request_id: RequestId,
    /// Drone network the request was submitted to.
    pub network_id: DroneNetworkId,
}

// =============================================================================
// Cargo Pickup (Network → Supplier Segment)
// =============================================================================

/// Cargo pickup notification when a flight is scheduled.
///
/// This is sent immediately when the network creates a flight to reserve items
/// from the supplier. The supplier segment should decrement its inventory.
///
/// `request_id` is the demand the pickup fulfills. The supplier-side action is
/// not keyed off the request (the slot decrement only needs `slot_id` and
/// `quantity`), but the field is carried so wire-ingest pending-request
/// revalidation can run against the originating segment's pending set
/// uniformly across all 5 drone-output message types — see
/// `docs/claude/drone-subsystem.md` §6.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CargoPickup {
    /// The request this pickup fulfills (for wire-ingest revalidation).
    pub request_id: RequestId,
    /// The supplier station to pick up from.
    pub supplier: StationRef,
    /// Which slot to pick up from.
    pub slot_id: StationSlotId,
    /// Type of item being picked up.
    pub item_type: ItemType,
    /// Quantity being picked up.
    pub quantity: u16,
}

// =============================================================================
// Cargo Delivery (Network → Destination Segment)
// =============================================================================

/// Cargo delivery notification when a drone arrives at its destination.
///
/// This is separate from `DispatchNotification` because:
/// - DispatchNotification is immediate scheduling (drone starts flying)
/// - CargoDelivery is actual arrival after flight time (triggers item addition)
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CargoDelivery {
    /// The request this delivery fulfills (for matching pending requests).
    pub request_id: RequestId,
    /// The destination station receiving cargo.
    pub dest_station: StationRef,
    /// Which slot receives the items.
    pub dest_slot: StationSlotId,
    /// Type of item being delivered.
    pub item_type: ItemType,
    /// Quantity being delivered.
    pub quantity: u16,
}

// =============================================================================
// Drone Return (Network → Owner Segment)
// =============================================================================

/// Notification that a drone has returned to its owner station.
///
/// Separate from cargo delivery because drones return to their owner,
/// which may be different from the cargo destination.
///
/// `request_id` is the demand whose flight produced this return. The
/// owner-side action is not keyed off the request (the available-drone
/// increment only needs `owner_station` and `transport_mode`), but the
/// field is carried so wire-ingest pending-request revalidation can
/// run against pending state uniformly across all 5 drone-output
/// message types — see `docs/claude/drone-subsystem.md` §6.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DroneReturn {
    /// The request whose flight this return concludes (for wire-ingest revalidation).
    pub request_id: RequestId,
    /// The station that owns this drone.
    pub owner_station: StationRef,
    /// Transport mode of the returning drone (Local or Global).
    pub transport_mode: TransportMode,
}

// =============================================================================
// Request Cancellation (Server → All blast-radius Segments)
// =============================================================================

/// Server-emitted notification that a drone request has been cancelled.
///
/// Fired from server-side cancellation paths (today: station-removal
/// cleanup; future: explicit cancel API, network removal). The
/// recipient client records the `request_id` in its
/// `SimState.cancelled_requests` set so any subsequent wire message
/// referencing it (CargoPickup, CargoDelivery, DroneReturn,
/// DispatchNotification, DemandExpired) is dropped at wire ingest by
/// the pending-request revalidation check.
///
/// Routed by *blast radius*: for an in-flight cancellation (flight
/// existed at cancel time), one envelope is emitted per segment in
/// `{owner, from, to}` so each segment that could receive a stale
/// follow-up event learns about the cancellation. For pre-dispatch
/// cancellation (no flight yet), only the demander's segment receives
/// it — that's the only segment the cancelled request could ever
/// have wire events for. Deduped within a single tick so a flight
/// with `owner == from == to` (same segment) only produces one
/// envelope.
///
/// The client's cancellation set replaces the local-demander
/// `pending_requests` lookup that defense-2 used pre-Option-1, which
/// closed the partial-world gap (where a non-local demander left the
/// check best-effort). With wire-broadcast cancellations the check
/// works regardless of which world the demander lives in. See
/// `docs/claude/drone-subsystem.md` §6.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct RequestCancelled {
    /// The request whose lifecycle has been cut short. Recipient
    /// adds this to its `cancelled_requests` set; any subsequent
    /// wire message carrying the same `request_id` is dropped.
    pub request_id: RequestId,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{SegmentId, StationId};

    #[test]
    fn capacity_update_creation() {
        let update = CapacityUpdate {
            supplier: StationRef {
                segment: SegmentId::new(0, 0),
                local: StationId::new(1),
            },
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 100,
            coordinates: GlobalPosition::at_origin(10, 20),
            network_id: DroneNetworkId(0),
            tick: 1000,
            push_enabled: true,
            available_local_drones: 5,
            available_global_drones: 2,
            available_energy: 1000,
        };

        assert_eq!(update.item_type, 42);
        assert_eq!(update.available, 100);
        assert!(update.push_enabled);
        assert_eq!(update.available_local_drones, 5);
        assert_eq!(update.available_global_drones, 2);
    }
}
