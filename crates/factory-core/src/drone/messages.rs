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
// Phase 1.6 — Per-flight broadcast wire surface
// =============================================================================

/// Direction of cargo flow on a flight, distinct from [`TransportMode`]
/// (which is `Local` / `Global` and parameterises energy cost / range).
///
/// * `Push` — supplier dispatches; cargo flows src → dst. Drone owner is
///   the supplier; pickup happens at src, delivery at dst.
/// * `Pull` — demander dispatches; cargo flows dst → src. Drone owner is
///   the demander; pickup happens at dst, delivery at src.
///
/// In both modes the **owner** is `src` and the drone returns to `src`
/// after the round trip — `Push` vs `Pull` selects which endpoint is
/// the dispatcher and where cargo is picked up vs delivered.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Archive, RkyvDeserialize, RkyvSerialize,
)]
pub enum FlightDirection {
    /// Supplier-dispatched, cargo src → dst.
    #[default]
    Push,
    /// Demander-dispatched, cargo dst → src.
    Pull,
}

/// How a [`DemandExpired`] cancellation was resolved on the server.
///
/// This is the **wire-format** disposition — distinct from
/// [`crate::drone::FlightCleanupDisposition`], which describes how a
/// flight cleanup pass resolved an in-flight drone (subset of variants
/// here). Phase 1.6 carries the wire-format disposition on
/// [`DemandExpired`] so per-segment apply-time logic can branch on the
/// same enum the server emitted, including the pre-dispatch /
/// age-based-expiry case which has no flight to clean up.
///
/// Disposition matrix (from `docs/claude/drone-subsystem.md` §"Phase
/// 1.6 (Path B)"):
///
/// | Variant | When emitted | `new_return_tick` | Apply effects |
/// |---|---|---|---|
/// | `OwnerKilledOutbound` | Owner=src removed during Outbound | `None` | Drop all queued events for `flight_id`; clear demander `pending_request`; mark `active_flights` Cancelled |
/// | `OwnerKilledReturning` | Owner=src removed during Returning | `None` | Drop queued Return event for `flight_id`; mark `active_flights` DeliveryComplete (cargo already delivered; no demander reservation release) |
/// | `Converted` | Other endpoint removed during Outbound | `Some(new_tick)` | Drop queued Pickup/Delivery for `flight_id`; clear demander `pending_request`; re-queue Return at `new_tick`; mark `active_flights` ConvertedReturning |
/// | `AgedOut` | `pending_demands` aged past expiry without being scheduled | `None` | Clear demander `pending_request`; no flight ever existed |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum FlightDisposition {
    /// Owner=src station removed while flight was Outbound. Cargo lost,
    /// demander reservation must be released.
    OwnerKilledOutbound,
    /// Owner=src station removed while flight was Returning. Cargo
    /// already delivered; no demander reservation to release.
    OwnerKilledReturning,
    /// Non-owner endpoint removed mid-Outbound. Flight converts to
    /// Returning and the drone goes home empty; demander reservation
    /// released and a new Return event re-queued at `new_return_tick`.
    Converted,
    /// `pending_demands` aged past the network's expiry threshold
    /// without being matched. No flight was ever dispatched, so no
    /// flight-side cleanup is needed; `flight_id` is
    /// [`FlightId::NONE`] for this disposition.
    AgedOut,
}

/// Single source of truth on the wire for a drone flight — Phase 1.6
/// (Path B) consolidation of `DispatchNotification` + `CargoPickup` +
/// `CargoDelivery` + `DroneReturn` into one broadcast-per-flight
/// payload. Recipients with subscriptions to either `src.world` or
/// `dst.world` derive per-segment effects locally via
/// `enqueue_flight_events` + per-tick `drain_drone_events_at`.
///
/// Carries every tick the flight touches a segment so a destination-
/// only client (subscribed to `dst.world` but not `src.world`) can
/// schedule the dst-side delivery without needing the source-segment
/// view. Same FlightInfo is consumed by the server's own segments —
/// the server does not double-emit the legacy narrow kinds to its own
/// queues.
///
/// Inserted into [`crate::world::Universe::active_flights`] on
/// receipt; auto-cleaned past `return_tick + small_margin` by the
/// universe's per-tick maintenance pass. Status mutates on
/// [`DemandExpired`] arrival.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FlightInfo {
    /// Network-local flight identifier — uniquely names this flight
    /// within the originating drone network. Pair with `network_id`
    /// for a globally unique key on the receiving side.
    pub flight_id: FlightId,
    /// The demand this flight is fulfilling.
    pub request_id: RequestId,
    /// Network the flight belongs to. Combined with `flight_id` for
    /// the [`crate::world::Universe::active_flights`] composite key.
    pub network_id: DroneNetworkId,
    /// Owner endpoint — the drone lives here when not in flight, and
    /// returns here at `return_tick`.
    pub src: StationRef,
    /// The other endpoint of the flight.
    pub dst: StationRef,
    /// Cargo flow direction: `Push` (cargo src→dst) or `Pull` (cargo
    /// dst→src). See [`FlightDirection`].
    pub direction: FlightDirection,
    /// Local vs Global drone (energy cost / range parameter).
    pub transport_mode: TransportMode,
    pub item_type: ItemType,
    pub quantity: u16,
    /// Slot at `src` involved in the cargo move (supplier slot for
    /// Push, demander slot for Pull).
    pub src_slot: StationSlotId,
    /// Slot at `dst` involved in the cargo move (demander slot for
    /// Push, supplier slot for Pull).
    pub dst_slot: StationSlotId,
    /// Cached coordinate of the src station for renderer interpolation.
    pub src_pos: GlobalPosition,
    /// Cached coordinate of the dst station for renderer interpolation.
    pub dst_pos: GlobalPosition,
    /// Total round-trip energy cost; consumed at dispatch time.
    pub energy_cost: CompactEnergy,
    /// Tick at which the drone leaves `src`. Equal to `T_decide +
    /// drone_apply_delay`; minimum 1 tick after the scheduling tick to
    /// give every segment's pre-phase a chance to drain the event.
    pub dispatch_tick: Ticks,
    /// Tick at which the drone reaches `dst`.
    pub dst_arrival_tick: Ticks,
    /// Tick at which the drone arrives back at `src`.
    pub return_tick: Ticks,
}

/// Internal per-segment apply-queue tag — describes which side-effect
/// a queued [`FlightInfo`] entry should apply at its scheduled tick.
///
/// Not a wire-format message on its own; the `(DroneEventKind,
/// FlightInfo)` tuple lives in [`crate::drone::SegmentDroneState`]'s
/// drone-apply queue and is drained during the segment pre-phase. The
/// derive set includes rkyv archive so the queue can be snapshotted
/// alongside the rest of segment state.
///
/// Effect summary (mode-aware via `flight.direction`):
///
/// | Kind | Owner segment (==src) action | Other segment (==dst) action |
/// |---|---|---|
/// | `Dispatch` | Decrement available drones at `flight.src`; deduct `flight.energy_cost` | n/a — never queued on dst |
/// | `Pickup` | (Push) decrement supplier slot at `src_slot` | (Pull) decrement supplier slot at `dst_slot` |
/// | `Delivery` | (Pull) increment demander slot at `src_slot`; clear pending_request | (Push) increment demander slot at `dst_slot`; clear pending_request |
/// | `Return` | Increment available drones at `flight.src` | n/a — never queued on dst |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum DroneEventKind {
    /// Drone leaves `src`: drone count decrement + energy consume.
    Dispatch,
    /// Cargo picked up from the source slot of the cargo flow.
    Pickup,
    /// Cargo delivered to the destination slot of the cargo flow.
    Delivery,
    /// Drone arrives back at `src`: drone count increment.
    Return,
}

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
    /// The flight this cancellation refers to. [`FlightId::NONE`] for
    /// [`FlightDisposition::AgedOut`] — that disposition fires before
    /// any flight is allocated. Carried so the per-segment apply path
    /// can drop queued events keyed by `flight_id` without a
    /// per-disposition branch.
    pub flight_id: FlightId,
    /// Which kind of cancellation this is. Drives the apply-time
    /// branch (drop-all vs drop-pickup-only-and-requeue-return vs
    /// pre-dispatch reservation release). See
    /// [`FlightDisposition`].
    pub disposition: FlightDisposition,
    /// Tick at which the apply path runs. Server emits at
    /// `T_decide + drone_apply_delay` so all clients have time to
    /// receive and schedule before the per-segment pre-phase drains
    /// the event.
    pub apply_at_tick: Ticks,
    /// New return tick for [`FlightDisposition::Converted`] — the
    /// converted flight's drone goes home empty along the original
    /// owner-→destination travel time, so the existing Return event
    /// is re-queued at this tick. `None` for every other disposition.
    pub new_return_tick: Option<Ticks>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FlightId, SegmentId, StationId};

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

    /// Phase 1.6D — wire round-trip for `FlightInfo`. Catches
    /// schema-shape regressions when fields are added or reordered.
    #[test]
    fn flight_info_round_trip() {
        let flight = FlightInfo {
            flight_id: FlightId(7),
            request_id: RequestId::from_segment(SegmentId::new(2, 0), 11),
            network_id: DroneNetworkId(3),
            src: StationRef {
                segment: SegmentId::new(0, 0),
                local: StationId::new(1),
            },
            dst: StationRef {
                segment: SegmentId::new(1, 0),
                local: StationId::new(2),
            },
            direction: FlightDirection::Pull,
            transport_mode: TransportMode::Global,
            item_type: 17,
            quantity: 25,
            src_slot: StationSlotId(0),
            dst_slot: StationSlotId(1),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(50, 0),
            energy_cost: 333,
            dispatch_tick: 100,
            dst_arrival_tick: 135,
            return_tick: 170,
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&flight)
            .expect("FlightInfo rkyv serialization should succeed");
        let rt: FlightInfo = rkyv::from_bytes::<FlightInfo, rkyv::rancor::Error>(&bytes)
            .expect("FlightInfo rkyv round-trip should succeed");
        assert_eq!(flight, rt);
    }

    /// Phase 1.6D — wire round-trip for the extended `DemandExpired`,
    /// covering `Some(new_return_tick)` (Converted) and the
    /// `flight_id == NONE` AgedOut sentinel path.
    #[test]
    fn demand_expired_round_trip_converted_and_aged_out() {
        let converted = DemandExpired {
            request_id: RequestId::from_segment(SegmentId::new(0, 0), 1),
            network_id: DroneNetworkId(0),
            flight_id: FlightId(42),
            disposition: FlightDisposition::Converted,
            apply_at_tick: 200,
            new_return_tick: Some(250),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&converted)
            .expect("DemandExpired rkyv serialization should succeed");
        let rt: DemandExpired = rkyv::from_bytes::<DemandExpired, rkyv::rancor::Error>(&bytes)
            .expect("DemandExpired rkyv round-trip should succeed");
        assert_eq!(converted, rt);

        let aged_out = DemandExpired {
            request_id: RequestId::from_segment(SegmentId::new(0, 0), 2),
            network_id: DroneNetworkId(0),
            flight_id: FlightId::NONE,
            disposition: FlightDisposition::AgedOut,
            apply_at_tick: 300,
            new_return_tick: None,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&aged_out)
            .expect("DemandExpired (AgedOut) rkyv serialization should succeed");
        let rt: DemandExpired = rkyv::from_bytes::<DemandExpired, rkyv::rancor::Error>(&bytes)
            .expect("DemandExpired (AgedOut) rkyv round-trip should succeed");
        assert_eq!(aged_out, rt);
        assert!(rt.flight_id.is_none());
    }
}
