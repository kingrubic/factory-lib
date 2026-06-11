//! IPC message types for queue-based drone logistics.
//!
//! These messages enable parallel execution of segment processing and drone network routing
//! by decoupling communication through MPMC queues.

use crate::GlobalPosition;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, RequestId, SegmentId, StationId, StationRef,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum FlightDirection {
    /// Supplier-dispatched, cargo src → dst.
    Push,
    /// Demander-dispatched, cargo dst → src.
    Pull,
}

/// How a [`DemandExpired`] cancellation was resolved on the server.
///
/// This is the **wire-format** disposition — distinct from
/// `FlightCleanupDisposition`, which describes how a
/// flight cleanup pass resolved an in-flight drone (subset of variants
/// here). Phase 1.6 carries the wire-format disposition on
/// [`DemandExpired`] so per-segment apply-time logic can branch on the
/// same enum the server emitted, including the pre-dispatch /
/// age-based-expiry case which has no flight to clean up.
///
/// Disposition matrix (from `docs/claude/drone-subsystem.md` §"Phase
/// 1.6 (Path B)"; post-Phase-7b the sweep mask vocab is substrate-
/// only `{EnergyWithdraw, Withdraw, Deposit}` + parallel spatial
/// `{Dispatch, Return}` — see
/// `factory_spatial::sim::cancel_sweep_kinds` for the full
/// disposition→mask table):
///
/// | Variant | When emitted | Apply effects |
/// |---|---|---|
/// | `OwnerKilledOutbound` | Owner=src removed during Outbound | Drop all queued substrate effects (`EnergyWithdraw` + `Withdraw` + `Deposit`) + spatial scheduler events (`Dispatch` + `Return`) for `flight_id`; clear demander `pending_request`; mark `active_flights` Cancelled |
/// | `OwnerKilledReturning` | Owner=src removed during Returning | Drop queued spatial `Return` event for `flight_id` (substrate side has no `Return` post-7b); mark `active_flights` DeliveryComplete (cargo already delivered; no demander reservation release) |
/// | `Converted { new_return_tick }` | Other endpoint removed during Outbound | Drop queued substrate cargo effects (`Withdraw` + `Deposit`) + spatial `Return` for `flight_id`; clear demander `pending_request`; re-queue spatial `Return` at `new_return_tick`; mark `active_flights` ConvertedReturning |
/// | `AgedOut` | `pending_demands` aged past expiry without being scheduled | Clear demander `pending_request`; no flight ever existed |
///
/// `Converted` carries `new_return_tick` as a payload field so the
/// invariant "Converted requires a re-queue tick" is enforced by the
/// type system — it's impossible to construct a `Converted` without
/// the tick. Other variants are unit-only.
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
    Converted {
        /// Tick at which the empty drone arrives home at the owner.
        new_return_tick: Ticks,
    },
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
/// `dst.world` derive per-segment effects locally via the
/// `SpatialSim::enqueue_outputs` bucketing path (formerly
/// `enqueue_flight_events` per-flight; per-tick `drain_effects_at`
/// on the substrate side, `drain_scheduler_events_at` on the spatial
/// side).
///
/// Carries every tick the flight touches a segment so a destination-
/// only client (subscribed to `dst.world` but not `src.world`) can
/// schedule the dst-side delivery without needing the source-segment
/// view. Same FlightInfo is consumed by the server's own segments —
/// the server does not double-emit the legacy narrow kinds to its own
/// queues.
///
/// Inserted into `Universe::active_flights` on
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
    /// the `Universe::active_flights` composite key.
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

// `DroneEventKind` (the legacy per-segment apply-queue tag) was removed
// in Step 1 of the factory-spatial extraction: the apply queue is now
// the generic [`crate::drone::EnqueuedEffect`] (a [`crate::drone::CoreEffect`]
// + [`crate::drone::EffectKind`] tag + correlation), with no inlined
// `FlightInfo`. The flight → per-effect resolution lives in
// `crate::world` (`core_effect_for`); the per-variant effect summary is
// documented on [`crate::drone::CoreEffect`].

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
/// and emits a `FlightInfo` for matched demands.
///
/// Cost parameters (energy per distance) are per-network via
/// `TransportCostConfig`, not per-station.
///
/// Priority model:
/// 1. PULL: If demander has available drones, demander dispatches
/// 2. PUSH: If demander has no drones, push-enabled supplier dispatches
///
/// `available_local_drones` / `available_global_drones` carry the
/// demander's actual drone count so the network's `schedule_pull_trips`
/// can reserve drones across multiple matched demands from the same
/// demander in a single scheduling pass — preventing the over-scheduling
/// race that the pre-1.6 `DispatchFailure` recovery path used to clean
/// up.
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
    /// Number of local drones available at the demander at submit time.
    /// Used by `schedule_pull_trips` to reserve drones per-pass and avoid
    /// over-matching when the demander has multiple pending demands.
    pub available_local_drones: u16,
    /// Number of global drones available at the demander at submit time.
    /// Mirrors `available_local_drones` for the global-drone channel.
    pub available_global_drones: u16,
    /// Available energy in demander's power buffer.
    pub available_energy: CompactEnergy,
}

// =============================================================================
// Dispatch Failure (Dispatcher Segment → Network)
// =============================================================================

/// Segment reports it cannot execute a dispatch.
///
/// **Inert post-Phase-1.6.** The reservation-based scheduler (`fulfill_demand`)
/// pre-decrements supplier drones+energy in the `SupplierCache` and tracks
/// PULL-side demander drones in a per-pass map, so the dispatch-tick
/// substrate `PortEnergyWithdraw` + spatial `SchedulerEventKind::Dispatch`
/// pair (post-Phase-7b — was the single `CoreEffect::StationDrone Out`
/// pre-#105) is infallible. No callsite emits
/// `DispatchFailure` today; the type and the
/// `DroneNetwork::handle_dispatch_failures` path are kept to preserve the IPC
/// channel shape and ease re-introduction if a runtime recovery loop is ever
/// needed.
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
// Demand Expired (Network → Demander Segment + flight endpoints)
// =============================================================================

/// Network informs the segments touching a flight (or a never-dispatched
/// demand) that the demand has been cancelled or converted.
///
/// Post-Phase-1.6E this is a **broadcast-per-flight** payload: the
/// server fans it out to every client whose `assigned_worlds` covers
/// either `flight.src.world` or `flight.dst.world` (resolved from the
/// universe's `active_flights` registry at bucketing time). For the
/// pre-dispatch [`FlightDisposition::AgedOut`] case there is no flight
/// to look up, so the routing falls back to `demander_segment.world`.
///
/// Emitted in three situations:
/// * `expire_old_demands` — a `pending_demand` aged past the network's
///   threshold without being matched (disposition `AgedOut`).
/// * `cleanup_for_removed_station` — owner removed during Outbound
///   (`OwnerKilledOutbound`), owner removed during Returning
///   (`OwnerKilledReturning`), or the other endpoint removed mid-Outbound
///   (`Converted`).
///
/// The segment-side timeout sweep (`DEMAND_REQUEST_TIMEOUT`) is a
/// strictly later safety net for true pipeline message loss; this
/// channel is the primary cancellation path.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct DemandExpired {
    /// The request that was dropped without dispatch (or whose flight
    /// is being cancelled).
    pub request_id: RequestId,
    /// Drone network the request was submitted to.
    pub network_id: DroneNetworkId,
    /// The flight this cancellation refers to. [`FlightId::NONE`] for
    /// [`FlightDisposition::AgedOut`] — that disposition fires before
    /// any flight is allocated. Carried so the per-segment apply path
    /// can drop queued events keyed by `flight_id` without a
    /// per-disposition branch.
    pub flight_id: FlightId,
    /// The demander's segment. Always set so the apply path can
    /// release the slot reservation without needing an
    /// `active_flights` lookup (and so `AgedOut` — which has no flight
    /// — has a routing address for the server's wire-emit filter).
    pub demander_segment: SegmentId,
    /// Which kind of cancellation this is. For `Converted`, carries
    /// `new_return_tick` as a payload field — the invariant "Converted
    /// requires a re-queue tick" is type-enforced. See
    /// [`FlightDisposition`].
    pub disposition: FlightDisposition,
    /// Tick at which the apply path runs. Server emits at
    /// `T_decide + drone_apply_delay` so all clients have time to
    /// receive and schedule before the per-segment pre-phase drains
    /// the event.
    pub apply_at_tick: Ticks,
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::{FlightId, StationId};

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
    /// covering `Converted { new_return_tick }` and the
    /// `flight_id == NONE` AgedOut sentinel path.
    #[test]
    fn demand_expired_round_trip_converted_and_aged_out() {
        let converted = DemandExpired {
            request_id: RequestId::from_segment(SegmentId::new(0, 0), 1),
            network_id: DroneNetworkId(0),
            flight_id: FlightId(42),
            demander_segment: SegmentId::new(1, 0),
            disposition: FlightDisposition::Converted {
                new_return_tick: 250,
            },
            apply_at_tick: 200,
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
            demander_segment: SegmentId::new(0, 0),
            disposition: FlightDisposition::AgedOut,
            apply_at_tick: 300,
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&aged_out)
            .expect("DemandExpired (AgedOut) rkyv serialization should succeed");
        let rt: DemandExpired = rkyv::from_bytes::<DemandExpired, rkyv::rancor::Error>(&bytes)
            .expect("DemandExpired (AgedOut) rkyv round-trip should succeed");
        assert_eq!(aged_out, rt);
        assert!(rt.flight_id.is_none());
    }
}

// =============================================================================
// Cancel-lane wire carriers (GH #150 review: consumer vocabulary, moved out
// of factory-core — core never reads these; they ride the Spatial*/
// SpatialTick/DroneSegmentOutputs carriers next to their subset sibling
// DemandExpired)
// =============================================================================

/// Cancel-lane op — **self-contained** as of factory-spatial Step 5b
/// (P-α). A strict superset of [`DemandExpired`]
/// (the same six fields) plus the emission-composed [`CancelFlightRef`],
/// so `SpatialSim::cancel` (factory-spatial Step 5c-ii) no longer reads the render-only
/// `active_flights` registry: the sweep-segment set (step 3) and the
/// `Converted` Return owner triple (step 5) are derived entirely from
/// [`Self::flight`], which the server composes at emission from the
/// authoritative `FlightArrays` row (and which now rides the post-5a
/// spatial wire/save carriers, making the cancel sweep lockstep-safe at
/// every `drone_apply_delay` — the round-4 resolution). `rkyv`-derived
/// because the `pending_demand_expired_applies` queue + the
/// `Spatial*`/`SpatialTick`/`DroneSegmentOutputs` carriers hold it.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CancelOp {
    /// `== DemandExpired.request_id` (one flight ⇐ one request id; the
    /// core substrate seam spells this namespace `CoreCorrelationId =
    /// RequestId`).
    pub correlation: RequestId,
    pub network_id: DroneNetworkId,
    pub flight_id: FlightId,
    pub demander_segment: SegmentId,
    pub disposition: FlightDisposition,
    /// Queue key + `DemandExpired.apply_at_tick`.
    pub apply_at_tick: Ticks,
    /// `None` ⇒ `AgedOut` (no flight; `cancel()` step 2 returns before
    /// step 3). For kill/convert this is always `Some` — composed at
    /// emission from the live `FlightArrays` row (server scheduler /
    /// cleanup) or, on the synchronous-test ingress, from the
    /// just-upserted `active_flights` entry. Value-identical to what
    /// the deleted `active_flights[(net,fid)].flight` lookup yielded.
    pub flight: Option<CancelFlightRef>,
    /// GH #156 (scheduler pipeline): `true` iff this cancel targets a
    /// flight that was **never enqueued** on either peer — the target
    /// sat in the server's decided-but-not-yet-enqueued
    /// `pending_outputs` when the cancel was composed (a between-tick
    /// removal cleanup), or the cancel IS the enqueue-time rejection
    /// for a flight the bundle pre-pass dropped (suppression /
    /// validity / availability / reservation failure). Drives two
    /// consumers:
    /// 1. the enqueue pre-pass **suppression** — a same-batch flight
    ///    whose correlation matches a flagged cancel is dropped before
    ///    any reservation;
    /// 2. the `Converted` missing-Return `debug_assert` in
    ///    `SpatialSim::cancel` is gated on `!target_never_enqueued`
    ///    (nothing was enqueued, so an empty sweep is the expected
    ///    case, not a missing-Return bug).
    ///
    /// Composition sites default to `false`; the flag is stamped at
    /// the single SpatialSim buffering funnel
    /// (`cleanup_drone_network_for_removed_station`) via a
    /// `pending_outputs` membership check, and set directly on
    /// enqueue-time rejection cancels.
    pub target_never_enqueued: bool,
}

/// The exact — and only — flight identity `SpatialSim::cancel`
/// (factory-spatial Step 5c-ii) needs
/// once it stops reading `active_flights`: the sweep endpoints (step 3:
/// `src_segment`/`dst_segment`) and the `Converted` Return owner triple
/// (step 5 / `core_effect_for(Return,…)`: `src_segment`, `src_station`,
/// `transport_mode`). Composed where the authoritative flight row is
/// live, so it equals `FlightInfo.{src.segment, dst.segment, src.local,
/// transport_mode}` (the `src == owner` rule —
/// `FlightArrays::owner_station_at`).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CancelFlightRef {
    pub src_segment: SegmentId,
    pub dst_segment: SegmentId,
    pub src_station: StationId,
    pub transport_mode: TransportMode,
}
