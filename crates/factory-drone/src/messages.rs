//! IPC message types for queue-based drone logistics.
//!
//! These messages enable parallel execution of segment processing and drone network routing
//! by decoupling communication through MPMC queues.

use factory_spatial::GlobalPosition;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PowerBufferGeneration, PowerBufferId,
    RequestId, SegmentId, StationGeneration, StationId, StationRef, StationSlotId, Ticks,
    TransportMode, WorldId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

// =============================================================================
// Per-flight broadcast wire surface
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
/// here). Carrying the wire-format disposition on
/// [`DemandExpired`] lets per-segment apply-time logic branch on the
/// same enum the server emitted, including the pre-dispatch /
/// age-based-expiry case which has no flight to clean up.
///
/// Disposition matrix (the sweep mask vocab is the substrate
/// `{EnergyWithdraw, Withdraw, Deposit}` + the parallel spatial
/// `{Dispatch, Return}` — see
/// `factory_drone::sim::cancel_sweep_kinds` for the full
/// disposition→mask table):
///
/// | Variant | When emitted | Apply effects |
/// |---|---|---|
/// | `OwnerKilledOutbound` | Owner=src removed during Outbound | Drop all queued substrate effects (`EnergyWithdraw` + `Withdraw` + `Deposit`) + spatial scheduler events (`Dispatch` + `Return`) for `flight_id`; clear demander `pending_request`; mark `active_flights` Cancelled |
/// | `OwnerKilledReturning` | Owner=src removed during Returning | Drop queued spatial `Return` event for `flight_id` (the substrate lane has no `Return` kind); mark `active_flights` DeliveryComplete (cargo already delivered; no demander reservation release) |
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

/// Single source of truth on the wire for a drone flight — one
/// broadcast-per-flight payload covering dispatch, pickup, delivery,
/// and return. Recipients with subscriptions to either `src.world` or
/// `dst.world` derive per-segment effects locally via the
/// `SpatialSim::enqueue_outputs` bucketing path (per-tick
/// `drain_effects_at` on the substrate side,
/// `drain_scheduler_events_at` on the spatial side).
///
/// Carries every tick the flight touches a segment so a destination-
/// only client (subscribed to `dst.world` but not `src.world`) can
/// schedule the dst-side delivery without needing the source-segment
/// view. The server's own segments consume the same `FlightInfo` —
/// there is no separate server-side event shape.
///
/// Inserted into `SpatialSim::active_flights` on
/// receipt; auto-cleaned past `return_tick + margin` by the
/// `SpatialSim::cleanup_completed_flights` maintenance pass. Status
/// mutates on [`DemandExpired`] arrival.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct FlightInfo {
    /// Network-local flight identifier — uniquely names this flight
    /// within the originating drone network. Pair with `network_id`
    /// for a globally unique key on the receiving side.
    pub flight_id: FlightId,
    /// The demand this flight is fulfilling.
    pub request_id: RequestId,
    /// Network the flight belongs to. Combined with `flight_id` for
    /// the `SpatialSim::active_flights` composite key.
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
    /// drone_pipeline_delay`; minimum 1 tick after the scheduling tick to
    /// give every segment's pre-phase a chance to drain the event.
    pub dispatch_tick: Ticks,
    /// Tick at which the drone reaches `dst`.
    pub dst_arrival_tick: Ticks,
    /// Tick at which the drone arrives back at `src`.
    pub return_tick: Ticks,
    /// The committed trip-energy drain target (GH #191): the power
    /// buffer in the owner's segment (`src.segment` — the co-segment
    /// constraint) that `energy_cost` drains from at `dispatch_tick`.
    /// Stamped ONCE by the server's flight commit from ONE
    /// authoritative read of the live station `power_source` link;
    /// every downstream consumer (both enqueue paths, the restore
    /// ledger rebuild) uses this **carried** stamp and never re-derives
    /// from the link — the link is mutable (`SetStationPowerSource`),
    /// so a post-commit re-derivation would skew across peers.
    /// `PowerBufferId::NONE` = unpowered trip (`energy_cost == 0`; no
    /// drain is enqueued).
    pub power_source: PowerBufferId,
    /// The drain target's ABA generation claim, stamped at commit
    /// alongside `power_source`; the wave-head apply's
    /// `drain_checked` gate no-ops on a mismatch (buffer removed /
    /// slot reused since commit) deterministically on every peer.
    pub power_source_generation: PowerBufferGeneration,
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
    /// Trip energy available to this station: the linked segment power
    /// buffer's **physical charge** (GH #191 — an unlinked/stale link
    /// advertises 0; overcommit is gated server-side at flight commit).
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
/// demander in a single scheduling pass — preventing an over-scheduling
/// race that would otherwise dispatch more drones than the demander
/// owns.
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
    /// Trip energy available to the demander: its linked segment power
    /// buffer's **physical charge** (GH #191).
    pub available_energy: CompactEnergy,
}

// =============================================================================
// Dispatch Failure (Dispatcher Segment → Network)
// =============================================================================

/// Segment reports it cannot execute a dispatch.
///
/// **Inert.** The scheduler (`fulfill_demand`)
/// pre-decrements supplier drones+energy in the `SupplierCache` and tracks
/// PULL-side demander drones in a per-pass map, so the dispatch-tick
/// substrate `PowerBufferDrain` + spatial `SchedulerEventKind::Dispatch`
/// pair is infallible-at-apply. No callsite emits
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
/// Wire-stable cancellation ingress: `SpatialSim::apply_demand_expired`
/// composes a self-contained [`CancelOp`] from this payload plus the
/// receiver-installed `active_flights` entry, then runs the generic
/// cancel lane. The broadcast cancel lane itself carries [`CancelOp`]
/// (the superset sibling, which embeds its own flight ref for routing —
/// for the pre-dispatch [`FlightDisposition::AgedOut`] case there is no
/// flight, so routing falls back to `demander_segment`'s world).
///
/// The dispositions arise from:
/// * `expire_old_demands` — a `pending_demand` aged past the network's
///   threshold without being matched (disposition `AgedOut`).
/// * `cleanup_for_removed_station` — owner removed during Outbound
///   (`OwnerKilledOutbound`), owner removed during Returning
///   (`OwnerKilledReturning`), or the other endpoint removed mid-Outbound
///   (`Converted`).
///
/// The segment-side timeout sweep (`DEMAND_REQUEST_TIMEOUT`) is a
/// strictly later safety net for true pipeline message loss; the cancel
/// lane is the primary cancellation path.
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
    /// `T_decide + drone_pipeline_delay` so all clients have time to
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

    /// Wire round-trip for `FlightInfo`. Catches schema-shape
    /// regressions when fields are added or reordered.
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
            power_source: PowerBufferId::new(4),
            power_source_generation: PowerBufferGeneration::from_raw(2),
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&flight)
            .expect("FlightInfo rkyv serialization should succeed");
        let rt: FlightInfo = rkyv::from_bytes::<FlightInfo, rkyv::rancor::Error>(&bytes)
            .expect("FlightInfo rkyv round-trip should succeed");
        assert_eq!(flight, rt);
    }

    /// Wire round-trip for `DemandExpired`, covering
    /// `Converted { new_return_tick }` and the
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
// Cancel-lane wire carriers (consumer vocabulary — core never reads these;
// they ride the Spatial*/SpatialTick/DroneSegmentOutputs carriers next to
// their subset sibling DemandExpired)
// =============================================================================

/// Cancel-lane op — **self-contained**: a strict superset of
/// [`DemandExpired`] (the same six fields) plus the emission-composed
/// [`CancelFlightRef`], so `SpatialSim::cancel` never reads the
/// render-only `active_flights` registry. The sweep-segment set
/// (cancel step 3) and the `Converted` Return owner triple (step 5)
/// are derived entirely from [`Self::flight`], which the server
/// composes at emission from the authoritative `FlightArrays` row;
/// riding the spatial wire/save carriers keeps the cancel sweep
/// lockstep-safe at every `drone_pipeline_delay`. `rkyv`-derived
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
    /// cleanup) or, on the synchronous ingress
    /// (`SpatialSim::apply_demand_expired`), from the just-upserted
    /// `active_flights` entry.
    pub flight: Option<CancelFlightRef>,
    /// `true` iff this cancel targets a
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

/// The exact — and only — flight identity `SpatialSim::cancel` needs
/// without reading `active_flights`: the sweep endpoints (cancel step 3:
/// `src_segment`/`dst_segment`) and the `Converted` Return owner triple
/// (step 5 / `core_effect_for(Return,…)`: `src_segment`, `src_station`,
/// `transport_mode`). Composed where the authoritative flight row is
/// live, so it equals `FlightInfo.{src.segment, dst.segment, src.local,
/// transport_mode}` (`src == owner`: the flight row stores the owner
/// directly in `owner_stations`, the far endpoint in `far_stations`).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CancelFlightRef {
    pub src_segment: SegmentId,
    pub dst_segment: SegmentId,
    pub src_station: StationId,
    pub transport_mode: TransportMode,
    /// Cargo direction (`src == owner` rule: `Push` → owner is the
    /// supplier, `Pull` → owner is the demander). Completes the
    /// flight-identity tuple so `SpatialSim::cancel` can apply a
    /// **direction-keyed `Converted` substrate sweep** without reading
    /// the `active_flights` registry: PUSH `Converted` sweeps
    /// `[Withdraw]` only — the demander deposit always targets the
    /// *removed* demander and ABA-skips on its own, so it never needs
    /// sweeping, and suppressing the `[Deposit]` sweep lets the
    /// same-`correlation` carry-home redirect survive;
    /// PULL `Converted` keeps `[Withdraw, Deposit]` because its home
    /// deposit targets an *alive* station and would deliver a phantom if
    /// not swept. Un-inferrable from `demander_segment` for a same-segment
    /// flight (`src_segment == dst_segment`), hence carried. Stamped at
    /// the cleanup / `apply_demand_expired` ingress from the live flight
    /// row.
    pub direction: FlightDirection,
}

// =============================================================================
// Cargo-bounce wire carriers — the server-authoritative reaction to a
// core deposit bounce. Ride the same DroneSegmentOutputs / SpatialTick carriers
// next to their cancel-lane sibling CancelOp.
// =============================================================================

/// A **carry-home redirect** op — the server-authoritative
/// reaction to a PUSH `DepositBounce` (a mid-flight demander **retype**).
/// When the deposit bounces at the far demander, the cargo rides home on
/// the return leg the drone was flying anyway: the server enqueues a
/// `PortDeposit` back into the flight's **owner** slot (the supplier the
/// cargo came from) and broadcasts this op so every peer holding the
/// owner's world enqueues the **byte-identical** redirect.
///
/// **Fully self-contained** — it carries everything the deposit's
/// [`factory_core::drone::CoreEffect::PortDeposit`] needs (the `correlation` +
/// `station_generation` ABA stamp included), so a peer applies exactly
/// what the server enqueued with no flight-row read (the
/// `CancelOp`-self-contained philosophy). The peer enqueues the deposit
/// on `origin_seg`'s `effect_apply_queue` iff it holds that segment;
/// per-world delivery (bucketed by `origin_seg`'s world) reaches every
/// owner-world subscriber, since a world subscription materializes all
/// its segments.
///
/// **`at_tick` is strictly future-stamped** (`max(return_arrival,
/// decide_tick + 1)`): a 0-tick return leg is legal (co-located
/// stations), and a same-tick redirect would diverge — the server's
/// `post_core` enqueue would be a stale key that never fires, while a
/// peer ingests this op before its paired wave and would fire it the same
/// tick. The server enqueues locally + emits this op in the *same*
/// `post_core` with one shared `at_tick`, so the two never diverge.
///
/// **Not saved** — the redirect's *effect* already rides the core save
/// via the owner segment's `effect_apply_queue`; a peer that misses this
/// op across a save reconverges via the existing mirror resync (like a
/// missed `CancelOp`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct BouncedRedeposit {
    /// The bounced flight's correlation (`= RequestId`). Carried so peers
    /// enqueue the redirect `PortDeposit` with the **identical**
    /// `EnqueuedEffect.correlation` the server used — the effect queue is
    /// saved/hashed, so a differing correlation would diverge `state_hash`.
    pub correlation: RequestId,
    /// The flight's **owner** segment — where the redirect deposit lands
    /// (the supplier/home the cargo came from; `FlightInfo.src.segment`).
    pub origin_seg: SegmentId,
    /// The owner station (`FlightInfo.src.local`).
    pub station: StationId,
    /// The owner slot the cargo returns to (`FlightInfo.src_slot`).
    pub slot: StationSlotId,
    /// Item type carried home.
    pub item: ItemType,
    /// Quantity carried home (unreserved overflow deposit — saturates
    /// only at `u16::MAX`, never the soft cap).
    pub qty: u16,
    /// The owner station's generation at react time, the ABA stamp the
    /// redirect's `PortDeposit` carries (read once by the server, shared
    /// by the local enqueue and this op for byte-identity).
    pub station_generation: StationGeneration,
    /// The future tick the redirect deposit applies at — `max(return
    /// arrival, decide_tick + 1)`, the same value the server enqueued
    /// locally with.
    pub at_tick: Ticks,
}

/// A **withdraw-bounce sweep** op — the server-authoritative
/// reaction to a supplier-side withdraw bounce (a mid-flight supplier
/// **retype** caught at pickup under distance-based pickup). When the
/// withdraw bounces, nothing is picked up, but the paired `PortDeposit`
/// is still pending (a strictly-future tick, guaranteed by the minimum
/// 1-tick flight leg). This op tells every peer holding the demander
/// segment to **sweep that pending deposit** so it cannot fabricate
/// phantom cargo.
///
/// **Applied IMMEDIATELY on both peers at the bounce tick** (server in
/// `post_core`, client in its drone-outputs ingest), removing the
/// future-keyed deposit before its wave — the same "act at tick `T` on a
/// future-keyed effect" discipline as [`BouncedRedeposit`], here a
/// *removal* (`sweep_effects(correlation, [Deposit])`) instead of an
/// insert. Because the deposit is keyed at `> T`, sweeping before vs after
/// `T`'s wave yields an identical effect queue at the `T` boundary, so
/// there is no server-now / client-later byte-identity gap (and no
/// deferred `CancelOp`-style `apply_at_tick` is needed). The flight
/// otherwise returns normally; the demander's incoming reservation is
/// released by the existing per-delivery cleanup.
///
/// **Re-engaging the demander.** Sweeping the deposit removes the wake the
/// demander relied on (`PortDeposit` → `wake_station`), so the op also
/// carries `{demander_station, deliver_tick}` and **schedules** a demander
/// wake at `deliver_tick` (the per-delivery cleanup tick, when its incoming
/// reservation is released). Without it a still-hungry PUSH demander would
/// silently stall (the `Return` event wakes the OWNER = supplier for PUSH,
/// not the demander; a generated requester schedules no retry wake). PULL is
/// already re-woken by `Return` (owner == demander); the scheduled wake is a
/// harmless `min`-wins no-op there. The wake state is hashed, so it is
/// scheduled identically on both peers from this op.
///
/// Delivered to every client whose `assigned_worlds` covers
/// `demander_seg`'s world (a peer that doesn't hold `demander_seg` never
/// enqueued the deposit, so its sweep is a no-op). One flight ⇒ one
/// `correlation`, so the sweep removes exactly the paired deposit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct WithdrawBounceSweep {
    /// The bounced flight's correlation (`= RequestId`). The paired
    /// `PortDeposit` carries the same correlation; the sweep targets it.
    pub correlation: RequestId,
    /// The demander segment whose pending `PortDeposit` is swept.
    pub demander_seg: SegmentId,
    /// The demander station to re-wake (PUSH: `flight.dst.local`; PULL:
    /// `flight.src.local`). Paired with `demander_seg`.
    pub demander_station: StationId,
    /// The tick to schedule the demander's wake at — the swept deposit's
    /// delivery tick (PUSH: `dst_arrival_tick`; PULL: `return_tick`), which
    /// is when the per-delivery cleanup releases its incoming reservation.
    pub deliver_tick: Ticks,
}

/// An **observational** cargo-drop notification — the embedder signal that
/// in-flight cargo left the simulation deterministically (no recovery was
/// possible). Producers:
/// * **re-type** — a PULL `DepositBounce` (the demander/home retyped,
///   dropped rather than re-routed) and a PUSH **re-bounce** (the redirect's
///   owner slot was also retyped — bounded one-hop recursion).
/// * **station removal** — the owner-gone cases where the drone's home is
///   removed with cargo aboard: **A** (OwnerKilledOutbound PUSH — the delivery
///   deposit is cancel-swept), **C** (PULL home delivery ABA-skips at the
///   removed demander) and **G** (a PUSH carry-home / retype redirect ABA-skips
///   at the removed supplier). All emitted at the removal cleanup, gated on the
///   cargo being GENUINELY aboard (the withdraw fired-and-debited).
///
/// **No hashed effect** — "drop" is deterministic by omission (neither
/// peer re-issues, so the cargo simply leaves the sim identically on
/// both; `state_hash` stays in lockstep). Only this notification rides
/// the wire (the observational, non-hashed channel — the
/// `ConstructionEvent::GhostBuildFailed` precedent), so the embedder can
/// decide drop-vs-disappear (e.g. spawn a ground pickup) without
/// perturbing determinism. **Best-effort**: the aboard determination
/// assumes the flight's *other* endpoint is not concurrently reconfigured. A
/// second same-window reconfiguration of that endpoint — a supplier re-type
/// that bounces the pickup, or a double-removal of both a PULL flight's
/// endpoints that ABA-skips it — can falsify it and surface a spurious (or, at
/// the double-removal boundary, missed) drop. Conservation is always intact
/// (the withdraw/redirect's own cross-item bounce / ABA-skip prevents
/// duplication); the embedder treats `CargoDropped` as advisory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CargoDropped {
    /// The dropped flight's correlation (`= RequestId`), for embedder
    /// correlation to its own flight bookkeeping.
    pub correlation: RequestId,
    /// The world the drop is attributed to (the drop station's world) — the
    /// per-world bucket key for wire delivery.
    pub world: WorldId,
    /// The station the drop is attributed to. For a re-type, the flight's owner/home
    /// (where the deposit bounced) for a PULL bounce or a PUSH re-bounce, or the
    /// demander where the original deposit bounced for a dead-owner PUSH
    /// original. For a station removal, the **removed owner/home** station for all of A/C/G.
    pub station: StationRef,
    /// Item type dropped.
    pub item: ItemType,
    /// Quantity dropped.
    pub qty: u16,
}
