//! Generic, drone-agnostic effect seam (Step 1 of the factory-spatial
//! extraction).
//!
//! These types are the bidirectional seam between the closed,
//! deterministic core tick and the spatial / scheduler layer. In Step 1
//! the producer and consumer still live in-core (the scheduler is not yet
//! hoisted); later steps externalize them. The vocabulary is deliberately
//! generic — no `FlightInfo`, no drone semantics:
//!
//! * [`CorePort`] — the belt-coupled port endpoint identity: a
//!   cross-segment `(SegmentId, PortId)` pair.
//! * [`CoreEffect`] — what the spatial layer pushes into core
//!   (per-flight effect lane). One enqueued entry =
//!   [`EnqueuedEffect`] (correlation + kind tag + effect).
//! * [`AppliedPortWithdraw`] — the per-tick ephemeral log core appends,
//!   one per applied [`CoreEffect::PortWithdraw`], in exact application
//!   order, so the capacity rebroadcast can be reconstructed
//!   byte-identically (closes the codex round-1 Pickup-collapse issue).
//! * [`CancelOp`] — the cancel-lane translation target of a
//!   [`crate::drone::messages::DemandExpired`].
//! * [`StructuralEvent`] — the core→spatial port-lifecycle event.
//!   Defined here as part of the seam vocabulary; its producer/consumer
//!   (relocating the mutation-driven drone-network cleanup) is wired in
//!   Step 4 — see the plan's `StructuralEventLog`.
//!
//! The legacy `(DroneEventKind, FlightInfo)` apply-queue entry is
//! replaced by [`EnqueuedEffect`]; this is the only serialized-layout
//! change in Step 1 (hence the `SAVE_VERSION` bump).

use factory_spatial_types::GlobalPosition;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PortId, RequestId, SegmentId, StationId,
    Ticks, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::drone::messages::FlightDisposition;

/// Opaque-to-core correlation id. Equals `FlightInfo.request_id`: a
/// flight is created from exactly one `DemandRequest`, so one
/// `CoreCorrelationId` is shared by all of that flight's queued effects.
/// The cancel lane sweeps a flight's queued effects by correlation +
/// kind-mask, which is byte-identical to the legacy
/// `(network_id, flight_id)` + `DroneEventKind` filter (one flight ⇒ one
/// request id; `RequestId` is monotonic per segment and never reused in
/// a session).
pub type CoreCorrelationId = RequestId;

/// The belt-coupled port endpoint identity: a cross-segment reference
/// pairing a [`SegmentId`] with the segment-local [`PortId`]
/// `(station, slot)` (the `*Id` vs `*Ref` convention). `port.slot` is
/// unused by [`CoreEffect::StationDrone`] (drone-count effects are
/// station-level); callers set it to `StationSlotId(0)` there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CorePort {
    pub segment: SegmentId,
    pub port: PortId,
}

/// Drone-count direction for [`CoreEffect::StationDrone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum StationDroneDir {
    /// Drone leaves the owner (ex `Dispatch`): consume energy,
    /// `-available +in_flight`. No wake.
    Out,
    /// Drone returns to the owner (ex `Return`): `-in_flight
    /// +available`. Wakes the owner unconditionally.
    In,
}

/// A generic effect the spatial layer pushes into core. Drone-agnostic:
/// every parameter the apply needs is inline (no `FlightInfo` lookup).
///
/// Per-variant apply is byte-identical to the matching arm of the legacy
/// `SegmentDroneState::process_drone_event` / demand-gen
/// `slot_reserve_incoming`.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum CoreEffect {
    /// `+= reserved_incoming`. No wake. (ex demand-gen
    /// `slot_reserve_incoming`; applied in-place in Step 1.)
    PortReserve { port: CorePort, qty: u16 },
    /// `-= item_count` (clears outgoing reservation; sets
    /// `became_non_full` iff was full). Appends an
    /// [`AppliedPortWithdraw`] for the capacity rebroadcast. No wake.
    /// (ex `Pickup`.)
    PortWithdraw {
        port: CorePort,
        item: ItemType,
        qty: u16,
    },
    /// `+= item_count` (sets `became_non_empty` iff was empty); clears
    /// the correlated incoming reservation if a pending request exists;
    /// wakes the port **unconditionally**. (ex `Delivery`.)
    PortDeposit {
        port: CorePort,
        item: ItemType,
        qty: u16,
    },
    /// `Out`: consume `energy` from the owner port's power buffer,
    /// `dispatch_drone_for_mode`; **no wake**. `In`:
    /// `return_drone_for_mode`, wake owner **unconditionally**. (ex
    /// `Dispatch` / `Return`.)
    StationDrone {
        owner: CorePort,
        dir: StationDroneDir,
        mode: TransportMode,
        energy: CompactEnergy,
    },
}

/// Effect kind tag — 1:1 with the legacy `DroneEventKind`. Carried with
/// the enqueued effect so the cancel lane's per-disposition kind-mask
/// sweeps selectively (byte-identical to today's `DroneEventKind`
/// filter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum EffectKind {
    Dispatch,
    Pickup,
    Delivery,
    Return,
}

/// One queued effect: correlation + kind tag + the effect. Replaces the
/// legacy `(DroneEventKind, FlightInfo)` apply-queue entry — the inlined
/// `FlightInfo` is gone.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct EnqueuedEffect {
    pub correlation: CoreCorrelationId,
    pub kind: EffectKind,
    pub effect: CoreEffect,
}

/// The exact inputs `broadcast_slot_capacity` reads to build a
/// `CapacityUpdate`. `station_present == false` reproduces today's
/// `config(station).is_none()` early-return (no rebroadcast pushed).
///
/// Captured **immediately after** the item-count decrement so any
/// same-tick earlier `StationDrone` on this station is already reflected
/// — identical to today's synchronous read inside
/// `broadcast_slot_capacity`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PortSupplyObservable {
    pub station_present: bool,
    pub available: u16,
    pub push_enabled: bool,
    pub available_local_drones: u16,
    pub available_global_drones: u16,
    pub coordinates: GlobalPosition,
    pub network_id: DroneNetworkId,
    pub available_energy: CompactEnergy,
}

/// Per-tick ephemeral record core appends during the effect-lane drain,
/// one per applied [`CoreEffect::PortWithdraw`], in exact application
/// order. **Not serialized** — pure within-tick scratch, consumed the
/// same tick by the capacity-rebroadcast reconstruction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AppliedPortWithdraw {
    pub port: CorePort,
    pub item: ItemType,
    pub observable: PortSupplyObservable,
}

/// Cancel-lane op — **self-contained** as of factory-spatial Step 5b
/// (P-α). A strict superset of [`crate::drone::messages::DemandExpired`]
/// (the same six fields) plus the emission-composed [`CancelFlightRef`],
/// so [`crate::world::Universe::cancel`] no longer reads the render-only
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
    /// `== DemandExpired.request_id` (one flight ⇐ one request id).
    pub correlation: CoreCorrelationId,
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
}

/// The exact — and only — flight identity [`Universe::cancel`] needs
/// once it stops reading `active_flights`: the sweep endpoints (step 3:
/// `src_segment`/`dst_segment`) and the `Converted` Return owner triple
/// (step 5 / `core_effect_for(Return,…)`: `src_segment`, `src_station`,
/// `transport_mode`). Composed where the authoritative flight row is
/// live, so it equals `FlightInfo.{src.segment, dst.segment, src.local,
/// transport_mode}` (the `src == owner` rule —
/// `FlightArrays::owner_station_at`).
///
/// [`Universe::cancel`]: crate::world::Universe::cancel
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CancelFlightRef {
    pub src_segment: SegmentId,
    pub dst_segment: SegmentId,
    pub src_station: StationId,
    pub transport_mode: TransportMode,
}

/// Generic core→spatial port-lifecycle event.
///
/// Defined as part of the Step-1 seam vocabulary; its producer/consumer
/// (relocating the mutation-driven drone-network cleanup out of
/// `apply_commit_side_effects`) is wired in **Step 4** — see the plan's
/// `StructuralEventLog`. Unreferenced in Step 1 by design (a type-only
/// addition cannot change behavior); kept `pub`/re-exported so it is not
/// dead code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum StructuralEvent {
    PortAdded(CorePort),
    PortRemoved(CorePort),
    PortConfigChanged(CorePort),
}
