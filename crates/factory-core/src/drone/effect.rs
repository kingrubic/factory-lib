//! Generic, agent-agnostic effect seam.
//!
//! Phase 7b (#105) completes the agent-vocab cleanup begun in Step 1
//! of the factory-spatial extraction: this module now names ONLY
//! substrate concepts — `{port, node, item, energy, qty}` — and never
//! an agent (drone, bot, hand). Agent-side mutations (the drone
//! reservoir, scheduler wakes) live entirely in the consumer crate's
//! own per-segment scheduler-apply queue
//! (`factory_spatial::segment_spatial_state::SchedulerApplyEvent`).
//! See [`closed-core-boundary.md`](../../../../docs/claude/closed-core-boundary.md)
//! §2.1 for the exhaustive seam vocabulary.
//!
//! Seam types:
//!
//! * [`CorePort`] — the belt-coupled port endpoint identity: a
//!   cross-segment `(SegmentId, PortId)` pair. Reused as the energy-node
//!   identity for [`CoreEffect::PortEnergyWithdraw`].
//! * [`CoreEffect`] — what the spatial layer pushes into core
//!   (substrate-effect lane). Exhaustive: `{PortReserve, PortDeposit,
//!   PortWithdraw, PortEnergyWithdraw}`. One enqueued entry =
//!   [`EnqueuedEffect`] (correlation + kind tag + effect).
//! * [`EffectKind`] — substrate-only kind tag for cancel-lane sweeps.
//!   Exhaustive: `{EnergyWithdraw, Withdraw, Deposit}`. One discriminant
//!   per cancellable substrate-effect variant. Agent-side scheduler
//!   events use a separate kind enum
//!   (`factory_spatial::segment_spatial_state::SchedulerEventKindTag`).
//! * [`AppliedPortWithdraw`] — the per-tick ephemeral log core appends,
//!   one per applied [`CoreEffect::PortWithdraw`], in exact application
//!   order, so the capacity rebroadcast can be reconstructed
//!   byte-identically.
//! * [`CancelOp`] — the cancel-lane translation target of a
//!   [`factory_spatial_types::DemandExpired`].
//! * [`StructuralEvent`] — the core→spatial port-lifecycle event.
//!
//! Phase 7b's `SAVE_VERSION 9 → 10` bump reflects the variant set
//! changing (`StationDrone` deleted, `PortEnergyWithdraw` added; the
//! `EffectKind` rename); the SPATIAL_PROTOCOL bump tracks the new
//! spatial-side scheduler queue field.

use factory_spatial_types::GlobalPosition;
use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PortId, RequestId, SegmentId, StationId,
    Ticks, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use factory_spatial_types::FlightDisposition;

/// Opaque-to-core correlation id. Equals `FlightInfo.request_id`: a
/// flight is created from exactly one `DemandRequest`, so one
/// `CoreCorrelationId` is shared by all of that flight's queued effects
/// (substrate AND spatial-side scheduler events). The cancel lane
/// sweeps a flight's queued events by correlation + per-domain
/// kind-mask, which is byte-identical to the legacy
/// `(network_id, flight_id)` + `DroneEventKind` filter (one flight ⇒
/// one request id; `RequestId` is monotonic per segment and never
/// reused in a session).
pub type CoreCorrelationId = RequestId;

/// The belt-coupled port endpoint identity: a cross-segment reference
/// pairing a [`SegmentId`] with the segment-local [`PortId`]
/// `(station, slot)` (the `*Id` vs `*Ref` convention). Used as the
/// energy-buffer endpoint for [`CoreEffect::PortEnergyWithdraw`] too —
/// the energy buffer is station-level, so its `port.slot` is
/// conventionally `StationSlotId(0)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CorePort {
    pub segment: SegmentId,
    pub port: PortId,
}

/// A generic, agent-agnostic effect the spatial layer pushes into core.
/// Every parameter the apply needs is inline. Names ONLY substrate
/// concepts — `{port, node, item, energy, qty}`.
///
/// Cancel-lane sweep masks are per-`EffectKind` discriminant
/// (`EnergyWithdraw`/`Withdraw`/`Deposit`), one per variant.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum CoreEffect {
    /// `+= reserved_incoming`. No wake. Applied in-place by demand-gen
    /// (never enqueued — the `EffectKind` tag set therefore has no
    /// `Reserve` discriminant; see [`EffectKind`]).
    PortReserve { port: CorePort, qty: u16 },
    /// `-= item_count` (clears outgoing reservation; sets
    /// `became_non_full` iff was full). Appends an
    /// [`AppliedPortWithdraw`] for the capacity rebroadcast. No wake.
    /// Carried with [`EffectKind::Withdraw`].
    PortWithdraw {
        port: CorePort,
        item: ItemType,
        qty: u16,
    },
    /// `+= item_count` (sets `became_non_empty` iff was empty); clears
    /// the correlated incoming reservation if a pending request exists;
    /// wakes the port **unconditionally** (intrinsic to items arriving —
    /// no raw "wake this entity" primitive needed, per
    /// `closed-core-boundary.md` §2.4). Carried with
    /// [`EffectKind::Deposit`].
    PortDeposit {
        port: CorePort,
        item: ItemType,
        qty: u16,
    },
    /// Debit `qty` from the node's power buffer (clamp / brownout on
    /// the substrate side). No wake. Carried with
    /// [`EffectKind::EnergyWithdraw`]. The agent-side dispatch
    /// bookkeeping (e.g. the drone reservoir decrement) is a separate
    /// spatial-side event on the consumer's
    /// `scheduler_apply_queue`, NOT this substrate effect.
    PortEnergyWithdraw { node: CorePort, qty: CompactEnergy },
}

/// Substrate-effect kind tag for cancel-lane sweeps. One discriminant
/// per cancellable [`CoreEffect`] variant; `PortReserve` is omitted
/// because it is applied in-place by demand-gen (never enqueued onto
/// `effect_apply_queue` — verified at HEAD: the only `enqueue_effect`
/// callers push only the three substrate variants below). Agent-side
/// kind tags (e.g. drone Dispatch/Return) live on the consumer's
/// scheduler queue, not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum EffectKind {
    /// Tag for [`CoreEffect::PortEnergyWithdraw`] (was `Dispatch`
    /// pre-#105; renamed to substrate vocab).
    EnergyWithdraw,
    /// Tag for [`CoreEffect::PortWithdraw`] (was `Pickup`).
    Withdraw,
    /// Tag for [`CoreEffect::PortDeposit`] (was `Delivery`).
    Deposit,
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
/// same-tick earlier substrate effect on this station is already
/// reflected — identical to today's synchronous read inside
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
/// (P-α). A strict superset of [`factory_spatial_types::DemandExpired`]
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
