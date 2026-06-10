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
//!   PortWithdraw, PortEnergyReserve, PortEnergyWithdraw}`. One
//!   enqueued entry = [`EnqueuedEffect`] (correlation + kind tag +
//!   effect). The two `*Reserve` variants are applied in-place at
//!   schedule-time and never appear in `effect_apply_queue`.
//! * [`EffectKind`] — substrate-only kind tag for cancel-lane sweeps.
//!   Exhaustive: `{EnergyWithdraw, Withdraw, Deposit}`. One discriminant
//!   per cancellable substrate-effect variant (the in-place `*Reserve`
//!   variants have no kind tag). Agent-side scheduler events use a
//!   separate kind enum
//!   (`factory_spatial::segment_spatial_state::SchedulerEventKindTag`).
//! * [`PortObservable`] — Phase 7c (#106): the pure-core port-supply
//!   observable projection, replacing the pre-7c mixed
//!   `PortSupplyObservable`. Carries substrate-only fields
//!   (`{port, station_present, available, push_enabled,
//!   available_energy, became_non_full, became_non_empty}`). Consumed
//!   by `AppliedPortWithdraw` for capacity rebroadcast (joined
//!   consumer-side into `CapacityUpdate`) AND by the
//!   `Segment.port_observables` wake channel (drained by
//!   `factory_spatial::SpatialSim`'s commit-time + tick-time paths).
//! * [`AppliedPortWithdraw`] — the per-tick ephemeral log core appends,
//!   one per applied [`CoreEffect::PortWithdraw`], in exact application
//!   order, so the capacity rebroadcast can be reconstructed
//!   byte-identically. Carries a [`PortObservable`] post-7c.
//! * [`CancelOp`] — the cancel-lane translation target of a
//!   [`factory_spatial_types::DemandExpired`].
//! * [`StructuralEvent`] — the core→spatial port-lifecycle event.
//!
//! Phase 7b's `SAVE_VERSION 9 → 10` bump reflects the variant set
//! changing (`StationDrone` deleted, `PortEnergyWithdraw` added; the
//! `EffectKind` rename); the SPATIAL_PROTOCOL bump tracks the new
//! spatial-side scheduler queue field. Phase 7c (#106) is byte-neutral
//! — the observable split is in-memory only (no rkyv derive on
//! `PortObservable` / `AppliedPortWithdraw`). Issue #118
//! (`SAVE_VERSION 11 → 12`, `PROTOCOL_VERSION 30 → 31`) adds
//! `PortEnergyReserve` to the substrate vocabulary and makes
//! `PortEnergyWithdraw` infallible bookkeeping; the wire shape grows
//! by one variant tag but no field on any existing variant changes.
//! Issue #119 (`SAVE_VERSION 13 → 14`, `PROTOCOL_VERSION 31 → 32`)
//! adds the `station_generation` field to the three enqueued
//! variants (`PortWithdraw`, `PortDeposit`, `PortEnergyWithdraw`) to
//! close the station-slot reuse ABA hazard deferred from #118: apply
//! / cancel-release sites validate the stamp + the slot's `is_valid`
//! bit before mutation, silently skipping on mismatch (the OLD
//! occupant's reservation/buffer was zeroed at tombstone; the NEW
//! occupant's must not be touched). Issue #123 wraps that field in the
//! `StationGeneration` newtype (a `#[repr(transparent)]` u16) — no
//! version bump, since rkyv archives the single-`u16` `#[repr(C)]`
//! wrapper byte-identically to the bare `u16` it replaced.

use factory_types::{
    CompactEnergy, DroneNetworkId, FlightId, ItemType, PortId, RequestId, SegmentId,
    StationGeneration, StationId, Ticks, TransportMode,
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
///
/// **Correlation namespace contract (post-Phase-7 review D4 / post-#118
/// review #121 footgun-1):** `CoreCorrelationId` is a drone-`RequestId`
/// namespace in production today. Pre-#121 footgun-1,
/// the substrate `PortDeposit` arm called
/// `spatial.pending_requests.remove(&ee.correlation)` unconditionally,
/// treating every `PortDeposit` as a drone-flight delivery — a
/// silent footgun for any second composition addon emitting
/// `PortDeposit` with a colliding correlation. **Post-#121 footgun-1**
/// (option (c) chosen): the substrate `PortDeposit` arm (now in
/// [`crate::world::Segment::apply_due_port_effects`], GH #157) no
/// longer touches `pending_requests`. The demander-side cleanup
/// relocated to a drone-private
/// `factory_spatial::SchedulerEventKind::DeliveryCleanup { demander }`
/// event on `SegmentSpatialState.scheduler_apply_queue` (the enum
/// lives in `factory-spatial`; only the drone subsystem can enqueue
/// this variant). The substrate seam is namespace-agnostic by
/// construction: a future second consumer may emit `PortDeposit` with
/// any `correlation` value (including ones colliding with live drone
/// requests) without disturbing the drone's pending ledger. Each
/// consumer owns its own correlation lookup; the substrate `correlation`
/// field carries the consumer-private id through the substrate seam
/// for the consumer's own post-drain pass.
///
/// See `docs/claude/closed-core-boundary.md` §5.2 for the full
/// extensibility analysis and the regression test
/// `crates/factory-spatial/tests/composition.rs::substrate_port_deposit_does_not_touch_drone_pending_requests`.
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
/// (`EnergyWithdraw`/`Withdraw`/`Deposit`), one per variant. The two
/// reservation variants (`PortReserve`, `PortEnergyReserve`) are
/// applied in-place at schedule-time and never enqueued, so they have
/// no `EffectKind` tag.
///
/// **Station-slot ABA defense (#119).** The three enqueued variants
/// (`PortWithdraw`, `PortDeposit`, `PortEnergyWithdraw`) each carry a
/// `station_generation: StationGeneration` captured at enqueue time from the target
/// station's [`crate::utils::TombstonedArrays::generation`] sidecar on
/// `SegmentStationArrays`. Apply / cancel-release sites validate the
/// stamp against the current slot's generation and silently skip on
/// mismatch — the slot was reused between enqueue and apply, and the
/// OLD reservation/buffer state was zeroed at tombstone
/// ([`crate::power::StationPowerBuffers::remove_consumer`] zeros
/// `reserved_energy[idx]`; [`crate::drone::station::SegmentStationArrays::remove_station`]
/// resets `slot_states[idx] = StationSlots::default()`), so the NEW
/// occupant's accounting must not be touched. Stamping is symmetric across
/// the three variants — `station_generation` is the owner station for
/// `PortEnergyWithdraw`, the supplier station for `PortWithdraw`, the
/// demander station for `PortDeposit`. The two in-place reservation
/// variants are applied under the live segment lock, so they have no
/// ABA window and need no stamp.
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
    ///
    /// `station_generation` is the supplier station's generation at
    /// enqueue time (PUSH=src, PULL=dst). Apply silently skips if the
    /// supplier was tombstoned since enqueue (#119 station-slot ABA
    /// defense).
    PortWithdraw {
        port: CorePort,
        station_generation: StationGeneration,
        item: ItemType,
        qty: u16,
    },
    /// `+= item_count` (sets `became_non_empty` iff was empty); wakes
    /// the port **unconditionally** (intrinsic to items arriving —
    /// no raw "wake this entity" primitive needed, per
    /// `closed-core-boundary.md` §2.4). Carried with
    /// [`EffectKind::Deposit`].
    ///
    /// `station_generation` is the demander station's generation at
    /// enqueue time (PUSH=dst, PULL=src). Apply silently skips if the
    /// demander was tombstoned since enqueue — no `add_items`, no wake
    /// (#119 station-slot ABA defense).
    PortDeposit {
        port: CorePort,
        station_generation: StationGeneration,
        item: ItemType,
        qty: u16,
    },
    /// `+= reserved_energy` on the node's power buffer (substrate-level
    /// reservation; #118). No wake. Applied in-place at flight commit
    /// (never enqueued — the `EffectKind` tag set therefore has no
    /// `EnergyReserve` discriminant; see [`EffectKind`]). Returns `false`
    /// iff `available_energy(node) < qty`; the scheduler pre-check at
    /// `factory_spatial::network::*::schedule_*_trips`' transport-mode
    /// arm guarantees `true` in practice, so callers `debug_assert!` the
    /// return as a loud-fail tripwire for cache/substrate desync.
    /// Symmetric to [`Self::PortReserve`].
    PortEnergyReserve { node: CorePort, qty: CompactEnergy },
    /// Debit `qty` from the node's power buffer. **Post-#118: infallible
    /// bookkeeping** — precondition is a prior in-place
    /// [`Self::PortEnergyReserve`] for ≥ `qty` on this node (applied at
    /// flight commit in `factory_spatial::SpatialSim::enqueue_outputs`
    /// or the legacy `enqueue_flight_events`). Decrements both
    /// `energy_buffers[consumer]` and `reserved_energy[consumer]`.
    /// No wake. Carried with [`EffectKind::EnergyWithdraw`].
    ///
    /// `station_generation` is the owner station's generation at enqueue
    /// time (== `flight.src.local` on `flight.src.segment`). #119
    /// resolution: apply / cancel-release sites validate the stamp
    /// against the current station-slot generation before resolving
    /// `power_consumer_id` — a mismatch means the owner was tombstoned
    /// (and possibly the slot reused) between enqueue and apply, so the
    /// release / consume silently skips. Stamping the OWNER station's
    /// generation (not the `PowerConsumerId` generation) is the
    /// load-bearing guard: a reused station gets a fresh
    /// `PowerConsumerId` via the power-buffers freelist, so the NEW
    /// `PowerConsumerId` generation has no relationship to the OLD's
    /// and cannot be compared meaningfully.
    ///
    /// The agent-side dispatch bookkeeping (e.g. the drone reservoir
    /// decrement) is a separate spatial-side event on the consumer's
    /// `scheduler_apply_queue`, NOT this substrate effect.
    PortEnergyWithdraw {
        node: CorePort,
        station_generation: StationGeneration,
        qty: CompactEnergy,
    },
}

/// Substrate-effect kind tag for cancel-lane sweeps. One discriminant
/// per cancellable [`CoreEffect`] variant; the two in-place reservation
/// variants ([`CoreEffect::PortReserve`] and [`CoreEffect::PortEnergyReserve`])
/// are omitted because they are applied in-place at schedule-time
/// (never enqueued onto `effect_apply_queue` — verified at HEAD: the
/// only `enqueue_effect` callers push only the three substrate variants
/// below). Agent-side kind tags (e.g. drone Dispatch/Return) live on
/// the consumer's scheduler queue, not here.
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

/// The pure-core port observable projection (Phase 7c / #106): names
/// only substrate concepts — `{port, station_present, available,
/// push_enabled, available_energy, became_non_*}`. **No agent vocab**
/// (no coordinates, no network_id, no drone counts) — those are
/// composed consumer-side via
/// `factory_spatial::observable_join::PortSupplyJoined`
/// from the consumer's per-station index.
///
/// Captured **immediately after** the underlying substrate mutation
/// (e.g. a `PortWithdraw` item-count decrement) so any same-tick
/// earlier substrate effect on this station is already reflected.
/// `station_present == false` reproduces today's `config(station).is_none()`
/// early-return (no rebroadcast pushed by the spatial consumer).
///
/// Used by:
/// 1. [`AppliedPortWithdraw`] for the capacity-rebroadcast
///    reconstruction (joined consumer-side into `CapacityUpdate`).
/// 2. The post-#106 wake channel (`crate::world::Segment.port_observables`)
///    — every wake-source push site captures the post-mutation slot
///    state, and the spatial drain calls `wake()` per event.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PortObservable {
    pub port: CorePort,
    pub station_present: bool,
    pub available: u16,
    pub push_enabled: bool,
    pub available_energy: CompactEnergy,
    /// `true` iff the slot went from `item_count >= capacity` to
    /// `item_count < capacity` since the last per-slot consume.
    /// Today's intra-core belt-wake reads the per-slot bool storage
    /// destructively; this field carries the same signal for the
    /// spatial consumer.
    pub became_non_full: bool,
    /// `true` iff the slot went from empty to non-empty since the
    /// last per-slot consume.
    pub became_non_empty: bool,
}

/// Per-tick ephemeral record core appends during the effect-lane drain,
/// one per applied [`CoreEffect::PortWithdraw`], in exact application
/// order. **Not serialized** — pure within-tick scratch, consumed the
/// same tick by the capacity-rebroadcast reconstruction.
///
/// Phase 7c (#106): the embedded observable is the pure-core
/// [`PortObservable`] (was the mixed `PortSupplyObservable` pre-7c).
/// The 4 spatial-domain fields the legacy mixed observable carried
/// (`coordinates`, `network_id`, `available_local_drones`,
/// `available_global_drones`) are now joined consumer-side via
/// `factory_spatial::observable_join::PortSupplyJoined`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AppliedPortWithdraw {
    pub port: CorePort,
    pub item: ItemType,
    pub observable: PortObservable,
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
