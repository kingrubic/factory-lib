//! Generic, agent-agnostic effect seam.
//!
//! This module names ONLY
//! substrate concepts — `{port, node, item, energy, qty}` — and never
//! an agent (drone, bot, hand). Agent-side mutations (the drone
//! reservoir, scheduler wakes) live entirely in the consumer crate's
//! own per-segment scheduler-apply queue
//! (`factory_drone::segment_spatial_state::SchedulerApplyEvent`).
//! See [`closed-core-boundary.md`](../../../../docs/claude/closed-core-boundary.md)
//! §2.1 for the exhaustive seam vocabulary.
//!
//! Seam types:
//!
//! * [`CorePort`] — the belt-coupled port endpoint identity: a
//!   cross-segment `(SegmentId, PortId)` pair.
//! * [`CoreEffect`] — what the spatial layer pushes into core
//!   (substrate-effect lane). Exactly the three queueable effects
//!   `{PortWithdraw, PortDeposit, PowerBufferDrain}`; the seam's one
//!   reservation op is an in-place call (`apply_port_reserve`) with no
//!   queued variant. One enqueued
//!   entry = [`EnqueuedEffect`] (correlation + effect; the sweep tag is
//!   derived).
//! * [`EffectKind`] — substrate-only kind tag for cancel-lane sweeps.
//!   Exhaustive: `{EnergyWithdraw, Withdraw, Deposit}`. One discriminant
//!   per cancellable substrate-effect variant (the in-place reservation
//!   has no kind tag). Agent-side scheduler events use a
//!   separate kind enum
//!   (`factory_drone::segment_spatial_state::SchedulerEventKindTag`).
//! * [`PortObservable`] — the pure-core port-supply
//!   observable projection. Carries substrate-only fields
//!   (`{port, station_present, available, push_enabled,
//!   became_non_full, became_non_empty}`). Consumed
//!   by the `Segment.port_observables` wake channel (drained by
//!   `factory_drone::SpatialSim`'s commit-time + tick-time paths).
//! * The per-tick applied-withdraw log core appends — one
//!   `(StationId, StationGeneration)` record per applied
//!   [`CoreEffect::PortWithdraw`], naming the supplier station (plus its
//!   ABA stamp) whose capacity the spatial addon re-advertises in
//!   `post_core`. The addon re-snapshots that station live, so the log
//!   carries only the identity, not captured values. Lives on
//!   `crate::world::Segment` (drained via
//!   `crate::world::Segment::take_applied_port_withdraws`).
//! * [`StructuralEvent`] — the core→spatial port-lifecycle event.
//!
//! The cancel-lane wire carriers (`CancelOp` / `CancelFlightRef`) live
//! in `factory-drone` next to their subset sibling
//! `DemandExpired` — consumer vocabulary, never read by core (the
//! cancel sweeps here take a bare correlation + kind mask).

use factory_types::{
    CompactEnergy, ItemType, PortId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
    StationGeneration, StationId, StationSlotId,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Opaque-to-core correlation id. Equals `FlightInfo.request_id`: a
/// flight is created from exactly one `DemandRequest`, so one
/// `CoreCorrelationId` is shared by all of that flight's queued effects
/// (substrate AND spatial-side scheduler events). The cancel lane
/// sweeps a flight's queued events by correlation + per-domain
/// kind-mask (one flight ⇒
/// one request id; `RequestId` is monotonic per segment and never
/// reused in a session).
///
/// **Correlation namespace contract:** `CoreCorrelationId` is a
/// drone-`RequestId` namespace in production today, but the substrate
/// seam is namespace-agnostic by construction: the substrate
/// `PortDeposit` arm
/// ([`crate::world::Segment::apply_due_port_effects`]) never touches
/// the drone's `pending_requests` ledger. The demander-side cleanup is
/// a drone-private
/// `factory_drone::SchedulerEventKind::DeliveryCleanup { demander }`
/// event on `SegmentSpatialState.scheduler_apply_queue` (the enum
/// lives in `factory-drone`; only the drone subsystem can enqueue
/// this variant). A
/// second composition addon may therefore emit `PortDeposit` with
/// any `correlation` value (including ones colliding with live drone
/// requests) without disturbing the drone's pending ledger. Each
/// consumer owns its own correlation lookup; the substrate `correlation`
/// field carries the consumer-private id through the substrate seam
/// for the consumer's own post-drain pass.
///
/// See `docs/claude/closed-core-boundary.md` §5 for the full
/// extensibility analysis and the regression test
/// `crates/factory-drone/tests/composition.rs::substrate_port_deposit_does_not_touch_drone_pending_requests`.
pub type CoreCorrelationId = RequestId;

/// The belt-coupled port endpoint identity: a cross-segment reference
/// pairing a [`SegmentId`] with the segment-local [`PortId`]
/// `(station, slot)` (the `*Id` vs `*Ref` convention).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CorePort {
    pub segment: SegmentId,
    pub port: PortId,
}

/// A generic, agent-agnostic **queued** effect the spatial layer pushes
/// into core's per-segment `effect_apply_queue`. Every parameter the
/// apply needs is inline. Names ONLY substrate concepts — `{port,
/// buffer, item, energy, qty}`.
///
/// Holds exactly the three queueable substrate effects — one per
/// [`EffectKind`] discriminant (the cancel-lane sweep masks), with
/// [`EnqueuedEffect::kind`] derived from the variant, so a
/// kind/payload mismatch and a queued reservation are both
/// unrepresentable. The item-side reservation half of the seam
/// vocabulary (`PortReserve`) is applied **in
/// place** under the live segment lock —
/// [`crate::drone::SegmentPortState::apply_port_reserve`] —
/// never queued, so it has no variant here and (with no
/// enqueue→apply window) no ABA stamp. The energy side has **no
/// reservation at all** (GH #191): consumers hold their own
/// reservation ledgers and the queued [`Self::PowerBufferDrain`] is
/// generation-gated best-effort at apply.
///
/// **Station-slot ABA defense.** The two port variants
/// (`PortWithdraw`, `PortDeposit`) each carry a
/// `station_generation: StationGeneration` captured at enqueue time from the target
/// station's [`crate::utils::TombstonedArrays::generation`] sidecar on
/// `SegmentStationArrays`. Apply / cancel-release sites validate the
/// stamp against the current slot's generation and silently skip on
/// mismatch — the slot was reused between enqueue and apply
/// ([`crate::drone::station::SegmentStationArrays::remove_station`]
/// resets `slot_states[idx] = StationSlots::default()` at tombstone),
/// so the NEW
/// occupant's accounting must not be touched. `station_generation` is
/// the supplier station for `PortWithdraw`, the
/// demander station for `PortDeposit`. [`Self::PowerBufferDrain`] is
/// **double**-generation-gated: the owner-station stamp
/// (`owner_generation`, the same #119 discipline) AND the buffer's own
/// [`PowerBufferGeneration`] claim — see the variant doc. The in-place
/// reservation is applied under the live segment lock, so it has no
/// ABA window and needs no stamp.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum CoreEffect {
    /// `-= item_count` (clears outgoing reservation; sets
    /// `became_non_full` iff was full). Appends a
    /// `(station, generation)` record to the per-tick applied-withdraw
    /// log so the spatial addon re-advertises the supplier's capacity in
    /// `post_core`. No wake. Carried with [`EffectKind::Withdraw`].
    ///
    /// `station_generation` is the supplier station's generation at
    /// enqueue time (PUSH=src, PULL=dst). Apply silently skips if the
    /// supplier was tombstoned since enqueue (station-slot ABA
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
    /// (station-slot ABA defense).
    PortDeposit {
        port: CorePort,
        station_generation: StationGeneration,
        item: ItemType,
        qty: u16,
    },
    /// Drain `amount` from a segment-local consumer-agnostic power
    /// buffer ([`crate::power::PowerBufferArrays`], GH #191) — the
    /// flight-tied trip-energy debit. **Generation-gated best-effort**:
    /// the wave-head apply
    /// ([`crate::world::Segment::apply_due_port_effects`]) no-ops
    /// unless BOTH gates pass, then clamps to the available charge
    /// (`PowerBufferArrays::drain_checked`). No wake, no dirty mark.
    /// Carried with [`EffectKind::EnergyWithdraw`].
    ///
    /// The double gate (#119 discipline, #191 review r2):
    /// * `(owner, owner_generation)` — the flight's owner station
    ///   (`flight.src.local` on `flight.src.segment`, where this
    ///   effect is bucketed under the co-segment constraint), stamped
    ///   at enqueue. Removed-owner cancels are future-stamped
    ///   (`removal + drone_pipeline_delay`), so an owner removed after
    ///   enqueue can have its dispatch-tick drain fire before the
    ///   cancel sweep arrives — the owner gate no-ops that drain so a
    ///   killed flight never spends charge.
    /// * `(buffer, buffer_generation)` — the committed drain target,
    ///   stamped ONCE at the server's flight commit from the live
    ///   station `power_source` link and carried (never re-derived at
    ///   ingest/restore — the link is mutable). A buffer removed (or
    ///   removed-and-reused) since commit deterministically no-ops on
    ///   every peer.
    ///
    /// There is no core-side energy reservation backing this drain
    /// (`PortEnergyReserve` was deleted with no successor): the
    /// server's commit gate + server-only per-buffer ledger own
    /// overcommit prevention, and the clamp keeps a marginal race
    /// best-effort rather than negative.
    ///
    /// The agent-side dispatch bookkeeping (e.g. the drone reservoir
    /// decrement) is a separate spatial-side event on the consumer's
    /// `scheduler_apply_queue`, NOT this substrate effect.
    PowerBufferDrain {
        buffer: PowerBufferId,
        buffer_generation: PowerBufferGeneration,
        owner: StationId,
        owner_generation: StationGeneration,
        amount: CompactEnergy,
    },
}

/// Substrate-effect kind tag for cancel-lane sweeps. Bijective with
/// [`CoreEffect`]'s variants ([`EnqueuedEffect::kind`] is the derived
/// witness); the in-place reservation (`apply_port_reserve`) has no
/// tag — and no queued variant
/// to tag. Agent-side kind tags (e.g. drone
/// Dispatch/Return) live on the consumer's scheduler queue, not here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum EffectKind {
    /// Tag for [`CoreEffect::PowerBufferDrain`] (the flight-tied
    /// trip-energy debit; the tag name predates the #191 buffer swap
    /// and stays — the semantic is unchanged: energy leaves at
    /// dispatch).
    EnergyWithdraw,
    /// Tag for [`CoreEffect::PortWithdraw`].
    Withdraw,
    /// Tag for [`CoreEffect::PortDeposit`].
    Deposit,
}

/// One queued effect: correlation + the effect.
/// The cancel-lane sweep tag is derived from the
/// payload variant ([`Self::kind`]), not stored — a kind/payload
/// mismatch is unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct EnqueuedEffect {
    pub correlation: CoreCorrelationId,
    pub effect: CoreEffect,
}

impl EnqueuedEffect {
    /// The cancel-lane sweep tag, derived from the payload variant
    /// (bijective — see [`EffectKind`]).
    #[inline]
    pub fn kind(&self) -> EffectKind {
        match self.effect {
            CoreEffect::PortWithdraw { .. } => EffectKind::Withdraw,
            CoreEffect::PortDeposit { .. } => EffectKind::Deposit,
            CoreEffect::PowerBufferDrain { .. } => EffectKind::EnergyWithdraw,
        }
    }
}

/// The pure-core port observable projection: names
/// only substrate concepts — `{port, station_present, available,
/// push_enabled, became_non_*}`. **No agent vocab**
/// (no coordinates, no network_id, no drone counts, and — since
/// GH #191 — no energy: station trip energy is a consumer-composed
/// join of the spatial `power_source` link with the segment
/// `PowerBufferArrays` charge, made at `CapacityUpdate`/demand-gen
/// build, not a substrate observable).
///
/// Captured **immediately after** the underlying substrate mutation
/// (e.g. a `PortDeposit` item-count increment) so any same-tick
/// earlier substrate effect on this station is already reflected.
/// `station_present == false` reproduces today's `config(station).is_none()`
/// early-return.
///
/// Consumed by the wake channel
/// (`crate::world::Segment.port_observables`) — every wake-source push
/// site captures the post-mutation slot state, and the spatial drain
/// calls `wake()` per event. (The capacity rebroadcast no longer reads
/// a captured observable: it re-snapshots each withdrawn-from station
/// live in `post_core` from the applied-withdraw identity log.)
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PortObservable {
    pub port: CorePort,
    pub station_present: bool,
    pub available: u16,
    pub push_enabled: bool,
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

/// A **deposit bounce** report — the substrate's "this `PortDeposit`
/// could not land" signal, the deposit-side analog of the
/// applied-withdraw log. Pushed by the wave-head
/// [`crate::world::Segment::apply_due_port_effects`] when a queued
/// `PortDeposit` survives the station-slot ABA gate (the demander slot
/// is still live) but its slot has been **re-typed** since the flight
/// was scheduled (`slot_item_type != Some(item)`). On a bounce the
/// deposit applies **no** `add_items` and skips the wake — it reports
/// here instead of committing a cross-item phantom (the deposit-side
/// mirror of the [`CoreEffect::PortWithdraw`] cross-item guard).
///
/// **Core stays flight-ignorant.** The report names only the substrate
/// (`{correlation, item, qty, station, slot}`): the demander port that
/// could not receive (`station`/`slot` are segment-local — the owning
/// segment is implicit, it is the segment this log lives on), the cargo
/// (`item`/`qty`) that did not land, and the opaque
/// [`CoreCorrelationId`] the consumer uses to recover the flight (hence
/// the origin) for its server-authoritative react. Core never learns
/// the flight, the pair, or the origin — see `correlation`'s namespace
/// contract above. Self-contained (carries `item`/`qty`) so the
/// consumer's react needs no flight-row read for the cargo, mirroring
/// the self-contained `CancelOp` philosophy.
///
/// **Transient** — recomputed deterministically each tick, drained once
/// per tick by the consumer's `post_core`
/// ([`crate::world::Segment::take_deposit_bounces`]), `#[rkyv(with =
/// Skip)]` on the field so it is excluded from snapshot / save /
/// `state_hash`. Empty at every tick boundary by construction (the
/// sibling of the applied-withdraw log).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DepositBounce {
    /// The opaque per-flight correlation (`= RequestId` in the drone
    /// namespace; see [`CoreCorrelationId`]) the bounced
    /// `PortDeposit` carried. The consumer recovers the flight from it.
    pub correlation: CoreCorrelationId,
    /// The item type the deposit would have added.
    pub item: ItemType,
    /// The quantity the deposit would have added.
    pub qty: u16,
    /// The demander station the deposit targeted (segment-local; the
    /// segment is the one this log lives on).
    pub station: StationId,
    /// The demander slot the deposit targeted.
    pub slot: StationSlotId,
}

/// Generic core→spatial port-lifecycle event.
///
/// Produced by core's mutation pipeline onto the universe-level
/// `structural_log` (today only `PortRemoved` is emitted — on station
/// removal in `crate::world::mutation`); consumers drain it via
/// `Universe::drain_structural_log` /
/// `Universe::drain_structural_log_per_commit` (e.g. the drone
/// scheduler prunes pending requests targeting a removed port).
/// `PortAdded` / `PortConfigChanged` are reserved seam vocabulary with
/// no current producer. In particular, slot-config changes (item type /
/// mode) drive their supplier-cache invalidation through
/// `CommitResult.slot_config_changes` (an in-process commit-time
/// channel) rather than this release-mode log, because bare slot-config
/// commits are legal and the log forbids bare-commit producers — see the
/// config-change-invalidation rationale on `CommitResult.slot_config_changes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum StructuralEvent {
    PortAdded(CorePort),
    PortRemoved(CorePort),
    PortConfigChanged(CorePort),
}
