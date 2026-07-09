//! Segment-local **scheduler-facing** per-segment state and the
//! cross-struct drone free fns.
//!
//! [`SegmentSpatialState`]
//! (drone IPC queues + the pending-request reservation ledger) plus the
//! disjoint-`&mut` `port`/`spatial` free fns ([`apply_scheduler_event`],
//! `generate_demand_requests`, `process_station_demand_requests`,
//! `maybe_broadcast_capacity_updates`, `broadcast_station_capacity`).
//! The substrate effect apply is **core-owned**:
//! `factory_core::world::Segment::apply_due_port_effects` drains and
//! applies the `effect_apply_queue` at the wave head.
//! The belt-coupled [`SegmentPortState`] core port endpoint lives in
//! `factory_core::port::state`; the free fns reach it through
//! that module.

use std::collections::BTreeMap;

use factory_core::power::PowerBufferArrays;
use factory_types::{
    CompactEnergy, DroneNetworkId, RequestId, SegmentId, SlotBankGeneration, SlotBankId,
    SlotBankRef, SlotId, Ticks, TransportCostConfigId, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::construction::GhostArrays;
use crate::messages::{CapacityUpdate, DemandRequest};
use crate::policy::{
    DEMAND_REQUEST_SLACK, DEMAND_REQUEST_TIMEOUT, SUB_THRESHOLD_DEMAND_RETRY_TICKS,
};
use crate::queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
use crate::segment_station_spatial_index::SegmentStationSpatialIndex;
use crate::transport_cost;
use factory_core::port::effect::{CoreCorrelationId, CorePort};
use factory_core::port::state::SegmentPortState;
use factory_core::utils::TombstonedArrays;

// =============================================================================
// SchedulerApplyEvent — spatial-side agent-domain queue entries
// (the agent-vocab counterpart of core's substrate CoreEffect queue)
// =============================================================================

/// Spatial-internal scheduler events drained at the same tick as the
/// substrate's `effect_apply_queue`. Carries the drone-domain
/// mutations: the dispatch-tick reservoir decrement and the
/// return-tick reservoir increment + scheduler wake.
///
/// Stays entirely spatial — `factory-core` never sees these. The
/// per-tick drain runs after the substrate effect drain inside the
/// same per-segment lock acquisition (see
/// [`apply_scheduler_event`] + the pre-phase drain in
/// `SpatialSim::pre_core`).
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SchedulerApplyEvent {
    /// Same `CoreCorrelationId` as the substrate effects for this
    /// flight — one flight ⇒ one correlation, so the cancel-lane
    /// sweep (per [`SegmentSpatialState::sweep_scheduler_events`])
    /// filters consistently across substrate + spatial queues.
    pub correlation: CoreCorrelationId,
    pub kind: SchedulerEventKind,
}

/// Spatial-side agent-domain event kind. The per-agent mutations live
/// in this consumer-owned queue, entirely outside the substrate seam.
///
/// **Station-slot ABA defense.** `Dispatch` and
/// `Return` carry a `station_generation: SlotBankGeneration` captured at flight
/// commit from the owner station's `SlotBankArrays.generations[idx]`.
/// `apply_scheduler_event` validates `is_valid(owner) && generation ==
/// stamp` before any reservoir mutation / wake; mismatch silently
/// skips. Mirrors the substrate defense on `CoreEffect::{PortWithdraw,
/// PortDeposit, PowerBufferDrain}`. `DeliveryCleanup` is
/// NOT stamped — the `SpatialSim::consume_structural` retain on
/// station removal clears the demander's `pending_requests` before any
/// queued `DeliveryCleanup` can fire, so the
/// `pending_requests.remove(correlation)` lookup returns `None` and
/// the cleanup short-circuits on ABA.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SchedulerEventKind {
    /// Dispatch-tick reservoir decrement
    /// (`dispatch_drone_for_mode`). The energy debit rides the
    /// substrate `CoreEffect::PowerBufferDrain`; this event handles
    /// only the agent-side reservoir bookkeeping. No wake.
    ///
    /// `station_generation` is the owner station's generation at
    /// flight commit (station-slot ABA defense).
    /// Apply silently skips if the owner was tombstoned/reused since
    /// the event was enqueued.
    Dispatch {
        owner: PortId,
        station_generation: SlotBankGeneration,
        mode: TransportMode,
    },
    /// Return-tick reservoir increment + owner wake
    /// (`return_drone_for_mode`). No substrate effect at return-tick
    /// (a bare drone return moves nothing in the item/energy graph).
    ///
    /// `station_generation` is the owner station's generation at
    /// flight commit. Apply silently skips on
    /// ABA — no reservoir increment, no wake. For Converted
    /// re-queue, the original generation is preserved by reusing the
    /// swept Return event verbatim (`SpatialSim::cancel` step 5) —
    /// reading the generation at cancel-apply time would stamp NEW's
    /// gen if owner was already reused, defeating the gate.
    Return {
        owner: PortId,
        station_generation: SlotBankGeneration,
        mode: TransportMode,
    },
    /// Delivery-tick demander-side cleanup.
    /// Carries the demander's [`PortId`] (== the substrate
    /// `PortDeposit`'s port at the same `(segment, tick, correlation)`).
    /// `apply_scheduler_event`'s arm removes the matching
    /// `pending_requests` entry and clears the demander slot's
    /// `reserved_incoming`. The cleanup is deliberately NOT inlined
    /// in the substrate `PortDeposit` arm — that would be a
    /// drone-namespace lookup at a substrate-named seam (a footgun for
    /// a hypothetical second composition addon that emits
    /// `PortDeposit` with a colliding correlation). Routing the
    /// cleanup through the drone-private `scheduler_apply_queue`
    /// gives the substrate seam genuine namespace isolation by
    /// construction (the enum lives in `factory-drone` — only the
    /// drone subsystem can enqueue this variant).
    ///
    /// Unstamped: the `consume_structural` retain on station removal
    /// clears the demander's `pending_requests` entry
    /// before any queued `DeliveryCleanup` can fire, so the lookup
    /// returns `None` and the cleanup short-circuits on ABA.
    DeliveryCleanup { demander: PortId },
}

/// Discriminant-only tag for [`SegmentSpatialState::sweep_scheduler_events`]
/// cancel-lane masking. Parallels [`factory_core::port::EffectKind`]'s
/// role for the substrate queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SchedulerEventKindTag {
    Dispatch,
    Return,
    DeliveryCleanup,
}

impl SchedulerEventKind {
    /// Discriminant tag for cancel-lane masking.
    #[inline]
    pub fn tag(&self) -> SchedulerEventKindTag {
        match self {
            SchedulerEventKind::Dispatch { .. } => SchedulerEventKindTag::Dispatch,
            SchedulerEventKind::Return { .. } => SchedulerEventKindTag::Return,
            SchedulerEventKind::DeliveryCleanup { .. } => SchedulerEventKindTag::DeliveryCleanup,
        }
    }
}

// Bring PortId into local scope for SchedulerEventKind's enum variants
// without disturbing the existing TransportMode import above.
use factory_types::PortId;

// =============================================================================
// SegmentSpatialState — the scheduler-facing per-segment state
// =============================================================================

/// Segment-local **scheduler-facing** state: drone IPC queues + the
/// pending-request reservation ledger.
///
/// `PartialEq` is manual (below) instead of derived so the debug-only
/// `scheduler_events_drain_count` field doesn't poison snapshot
/// round-trip equality checks (it's a transient runtime invariant,
/// not part of canonical state — same logical exclusion as the
/// existing `#[rkyv(with = Skip)]` on it).
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentSpatialState {
    /// IPC queues for communication with drone networks.
    drone_queues: DroneQueues,
    /// Pending logistics requests for rejection handling.
    ///
    /// **BTreeMap** for deterministic iteration. `retain()` over this map
    /// has observable side effects (clears reservations, wakes stations);
    /// HashMap iteration order would couple lockstep peers to per-process
    /// hash seeds.
    ///
    /// Serialized so save/load preserves the demander-side bookkeeping for
    /// in-flight drone trips. This keeps `reserved_incoming` on station slots
    /// in sync with the network's `pending_demands` / `pending_dispatches` /
    /// `flight_arrays`, which are also serialized and reference the same
    /// [`RequestId`]s.
    pending_requests: BTreeMap<RequestId, PendingRequest>,
    /// Per-station spatial column-mirror (`coordinates` /
    /// `network_ids` / wake state / drone reservoir). Column-mirror
    /// only:
    /// `factory-core` owns the `SlotBankId` lifecycle; this index is
    /// written in lockstep by
    /// [`crate::SpatialSim::commit_segment_batch_paired`]. Lockstep
    /// invariant: `station_index.len() == port_state.slot_banks().len()`.
    station_index: SegmentStationSpatialIndex,
    /// Spatial-side per-tick scheduler apply queue.
    /// Carries the drone-domain mutations
    /// — dispatch-tick reservoir decrement
    /// and return-tick reservoir increment + scheduler wake. The
    /// substrate queue (`SegmentPortState::effect_apply_queue`) names
    /// exactly the three queueable effects `{PortWithdraw, PortDeposit,
    /// PowerBufferDrain}`. Drained each tick by `SpatialSim::pre_core`'s
    /// pre-phase drain — BEFORE the substrate effects, which core
    /// applies later at the wave head
    /// (`Segment::apply_due_port_effects`; the spatial-before-substrate
    /// order is state-equivalent — disjoint saturating fields, see the
    /// factory-composition module doc). Cancel-lane sweeps it
    /// in parallel to the substrate sweep via
    /// [`Self::sweep_scheduler_events`].
    ///
    /// **BTreeMap** for deterministic per-tick iteration (same
    /// rationale as `pending_requests`). rkyv'd so save/load preserves
    /// pending dispatches/returns across snapshots.
    scheduler_apply_queue: BTreeMap<Ticks, Vec<SchedulerApplyEvent>>,
    /// Per-segment construction-ghost SoA storage. Holds the
    /// renderable row for each ghost this segment originated, mutated
    /// through [`Self::ghosts_mut`] by the construction decider / mirror /
    /// apply seams. Rides the existing `segment_spatial` snapshot / resync
    /// / per-world-checksum plumbing.
    ghosts: GhostArrays,
    /// Channel-ownership debug counter for
    /// [`Self::drain_scheduler_events_at`].
    /// Counts per-tick drains; reset by
    /// [`Self::reset_per_tick_drain_counters`] (driver-invoked from
    /// `SpatialSim::pre_core` at tick start). A second tick-time call
    /// fires `debug_assert!` pointing at the channel-ownership contract:
    /// each core→addon channel has **exactly one** consuming addon per
    /// orchestrator tick (see [`crate::composition::Addon`]); a second
    /// drainer silently gets an empty Vec without this guard. Mirrors
    /// the [`factory_core::world::Universe::drain_structural_log`]
    /// drain-once guard for the addon's per-segment side.
    /// `#[cfg(debug_assertions)]` — zero release cost.
    /// `#[rkyv(with = Skip)]` — excluded from save / `state_hash`
    /// (transient runtime invariant).
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    scheduler_events_drain_count: u8,
}

impl Default for SegmentSpatialState {
    fn default() -> Self {
        Self::new()
    }
}

impl PartialEq for SegmentSpatialState {
    fn eq(&self, other: &Self) -> bool {
        // `scheduler_events_drain_count` is intentionally skipped —
        // it's a debug-only transient channel-ownership counter
        // that's reset per tick by
        // `SpatialSim::pre_core`. Snapshot round-trip equality must
        // not depend on its value (rkyv `Skip` deserializes it to 0
        // regardless of the source's runtime value).
        self.drone_queues == other.drone_queues
            && self.pending_requests == other.pending_requests
            && self.station_index == other.station_index
            && self.scheduler_apply_queue == other.scheduler_apply_queue
            && self.ghosts == other.ghosts
    }
}

impl SegmentSpatialState {
    /// Creates a new empty spatial state.
    pub fn new() -> Self {
        Self {
            drone_queues: DroneQueues::new(),
            pending_requests: BTreeMap::new(),
            station_index: SegmentStationSpatialIndex::new(),
            scheduler_apply_queue: BTreeMap::new(),
            ghosts: GhostArrays::new(),
            #[cfg(debug_assertions)]
            scheduler_events_drain_count: 0,
        }
    }

    /// This segment's construction-ghost SoA storage.
    pub fn ghosts(&self) -> &GhostArrays {
        &self.ghosts
    }

    /// Mutable access to this segment's construction-ghost SoA storage —
    /// the placement/teardown seam the `SpatialSim` construction decider
    /// (server) and mirror-apply (client) write through.
    pub fn ghosts_mut(&mut self) -> &mut GhostArrays {
        &mut self.ghosts
    }

    // =========================================================================
    // SchedulerApplyEvent queue (the spatial side of the split
    // substrate / spatial effect queues)
    // =========================================================================

    /// Enqueues a spatial-side scheduler event at `tick`. Called by
    /// [`crate::SpatialSim::enqueue_flight_events`] (dispatch-tick and
    /// return-tick events for a freshly-emitted flight) and by
    /// [`crate::SpatialSim::cancel`]'s Converted re-queue (return-tick
    /// event at the new return tick).
    pub fn enqueue_scheduler_event(&mut self, tick: Ticks, event: SchedulerApplyEvent) {
        self.scheduler_apply_queue
            .entry(tick)
            .or_default()
            .push(event);
    }

    /// Drains all spatial-side scheduler events for `tick`. Empty
    /// vec if none pending. Called by `SpatialSim::pre_core`'s
    /// pre-phase drain in
    /// parallel to the substrate drain.
    ///
    /// **Channel-ownership contract:**
    /// at most one orchestrator-side caller (composition addon) may
    /// drain this channel per orchestrator tick. The drain counter is
    /// debug-asserted: a second tick-time call fires `debug_assert!`.
    /// Reset per tick by [`Self::reset_per_tick_drain_counters`] (driver-
    /// invoked from [`crate::SpatialSim::reset_segment_spatial_drain_counters`]
    /// inside `SpatialSim::pre_core`). Mirrors the
    /// [`factory_core::world::Universe::drain_structural_log`]
    /// drain-once guard for the addon's per-segment side.
    ///
    /// **Stale-key check:** every key strictly before `tick`
    /// (serial tick order, [`factory_types::tick_is_after`] — wrap-safe)
    /// must already have been drained — a remaining earlier key is an
    /// event that can never fire (each drain removes only its own key).
    /// All producers are drone-internal (flight commit, Converted
    /// re-queue), so a stale entry means a past-stamped enqueue bug or
    /// a missed per-tick drain. Debug-asserted; drain ticks must be
    /// visited in serially nondecreasing order.
    pub fn drain_scheduler_events_at(&mut self, tick: Ticks) -> Vec<SchedulerApplyEvent> {
        #[cfg(debug_assertions)]
        {
            self.scheduler_events_drain_count = self.scheduler_events_drain_count.saturating_add(1);
            debug_assert!(
                self.scheduler_events_drain_count == 1,
                "SegmentSpatialState::drain_scheduler_events_at called {} times this \
                 orchestrator tick — channel-ownership contract violated. At most one \
                 composition addon may drain `scheduler_apply_queue` per tick (see Addon \
                 docs in factory-drone::composition). Tick argument: {tick}.",
                self.scheduler_events_drain_count
            );
        }
        debug_assert!(
            !self
                .scheduler_apply_queue
                .keys()
                .any(|k| factory_types::tick_is_after(tick, *k)),
            "stale scheduler_apply_queue entry before drain tick {tick} (first stale: {:?}) — a \
             scheduler event was enqueued for a tick whose drain already ran and can never be \
             applied (past-stamped enqueue, or a missed per-tick drain).",
            self.scheduler_apply_queue
                .iter()
                .find(|(k, _)| factory_types::tick_is_after(tick, **k))
                .map(|(k, v)| (*k, v.len()))
        );
        self.scheduler_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Reset the per-tick drain counter that backs
    /// [`Self::drain_scheduler_events_at`]'s channel-ownership debug-
    /// assert. Invoked per-segment
    /// by `SpatialSim::pre_core` at tick start (via
    /// [`crate::SpatialSim::reset_segment_spatial_drain_counters`]).
    /// No-op outside debug builds.
    pub fn reset_per_tick_drain_counters(&mut self) {
        #[cfg(debug_assertions)]
        {
            self.scheduler_events_drain_count = 0;
        }
    }

    /// Cancel-lane sweep: removes every entry matching `correlation`
    /// whose kind tag is in `kinds`, **and returns the swept entries**.
    /// Parallels [`factory_core::port::SegmentPortState::sweep_effects`]
    /// for the substrate queue; called by `SpatialSim::cancel`'s sweep
    /// loop in the same per-segment iteration that sweeps the substrate
    /// side.
    ///
    /// The swept entries are returned so
    /// `SpatialSim::cancel`'s `Converted` re-queue can reuse the
    /// original swept Return event's `station_generation` stamp
    /// verbatim — re-reading the generation at cancel-apply time would
    /// stamp NEW's gen if the owner had already been
    /// removed-and-readded by then, defeating the ABA gate.
    #[must_use = "the swept entries carry original station_generation stamps that the \
                  Converted re-queue must preserve; ignore the return only if no \
                  re-queue is needed for this disposition"]
    pub fn sweep_scheduler_events(
        &mut self,
        correlation: CoreCorrelationId,
        kinds: &[SchedulerEventKindTag],
    ) -> Vec<SchedulerApplyEvent> {
        if kinds.is_empty() {
            return Vec::new();
        }
        let mut swept = Vec::new();
        for events in self.scheduler_apply_queue.values_mut() {
            events.retain(|e| {
                let matches =
                    e.correlation == correlation && kinds.iter().any(|k| e.kind.tag() == *k);
                if matches {
                    swept.push(*e);
                    false
                } else {
                    true
                }
            });
        }
        self.scheduler_apply_queue.retain(|_, v| !v.is_empty());
        swept
    }

    /// Counts pending `Dispatch` events for `(station, mode)` across all
    /// tick buckets. A pending dispatch is a scheduler-committed flight
    /// whose `Dispatch` event has been enqueued onto the per-segment
    /// `scheduler_apply_queue` via [`Self::enqueue_scheduler_event`] but
    /// has not yet fired (would be drained by
    /// [`Self::drain_scheduler_events_at`]). The
    /// `available_drones` reservoir on the spatial index is **only
    /// decremented at apply-tick** (`dispatch_tick = T_decide +
    /// drone_pipeline_delay`), so between `T_decide` and `dispatch_tick`
    /// the reservoir over-counts by the pending-dispatches total.
    ///
    /// Used by [`crate::SpatialSim::apply_station_drone_count_change`]
    /// to floor a player drone-count reduction at `in_flight +
    /// pending_dispatches` — without this floor, a `Remove`/`Set` in
    /// the window can validly drop `available` to 0 (since the player
    /// only sees `available + in_flight` as the floor), and the later
    /// `Dispatch` event will trip the dispatch-time contract gate in
    /// [`apply_scheduler_event`] or, in release, ship a phantom
    /// flight with no drone departed.
    ///
    /// O(N) in queue size. Two callers: the player-paced
    /// `apply_station_drone_count_change` ingress, and the
    /// enqueue-time availability gate in `SpatialSim::enqueue_outputs`
    /// — once per unique
    /// `(owner station, mode)` per server tick, so this scan IS on the
    /// per-tick path; revisit the linear walk if queue depth grows.
    /// Production servers see ~10s of pending dispatches per segment
    /// in steady state; bound is `scheduler_apply_queue.total_events()`.
    pub fn count_pending_dispatches(&self, station: SlotBankId, mode: TransportMode) -> u16 {
        let mut count: u32 = 0;
        for events in self.scheduler_apply_queue.values() {
            for event in events {
                if let SchedulerEventKind::Dispatch {
                    owner,
                    mode: event_mode,
                    ..
                } = event.kind
                    && owner.bank == station
                    && event_mode == mode
                {
                    count = count.saturating_add(1);
                }
            }
        }
        // Cap at u16::MAX. In practice the conservation invariant
        // `available + in_flight == drone_count <= u16::MAX` plus the
        // scheduler's per-tick SupplierCache decrement keeps
        // pending_dispatches well below u16::MAX, but be defensive.
        u16::try_from(count).unwrap_or(u16::MAX)
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    pub fn drone_queues(&self) -> &DroneQueues {
        &self.drone_queues
    }

    pub fn drone_queues_mut(&mut self) -> &mut DroneQueues {
        &mut self.drone_queues
    }

    pub fn pending_requests(&self) -> &BTreeMap<RequestId, PendingRequest> {
        &self.pending_requests
    }

    pub fn pending_requests_mut(&mut self) -> &mut BTreeMap<RequestId, PendingRequest> {
        &mut self.pending_requests
    }

    /// At flight commit, a `DeliveryCleanup` enqueue extends
    /// the demander's pending-request deadline to the delivery tick +
    /// [`DEMAND_REQUEST_SLACK`] (never shortened — `tick_later`), so a
    /// legitimately long flight outlives the base
    /// [`DEMAND_REQUEST_TIMEOUT`] without tripping the message-loss
    /// sweep. Called by BOTH flight-commit ingress paths (server batch
    /// enqueue + client wire-ingest) under the demander's spatial lock,
    /// at the same tick, from the same wire-carried delivery tick —
    /// lockstep-symmetric by construction. No-op for non-cleanup event
    /// kinds or a missing pending entry (synchronous test paths).
    pub fn note_delivery_cleanup_enqueued(&mut self, tick: Ticks, event: &SchedulerApplyEvent) {
        if matches!(event.kind, SchedulerEventKind::DeliveryCleanup { .. })
            && let Some(pr) = self.pending_requests.get_mut(&event.correlation)
        {
            pr.deadline =
                factory_types::tick_later(pr.deadline, tick.wrapping_add(DEMAND_REQUEST_SLACK));
        }
    }

    /// Read access to the per-station spatial column-mirror
    /// (`coordinates` / `network_id`). **Public** so `factory-client`'s
    /// station cache-sync (`SyncFromSegmentAndSpatial`) can join these
    /// onto core's `StationInfo` fields cross-crate.
    pub fn station_index(&self) -> &SegmentStationSpatialIndex {
        &self.station_index
    }

    /// Mutable access to the per-station spatial column-mirror — used by
    /// [`crate::SpatialSim::commit_segment_batch_paired`] to mirror
    /// station adds in lockstep with core's `SlotBankArrays`.
    pub(crate) fn station_index_mut(&mut self) -> &mut SegmentStationSpatialIndex {
        &mut self.station_index
    }

    /// Generates a new unique request ID via monotonic counter.
    pub fn next_request_id(&mut self) -> RequestId {
        self.drone_queues.next_request_id()
    }
}

// =============================================================================
// Cross-struct operations: free fns taking disjoint `&mut` borrows of
// the core-owned port endpoint (`port: &mut SegmentPortState`) and the
// spatial-owned state (`spatial: &mut SegmentSpatialState`), so the
// substrate and scheduler halves can be mutated together without a
// shared owner struct.
// =============================================================================

/// Applies a single spatial-side [`SchedulerApplyEvent`] against this
/// segment's spatial state — the agent-domain half of the
/// substrate/scheduler split (the substrate half is core-owned:
/// `Segment::apply_due_port_effects` at the wave head).
/// Called by `SpatialSim::pre_core`'s per-segment drain, after the
/// cancel sweeps and **before** the wave applies the same tick's
/// substrate effects. The spatial-before-substrate order is
/// state-equivalent: every spatial/substrate pair touches disjoint
/// saturating fields (reservoir vs cargo slot; DeliveryCleanup's
/// `reserved_incoming` clear vs the deposit's `item_count`), and
/// nothing executes between this drain and the wave-head apply that
/// reads either half.
///
/// Per-kind effect:
/// * `Dispatch { owner, station_generation, mode }` —
///   `dispatch_drone_for_mode` (reservoir decrement). **No wake**.
///   ABA gate: silently skip if `!is_valid(owner) || generation != stamp`
///   (the owner was tombstoned/reused between enqueue and apply; NEW
///   must not have its reservoir decremented).
/// * `Return { owner, station_generation, mode }` —
///   `return_drone_for_mode` (reservoir increment) + `wake(owner.station)`.
///   ABA gate: silently
///   skip on ABA — no reservoir increment, no wake.
/// * `DeliveryCleanup { demander }` —
///   `pending_requests.remove(&event.correlation)` + (if Some)
///   `slot_clear_incoming_reservation` on the demander slot.
///   Drone-private (the enum variant lives in
///   `factory-drone`). No wake — the paired substrate `PortDeposit`
///   wakes the deposit-target station already (same `(segment, tick)`;
///   the deposit applies at the wave head, after this cleanup — the
///   two touch disjoint fields, so the order is state-equivalent).
///   The `port` parameter is required
///   here to call `slot_clear_incoming_reservation`. Unstamped: the
///   `consume_structural` retain on station removal clears the
///   demander's `pending_requests` before any queued `DeliveryCleanup`
///   can fire, so the `remove(correlation)` lookup returns `None` on
///   ABA and the cleanup short-circuits.
///
/// No `owner.segment != segment` guard — scheduler events are always
/// enqueued onto the appropriate segment (Dispatch/Return on
/// `flight.src.segment` per the owner contract; `DeliveryCleanup` on
/// the demander segment per `SpatialSim::enqueue_flight_events`'s
/// per-direction routing). There is no misrouting path that needs a
/// defensive guard.
pub fn apply_scheduler_event(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    _segment: SegmentId,
    current_tick: Ticks,
    event: &SchedulerApplyEvent,
) {
    match event.kind {
        SchedulerEventKind::Dispatch {
            owner,
            station_generation,
            mode,
        } => {
            // Station-slot ABA defense on the
            // spatial seam. Skip silently if the owner was tombstoned
            // or reused between enqueue and apply. Mirrors the
            // substrate apply gate in
            // `Segment::apply_due_port_effects`. Without
            // this, `dispatch_drone_for_mode(NEW_owner, mode)` would
            // decrement NEW's reservoir for a flight that targeted OLD.
            // Both `is_valid` AND generation are required — generation
            // alone matches a tombstoned-but-not-yet-reused slot
            // (`generations[idx]` only bumps on REUSE, not on tombstone).
            if !port
                .slot_banks
                .slot_bank_aba_ok(owner.bank, station_generation)
            {
                return;
            }
            // Contract gate: the scheduler must not commit a
            // match against a supplier with no available drone. A
            // `false` here means a phantom flight — the corresponding
            // `PortWithdraw` + `PowerBufferDrain` substrate effects
            // already drained items + energy without a drone actually
            // departing, and the matching `Return` will later
            // increment the reservoir for a drone that never left.
            // `debug_assert!` (not `assert!`) — fires under
            // `sanity-check` / `--all-features` (where the test matrix
            // runs) but costs nothing in release. Permanent regression
            // gate.
            let ok = spatial
                .station_index
                .dispatch_drone_for_mode(owner.bank, mode);
            debug_assert!(
                ok,
                "Scheduled Dispatch fired with no available drone for \
                 station {:?} mode {:?} at tick {} — contract violation \
                 (the scheduler shouldn't have committed this match). \
                 Possible causes: (a) PRE-Dispatch CapacityUpdate broadcast \
                 over-counted available_drones; (b) a mutation \
                 invalidated the dispatch but failed to enqueue cancellation. \
                 Investigate by tracing back the originating FlightInfo's \
                 schedule-time supplier state.",
                owner.bank, mode, current_tick,
            );
        }
        SchedulerEventKind::Return {
            owner,
            station_generation,
            mode,
        } => {
            // Same ABA defense as Dispatch.
            // Skip silently if owner was tombstoned/reused — no
            // reservoir increment, no wake on NEW. For Converted
            // re-queue (`SpatialSim::cancel` step 5), the original
            // stamp is preserved by reusing the swept Return event
            // verbatim, so the gate fires correctly even on the
            // re-queued event.
            if !port
                .slot_banks
                .slot_bank_aba_ok(owner.bank, station_generation)
            {
                return;
            }
            spatial
                .station_index
                .return_drone_for_mode(owner.bank, mode);
            spatial.station_index.wake(owner.bank);
        }
        SchedulerEventKind::DeliveryCleanup { demander } => {
            // Drone-private cleanup for a
            // successfully-delivered flight. The paired substrate
            // `PortDeposit` applies at the wave head
            // (`Segment::apply_due_port_effects`) AFTER this pre_core
            // cleanup — the two touch disjoint saturating fields
            // (`reserved_incoming` vs `item_count`), so the order is
            // state-equivalent. This arm owns the demander-side
            // reservation cleanup; the substrate `PortDeposit` arm
            // deliberately leaves `pending_requests` untouched.
            //
            // The `demander` payload duplicates the authoritative
            // `(station_id, slot_id)` stored on the `PendingRequest`
            // entry — the debug_assert below loud-fails if the two
            // disagree, catching a mis-enqueued `DeliveryCleanup`
            // before it can debit the wrong slot in release builds.
            // Production clears use the
            // pending entry's fields (authoritative), not `demander`.
            //
            // Cancel-lane interaction: the same `pending_requests`
            // entry is also cleared by `SpatialSim::cancel` for
            // `OwnerKilledOutbound` / `Converted` dispositions — those
            // dispositions also sweep this `DeliveryCleanup` event
            // (see `cancel_sweep_kinds`), so the cancel + cleanup are
            // mutually exclusive by construction. `OwnerKilledReturning`
            // arrives AFTER delivery; pending is already removed; the
            // `if let Some` guard short-circuits.
            if let Some(pending) = spatial.pending_requests.remove(&event.correlation) {
                debug_assert_eq!(
                    pending.station_id, demander.bank,
                    "DeliveryCleanup demander/pending station mismatch (correlation {:?}): \
                     pending {:?}, event {:?}",
                    event.correlation, pending.station_id, demander.bank,
                );
                debug_assert_eq!(
                    pending.slot_id, demander.slot,
                    "DeliveryCleanup demander/pending slot mismatch (correlation {:?}): \
                     pending {:?}, event {:?}",
                    event.correlation, pending.slot_id, demander.slot,
                );
                port.slot_banks.slot_clear_incoming_reservation(
                    pending.station_id,
                    pending.slot_id,
                    pending.reserved_quantity,
                );
            }
        }
    }
}

/// Generates demand requests for all demanding stations.
///
/// This does NOT dispatch drones — the network decides who
/// dispatches and emits a `FlightInfo` for matched demands;
/// per-segment effects derive from `FlightInfo` via the apply
/// queue.
///
/// For each awake station with demand slots needing items:
/// 1. Collects demand information (item type, quantity, min_batch).
/// 2. Reports drone counts + energy (for PULL/PUSH decision and
///    per-pass scheduler reservation).
/// 3. Submits DemandRequest to network.
pub fn generate_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffer_arrays: &PowerBufferArrays,
    cost_registry: &transport_cost::TransportCostConfigRegistry,
    network_config_ids: &factory_core::utils::dense_map::DenseMap<
        DroneNetworkId,
        TransportCostConfigId,
    >,
) {
    // Sweep stale pending requests to prevent reservation leaks. The
    // primary cancellation path is the network → segment cancel route,
    // applied at `op.apply_at_tick` — it fires at
    // `NETWORK_DEMAND_EXPIRY_TICKS`, well before the base deadline,
    // and a committed flight EXTENDS the entry's deadline to its
    // demander-delivery tick + `DEMAND_REQUEST_SLACK`. If we
    // land here it means the network either never received the
    // original `DemandRequest` or the cancel/`DeliveryCleanup` was
    // dropped on the way back — genuine pipeline-message-loss bugs
    // worth surfacing in debug builds. Production cleanup still runs
    // so the station can recover.
    //
    // Pre-hoist disjoint `&mut` borrows of
    // `port.slot_banks` and `spatial.station_index` so the
    // `spatial.pending_requests.retain(...)` closure can mutate both
    // without conflicting with the outer `&mut spatial.pending_requests`
    // receiver borrow — Rust 2024 disjoint capture allows this because
    // `pending_requests` and `station_index` are disjoint fields of
    // `spatial`.
    let slot_banks = &mut port.slot_banks;
    let station_index = &mut spatial.station_index;
    spatial.pending_requests.retain(|request_id, pr| {
        if factory_types::tick_is_after(current_tick, pr.deadline) {
            debug_assert!(
                false,
                "demand request {request_id:?} passed its safety-net deadline ({} ticks \
                 after submission) — network-side cancel path failed to deliver \
                 (DemandRequest lost, or the cancel/DeliveryCleanup dropped en route to \
                 the segment)",
                current_tick.wrapping_sub(pr.submitted_at)
            );
            slot_banks.slot_clear_incoming_reservation(
                pr.station_id,
                pr.slot_id,
                pr.reserved_quantity,
            );
            // Wake the demander on the spatial-owned index.
            station_index.wake(pr.station_id);
            false
        } else {
            true
        }
    });

    for station_idx in 0..port.slot_banks.len() {
        let station_id = SlotBankId::new(station_idx as u16);

        // Explicit liveness skip BEFORE reading
        // `is_awake` / `wake_at_tick` — stale spatial wake state on a
        // tombstoned slot is never read (lets
        // `SegmentStationSpatialIndex` removal stay a no-op).
        if !port.slot_banks.is_valid(station_id) {
            continue;
        }

        // Process timed wakes. Wrap-safe: a real scheduled wake (not the
        // `TICK_NEVER` sleep sentinel) fires once `current_tick` has reached
        // or passed it in serial-tick order — correct across the `u32` wrap,
        // and identical to a plain `<=` everywhere except the rollover edge.
        let scheduled = spatial.station_index.wake_at_tick(station_id);
        if scheduled != factory_types::TICK_NEVER
            && !factory_types::tick_is_after(scheduled, current_tick)
        {
            spatial.station_index.wake(station_id);
        }

        if !spatial.station_index.is_awake(station_id) {
            continue;
        }

        // No actionable demand → sleep (with timed retry for sub-threshold demand)
        if !port.slot_banks.has_actionable_demand(station_id) {
            if port.slot_banks.has_sub_threshold_demand(station_id) {
                spatial.station_index.schedule_wake(
                    station_id,
                    current_tick.wrapping_add(SUB_THRESHOLD_DEMAND_RETRY_TICKS),
                );
            }
            spatial.station_index.sleep(station_id);
            continue;
        }

        // `network_id` lives on the spatial-owned `station_index`
        // column-mirror.
        let network_id = spatial.station_index.network_id(station_id);
        // Liveness gate: a station whose network is not currently registered
        // (a deferred reference before its `AddDroneNetwork`, or a network
        // since removed) must not demand — the emission would bin-drop at the
        // scheduler's per-network routing while its `pending_requests`
        // reservation leaked toward the message-loss safety net. The
        // `network_config_ids` occupancy is the lockstep liveness signal
        // (context-shipped + op-maintained identically on every peer); the
        // supplier sub-cache is NOT usable for this — the capacity scatter
        // repopulates it from member stations regardless of network
        // liveness. Timed retry (the no-supplier cadence) so a later add
        // revives the station.
        let Some(&config_id) = network_config_ids.get(network_id) else {
            spatial.station_index.sleep(station_id);
            spatial.station_index.schedule_wake(
                station_id,
                current_tick
                    .wrapping_add(CAPACITY_BROADCAST_INTERVAL)
                    .wrapping_add(1),
            );
            continue;
        };
        let max_drone_capacity = cost_registry
            .try_get(config_id)
            .map_or(0, |c| c.max_drone_capacity);

        let generated = process_station_demand_requests(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffer_arrays,
            max_drone_capacity,
        );

        // Always sleep after processing — wake on events or timed retry
        spatial.station_index.sleep(station_id);

        if !generated {
            // Had demand space but no supplier in cache → timed retry
            spatial.station_index.schedule_wake(
                station_id,
                current_tick
                    .wrapping_add(CAPACITY_BROADCAST_INTERVAL)
                    .wrapping_add(1),
            );
        }
    }
}

/// The station's advertised trip energy (GH #191): the linked
/// co-segment power buffer's **physical charge** — the #191 semantic
/// swap from the old post-reservation availability. Reservations left
/// core entirely: the server-only commit ledger gates overcommit at
/// flight commit, and the supplier cache's apply-tick anticipation
/// clock keeps committed debits from being resurrected by
/// between-commit-and-apply broadcasts (which carry still-undrained
/// physical charge by design). An unlinked or generation-stale link
/// advertises 0 — the old never-charging `None`-network parity; a
/// stale link decays quietly rather than reading the slot's new
/// occupant.
fn station_advertised_energy(
    station_index: &SegmentStationSpatialIndex,
    power_buffer_arrays: &PowerBufferArrays,
    station_id: SlotBankId,
) -> CompactEnergy {
    match station_index.power_source(station_id) {
        Some((buffer, generation))
            if power_buffer_arrays.generation_of(buffer) == Some(generation) =>
        {
            power_buffer_arrays.charge(buffer).unwrap_or(0)
        }
        _ => 0,
    }
}

/// Processes demand slots for a single station, generating DemandRequests.
///
/// Returns `true` if at least one `DemandRequest` was pushed.
fn process_station_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: SlotBankId,
    segment: SegmentId,
    tick: Ticks,
    power_buffer_arrays: &PowerBufferArrays,
    max_drone_capacity: u16,
) -> bool {
    // `network_id`, the drone-reservoir reads, and the trip-energy
    // `power_source` link all come from the
    // spatial-owned `station_index` column-mirror. The demander's
    // coordinates are no longer
    // read here — they ride the per-network registry, and the
    // existence filter below is coord-free.
    let network_id = spatial.station_index.network_id(station_id);

    // Drone availability for both modes. Counts (not flags) so the
    // network's `schedule_pull_trips` can reserve drones across
    // multiple matched demands from this demander in a single
    // scheduling pass.
    let available_local_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Local);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);

    // Routing-stranding guard. A demander that OWNS drones but
    // has none free right now must not freeze a 0-free-drone PUSH demand:
    // the scheduler buckets on this gen-time snapshot, so against a
    // non-push supplier the demand never matches, yet its held incoming
    // reservation blocks PULL re-gen until it AgedOuts ~100 ticks later.
    // It recovers via PULL the instant a drone returns (the `Return` wake
    // below re-runs demand-gen with `can_pull` true), so skip this pass
    // and hold no reservation. STATION-LEVEL / loop-invariant: every slot
    // skips ⇒ `generated` stays false ⇒ the caller's existing `!generated`
    // timed retry re-polls. Pure-PUSH demanders (0 configured drones) have
    // `owns_drones == false` ⇒ never skip ⇒ unaffected (PUSH is their only
    // path).
    let can_pull = available_local_drones > 0 || available_global_drones > 0;
    // Boolean OR, not a `u16 + u16` sum — each mode independently allows
    // up to `u16::MAX` configured drones.
    let owns_drones = spatial
        .station_index
        .drone_count_for_mode(station_id, TransportMode::Local)
        > 0
        || spatial
            .station_index
            .drone_count_for_mode(station_id, TransportMode::Global)
            > 0;
    let skip_for_pull_recovery = !can_pull && owns_drones;

    // The advertised energy is the linked buffer's physical charge
    // (see `station_advertised_energy` — the #191 semantic swap).
    let available_energy =
        station_advertised_energy(&spatial.station_index, power_buffer_arrays, station_id);

    // Get demand slots needing items (with min_batch from slot config)
    let demand_info = port.collect_demand_slots_with_min_batch(station_id);

    let mut generated = false;

    for mut info in demand_info {
        if info.available < info.min_batch_size {
            continue;
        }

        // Drone-owning demander with no free drones — skip this
        // doomed 0-free-drone PUSH demand and recover via PULL on the next
        // drone return (see the station-level computation above).
        if skip_for_pull_recovery {
            continue;
        }

        // Use local cache as optimization to skip obviously-doomed
        // requests. Coord-free existence check: true iff any
        // supplier row for this item exists (same- OR cross-position) —
        // the boolean the old `find_supplier_any_global_position(..).is_some()`
        // returned, without needing the (now registry-resident) coords.
        // Consult ONLY this station's own network's sub-cache, so a
        // co-located other-network supplier never produces a false positive.
        // `None` (network never advertised here) ⇒ no potential supplier.
        let has_potential_supplier = spatial
            .drone_queues
            .supplier_cache(network_id)
            .is_some_and(|cache| cache.has_supplier(info.item_type, 1));

        if !has_potential_supplier {
            continue; // No potential supplier in local cache
        }

        let mut effective_max = if info.max_batch_size == 0 {
            u16::MAX
        } else {
            info.max_batch_size
        };
        if max_drone_capacity > 0 {
            effective_max = effective_max.min(max_drone_capacity);
        }

        // Floor the batch threshold at 1: a `min_batch_size` of 0 (the
        // public slot config does not forbid it, and a wire-carried spec
        // could too) would otherwise spin this loop forever — `available
        // >= 0` stays true while `batch` saturates to 0 once availability
        // is drained, emitting zero-quantity requests without progress.
        // Flooring makes a 0-min slot behave exactly like a 1-min slot
        // (terminates, and never emits a zero-quantity request).
        let min_batch = info.min_batch_size.max(1);

        // Emit one sub-request per batch chunk (each gets its own RequestId)
        while info.available >= min_batch {
            let batch = info.available.min(effective_max);

            let request_id = spatial.next_request_id();

            let request = DemandRequest {
                request_id,
                network_id,
                demander: SlotBankRef {
                    segment,
                    local: station_id,
                },
                demander_slot: info.slot_id,
                item_type: info.item_type,
                quantity: batch,
                min_batch,
                tick,
                available_local_drones,
                available_global_drones,
                available_energy,
            };

            // Reserve incoming space first so the pending-request +
            // drone-queue pair is only committed if the reservation
            // actually lands. If the station has vanished mid-iteration,
            // abort without leaking a capacity-less pending request.
            //
            // Routed through the generic `PortReserve`
            // primitive (`SegmentPortState::apply_port_reserve`),
            // applied **in place at this exact point** (post-parallel
            // demand-gen) — synchronous, NOT deferred to the effect
            // queue.
            if !port.apply_port_reserve(
                CorePort {
                    segment,
                    port: factory_types::PortId {
                        bank: station_id,
                        slot: info.slot_id,
                    },
                },
                batch,
            ) {
                break;
            }

            // Track pending request for timeout/failure handling
            spatial.pending_requests.insert(
                request_id,
                PendingRequest {
                    station_id,
                    submitted_at: tick,
                    deadline: tick.wrapping_add(DEMAND_REQUEST_TIMEOUT),
                    slot_id: info.slot_id,
                    reserved_quantity: batch,
                },
            );

            // Submit request to drone network
            spatial.drone_queues.push_demand_request(request);
            generated = true;

            info.available -= batch;
        }
    }

    generated
}

/// Re-advertises the capacity of every supplier station this tick's wave
/// withdrew from — one per-station `CapacityUpdate` batch per touched
/// station, **in deterministic station order** (the `BTreeMap` keys
/// iterate in `SlotBankId` order, matching the periodic's `0..len()`
/// order). Reads each station's slots live via the same
/// `broadcast_station_capacity` join the periodic producer and the
/// cancel-lane poke use, so all three capacity producers advertise the
/// same post-wave, post-Dispatch truth.
///
/// Consumes the wave's applied-withdraw log
/// (`Segment::take_applied_port_withdraws`) inside
/// `SpatialSim::post_core`'s per-segment loop, before demand-gen and the
/// periodic broadcast; `tick` is the pre-increment universe tick N (the
/// tick the withdraws applied at). The reservoir reads are post-Dispatch
/// (the scheduler-event drain ran in `pre_core`). Runs for the server
/// **and** client mirrors (it is part of the apply path, not
/// scheduler-gated).
///
/// Two gates:
/// * If the periodic broadcast fires this tick
///   ([`DroneQueues::will_broadcast_this_tick`]) it re-advertises every
///   station anyway, so the per-station rebuild is fully redundant and is
///   skipped (equal-tick equal-value duplicates would be harmless, but
///   trimming the batch is free).
/// * Each touched station is re-checked with `station_aba_ok` against the
///   stamp the withdraw apply validated. The
///   no-intra-tick-structural-mutation invariant makes this always pass
///   in production, but the `pub` segment surfaces an addon can reach are
///   not enforced against it, so the live re-snapshot keeps the house ABA
///   discipline rather than trusting the convention; a
///   tombstoned/reused station is skipped exactly as the apply-side gates
///   do.
pub fn rebuild_pickup_broadcasts(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    tick: Ticks,
    power_buffer_arrays: &PowerBufferArrays,
    log: &[(SlotBankId, SlotBankGeneration)],
) {
    if spatial.drone_queues.will_broadcast_this_tick() {
        return;
    }
    // Dedup the touched stations (one tick can withdraw from the same
    // station's slots more than once); all entries for a station share its
    // generation (structural mutation is between-tick). `BTreeMap` gives
    // both the dedup and the deterministic station iteration order.
    let mut touched: BTreeMap<SlotBankId, SlotBankGeneration> = BTreeMap::new();
    for &(station, generation) in log {
        touched.insert(station, generation);
    }
    for (station, generation) in touched {
        if !port.slot_banks.slot_bank_aba_ok(station, generation) {
            continue;
        }
        broadcast_station_capacity(port, spatial, station, segment, tick, power_buffer_arrays);
    }
}

/// Broadcasts capacity updates for supply slots (periodic, every N ticks).
///
/// Suppliers advertise their available capacity so demanders can cache it locally.
pub fn maybe_broadcast_capacity_updates(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffer_arrays: &PowerBufferArrays,
) {
    // Tick down the countdown each call
    spatial.drone_queues.tick_broadcast_countdown();

    if !spatial.drone_queues.should_broadcast_capacity() {
        return;
    }
    spatial.drone_queues.reset_broadcast_countdown();

    for station_idx in 0..port.slot_banks.len() {
        let station_id = SlotBankId::new(station_idx as u16);
        broadcast_station_capacity(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffer_arrays,
        );
    }
}

/// Broadcasts capacity for a single station's supply slots.
///
/// The per-station `SlotBank` borrow is hoisted once before the
/// per-slot loop so the per-station indirection is paid once per
/// call instead of once per slot.
fn broadcast_station_capacity(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: SlotBankId,
    segment: SegmentId,
    tick: Ticks,
    power_buffer_arrays: &PowerBufferArrays,
) {
    let Some(config) = port.slot_banks.config(station_id) else {
        return;
    };
    let Some(slots) = port.slot_banks.slot_bank(station_id) else {
        return;
    };
    if slots.slot_count() < config.slots.len() {
        return;
    }

    // `network_id` and the drone-reservoir reads come from the
    // spatial-owned `station_index`. Coordinates are no longer broadcast:
    // they ride the per-network registry, written at
    // station-add, so the scheduler joins them in at match time.
    let network_id = spatial.station_index.network_id(station_id);

    // Station-level info (shared across all slots)
    let available_local_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Local);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);
    // The capacity broadcast advertises the linked buffer's physical
    // charge (see `station_advertised_energy` — the #191 semantic
    // swap; overcommit is gated server-side at flight commit).
    let available_energy =
        station_advertised_energy(&spatial.station_index, power_buffer_arrays, station_id);

    for (slot_idx, slot_config) in config.slots.iter().enumerate() {
        // Skip unconfigured or non-supply slots
        let Some(item_type) = slot_config.item_type else {
            continue;
        };
        if !slot_config.is_supply() {
            continue;
        }

        let slot_id = SlotId(slot_idx as u32);
        let available = slots.available_to_supply_unchecked(slot_idx);

        let update = CapacityUpdate {
            supplier: SlotBankRef {
                segment,
                local: station_id,
            },
            slot_id,
            item_type,
            available,
            network_id,
            tick,
            push_enabled: slot_config.is_push_enabled(),
            available_local_drones,
            available_global_drones,
            available_energy,
        };

        spatial.drone_queues.push_capacity_update(update);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::port::config::{SlotBankConfig, SlotConfig};
    use factory_core::power::PowerBufferArrays;
    use factory_spatial::{DroneModeConfig, GlobalPosition};
    use factory_types::{DroneNetworkId, SegmentId, SlotBankId, SlotLimitConfigId};

    fn segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    /// Sets up port + spatial state with one demand station and a seeded
    /// supplier cache. Defaults `min_batch_size` to 1 (the common case).
    fn setup_demand_generation_test(
        demand_capacity: u16,
        max_batch_size: u16,
    ) -> (SegmentPortState, SegmentSpatialState, PowerBufferArrays) {
        setup_demand_generation_test_with_min_batch(demand_capacity, max_batch_size, 1)
    }

    /// As [`setup_demand_generation_test`], with an explicit `min_batch_size`
    /// (0 exercises the demand-gen loop's zero-floor guard).
    fn setup_demand_generation_test_with_min_batch(
        demand_capacity: u16,
        max_batch_size: u16,
        min_batch_size: u16,
    ) -> (SegmentPortState, SegmentSpatialState, PowerBufferArrays) {
        let mut port = SegmentPortState::new();
        let mut spatial = SegmentSpatialState::new();
        let mut power_buffer_arrays = PowerBufferArrays::new();

        let mut slot_config =
            SlotConfig::demand(42, demand_capacity).with_min_batch_size(min_batch_size);
        if max_batch_size > 0 {
            slot_config = slot_config.with_max_batch_size(max_batch_size);
        }

        let config = SlotBankConfig::new(vec![slot_config], SlotLimitConfigId(0));

        // Core's `add_station` takes no coordinates /
        // network_id; the spatial `station_index` mirrors them so the
        // demand-gen reads (`network_id` / `coordinates`) resolve.
        // Drone-count config also rides on the spatial
        // index (`local_drones` / `global_drones` columns), not
        // `SlotBankConfig`; the trip-energy `power_source` link (#191)
        // does too.
        let station_id = port.add_slot_bank(segment_id(), config);
        spatial.station_index.add(
            station_id,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            DroneModeConfig::new(3),
            DroneModeConfig::default(),
        );

        // #191: a linked, charged segment power buffer backs the
        // station's advertised trip energy.
        let buffer = power_buffer_arrays.add(10000, 1000);
        power_buffer_arrays.add_charge(buffer, 10000);
        let generation = power_buffer_arrays
            .generation_of(buffer)
            .expect("live buffer");
        spatial
            .station_index
            .set_power_source(station_id, Some((buffer, generation)));

        let supplier = SlotBankRef {
            segment: SegmentId::new(1, 0),
            local: SlotBankId::new(0),
        };
        let update = crate::messages::CapacityUpdate {
            supplier,
            slot_id: SlotId(0),
            item_type: 42,
            available: 200,
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 5,
            available_global_drones: 0,
            available_energy: 10000,
        };
        spatial
            .drone_queues
            .supplier_cache_mut(DroneNetworkId(0))
            .apply_updates(&[update]);

        (port, spatial, power_buffer_arrays)
    }

    #[test]
    fn generate_demand_requests_splits_by_max_batch_size() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_network_0();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 4);

        for demand in &demands {
            assert_eq!(demand.quantity, 25);
            assert_eq!(demand.item_type, 42);
        }

        // All should have unique request IDs
        let mut ids: Vec<_> = demands.iter().map(|d| d.request_id).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 4);

        assert_eq!(spatial.pending_requests().len(), 4);
    }

    /// A `min_batch_size` of 0 (constructible via the public slot config, or
    /// a wire-carried spec) must not stall the demand-gen loop. With the
    /// zero-floor guard it behaves like `min_batch_size == 1`: the loop
    /// terminates and every emitted request is positive-quantity. Without
    /// the guard the loop spins forever (`available >= 0` stays true while
    /// `batch` saturates to 0), so reaching these assertions AT ALL is the
    /// regression proof.
    #[test]
    fn generate_demand_requests_min_batch_zero_terminates_with_positive_quantities() {
        let (mut port, mut spatial, power_buffer_arrays) =
            setup_demand_generation_test_with_min_batch(100, 25, 0);
        let (reg, ids) = registry_with_network_0();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        // Behaves like min_batch_size == 1: 100 capacity / 25 max → 4 requests.
        assert_eq!(
            demands.len(),
            4,
            "min_batch_size 0 generates a finite number of requests",
        );
        for demand in &demands {
            assert!(demand.quantity >= 1, "no zero-quantity request emitted");
            assert!(demand.min_batch >= 1, "request min_batch floored to 1");
        }
    }

    #[test]
    fn generate_demand_requests_no_max_batch_emits_single_request() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_network_0();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }

    /// A registry + config-id map with `DroneNetworkId(0)` REGISTERED (default
    /// config, no drone-capacity cap): demand-gen's network-liveness gate
    /// skips stations whose network id is absent from the map, so a fixture
    /// that wants demands emitted must register the network like production
    /// does at `AddDroneNetwork`.
    fn registry_with_network_0() -> (
        transport_cost::TransportCostConfigRegistry,
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        let mut registry = transport_cost::TransportCostConfigRegistry::new();
        let config_id = registry.add(transport_cost::TransportCostConfig::default());
        let mut ids = factory_core::utils::dense_map::DenseMap::new();
        ids.insert(DroneNetworkId(0), config_id);
        (registry, ids)
    }

    fn registry_with_cap(
        cap: u16,
    ) -> (
        transport_cost::TransportCostConfigRegistry,
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        let mut registry = transport_cost::TransportCostConfigRegistry::new();
        let config_id = registry.add(transport_cost::TransportCostConfig {
            max_drone_capacity: cap,
            ..transport_cost::TransportCostConfig::default()
        });
        let mut ids = factory_core::utils::dense_map::DenseMap::new();
        ids.insert(DroneNetworkId(0), config_id);
        (registry, ids)
    }

    #[test]
    fn generate_demand_requests_global_cap_splits_requests() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(20);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 5);
        for demand in &demands {
            assert_eq!(demand.quantity, 20);
        }
    }

    #[test]
    fn generate_demand_requests_global_cap_tighter_than_slot_max() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(10);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 10);
        for demand in &demands {
            assert_eq!(demand.quantity, 10);
        }
    }

    #[test]
    fn generate_demand_requests_slot_max_tighter_than_global_cap() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(30);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 4);
        for demand in &demands {
            assert_eq!(demand.quantity, 25);
        }
    }

    #[test]
    fn generate_demand_requests_zero_global_cap_means_no_limit() {
        let (mut port, mut spatial, power_buffer_arrays) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(0);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffer_arrays,
            &reg,
            &ids,
        );

        spatial.drone_queues.swap_buffers();
        let demands: Vec<_> = spatial
            .drone_queues
            .drain_pending_demand_requests()
            .collect();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].quantity, 100);
    }

    // === Problem C: pickup-rebuild producer unification ===

    /// Builds port + spatial state with one SUPPLY station (two supply
    /// slots, both seeded with items) plus its spatial-index row, for
    /// exercising `rebuild_pickup_broadcasts` and the shared
    /// `broadcast_station_capacity` join. Two slots make the
    /// "all supply slots of the touched station" coverage observable.
    fn setup_supply_for_rebuild() -> (
        SegmentPortState,
        SegmentSpatialState,
        PowerBufferArrays,
        SlotBankId,
    ) {
        let mut port = SegmentPortState::new();
        let mut spatial = SegmentSpatialState::new();
        let mut power_buffer_arrays = PowerBufferArrays::new();

        let config = SlotBankConfig::new(
            vec![
                SlotConfig::supply(42, 1000, false),
                SlotConfig::supply(43, 1000, false),
            ],
            SlotLimitConfigId(0),
        );

        let station_id = port.add_slot_bank(segment_id(), config);
        spatial.station_index.add(
            station_id,
            GlobalPosition::at_origin(7, 0),
            DroneNetworkId(0),
            DroneModeConfig::new(4),
            DroneModeConfig::default(),
        );
        // #191: linked, charged segment power buffer.
        let buffer = power_buffer_arrays.add(10000, 1000);
        power_buffer_arrays.add_charge(buffer, 10000);
        let generation = power_buffer_arrays
            .generation_of(buffer)
            .expect("live buffer");
        spatial
            .station_index
            .set_power_source(station_id, Some((buffer, generation)));

        // Seed both supply slots so `available_to_supply` is positive.
        port.slot_banks.add_items(station_id, SlotId(0), 800);
        port.slot_banks.add_items(station_id, SlotId(1), 600);

        (port, spatial, power_buffer_arrays, station_id)
    }

    /// Multiple withdraws from the same station this tick dedup to a
    /// single per-station rebroadcast — one `CapacityUpdate` per supply
    /// slot (covering ALL supply slots of the touched station), not one
    /// per withdraw.
    #[test]
    fn rebuild_pickup_dedups_multi_withdraw_to_one_per_station_batch() {
        let (mut port, mut spatial, power, station) = setup_supply_for_rebuild();
        let log = [
            (station, SlotBankGeneration::ZERO),
            (station, SlotBankGeneration::ZERO),
        ];
        rebuild_pickup_broadcasts(&mut port, &mut spatial, segment_id(), 5, &power, &log);

        let out = spatial.drone_queues.get_outgoing_capacity();
        assert_eq!(
            out.len(),
            2,
            "deduped to one per-station batch = one update per supply slot (2), \
             not one per withdraw (4)"
        );
        let mut items: Vec<_> = out.iter().map(|u| u.item_type).collect();
        items.sort();
        assert_eq!(items, vec![42, 43], "both supply slots re-advertised");
        for u in &out {
            assert_eq!(u.tick, 5, "stamped the withdraw tick N");
        }
    }

    /// The rebuild emits exactly what a live `broadcast_station_capacity`
    /// read produces — the per-station join (coordinates, network, drone
    /// counts, energy, availability) flows through unchanged.
    #[test]
    fn rebuild_pickup_values_match_live_broadcast() {
        let (mut p1, mut s1, pw1, station) = setup_supply_for_rebuild();
        let (mut p2, mut s2, pw2, _) = setup_supply_for_rebuild();

        broadcast_station_capacity(&mut p1, &mut s1, station, segment_id(), 5, &pw1);
        let direct = s1.drone_queues.get_outgoing_capacity();

        rebuild_pickup_broadcasts(
            &mut p2,
            &mut s2,
            segment_id(),
            5,
            &pw2,
            &[(station, SlotBankGeneration::ZERO)],
        );
        let rebuilt = s2.drone_queues.get_outgoing_capacity();

        assert_eq!(
            rebuilt, direct,
            "rebuild emits the live broadcast_station_capacity output verbatim"
        );
    }

    /// A withdraw record whose stamp no longer matches the station's live
    /// generation (as if the station were removed + re-added between the
    /// withdraw apply and the rebuild) is skipped — no rebroadcast against
    /// the stale identity, exactly as the apply-side ABA gates do.
    #[test]
    fn rebuild_pickup_skips_aba_stale_station() {
        let (mut port, mut spatial, power, station) = setup_supply_for_rebuild();

        let stale = SlotBankGeneration::from_raw(1);
        rebuild_pickup_broadcasts(
            &mut port,
            &mut spatial,
            segment_id(),
            5,
            &power,
            &[(station, stale)],
        );
        assert!(
            spatial.drone_queues.get_outgoing_capacity().is_empty(),
            "ABA-stale station is skipped"
        );

        // Negative control: the live (ZERO) stamp does rebroadcast.
        rebuild_pickup_broadcasts(
            &mut port,
            &mut spatial,
            segment_id(),
            5,
            &power,
            &[(station, SlotBankGeneration::ZERO)],
        );
        assert_eq!(
            spatial.drone_queues.get_outgoing_capacity().len(),
            2,
            "the gen-valid stamp rebroadcasts both supply slots"
        );
    }

    /// When the periodic broadcast will fire this tick it re-advertises
    /// every station anyway, so the per-station pickup rebuild is skipped
    /// entirely (batch-size trim; the default un-armed countdown does not
    /// trigger the skip — the other tests exercise the firing path).
    #[test]
    fn rebuild_pickup_skips_when_periodic_fires_this_tick() {
        let (mut port, mut spatial, power, station) = setup_supply_for_rebuild();

        spatial.drone_queues.arm_broadcast_countdown();
        assert!(spatial.drone_queues.will_broadcast_this_tick());

        rebuild_pickup_broadcasts(
            &mut port,
            &mut spatial,
            segment_id(),
            5,
            &power,
            &[(station, SlotBankGeneration::ZERO)],
        );
        assert!(
            spatial.drone_queues.get_outgoing_capacity().is_empty(),
            "pickup rebuild skipped — the periodic covers every station this tick"
        );
    }
}
