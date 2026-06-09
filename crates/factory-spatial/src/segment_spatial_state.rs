//! Segment-local **scheduler-facing** per-segment state and the
//! cross-struct drone free fns.
//!
//! Carved verbatim out of `factory_core::drone::segment_state` in the
//! factory-spatial extraction (Step 5c-i-a): [`SegmentSpatialState`]
//! (drone IPC queues + the pending-request reservation ledger) plus the
//! disjoint-`&mut` `port`/`spatial` free fns (`apply_core_effect`,
//! `generate_demand_requests`, `process_station_demand_requests`,
//! `maybe_broadcast_capacity_updates`, `broadcast_station_capacity`).
//! The belt-coupled [`SegmentPortState`] core port endpoint stays in
//! `factory_core::drone::segment_state`; the free fns reach it through
//! that module. This is a pure module relocation — no statement,
//! ordering, or arithmetic change (rkyv layout is
//! module-path-independent).

use std::collections::BTreeMap;

use factory_core::power::StationPowerBuffers;
use factory_types::{
    DroneNetworkId, RequestId, SegmentId, StationGeneration, StationId, StationRef, StationSlotId,
    Ticks, TransportCostConfigId, TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::observable_join::PortSupplyJoined;
use crate::queues::{CAPACITY_BROADCAST_INTERVAL, DroneQueues, PendingRequest};
use crate::segment_station_spatial_index::SegmentStationSpatialIndex;
use crate::transport_cost;
use factory_core::drone::effect::{
    AppliedPortWithdraw, CoreCorrelationId, CoreEffect, CorePort, EnqueuedEffect,
};
use factory_core::drone::segment_state::SegmentPortState;
use factory_core::drone::station::StationSlotOps;
use factory_core::drone::{
    DEMAND_REQUEST_SLACK, DEMAND_REQUEST_TIMEOUT, SUB_THRESHOLD_DEMAND_RETRY_TICKS,
};
use factory_core::utils::TombstonedArrays;
use factory_spatial_types::{CapacityUpdate, DemandRequest};

// =============================================================================
// SchedulerApplyEvent — spatial-side agent-domain queue entries
// (Phase 7b: the agent-vocab side of the seam split out of CoreEffect)
// =============================================================================

/// Spatial-internal scheduler events drained at the same tick as the
/// substrate's `effect_apply_queue`. Carries the drone-domain
/// mutations that previously rode `CoreEffect::StationDrone` (deleted
/// in Phase 7b / #105): the dispatch-tick reservoir decrement and the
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

/// Spatial-side agent-domain event kind. Replaces the deleted
/// `CoreEffect::StationDrone { dir: StationDroneDir, .. }` substrate
/// variant (Phase 7b / #105): the per-agent mutations move out of the
/// substrate seam entirely into this consumer-owned queue.
///
/// **Station-slot ABA defense (C1 follow-up to #119).** `Dispatch` and
/// `Return` carry a `station_generation: StationGeneration` captured at flight
/// commit from the owner station's `SegmentStationArrays.generations[idx]`.
/// `apply_scheduler_event` validates `is_valid(owner) && generation ==
/// stamp` before any reservoir mutation / wake; mismatch silently
/// skips. Mirrors the substrate defense on `CoreEffect::{PortWithdraw,
/// PortDeposit, PortEnergyWithdraw}` from #119. `DeliveryCleanup` is
/// NOT stamped — the `SpatialSim::consume_structural` retain on
/// station removal clears the demander's `pending_requests` before any
/// queued `DeliveryCleanup` can fire (per #119 §2.2), so the
/// `pending_requests.remove(correlation)` lookup returns `None` and
/// the cleanup short-circuits on ABA.
#[derive(Debug, Clone, Copy, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum SchedulerEventKind {
    /// Dispatch-tick reservoir decrement (ex `StationDrone Out`'s
    /// `dispatch_drone_for_mode` half). The energy debit moved to the
    /// substrate `CoreEffect::PortEnergyWithdraw`; this event handles
    /// only the agent-side reservoir bookkeeping. No wake.
    ///
    /// `station_generation` is the owner station's generation at
    /// flight commit (C1 follow-up to #119 station-slot ABA defense).
    /// Apply silently skips if the owner was tombstoned/reused since
    /// the event was enqueued.
    Dispatch {
        owner: PortId,
        station_generation: StationGeneration,
        mode: TransportMode,
    },
    /// Return-tick reservoir increment + owner wake (ex
    /// `StationDrone In`). No substrate effect at return-tick (a bare
    /// drone return moves nothing in the graph — codex C3-validated).
    ///
    /// `station_generation` is the owner station's generation at
    /// flight commit (C1 follow-up to #119). Apply silently skips on
    /// ABA — no reservoir increment, no wake. For Converted
    /// re-queue, the original generation is preserved by reusing the
    /// swept Return event verbatim (`SpatialSim::cancel` step 5) —
    /// reading the generation at cancel-apply time would stamp NEW's
    /// gen if owner was already reused, defeating the gate.
    Return {
        owner: PortId,
        station_generation: StationGeneration,
        mode: TransportMode,
    },
    /// Delivery-tick demander-side cleanup (post-#118 review #121
    /// footgun-1). Carries the demander's [`PortId`] (== the substrate
    /// `PortDeposit`'s port at the same `(segment, tick, correlation)`).
    /// `apply_scheduler_event`'s arm removes the matching
    /// `pending_requests` entry and clears the demander slot's
    /// `reserved_incoming`. Replaces the pre-#121 inline
    /// `spatial.pending_requests.remove(&ee.correlation)` block inside
    /// `apply_core_effect`'s `PortDeposit` arm — that block was a
    /// drone-namespace lookup at a substrate-named seam (a footgun for
    /// a hypothetical second composition addon that emits
    /// `PortDeposit` with a colliding correlation). Routing the
    /// cleanup through the drone-private `scheduler_apply_queue`
    /// gives the substrate seam genuine namespace isolation by
    /// construction (the enum lives in `factory-spatial` — only the
    /// drone subsystem can enqueue this variant).
    ///
    /// Unstamped: the `consume_structural` retain on station removal
    /// (#119 §2.2) clears the demander's `pending_requests` entry
    /// before any queued `DeliveryCleanup` can fire, so the lookup
    /// returns `None` and the cleanup short-circuits on ABA.
    DeliveryCleanup { demander: PortId },
}

/// Discriminant-only tag for [`SegmentSpatialState::sweep_scheduler_events`]
/// cancel-lane masking. Parallels [`factory_core::drone::EffectKind`]'s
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
/// pending-request reservation ledger. Relocates to `factory-spatial`
/// in Step 4c-ii.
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
    /// Per-station spatial column-mirror — `coordinates` / `network_ids`
    /// relocated out of `factory-core`'s `SegmentStationArrays` by the
    /// closed-core boundary (Phase 7a-i). Column-mirror only:
    /// `factory-core` owns the `StationId` lifecycle; this index is
    /// written in lockstep by
    /// [`crate::SpatialSim::commit_segment_batch_paired`]. Lockstep
    /// invariant: `station_index.len() == port_state.station_arrays().len()`.
    station_index: SegmentStationSpatialIndex,
    /// Spatial-side per-tick scheduler apply queue (Phase 7b / #105).
    /// Carries the drone-domain mutations that previously rode
    /// `CoreEffect::StationDrone` — dispatch-tick reservoir decrement
    /// and return-tick reservoir increment + scheduler wake. The
    /// substrate queue (`SegmentPortState::effect_apply_queue`) now
    /// names only `{PortReserve, PortDeposit, PortWithdraw,
    /// PortEnergyWithdraw}`. Drained at each tick after the substrate
    /// effects in `SpatialSim::pre_core`'s pre-phase drain;
    /// cancel-lane sweeps it
    /// in parallel to the substrate sweep via
    /// [`Self::sweep_scheduler_events`].
    ///
    /// **BTreeMap** for deterministic per-tick iteration (same
    /// rationale as `pending_requests`). rkyv'd so save/load preserves
    /// pending dispatches/returns across snapshots, contributing to
    /// the `SPATIAL_PROTOCOL_VERSION 5 → 6` bump.
    scheduler_apply_queue: BTreeMap<Ticks, Vec<SchedulerApplyEvent>>,
    /// Channel-ownership debug counter for
    /// [`Self::drain_scheduler_events_at`] (post-#118 review #121
    /// footgun-2). Counts per-tick drains; reset by
    /// [`Self::reset_per_tick_drain_counters`] (driver-invoked from
    /// `SpatialSim::pre_core` at tick start). A second tick-time call
    /// fires `debug_assert!` pointing at the channel-ownership contract:
    /// each core→addon channel has **exactly one** consuming addon per
    /// orchestrator tick (see [`crate::composition::Addon`]); a second
    /// drainer silently gets an empty Vec without this guard. Mirrors
    /// the [`factory_core::world::Universe::drain_structural_log`] D3
    /// pattern for the addon's per-segment side.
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
        // (post-#118 review #121 footgun-2) that's reset per tick by
        // `SpatialSim::pre_core`. Snapshot round-trip equality must
        // not depend on its value (rkyv `Skip` deserializes it to 0
        // regardless of the source's runtime value).
        self.drone_queues == other.drone_queues
            && self.pending_requests == other.pending_requests
            && self.station_index == other.station_index
            && self.scheduler_apply_queue == other.scheduler_apply_queue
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
            #[cfg(debug_assertions)]
            scheduler_events_drain_count: 0,
        }
    }

    // =========================================================================
    // SchedulerApplyEvent queue (Phase 7b — the spatial side of the
    // post-7b split substrate / spatial effect queues)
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
    /// **Channel-ownership contract (post-#118 review #121 footgun-2):**
    /// at most one orchestrator-side caller (composition addon) may
    /// drain this channel per orchestrator tick. The drain counter is
    /// debug-asserted: a second tick-time call fires `debug_assert!`.
    /// Reset per tick by [`Self::reset_per_tick_drain_counters`] (driver-
    /// invoked from [`crate::SpatialSim::reset_segment_spatial_drain_counters`]
    /// inside `SpatialSim::pre_core`). Mirrors the
    /// [`factory_core::world::Universe::drain_structural_log`] D3
    /// pattern for the addon's per-segment side.
    ///
    /// **Stale-key check (#152):** every key strictly below `tick` must
    /// already have been drained — a remaining lower key is an event
    /// that can never fire (each drain removes only its own key). All
    /// producers are drone-internal (flight commit, Converted
    /// re-queue), so a stale entry means a past-stamped enqueue bug or
    /// a missed per-tick drain. Debug-asserted; drain ticks must be
    /// visited in nondecreasing order.
    pub fn drain_scheduler_events_at(&mut self, tick: Ticks) -> Vec<SchedulerApplyEvent> {
        #[cfg(debug_assertions)]
        {
            self.scheduler_events_drain_count = self.scheduler_events_drain_count.saturating_add(1);
            debug_assert!(
                self.scheduler_events_drain_count == 1,
                "SegmentSpatialState::drain_scheduler_events_at called {} times this \
                 orchestrator tick — channel-ownership contract violated. At most one \
                 composition addon may drain `scheduler_apply_queue` per tick (see Addon \
                 docs in factory-spatial::composition). Tick argument: {tick}.",
                self.scheduler_events_drain_count
            );
        }
        debug_assert!(
            self.scheduler_apply_queue.range(..tick).next().is_none(),
            "stale scheduler_apply_queue entry below drain tick {tick} (first stale: {:?}) — a \
             scheduler event was enqueued for a tick whose drain already ran and can never be \
             applied (past-stamped enqueue, or a missed per-tick drain).",
            self.scheduler_apply_queue
                .range(..tick)
                .next()
                .map(|(k, v)| (*k, v.len()))
        );
        self.scheduler_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Reset the per-tick drain counter that backs
    /// [`Self::drain_scheduler_events_at`]'s channel-ownership debug-
    /// assert (post-#118 review #121 footgun-2). Invoked per-segment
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
    /// Parallels [`factory_core::drone::SegmentPortState::sweep_effects`]
    /// for the substrate queue; called by `SpatialSim::cancel`'s sweep
    /// loop in the same per-segment iteration that sweeps the substrate
    /// side.
    ///
    /// C1 follow-up to #119: returns swept entries (was `()` pre-C1) so
    /// `SpatialSim::cancel`'s `Converted` re-queue can reuse the
    /// original swept Return event's `station_generation` stamp
    /// verbatim — re-reading the generation at cancel-apply time would
    /// stamp NEW's gen if the owner had already been
    /// removed-and-readded by then, defeating the gate.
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
    /// drone_apply_delay`), so between `T_decide` and `dispatch_tick`
    /// the reservoir over-counts by the pending-dispatches total.
    ///
    /// Used by [`crate::SpatialSim::apply_station_drone_count_change`]
    /// to floor a player drone-count reduction at `in_flight +
    /// pending_dispatches` — without this floor, a `Remove`/`Set` in
    /// the window can validly drop `available` to 0 (since the player
    /// only sees `available + in_flight` as the floor), and the later
    /// `Dispatch` event will trip the Q0 contract gate
    /// (`segment_spatial_state.rs:468`) or, in release, ship a phantom
    /// flight with no drone departed (cause C2 of the post-Phase-7
    /// review).
    ///
    /// O(N) in queue size — called only from the player-paced
    /// `apply_station_drone_count_change` ingress, so worst-case cost
    /// is one scan per player mutation. Production servers see ~10s of
    /// pending dispatches per segment in steady state; bound is
    /// `scheduler_apply_queue.total_events()`.
    pub fn count_pending_dispatches(&self, station: StationId, mode: TransportMode) -> u16 {
        let mut count: u32 = 0;
        for events in self.scheduler_apply_queue.values() {
            for event in events {
                if let SchedulerEventKind::Dispatch {
                    owner,
                    mode: event_mode,
                    ..
                } = event.kind
                    && owner.station == station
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

    /// GH #156: at flight commit, a `DeliveryCleanup` enqueue extends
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
    /// onto core's `StationInfo` fields cross-crate (Phase 7a-i).
    pub fn station_index(&self) -> &SegmentStationSpatialIndex {
        &self.station_index
    }

    /// Mutable access to the per-station spatial column-mirror — used by
    /// [`crate::SpatialSim::commit_segment_batch_paired`] to mirror
    /// station adds in lockstep with core's `SegmentStationArrays`.
    pub(crate) fn station_index_mut(&mut self) -> &mut SegmentStationSpatialIndex {
        &mut self.station_index
    }

    /// Generates a new unique request ID via monotonic counter.
    pub fn next_request_id(&mut self) -> RequestId {
        self.drone_queues.next_request_id()
    }

    /// Reconstructs the per-pickup capacity rebroadcast from the
    /// per-tick applied log and pushes it to the outgoing capacity
    /// queue — byte-identical to the legacy in-`process_drone_event`
    /// synchronous `broadcast_slot_capacity`: one `CapacityUpdate` per
    /// applied `PortWithdraw`, **in application (drain) order**, with
    /// the exact same field values (observables captured post-withdraw)
    /// and the exact same push order, still in the segment pre-phase
    /// (before the post-parallel periodic broadcast). Runs for the
    /// server **and** client mirrors (it is part of the apply path,
    /// not scheduler-gated).
    pub fn rebuild_pickup_broadcasts(&mut self, log: &[AppliedPortWithdraw], tick: Ticks) {
        for entry in log {
            if !entry.observable.station_present {
                // == legacy `broadcast_slot_capacity` `config None` early return.
                continue;
            }
            // Phase 7c (#106): join the pure-core observable with
            // this segment's per-station spatial index to recover the
            // 4 spatial-domain fields (`coordinates`, `network_id`,
            // `available_local/global_drones`) that pre-7c rode the
            // mixed `PortSupplyObservable`. One O(1) `station_index`
            // lookup per pickup — same per-pickup cost as the pre-7c
            // pre-extracted-spatial-fields pattern.
            let joined =
                PortSupplyJoined::from_observable_and_index(entry.observable, &self.station_index);
            let update = CapacityUpdate {
                supplier: StationRef {
                    segment: entry.port.segment,
                    local: entry.port.port.station,
                },
                slot_id: entry.port.port.slot,
                item_type: entry.item,
                available: joined.observable.available,
                coordinates: joined.coordinates,
                network_id: joined.network_id,
                tick,
                push_enabled: joined.observable.push_enabled,
                available_local_drones: joined.available_local_drones,
                available_global_drones: joined.available_global_drones,
                available_energy: joined.observable.available_energy,
            };
            self.drone_queues.push_capacity_update(update);
        }
    }
}

// =============================================================================
// Cross-struct operations (disjoint `&mut` borrows; statement order is
// verbatim from the legacy `SegmentDroneState` methods — only the field
// owner prefix changes: `self.station_arrays`/`self.effect_apply_queue`
// → `port.*`; `self.drone_queues`/`self.pending_requests` → `spatial.*`;
// `self.apply_port_reserve` → `port.apply_port_reserve`;
// `self.snapshot_supply_observable` → `port.snapshot_supply_observable`;
// `self.collect_demand_slots_with_min_batch` →
// `port.collect_demand_slots_with_min_batch`;
// `self.process_station_demand_requests(..)` →
// `process_station_demand_requests(port, spatial, ..)`;
// `self.broadcast_station_capacity(..)` →
// `broadcast_station_capacity(port, spatial, ..)`).
// =============================================================================

/// Applies a single generic [`CoreEffect`] against this segment's
/// port + spatial state. The caller routes effects to the owning
/// segment; effects whose port/node segment doesn't match `segment`
/// are silently no-ops (defensive guard against misrouted enqueues —
/// byte-identical to the legacy per-kind `!= segment` returns).
///
/// Returns `true` if the effect was processed (including silent ABA
/// skip — see below). The bool is only meaningful for
/// [`CoreEffect::PortReserve`], whose in-place demand-gen caller uses
/// it to `break` on a vanished slot — mirroring the legacy
/// `slot_reserve_incoming` bool. For the three enqueued variants the
/// caller drains the queue and ignores the bool.
///
/// **Station-slot ABA gate (#119)**: each of the three enqueued
/// variants carries a `station_generation: StationGeneration` stamp captured at
/// enqueue time. This arm validates `station_arrays.is_valid(st) &&
/// generation(st.idx()) == Some(stamp)` before any mutation. A
/// mismatch (slot reused or tombstoned since enqueue) is a silent
/// skip — the OLD slot's reservations/items/energy were zeroed at
/// tombstone, and the NEW occupant's must not be touched. Both
/// predicates are required: generation alone falsely matches a
/// tombstoned-but-not-yet-reused slot (`generations[idx]` only bumps
/// on REUSE, not on tombstone). See [`CoreEffect`]'s module doc for
/// the full ABA defense rationale.
///
/// Per-variant effect (each substrate-only after Phase 7b — agent
/// vocab moved to [`apply_scheduler_event`]):
/// * `PortReserve` — `+= reserved_incoming`; **no wake**.
/// * `PortWithdraw` — `-= item_count`; append an
///   [`AppliedPortWithdraw`] to `log` for the capacity
///   reconstruction; **no wake**. ABA skip suppresses both.
/// * `PortDeposit` — `+= item_count`; wake the port
///   **unconditionally** (intrinsic to items arriving — see
///   `closed-core-boundary.md` §2.4 "no raw 'wake this entity' core
///   primitive"). ABA skip suppresses both the deposit AND the wake.
///   **Post-#121 footgun-1**: the demander-side
///   reservation clear + `pending_requests` removal that was
///   previously inline here now rides the drone-private
///   [`SchedulerEventKind::DeliveryCleanup`] event on
///   `scheduler_apply_queue`, enqueued by the drone at flight commit
///   alongside the `PortDeposit`. The substrate seam is therefore
///   namespace-agnostic by construction.
/// * `PortEnergyWithdraw` — debit `qty` from the node's power
///   buffer; **no wake**. ABA skip happens BEFORE the
///   `power_consumer_id` resolution, so a stale-then-reused owner
///   never reaches `consume_amount`. No agent-domain side-effects —
///   the dispatch-tick reservoir decrement is a separate
///   [`SchedulerApplyEvent`] on `spatial.scheduler_apply_queue`.
pub fn apply_core_effect(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    power_buffers: &mut StationPowerBuffers,
    ee: &EnqueuedEffect,
    log: &mut Vec<AppliedPortWithdraw>,
) -> bool {
    match ee.effect {
        CoreEffect::PortReserve { port: cp, qty } => {
            if cp.segment != segment {
                return false;
            }
            port.apply_port_reserve(cp, qty)
        }
        CoreEffect::PortWithdraw {
            port: cp,
            station_generation,
            item,
            qty,
        } => {
            if cp.segment != segment {
                return false;
            }
            // #119: station-slot ABA defense. Skip silently if the
            // supplier was tombstoned (`!is_valid`) or reused
            // (generation mismatch) since enqueue. OLD's slot state
            // was reset at tombstone (`StationSlots::default()`); NEW
            // must not be touched. Both `is_valid` AND `generation`
            // are required — a tombstoned-but-not-yet-reused slot
            // keeps its pre-tombstone `generations[idx]`, so the
            // generation check alone would falsely match. No
            // `remove_items`, no `AppliedPortWithdraw` (so no
            // rebroadcast against the stale identity).
            let st = cp.port.station;
            if !port.station_arrays.station_aba_ok(st, station_generation) {
                return true;
            }
            port.station_arrays.remove_items(st, cp.port.slot, qty);
            // Phase 7c (#106): pure-core observable; spatial join
            // happens consumer-side in `rebuild_pickup_broadcasts` via
            // `PortSupplyJoined::from_observable_and_index`. The 4
            // spatial-domain fields (`coordinates`, `network_id`,
            // `available_local/global_drones`) that pre-7c had to be
            // pre-extracted spatial-side and passed in to
            // `snapshot_supply_observable` are no longer named in core.
            let observable =
                port.snapshot_port_observable(segment, st, cp.port.slot, power_buffers);
            log.push(AppliedPortWithdraw {
                port: cp,
                item,
                observable,
            });
            true
        }
        CoreEffect::PortDeposit {
            port: cp,
            station_generation,
            qty,
            ..
        } => {
            if cp.segment != segment {
                return false;
            }
            // #119: station-slot ABA defense. Skip silently if the
            // demander was tombstoned/reused since enqueue — no
            // `add_items` AND no `wake(NEW)`. Per codex Amendment 2,
            // the suppressed wake is the load-bearing half: a stale
            // wake on the NEW demander would advertise wake-state on
            // a slot that didn't actually receive items.
            let st = cp.port.station;
            if !port.station_arrays.station_aba_ok(st, station_generation) {
                return true;
            }
            port.station_arrays.add_items(st, cp.port.slot, qty);
            // Post-#121 footgun-1: the `pending_requests.remove` +
            // `slot_clear_incoming_reservation` that lived inline here
            // moved to `apply_scheduler_event`'s `DeliveryCleanup` arm.
            // The drone subsystem enqueues a matching `DeliveryCleanup`
            // event on the demander segment's drone-private
            // `scheduler_apply_queue` at the same delivery tick (see
            // `SpatialSim::enqueue_flight_events` /
            // `collect_flight_events`). The substrate seam is now
            // namespace-agnostic — a hypothetical second addon
            // emitting `PortDeposit` with a colliding correlation
            // cannot reach `pending_requests` from here.
            // Phase 7a-ii: `is_awake` relocated to the spatial-owned
            // `station_index`.
            spatial.station_index.wake(st);
            true
        }
        CoreEffect::PortEnergyReserve { .. } => {
            // #118: `PortEnergyReserve` is applied in-place at
            // flight commit via `SegmentPortState::apply_port_energy_reserve`
            // (called from `SpatialSim::reserve_flight_energy` inside
            // both `enqueue_outputs` and `enqueue_flight_events`). It is
            // never enqueued onto `effect_apply_queue` — `EffectKind`
            // intentionally has no `EnergyReserve` discriminant, mirroring
            // `PortReserve`. If this arm fires, an unknown caller has
            // pushed an `EnergyReserve` into the queue.
            unreachable!(
                "PortEnergyReserve is applied in-place at flight commit; \
                 never enqueued onto effect_apply_queue (correlation={:?})",
                ee.correlation
            );
        }
        CoreEffect::PortEnergyWithdraw {
            node,
            station_generation,
            qty,
        } => {
            if node.segment != segment {
                return false;
            }
            // Phase 7b (#105) + #118: substrate-only energy debit.
            // Post-#118 `consume_amount` is infallible bookkeeping:
            // its precondition is a prior `PortEnergyReserve` (applied
            // in-place at flight commit via `enqueue_outputs` /
            // `enqueue_flight_events`), so `reserved_energy[consumer]
            // >= qty` is guaranteed.
            //
            // #119 station-slot ABA defense: validate the owner
            // station's liveness + generation BEFORE resolving
            // `power_consumer_id`. If the owner was tombstoned/reused
            // since enqueue, OLD's `reserved_energy` was zeroed at
            // tombstone (`StationPowerBuffers::remove_consumer`) AND
            // its `PowerConsumerId` slot is dead — the
            // `power_consumer_id(stale_station)` lookup would return
            // either the NEW occupant (slot reused) or a stale
            // dangling id (slot still tombstoned). Either way, we
            // must not call `consume_amount`. Stamping the OWNER
            // station's generation (not the `PowerConsumerId`'s) is
            // the load-bearing guard — a reused station gets a fresh
            // `PowerConsumerId` via the power-buffers freelist whose
            // generation has no meaningful relationship to OLD's.
            let st = node.port.station;
            if !port.station_arrays.station_aba_ok(st, station_generation) {
                return true;
            }
            // Station is the original ⇒ `power_consumer_id` returns
            // OLD's still-live `PowerConsumerId`, and `consume_amount`
            // debits the correct buffer + reservation.
            //
            // The agent-side reservoir decrement that the old
            // `StationDrone Out` arm did inline now lives in
            // [`apply_scheduler_event`]'s `SchedulerEventKind::Dispatch`
            // arm, applied at the same tick by the post-substrate
            // spatial drain.
            let consumer_id = port.station_arrays.power_consumer_id(st);
            power_buffers.consume_amount(consumer_id, qty);
            true
        }
    }
}

/// Applies a single spatial-side [`SchedulerApplyEvent`] against this
/// segment's spatial state. Counterpart to [`apply_core_effect`] for
/// the agent-domain side of the post-Phase-7b split. Called by
/// `SpatialSim::pre_core`'s pre-phase drain immediately after the
/// substrate effects
/// for the same tick.
///
/// Per-kind effect:
/// * `Dispatch { owner, station_generation, mode }` —
///   `dispatch_drone_for_mode` (reservoir decrement). **No wake**
///   (matches the deleted `StationDrone Out` arm's behavior). C1
///   gate: silently skip if `!is_valid(owner) || generation != stamp`
///   (the owner was tombstoned/reused between enqueue and apply; NEW
///   must not have its reservoir decremented).
/// * `Return { owner, station_generation, mode }` —
///   `return_drone_for_mode` (reservoir increment) + `wake(owner.station)`
///   (matches the deleted `StationDrone In` arm). C1 gate: silently
///   skip on ABA — no reservoir increment, no wake.
/// * `DeliveryCleanup { demander }` — **post-#121 footgun-1**:
///   `pending_requests.remove(&event.correlation)` + (if Some)
///   `slot_clear_incoming_reservation` on the demander slot. Replaces
///   the pre-#121 inline cleanup inside `apply_core_effect`'s
///   `PortDeposit` arm; drone-private (the enum variant lives in
///   `factory-spatial`). No wake — the paired substrate `PortDeposit`
///   wakes the deposit-target station already (same `(segment, tick)`,
///   substrate drain runs first). The `port` parameter is required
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
            // C1 follow-up to #119: station-slot ABA defense on the
            // spatial seam. Skip silently if the owner was tombstoned
            // or reused between enqueue and apply. Mirrors the
            // substrate `apply_core_effect` gate from #119. Without
            // this, `dispatch_drone_for_mode(NEW_owner, mode)` would
            // decrement NEW's reservoir for a flight that targeted OLD.
            // Both `is_valid` AND generation are required — generation
            // alone matches a tombstoned-but-not-yet-reused slot
            // (`generations[idx]` only bumps on REUSE, not on tombstone).
            if !port
                .station_arrays
                .station_aba_ok(owner.station, station_generation)
            {
                return;
            }
            // Contract gate (GH #113): the scheduler must not commit a
            // match against a supplier with no available drone. A
            // `false` here means a phantom flight — the corresponding
            // `PortWithdraw` + `PortEnergyWithdraw` substrate effects
            // already drained items + energy without a drone actually
            // departing, and the matching `Return` will later
            // increment the reservoir for a drone that never left.
            // `debug_assert!` (not `assert!`) — fires under
            // `sanity-check` / `--all-features` (where the test matrix
            // runs) but costs nothing in release. Permanent regression
            // gate regardless of #113's WONTFIX/FIX outcome.
            let ok = spatial
                .station_index
                .dispatch_drone_for_mode(owner.station, mode);
            debug_assert!(
                ok,
                "Scheduled Dispatch fired with no available drone for \
                 station {:?} mode {:?} at tick {} — contract violation \
                 (the scheduler shouldn't have committed this match). \
                 Possible causes: (a) PRE-Dispatch CapacityUpdate broadcast \
                 over-counted available_drones (GH #113); (b) a mutation \
                 invalidated the dispatch but failed to enqueue cancellation. \
                 Investigate by tracing back the originating FlightInfo's \
                 schedule-time supplier state.",
                owner.station, mode, current_tick,
            );
        }
        SchedulerEventKind::Return {
            owner,
            station_generation,
            mode,
        } => {
            // C1 follow-up to #119: same ABA defense as Dispatch.
            // Skip silently if owner was tombstoned/reused — no
            // reservoir increment, no wake on NEW. For Converted
            // re-queue (`SpatialSim::cancel` step 5), the original
            // stamp is preserved by reusing the swept Return event
            // verbatim, so the gate fires correctly even on the
            // re-queued event.
            if !port
                .station_arrays
                .station_aba_ok(owner.station, station_generation)
            {
                return;
            }
            spatial
                .station_index
                .return_drone_for_mode(owner.station, mode);
            spatial.station_index.wake(owner.station);
        }
        SchedulerEventKind::DeliveryCleanup { demander } => {
            // Post-#121 footgun-1: drone-private cleanup for a
            // successfully-delivered flight. The paired substrate
            // `PortDeposit` ran first (substrate drain precedes
            // spatial drain in `SpatialSim::pre_core`); this
            // arm now does the demander-side reservation cleanup that
            // used to ride inline in `apply_core_effect`'s
            // `PortDeposit` arm.
            //
            // The `demander` payload duplicates the authoritative
            // `(station_id, slot_id)` stored on the `PendingRequest`
            // entry — the debug_assert below loud-fails if the two
            // disagree, catching a mis-enqueued `DeliveryCleanup`
            // before it can debit the wrong slot in release builds
            // (per codex round-2 must-fix). Production clears use the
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
                    pending.station_id, demander.station,
                    "DeliveryCleanup demander/pending station mismatch (correlation {:?}): \
                     pending {:?}, event {:?}",
                    event.correlation, pending.station_id, demander.station,
                );
                debug_assert_eq!(
                    pending.slot_id, demander.slot,
                    "DeliveryCleanup demander/pending slot mismatch (correlation {:?}): \
                     pending {:?}, event {:?}",
                    event.correlation, pending.slot_id, demander.slot,
                );
                port.station_arrays.slot_clear_incoming_reservation(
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
    power_buffers: &StationPowerBuffers,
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
    // demander-delivery tick + `DEMAND_REQUEST_SLACK` (GH #156). If we
    // land here it means the network either never received the
    // original `DemandRequest` or the cancel/`DeliveryCleanup` was
    // dropped on the way back — genuine pipeline-message-loss bugs
    // worth surfacing in debug builds. Production cleanup still runs
    // so the station can recover.
    //
    // Phase 7a-ii: pre-hoist disjoint `&mut` borrows of
    // `port.station_arrays` and `spatial.station_index` so the
    // `spatial.pending_requests.retain(...)` closure can mutate both
    // without conflicting with the outer `&mut spatial.pending_requests`
    // receiver borrow — Rust 2024 disjoint capture allows this because
    // `pending_requests` and `station_index` are disjoint fields of
    // `spatial`.
    let station_arrays = &mut port.station_arrays;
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
            station_arrays.slot_clear_incoming_reservation(
                pr.station_id,
                pr.slot_id,
                pr.reserved_quantity,
            );
            // Phase 7a-ii: wake the demander on the spatial-owned index.
            station_index.wake(pr.station_id);
            false
        } else {
            true
        }
    });

    for station_idx in 0..port.station_arrays.len() {
        let station_id = StationId::new(station_idx as u16);

        // Phase 7a-ii: explicit liveness skip BEFORE reading
        // `is_awake` / `wake_at_tick` — stale spatial wake state on a
        // tombstoned slot is never read (lets
        // `SegmentStationSpatialIndex` removal stay a no-op). Behavior-
        // identical to the prior implicit skip (dead slot had
        // `wake_at_tick == TICK_NEVER` so no timed wake; `is_awake ==
        // false` so the loop body continued anyway).
        if !port.station_arrays.is_valid(station_id) {
            continue;
        }

        // Process timed wakes
        if spatial.station_index.wake_at_tick(station_id) <= current_tick {
            spatial.station_index.wake(station_id);
        }

        if !spatial.station_index.is_awake(station_id) {
            continue;
        }

        // No actionable demand → sleep (with timed retry for sub-threshold demand)
        if !port.station_arrays.has_actionable_demand(station_id) {
            if port.station_arrays.has_sub_threshold_demand(station_id) {
                spatial
                    .station_index
                    .schedule_wake(station_id, current_tick + SUB_THRESHOLD_DEMAND_RETRY_TICKS);
            }
            spatial.station_index.sleep(station_id);
            continue;
        }

        // Phase 7a-i: `network_id` relocated out of `SegmentStationArrays`
        // to the spatial-owned `station_index` column-mirror.
        let network_id = spatial.station_index.network_id(station_id);
        let max_drone_capacity = network_config_ids
            .get(network_id)
            .and_then(|&config_id| cost_registry.try_get(config_id))
            .map_or(0, |c| c.max_drone_capacity);

        let generated = process_station_demand_requests(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffers,
            max_drone_capacity,
        );

        // Always sleep after processing — wake on events or timed retry
        spatial.station_index.sleep(station_id);

        if !generated {
            // Had demand space but no supplier in cache → timed retry
            spatial
                .station_index
                .schedule_wake(station_id, current_tick + CAPACITY_BROADCAST_INTERVAL + 1);
        }
    }
}

/// Processes demand slots for a single station, generating DemandRequests.
///
/// Returns `true` if at least one `DemandRequest` was pushed.
fn process_station_demand_requests(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: StationId,
    segment: SegmentId,
    tick: Ticks,
    power_buffers: &StationPowerBuffers,
    max_drone_capacity: u16,
) -> bool {
    // Phase 7a-i: `network_id` / `coordinates` relocated out of
    // `SegmentStationArrays` to the spatial-owned `station_index`
    // column-mirror; `power_consumer_id` stays core (substrate).
    // Phase 7a-iii: drone reservoir reads also relocated to the
    // spatial-owned `station_index`.
    let network_id = spatial.station_index.network_id(station_id);
    let demander_coords = spatial.station_index.coordinates(station_id);
    let consumer_id = port.station_arrays.power_consumer_id(station_id);

    // Drone availability for both modes. Counts (not flags) so the
    // network's `schedule_pull_trips` can reserve drones across
    // multiple matched demands from this demander in a single
    // scheduling pass.
    let available_local_drones = spatial.station_index.available_drones(station_id);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);
    // Post-#118: scheduler-facing reads use post-reservation
    // `available_energy`, not raw `buffer_level`. This ensures the
    // demander's per-pass budget reflects what's actually schedulable
    // (raw buffer minus outstanding `reserved_energy`).
    let available_energy = power_buffers.available_energy(consumer_id);

    // Get demand slots needing items (with min_batch from slot config)
    let demand_info = port.collect_demand_slots_with_min_batch(station_id);

    let mut generated = false;

    for mut info in demand_info {
        if info.available < info.min_batch_size {
            continue;
        }

        // Use local cache as optimization to skip obviously-doomed requests.
        // Use find_supplier_any_global_position to include cross-position suppliers
        // for global transport when no same-position supplier is available.
        let has_potential_supplier = spatial
            .drone_queues
            .supplier_cache()
            .find_supplier_any_global_position(info.item_type, 1, demander_coords)
            .is_some();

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

        // Emit one sub-request per batch chunk (each gets its own RequestId)
        while info.available >= info.min_batch_size {
            let batch = info.available.min(effective_max);

            let request_id = spatial.next_request_id();

            let request = DemandRequest {
                request_id,
                network_id,
                demander: StationRef {
                    segment,
                    local: station_id,
                },
                demander_slot: info.slot_id,
                demander_coords,
                item_type: info.item_type,
                quantity: batch,
                min_batch: info.min_batch_size,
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
            // Step 1: routed through the generic `PortReserve`
            // primitive ([`SegmentPortState::apply_port_reserve`]),
            // applied **in place at this exact point** (post-parallel
            // demand-gen) — byte-identical to the legacy
            // `slot_reserve_incoming` (NOT deferred; that is
            // Step 2's explicit-phase work).
            if !port.apply_port_reserve(
                CorePort {
                    segment,
                    port: factory_types::PortId {
                        station: station_id,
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
                    consumer_id,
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

/// Broadcasts capacity updates for supply slots (periodic, every N ticks).
///
/// Suppliers advertise their available capacity so demanders can cache it locally.
pub fn maybe_broadcast_capacity_updates(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    segment: SegmentId,
    current_tick: Ticks,
    power_buffers: &StationPowerBuffers,
) {
    // Tick down the countdown each call
    spatial.drone_queues.tick_broadcast_countdown();

    if !spatial.drone_queues.should_broadcast_capacity() {
        return;
    }
    spatial.drone_queues.reset_broadcast_countdown();

    for station_idx in 0..port.station_arrays.len() {
        let station_id = StationId::new(station_idx as u16);
        broadcast_station_capacity(
            port,
            spatial,
            station_id,
            segment,
            current_tick,
            power_buffers,
        );
    }
}

/// Broadcasts capacity for a single station's supply slots.
///
/// The per-station `StationSlots` borrow is hoisted once before the
/// per-slot loop so the #92 per-station indirection is paid once per
/// call instead of once per slot.
fn broadcast_station_capacity(
    port: &mut SegmentPortState,
    spatial: &mut SegmentSpatialState,
    station_id: StationId,
    segment: SegmentId,
    tick: Ticks,
    power_buffers: &StationPowerBuffers,
) {
    let Some(config) = port.station_arrays.config(station_id) else {
        return;
    };
    let Some(slots) = port.station_arrays.station_slots(station_id) else {
        return;
    };
    if slots.slot_count() < config.slots.len() {
        return;
    }

    // Phase 7a-i: `coordinates` / `network_id` relocated out of
    // `SegmentStationArrays` to the spatial-owned `station_index`.
    // Phase 7a-iii: drone reservoir reads also relocated.
    let coordinates = spatial.station_index.coordinates(station_id);
    let network_id = spatial.station_index.network_id(station_id);

    // Station-level info (shared across all slots)
    let available_local_drones = spatial.station_index.available_drones(station_id);
    let available_global_drones = spatial
        .station_index
        .available_drones_for_mode(station_id, TransportMode::Global);
    let consumer_id = port.station_arrays.power_consumer_id(station_id);
    // Post-#118: capacity broadcast advertises post-reservation
    // available energy so demanders don't overcommit against
    // already-reserved supplier energy.
    let available_energy = power_buffers.available_energy(consumer_id);

    for (slot_idx, slot_config) in config.slots.iter().enumerate() {
        // Skip unconfigured or non-supply slots
        let Some(item_type) = slot_config.item_type else {
            continue;
        };
        if !slot_config.is_supply() {
            continue;
        }

        let slot_id = StationSlotId(slot_idx as u32);
        let available = slots.available_to_supply_unchecked(slot_idx);

        let update = CapacityUpdate {
            supplier: StationRef {
                segment,
                local: station_id,
            },
            slot_id,
            item_type,
            available,
            coordinates,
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
    use factory_core::drone::config::{StationConfig, StationSlotConfig};
    use factory_core::power::StationPowerBuffers;
    use factory_spatial_types::{DroneModeConfig, GlobalPosition};
    use factory_types::{DroneNetworkId, PowerNetworkId, SegmentId, SlotLimitConfigId, StationId};

    fn segment_id() -> SegmentId {
        SegmentId::new(0, 0)
    }

    /// Sets up port + spatial state with one demand station and a seeded supplier cache.
    fn setup_demand_generation_test(
        demand_capacity: u16,
        max_batch_size: u16,
    ) -> (SegmentPortState, SegmentSpatialState, StationPowerBuffers) {
        let mut port = SegmentPortState::new();
        let mut spatial = SegmentSpatialState::new();
        let mut power_buffers = StationPowerBuffers::new();

        let mut slot_config = StationSlotConfig::demand(42, demand_capacity);
        if max_batch_size > 0 {
            slot_config = slot_config.with_max_batch_size(max_batch_size);
        }

        let config = StationConfig::new(vec![slot_config], SlotLimitConfigId(0))
            .with_energy_buffer_capacity(10000)
            .with_charge_rate(1000);

        let consumer_id = power_buffers.add_station_consumer(
            Some(PowerNetworkId(0)),
            config.energy_buffer_capacity,
            config.energy_charge_rate,
            StationId::new(0),
        );
        // Phase 7a-i: core's `add_station` no longer takes coordinates /
        // network_id; the spatial `station_index` mirrors them so the
        // demand-gen reads (`network_id` / `coordinates`) resolve.
        // Phase 7a-iii: drone-count config also rides on the spatial
        // index (`local_drones` / `global_drones` columns) instead of
        // `StationConfig`.
        let station_id = port.add_station(segment_id(), config, consumer_id);
        spatial.station_index.add(
            station_id,
            GlobalPosition::at_origin(0, 0),
            DroneNetworkId(0),
            DroneModeConfig::new(3),
            DroneModeConfig::default(),
        );

        power_buffers.add_energy(consumer_id, 10000);

        let supplier = StationRef {
            segment: SegmentId::new(1, 0),
            local: StationId::new(0),
        };
        let update = factory_spatial_types::CapacityUpdate {
            supplier,
            slot_id: StationSlotId(0),
            item_type: 42,
            available: 200,
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: DroneNetworkId(0),
            tick: 0,
            push_enabled: false,
            available_local_drones: 5,
            available_global_drones: 0,
            available_energy: 10000,
        };
        spatial
            .drone_queues
            .supplier_cache_mut()
            .apply_updates(&[update], 0);

        (port, spatial, power_buffers)
    }

    #[test]
    fn generate_demand_requests_splits_by_max_batch_size() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = empty_registry();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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

    #[test]
    fn generate_demand_requests_no_max_batch_emits_single_request() {
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = empty_registry();

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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

    fn empty_registry() -> (
        transport_cost::TransportCostConfigRegistry,
        factory_core::utils::dense_map::DenseMap<DroneNetworkId, TransportCostConfigId>,
    ) {
        (
            transport_cost::TransportCostConfigRegistry::new(),
            factory_core::utils::dense_map::DenseMap::new(),
        )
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
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(20);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(10);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 25);
        let (reg, ids) = registry_with_cap(30);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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
        let (mut port, mut spatial, power_buffers) = setup_demand_generation_test(100, 0);
        let (reg, ids) = registry_with_cap(0);

        generate_demand_requests(
            &mut port,
            &mut spatial,
            segment_id(),
            0,
            &power_buffers,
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
}
