//! Segment-local spatial/port state (factory-spatial extraction, Step 4a).
//!
//! The legacy `SegmentDroneState` is split into:
//!
//! * [`SegmentPortState`] — the belt-coupled **core port endpoint**:
//!   `station_arrays` (`StationSlots` inventory/transfer, drone-count
//!   reservoirs, `StationConfig`, power-consumer ids, the port's own
//!   sleep/wake + tombstone bookkeeping) and the generic per-segment
//!   `effect_apply_queue`. Stays in `factory-core`.
//! * `SegmentSpatialState` (factory-spatial Step 5c-ii: moved to the
//!   `factory-spatial` crate) — the scheduler-facing state: `drone_queues`
//!   (IPC double-buffer + supplier cache) and `pending_requests` (the
//!   `RequestId → reserved_qty` ledger). Relocates to `factory-spatial`
//!   in Step 4c-ii.
//!
//! Both are sibling fields of `Segment` (`port_state` before
//! `spatial_state`). Methods that touch *both* structs are free
//! `pub(crate)` functions taking disjoint `&mut` borrows so the legacy
//! `SegmentDroneState` method bodies are reproduced **statement-for-
//! statement** (only `self.station_arrays`/`self.effect_apply_queue` →
//! `port.*` and `self.drone_queues`/`self.pending_requests` →
//! `spatial.*`). This is a pure field-relocation + rename: no statement,
//! branch, ordering key, wake call, or arithmetic changes — byte-
//! identical `wake_traj`; the `Segment` rkyv field order changes
//! (`station_arrays, effect_apply_queue, drone_queues, pending_requests`)
//! so `SAVE_VERSION` bumps and `state_traj` re-records (Step 4a, see
//! `step4-design-woolly-zebra.md` §4).

use std::collections::BTreeMap;

use crate::power::StationPowerBuffers;
use factory_types::{
    CompactEnergy, PortId, PowerConsumerId, SegmentId, StationId, StationSlotId, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::config::StationConfig;
use super::effect::{CoreCorrelationId, CorePort, EffectKind, EnqueuedEffect, PortObservable};
use super::station::{SegmentStationArrays, StationSlotOps};

/// Information about a demand slot that needs items.
///
/// `pub` STAY-core seam (factory-spatial Step 5c-ii): the return type
/// of the now-`pub` `SegmentPortState::collect_demand_slots_with_min_batch`,
/// consumed field-by-field by the relocated
/// `factory_spatial::segment_spatial_state::generate_demand_requests`
/// cross-crate. Pure visibility promotion, zero behavior (diff-gate
/// audited).
pub struct DemandSlotInfo {
    pub slot_id: StationSlotId,
    pub item_type: factory_types::ItemType,
    pub available: u16,
    pub min_batch_size: u16,
    pub max_batch_size: u16,
}

// =============================================================================
// SegmentPortState — the belt-coupled core port endpoint
// =============================================================================

/// Segment-local **core port endpoint**: station storage + the generic
/// effect-apply queue. Stays in `factory-core` (the belt drain target).
///
/// `PartialEq` is manual (below) instead of derived so the debug-only
/// `effect_drain_count` field doesn't poison snapshot round-trip
/// equality checks (it's a transient runtime invariant, not part of
/// canonical state — same logical exclusion as the existing
/// `#[rkyv(with = Skip)]` on it).
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentPortState {
    /// Segment-local station storage (SoA for performance).
    ///
    /// `pub` STAY-core seam (factory-spatial Step 5c-ii): the relocated
    /// `factory_spatial::segment_spatial_state` free fns
    /// (`apply_scheduler_event` / `generate_demand_requests` / …) + the
    /// `SpatialSim` cancel-lane access this field directly cross-crate
    /// (verbatim disjoint-field-borrow bodies). Pure visibility
    /// promotion, zero behavior (diff-gate audited).
    pub station_arrays: SegmentStationArrays,
    /// Per-segment generic effect-apply queue (Step 1 of the
    /// factory-spatial extraction; replaces the legacy
    /// `BTreeMap<Ticks, Vec<(DroneEventKind, FlightInfo)>>`).
    ///
    /// Keyed by the absolute tick at which the queued effect should
    /// fire. Each entry is an [`EnqueuedEffect`] — a drone-agnostic
    /// [`CoreEffect`](super::effect::CoreEffect) plus the [`CoreCorrelationId`] (so the cancel
    /// lane can sweep a flight's effects) and an [`EffectKind`] tag
    /// (so the per-disposition kind-mask sweeps selectively).
    ///
    /// Drained + applied by core at the **wave head** (GH #157):
    /// [`crate::world::Segment::apply_due_port_effects`], called once
    /// per segment per tick from `Universe::prepare_and_run_segment`.
    /// Addons are pure producers on this channel. Cancellations sweep
    /// through [`SegmentPortState::sweep_effects`] (addon `pre_core`
    /// work, always before the wave drain), with optional re-queue at
    /// `new_return_tick` for the
    /// [`factory_spatial_types::FlightDisposition::Converted`]
    /// disposition.
    ///
    /// **BTreeMap** for deterministic iteration order across server
    /// and client mirrors. Inner `Vec` order is retained — within a
    /// tick the queue effectively orders effects by ingest order; per
    /// the design, no two effects on the same segment+tick depend on
    /// each other (they target disjoint slots / counters or the same
    /// counter monotonically).
    ///
    /// Serialized so snapshots preserve scheduled effects past a
    /// resync barrier.
    effect_apply_queue: BTreeMap<Ticks, Vec<EnqueuedEffect>>,
    /// Channel-ownership debug counter for [`Self::drain_effects_at`]
    /// (post-#118 review #121 footgun-2). Counts per-tick drains; reset
    /// by [`Self::reset_per_tick_drain_counters`] at tick start (the
    /// `CompositionDriver::run` driver iterates every segment and calls
    /// that). A second tick-time call fires `debug_assert!` pointing at
    /// the channel-ownership contract: each core→addon channel has
    /// **exactly one** consuming addon per orchestrator tick (see the
    /// `factory_spatial::composition::Addon` doc); a second drainer
    /// silently gets an empty Vec (`BTreeMap::remove` semantics) without
    /// this guard. `#[cfg(debug_assertions)]` — zero release cost.
    /// `#[rkyv(with = Skip)]` — excluded from save / `state_hash`
    /// (transient runtime invariant, not part of canonical state).
    /// `u8` (not `AtomicU8` like the D3 sibling on
    /// [`crate::world::Universe`]): every drain takes `&mut self`, so
    /// the increment doesn't need interior mutability; the reset goes
    /// through `&mut self` after locking `Mutex<Segment>`'s parent
    /// (the only way to reach `port_state` cross-crate is the lock).
    #[cfg(debug_assertions)]
    #[rkyv(with = rkyv::with::Skip)]
    effect_drain_count: u8,
}

impl Default for SegmentPortState {
    fn default() -> Self {
        Self::new()
    }
}

impl PartialEq for SegmentPortState {
    fn eq(&self, other: &Self) -> bool {
        // `effect_drain_count` is intentionally skipped — it's a
        // debug-only transient channel-ownership counter (post-#118
        // review #121 footgun-2) that's reset per tick by the
        // orchestrator. Snapshot round-trip equality must not depend
        // on its value (rkyv `Skip` deserializes it to 0 regardless
        // of the source's runtime value).
        self.station_arrays == other.station_arrays
            && self.effect_apply_queue == other.effect_apply_queue
    }
}

impl SegmentPortState {
    /// Creates a new empty port state.
    pub fn new() -> Self {
        Self {
            station_arrays: SegmentStationArrays::new(),
            effect_apply_queue: BTreeMap::new(),
            #[cfg(debug_assertions)]
            effect_drain_count: 0,
        }
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    pub fn station_arrays(&self) -> &SegmentStationArrays {
        &self.station_arrays
    }

    pub fn station_arrays_mut(&mut self) -> &mut SegmentStationArrays {
        &mut self.station_arrays
    }

    // =========================================================================
    // Generic effect-apply queue (Step 1 of the factory-spatial extraction)
    // =========================================================================
    //
    // The effect-apply queue is the segment-side counterpart to the
    // server's `FlightInfo` broadcasts: each broadcast resolves
    // locally (via `SpatialSim::enqueue_outputs` →
    // `collect_flight_events`) into 3 generic substrate `CoreEffect`s
    // (`EnergyWithdraw` + `Withdraw` at `dispatch_tick`, `Deposit`
    // at `delivery_tick`), enqueued at the wire-supplied tick. Core
    // drains and applies them in order at the wave head (GH #157 —
    // `Segment::apply_due_port_effects`); the spatial addon's
    // `post_core` reconstructs the capacity rebroadcast from the
    // per-tick applied log. (Pre-Phase-7b the queue carried `Dispatch /
    // Pickup / Delivery / Return` agent-vocab kinds; #105 narrowed the
    // substrate kinds to `{EnergyWithdraw, Withdraw, Deposit}` and
    // moved the agent-side reservoir / wake to spatial's parallel
    // `scheduler_apply_queue`.)

    /// Enqueues an effect to apply at `tick`. The caller
    /// (`SpatialSim::enqueue_outputs` / `enqueue_flight_events` /
    /// the `Converted` cancel re-queue) is responsible for routing
    /// the effect onto the segment that owns its port (the apply
    /// re-checks defensively).
    pub fn enqueue_effect(&mut self, tick: Ticks, effect: EnqueuedEffect) {
        self.effect_apply_queue
            .entry(tick)
            .or_default()
            .push(effect);
    }

    /// Removes and returns all effects scheduled at exactly `tick`.
    /// Returns an empty `Vec` if there are no effects for the tick.
    ///
    /// **Channel-ownership contract (post-#118 review #121 footgun-2,
    /// GH #157):** core owns this drain — the sole tick-time caller is
    /// the wave-head [`crate::world::Segment::apply_due_port_effects`].
    /// Addons are pure producers; an addon's tick-time drain is the
    /// second call and fires the `debug_assert!`. Reset per tick by
    /// [`Self::reset_per_tick_drain_counters`], which
    /// `CompositionDriver::run` invokes for every segment via
    /// [`crate::world::Universe::reset_per_tick_segment_drain_counters`]
    /// before any addon hook. Mirrors the
    /// [`crate::world::Universe::drain_structural_log`] D3 pattern for
    /// per-segment channels.
    ///
    /// **Stale-key check (#152):** every key strictly before `tick`
    /// (serial tick order, [`factory_types::tick_is_after`] — wrap-safe)
    /// must already have been drained — a remaining earlier key is an
    /// effect that can never fire (each drain removes only its own key). With
    /// the drain at the wave head (GH #157), any addon's `pre_core`
    /// enqueue — same-tick included — lands before the drain regardless
    /// of slice order; the canonical producer of a stale entry is a
    /// **`post_core`** same-tick enqueue (a `post_core` producer must
    /// future-stamp `>= tick + 1` — see the factory-spatial
    /// `composition` module doc, "The in-wave apply contract").
    /// Debug-asserted; drain ticks must therefore be visited in
    /// serially nondecreasing order.
    pub fn drain_effects_at(&mut self, tick: Ticks) -> Vec<EnqueuedEffect> {
        #[cfg(debug_assertions)]
        {
            self.effect_drain_count = self.effect_drain_count.saturating_add(1);
            debug_assert!(
                self.effect_drain_count == 1,
                "SegmentPortState::drain_effects_at called {} times this orchestrator tick — \
                 channel-ownership contract violated. Core owns this drain (GH #157): the sole \
                 tick-time caller is the wave-head `Segment::apply_due_port_effects`; addons are \
                 pure producers on this channel (see the factory-composition crate docs). \
                 Tick argument: {tick}.",
                self.effect_drain_count
            );
        }
        debug_assert!(
            !self
                .effect_apply_queue
                .keys()
                .any(|k| factory_types::tick_is_after(tick, *k)),
            "stale effect_apply_queue entry before drain tick {tick} (first stale: {:?}) — an \
             effect was enqueued for a tick whose drain already ran and can never be applied. \
             Core drains this queue at the wave head (GH #157), after every addon's pre_core — \
             a post_core producer must future-stamp (>= current_tick + 1; see the \
             factory-spatial `composition` module doc, \"The in-wave apply contract\").",
            self.effect_apply_queue
                .iter()
                .find(|(k, _)| factory_types::tick_is_after(tick, **k))
                .map(|(k, v)| (*k, v.len()))
        );
        self.effect_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Reset the per-tick drain counter that backs
    /// [`Self::drain_effects_at`]'s channel-ownership debug-assert
    /// (post-#118 review #121 footgun-2). Invoked per-segment by
    /// `CompositionDriver::run` at tick start (via
    /// [`crate::world::Segment::reset_per_tick_drain_counters`]). No-op
    /// outside debug builds.
    pub fn reset_per_tick_drain_counters(&mut self) {
        #[cfg(debug_assertions)]
        {
            self.effect_drain_count = 0;
        }
    }

    /// Drops queued effects whose [`CoreCorrelationId`] matches
    /// `correlation` and whose [`EffectKind`] is in `kinds`. Used by
    /// every cancellation disposition in
    /// `SpatialSim::cancel` (factory-spatial Step 5c-ii) — the
    /// substrate-side kind mask narrows to the effects the
    /// disposition sweeps. Per Phase 7b (#105) the disposition-to-mask
    /// table lives in `factory_spatial::sim::cancel_sweep_kinds`:
    /// `OwnerKilledOutbound` → `[EnergyWithdraw, Withdraw, Deposit]`
    /// (all three substrate kinds); `OwnerKilledReturning` → `[]`
    /// (substrate side has no Return — Return is spatial-only post-7b);
    /// `Converted` → `[Withdraw, Deposit]` (cargo half only);
    /// `AgedOut` → empty mask = no-op. The parallel spatial-side
    /// `scheduler_apply_queue` (in `factory_spatial::SegmentSpatialState`)
    /// is swept by its `sweep_scheduler_events` with the matching
    /// `SchedulerEventKindTag` mask.
    ///
    /// Byte-identical to the legacy `(network_id, flight_id)` + kind
    /// filter: a flight is created from exactly one `DemandRequest`,
    /// so its `correlation` (== `FlightInfo.request_id`) uniquely keys
    /// all of its queued effects (see [`CoreCorrelationId`]).
    #[must_use = "silently dropping the swept entries re-introduces the pre-#118 \
                  reservation leak: the cancel-lane caller must iterate and release \
                  reserved_energy for each unfired PortEnergyWithdraw"]
    pub fn sweep_effects(
        &mut self,
        correlation: CoreCorrelationId,
        kinds: &[EffectKind],
    ) -> Vec<EnqueuedEffect> {
        // #118: returns the swept entries so the cancel-lane caller
        // (`SpatialSim::cancel`'s sweep loop) can iterate them and
        // release any reservations they hold (specifically the
        // `reserved_energy` for unfired `PortEnergyWithdraw` entries).
        // For all other variants this list is informational and ignored.
        let mut swept = Vec::new();
        for effects in self.effect_apply_queue.values_mut() {
            effects.retain(|ee| {
                let drop_it = ee.correlation == correlation && kinds.contains(&ee.kind);
                if drop_it {
                    swept.push(*ee);
                }
                !drop_it
            });
        }
        self.effect_apply_queue.retain(|_, v| !v.is_empty());
        swept
    }

    /// `PortReserve` primitive: `+= reserved_incoming`. **No wake.**
    /// Returns `false` iff the slot/station vanished (the in-place
    /// demand-gen caller uses this to `break`, mirroring the legacy
    /// `slot_reserve_incoming` bool). Shared by the queued effect lane
    /// (the defensive `PortReserve` arm of
    /// [`crate::world::Segment::apply_due_port_effects`] — never
    /// enqueued in production) and the in-place demand-gen
    /// reservation — applied **in place at the same point** as the
    /// legacy `slot_reserve_incoming` (Step 1 does NOT defer it to the
    /// next tick; the deferred phase-7 form is Step 2's
    /// explicit-driver-phase work).
    // factory-spatial Step 5c-ii: `pub` STAY-core seam — the relocated
    // `factory_spatial::segment_spatial_state::generate_demand_requests`
    // calls this cross-crate. Pure visibility, zero behavior.
    pub fn apply_port_reserve(&mut self, port: CorePort, qty: u16) -> bool {
        self.station_arrays
            .slot_reserve_incoming(port.port.station, port.port.slot, qty)
    }

    /// `PortEnergyReserve` primitive: `+= reserved_energy` on the
    /// node's power buffer (#118). **No wake.** Returns `false` iff the
    /// supplier slot is dead OR `available_energy < qty` — the
    /// flight-commit caller `debug_assert!`s the bool, since the
    /// scheduler pre-check at `factory_spatial::network::*::schedule_*_trips`'
    /// transport-mode arm guarantees `true` in practice.
    ///
    /// Applied **in place at flight commit** (never enqueued onto
    /// `effect_apply_queue`; symmetric to [`Self::apply_port_reserve`]).
    /// The disjoint `&mut StationPowerBuffers` argument reflects that
    /// the energy substrate lives in `power_buffers`, not
    /// `station_arrays`; the caller obtains the pair via
    /// `Segment::port_power_parts_mut()`.
    #[must_use = "silently dropping the bool re-introduces the pre-#118 overcommit \
                  window: a failed reservation must abort the flight commit"]
    pub fn apply_port_energy_reserve(
        &mut self,
        node: CorePort,
        qty: CompactEnergy,
        power_buffers: &mut StationPowerBuffers,
    ) -> bool {
        let consumer_id = self.station_arrays.power_consumer_id(node.port.station);
        power_buffers.slot_reserve_energy(consumer_id, qty)
    }

    /// Phase 7c (#106): snapshots the **pure-core**
    /// [`PortObservable`] projection for a station slot —
    /// substrate-only fields, no agent vocab. Replaces the pre-7c
    /// `snapshot_supply_observable` which returned the mixed
    /// `PortSupplyObservable`; the 4 spatial-domain fields the legacy
    /// observable carried (`coordinates`, `network_id`,
    /// `available_local_drones`, `available_global_drones`) are now
    /// joined consumer-side via
    /// `factory_spatial::observable_join::PortSupplyJoined::from_observable_and_index`.
    ///
    /// Captured immediately after a substrate mutation (e.g. a
    /// `PortWithdraw`'s item-count decrement) so any same-tick earlier
    /// substrate effect on this station is already reflected.
    /// `config(station).is_none()` ⇒ `station_present = false`, which
    /// makes the spatial consumer skip the push (matching the legacy
    /// early-return).
    ///
    /// The transition bits (`became_non_full`, `became_non_empty`) are
    /// read **non-destructively** via
    /// [`crate::drone::station::StationSlots::became_non_full_at`] /
    /// [`crate::drone::station::StationSlots::became_non_empty_at`] —
    /// the intra-core belt-wake path still owns the destructive
    /// `check_and_clear_transitions` consume contract. The caller
    /// (`wake_station_slot_neighbors` post-consume) overrides these
    /// fields from its just-consumed `(wake_downstream, wake_upstream)`
    /// locals when those represent the authoritative transition state.
    // factory-spatial Step 5c-ii: `pub` STAY-core seam — the relocated
    // `factory_spatial::segment_spatial_state` demand-gen / capacity
    // free fns call this cross-crate. Pure visibility, zero behavior.
    pub fn snapshot_port_observable(
        &self,
        segment: SegmentId,
        station_id: StationId,
        slot_id: StationSlotId,
        power_buffers: &StationPowerBuffers,
    ) -> PortObservable {
        let port = CorePort {
            segment,
            port: PortId {
                station: station_id,
                slot: slot_id,
            },
        };
        let available = self
            .station_arrays
            .slot_available_to_supply(station_id, slot_id)
            .unwrap_or(0);

        let Some(config) = self.station_arrays.config(station_id) else {
            return PortObservable {
                port,
                station_present: false,
                available: 0,
                push_enabled: false,
                available_energy: 0,
                became_non_full: false,
                became_non_empty: false,
            };
        };

        let push_enabled = config
            .slots
            .get(slot_id.0 as usize)
            .is_some_and(|s| s.is_push_enabled());

        let consumer_id = self.station_arrays.power_consumer_id(station_id);
        // Post-#118: `PortObservable.available_energy` feeds the
        // capacity rebroadcast (`CapacityUpdate.available_energy` in
        // `factory_spatial::segment_spatial_state::broadcast_station_capacity`).
        // Reading raw `buffer_level` here would let a post-withdraw
        // capacity update broadcast pre-reservation truth and re-open
        // the overcommit window the substrate-reservation fix is
        // designed to close.
        let available_energy = power_buffers.available_energy(consumer_id);

        let (became_non_empty, became_non_full) = self
            .station_arrays
            .station_slots(station_id)
            .map(|slots| {
                let sl = slot_id.0 as usize;
                (slots.became_non_empty_at(sl), slots.became_non_full_at(sl))
            })
            .unwrap_or((false, false));

        PortObservable {
            port,
            station_present: true,
            available,
            push_enabled,
            available_energy,
            became_non_full,
            became_non_empty,
        }
    }

    // =========================================================================
    // Station Management
    // =========================================================================

    /// Adds a station to this port state and returns its local ID.
    ///
    /// This method:
    /// 1. Registers a power consumer for the station with segment power buffers
    /// 2. Adds the station to segment-local station arrays
    /// 3. Returns the StationId
    ///
    /// The caller (Segment) is responsible for constructing the StationRef.
    pub fn add_station(
        &mut self,
        segment: SegmentId,
        config: StationConfig,
        consumer_id: PowerConsumerId,
    ) -> StationId {
        // Phase 7a-i: `coordinates` / `network_id` no longer ride the
        // core station SoA — they are mirrored into the spatial-owned
        // `SegmentStationSpatialIndex` by `SpatialSim::commit_segment_batch_paired`.
        self.station_arrays.add(segment, config, consumer_id)
    }

    /// Collects demand slot information including min_batch and max_batch for each slot.
    // factory-spatial Step 5c-ii: `pub` STAY-core seam — the relocated
    // `factory_spatial::segment_spatial_state::generate_demand_requests`
    // calls this cross-crate. Pure visibility, zero behavior.
    pub fn collect_demand_slots_with_min_batch(
        &self,
        station_id: StationId,
    ) -> Vec<DemandSlotInfo> {
        let Some(config) = self.station_arrays.config(station_id) else {
            return Vec::new();
        };

        let mut slots = Vec::new();
        for (slot_idx, slot_config) in config.slots.iter().enumerate() {
            // Skip unconfigured or non-demand slots
            let Some(item_type) = slot_config.item_type else {
                continue;
            };
            if !slot_config.is_demand() {
                continue;
            }

            let slot_id = StationSlotId(slot_idx as u32);
            if let Some(available) = self
                .station_arrays
                .slot_available_to_receive(station_id, slot_id, slot_config.capacity)
                .filter(|&n| n > 0)
            {
                slots.push(DemandSlotInfo {
                    slot_id,
                    item_type,
                    available,
                    min_batch_size: slot_config.min_batch_size,
                    max_batch_size: slot_config.max_batch_size,
                });
            }
        }
        slots
    }
}
