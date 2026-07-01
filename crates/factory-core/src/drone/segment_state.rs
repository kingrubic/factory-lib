//! Segment-local port state.
//!
//! * [`SegmentPortState`] — the belt-coupled **core port endpoint**:
//!   `station_arrays` (`StationSlots` inventory/transfer, drone-count
//!   reservoirs, `StationConfig`, power-consumer ids, the port's own
//!   sleep/wake + tombstone bookkeeping) and the generic per-segment
//!   `effect_apply_queue`. Lives in `factory-core` as
//!   `Segment.port_state`.
//! * Its scheduler-facing sibling `SegmentSpatialState` (in the
//!   `factory-drone` crate, owned per-segment by `SpatialSim`) holds
//!   `drone_queues` (IPC double-buffer + supplier cache) and
//!   `pending_requests` (the `RequestId → reserved_qty` ledger).
//!
//! Operations that need *both* structs are free functions in
//! `factory_drone::segment_spatial_state` taking disjoint `&mut`
//! borrows of the pair.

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
/// Return type of
/// [`SegmentPortState::collect_demand_slots_with_min_batch`], consumed
/// field-by-field by
/// `factory_drone::segment_spatial_state::generate_demand_requests`
/// cross-crate.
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
    /// `pub`: the
    /// `factory_drone::segment_spatial_state` free fns
    /// (`apply_scheduler_event` / `generate_demand_requests` / …) + the
    /// `SpatialSim` cancel-lane access this field directly cross-crate
    /// (disjoint-field borrows).
    pub station_arrays: SegmentStationArrays,
    /// Per-segment generic effect-apply queue.
    ///
    /// Keyed by the absolute tick at which the queued effect should
    /// fire. Each entry is an [`EnqueuedEffect`] — a drone-agnostic
    /// [`CoreEffect`](super::effect::CoreEffect) plus the [`CoreCorrelationId`] (so the cancel
    /// lane can sweep a flight's effects) and an [`EffectKind`] tag
    /// (so the per-disposition kind-mask sweeps selectively).
    ///
    /// Drained + applied by core at the **wave head**:
    /// [`crate::world::Segment::apply_due_port_effects`], called once
    /// per segment per tick from `Universe::prepare_and_run_segment`.
    /// Addons are pure producers on this channel. Cancellations sweep
    /// through [`SegmentPortState::sweep_effects`] (addon `pre_core`
    /// work, always before the wave drain), with optional re-queue at
    /// `new_return_tick` for the `FlightDisposition::Converted`
    /// disposition (the wire enum lives in `factory-drone`).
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
    /// Channel-ownership debug counter for [`Self::drain_effects_at`].
    /// Counts per-tick drains; reset
    /// by [`Self::reset_per_tick_drain_counters`] at tick start (the
    /// `CompositionDriver::run` driver iterates every segment and calls
    /// that). A second tick-time call fires `debug_assert!` pointing at
    /// the channel-ownership contract: each core→addon channel has
    /// **exactly one** consuming addon per orchestrator tick (see the
    /// `factory_drone::composition::Addon` doc); a second drainer
    /// silently gets an empty Vec (`BTreeMap::remove` semantics) without
    /// this guard. `#[cfg(debug_assertions)]` — zero release cost.
    /// `#[rkyv(with = Skip)]` — excluded from save / `state_hash`
    /// (transient runtime invariant, not part of canonical state).
    /// `u8` (not `AtomicU8` like the sibling counter on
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
        // debug-only transient channel-ownership counter that's reset
        // per tick by the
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
    // Generic effect-apply queue
    // =========================================================================
    //
    // The effect-apply queue is the segment-side counterpart to the
    // server's `FlightInfo` broadcasts: each broadcast resolves
    // locally (via `SpatialSim::enqueue_outputs` →
    // `collect_flight_events`) into 3 generic substrate `CoreEffect`s
    // (`EnergyWithdraw` + `Withdraw` at `dispatch_tick`, `Deposit`
    // at `delivery_tick`), enqueued at the wire-supplied tick. Core
    // drains and applies them in order at the wave head
    // (`Segment::apply_due_port_effects`); the spatial addon's
    // `post_core` reconstructs the capacity rebroadcast from the
    // per-tick applied log. (The substrate kinds are `{EnergyWithdraw,
    // Withdraw, Deposit}`; the agent-side reservoir / wake live on
    // spatial's parallel `scheduler_apply_queue`.)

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
    /// **Channel-ownership contract:** core owns this drain — the sole
    /// tick-time caller is
    /// the wave-head [`crate::world::Segment::apply_due_port_effects`].
    /// Addons are pure producers; an addon's tick-time drain is the
    /// second call and fires the `debug_assert!`. Reset per tick by
    /// [`Self::reset_per_tick_drain_counters`], which
    /// `CompositionDriver::run` invokes for every segment via
    /// [`crate::world::Universe::reset_per_tick_segment_drain_counters`]
    /// before any addon hook. Mirrors the
    /// [`crate::world::Universe::drain_structural_log`] guard pattern
    /// for per-segment channels.
    ///
    /// **Stale-key check:** every key strictly before `tick`
    /// (serial tick order, [`factory_types::tick_is_after`] — wrap-safe)
    /// must already have been drained — a remaining earlier key is an
    /// effect that can never fire (each drain removes only its own key). With
    /// the drain at the wave head, any addon's `pre_core`
    /// enqueue — same-tick included — lands before the drain regardless
    /// of slice order; the canonical producer of a stale entry is a
    /// **`post_core`** same-tick enqueue (a `post_core` producer must
    /// future-stamp `>= tick + 1` — see the factory-drone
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
                 channel-ownership contract violated. Core owns this drain: the sole \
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
             Core drains this queue at the wave head, after every addon's pre_core — \
             a post_core producer must future-stamp (>= current_tick + 1; see the \
             factory-drone `composition` module doc, \"The in-wave apply contract\").",
            self.effect_apply_queue
                .iter()
                .find(|(k, _)| factory_types::tick_is_after(tick, **k))
                .map(|(k, v)| (*k, v.len()))
        );
        self.effect_apply_queue.remove(&tick).unwrap_or_default()
    }

    /// Reset the per-tick drain counter that backs
    /// [`Self::drain_effects_at`]'s channel-ownership debug-assert.
    /// Invoked per-segment by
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
    /// `SpatialSim::cancel` — the
    /// substrate-side kind mask narrows to the effects the
    /// disposition sweeps. The disposition-to-mask
    /// table lives in `factory_drone::sim::cancel_sweep_kinds`:
    /// `OwnerKilledOutbound` → `[EnergyWithdraw, Withdraw, Deposit]`
    /// (all three substrate kinds); `OwnerKilledReturning` → `[]`
    /// (the substrate side has no Return — Return is spatial-only);
    /// `Converted` → **direction-keyed** (GH #202): PUSH → `[Withdraw]`
    /// (the demander deposit ABA-skips on its own, and suppressing the
    /// `[Deposit]` sweep preserves the same-`correlation` carry-home
    /// redirect), PULL → `[Withdraw, Deposit]` (phantom-prevention);
    /// `AgedOut` → empty mask = no-op. The parallel spatial-side
    /// `scheduler_apply_queue` (in `factory_drone::SegmentSpatialState`)
    /// is swept by its `sweep_scheduler_events` with the matching
    /// `SchedulerEventKindTag` mask.
    ///
    /// A flight is created from exactly one `DemandRequest`,
    /// so its `correlation` (== `FlightInfo.request_id`) uniquely keys
    /// all of its queued effects (see [`CoreCorrelationId`]).
    #[must_use = "silently dropping the swept entries leaks reservations: the \
                  cancel-lane caller must iterate and release reserved_energy \
                  for each unfired PortEnergyWithdraw"]
    pub fn sweep_effects(
        &mut self,
        correlation: CoreCorrelationId,
        kinds: &[EffectKind],
    ) -> Vec<EnqueuedEffect> {
        // Returns the swept entries so the cancel-lane caller
        // (`SpatialSim::cancel`'s sweep loop) can iterate them and
        // release any reservations they hold (specifically the
        // `reserved_energy` for unfired `PortEnergyWithdraw` entries).
        // For all other variants this list is informational and ignored.
        let mut swept = Vec::new();
        for effects in self.effect_apply_queue.values_mut() {
            effects.retain(|ee| {
                let drop_it = ee.correlation == correlation && kinds.contains(&ee.kind());
                if drop_it {
                    swept.push(*ee);
                }
                !drop_it
            });
        }
        self.effect_apply_queue.retain(|_, v| !v.is_empty());
        swept
    }

    /// Read-only sibling of [`Self::sweep_effects`]: is any queued effect
    /// for `correlation` of a kind in `kinds`? **Non-destructive** (no
    /// drain-counter touch, no removal).
    ///
    /// The drone addon's station-removal **cargo-aboard** gate (GH #202)
    /// uses this to require an enqueued (not-yet-delivered) `PortDeposit` —
    /// which excludes a never-enqueued flight from the carry-home.
    pub fn has_pending_effect(&self, correlation: CoreCorrelationId, kinds: &[EffectKind]) -> bool {
        self.effect_apply_queue
            .values()
            .flatten()
            .any(|ee| ee.correlation == correlation && kinds.contains(&ee.kind()))
    }

    /// Read-only: the tick the **first** (earliest-keyed) queued effect for
    /// `correlation` of a kind in `kinds` is scheduled at (its
    /// `effect_apply_queue` key), or `None` if none is pending.
    /// **Non-destructive.** Iterates the `BTreeMap` in ascending tick order.
    ///
    /// The drone addon's carry-home **pickup prediction** (GH #202): a
    /// `Converted` PUSH flight's `PortWithdraw` fires at its enqueued tick
    /// (`dispatch_tick`). Comparing that to the tick the `Converted` cancel
    /// would sweep it (`apply_at_tick`) predicts, at the removal cleanup,
    /// whether the pickup beats the sweep — i.e. whether the cargo will be
    /// aboard. A withdraw that has already fired returns `None` (aboard).
    pub fn pending_effect_tick(
        &self,
        correlation: CoreCorrelationId,
        kinds: &[EffectKind],
    ) -> Option<Ticks> {
        self.effect_apply_queue.iter().find_map(|(tick, effects)| {
            effects
                .iter()
                .any(|ee| ee.correlation == correlation && kinds.contains(&ee.kind()))
                .then_some(*tick)
        })
    }

    /// Read-only: the `(item, qty)` of the first queued `PortDeposit` for
    /// `correlation` targeting `station`, in deterministic
    /// `effect_apply_queue` order (BTreeMap tick key, then enqueue order).
    /// **Non-destructive.**
    ///
    /// The drone addon's station-removal **drop notification** (GH #202 P1)
    /// reads the about-to-be-lost cargo off the deposit that targets the
    /// removed owner (it will ABA-skip at its apply tick) without removing
    /// it. Filtering by `station` is load-bearing: a carry-home flight can
    /// hold two same-`correlation` deposits — the original at the now-removed
    /// demander and the redirect at the supplier — and the drop must read the
    /// one targeting the removed station.
    pub fn peek_deposit_to_station(
        &self,
        correlation: CoreCorrelationId,
        station: StationId,
    ) -> Option<(factory_types::ItemType, u16)> {
        self.effect_apply_queue
            .values()
            .flatten()
            .find_map(|ee| match ee.effect {
                super::effect::CoreEffect::PortDeposit {
                    port, item, qty, ..
                } if ee.correlation == correlation && port.port.station == station => {
                    Some((item, qty))
                }
                _ => None,
            })
    }

    /// Read-only: the `(item, qty)` of the first queued `PortDeposit` for
    /// `correlation`, **any** target station, in deterministic
    /// `effect_apply_queue` order. **Non-destructive.**
    ///
    /// The drone addon's station-removal drop notification (GH #202 P1) uses
    /// this on the far demander segment for case A (OwnerKilledOutbound PUSH),
    /// where the doomed delivery deposit targets the *alive* demander (whose
    /// station id the cancel-lane does not carry) — so it cannot filter by
    /// station like [`Self::peek_deposit_to_station`]. A flight has one
    /// delivery deposit per demander segment, so "first by correlation" is
    /// unambiguous there.
    pub fn peek_deposit_qty(
        &self,
        correlation: CoreCorrelationId,
    ) -> Option<(factory_types::ItemType, u16)> {
        self.effect_apply_queue
            .values()
            .flatten()
            .find_map(|ee| match ee.effect {
                super::effect::CoreEffect::PortDeposit { item, qty, .. }
                    if ee.correlation == correlation =>
                {
                    Some((item, qty))
                }
                _ => None,
            })
    }

    /// `PortReserve` primitive: `+= reserved_incoming`. **No wake.**
    /// Returns `false` iff the slot/station vanished (the in-place
    /// demand-gen caller uses this to `break`). In-place ONLY —
    /// [`crate::drone::CoreEffect`]
    /// has no queued reservation variant; demand-gen
    /// applies it under the live segment lock.
    // `pub`:
    // `factory_drone::segment_spatial_state::generate_demand_requests`
    // calls this cross-crate.
    pub fn apply_port_reserve(&mut self, port: CorePort, qty: u16) -> bool {
        self.station_arrays
            .slot_reserve_incoming(port.port.station, port.port.slot, qty)
    }

    /// `PortEnergyReserve` primitive: `+= reserved_energy` on the
    /// node's power buffer. **No wake.** Returns `false` iff the
    /// supplier slot is dead OR `available_energy < qty` — the
    /// flight-commit caller `debug_assert!`s the bool, since the
    /// scheduler pre-check at `factory_drone::network::*::schedule_*_trips`'
    /// transport-mode arm guarantees `true` in practice.
    ///
    /// Applied **in place at flight commit** (never enqueued onto
    /// `effect_apply_queue`; symmetric to [`Self::apply_port_reserve`]).
    /// The disjoint `&mut StationPowerBuffers` argument reflects that
    /// the energy substrate lives in `power_buffers`, not
    /// `station_arrays`; the caller obtains the pair via
    /// `Segment::port_power_parts_mut()`.
    #[must_use = "silently dropping the bool opens an energy-overcommit window: \
                  a failed reservation must abort the flight commit"]
    pub fn apply_port_energy_reserve(
        &mut self,
        node: CorePort,
        qty: CompactEnergy,
        power_buffers: &mut StationPowerBuffers,
    ) -> bool {
        let consumer_id = self.station_arrays.power_consumer_id(node.port.station);
        power_buffers.slot_reserve_energy(consumer_id, qty)
    }

    /// Snapshots the **pure-core**
    /// [`PortObservable`] projection for a station slot —
    /// substrate-only fields, no agent vocab. The spatial-domain
    /// fields (`coordinates`, `network_id`, `available_local_drones`,
    /// `available_global_drones`) are composed consumer-side by the
    /// spatial addon from its per-station index when it builds a
    /// `CapacityUpdate`.
    ///
    /// Captured immediately after a substrate mutation (e.g. a
    /// `PortDeposit`'s item-count increment) so any same-tick earlier
    /// substrate effect on this station is already reflected.
    /// `config(station).is_none()` ⇒ `station_present = false`, which
    /// makes the spatial consumer skip the push.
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
    // `pub`: the `factory_drone::segment_spatial_state` demand-gen /
    // capacity free fns call this cross-crate.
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
        // `available_energy` reads post-reservation availability (not raw
        // `buffer_level`): exposing pre-reservation energy here would
        // misrepresent the slot's spendable energy. This observable now
        // feeds only the wake channels; the capacity rebroadcast computes
        // its own post-reservation energy independently in
        // `factory_drone::segment_spatial_state::broadcast_station_capacity`.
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
        // `coordinates` / `network_id` do not ride the
        // core station SoA — they are mirrored into the spatial-owned
        // `SegmentStationSpatialIndex` by `SpatialSim::commit_segment_batch_paired`.
        self.station_arrays.add(segment, config, consumer_id)
    }

    /// Collects demand slot information including min_batch and max_batch for each slot.
    // `pub`:
    // `factory_drone::segment_spatial_state::generate_demand_requests`
    // calls this cross-crate.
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
