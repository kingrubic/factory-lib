//! Per-station spatial column-mirror.
//!
//! [`SegmentStationSpatialIndex`] is the **spatial-owned per-station
//! index** — the closed-core boundary's full per-station
//! consumer-domain projection. It holds 12 SoA columns:
//!
//! * `coordinates` (drone distance matching), `network_ids`
//!   (drone-network membership) — **mirrored** from core's
//!   `SlotBankArrays::add`; written in lockstep by
//!   [`crate::SpatialSim::commit_segment_batch_paired`].
//! * `is_awake`, `wake_at_tick` (logistics-scheduling wake state) —
//!   **spatial-owned-mutable**; written by demand-gen
//!   (`segment_spatial_state::generate_demand_requests`), by per-segment
//!   effect application, and by the two wake channels:
//!   commit-time (`CommitResult.port_observables`) drained in
//!   `commit_segment_batch_paired`; tick-time
//!   (`Segment.port_observables`) drained in `post_core` (the drone
//!   addon's after-core hook). Each drained
//!   observable's `port.port.station` is wake()d on the spatial-owned
//!   `is_awake`.
//! * `available_local_drones` / `in_flight_local_drones` /
//!   `available_global_drones` / `in_flight_global_drones` (drone
//!   reservoir) — **spatial-owned-mutable**;
//!   written by `apply_scheduler_event` (dispatch / return)
//!   and by `set_drone_count` (via
//!   [`crate::SpatialSim::apply_station_drone_count_change`]).
//! * `local_drones_config` / `global_drones_config` (per-mode
//!   drone-count config rows) — **spatial-owned-mutable**;
//!   written by `add` (init from the `SlotBankSpec` seed's `{local|global}_drones`)
//!   and by `set_drone_count` (config-mirror so the conservation
//!   invariant holds). The conservation invariant
//!   `available + in_flight == drone_count` is the spatial-side
//!   `sanity_check_against_is_alive` assertion.
//! * `power_source_buffers` / `power_source_generations` (the
//!   trip-energy link: a co-segment core `PowerBufferId` + its ABA
//!   generation claim) — **spatial-owned-mutable**; written by
//!   `set_power_source` (the `SetStationPowerSource` wire op),
//!   initialized unlinked (`NONE`) at `add`.
//!
//! All 12 columns fail the closed-core litmus by part 1 — only the
//! spatial scheduler reads them; `factory-core`'s deterministic tick
//! never does (see `docs/claude/closed-core-boundary.md`).
//!
//! **Lifecycle: core owns `SlotBankId` liveness.** The lockstep
//! invariant remains `len() == port_state.slot_banks().len()`.
//! A station removal leaves the slot's coord / reservoir columns stale
//! (no consumer reads a tombstoned slot) and clears only its network
//! membership (`clear_network_membership` → `DroneNetworkId::NONE`) so
//! the per-network coord-registry backfill skips the dead slot.
//! `factory-core`'s `SlotBankArrays::is_valid`-equivalent gate is the
//! authoritative liveness check; for the wake state specifically,
//! `factory_drone::segment_spatial_state::generate_demand_requests`
//! gates its per-station loop on `is_valid` *before* reading
//! `is_awake` / `wake_at_tick`, so the stale-after-remove window is
//! never observed (slot reuse via core's `free_list.pop_first()`
//! overwrites all 10 columns through this struct's
//! `add` reuse branch — fresh state).

use std::collections::BTreeSet;

use crate::mutation::DroneError;
use factory_core::utils::PackedBitmap;
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, PowerBufferGeneration, PowerBufferId, SlotBankId, TICK_NEVER, Ticks,
    TransportMode,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Spatial-owned per-station index — see the module docs.
///
/// Twelve columns:
/// * `coordinates` / `network_ids` — mirrored from core.
/// * `is_awake` / `wake_at_tick` — spatial-owned-mutable.
/// * `available_local_drones` / `in_flight_local_drones` /
///   `available_global_drones` / `in_flight_global_drones` — drone
///   reservoir; spatial-owned-mutable.
/// * `local_drones_config` / `global_drones_config` — per-mode
///   drone-count config; spatial-owned-mutable; the
///   conservation invariant's RHS.
/// * `power_source_buffers` / `power_source_generations` — the
///   co-segment trip-energy link; spatial-owned-mutable.
///
/// Lockstep invariant: `len() == port_state.slot_banks().len()`.
/// Core's `SlotBankArrays` is the authoritative `SlotBankId`
/// lifecycle owner; this index follows core's add order through
/// [`crate::SpatialSim::commit_segment_batch_paired`]'s mirror loop
/// (and the lazy `reconcile_segment_spatial` safety-net —
/// `docs/claude/spatial-boundary.md` §7.4).
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentStationSpatialIndex {
    /// 2D coordinates for drone distance matching. Parallel-indexed by
    /// `SlotBankId`.
    coordinates: Vec<GlobalPosition>,
    /// Drone-network membership. Parallel-indexed by `SlotBankId`.
    network_ids: Vec<DroneNetworkId>,
    /// Is this station awake (has pending work)? Spatial-owned-mutable.
    is_awake: Vec<bool>,
    /// Scheduled wake tick (`TICK_NEVER` = none scheduled).
    /// Spatial-owned-mutable.
    wake_at_tick: Vec<Ticks>,
    /// Number of local drones currently available at this station.
    /// Spatial-owned-mutable.
    available_local_drones: Vec<u16>,
    /// Number of local drones currently in flight from this station.
    /// Spatial-owned-mutable.
    in_flight_local_drones: Vec<u16>,
    /// Number of global drones currently available at this station.
    /// Spatial-owned-mutable.
    available_global_drones: Vec<u16>,
    /// Number of global drones currently in flight from this station.
    /// Spatial-owned-mutable.
    in_flight_global_drones: Vec<u16>,
    /// Local drone-count config (the conservation invariant's RHS for
    /// the Local mode). Mirrored by `set_drone_count`.
    local_drones_config: Vec<DroneModeConfig>,
    /// Global drone-count config (the conservation invariant's RHS for
    /// the Global mode). Mirrored by `set_drone_count`.
    global_drones_config: Vec<DroneModeConfig>,
    /// The station's linked trip-energy source: a
    /// [`PowerBufferId`] in the station's OWN segment — the co-segment
    /// constraint is validated at `SetStationPowerSource` apply, so the
    /// segment half of the ref is implicit (the station's segment).
    /// `PowerBufferId::NONE` = unlinked ⇒ the station advertises 0
    /// energy and powered dispatches gate-fail (parity with the old
    /// never-charging `None`-network station). Spatial-owned-mutable;
    /// written by `set_power_source` (the `SetStationPowerSource` wire
    /// op) and initialized unlinked at `add`.
    power_source_buffers: Vec<PowerBufferId>,
    /// The linked buffer's ABA generation claim, captured at link time
    /// and re-gated at every read (a removed/reused buffer decays the
    /// link to "no energy" instead of reading the new occupant).
    /// Parallel to `power_source_buffers`; meaningful only where that
    /// column is non-`NONE`.
    power_source_generations: Vec<PowerBufferGeneration>,
}

impl SegmentStationSpatialIndex {
    /// Creates an empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Coordinates of a station. Returns `GlobalPosition::default()` for
    /// an out-of-range id. Callers gate liveness
    /// via core's `is_valid` before relying on the value.
    #[inline]
    pub fn coordinates(&self, id: SlotBankId) -> GlobalPosition {
        self.coordinates.get(id.idx()).copied().unwrap_or_default()
    }

    /// Drone-network membership of a station. Returns
    /// `DroneNetworkId::default()` for an out-of-range id.
    #[inline]
    pub fn network_id(&self, id: SlotBankId) -> DroneNetworkId {
        self.network_ids.get(id.idx()).copied().unwrap_or_default()
    }

    /// The set of drone networks with a **live member station** on this
    /// segment: every distinct non-`NONE` `network_ids` entry.
    ///
    /// Removed stations are NONE'd (`clear_network_membership`) and
    /// non-drone stations carry `NONE`, so the non-NONE entries are exactly
    /// the live drone-network members — no core `is_valid` join needed. Used
    /// by the capacity scatter to scope each segment's per-network sub-caches
    /// (route updates only for member networks; drop non-member sub-caches).
    pub fn member_networks(&self) -> BTreeSet<DroneNetworkId> {
        self.network_ids
            .iter()
            .copied()
            .filter(|n| !n.is_none())
            .collect()
    }

    /// Is this station awake? Returns `false` for an out-of-range id
    /// (an out-of-range or tombstoned slot is reported asleep).
    ///
    /// Public so `factory-drone/tests/` integration helpers
    /// (`belt_station_integration.rs::station_is_awake` /
    /// `sleep_scheduling.rs::station_is_awake`) can read it cross-crate.
    #[inline]
    pub fn is_awake(&self, id: SlotBankId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Scheduled wake tick of a station. Returns `TICK_NEVER` for an
    /// out-of-range id.
    ///
    /// Public so `factory-drone/tests/` integration helpers
    /// (`belt_station_integration.rs::station_wake_at_tick` /
    /// `sleep_scheduling.rs::station_wake_at_tick`) can read it
    /// cross-crate.
    #[inline]
    pub fn wake_at_tick(&self, id: SlotBankId) -> Ticks {
        self.wake_at_tick
            .get(id.idx())
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Wakes a station and clears any pending timed wake (redundant
    /// once awake): the `is_awake = true; wake_at_tick = TICK_NEVER`
    /// pair, plus a `wake_trace::record_immediate(WakeKind::Station, idx)`
    /// emission (the `wake-trace` feature forwards through factory-
    /// spatial → factory-core; the discriminants
    /// `WakeKind::Station = 3` / `StationScheduled = 4` are golden-pinned).
    ///
    /// No cache-dirty tracking here — callers that need the client
    /// cache marked dirty do so explicitly at their push site.
    #[inline]
    pub(crate) fn wake(&mut self, id: SlotBankId) {
        let idx = id.idx();
        if let Some(slot) = self.is_awake.get_mut(idx) {
            *slot = true;
        }
        if let Some(slot) = self.wake_at_tick.get_mut(idx) {
            *slot = TICK_NEVER;
        }
        // Write-only wake-trace (no-op without `wake-trace`). Recorded
        // on every call — station wake is unconditional, so "did
        // Delivery wake the demander" is exactly "was this called",
        // which the parity gate must pin per disposition / event kind.
        factory_core::utils::wake_trace::record_immediate(
            factory_core::utils::wake_trace::WakeKind::SlotBank,
            idx as u32,
        );
    }

    /// Puts a station to sleep. Leaves any scheduled wake tick intact.
    #[inline]
    pub(crate) fn sleep(&mut self, id: SlotBankId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = false;
        }
    }

    /// Schedules a timed wake for a station. Uses min-wins semantics:
    /// keeps the earlier of the existing and new wake tick
    /// (`tick < *slot`). The `wake_trace::record`
    /// emission sits inside the condition, so the trace only fires
    /// when the scheduled tick actually lowers.
    #[inline]
    pub(crate) fn schedule_wake(&mut self, id: SlotBankId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx())
            && tick < *slot
        {
            *slot = tick;
            factory_core::utils::wake_trace::record(
                factory_core::utils::wake_trace::WakeKind::SlotBankScheduled,
                id.idx() as u32,
                tick,
            );
        }
    }

    /// Mirrors a station add: writes `coords` / `network_id` /
    /// `local_drones` / `global_drones` config and initializes
    /// `is_awake = true` / `wake_at_tick = TICK_NEVER` / reservoir
    /// (`available_* = drone_count`, `in_flight_* = 0`) at the
    /// `SlotBankId` core's `SlotBankArrays::add` just returned.
    /// Tail-pushes when
    /// `idx == len()`; overwrites in place when `idx < len()`
    /// (core reused a freed slot via `free_list.pop_first()` — slot
    /// reuse yields fresh wake + reservoir state).
    ///
    /// Callers MUST invoke this in core's `SlotBankId`-assignment order
    /// so every `idx` is either a reuse (`< len`) or the immediate tail
    /// (`== len`) — [`crate::SpatialSim::commit_segment_batch_paired`]
    /// does, by iterating `CommitResult.added_stations` in pending-id
    /// order.
    pub(crate) fn add(
        &mut self,
        id: SlotBankId,
        coords: GlobalPosition,
        network_id: DroneNetworkId,
        local_drones: DroneModeConfig,
        global_drones: DroneModeConfig,
    ) {
        let idx = id.idx();
        let init_local = local_drones.drone_count;
        let init_global = global_drones.drone_count;
        if idx < self.coordinates.len() {
            self.coordinates[idx] = coords;
            self.network_ids[idx] = network_id;
            self.is_awake[idx] = true;
            self.wake_at_tick[idx] = TICK_NEVER;
            self.available_local_drones[idx] = init_local;
            self.in_flight_local_drones[idx] = 0;
            self.available_global_drones[idx] = init_global;
            self.in_flight_global_drones[idx] = 0;
            self.local_drones_config[idx] = local_drones;
            self.global_drones_config[idx] = global_drones;
            self.power_source_buffers[idx] = PowerBufferId::NONE;
            self.power_source_generations[idx] = PowerBufferGeneration::ZERO;
        } else {
            debug_assert_eq!(
                idx,
                self.coordinates.len(),
                "spatial station_index add: idx must be a reuse (< len) or a tail-push (== len)",
            );
            self.coordinates.push(coords);
            self.network_ids.push(network_id);
            self.is_awake.push(true);
            self.wake_at_tick.push(TICK_NEVER);
            self.available_local_drones.push(init_local);
            self.in_flight_local_drones.push(0);
            self.available_global_drones.push(init_global);
            self.in_flight_global_drones.push(0);
            self.local_drones_config.push(local_drones);
            self.global_drones_config.push(global_drones);
            self.power_source_buffers.push(PowerBufferId::NONE);
            self.power_source_generations
                .push(PowerBufferGeneration::ZERO);
        }
    }

    /// Clears a station's network membership on removal: sets
    /// `network_ids[idx] = DroneNetworkId::NONE`. The coords /
    /// reservoir columns stay (a removed station is gated out of live
    /// reads by core's `is_valid`), but resetting membership lets the
    /// per-network coord-registry backfill — which filters by
    /// `network_id(i) == N` — skip this dead slot rather than resurrect
    /// it (the slot's network may not exist yet, so the network-side
    /// registry drop can't reach it). A subsequent `add` (slot reuse)
    /// re-sets the membership.
    pub(crate) fn clear_network_membership(&mut self, id: SlotBankId) {
        if let Some(slot) = self.network_ids.get_mut(id.idx()) {
            *slot = DroneNetworkId::NONE;
        }
    }

    /// Re-homes a **surviving** station to `network_id`: overwrites
    /// `network_ids[idx]`. The sibling of
    /// [`Self::clear_network_membership`] (which NONE's it on removal);
    /// the sole production caller is
    /// [`crate::SpatialSim::apply_station_network_change`] (the
    /// `SetStationNetwork` wire op), after the station-ref +
    /// target-network wire-ABA validation. The coords / reservoir columns
    /// stay (the station keeps its identity and drones); demand-gen
    /// re-reads the membership live each pass, and the capacity scatter
    /// routes the station's advertisements into the new network's
    /// sub-cache from the next broadcast via [`Self::member_networks`].
    pub(crate) fn set_network_membership(&mut self, id: SlotBankId, network_id: DroneNetworkId) {
        if let Some(slot) = self.network_ids.get_mut(id.idx()) {
            *slot = network_id;
        }
    }

    /// The station's linked trip-energy source: `Some((buffer,
    /// generation_claim))` when linked, `None` for an unlinked station
    /// (or an out-of-range id). The buffer lives in the station's OWN
    /// segment (the co-segment constraint, validated at
    /// `SetStationPowerSource` apply); readers re-gate the generation
    /// claim against the live `PowerBufferArrays` sidecar so a
    /// removed/reused buffer decays to "no energy".
    #[inline]
    pub fn power_source(&self, id: SlotBankId) -> Option<(PowerBufferId, PowerBufferGeneration)> {
        let buffer = self.power_source_buffers.get(id.idx()).copied()?;
        if buffer.is_none() {
            return None;
        }
        Some((buffer, self.power_source_generations[id.idx()]))
    }

    /// Writes the station's trip-energy link (`None` clears it). Sole
    /// production caller:
    /// [`crate::SpatialSim::apply_station_power_source_change`] — the
    /// pub seam used by the `SetStationPowerSource` wire op, after
    /// station-ref + co-segment + buffer-ref validation.
    pub(crate) fn set_power_source(
        &mut self,
        id: SlotBankId,
        source: Option<(PowerBufferId, PowerBufferGeneration)>,
    ) {
        let idx = id.idx();
        if idx >= self.power_source_buffers.len() {
            return;
        }
        let (buffer, generation) =
            source.unwrap_or((PowerBufferId::NONE, PowerBufferGeneration::ZERO));
        self.power_source_buffers[idx] = buffer;
        self.power_source_generations[idx] = generation;
    }

    /// Returns the number of available drones for a specific transport
    /// mode.
    #[inline]
    pub fn available_drones_for_mode(&self, id: SlotBankId, mode: TransportMode) -> u16 {
        let (available, _) = self.drone_arrays_for_mode(mode);
        available.get(id.idx()).copied().unwrap_or(0)
    }

    /// Returns the number of in-flight drones for a specific transport
    /// mode.
    #[inline]
    pub fn in_flight_drones_for_mode(&self, id: SlotBankId, mode: TransportMode) -> u16 {
        let (_, in_flight) = self.drone_arrays_for_mode(mode);
        in_flight.get(id.idx()).copied().unwrap_or(0)
    }

    /// Returns the per-mode drone-count config total (the conservation
    /// invariant's RHS for this `(id, mode)`).
    #[inline]
    pub fn drone_count_for_mode(&self, id: SlotBankId, mode: TransportMode) -> u16 {
        let cfg = match mode {
            TransportMode::Local => self.local_drones_config.get(id.idx()),
            TransportMode::Global => self.global_drones_config.get(id.idx()),
        };
        cfg.map(|c| c.drone_count).unwrap_or(0)
    }

    /// Dispatches a drone for a specific transport mode (decrements
    /// available, increments in-flight). Returns true if successful.
    /// Sole caller:
    /// [`crate::segment_spatial_state::apply_scheduler_event`]'s
    /// `SchedulerEventKind::Dispatch` arm.
    pub(crate) fn dispatch_drone_for_mode(&mut self, id: SlotBankId, mode: TransportMode) -> bool {
        let idx = id.idx();
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= available.len() {
            return false;
        }
        if available[idx] == 0 {
            return false;
        }
        available[idx] -= 1;
        in_flight[idx] += 1;
        true
    }

    /// Returns a drone for a specific transport mode (increments
    /// available, decrements in-flight). Sole caller:
    /// [`crate::segment_spatial_state::apply_scheduler_event`]'s
    /// `SchedulerEventKind::Return` arm.
    pub(crate) fn return_drone_for_mode(&mut self, id: SlotBankId, mode: TransportMode) {
        let idx = id.idx();
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        if idx >= in_flight.len() {
            return;
        }
        if in_flight[idx] > 0 {
            in_flight[idx] -= 1;
            available[idx] += 1;
        }
    }

    /// Sets the total drone count for the given transport mode.
    /// Adjusts available drones by the delta (`new_count - current_total`)
    /// and mirrors the new total onto `{local|global}_drones_config[idx]`
    /// so the conservation invariant `available + in_flight ==
    /// drone_count` (asserted by `sanity_check_against_is_alive`) holds.
    /// Returns the previous total count.
    ///
    /// # Errors
    ///
    /// Returns `DroneError::InFlightDronesExceedCount` if `new_count`
    /// is less than the number of in-flight drones (cannot recall
    /// drones mid-flight). Sole caller:
    /// [`crate::SpatialSim::apply_station_drone_count_change`] —
    /// the pub seam used by
    /// [`crate::mutation::apply_wire_spatial_segment_batch`].
    pub(crate) fn set_drone_count(
        &mut self,
        id: SlotBankId,
        mode: TransportMode,
        new_count: u16,
    ) -> Result<u16, DroneError> {
        let idx = id.idx();
        let (available, in_flight) = self.drone_arrays_for_mode_mut(mode);
        let avail = available.get(idx).copied().unwrap_or(0);
        let flying = in_flight.get(idx).copied().unwrap_or(0);
        let old_total = avail + flying;
        if new_count < flying {
            return Err(DroneError::InFlightDronesExceedCount {
                in_flight: flying,
                requested: new_count,
            });
        }
        available[idx] = new_count - flying;
        // Mirror the new total onto the spatial-owned drone-count
        // config so the conservation invariant `available + in_flight
        // == config.drone_count` (asserted by sanity_check) holds.
        let cfg_slot = match mode {
            TransportMode::Local => &mut self.local_drones_config[idx],
            TransportMode::Global => &mut self.global_drones_config[idx],
        };
        cfg_slot.drone_count = new_count;
        Ok(old_total)
    }

    /// Returns mutable references to (available, in_flight) drone arrays
    /// for a mode. Internal helper for the dispatch/return/set_drone_count
    /// methods.
    #[inline]
    fn drone_arrays_for_mode_mut(&mut self, mode: TransportMode) -> (&mut Vec<u16>, &mut Vec<u16>) {
        match mode {
            TransportMode::Local => (
                &mut self.available_local_drones,
                &mut self.in_flight_local_drones,
            ),
            TransportMode::Global => (
                &mut self.available_global_drones,
                &mut self.in_flight_global_drones,
            ),
        }
    }

    /// Returns references to (available, in_flight) drone arrays for a
    /// mode. Internal helper for the read accessors.
    #[inline]
    fn drone_arrays_for_mode(&self, mode: TransportMode) -> (&Vec<u16>, &Vec<u16>) {
        match mode {
            TransportMode::Local => (&self.available_local_drones, &self.in_flight_local_drones),
            TransportMode::Global => (&self.available_global_drones, &self.in_flight_global_drones),
        }
    }

    /// Number of station slots (live + tombstoned) mirrored. The
    /// closed-core lockstep invariant is
    /// `len() == port_state.slot_banks().len()`.
    #[inline]
    pub fn len(&self) -> usize {
        debug_assert_eq!(self.coordinates.len(), self.network_ids.len());
        debug_assert_eq!(self.coordinates.len(), self.is_awake.len());
        debug_assert_eq!(self.coordinates.len(), self.wake_at_tick.len());
        debug_assert_eq!(self.coordinates.len(), self.available_local_drones.len());
        debug_assert_eq!(self.coordinates.len(), self.in_flight_local_drones.len());
        debug_assert_eq!(self.coordinates.len(), self.available_global_drones.len());
        debug_assert_eq!(self.coordinates.len(), self.in_flight_global_drones.len());
        debug_assert_eq!(self.coordinates.len(), self.local_drones_config.len());
        debug_assert_eq!(self.coordinates.len(), self.global_drones_config.len());
        debug_assert_eq!(self.coordinates.len(), self.power_source_buffers.len());
        debug_assert_eq!(self.coordinates.len(), self.power_source_generations.len());
        self.coordinates.len()
    }

    /// True when no station slots are mirrored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.coordinates.is_empty()
    }

    /// Conservation invariant: `available + in_flight == drone_count`
    /// for every live slot, both modes.
    /// `is_alive` is core-owned; pass it in so the
    /// liveness gate stays authoritative.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check_against_is_alive(&self, is_alive: &PackedBitmap) {
        // Column-length parity is asserted by `len()`; call it once to
        // trigger the debug_asserts.
        let _ = self.len();
        for i in is_alive.iter_set_bits() {
            let local_total = self.available_local_drones[i] + self.in_flight_local_drones[i];
            let cfg_local = self.local_drones_config[i].drone_count;
            debug_assert_eq!(
                local_total, cfg_local,
                "station {i}: local drones available ({}) + in_flight ({}) != config ({})",
                self.available_local_drones[i], self.in_flight_local_drones[i], cfg_local
            );
            let global_total = self.available_global_drones[i] + self.in_flight_global_drones[i];
            let cfg_global = self.global_drones_config[i].drone_count;
            debug_assert_eq!(
                global_total, cfg_global,
                "station {i}: global drones available ({}) + in_flight ({}) != config ({})",
                self.available_global_drones[i], self.in_flight_global_drones[i], cfg_global
            );
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check_against_is_alive(&self, _is_alive: &PackedBitmap) {}
}

#[cfg(test)]
mod tests {
    //! Wake-state unit tests for the spatial-owned
    //! `is_awake` / `wake_at_tick` columns.

    use super::*;

    fn sid(idx: u16) -> SlotBankId {
        SlotBankId::new(idx)
    }

    fn populated(n: u16) -> SegmentStationSpatialIndex {
        let mut idx = SegmentStationSpatialIndex::new();
        for i in 0..n {
            idx.add(
                sid(i),
                GlobalPosition::default(),
                DroneNetworkId::default(),
                DroneModeConfig::default(),
                DroneModeConfig::default(),
            );
        }
        idx
    }

    #[test]
    fn add_initializes_wake_state_to_awake_and_never_scheduled() {
        let idx = populated(1);
        assert!(idx.is_awake(sid(0)));
        assert_eq!(idx.wake_at_tick(sid(0)), TICK_NEVER);
    }

    #[test]
    fn wake_sleep_toggle_is_idempotent() {
        let mut idx = populated(1);
        // Starts awake (per add)
        assert!(idx.is_awake(sid(0)));

        idx.sleep(sid(0));
        assert!(!idx.is_awake(sid(0)));

        idx.wake(sid(0));
        assert!(idx.is_awake(sid(0)));

        // Idempotent sleep.
        idx.sleep(sid(0));
        idx.sleep(sid(0));
        assert!(!idx.is_awake(sid(0)));

        // Idempotent wake.
        idx.wake(sid(0));
        idx.wake(sid(0));
        assert!(idx.is_awake(sid(0)));
    }

    #[test]
    fn schedule_wake_uses_min_wins_semantics() {
        // There is no `clear_scheduled_wake` method — `wake()` is the
        // only way to clear, via `wake_at_tick = TICK_NEVER`.
        let mut idx = populated(1);
        assert_eq!(idx.wake_at_tick(sid(0)), TICK_NEVER);

        idx.schedule_wake(sid(0), 100);
        assert_eq!(idx.wake_at_tick(sid(0)), 100);

        // Min-wins: earlier tick replaces later tick.
        idx.schedule_wake(sid(0), 42);
        assert_eq!(idx.wake_at_tick(sid(0)), 42);

        // Min-wins: later tick does NOT replace earlier tick.
        idx.schedule_wake(sid(0), 200);
        assert_eq!(idx.wake_at_tick(sid(0)), 42);

        // `wake()` clears the scheduled tick (sets
        // `wake_at_tick = TICK_NEVER`).
        idx.wake(sid(0));
        assert_eq!(idx.wake_at_tick(sid(0)), TICK_NEVER);
    }
}
