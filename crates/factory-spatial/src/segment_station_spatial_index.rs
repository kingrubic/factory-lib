//! Per-station spatial column-mirror (closed-core boundary, Phases 7a-i + 7a-ii).
//!
//! [`SegmentStationSpatialIndex`] holds the per-station columns that the
//! closed-core boundary relocated out of
//! `factory_core::drone::station::SegmentStationArrays`. As of 7a-ii it
//! is no longer "column-mirror only": it is the **spatial-owned
//! per-station index**, split by ownership semantics:
//!
//! * `coordinates` (drone distance matching), `network_ids`
//!   (drone-network membership) — **mirrored** from core's
//!   `SegmentStationArrays::add`; written in lockstep by
//!   [`crate::SpatialSim::commit_segment_batch_paired`] (Phase 7a-i).
//! * `is_awake`, `wake_at_tick` (logistics-scheduling wake state) —
//!   **spatial-owned-mutable** (Phase 7a-ii); written by demand-gen
//!   (`segment_spatial_state::generate_demand_requests`), by per-segment
//!   effect application, and by the two transitional core→spatial
//!   wake channels (`CommitResult.stations_woken` + the per-segment
//!   `Segment.pending_station_wakes` scratch, both retired by #106).
//!
//! All four columns fail the closed-core litmus by part 1 — only the
//! spatial scheduler reads them; `factory-core`'s deterministic tick
//! never does (see `docs/claude/closed-core-boundary.md`).
//!
//! **Lifecycle: core owns `StationId` liveness.** The lockstep
//! invariant remains `len() == port_state.station_arrays().len()`.
//! Station removals need no mirror action — the slot is left stale and
//! no consumer reads a tombstoned slot. `factory-core`'s
//! `SegmentStationArrays::is_valid`-equivalent gate is the
//! authoritative liveness check; for the wake state specifically,
//! `factory_spatial::segment_spatial_state::generate_demand_requests`
//! gates its per-station loop on `is_valid` *before* reading
//! `is_awake` / `wake_at_tick`, so the stale-after-remove window is
//! never observed (slot reuse via core's `free_list.pop_first()`
//! overwrites all four columns through this struct's
//! `add` reuse branch — fresh wake state).

use factory_spatial_types::GlobalPosition;
use factory_types::{DroneNetworkId, StationId, TICK_NEVER, Ticks};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Spatial-owned per-station index — see the module docs.
///
/// Four columns:
/// * `coordinates` / `network_ids` — mirrored from core (Phase 7a-i).
/// * `is_awake` / `wake_at_tick` — spatial-owned-mutable (Phase 7a-ii).
///
/// Lockstep invariant: `len() == port_state.station_arrays().len()`.
/// Core's `SegmentStationArrays` is the authoritative `StationId`
/// lifecycle owner; this index follows core's add order through
/// [`crate::SpatialSim::commit_segment_batch_paired`]'s mirror loop
/// (and the §7.4 lazy `reconcile_segment_spatial` safety-net).
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentStationSpatialIndex {
    /// 2D coordinates for drone distance matching. Parallel-indexed by
    /// `StationId` (ex `SegmentStationArrays.coordinates`, relocated
    /// Phase 7a-i).
    coordinates: Vec<GlobalPosition>,
    /// Drone-network membership. Parallel-indexed by `StationId`
    /// (ex `SegmentStationArrays.network_ids`, relocated Phase 7a-i).
    network_ids: Vec<DroneNetworkId>,
    /// Is this station awake (has pending work)? Spatial-owned-mutable
    /// (ex `SegmentStationArrays.is_awake`, relocated Phase 7a-ii).
    is_awake: Vec<bool>,
    /// Scheduled wake tick (`TICK_NEVER` = none scheduled).
    /// Spatial-owned-mutable (ex `SegmentStationArrays.wake_at_tick`,
    /// relocated Phase 7a-ii).
    wake_at_tick: Vec<Ticks>,
}

impl SegmentStationSpatialIndex {
    /// Creates an empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Coordinates of a station. Returns `GlobalPosition::default()` for
    /// an out-of-range id — matches the ex-`SegmentStationArrays::
    /// coordinates` `unwrap_or_default` contract. Callers gate liveness
    /// via core's `is_valid` before relying on the value.
    #[inline]
    pub fn coordinates(&self, id: StationId) -> GlobalPosition {
        self.coordinates.get(id.idx()).copied().unwrap_or_default()
    }

    /// Drone-network membership of a station. Returns
    /// `DroneNetworkId::default()` for an out-of-range id — matches the
    /// ex-`SegmentStationArrays::network_id` contract.
    #[inline]
    pub fn network_id(&self, id: StationId) -> DroneNetworkId {
        self.network_ids.get(id.idx()).copied().unwrap_or_default()
    }

    /// Is this station awake? Returns `false` for an out-of-range id
    /// (the ex-`SegmentStationArrays::is_awake` contract: an
    /// out-of-range or tombstoned slot is reported asleep).
    ///
    /// Public so `factory-spatial/tests/` integration helpers
    /// (`belt_station_integration.rs::station_is_awake` /
    /// `sleep_scheduling.rs::station_is_awake`) can read it cross-crate.
    #[inline]
    pub fn is_awake(&self, id: StationId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Scheduled wake tick of a station. Returns `TICK_NEVER` for an
    /// out-of-range id (the ex-`SegmentStationArrays::wake_at_tick`
    /// contract).
    ///
    /// Public so `factory-spatial/tests/` integration helpers
    /// (`belt_station_integration.rs::station_wake_at_tick` /
    /// `sleep_scheduling.rs::station_wake_at_tick`) can read it
    /// cross-crate.
    #[inline]
    pub fn wake_at_tick(&self, id: StationId) -> Ticks {
        self.wake_at_tick
            .get(id.idx())
            .copied()
            .unwrap_or(TICK_NEVER)
    }

    /// Wakes a station and clears any pending timed wake (redundant
    /// once awake). Verbatim relocation of the ex-`SegmentStationArrays::
    /// wake` body — same `is_awake = true; wake_at_tick = TICK_NEVER`
    /// pair, same `wake_trace::record_immediate(WakeKind::Station, idx)`
    /// emission (the `wake-trace` feature forwards through factory-
    /// spatial → factory-core; the discriminants stay
    /// `WakeKind::Station = 3` / `StationScheduled = 4`, golden-pinned).
    ///
    /// No `tracking` parameter — every old spatial-side caller already
    /// passed `None`, and every core-side caller now marks the cache
    /// dirty explicitly at its push site (the two transitional channels
    /// route through `mark_station_dirty + push`; `wake_station_slot_
    /// neighbors`'s mark is covered by `execute_station_slot:1751`).
    #[inline]
    pub(crate) fn wake(&mut self, id: StationId) {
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
            factory_core::utils::wake_trace::WakeKind::Station,
            idx as u32,
        );
    }

    /// Puts a station to sleep. Verbatim relocation of the
    /// ex-`SegmentStationArrays::sleep` body.
    #[inline]
    pub(crate) fn sleep(&mut self, id: StationId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = false;
        }
    }

    /// Schedules a timed wake for a station. Uses min-wins semantics:
    /// keeps the earlier of the existing and new wake tick. Verbatim
    /// relocation of the ex-`SegmentStationArrays::schedule_wake` body
    /// — same `tick < *slot` condition, same `wake_trace::record`
    /// emission inside the condition (so the trace only fires when the
    /// scheduled tick actually lowers).
    #[inline]
    pub(crate) fn schedule_wake(&mut self, id: StationId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx())
            && tick < *slot
        {
            *slot = tick;
            factory_core::utils::wake_trace::record(
                factory_core::utils::wake_trace::WakeKind::StationScheduled,
                id.idx() as u32,
                tick,
            );
        }
    }

    /// Mirrors a station add: writes `coords` / `network_id` and
    /// initializes `is_awake = true` / `wake_at_tick = TICK_NEVER` at
    /// the `StationId` core's `SegmentStationArrays::add` just returned
    /// — matching core's `add` ex-init (`station.rs:831-832` reuse
    /// branch / `:849-850` tail branch, pre-relocation). Tail-pushes
    /// when `idx == len()`; overwrites in place when `idx < len()`
    /// (core reused a freed slot via `free_list.pop_first()` — slot
    /// reuse yields fresh wake state).
    ///
    /// Callers MUST invoke this in core's `StationId`-assignment order
    /// so every `idx` is either a reuse (`< len`) or the immediate tail
    /// (`== len`) — [`crate::SpatialSim::commit_segment_batch_paired`]
    /// does, by iterating `CommitResult.added_stations` in pending-id
    /// order.
    pub(crate) fn add(
        &mut self,
        id: StationId,
        coords: GlobalPosition,
        network_id: DroneNetworkId,
    ) {
        let idx = id.idx();
        if idx < self.coordinates.len() {
            self.coordinates[idx] = coords;
            self.network_ids[idx] = network_id;
            self.is_awake[idx] = true;
            self.wake_at_tick[idx] = TICK_NEVER;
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
        }
    }

    /// Number of station slots (live + tombstoned) mirrored. The
    /// closed-core lockstep invariant is
    /// `len() == port_state.station_arrays().len()`.
    #[inline]
    pub fn len(&self) -> usize {
        debug_assert_eq!(self.coordinates.len(), self.network_ids.len());
        debug_assert_eq!(self.coordinates.len(), self.is_awake.len());
        debug_assert_eq!(self.coordinates.len(), self.wake_at_tick.len());
        self.coordinates.len()
    }

    /// True when no station slots are mirrored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.coordinates.is_empty()
    }
}

#[cfg(test)]
mod tests {
    //! Wake-state unit tests — relocated from
    //! `factory-core/src/drone/station.rs` `#[cfg(test)]` in Phase 7a-ii
    //! (the wake methods moved with the columns).

    use super::*;

    fn sid(idx: u16) -> StationId {
        StationId::new(idx)
    }

    fn populated(n: u16) -> SegmentStationSpatialIndex {
        let mut idx = SegmentStationSpatialIndex::new();
        for i in 0..n {
            idx.add(sid(i), GlobalPosition::default(), DroneNetworkId::default());
        }
        idx
    }

    #[test]
    fn add_initializes_wake_state_to_awake_and_never_scheduled() {
        // Verbatim assertion from the ex-`segment_station_init_state`
        // wake-state slice (`station.rs:1904-1905`).
        let idx = populated(1);
        assert!(idx.is_awake(sid(0)));
        assert_eq!(idx.wake_at_tick(sid(0)), TICK_NEVER);
    }

    #[test]
    fn wake_sleep_toggle_is_idempotent() {
        // Relocated from `station.rs::segment_station_wake_sleep_toggle`
        // (`:1966-1993`). Verbatim toggle sequence.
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
        // Relocated from `station.rs::segment_station_schedule_wake`
        // (`:2028-2052`). The ex-test exercised
        // `clear_scheduled_wake`; that method had no production caller
        // and was dropped with the relocation (no replacement needed —
        // `wake()` already clears via `wake_at_tick = TICK_NEVER`).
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

        // `wake()` clears the scheduled tick (matching the old
        // `SegmentStationArrays::wake` body that set
        // `wake_at_tick = TICK_NEVER`).
        idx.wake(sid(0));
        assert_eq!(idx.wake_at_tick(sid(0)), TICK_NEVER);
    }
}
