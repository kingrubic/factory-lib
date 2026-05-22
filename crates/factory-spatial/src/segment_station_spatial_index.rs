//! Per-station spatial column-mirror (closed-core boundary, Phase 7a-i).
//!
//! [`SegmentStationSpatialIndex`] holds the two per-station columns that
//! Phase 7a-i relocated out of
//! `factory_core::drone::station::SegmentStationArrays`: `coordinates`
//! (drone distance matching) and `network_ids` (drone-network
//! membership). Both fail the closed-core litmus by part 1 — only the
//! spatial scheduler reads them; `factory-core`'s deterministic tick
//! never does (see `docs/claude/closed-core-boundary.md`).
//!
//! **Column-mirror only.** This struct does NOT own tombstone
//! bookkeeping (`is_alive` / `generations` / `free_list` /
//! `dead_count`). Core's `SegmentStationArrays` remains the
//! authoritative `StationId` lifecycle owner; this index is a passive
//! parallel column written in lockstep by
//! [`crate::SpatialSim::commit_segment_batch_paired`]. The lockstep
//! invariant is `len() == port_state.station_arrays().len()`. Station
//! removals need no mirror action — the slot is left stale and no
//! consumer reads a tombstoned slot (callers gate via core's
//! `is_alive`/`is_valid`).

use factory_spatial_types::GlobalPosition;
use factory_types::{DroneNetworkId, StationId};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// Spatial-owned per-station column-mirror — see the module docs.
///
/// Column-mirror only: does not maintain its own tombstone bookkeeping.
/// Core's `SegmentStationArrays` is the authoritative `StationId`
/// lifecycle owner. Lockstep invariant:
/// `len() == port_state.station_arrays().len()`.
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct SegmentStationSpatialIndex {
    /// 2D coordinates for drone distance matching. Parallel-indexed by
    /// `StationId` (ex `SegmentStationArrays.coordinates`).
    coordinates: Vec<GlobalPosition>,
    /// Drone-network membership. Parallel-indexed by `StationId`
    /// (ex `SegmentStationArrays.network_ids`).
    network_ids: Vec<DroneNetworkId>,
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

    /// Mirrors a station add: writes `coords`/`network_id` at the
    /// `StationId` core's `SegmentStationArrays::add` just returned.
    /// Tail-pushes when `idx == len()`; overwrites in place when
    /// `idx < len()` (core reused a freed slot via
    /// `free_list.pop_first()`).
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
        } else {
            debug_assert_eq!(
                idx,
                self.coordinates.len(),
                "spatial station_index add: idx must be a reuse (< len) or a tail-push (== len)",
            );
            self.coordinates.push(coords);
            self.network_ids.push(network_id);
        }
    }

    /// Number of station slots (live + tombstoned) mirrored. The
    /// closed-core lockstep invariant is
    /// `len() == port_state.station_arrays().len()`.
    #[inline]
    pub fn len(&self) -> usize {
        debug_assert_eq!(self.coordinates.len(), self.network_ids.len());
        self.coordinates.len()
    }

    /// True when no station slots are mirrored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.coordinates.is_empty()
    }
}
