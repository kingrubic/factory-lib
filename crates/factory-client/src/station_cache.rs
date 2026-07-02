//! Station observation caching for efficient rendering.
//!
//! Mirrors the [`StationInfo`](factory_core::drone::StationInfo) read surface
//! exposed by `WorldRef::station_info` so renderers can access station state
//! through `RenderView` without holding `&Universe`. Discrete state — no
//! sub-tick interpolation; each entry is a snapshot at its `sync_tick`.
//!
//! Populated via [`SyncFromSegment`] dispatch from
//! [`crate::EntityCache::sync_from_segment`], called by
//! [`crate::ClientServices::sync_stations`] during Phase 2 (`sync_render_caches`)
//! for every observed station. Observation gates sync — unobserved stations
//! incur zero memory and zero per-tick cost.

use factory_core::drone::config::StationConfig;
use factory_core::drone::{StationInfo, StationSlotInfo};
use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::world::segment::Segment;
use factory_drone::SegmentSpatialState;
use factory_spatial::GlobalPosition;
use factory_types::{DroneNetworkId, StationId, Ticks};

use crate::entity_cache::SyncFromSegmentAndSpatial;

/// Cached station state for efficient rendering.
///
/// Wraps the canonical [`StationInfo`] read surface as the entry's payload —
/// every accessor delegates to `self.info`. Discrete fields (no `RenderTick`
/// interpolation): energy level, drone counts, and slot states are all read
/// from the snapshot taken at `sync_tick`.
#[derive(Debug, Clone, Default)]
pub struct StationCacheEntry {
    info: StationInfo,
    sync_tick: Ticks,
}

impl StationCacheEntry {
    /// Returns the wrapped [`StationInfo`] payload.
    pub fn info(&self) -> &StationInfo {
        &self.info
    }

    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    pub fn coordinates(&self) -> GlobalPosition {
        self.info.coordinates
    }

    pub fn network_id(&self) -> DroneNetworkId {
        self.info.network_id
    }

    pub fn config(&self) -> &StationConfig {
        &self.info.config
    }

    // There are no energy accessors (GH #191): a station carries no
    // core energy state — trip energy lives on the linked segment
    // `PowerBufferArrays` row (render surfaces for buffer charge are
    // the #191 P2 entity-cache work, combat's battery).

    pub fn slots(&self) -> &[StationSlotInfo] {
        &self.info.slots
    }

    pub fn available_local_drones(&self) -> u16 {
        self.info.available_local_drones
    }

    pub fn in_flight_local_drones(&self) -> u16 {
        self.info.in_flight_local_drones
    }

    pub fn available_global_drones(&self) -> u16 {
        self.info.available_global_drones
    }

    pub fn in_flight_global_drones(&self) -> u16 {
        self.info.in_flight_global_drones
    }
}

impl SyncFromSegmentAndSpatial for StationCacheEntry {
    type Id = StationId;

    /// Rebuilds the cached
    /// [`StationInfo`] by joining core's `station_info_core_fields`
    /// (config / slots) with the spatial-owned `coordinates` /
    /// `network_id` from the segment's `station_index`.
    /// The 4 drone count fields
    /// also join spatial-side — they live with the reservoir on
    /// `SegmentStationSpatialIndex`. Returns `false` (prune) if the
    /// station is gone from the segment.
    fn sync_from_segment_and_spatial(
        &mut self,
        id: StationId,
        segment: &Segment,
        spatial: &SegmentSpatialState,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        let Some(core) = segment.station_info_core_fields(id) else {
            return false;
        };
        let idx = spatial.station_index();
        self.info = StationInfo {
            coordinates: idx.coordinates(id),
            network_id: idx.network_id(id),
            config: core.config,
            slots: core.slots,
            available_local_drones: idx
                .available_drones_for_mode(id, factory_types::TransportMode::Local),
            in_flight_local_drones: idx
                .in_flight_drones_for_mode(id, factory_types::TransportMode::Local),
            available_global_drones: idx
                .available_drones_for_mode(id, factory_types::TransportMode::Global),
            in_flight_global_drones: idx
                .in_flight_drones_for_mode(id, factory_types::TransportMode::Global),
        };
        self.sync_tick = tick;
        true
    }
}
