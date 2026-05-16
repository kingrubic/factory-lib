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
use factory_spatial_types::GlobalPosition;
use factory_types::{CompactEnergy, CompactPower, DroneNetworkId, StationId, Ticks};

use crate::entity_cache::SyncFromSegment;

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

    pub fn energy_level(&self) -> CompactEnergy {
        self.info.energy_level
    }

    pub fn energy_capacity(&self) -> CompactEnergy {
        self.info.energy_capacity
    }

    pub fn energy_charge_rate(&self) -> CompactPower {
        self.info.energy_charge_rate
    }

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

impl SyncFromSegment for StationCacheEntry {
    type Id = StationId;

    fn sync_from_segment(
        &mut self,
        id: StationId,
        segment: &Segment,
        _slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) -> bool {
        let Some(info) = segment.station_info(id) else {
            return false;
        };
        self.info = info;
        self.sync_tick = tick;
        true
    }
}
