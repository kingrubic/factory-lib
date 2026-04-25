//! Station observation caching for efficient rendering.
//!
//! Mirrors the [`StationInfo`](factory_core::drone::StationInfo) read surface
//! exposed by `WorldRef::station_info` so renderers can access station state
//! through `RenderView` without holding `&Universe`. Discrete state — no
//! sub-tick interpolation; each entry is a snapshot at its `sync_tick`.
//!
//! Populated in `ClientServices::sync_stations`, called from `sync_entities`
//! during Phase 2 (`apply_commits`) for every observed station. Observation
//! gates sync — unobserved stations incur zero memory and zero per-tick cost.

use factory_core::drone::config::StationConfig;
use factory_core::drone::{StationInfo, StationSlotInfo};
use factory_core::world::segment::Segment;
use factory_types::{
    CompactEnergy, CompactPower, DroneNetworkId, GlobalPosition, StationId, Ticks,
};

/// Cached station state for efficient rendering.
///
/// Mirror of [`StationInfo`]. Discrete fields (no `RenderTick` interpolation)
/// — energy level, drone counts, and slot states are all read from the
/// snapshot taken at `sync_tick`.
#[derive(Debug, Clone)]
pub struct StationCacheEntry {
    station_id: StationId,
    sync_tick: Ticks,

    coordinates: GlobalPosition,
    network_id: DroneNetworkId,
    config: StationConfig,

    energy_level: CompactEnergy,
    energy_capacity: CompactEnergy,
    energy_charge_rate: CompactPower,

    slots: Vec<StationSlotInfo>,

    available_local_drones: u16,
    in_flight_local_drones: u16,
    available_global_drones: u16,
    in_flight_global_drones: u16,
}

impl StationCacheEntry {
    /// Creates a new cache entry for a station.
    pub fn new(station_id: StationId) -> Self {
        Self {
            station_id,
            sync_tick: 0,
            coordinates: GlobalPosition::default(),
            network_id: DroneNetworkId::default(),
            config: StationConfig::default(),
            energy_level: 0,
            energy_capacity: 0,
            energy_charge_rate: 0,
            slots: Vec::new(),
            available_local_drones: 0,
            in_flight_local_drones: 0,
            available_global_drones: 0,
            in_flight_global_drones: 0,
        }
    }

    /// Syncs this entry from the authoritative segment state.
    ///
    /// Reads `segment.station_info(station_id)` and copies the snapshot into
    /// the entry. No-op if the station is not present in the segment (stale
    /// observation).
    pub fn sync(&mut self, station_id: StationId, segment: &Segment, tick: Ticks) {
        let Some(info) = segment.station_info(station_id) else {
            return;
        };
        self.populate(station_id, info, tick);
    }

    /// Populates the entry from an already-fetched [`StationInfo`].
    /// Takes ownership of `info` to move the `slots` Vec without re-cloning.
    pub(crate) fn populate(&mut self, station_id: StationId, info: StationInfo, tick: Ticks) {
        self.station_id = station_id;
        self.sync_tick = tick;
        self.coordinates = info.coordinates;
        self.network_id = info.network_id;
        self.config = info.config;
        self.energy_level = info.energy_level;
        self.energy_capacity = info.energy_capacity;
        self.energy_charge_rate = info.energy_charge_rate;
        self.slots = info.slots;
        self.available_local_drones = info.available_local_drones;
        self.in_flight_local_drones = info.in_flight_local_drones;
        self.available_global_drones = info.available_global_drones;
        self.in_flight_global_drones = info.in_flight_global_drones;
    }

    pub fn station_id(&self) -> StationId {
        self.station_id
    }

    pub fn sync_tick(&self) -> Ticks {
        self.sync_tick
    }

    pub fn coordinates(&self) -> GlobalPosition {
        self.coordinates
    }

    pub fn network_id(&self) -> DroneNetworkId {
        self.network_id
    }

    pub fn config(&self) -> &StationConfig {
        &self.config
    }

    pub fn energy_level(&self) -> CompactEnergy {
        self.energy_level
    }

    pub fn energy_capacity(&self) -> CompactEnergy {
        self.energy_capacity
    }

    pub fn energy_charge_rate(&self) -> CompactPower {
        self.energy_charge_rate
    }

    pub fn slots(&self) -> &[StationSlotInfo] {
        &self.slots
    }

    pub fn available_local_drones(&self) -> u16 {
        self.available_local_drones
    }

    pub fn in_flight_local_drones(&self) -> u16 {
        self.in_flight_local_drones
    }

    pub fn available_global_drones(&self) -> u16 {
        self.available_global_drones
    }

    pub fn in_flight_global_drones(&self) -> u16 {
        self.in_flight_global_drones
    }
}

impl Default for StationCacheEntry {
    fn default() -> Self {
        Self::new(StationId::new(0))
    }
}
