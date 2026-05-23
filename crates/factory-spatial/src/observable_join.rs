//! Phase 7c (#106): consumer-side join of the pure-core
//! [`factory_core::drone::PortObservable`] projection with this segment's
//! per-station spatial index ([`crate::SegmentStationSpatialIndex`]) into
//! a single struct that mirrors the **shape** of the pre-7c mixed
//! `PortSupplyObservable`. Use site: capacity-rebroadcast reconstruction
//! in [`crate::segment_spatial_state::SegmentSpatialState::rebuild_pickup_broadcasts`].
//!
//! Pre-7c, `PortSupplyObservable` carried 8 mixed fields — 4 substrate
//! (`station_present`, `available`, `push_enabled`, `available_energy`)
//! and 4 spatial-domain (`coordinates`, `network_id`,
//! `available_local_drones`, `available_global_drones`). The split:
//! the substrate half stays as [`PortObservable`] in `factory-core`, the
//! spatial half is sourced from `SegmentStationSpatialIndex` on the
//! consumer side, and this struct re-assembles them on demand.
//!
//! The join is **single-pass**: one O(1) `station_index` lookup per
//! capacity rebroadcast (same cost as the pre-7c "spatial fields
//! pre-extracted and passed to `snapshot_supply_observable`" pattern,
//! relocated).

use factory_core::drone::PortObservable;
use factory_spatial_types::GlobalPosition;
use factory_types::{DroneNetworkId, TransportMode};

use crate::SegmentStationSpatialIndex;

/// Joined view of a station-slot observation: core's pure
/// [`PortObservable`] projection plus the 4 spatial-domain fields the
/// pre-7c mixed `PortSupplyObservable` carried (sourced from the
/// per-segment spatial station index).
///
/// Consumed exclusively by
/// [`crate::segment_spatial_state::SegmentSpatialState::rebuild_pickup_broadcasts`]
/// today. The wake channel (the other major user of `PortObservable`
/// post-#106) does **not** need the joined shape — its consumer only
/// reads `obs.port.port.station` to wake the right station.
pub struct PortSupplyJoined {
    pub observable: PortObservable,
    pub coordinates: GlobalPosition,
    pub network_id: DroneNetworkId,
    pub available_local_drones: u16,
    pub available_global_drones: u16,
}

impl PortSupplyJoined {
    /// Joins a [`PortObservable`] with its station's spatial index row,
    /// producing the per-pickup view `rebuild_pickup_broadcasts` builds
    /// `CapacityUpdate` from. One O(1) `station_index` lookup per
    /// pickup (mirrors the pre-7c per-pickup spatial-field
    /// pre-extraction cost).
    pub fn from_observable_and_index(
        observable: PortObservable,
        station_index: &SegmentStationSpatialIndex,
    ) -> Self {
        let sid = observable.port.port.station;
        Self {
            observable,
            coordinates: station_index.coordinates(sid),
            network_id: station_index.network_id(sid),
            available_local_drones: station_index.available_drones(sid),
            available_global_drones: station_index
                .available_drones_for_mode(sid, TransportMode::Global),
        }
    }
}
