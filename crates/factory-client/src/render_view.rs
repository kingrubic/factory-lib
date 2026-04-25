//! Phase 3 (render reads) facade — exposes [`ClientServices`] cache reads
//! through a `&self`-flavoured wrapper so renderers do not need `&mut`
//! access to the host.
//!
//! Constructed by [`crate::NetworkedClient::render_view`] and
//! `factory_host::ListenHost::render_view`. Borrows `&ClientServices` plus a
//! transitional `&Universe` (used only for entity reads — storages and
//! router topology — that don't yet have observation caches; follow-up work
//! removes the `&Universe` field once those land per the scoping doc's
//! Step 6 cache widening).

use factory_core::world::Universe;
use factory_types::{
    ActivePowerBufferId, FactoryId, FluidTankRef, RouterId, SegmentId, StationId, StorageId,
    WorldId,
};

use crate::active_power_buffer_cache::ActivePowerBufferCacheEntry;
use crate::belt_cache::LocalBeltCache;
use crate::entity_cache::EntityCache;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::fluid_network_cache::FluidNetworkPoolCache;
use crate::router_cache::RouterCacheEntry;
use crate::services::ClientServices;
use crate::station_cache::StationCacheEntry;
use crate::storage_cache::StorageCacheEntry;

/// Read-only render-side view of the client caches plus the underlying
/// universe (the latter is a stopgap until storage and router observation
/// caches land).
pub struct RenderView<'a> {
    services: &'a ClientServices,
    universe: &'a Universe,
}

impl<'a> RenderView<'a> {
    pub(crate) fn new(services: &'a ClientServices, universe: &'a Universe) -> Self {
        Self { services, universe }
    }

    /// Per-segment factory cache.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        self.services.factory_cache(segment)
    }

    /// Per-segment belt cache.
    pub fn belt_cache(&self, segment: SegmentId) -> Option<&LocalBeltCache> {
        self.services.belt_cache(segment)
    }

    /// Per-segment fluid-buffer cache.
    pub fn fluid_buffer_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FluidBufferCacheEntry>> {
        self.services.fluid_buffer_cache(segment)
    }

    /// Per-world active-power-buffer cache.
    pub fn active_power_buffer_cache(
        &self,
        world: WorldId,
    ) -> Option<&EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry>> {
        self.services.active_power_buffer_cache(world)
    }

    /// Per-world fluid-network-pool cache.
    pub fn fluid_network_pool_cache(&self, world: WorldId) -> Option<&FluidNetworkPoolCache> {
        self.services.fluid_network_pool_cache(world)
    }

    /// Per-segment station cache.
    pub fn station_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<StationId, StationCacheEntry>> {
        self.services.station_cache(segment)
    }

    /// Per-segment router cache.
    pub fn router_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<RouterId, RouterCacheEntry>> {
        self.services.router_cache(segment)
    }

    /// Per-segment storage cache.
    pub fn storage_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<StorageId, StorageCacheEntry>> {
        self.services.storage_cache(segment)
    }

    /// Observed factories for `segment`.
    pub fn observed_factories(&self, segment: SegmentId) -> Option<&[FactoryId]> {
        self.services.observed_factories(segment)
    }

    /// Observed stations for `segment`.
    pub fn observed_stations(&self, segment: SegmentId) -> Option<&[StationId]> {
        self.services.observed_stations(segment)
    }

    /// Observed routers for `segment`.
    pub fn observed_routers(&self, segment: SegmentId) -> Option<&[RouterId]> {
        self.services.observed_routers(segment)
    }

    /// Observed storages for `segment`.
    pub fn observed_storages(&self, segment: SegmentId) -> Option<&[StorageId]> {
        self.services.observed_storages(segment)
    }

    /// Observed fluid tanks for `world`.
    pub fn observed_fluid_tanks(&self, world: WorldId) -> Option<&[FluidTankRef]> {
        self.services.observed_fluid_tanks(world)
    }

    /// Underlying universe — stopgap used for storage and router reads
    /// until those gain observation caches. Renderer callers should
    /// migrate off this as soon as the relevant cache lands.
    pub fn universe(&self) -> &Universe {
        self.universe
    }

    /// Underlying [`ClientServices`] — escape hatch for callers that need
    /// access not yet exposed on `RenderView`. Prefer the typed accessors
    /// above where possible.
    pub fn services(&self) -> &ClientServices {
        self.services
    }
}
