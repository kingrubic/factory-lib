//! Phase 3 (render reads) facade — exposes [`ClientServices`] cache reads
//! through a `&self`-flavoured wrapper so renderers do not need `&mut`
//! access to the host.
//!
//! Constructed by [`crate::NetworkedClient::render_view`] and
//! `factory_host::ListenHost::render_view`. Borrows `&ClientServices` only —
//! every entity kind the renderer reads (factories, belts, fluid buffers,
//! segment power buffers, fluid network pools, stations, routers, storages)
//! has a typed cache accessor below.

use std::borrow::Cow;

use factory_core::logistics::{ObservedStorageState, SlotLimitConfigRegistry};
use factory_core::production::FactoryBufferInfo;
use factory_drone::{ActiveFlight, ConstructionFlightRenderEntry, StationInfo};
use factory_types::{
    DroneNetworkId, FactoryId, FlightId, FluidTankRef, PowerBufferId, RouterId, SegmentId,
    SlotBankId, StorageId, WorldId,
};

use crate::GhostRenderEntry;

use crate::belt_cache::LocalBeltCache;
use crate::entity_cache::EntityCache;
use crate::factory_buffer_state_cache::FactoryBufferStateCacheEntry;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::fluid_network_cache::FluidNetworkPoolCache;
use crate::overlay::{
    DomainKey, PendingOp, PendingRecipeChange, project_factory_buffers, project_factory_recipe,
    project_station, project_storage,
};
use crate::power_buffer_cache::PowerBufferCacheEntry;
use crate::router_cache::RouterCacheEntry;
use crate::services::ClientServices;
use crate::station_cache::StationCacheEntry;
use crate::storage_cache::StorageCacheEntry;

/// Read-only render-side view of the client caches.
pub struct RenderView<'a> {
    services: &'a ClientServices,
}

/// Unified projected-read for a factory — "what should I draw for this
/// factory?" — combining the cache-tier fold with the core-tier
/// captured-intent so the embedder reads one value and the tier/mechanism
/// split is invisible. Returned by [`RenderView::projected_factory`].
///
/// - `buffers`: the **new** buffer state (counts / filters / contents)
///   from the fold — see [`RenderView::projected_factory_buffer`].
/// - `pending_recipe`: the in-flight recipe change, if any (captured
///   intent surfaced from the overlay). `None` means no recipe op is in
///   flight; the authoritative recipe (read via the core facade) stands.
/// - `ticks_per_cycle`: the projected cycle length — the in-flight config
///   op's value, or the cached factory's value if none is in flight.
pub struct ProjectedFactory<'a> {
    pub buffers: Cow<'a, FactoryBufferInfo>,
    pub pending_recipe: Option<PendingRecipeChange<'a>>,
    pub ticks_per_cycle: u16,
}

impl<'a> RenderView<'a> {
    pub(crate) fn new(services: &'a ClientServices) -> Self {
        Self { services }
    }

    /// Public constructor used by the concurrent wrapper's
    /// `RenderViewGuard::view` to materialise a fresh borrow off a
    /// services read guard each call. Same semantics as
    /// [`ClientServices::render_view`] but available on consumers
    /// outside `factory-client`.
    #[doc(hidden)]
    pub fn from_services(services: &'a ClientServices) -> Self {
        Self { services }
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

    /// Per-world fluid-network-pool cache.
    pub fn fluid_network_pool_cache(&self, world: WorldId) -> Option<&FluidNetworkPoolCache> {
        self.services.fluid_network_pool_cache(world)
    }

    /// Per-segment station cache (authoritative — the **old** state).
    pub fn station_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<SlotBankId, StationCacheEntry>> {
        self.services.station_cache(segment)
    }

    /// Iterates the render projection of currently active drone flights, in
    /// the sim half's deterministic `(network_id, flight_id)` order.
    ///
    /// This is the **render half** of the spatial client-addon: a
    /// services-resident copy republished from the sim half each Phase 2, so
    /// the read here never touches the sim lock (under
    /// `ConcurrentNetworkedClient` a render thread iterating flights does not
    /// contend with `tick_sim`). Interpolate a flight's position with
    /// [`flight_position_at`](crate::flight_position_at). Prefer this over the
    /// raw `client.spatial()` escape hatch for rendering.
    pub fn active_flights(&self) -> impl Iterator<Item = &ActiveFlight> + '_ {
        self.services.spatial_render().active_flights()
    }

    /// Looks up one projected flight by `(network_id, flight_id)`. `None` if
    /// the flight has been cleaned up (past `return_tick + margin`) or never
    /// existed in this client's view. See [`Self::active_flights`].
    pub fn active_flight(
        &self,
        network_id: DroneNetworkId,
        flight_id: FlightId,
    ) -> Option<&ActiveFlight> {
        self.services
            .spatial_render()
            .active_flight(network_id, flight_id)
    }

    /// Iterates the render projection of in-motion **construction** flights
    /// (GH #208), in `(WorldId, FlightId)` order. The construction analog of
    /// [`Self::active_flights`] — a services-resident copy read without the
    /// sim lock. Interpolate a flight's position with
    /// [`construction_flight_position_at`](crate::construction_flight_position_at).
    pub fn construction_flights(
        &self,
    ) -> impl Iterator<Item = &ConstructionFlightRenderEntry> + '_ {
        self.services.spatial_render().construction_flights()
    }

    /// The projected ghost entries for an **observed** `segment` (GH #208), or
    /// `None` if the segment is not observed for ghosts. Observe a segment's
    /// ghosts blanket via
    /// [`ObservationMut::observe_segment_ghosts`](crate::ObservationMut::observe_segment_ghosts);
    /// this read then never touches the sim lock (services-resident).
    pub fn ghost_render(&self, segment: SegmentId) -> Option<&[GhostRenderEntry]> {
        self.services.spatial_render().ghost_render(segment)
    }

    /// **Projected** station state for `(segment, station)` — the
    /// render-side state projection layered on top of the authoritative
    /// [`Self::station_cache`] read.
    ///
    /// Returns the full **new** [`StationInfo`] after folding every
    /// in-flight overlay op on the `Station` domain over the cached base
    /// state: per-slot `SlotAddItems`/`RemoveItems` plus the
    /// config ops (`SetSlotItemType`, `SetSlotMode`,
    /// `SetSlotBankLimitConfigId`) — so a slot's item count, item-type
    /// filter, mode, and the station's slot-limit config all reflect the
    /// player's not-yet-applied mutations. The renderer draws this; the
    /// authoritative [`Self::station_cache`] read still gives the **old**
    /// state side by side (transition rendering is the embedder's choice
    /// — see `docs/claude/overlay.md`).
    ///
    /// Replay-on-read; **miss path** (station observed, no in-flight op)
    /// returns the cache entry verbatim as a zero-copy [`Cow::Borrowed`]
    /// (O(1)); the hit path is O(in-flight on the station). `None` if the
    /// station isn't observed. No registry param — the station fold is
    /// direct field arithmetic (no per-item-type limit resolution).
    pub fn projected_station(
        &self,
        segment: SegmentId,
        station: SlotBankId,
    ) -> Option<Cow<'_, StationInfo>> {
        let cached = self.services.station_cache(segment)?.get(station)?.info();
        let priors: Vec<&PendingOp> = self
            .services
            .overlay()
            .pending_for_domain(DomainKey::Station(station))
            .collect();
        if priors.is_empty() {
            return Some(Cow::Borrowed(cached));
        }
        Some(Cow::Owned(project_station(cached, &priors)))
    }

    /// Per-segment router cache.
    pub fn router_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<RouterId, RouterCacheEntry>> {
        self.services.router_cache(segment)
    }

    /// Per-segment storage cache (authoritative — the **old** state).
    pub fn storage_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<StorageId, StorageCacheEntry>> {
        self.services.storage_cache(segment)
    }

    /// Per-segment power-buffer cache (GH #191): charge/capacity with
    /// sub-tick fill interpolation for observed segment power buffers — a
    /// combat battery's charge bar.
    pub fn power_buffer_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<PowerBufferId, PowerBufferCacheEntry>> {
        self.services.power_buffer_cache(segment)
    }

    /// Per-segment factory item-buffer state cache (authoritative — the
    /// **old** buffer state). Holds per-port
    /// [`BufferSlotInfo`](factory_core::logistics::BufferSlotInfo) for
    /// observed factories. Lives on [`ClientServices`] but was not
    /// surfaced here until the render-side state projection needed it;
    /// additive — no behaviour change for existing callers.
    pub fn factory_buffer_state_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryBufferStateCacheEntry>> {
        self.services.factory_buffer_state_cache(segment)
    }

    /// **Projected** factory buffer state for `(segment, factory)` — the
    /// render-side state projection layered on top of the authoritative
    /// [`Self::factory_buffer_state_cache`] read.
    ///
    /// Returns the full **new** [`FactoryBufferInfo`] after folding every
    /// in-flight overlay op on the `Factory` domain over the cached base
    /// state: per-port `FactoryBufferPush`/`Pull` plus the config ops
    /// (`SetFactoryRecipe`, `SetFactoryRecipeWithBuffers`,
    /// `ResizeFactoryBuffers`, `ClearFactoryRecipe`) that reshape the
    /// buffers (counts, filters, post-displacement contents). The fold
    /// composes against the new state, so a same-batch push to a port a
    /// recipe removes correctly sees the port gone. The renderer draws
    /// this; the authoritative [`Self::factory_buffer_state_cache`] read
    /// still gives the **old** state side by side (transition rendering
    /// is the embedder's choice — see `docs/claude/overlay.md`).
    ///
    /// Replay-on-read; **miss path** (factory observed, no in-flight op)
    /// returns the cache entry verbatim as a zero-copy [`Cow::Borrowed`]
    /// (O(1)); the hit path is O(in-flight on the factory). `None` if the
    /// factory isn't observed. `registry` resolves per-item-type buffer
    /// limits during the fold (callers hold it via
    /// `Universe::slot_limit_registry()`).
    ///
    /// Recipe **identity** (quantities / fluid I/O / research) and
    /// `ticks_per_cycle` are not in this buffer projection — they ride
    /// the recipe-identity captured-intent registry and the factory
    /// cache respectively (core-tier, not the buffer cache).
    pub fn projected_factory_buffer(
        &self,
        segment: SegmentId,
        factory: FactoryId,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Cow<'_, FactoryBufferInfo>> {
        let entry = self
            .services
            .factory_buffer_state_cache(segment)?
            .get(factory)?;
        let cached = entry.info();
        let priors: Vec<&PendingOp> = self
            .services
            .overlay()
            .pending_for_domain(DomainKey::Factory(factory))
            .collect();
        if priors.is_empty() {
            return Some(Cow::Borrowed(cached));
        }
        Some(Cow::Owned(project_factory_buffers(
            cached,
            entry.slot_limit_config_id(),
            &priors,
            registry,
        )))
    }

    /// **Unified** projected-read for a factory — buffers (the fold) +
    /// recipe identity + `ticks_per_cycle` (captured intent) in one query,
    /// so the embedder reads "what should I draw for factory F?" without
    /// caring which tier each field comes from. See [`ProjectedFactory`].
    ///
    /// Replay-on-read; the buffer half uses the same zero-copy miss path
    /// as [`Self::projected_factory_buffer`]. `None` if the factory isn't
    /// observed (no buffer or factory cache entry). `registry` resolves
    /// per-item-type buffer limits during the buffer fold.
    pub fn projected_factory(
        &self,
        segment: SegmentId,
        factory: FactoryId,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<ProjectedFactory<'_>> {
        let buffer_entry = self
            .services
            .factory_buffer_state_cache(segment)?
            .get(factory)?;
        let cached_buffers = buffer_entry.info();
        let base_ticks = self
            .services
            .factory_cache(segment)?
            .get(factory)?
            .ticks_per_cycle();
        let priors: Vec<&PendingOp> = self
            .services
            .overlay()
            .pending_for_domain(DomainKey::Factory(factory))
            .collect();
        let buffers = if priors.is_empty() {
            Cow::Borrowed(cached_buffers)
        } else {
            Cow::Owned(project_factory_buffers(
                cached_buffers,
                buffer_entry.slot_limit_config_id(),
                &priors,
                registry,
            ))
        };
        let (pending_recipe, ticks_per_cycle) = project_factory_recipe(&priors, base_ticks);
        Some(ProjectedFactory {
            buffers,
            pending_recipe,
            ticks_per_cycle,
        })
    }

    /// **Projected** storage state for `(segment, storage)` — the
    /// render-side state projection layered on top of the authoritative
    /// [`Self::storage_cache`] read.
    ///
    /// Returns the full **new** [`ObservedStorageState`] after folding
    /// every in-flight overlay op on the `Storage` domain (the 6 item
    /// ops + `SetStorageMode` + `SetStorageSlotLimitConfigId`) over the
    /// cached base state — slots, cursors, mode, and slot-limit config
    /// all reflect the player's not-yet-applied mutations, so a chest
    /// pull/push updates the display instantly instead of reading as a
    /// dropped input. The renderer draws this; the authoritative
    /// [`Self::storage_cache`] read still gives the **old** state side
    /// by side (transition rendering is the embedder's choice — see
    /// `docs/claude/overlay.md`).
    ///
    /// Replay-on-read: the fold runs against the *current* cache each
    /// call, so dependent chains self-heal as the cache advances.
    /// **Miss path** (storage observed, no in-flight op on it) returns
    /// the cache entry verbatim as a zero-copy [`Cow::Borrowed`] —
    /// O(1); the hit path is O(in-flight on the storage) and allocates
    /// the projected state. `None` if the storage isn't observed (no
    /// cache entry).
    ///
    /// `registry` resolves per-item-type stack limits during the fold;
    /// callers already hold it via `Universe::slot_limit_registry()`.
    pub fn projected_storage(
        &self,
        segment: SegmentId,
        storage: StorageId,
        registry: &SlotLimitConfigRegistry,
    ) -> Option<Cow<'_, ObservedStorageState>> {
        let cached = self.services.storage_cache(segment)?.get(storage)?.info();
        let priors: Vec<&PendingOp> = self
            .services
            .overlay()
            .pending_for_domain(DomainKey::Storage(storage))
            .collect();
        if priors.is_empty() {
            // Miss path: no in-flight op touches this storage — the
            // projection is the cache entry verbatim. Zero-copy.
            return Some(Cow::Borrowed(cached));
        }
        Some(Cow::Owned(project_storage(cached, &priors, registry)))
    }

    /// Observed factories for `segment`.
    pub fn observed_factories(&self, segment: SegmentId) -> Option<&[FactoryId]> {
        self.services.observed_factories(segment)
    }

    /// Observed stations for `segment`.
    pub fn observed_stations(&self, segment: SegmentId) -> Option<&[SlotBankId]> {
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

    /// Observed power buffers for `segment`.
    pub fn observed_power_buffers(&self, segment: SegmentId) -> Option<&[PowerBufferId]> {
        self.services.observed_power_buffers(segment)
    }

    /// Observed fluid tanks for `world`.
    pub fn observed_fluid_tanks(&self, world: WorldId) -> Option<&[FluidTankRef]> {
        self.services.observed_fluid_tanks(world)
    }

    /// The dimensional-storage pool mirror — the replicated universe-wide
    /// `{buckets, caps}` for UI, alongside the other render-readable caches.
    pub fn dimensional(&self) -> &factory_dimensional_storage::DimensionalPoolMirror {
        self.services.dimensional()
    }

    /// Underlying [`ClientServices`] — escape hatch for callers that need
    /// access not yet exposed on `RenderView`. Prefer the typed accessors
    /// above where possible.
    pub fn services(&self) -> &ClientServices {
        self.services
    }
}
