//! Client-side rendering and observation services.
//!
//! This module contains `ClientServices`, which manages observation caches for
//! efficient rendering. These services work with any Universe/Segment source
//! and do not own simulation state.
//!
//! Used by all game modes that have a local player (single player, remote client,
//! listen server host).

use std::collections::HashMap;

use factory_dimensional_storage::{DimensionalPoolMirror, DimensionalWireError};

use factory_core::logistics::SlotLimitConfigRegistry;
use factory_core::world::Universe;
use factory_core::world::segment::Segment;
use factory_types::{
    ActivePowerBufferId, BeltId, FactoryId, FactoryRef, FluidTankRef, PowerBufferId, RouterId,
    SegmentId, StationId, StorageId, Ticks, WorldId,
};

use crate::active_power_buffer_cache::ActivePowerBufferCacheEntry;
use crate::belt_cache::LocalBeltCache;
use crate::buffer_cache::SegmentBufferCache;
use crate::entity_cache::{
    EntityCache, SyncFromSegment, SyncFromSegmentAndSpatial, SyncFromWorldRef,
};
use crate::factory_buffer_state_cache::FactoryBufferStateCacheEntry;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::fluid_network_cache::FluidNetworkPoolCache;
use crate::overlay::OverlayService;
use crate::pending_constructions::PendingConstructions;
use crate::pending_removals::PendingRemovals;
use crate::power_buffer_cache::PowerBufferCacheEntry;
use crate::router_cache::RouterCacheEntry;
use crate::station_cache::StationCacheEntry;
use crate::storage_cache::StorageCacheEntry;

/// Client-side rendering and observation services.
///
/// Works with any Universe/Segment source - does not own simulation state.
/// Manages per-segment_id caches for factories and belts with:
///
/// - **Sync-on-change**: Sync entities that executed or had state changes (e.g., power satisfaction)
/// - **Observation tracking**: Only cache entities the client is observing
/// - **Lazy interpolation**: Compute render values on query with fractional tick support
#[derive(Debug, Default)]
pub struct ClientServices {
    /// Per-segment_id factory caches with observation tracking.
    factory_caches: HashMap<SegmentId, EntityCache<FactoryId, FactoryCacheEntry>>,
    /// Per-segment_id belt position caches.
    belt_caches: HashMap<SegmentId, LocalBeltCache>,
    /// Per-segment observed belt id sets (sorted + deduped), used to gate belt
    /// sync and cache population.
    ///
    /// Belts are only cached for segments with a non-empty observed list; the
    /// per-tick sync path iterates `executed_belts_bitmap ∩ observed`. Cleared
    /// alongside `belt_caches` when a segment is removed.
    belt_observations: HashMap<SegmentId, Vec<BeltId>>,
    /// Per-segment cached factory buffer ID mappings.
    ///
    /// Caches the [`ConnectionBufferId`] lists for observed factories, enabling
    /// efficient buffer access without looking up the mapping from `FactoryArrays`
    /// each time. Invalidated on segment mutation.
    buffer_caches: HashMap<SegmentId, SegmentBufferCache>,
    /// Per-segment fluid buffer caches with observation tracking.
    ///
    /// Mirrors the factory observation set — observed factories automatically
    /// have their fluid buffers cached for sub-tick interpolation.
    fluid_buffer_caches: HashMap<SegmentId, EntityCache<FactoryId, FluidBufferCacheEntry>>,
    /// Per-segment factory item-buffer state caches with observation
    /// tracking. Holds per-port [`BufferSlotInfo`](factory_core::logistics::BufferSlotInfo)
    /// for observed factories so render-overlay prediction (planned)
    /// can compute predicted overflow on `factory_buffer_push` /
    /// `factory_buffer_pull` against cached state alone — no segment
    /// lock needed for the prediction read. Mirrors the factory
    /// observation set; resync runs in `apply_dirty_caches` against
    /// the factory dirty bitmap.
    factory_buffer_state_caches:
        HashMap<SegmentId, EntityCache<FactoryId, FactoryBufferStateCacheEntry>>,
    /// Per-world active power buffer caches with observation tracking.
    ///
    /// APBs are world-local entities (each world has its own power graph), so
    /// the cache partitions by [`WorldId`] to keep observation state scoped to
    /// the world a consumer is viewing. Cross-world observation would leak
    /// state across worlds; partitioning prevents that.
    active_power_buffer_caches:
        HashMap<WorldId, EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry>>,
    /// Per-world fluid network pool caches.
    ///
    /// Observation is tank-keyed ([`FluidTankRef`]) but cache entries are
    /// keyed by the tank's currently-resolved network. Tanks → networks
    /// re-resolve on every sync so pipe splits/merges don't strand
    /// observation on stale network refs. Sibling tanks on the same network
    /// share one entry; unobserving one tank prunes the entry only if no
    /// other observed tank still resolves to it.
    fluid_network_pool_caches: HashMap<WorldId, FluidNetworkPoolCache>,
    /// Per-segment station caches with observation tracking.
    ///
    /// Stations are segment-local; population is gated on observation. Synced
    /// from authoritative state every tick during `sync_entities` (Phase 2),
    /// since most station state (energy level, drone counts, slot counts) is
    /// continuously sim-driven.
    station_caches: HashMap<SegmentId, EntityCache<StationId, StationCacheEntry>>,
    /// Per-segment router caches with observation tracking.
    ///
    /// Routers are segment-local; population is gated on observation. Topology
    /// counts (priority/RR input/output counts) are discrete state with no
    /// sub-tick interpolation — read directly from the entry's snapshot.
    router_caches: HashMap<SegmentId, EntityCache<RouterId, RouterCacheEntry>>,
    /// Per-segment storage caches with observation tracking.
    ///
    /// Storages are segment-local; population is gated on observation. Slot
    /// contents and cursor positions are discrete state with no sub-tick
    /// interpolation — read directly from the entry's snapshot.
    storage_caches: HashMap<SegmentId, EntityCache<StorageId, StorageCacheEntry>>,
    /// Per-segment power-buffer caches with observation tracking (GH #191
    /// P2a — the segment-tier battery/trip-energy render row; the
    /// world-tier `active_power_buffer_caches` retires with its entity at
    /// P2b).
    ///
    /// Power buffers are segment-local; population is gated on observation.
    /// Charge interpolates sub-tick via the satisfaction-scaled fill rate,
    /// synced every tick (an attached buffer charges every tick — no dirty
    /// bitmap).
    power_buffer_caches: HashMap<SegmentId, EntityCache<PowerBufferId, PowerBufferCacheEntry>>,
    /// The render-overlay value-prediction queue + the two captured-intent
    /// registries, grouped so the per-broadcast lifecycle hooks thread one
    /// `&mut OverlayRegistries` instead of three parallel borrows. See
    /// [`OverlayRegistries`].
    overlay_registries: OverlayRegistries,
    /// The thin client mirror of the universe-wide dimensional-storage
    /// pool's advisory `{buckets, caps}`. A render-readable cache like the
    /// others here — fed by the server's `SendDimensional` snapshot /
    /// `BroadcastDimensional` delta (routed via
    /// `NetworkedClient::apply_dimensional_advisory`), read for UI via
    /// `NetworkedClient::dimensional`. Off the lockstep wire (advisory; no
    /// determinism). Lives in `ClientServices` (not the sim slot) so the
    /// concurrent wrapper's `RwLock<ClientServices>` already covers it.
    dimensional: DimensionalPoolMirror,
}

/// The render-overlay value-prediction queue ([`OverlayService`]) plus the
/// two captured-intent registries ([`PendingConstructions`] for
/// `SegmentOp::Add*`, [`PendingRemovals`] for `SegmentOp::Remove*`).
///
/// All three hold in-flight client intent with the same render-only
/// lifecycle — pushed at submit, drained at apply / reject / cancel,
/// cleared together on resync — and the per-broadcast lifecycle hooks
/// mutate them in lockstep within one call. Grouping them lets those hooks
/// take a single `&mut OverlayRegistries` rather than three parallel
/// `&mut` params. Determinism contract: this state never feeds the
/// deterministic sim — it's render-only (see [`crate::overlay`]).
#[derive(Debug, Default)]
pub struct OverlayRegistries {
    /// Per-op value predictions composed with the cache at render time so
    /// the local client sees an optimistic result for latency-sensitive
    /// ops without waiting for the server's apply tick.
    pub overlay: OverlayService,
    /// Captures `SegmentOp::Add*` at submit time so the embedder can
    /// render placeholders without a parallel "what did I just submit"
    /// cache. See [`crate::pending_constructions`].
    pub pending_constructions: PendingConstructions,
    /// Twin of [`Self::pending_constructions`] for `SegmentOp::Remove*` —
    /// the "being torn down" affordance. See [`crate::pending_removals`].
    pub pending_removals: PendingRemovals,
    /// Captures client-originated **ghost placements**
    /// (`GhostOp::PlaceGhost`) at submit time — a SEPARATE
    /// instance from [`Self::pending_constructions`] because ghost-place
    /// placeholders are a distinct render category from real-`Add`
    /// placeholders. Same render-only lifecycle: pushed at submit
    /// ([`crate::WorldMutator::request_ghost_mutations`]), rebound on the
    /// `GhostMutationScheduled` broadcast, dropped at apply
    /// (`SpatialTick.ghost_mutations_applied`) / reject / resync. Reuses the
    /// [`PendingConstructions`] type — a `PlaceGhost` carries the same
    /// `ConstructionSpec` a `SegmentOp::Add*` does.
    pub pending_ghost_constructions: PendingConstructions,
}

impl ClientServices {
    /// Creates new empty client services.
    pub fn new() -> Self {
        Self::default()
    }

    // === Overlay Operations ===

    /// Returns the render-overlay service. Render-time read paths
    /// (e.g. `ClientWorldRef::observed_storage`) consult this to
    /// compose authoritative cache state with in-flight predicted
    /// mutations.
    pub fn overlay(&self) -> &OverlayService {
        &self.overlay_registries.overlay
    }

    /// Mutable accessor for the overlay service. Used by the
    /// submission and lifecycle paths to push/drop pending entries
    /// and by listen-host symmetry hooks that re-run the overlay's
    /// apply/reject/cancel reconciliation against translated
    /// `LocalClientEvent`s.
    pub fn overlay_mut(&mut self) -> &mut OverlayService {
        &mut self.overlay_registries.overlay
    }

    // === Dimensional-storage mirror ===

    /// The client mirror of the universe-wide dimensional-storage pool's
    /// advisory `{buckets, caps}`. Surfaced via `NetworkedClient::dimensional`.
    pub fn dimensional(&self) -> &DimensionalPoolMirror {
        &self.dimensional
    }

    /// Apply an advisory dimensional-pool wire payload (a `SendDimensional`
    /// snapshot REPLACE or a `BroadcastDimensional` delta merge) into the
    /// mirror. Surfaced via `NetworkedClient::apply_dimensional_advisory`.
    pub fn apply_dimensional_advisory(
        &mut self,
        payload: &[u8],
    ) -> Result<(), DimensionalWireError> {
        self.dimensional.apply_advisory(payload)
    }

    /// Disjoint split: `(&mut OverlayRegistries, OverlayCacheView)` for
    /// callers that need to compute predictions against the cache
    /// (immutable read) while pushing into the overlay / capturing
    /// `Add*` / `Remove*` ops (mutable write) — all without satisfying
    /// the borrow checker by sequencing the calls. Used by
    /// `WorldMutator::request_segment`.
    pub(crate) fn split_overlay_mut(&mut self) -> (&mut OverlayRegistries, OverlayCacheView<'_>) {
        let Self {
            overlay_registries,
            storage_caches,
            factory_buffer_state_caches,
            station_caches,
            ..
        } = self;
        (
            overlay_registries,
            OverlayCacheView {
                storage_caches: &*storage_caches,
                factory_buffer_state_caches: &*factory_buffer_state_caches,
                station_caches: &*station_caches,
            },
        )
    }

    // === Pending-Construction Operations ===

    /// Returns the in-flight construction registry. Embedders read
    /// this each frame to render placeholders for player-submitted
    /// `Add*` ops that haven't yet been authoritatively applied.
    pub fn pending_constructions(&self) -> &PendingConstructions {
        &self.overlay_registries.pending_constructions
    }

    /// Returns the in-flight removal registry. Embedders read this each
    /// frame to render teardown affordances for player-submitted
    /// `Remove*` ops that haven't yet been authoritatively applied.
    pub fn pending_removals(&self) -> &PendingRemovals {
        &self.overlay_registries.pending_removals
    }

    /// Returns the in-flight ghost-placement registry.
    /// Embedders read this each frame to render placeholders for
    /// player-submitted `GhostOp::PlaceGhost` ops that haven't yet been
    /// authoritatively applied. Distinct from
    /// [`Self::pending_constructions`] (real-`Add` placeholders).
    pub fn pending_ghost_constructions(&self) -> &PendingConstructions {
        &self.overlay_registries.pending_ghost_constructions
    }

    /// The render-overlay value-prediction queue + the two captured-intent
    /// registries, grouped as [`OverlayRegistries`]. Used by the
    /// per-broadcast lifecycle hooks (apply / reject / cancel / scheduled)
    /// which mirror state across all three within one call.
    pub fn split_overlay_and_pending_mut(&mut self) -> &mut OverlayRegistries {
        &mut self.overlay_registries
    }

    // === Factory Cache Operations ===

    /// Returns a reference to the factory cache for a segment_id.
    pub fn factory_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        self.factory_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the factory cache for a segment_id.
    pub fn factory_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryCacheEntry>> {
        self.factory_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the factory cache, creating it if needed.
    pub fn ensure_factory_cache(
        &mut self,
        segment_id: SegmentId,
    ) -> &mut EntityCache<FactoryId, FactoryCacheEntry> {
        self.factory_caches.entry(segment_id).or_default()
    }

    /// Sets the factories to observe for a segment_id (replaces current set).
    ///
    /// Use this after camera frustum culling to set which factories are visible.
    /// Factories will be synced automatically when they wake. Also updates the
    /// fluid buffer observation set to match.
    pub fn set_observed_factories(&mut self, segment_id: SegmentId, ids: &[FactoryId]) {
        self.factory_caches
            .entry(segment_id)
            .or_default()
            .set_observed(ids);
        self.fluid_buffer_caches
            .entry(segment_id)
            .or_default()
            .set_observed(ids);
        self.factory_buffer_state_caches
            .entry(segment_id)
            .or_default()
            .set_observed(ids);
    }

    /// Adds a factory to the observation set.
    pub fn observe_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        self.factory_caches
            .entry(segment_id)
            .or_default()
            .observe(id);
        self.fluid_buffer_caches
            .entry(segment_id)
            .or_default()
            .observe(id);
        self.factory_buffer_state_caches
            .entry(segment_id)
            .or_default()
            .observe(id);
    }

    /// Removes a factory from the observation set.
    pub fn unobserve_factory(&mut self, segment_id: SegmentId, id: FactoryId) {
        if let Some(cache) = self.factory_caches.get_mut(&segment_id) {
            cache.unobserve(id);
        }
        if let Some(cache) = self.fluid_buffer_caches.get_mut(&segment_id) {
            cache.unobserve(id);
        }
        if let Some(cache) = self.factory_buffer_state_caches.get_mut(&segment_id) {
            cache.unobserve(id);
        }
    }

    /// Returns observed factory IDs for a segment_id.
    pub fn observed_factories(&self, segment_id: SegmentId) -> Option<&[FactoryId]> {
        self.factory_caches.get(&segment_id).map(|c| c.observed())
    }

    /// Syncs factory caches for executed factories after a tick runs.
    ///
    /// Only syncs factories that are both executed AND observed.
    /// Call this after `segment.run()` to update factory caches.
    pub fn sync_executed_factories(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let Some(cache) = self.factory_caches.get_mut(&segment.id()) else {
            return;
        };

        // Iterate executed factory indices from segment bitmap
        for idx in segment.executed_factories_bitmap().iter_set_bits() {
            let id = FactoryId::new(idx as u16);
            if cache.is_observed(id) {
                let entry = cache.get_or_create(id);
                entry.sync_from_segment(id, segment, slot_limit_registry, tick);
            }
        }
    }

    // === Buffer Cache Operations ===

    /// Returns the buffer cache for a segment, or `None` if no cache exists.
    pub(crate) fn buffer_cache(&self, segment_id: SegmentId) -> Option<&SegmentBufferCache> {
        self.buffer_caches.get(&segment_id)
    }

    /// Populates the buffer cache for a factory from segment data.
    ///
    /// Call this when observing a factory to cache its buffer ID mappings
    /// for efficient subsequent access.
    pub(crate) fn populate_buffer_cache(
        &mut self,
        segment_id: SegmentId,
        factory_id: FactoryId,
        segment: &Segment,
    ) {
        self.buffer_caches
            .entry(segment_id)
            .or_default()
            .populate(factory_id, segment);
    }

    /// Invalidates a single factory's buffer cache entry.
    pub(crate) fn invalidate_factory_buffer_cache(
        &mut self,
        segment_id: SegmentId,
        factory_id: FactoryId,
    ) {
        if let Some(cache) = self.buffer_caches.get_mut(&segment_id) {
            cache.invalidate(factory_id);
        }
    }

    // === Fluid Buffer Cache Operations ===

    /// Returns a reference to the fluid buffer cache for a segment.
    pub fn fluid_buffer_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FluidBufferCacheEntry>> {
        self.fluid_buffer_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the fluid buffer cache for a segment.
    pub fn fluid_buffer_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FluidBufferCacheEntry>> {
        self.fluid_buffer_caches.get_mut(&segment_id)
    }

    // === Factory Item-Buffer State Cache Operations ===

    /// Returns a reference to the factory item-buffer state cache for
    /// a segment. Holds per-port [`BufferSlotInfo`](factory_core::logistics::BufferSlotInfo) for observed
    /// factories — render-overlay prediction reads here for
    /// `factory_buffer_push` / `factory_buffer_pull` overflow
    /// computation.
    pub fn factory_buffer_state_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryBufferStateCacheEntry>> {
        self.factory_buffer_state_caches.get(&segment_id)
    }

    /// Mutable accessor mirror of [`Self::factory_buffer_state_cache`].
    pub fn factory_buffer_state_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryBufferStateCacheEntry>> {
        self.factory_buffer_state_caches.get_mut(&segment_id)
    }

    // === Belt Cache Operations ===

    /// Returns a reference to the belt cache for a segment_id.
    ///
    /// Use this for per-frame position queries with cheap interpolation.
    pub fn belt_cache(&self, segment_id: SegmentId) -> Option<&LocalBeltCache> {
        self.belt_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the belt cache for a segment_id.
    pub fn belt_cache_mut(&mut self, segment_id: SegmentId) -> Option<&mut LocalBeltCache> {
        self.belt_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the belt cache, creating it if needed.
    pub fn ensure_belt_cache(&mut self, segment_id: SegmentId) -> &mut LocalBeltCache {
        self.belt_caches.entry(segment_id).or_default()
    }

    /// Syncs belt caches for executed belts after a tick runs.
    ///
    /// Only syncs belts that are both executed AND observed. No-op for segments
    /// with an empty observed set (`set_observed_belts`/`observe_belt` must be
    /// called first — typically via [`crate::ObservationMut::observe_segment_belts`]).
    pub fn sync_executed_belts(&mut self, segment: &Segment, tick: Ticks) {
        let Some(observed) = self.belt_observations.get(&segment.id()) else {
            return;
        };
        if observed.is_empty() {
            return;
        }
        let cache = self.belt_caches.entry(segment.id()).or_default();
        cache.sync_executed_bitmap_observed(segment, tick, observed);
    }

    // === Belt Observation Operations ===

    /// Sets the belts to observe for a segment (replaces current set).
    ///
    /// The provided slice is sorted and deduped. Unobserved belts that already
    /// have cache entries are dropped immediately — no renderer will read them
    /// and we don't want the memory held.
    pub fn set_observed_belts(&mut self, segment_id: SegmentId, ids: &[BeltId]) {
        let mut sorted: Vec<BeltId> = ids.to_vec();
        sorted.sort_unstable();
        sorted.dedup();

        // Drop cache entries for belts that are no longer observed.
        if let Some(cache) = self.belt_caches.get_mut(&segment_id) {
            let old = self.belt_observations.get(&segment_id);
            if let Some(old) = old {
                for &id in old {
                    if sorted.binary_search(&id).is_err() {
                        cache.remove(id);
                    }
                }
            } else {
                // No prior observation — drop everything the bitmap-sync may have
                // populated in a pre-5.5 state. Shouldn't happen post-5.5 but is
                // the safe default.
                cache.clear();
            }
        }

        if sorted.is_empty() {
            self.belt_observations.remove(&segment_id);
        } else {
            self.belt_observations.insert(segment_id, sorted);
        }
    }

    /// Adds a belt to the observation set for a segment. No-op if already observed.
    pub fn observe_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        let list = self.belt_observations.entry(segment_id).or_default();
        if let Err(pos) = list.binary_search(&id) {
            list.insert(pos, id);
        }
    }

    /// Removes a belt from the observation set and drops its cache entry.
    pub fn unobserve_belt(&mut self, segment_id: SegmentId, id: BeltId) {
        if let Some(list) = self.belt_observations.get_mut(&segment_id)
            && let Ok(pos) = list.binary_search(&id)
        {
            list.remove(pos);
            if list.is_empty() {
                self.belt_observations.remove(&segment_id);
            }
        }
        if let Some(cache) = self.belt_caches.get_mut(&segment_id) {
            cache.remove(id);
        }
    }

    /// Returns the observed belt IDs for a segment (sorted), or `None` if no
    /// belts are observed.
    pub fn observed_belts(&self, segment_id: SegmentId) -> Option<&[BeltId]> {
        self.belt_observations
            .get(&segment_id)
            .map(|v| v.as_slice())
    }

    /// Returns whether a belt is being observed in a segment.
    pub fn is_belt_observed(&self, segment_id: SegmentId, id: BeltId) -> bool {
        self.belt_observations
            .get(&segment_id)
            .is_some_and(|v| v.binary_search(&id).is_ok())
    }

    /// Returns the segment ids that have a non-empty belt observation set.
    ///
    /// Used by [`crate::ObservationMut::set_observation`] to find segments
    /// whose belt-observation set needs to be cleared or replaced.
    pub fn belt_observation_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.belt_observations.keys().copied()
    }

    // === Active Power Buffer Cache Operations ===

    /// Returns a reference to the active power buffer cache for a world, or
    /// `None` if no cache has been created for that world yet.
    ///
    /// Caches are created lazily on first observe — a world with no observed
    /// APBs returns `None` here.
    pub fn active_power_buffer_cache(
        &self,
        world_id: WorldId,
    ) -> Option<&EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry>> {
        self.active_power_buffer_caches.get(&world_id)
    }

    /// Returns a mutable reference to the active power buffer cache for a
    /// world, creating an empty cache if needed.
    pub fn active_power_buffer_cache_mut(
        &mut self,
        world_id: WorldId,
    ) -> &mut EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry> {
        self.active_power_buffer_caches.entry(world_id).or_default()
    }

    /// Returns a mutable reference to the active power buffer cache for a
    /// world without creating one.
    ///
    /// Use this when invalidating a cache entry (e.g. after removing an APB)
    /// where the cache may legitimately not exist yet — using
    /// [`Self::active_power_buffer_cache_mut`] would materialize an empty partition
    /// and defeat the lazy-creation contract on
    /// [`Self::active_power_buffer_cache`].
    pub fn active_power_buffer_cache_opt_mut(
        &mut self,
        world_id: WorldId,
    ) -> Option<&mut EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry>> {
        self.active_power_buffer_caches.get_mut(&world_id)
    }

    /// Sets the active power buffers to observe for a world (replaces current set).
    pub fn set_observed_active_power_buffers(
        &mut self,
        world_id: WorldId,
        ids: &[ActivePowerBufferId],
    ) {
        self.active_power_buffer_caches
            .entry(world_id)
            .or_default()
            .set_observed(ids);
    }

    /// Adds an active power buffer to the observation set for a world.
    pub fn observe_active_power_buffer(&mut self, world_id: WorldId, id: ActivePowerBufferId) {
        self.active_power_buffer_caches
            .entry(world_id)
            .or_default()
            .observe(id);
    }

    /// Removes an active power buffer from the observation set for a world.
    pub fn unobserve_active_power_buffer(&mut self, world_id: WorldId, id: ActivePowerBufferId) {
        if let Some(cache) = self.active_power_buffer_caches.get_mut(&world_id) {
            cache.unobserve(id);
        }
    }

    /// Syncs observed active power buffer caches for a world from universe state.
    ///
    /// Unlike segment-level caches (which sync from execution bitmaps),
    /// active power buffers always charge every tick, so all observed
    /// buffers are synced unconditionally. No-op if the world has no cache.
    ///
    /// Observed ids that don't resolve to an APB in this world (cross-world
    /// or stale ids handed to `observe_active_power_buffer` by mistake) are
    /// pruned from both `entries` and `observed` here. Without the `observed`
    /// prune, a leaked id would be re-scanned every tick forever.
    pub fn sync_active_power_buffers(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        tick: Ticks,
    ) {
        let Some(cache) = self.active_power_buffer_caches.get_mut(&world_id) else {
            return;
        };
        let Some(world) = universe.world(world_id) else {
            return;
        };
        cache.sync_from_world_ref(&world, tick);
    }

    /// Syncs a single active power buffer's cache entry for a world.
    ///
    /// Used after drain/detach operations to reset the interpolation baseline.
    /// No-op if the APB isn't observed in this world or the world has no cache.
    /// Mirrors [`Self::sync_active_power_buffers`]' unresolved-id pruning for
    /// defensive symmetry: if `info` is `None`, the id is dropped from both
    /// `entries` and `observed`.
    pub fn sync_single_active_power_buffer(
        &mut self,
        world_id: WorldId,
        id: ActivePowerBufferId,
        universe: &Universe,
        tick: Ticks,
    ) {
        let Some(cache) = self.active_power_buffer_caches.get_mut(&world_id) else {
            return;
        };
        if !cache.is_observed(id) {
            return;
        }
        let Some(world) = universe.world(world_id) else {
            // World gone entirely — drop the cache entry to avoid a dangling
            // observation on a non-existent world.
            cache.remove(id);
            cache.unobserve(id);
            return;
        };
        let entry = cache.get_or_create(id);
        if !entry.sync_from_world_ref(id, &world, tick) {
            cache.remove(id);
            cache.unobserve(id);
        }
    }

    // === Fluid Network Pool Cache Operations ===

    /// Returns the fluid network pool cache for a world, or `None` if none
    /// has been created (lazy creation — a world with no observed tanks
    /// returns `None`).
    pub fn fluid_network_pool_cache(&self, world_id: WorldId) -> Option<&FluidNetworkPoolCache> {
        self.fluid_network_pool_caches.get(&world_id)
    }

    /// Returns a mutable reference to the fluid network pool cache, creating
    /// it if absent.
    pub fn fluid_network_pool_cache_mut(
        &mut self,
        world_id: WorldId,
    ) -> &mut FluidNetworkPoolCache {
        self.fluid_network_pool_caches.entry(world_id).or_default()
    }

    /// Returns a mutable reference without creating a new partition.
    pub fn fluid_network_pool_cache_opt_mut(
        &mut self,
        world_id: WorldId,
    ) -> Option<&mut FluidNetworkPoolCache> {
        self.fluid_network_pool_caches.get_mut(&world_id)
    }

    /// Replaces the observed tanks for a world.
    pub fn set_observed_fluid_tanks(&mut self, world_id: WorldId, tanks: &[FluidTankRef]) {
        self.fluid_network_pool_caches
            .entry(world_id)
            .or_default()
            .set_observed(tanks);
    }

    /// Adds a tank to the world's observation set.
    pub fn observe_fluid_tank(&mut self, world_id: WorldId, tank: FluidTankRef) {
        self.fluid_network_pool_caches
            .entry(world_id)
            .or_default()
            .observe(tank);
    }

    /// Removes a tank from the world's observation set.
    pub fn unobserve_fluid_tank(&mut self, world_id: WorldId, tank: FluidTankRef) {
        if let Some(cache) = self.fluid_network_pool_caches.get_mut(&world_id) {
            cache.unobserve(tank);
        }
    }

    /// Returns the sorted list of observed tank refs for a world.
    pub fn observed_fluid_tanks(&self, world_id: WorldId) -> Option<&[FluidTankRef]> {
        self.fluid_network_pool_caches
            .get(&world_id)
            .map(|c| c.observed_tanks())
    }

    /// Syncs observed fluid network pool caches for a world from universe
    /// state. Resolves each observed tank → current network, collects the
    /// unique set of networks, updates one cache entry per unique network,
    /// and prunes entries whose networks no longer have any observed tank.
    ///
    /// Unresolvable tanks (removed or mid-structural-op) are silently
    /// skipped — they stay in the observed set for next tick.
    pub fn sync_fluid_network_pools(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        tick: Ticks,
    ) {
        let Some(cache) = self.fluid_network_pool_caches.get_mut(&world_id) else {
            return;
        };
        let Some(world) = universe.world(world_id) else {
            return;
        };
        let tanks: Vec<FluidTankRef> = cache.observed_tanks().to_vec();
        let mut retained = std::collections::HashSet::new();
        for tank in tanks {
            let Some(network) = world.fluid_tank_network(tank) else {
                continue;
            };
            if retained.contains(&network) {
                // Already synced this tick via a sibling tank.
                continue;
            }
            // Resolve stats + rate; only mark the network as retained after
            // both succeed. If stats fail transiently (mid-structural-op),
            // don't preserve a stale cache entry across prune_missing — the
            // next successful sync will rebuild it.
            let (Some(stats), Some(rate)) = (
                world.fluid_network_stats(network),
                world.fluid_pool_rate_per_tick(network),
            ) else {
                continue;
            };
            retained.insert(network);
            let entry = cache.get_or_create(network);
            entry.sync(
                stats.pool_level,
                stats.pool_capacity,
                rate,
                stats.satisfaction,
                tick,
            );
        }
        cache.prune_missing(&retained);
    }

    // === Combined Sync ===

    /// Same-frame coherency: walk all four dirty bitmaps on `segment` and
    /// sync the corresponding cache entries. Bits are intentionally NOT
    /// cleared here — `sync_entities` clears later via `clear_dirty_bitmaps`.
    /// Called from direct-mutation paths in `world.rs` (which bypass the
    /// commit pipeline) and from `apply_commit_cache_effects_impl` (after
    /// every commit) so renderers see mutation-time state changes the same
    /// frame instead of waiting for the next tick.
    ///
    /// The factory walk is fused with the fluid-buffer-cache walk (one pass
    /// over `dirty_factories_bitmap` hits both caches per id) — fluid
    /// buffers piggyback on the factory dirty signal because they're keyed
    /// by `FactoryId`.
    pub(crate) fn apply_dirty_caches(
        &mut self,
        world_id: Option<WorldId>,
        segment: &Segment,
        spatial: &factory_drone::SpatialSim,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();
        let _span = tracing::trace_span!("apply_dirty_caches", segment_id = ?segment_id).entered();

        // --- Removals (must precede dirty resyncs) ---
        // Tombstoned entities can't be resynced — their generation is bumped,
        // their slot may be reused, and reading them as "alive" yields ghost
        // state. Walk the `cache_tracking.*_removed` bitmaps first and
        // unobserve every affected id from each cache.
        //
        // Coverage: factories, routers, storages, stations, belts, and
        // tanks all have segment-side removal bitmaps (set atomically by
        // arena `remove()` methods) and are pruned here. Fluid nodes
        // don't appear because there's no client-side
        // `unobserve_fluid_node` — they're not observed by any cache.
        let removed_factories = segment.removed_factories_bitmap();
        if removed_factories.any() {
            for idx in removed_factories.iter_set_bits() {
                let id = FactoryId::new(idx as u16);
                self.unobserve_factory(segment_id, id);
                // SegmentBufferCache holds CachedFactoryBufferIds (input/output
                // connection-buffer IDs per factory). The factory is gone —
                // drop its entry so a recycled slot can't read stale buffer
                // refs.
                self.invalidate_factory_buffer_cache(segment_id, id);
            }
            if let Some(cache) = self.factory_caches.get_mut(&segment_id) {
                cache.cleanup_stale();
            }
            if let Some(cache) = self.fluid_buffer_caches.get_mut(&segment_id) {
                cache.cleanup_stale();
            }
            if let Some(cache) = self.factory_buffer_state_caches.get_mut(&segment_id) {
                cache.cleanup_stale();
            }
        }
        let removed_routers = segment.removed_routers_bitmap();
        if removed_routers.any() {
            for idx in removed_routers.iter_set_bits() {
                self.unobserve_router(segment_id, RouterId::new(idx as u16));
            }
        }
        let removed_storages = segment.removed_storages_bitmap();
        if removed_storages.any() {
            for idx in removed_storages.iter_set_bits() {
                self.unobserve_storage(segment_id, StorageId::new(idx as u16));
            }
        }
        let removed_stations = segment.removed_stations_bitmap();
        if removed_stations.any() {
            for idx in removed_stations.iter_set_bits() {
                self.unobserve_station(segment_id, StationId::new(idx as u16));
            }
        }
        let removed_belts = segment.removed_belts_bitmap();
        if removed_belts.any() {
            for idx in removed_belts.iter_set_bits() {
                self.unobserve_belt(segment_id, BeltId::new(idx as u16));
            }
        }
        let removed_tanks = segment.removed_tanks_bitmap();
        if removed_tanks.any()
            && let Some(world_id) = world_id
        {
            // Tanks live on segments but are observed per world
            // (FluidNetworkPoolCache is keyed by WorldId). The caller
            // supplies `world_id` so we don't probe `segment_to_world`
            // per segment per tick on the post_tick_sync hot path.
            for idx in removed_tanks.iter_set_bits() {
                let tank_ref = factory_types::FluidTankRef::new(
                    segment_id,
                    factory_types::FluidTankId::new(idx as u16),
                );
                self.unobserve_fluid_tank(world_id, tank_ref);
            }
        }

        // --- Factory + fluid-buffer (fused single pass) ---
        let dirty_factories = segment.dirty_factories_bitmap();
        if dirty_factories.any() {
            let Self {
                factory_caches,
                fluid_buffer_caches,
                factory_buffer_state_caches,
                ..
            } = self;
            let mut factory_cache = factory_caches.get_mut(&segment_id);
            let mut fluid_cache = fluid_buffer_caches.get_mut(&segment_id);
            let mut buffer_state_cache = factory_buffer_state_caches.get_mut(&segment_id);
            if factory_cache.is_some() || fluid_cache.is_some() || buffer_state_cache.is_some() {
                for idx in dirty_factories.iter_set_bits() {
                    let id = FactoryId::new(idx as u16);
                    if let Some(cache) = factory_cache.as_deref_mut()
                        && cache.is_observed(id)
                    {
                        let entry = cache.get_or_create(id);
                        if !entry.sync_from_segment(id, segment, slot_limit_registry, tick) {
                            cache.remove(id);
                            cache.unobserve(id);
                        }
                    }
                    if let Some(cache) = fluid_cache.as_deref_mut()
                        && cache.is_observed(id)
                    {
                        let entry = cache.get_or_create(id);
                        if !entry.sync_from_segment(id, segment, slot_limit_registry, tick) {
                            cache.remove(id);
                            cache.unobserve(id);
                        }
                    }
                    if let Some(cache) = buffer_state_cache.as_deref_mut()
                        && cache.is_observed(id)
                    {
                        let entry = cache.get_or_create(id);
                        if !entry.sync_from_segment(id, segment, slot_limit_registry, tick) {
                            cache.remove(id);
                            cache.unobserve(id);
                        }
                    }
                }
            }
        }

        // --- Buffer-ID invalidation (recipe resize only) ---
        // Disjoint from the dirty-factory walk above: recipe resize is the
        // only mutation that changes input/output buffer IDs, so the
        // segment exposes a dedicated bitmap
        // (`CacheTracking::factory_buffer_ids_changed`) populated only at
        // resize sites in `apply_recipe_op`. Push/pull and recipe
        // set/clear hit `factory_dirty` but NOT this bitmap, so the hot
        // push/pull path skips the invalidation entirely.
        let buffer_ids_changed = segment.buffer_ids_changed_bitmap();
        if buffer_ids_changed.any() {
            for idx in buffer_ids_changed.iter_set_bits() {
                let id = FactoryId::new(idx as u16);
                self.invalidate_factory_buffer_cache(segment_id, id);
            }
        }

        // --- Routers ---
        let dirty_routers = segment.dirty_routers_bitmap();
        if dirty_routers.any()
            && let Some(cache) = self.router_caches.get_mut(&segment_id)
            && !cache.observed().is_empty()
        {
            for idx in dirty_routers.iter_set_bits() {
                let id = RouterId::new(idx as u16);
                if cache.is_observed(id) {
                    cache.mark_dirty(id);
                }
            }
            cache.sync_dirty_from_segment(segment, slot_limit_registry, tick);
        }

        // --- Storages ---
        let dirty_storages = segment.dirty_storages_bitmap();
        if dirty_storages.any()
            && let Some(cache) = self.storage_caches.get_mut(&segment_id)
            && !cache.observed().is_empty()
        {
            for idx in dirty_storages.iter_set_bits() {
                let id = StorageId::new(idx as u16);
                if cache.is_observed(id) {
                    cache.mark_dirty(id);
                }
            }
            cache.sync_dirty_from_segment(segment, slot_limit_registry, tick);
        }

        // --- Stations ---
        let dirty_stations = segment.dirty_stations_bitmap();
        if dirty_stations.any()
            && let Some(cache) = self.station_caches.get_mut(&segment_id)
            && !cache.observed().is_empty()
        {
            for idx in dirty_stations.iter_set_bits() {
                let id = StationId::new(idx as u16);
                if cache.is_observed(id) {
                    cache.mark_dirty(id);
                }
            }
            spatial.with_segment_spatial(segment_id, |sp| {
                cache.sync_dirty_from_segment_and_spatial(segment, sp, slot_limit_registry, tick)
            });
        }

        // --- Belts (mutation-time) ---
        // Distinct from `sync_executed_belts` (which fires at tick-end via
        // `sync_entities`). `cache_tracking.belt_dirty` covers structural
        // changes applied between ticks (add edge, extend / shrink,
        // reconnect, non-cascade endpoint disconnect) so renderers see
        // them this frame instead of waiting for the next tick's
        // execution.
        let dirty_belts = segment.dirty_belts_bitmap();
        if dirty_belts.any()
            && let Some(observed) = self.belt_observations.get(&segment_id)
            && !observed.is_empty()
        {
            let belt_cache = self.belt_caches.entry(segment_id).or_default();
            let belts = segment.belts();
            for idx in dirty_belts.iter_set_bits() {
                let belt_id = BeltId::new(idx as u16);
                if observed.binary_search(&belt_id).is_err() {
                    continue;
                }
                if let Some(belt) = belts.get(idx) {
                    belt_cache.sync(belt_id, belt, tick);
                }
            }
        }
    }

    /// Syncs all caches for entities that need updating after a tick runs.
    ///
    /// Syncs:
    /// - Belt caches for executed belts
    /// - Factory caches for executed factories (observed only)
    /// - Factory caches for factories with satisfaction changes (observed only)
    /// - Fluid buffer caches for the same set of factories (observed only)
    ///
    /// Reads per-tick sync bitmaps directly from the segment — zero-copy, zero
    /// per-tick allocation. Dedup between executed and satisfaction_changed is
    /// an O(1) bitmap bit-check instead of a HashSet lookup.
    ///
    /// Call this after `segment.run()` to update all caches in one call.
    ///
    /// Takes `&mut Segment` so it can clear the per-tick `CacheTracking`
    /// bitmaps (`router_dirty` / `storage_dirty` / `station_dirty` and
    /// the matching `*_removed` + `factory_buffer_ids_changed`) once
    /// their bits have been propagated into the per-cache
    /// `EntityCache::dirty` sets. The cache-tracking bitmaps' lifecycle
    /// differs from `executed_*` bitmaps: they accumulate mutation-time
    /// bits set in `apply_pending_mutations` and execution-time bits
    /// set during `run()`, so `prepare_sync_bitmaps` only resizes them
    /// — clearing happens here, after consumption.
    pub fn sync_entities(
        &mut self,
        segment: &mut Segment,
        spatial: &factory_drone::SpatialSim,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();

        // Sync belts from bitmap, gated on per-segment observation.
        // Segments with no observed belts skip belt sync entirely — including
        // cache creation, so unobserved segments never materialize a cache.
        if let Some(observed) = self.belt_observations.get(&segment_id)
            && !observed.is_empty()
        {
            let belt_cache = self.belt_caches.entry(segment_id).or_default();
            belt_cache.sync_executed_bitmap_observed(segment, tick, observed);
        }

        // Sync factories (only observed ones). Three bitmap inputs:
        //   - executed: factories that ran this tick (execution dispatch table).
        //   - dirty:    factories mutated this tick (buffer push/pull, recipe).
        //   - satisfaction: factories whose power/fluid satisfaction changed.
        // Full sync = executed ∪ dirty.
        // Satisfaction-only fast path = satisfaction \ (executed ∪ dirty).
        let executed_bitmap = segment.executed_factories_bitmap();
        let dirty_bitmap = segment.dirty_factories_bitmap();
        let satisfaction_bitmap = segment.satisfaction_changed_bitmap();

        let mut fluid_cache = self.fluid_buffer_caches.get_mut(&segment_id);
        if let Some(factory_cache) = self.factory_caches.get_mut(&segment_id) {
            // Closure shared by the executed and dirty loops — same full-sync
            // action; only the source bitmap differs. Captures &mut on the
            // factory cache and the optional fluid cache.
            let mut sync_full = |id: FactoryId| {
                if !factory_cache.is_observed(id) {
                    return;
                }
                let entry = factory_cache.get_or_create(id);
                entry.sync_from_segment(id, segment, slot_limit_registry, tick);
                if let Some(ref mut fc) = fluid_cache
                    && fc.is_observed(id)
                {
                    let fluid_entry = fc.get_or_create(id);
                    fluid_entry.sync_from_segment(id, segment, slot_limit_registry, tick);
                }
            };

            // Executed factories: full sync.
            for idx in executed_bitmap.iter_set_bits() {
                sync_full(FactoryId::new(idx as u16));
            }
            // Mutation-dirty factories that didn't also run: full sync.
            for idx in dirty_bitmap.iter_set_bits() {
                if executed_bitmap.get(idx) {
                    continue;
                }
                sync_full(FactoryId::new(idx as u16));
            }

            // Satisfaction-only fast path: skip if already synced above.
            for idx in satisfaction_bitmap.iter_set_bits() {
                if executed_bitmap.get(idx) || dirty_bitmap.get(idx) {
                    continue;
                }
                let id = FactoryId::new(idx as u16);
                if factory_cache.is_observed(id) {
                    let entry = factory_cache.get_or_create(id);
                    // Use satisfaction-only sync to avoid overwriting interpolation
                    // state with stale SoA values from sleeping factories.
                    entry.sync_satisfaction_only(id, segment, slot_limit_registry);

                    if let Some(ref mut fc) = fluid_cache
                        && fc.is_observed(id)
                    {
                        let fluid_entry = fc.get_or_create(id);
                        fluid_entry.sync_from_segment(id, segment, slot_limit_registry, tick);
                    }
                }
            }
        }

        // Sync stations (dirty-only via `cache_tracking.station_dirty`;
        // stale ids pruned in-place). Gate on partition existence so
        // segments without observed stations skip the helper entirely
        // (avoids one HashMap probe per segment per tick — matches the
        // belt / factory paths above).
        if self.station_caches.contains_key(&segment_id) {
            self.sync_stations(segment, spatial, slot_limit_registry, tick);
        }
        // Sync routers (dirty-only via `cache_tracking.router_dirty`;
        // stale ids pruned in-place).
        if self.router_caches.contains_key(&segment_id) {
            self.sync_routers(segment, slot_limit_registry, tick);
        }
        // Sync storages (dirty-only via `cache_tracking.storage_dirty`;
        // stale ids pruned in-place).
        if self.storage_caches.contains_key(&segment_id) {
            self.sync_storages(segment, slot_limit_registry, tick);
        }
        // Sync power buffers (iterate-all-observed, every tick: an attached
        // buffer charges each tick, so there is no dirty bitmap to consume;
        // stale ids pruned in-place).
        if self.power_buffer_caches.contains_key(&segment_id) {
            self.sync_power_buffers(segment, slot_limit_registry, tick);
        }

        // All dirty-bitmap consumers have run for this segment — clear the
        // bitmaps so the next tick starts with a clean slate. The four cache
        // kinds (factories, routers, storages, stations) all consume the
        // bitmap above, so the lifecycle invariant holds uniformly.
        segment.clear_dirty_bitmaps();
    }

    // === Single Factory Sync ===

    /// Syncs a single factory's cache entry from the segment state.
    ///
    /// Only syncs if the factory is observed. Used by power mutation wrappers
    /// to immediately update the cache without waiting for the next tick.
    /// Also syncs the corresponding fluid buffer cache entry.
    pub fn sync_factory(
        &mut self,
        factory_id: FactoryId,
        segment_id: SegmentId,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        if let Some(factory_cache) = self.factory_caches.get_mut(&segment_id)
            && factory_cache.is_observed(factory_id)
        {
            let entry = factory_cache.get_or_create(factory_id);
            if !entry.sync_from_segment(factory_id, segment, slot_limit_registry, tick) {
                factory_cache.remove(factory_id);
                factory_cache.unobserve(factory_id);
            }
        }
        if let Some(fluid_cache) = self.fluid_buffer_caches.get_mut(&segment_id)
            && fluid_cache.is_observed(factory_id)
        {
            let entry = fluid_cache.get_or_create(factory_id);
            if !entry.sync_from_segment(factory_id, segment, slot_limit_registry, tick) {
                fluid_cache.remove(factory_id);
                fluid_cache.unobserve(factory_id);
            }
        }
    }

    /// Syncs a single factory's render caches from its segment.
    ///
    /// Equivalent to `sync_factory` but also populates the buffer-id cache and
    /// tolerates unobserved factories for the factory + fluid-buffer caches
    /// (no-op if not observed). Used after observing a factory, so even
    /// factories that never wake (e.g. no-recipe) get correct initial state.
    pub fn sync_single_factory(
        &mut self,
        universe: &mut Universe,
        segment_id: SegmentId,
        factory_id: FactoryId,
    ) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();

        if let Some(cache) = self.factory_cache_mut(segment_id) {
            let entry = cache.get_or_create(factory_id);
            if !entry.sync_from_segment(factory_id, &segment, slot_limit_registry, tick) {
                cache.remove(factory_id);
                cache.unobserve(factory_id);
            }
        }
        if let Some(cache) = self.fluid_buffer_cache_mut(segment_id)
            && cache.is_observed(factory_id)
        {
            let entry = cache.get_or_create(factory_id);
            if !entry.sync_from_segment(factory_id, &segment, slot_limit_registry, tick) {
                cache.remove(factory_id);
                cache.unobserve(factory_id);
            }
        }
        // Populate `factory_buffer_state_caches` too — the
        // dirty-bitmap-driven `apply_dirty_caches` path only fires on
        // mutated factories, so a freshly-observed factory's buffer
        // state cache would otherwise stay empty until something woke
        // the factory. Render-overlay prediction reads from this cache,
        // so eager population matches the contract for the other
        // factory-shaped caches above.
        if let Some(cache) = self.factory_buffer_state_cache_mut(segment_id)
            && cache.is_observed(factory_id)
        {
            let entry = cache.get_or_create(factory_id);
            if !entry.sync_from_segment(factory_id, &segment, slot_limit_registry, tick) {
                cache.remove(factory_id);
                cache.unobserve(factory_id);
            }
        }

        self.populate_buffer_cache(segment_id, factory_id, &segment);
    }

    /// Syncs all observed factory cache entries for a segment from segment state.
    ///
    /// Used after `set_observed_factories` so newly-observed factories that
    /// never wake still get populated entries.
    pub fn sync_observed_factories(&mut self, universe: &mut Universe, segment_id: SegmentId) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();

        // Disjoint-field destructure: factory_caches / fluid_buffer_caches /
        // buffer_caches are independent fields on `Self`, so each gets its
        // own &mut without going through accessor methods that would borrow
        // the whole `self`. Lets the loops below hold an &[FactoryId] view
        // into factory_caches while mutating the other two — no per-call
        // observed.to_vec() clone.
        let Self {
            factory_caches,
            fluid_buffer_caches,
            factory_buffer_state_caches,
            buffer_caches,
            ..
        } = self;

        // Drive the factory cache through the trait helper so tombstoned
        // ids get pruned from both `entries` and `observed` in one pass.
        // The fluid + populate loops then read the post-prune observed set.
        if let Some(cache) = factory_caches.get_mut(&segment_id) {
            cache.sync_from_segment(&segment, slot_limit_registry, tick);
        }
        let observed: &[FactoryId] = factory_caches
            .get(&segment_id)
            .map(|c| c.observed())
            .unwrap_or(&[]);

        // Drive the fluid cache through the trait helper too: tombstoned ids
        // that the factory cache already pruned but that the fluid cache's
        // observed set still tracks (until the next explicit unobserve)
        // converge on the next pass instead of leaking phantom entries.
        if let Some(fluid_cache) = fluid_buffer_caches.get_mut(&segment_id) {
            fluid_cache.sync_from_segment(&segment, slot_limit_registry, tick);
        }

        // Render-overlay prediction reads `factory_buffer_state_caches`
        // — eager population must match the other factory-shaped
        // caches so a freshly-observed factory has buffer state ready
        // for the overlay's resolvers.
        if let Some(cache) = factory_buffer_state_caches.get_mut(&segment_id) {
            cache.sync_from_segment(&segment, slot_limit_registry, tick);
        }

        for &id in observed {
            buffer_caches
                .entry(segment_id)
                .or_default()
                .populate(id, &segment);
        }
    }

    /// Syncs a batch of factory cache entries after a power/fluid mutation.
    ///
    /// Collects network satisfactions once for `world_id`, groups the
    /// factories by segment, and locks each segment at most once. No-op when
    /// `factories` is empty.
    pub fn sync_factory_caches_batch(
        &mut self,
        universe: &Universe,
        world_id: WorldId,
        factories: &[FactoryRef],
    ) {
        if factories.is_empty() {
            return;
        }

        let power_satisfactions = universe.collect_network_satisfactions(world_id);

        let mut by_segment: HashMap<SegmentId, Vec<FactoryId>> = HashMap::new();
        for &factory_ref in factories {
            by_segment
                .entry(factory_ref.segment)
                .or_default()
                .push(factory_ref.local);
        }

        let slot_limit_registry = universe.slot_limit_registry();
        for (segment_id, factory_ids) in by_segment {
            if let Some(segment_arc) = universe.segment(segment_id) {
                let mut segment = segment_arc.lock().expect("segment lock poisoned");
                segment.set_network_satisfactions(&power_satisfactions);
                for &factory_id in &factory_ids {
                    self.sync_factory(
                        factory_id,
                        segment_id,
                        &segment,
                        slot_limit_registry,
                        segment.current_tick(),
                    );
                }
            }
        }
    }

    // === Cleanup ===

    /// Cleans up stale entries from the factory and fluid buffer caches.
    ///
    /// Call periodically (not every frame) to free memory.
    pub fn cleanup_factory_cache(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.factory_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
        if let Some(cache) = self.fluid_buffer_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
    }

    /// Cleans up stale entries from a world's active power buffer cache.
    pub fn cleanup_active_power_buffer_cache(&mut self, world_id: WorldId) {
        if let Some(cache) = self.active_power_buffer_caches.get_mut(&world_id) {
            cache.cleanup_stale();
        }
    }

    /// Removes all caches for a segment_id.
    pub fn remove_segment(&mut self, segment_id: SegmentId) {
        self.factory_caches.remove(&segment_id);
        self.belt_caches.remove(&segment_id);
        self.belt_observations.remove(&segment_id);
        self.buffer_caches.remove(&segment_id);
        self.fluid_buffer_caches.remove(&segment_id);
        self.factory_buffer_state_caches.remove(&segment_id);
        self.station_caches.remove(&segment_id);
        self.router_caches.remove(&segment_id);
        self.storage_caches.remove(&segment_id);
        self.power_buffer_caches.remove(&segment_id);
    }

    /// Returns the number of segments with factory caches.
    pub fn factory_cache_count(&self) -> usize {
        self.factory_caches.len()
    }

    /// Returns the segment ids that have an existing factory cache.
    ///
    /// Used by [`crate::ObservationMut::set_observation`] to find segments
    /// whose current observation set needs to be cleared or replaced.
    pub fn factory_cache_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.factory_caches.keys().copied()
    }

    /// Returns the number of segments with belt caches.
    pub fn belt_cache_count(&self) -> usize {
        self.belt_caches.len()
    }

    // === Station Cache Operations ===

    /// Returns a reference to the station cache for a segment.
    pub fn station_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<StationId, StationCacheEntry>> {
        self.station_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the station cache for a segment.
    pub fn station_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<StationId, StationCacheEntry>> {
        self.station_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the station cache for a segment, creating
    /// an empty one if it doesn't exist. Used by mutators that need to populate
    /// an empty cache before observing entities.
    pub fn ensure_station_cache(
        &mut self,
        segment_id: SegmentId,
    ) -> &mut EntityCache<StationId, StationCacheEntry> {
        self.station_caches.entry(segment_id).or_default()
    }

    /// Returns the segment ids that have an existing station cache.
    ///
    /// Used by [`crate::ObservationMut::set_observation`] to find segments
    /// whose current observation set needs to be cleared or replaced.
    pub fn station_cache_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.station_caches.keys().copied()
    }

    /// Sets the observed station ids for a segment (replaces current set).
    ///
    /// Eagerly drops cache entries for stations no longer in the observed
    /// set via `cleanup_stale()`. This diverges from `set_observed_factories`
    /// / `set_observed_active_power_buffers`, which defer cleanup to a
    /// periodic sweep — but matches the slot-reuse defense documented on
    /// `unobserve_station`: leftover entries for tombstoned `StationId`s
    /// could be silently re-bound when a freed slot is reclaimed.
    ///
    /// When `ids` is empty and no partition exists yet, skip materialization
    /// to avoid creating an empty `EntityCache` that nothing will ever read.
    /// An existing drained partition is left in place (matches the factory /
    /// APB pattern: `observed_*` returns `Some(&[])` after a drain) and is
    /// reclaimed via `remove_segment` when the segment goes away.
    pub fn set_observed_stations(&mut self, segment_id: SegmentId, ids: &[StationId]) {
        if ids.is_empty() && !self.station_caches.contains_key(&segment_id) {
            return;
        }
        let cache = self.station_caches.entry(segment_id).or_default();
        cache.set_observed(ids);
        cache.cleanup_stale();
    }

    /// Adds a station to the observation set for a segment.
    pub fn observe_station(&mut self, segment_id: SegmentId, id: StationId) {
        let cache = self.station_caches.entry(segment_id).or_default();
        cache.observe(id);
    }

    /// Removes a station from the observation set for a segment.
    ///
    /// Eagerly drops the cached entry to harden the slot-reuse defense
    /// in `apply_dirty_caches`'s station-removal walk — `StationId` is
    /// a tombstoned narrow index, and a leftover entry could be
    /// silently re-bound to the next station that reclaims the freed
    /// slot. Matches `unobserve_belt`'s eager-remove pattern; diverges
    /// from `unobserve_factory` / `unobserve_active_power_buffer`,
    /// which leave entries for the next `cleanup_*_cache` sweep.
    pub fn unobserve_station(&mut self, segment_id: SegmentId, id: StationId) {
        if let Some(cache) = self.station_caches.get_mut(&segment_id) {
            cache.unobserve(id);
            cache.remove(id);
        }
    }

    /// Returns the observed station ids for a segment, or `None` if the
    /// segment has no station cache.
    pub fn observed_stations(&self, segment_id: SegmentId) -> Option<&[StationId]> {
        self.station_caches.get(&segment_id).map(|c| c.observed())
    }

    /// Cleans up stale entries from a segment's station cache.
    pub fn cleanup_station_cache(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.station_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
    }

    /// Syncs only stations whose state changed this tick (per the segment's
    /// `dirty_stations_bitmap`). No-op for segments with no station cache
    /// or no observed stations. Stale ids are pruned via the
    /// [`crate::SyncFromSegment`] trait dispatch on
    /// [`EntityCache::sync_dirty_from_segment`].
    ///
    /// Station state changes are mutation- and execution-driven (slot
    /// add/remove via mutation, slot drain/fill during `execute_station_slot`).
    /// `execute_station_slot` marks every visited station dirty
    /// unconditionally — slightly over-approximating, since it fires for
    /// idle slots too, but tightening would require finer-grained hooks
    /// inside `execute_station_slot`.
    pub fn sync_stations(
        &mut self,
        segment: &Segment,
        spatial: &factory_drone::SpatialSim,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();
        let Some(cache) = self.station_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        let dirty_bitmap = segment.dirty_stations_bitmap();
        for idx in dirty_bitmap.iter_set_bits() {
            let id = factory_types::StationId::new(idx as u16);
            if cache.is_observed(id) {
                cache.mark_dirty(id);
            }
        }
        spatial.with_segment_spatial(segment_id, |sp| {
            cache.sync_dirty_from_segment_and_spatial(segment, sp, slot_limit_registry, tick)
        });
    }

    /// Returns the number of segments with station caches.
    pub fn station_cache_count(&self) -> usize {
        self.station_caches.len()
    }

    /// Syncs a single observed station's cache entry from the authoritative
    /// segment state. Used after `observe_station` so newly-observed stations
    /// get populated entries before the next tick.
    ///
    /// Mirrors [`Self::sync_single_active_power_buffer`]'s prune-on-`false` shape:
    /// if the station is gone from the segment the just-created default
    /// entry is dropped from both `entries` and `observed` so renderers
    /// never see a phantom zero entry.
    pub fn sync_single_station(
        &mut self,
        universe: &Universe,
        spatial: &factory_drone::SpatialSim,
        segment_id: SegmentId,
        station_id: StationId,
    ) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        if let Some(cache) = self.station_cache_mut(segment_id)
            && cache.is_observed(station_id)
        {
            let entry = cache.get_or_create(station_id);
            let synced = spatial.with_segment_spatial(segment_id, |sp| {
                entry.sync_from_segment_and_spatial(
                    station_id,
                    &segment,
                    sp,
                    slot_limit_registry,
                    tick,
                )
            });
            if synced == Some(false) {
                cache.remove(station_id);
                cache.unobserve(station_id);
            }
        }
    }

    /// Syncs every observed station in `segment_id` from segment state.
    /// Used after `set_observed_stations` so the new set is immediately
    /// rendered without waiting for the next tick.
    ///
    /// Iterate-all (not dirty-only): newly-observed stations don't have
    /// dirty bits set, so the dirty-only `sync_stations` path would skip
    /// them. Same rationale as `sync_observed_routers` /
    /// `sync_observed_storages`.
    pub fn sync_observed_stations(
        &mut self,
        universe: &Universe,
        spatial: &factory_drone::SpatialSim,
        segment_id: SegmentId,
    ) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        let Some(cache) = self.station_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        spatial.with_segment_spatial(segment_id, |sp| {
            cache.sync_from_segment_and_spatial(&segment, sp, slot_limit_registry, tick)
        });
    }

    // === Router Cache Operations ===

    /// Returns a reference to the router cache for a segment.
    pub fn router_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<RouterId, RouterCacheEntry>> {
        self.router_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the router cache for a segment.
    pub fn router_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<RouterId, RouterCacheEntry>> {
        self.router_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the router cache for a segment, creating
    /// an empty one if it doesn't exist.
    pub fn ensure_router_cache(
        &mut self,
        segment_id: SegmentId,
    ) -> &mut EntityCache<RouterId, RouterCacheEntry> {
        self.router_caches.entry(segment_id).or_default()
    }

    /// Returns the segment ids that have an existing router cache.
    pub fn router_cache_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.router_caches.keys().copied()
    }

    /// Sets the observed router ids for a segment (replaces current set).
    ///
    /// Eagerly drops cache entries for routers no longer in the observed set
    /// via `cleanup_stale()`. Same slot-reuse defense as `set_observed_stations`:
    /// `RouterId` is a tombstoned narrow index, and a leftover entry could be
    /// silently re-bound if the freed slot is reclaimed.
    pub fn set_observed_routers(&mut self, segment_id: SegmentId, ids: &[RouterId]) {
        if ids.is_empty() && !self.router_caches.contains_key(&segment_id) {
            return;
        }
        let cache = self.router_caches.entry(segment_id).or_default();
        cache.set_observed(ids);
        cache.cleanup_stale();
    }

    /// Adds a router to the observation set for a segment.
    pub fn observe_router(&mut self, segment_id: SegmentId, id: RouterId) {
        let cache = self.router_caches.entry(segment_id).or_default();
        cache.observe(id);
    }

    /// Removes a router from the observation set for a segment.
    ///
    /// Eagerly drops the cached entry to harden the slot-reuse defense — see
    /// `unobserve_station` for the rationale (same narrow tombstoned index
    /// shape).
    pub fn unobserve_router(&mut self, segment_id: SegmentId, id: RouterId) {
        if let Some(cache) = self.router_caches.get_mut(&segment_id) {
            cache.unobserve(id);
            cache.remove(id);
        }
    }

    /// Returns the observed router ids for a segment, or `None` if the segment
    /// has no router cache.
    pub fn observed_routers(&self, segment_id: SegmentId) -> Option<&[RouterId]> {
        self.router_caches.get(&segment_id).map(|c| c.observed())
    }

    /// Cleans up stale entries from a segment's router cache.
    pub fn cleanup_router_cache(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.router_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
    }

    /// Syncs only routers whose state changed this tick (per the segment's
    /// `dirty_routers_bitmap`). No-op for segments with no router cache or
    /// no observed routers. Stale ids are pruned via the
    /// [`crate::SyncFromSegment`] trait dispatch on
    /// [`EntityCache::sync_dirty_from_segment`].
    ///
    /// Routers' observable state (port topology, RR indices) is mutation- and
    /// execution-driven — most ticks the dirty set is empty, making this
    /// O(dirty) rather than O(observed).
    pub fn sync_routers(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();
        let Some(cache) = self.router_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        let dirty_bitmap = segment.dirty_routers_bitmap();
        for idx in dirty_bitmap.iter_set_bits() {
            let id = factory_types::RouterId::new(idx as u16);
            if cache.is_observed(id) {
                cache.mark_dirty(id);
            }
        }
        cache.sync_dirty_from_segment(segment, slot_limit_registry, tick);
    }

    /// Returns the number of segments with router caches.
    pub fn router_cache_count(&self) -> usize {
        self.router_caches.len()
    }

    /// Syncs a single observed router's cache entry from the authoritative
    /// segment state. Used after `observe_router` so newly-observed routers
    /// get populated entries before the next tick.
    ///
    /// Mirrors [`Self::sync_single_active_power_buffer`]'s prune-on-`false` shape:
    /// if the router is gone from the segment (stale id, race against
    /// removal) the just-created default entry is dropped from both
    /// `entries` and `observed` so renderers never see a phantom zero entry.
    pub fn sync_single_router(
        &mut self,
        universe: &Universe,
        segment_id: SegmentId,
        router_id: RouterId,
    ) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        if let Some(cache) = self.router_cache_mut(segment_id)
            && cache.is_observed(router_id)
        {
            let entry = cache.get_or_create(router_id);
            if !entry.sync_from_segment(router_id, &segment, slot_limit_registry, tick) {
                cache.remove(router_id);
                cache.unobserve(router_id);
            }
        }
    }

    /// Syncs every observed router in `segment_id` from segment state.
    /// Used after `set_observed_routers` so the new set is immediately
    /// rendered without waiting for the next tick.
    ///
    /// Iterate-all (not dirty-only): newly-observed routers don't have
    /// dirty bits set, so the dirty-only `sync_routers` path would skip
    /// them. Eager population must touch every observed entry.
    pub fn sync_observed_routers(&mut self, universe: &Universe, segment_id: SegmentId) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        let Some(cache) = self.router_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        cache.sync_from_segment(&segment, slot_limit_registry, tick);
    }

    // === Storage Cache Operations ===

    /// Returns a reference to the storage cache for a segment.
    pub fn storage_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<StorageId, StorageCacheEntry>> {
        self.storage_caches.get(&segment_id)
    }

    /// Returns a mutable reference to the storage cache for a segment.
    pub fn storage_cache_mut(
        &mut self,
        segment_id: SegmentId,
    ) -> Option<&mut EntityCache<StorageId, StorageCacheEntry>> {
        self.storage_caches.get_mut(&segment_id)
    }

    /// Returns a mutable reference to the storage cache for a segment, creating
    /// an empty one if it doesn't exist.
    pub fn ensure_storage_cache(
        &mut self,
        segment_id: SegmentId,
    ) -> &mut EntityCache<StorageId, StorageCacheEntry> {
        self.storage_caches.entry(segment_id).or_default()
    }

    /// Returns the segment ids that have an existing storage cache.
    pub fn storage_cache_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.storage_caches.keys().copied()
    }

    /// Sets the observed storage ids for a segment (replaces current set).
    ///
    /// Eagerly drops cache entries for storages no longer in the observed set
    /// via `cleanup_stale()`. Same slot-reuse defense as `set_observed_stations`:
    /// `StorageId` is a tombstoned narrow index, and a leftover entry could be
    /// silently re-bound if the freed slot is reclaimed.
    pub fn set_observed_storages(&mut self, segment_id: SegmentId, ids: &[StorageId]) {
        if ids.is_empty() && !self.storage_caches.contains_key(&segment_id) {
            return;
        }
        let cache = self.storage_caches.entry(segment_id).or_default();
        cache.set_observed(ids);
        cache.cleanup_stale();
    }

    /// Adds a storage to the observation set for a segment.
    pub fn observe_storage(&mut self, segment_id: SegmentId, id: StorageId) {
        let cache = self.storage_caches.entry(segment_id).or_default();
        cache.observe(id);
    }

    /// Removes a storage from the observation set for a segment.
    ///
    /// Eagerly drops the cached entry to harden the slot-reuse defense — see
    /// `unobserve_station` for the rationale (same narrow tombstoned index
    /// shape).
    pub fn unobserve_storage(&mut self, segment_id: SegmentId, id: StorageId) {
        if let Some(cache) = self.storage_caches.get_mut(&segment_id) {
            cache.unobserve(id);
            cache.remove(id);
        }
    }

    /// Returns the observed storage ids for a segment, or `None` if the
    /// segment has no storage cache.
    pub fn observed_storages(&self, segment_id: SegmentId) -> Option<&[StorageId]> {
        self.storage_caches.get(&segment_id).map(|c| c.observed())
    }

    /// Cleans up stale entries from a segment's storage cache.
    pub fn cleanup_storage_cache(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.storage_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
    }

    /// Syncs only storages whose state changed this tick (per the segment's
    /// `dirty_storages_bitmap`). No-op for segments with no storage cache or
    /// no observed storages. Stale ids are pruned via the
    /// [`crate::SyncFromSegment`] trait dispatch on
    /// [`EntityCache::sync_dirty_from_segment`].
    ///
    /// Storage state changes are mutation- and execution-driven (slot
    /// pushes/pops on belt arrival, mode changes via mutation). Most ticks
    /// the dirty set is empty for any given observed storage, so this is
    /// O(dirty) rather than O(observed).
    pub fn sync_storages(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();
        let Some(cache) = self.storage_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        let dirty_bitmap = segment.dirty_storages_bitmap();
        for idx in dirty_bitmap.iter_set_bits() {
            let id = factory_types::StorageId::new(idx as u16);
            if cache.is_observed(id) {
                cache.mark_dirty(id);
            }
        }
        cache.sync_dirty_from_segment(segment, slot_limit_registry, tick);
    }

    /// Returns the number of segments with storage caches.
    pub fn storage_cache_count(&self) -> usize {
        self.storage_caches.len()
    }

    /// Syncs a single observed storage's cache entry from the authoritative
    /// segment state. Used after `observe_storage` so newly-observed storages
    /// get populated entries before the next tick.
    ///
    /// Mirrors [`Self::sync_single_active_power_buffer`]'s prune-on-`false` shape:
    /// if the storage is gone from the segment the just-created default
    /// entry is dropped from both `entries` and `observed` so renderers
    /// never see a phantom zero entry.
    pub fn sync_single_storage(
        &mut self,
        universe: &Universe,
        segment_id: SegmentId,
        storage_id: StorageId,
    ) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        if let Some(cache) = self.storage_cache_mut(segment_id)
            && cache.is_observed(storage_id)
        {
            let entry = cache.get_or_create(storage_id);
            if !entry.sync_from_segment(storage_id, &segment, slot_limit_registry, tick) {
                cache.remove(storage_id);
                cache.unobserve(storage_id);
            }
        }
    }

    /// Syncs every observed storage in `segment_id` from segment state.
    /// Used after `set_observed_storages` so the new set is immediately
    /// rendered without waiting for the next tick.
    ///
    /// Iterate-all (not dirty-only): newly-observed storages don't have
    /// dirty bits set, so the dirty-only `sync_storages` path would skip
    /// them. Eager population must touch every observed entry — same
    /// rationale as `sync_observed_routers`.
    pub fn sync_observed_storages(&mut self, universe: &Universe, segment_id: SegmentId) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        let Some(cache) = self.storage_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        cache.sync_from_segment(&segment, slot_limit_registry, tick);
    }

    // === Power Buffer Cache Operations (GH #191 P2a) ===

    /// Returns a reference to the power-buffer cache for a segment.
    pub fn power_buffer_cache(
        &self,
        segment_id: SegmentId,
    ) -> Option<&EntityCache<PowerBufferId, PowerBufferCacheEntry>> {
        self.power_buffer_caches.get(&segment_id)
    }

    /// Returns the segment ids that have an existing power-buffer cache.
    pub fn power_buffer_cache_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.power_buffer_caches.keys().copied()
    }

    /// Sets the observed power-buffer ids for a segment (replaces current
    /// set).
    ///
    /// Eagerly drops cache entries for buffers no longer in the observed set
    /// via `cleanup_stale()` — same slot-reuse defense as
    /// `set_observed_storages` (`PowerBufferId` is a tombstoned narrow
    /// index).
    pub fn set_observed_power_buffers(&mut self, segment_id: SegmentId, ids: &[PowerBufferId]) {
        if ids.is_empty() && !self.power_buffer_caches.contains_key(&segment_id) {
            return;
        }
        let cache = self.power_buffer_caches.entry(segment_id).or_default();
        cache.set_observed(ids);
        cache.cleanup_stale();
    }

    /// Adds a power buffer to the observation set for a segment.
    pub fn observe_power_buffer(&mut self, segment_id: SegmentId, id: PowerBufferId) {
        let cache = self.power_buffer_caches.entry(segment_id).or_default();
        cache.observe(id);
    }

    /// Removes a power buffer from the observation set for a segment.
    ///
    /// Eagerly drops the cached entry to harden the slot-reuse defense —
    /// same narrow tombstoned index shape as `unobserve_storage`.
    pub fn unobserve_power_buffer(&mut self, segment_id: SegmentId, id: PowerBufferId) {
        if let Some(cache) = self.power_buffer_caches.get_mut(&segment_id) {
            cache.unobserve(id);
            cache.remove(id);
        }
    }

    /// Returns the observed power-buffer ids for a segment, or `None` if the
    /// segment has no power-buffer cache.
    pub fn observed_power_buffers(&self, segment_id: SegmentId) -> Option<&[PowerBufferId]> {
        self.power_buffer_caches
            .get(&segment_id)
            .map(|c| c.observed())
    }

    /// Cleans up stale entries from a segment's power-buffer cache.
    pub fn cleanup_power_buffer_cache(&mut self, segment_id: SegmentId) {
        if let Some(cache) = self.power_buffer_caches.get_mut(&segment_id) {
            cache.cleanup_stale();
        }
    }

    /// Syncs every observed power buffer in `segment` from segment state —
    /// called every tick from `sync_entities` (an attached buffer charges
    /// each tick, so there is no dirty signal to narrow the walk; observed
    /// sets are expected to be small — the on-screen batteries). Stale ids
    /// are pruned via the [`crate::SyncFromSegment`] dispatch.
    pub fn sync_power_buffers(
        &mut self,
        segment: &Segment,
        slot_limit_registry: &SlotLimitConfigRegistry,
        tick: Ticks,
    ) {
        let segment_id = segment.id();
        let Some(cache) = self.power_buffer_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        cache.sync_from_segment(segment, slot_limit_registry, tick);
    }

    /// Syncs every observed power buffer in `segment_id` from segment state.
    /// Used after `set_observed_power_buffers` / `observe_power_buffer` so
    /// the new set is immediately rendered without waiting for the next
    /// tick; a buffer gone from the segment is pruned (no phantom zero
    /// entry).
    pub fn sync_observed_power_buffers(&mut self, universe: &Universe, segment_id: SegmentId) {
        let Some(segment_arc) = universe.segment(segment_id) else {
            return;
        };
        let segment = segment_arc.lock().expect("segment lock poisoned");
        let tick = segment.current_tick();
        let slot_limit_registry = universe.slot_limit_registry();
        let Some(cache) = self.power_buffer_caches.get_mut(&segment_id) else {
            return;
        };
        if cache.observed().is_empty() {
            return;
        }
        cache.sync_from_segment(&segment, slot_limit_registry, tick);
    }
}

/// Read-only view over the caches the overlay's value resolvers
/// need at submit time. Returned alongside `&mut OverlayService` from
/// [`ClientServices::split_overlay_mut`] so the prediction pass and
/// the queue-push pass can share one `&mut self.services` borrow.
///
/// Only the cache fields the overlay consumes are exposed; adding
/// new domains means adding fields here.
pub(crate) struct OverlayCacheView<'a> {
    pub(crate) storage_caches: &'a HashMap<SegmentId, EntityCache<StorageId, StorageCacheEntry>>,
    pub(crate) factory_buffer_state_caches:
        &'a HashMap<SegmentId, EntityCache<FactoryId, FactoryBufferStateCacheEntry>>,
    pub(crate) station_caches: &'a HashMap<SegmentId, EntityCache<StationId, StationCacheEntry>>,
}

impl<'a> OverlayCacheView<'a> {
    /// Returns the cached `ObservedStorageState` for `(segment, storage)`,
    /// or `None` if the storage isn't observed.
    pub(crate) fn observed_storage(
        &self,
        segment: SegmentId,
        storage: StorageId,
    ) -> Option<&factory_core::logistics::ObservedStorageState> {
        let cache = self.storage_caches.get(&segment)?;
        cache.get(storage).map(|entry| entry.info())
    }

    /// Returns the cached [`FactoryBufferStateCacheEntry`] for
    /// `(segment, factory)`, or `None` if the factory isn't observed.
    /// Used by `predict_factory_buffer_push` /
    /// `predict_factory_buffer_pull` overlay resolvers to look up the
    /// cached per-port `BufferSlotInfo`.
    pub(crate) fn observed_factory_buffer(
        &self,
        segment: SegmentId,
        factory: FactoryId,
    ) -> Option<&FactoryBufferStateCacheEntry> {
        let cache = self.factory_buffer_state_caches.get(&segment)?;
        cache.get(factory)
    }

    /// Returns the cached [`StationCacheEntry`] for `(segment, station)`,
    /// or `None` if the station isn't observed. Used by
    /// `predict_station_slot_add_items` / `predict_station_slot_remove_items`
    /// to look up the cached per-slot item count.
    pub(crate) fn observed_station(
        &self,
        segment: SegmentId,
        station: StationId,
    ) -> Option<&StationCacheEntry> {
        let cache = self.station_caches.get(&segment)?;
        cache.get(station)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_services_are_empty() {
        let services = ClientServices::new();
        assert_eq!(services.factory_cache_count(), 0);
        assert_eq!(services.belt_cache_count(), 0);
    }

    #[test]
    fn ensure_factory_cache_creates_on_demand() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId::new(42, 0);

        assert!(services.factory_cache(segment_id).is_none());

        let _cache = services.ensure_factory_cache(segment_id);
        assert!(services.factory_cache(segment_id).is_some());
        assert_eq!(services.factory_cache_count(), 1);
    }

    #[test]
    fn ensure_belt_cache_creates_on_demand() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId::new(42, 0);

        assert!(services.belt_cache(segment_id).is_none());

        let _cache = services.ensure_belt_cache(segment_id);
        assert!(services.belt_cache(segment_id).is_some());
        assert_eq!(services.belt_cache_count(), 1);
    }

    #[test]
    fn remove_segment_clears_both_caches() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId::new(42, 0);

        services.ensure_factory_cache(segment_id);
        services.ensure_belt_cache(segment_id);
        assert_eq!(services.factory_cache_count(), 1);
        assert_eq!(services.belt_cache_count(), 1);

        services.remove_segment(segment_id);
        assert_eq!(services.factory_cache_count(), 0);
        assert_eq!(services.belt_cache_count(), 0);
    }

    #[test]
    fn set_observed_factories_creates_cache() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId::new(0, 0);
        let factory_id = FactoryId::new(0);

        services.set_observed_factories(segment_id, &[factory_id]);

        let cache = services.factory_cache(segment_id).unwrap();
        assert!(cache.is_observed(factory_id));
    }

    #[test]
    fn observe_unobserve_factory() {
        let mut services = ClientServices::new();
        let segment_id = SegmentId::new(0, 0);
        let factory_id = FactoryId::new(1);

        services.observe_factory(segment_id, factory_id);
        assert!(
            services
                .factory_cache(segment_id)
                .unwrap()
                .is_observed(factory_id)
        );

        services.unobserve_factory(segment_id, factory_id);
        assert!(
            !services
                .factory_cache(segment_id)
                .unwrap()
                .is_observed(factory_id)
        );
    }
}
