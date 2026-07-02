//! Client-tier world facades.
//!
//! This module composes the core [`WorldRef`]/[`WorldMut`] facades from
//! `factory-core` with the client's [`ClientServices`] for cache reads and
//! automatic cache invalidation on mutations, and exposes a separate
//! [`ObservationRef`]/[`ObservationMut`] pair for the renderer-driven
//! observation surface.
//!
//! Entry points live on [`crate::NetworkedClient`]:
//! - `world(id)` / `world_mut(id)` → [`ClientWorldRef`] / [`ClientWorldMut`]
//! - `observation(id)` / `observation_mut(id)` → [`ObservationRef`] /
//!   [`ObservationMut`]
//!
//! Observation is deliberately split from mutation: a player pressing "build
//! factory" flows through `ClientWorldMut`; camera-driven visibility flows
//! through `ObservationMut`. Cache invalidation triggered by mutations is
//! handled inside `ClientWorldMut` as an internal side-effect; the
//! user-visible observation API has no mutation surface.

use factory_core::fluid::{
    FluidConnectionMutationResult, FluidDisconnectionMutationResult, FluidFlushResult,
    FluidNetworkError, FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
use factory_core::production::{BufferSlotInfo, FactoryBufferPort};
use factory_core::world::mutation::{CommitFailures, CommitResult, SegmentMutationBatch};
use factory_core::world::segment::Segment;
use factory_core::world::{AddSegmentError, Universe, WorldMut, WorldRef};
use factory_types::{
    ActivePowerBufferId, BeltId, BeltRef, FactoryFluidPort, FactoryId, FactoryRef, FluidNetworkRef,
    FluidNodeId, FluidNodeRef, FluidRate, FluidTankId, FluidTankRef, FluidVolume,
    PassiveFluidSourceId, PowerBufferId, PowerBufferRef, RouterId, RouterRef, SegmentId, StationId,
    StationRef, StorageId, StorageRef, WorldId,
};

use std::collections::HashMap;

use crate::active_power_buffer_cache::ActivePowerBufferCacheEntry;
use crate::belt_cache::LocalBeltCache;
use crate::entity_cache::EntityCache;
use crate::factory_buffer_state_cache::FactoryBufferStateCacheEntry;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::fluid_network_cache::FluidNetworkPoolCache;
use crate::services::ClientServices;
use crate::world_mutations::{ClientRequestBookkeeping, WorldMutator};

// =============================================================================
// ClientWorldRef — immutable client-side world view.
// =============================================================================

/// Immutable client-side view of a world: core [`WorldRef`] queries composed
/// with cache-level reads from [`ClientServices`].
///
/// Core-tier read methods (factory status, power queries, fluid reads, etc.)
/// are reachable transparently via [`std::ops::Deref`] onto [`WorldRef`].
/// Segment-keyed cache accessors (`factory_cache`, `belt_cache`,
/// `fluid_buffer_cache`) are exposed as inherent methods.
///
/// Observation bitmaps live on [`ObservationRef`]; this facade does not expose
/// them to keep the mutation / observation split visible in types.
pub struct ClientWorldRef<'a> {
    core: WorldRef<'a>,
    services: &'a ClientServices,
}

impl<'a> ClientWorldRef<'a> {
    pub(crate) fn new(core: WorldRef<'a>, services: &'a ClientServices) -> Self {
        Self { core, services }
    }

    /// Returns the underlying core-tier read facade.
    pub fn core(&self) -> &WorldRef<'a> {
        &self.core
    }

    /// Returns the factory render cache for `segment`, or `None` if no cache
    /// exists or the segment doesn't belong to this world.
    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        if !self.core.contains_segment(segment) {
            return None;
        }
        self.services.factory_cache(segment)
    }

    /// Returns the belt render cache for `segment`, or `None` if no cache
    /// exists or the segment doesn't belong to this world.
    pub fn belt_cache(&self, segment: SegmentId) -> Option<&LocalBeltCache> {
        if !self.core.contains_segment(segment) {
            return None;
        }
        self.services.belt_cache(segment)
    }

    /// Returns the fluid buffer render cache for `segment`, or `None` if no
    /// cache exists or the segment doesn't belong to this world.
    pub fn fluid_buffer_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FluidBufferCacheEntry>> {
        if !self.core.contains_segment(segment) {
            return None;
        }
        self.services.fluid_buffer_cache(segment)
    }

    /// Returns the factory item-buffer state cache for `segment`, or
    /// `None` if no cache exists or the segment doesn't belong to this
    /// world. Holds per-port [`BufferSlotInfo`]
    /// for observed factories — render-overlay prediction reads here
    /// for `factory_buffer_push` / `factory_buffer_pull` overflow
    /// computation against cached state alone (no segment lock needed).
    pub fn factory_buffer_state_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryBufferStateCacheEntry>> {
        if !self.core.contains_segment(segment) {
            return None;
        }
        self.services.factory_buffer_state_cache(segment)
    }

    /// Returns `(input_count, output_count)` for a factory's connection-buffer
    /// ports. Uses the cached buffer-id mapping when populated
    /// (via `ObservationMut::observe_factory` /
    /// `ObservationMut::set_observed_factories`); otherwise falls back to a
    /// segment lock. Returns `None` if the factory's segment doesn't belong
    /// to this world.
    pub fn factory_buffer_port_count(&self, factory: FactoryRef) -> Option<(usize, usize)> {
        if !self.core.contains_segment(factory.segment) {
            return None;
        }
        if let Some(cache) = self.services.buffer_cache(factory.segment)
            && let Some(cached) = cache.get(factory.local)
        {
            return Some((cached.inputs.len(), cached.outputs.len()));
        }
        let info = self.core.factory_buffer_info(factory)?;
        Some((info.inputs.len(), info.outputs.len()))
    }

    /// Resolves a [`FactoryBufferPort`] to raw buffer info for a single port.
    ///
    /// Uses the cached buffer-id mapping when populated, resolving only the
    /// requested buffer instead of building the full [`FactoryBufferInfo`](factory_core::production::FactoryBufferInfo).
    /// Returns `None` if the factory doesn't exist, the port index is out of
    /// range, or the factory's segment doesn't belong to this world.
    pub fn factory_buffer_slot_info(
        &self,
        factory: FactoryRef,
        port: FactoryBufferPort,
    ) -> Option<BufferSlotInfo> {
        if !self.core.contains_segment(factory.segment) {
            return None;
        }
        if let Some(cache) = self.services.buffer_cache(factory.segment)
            && let Some(cached) = cache.get(factory.local)
        {
            let buffer_id = match port {
                FactoryBufferPort::Input(idx) => *cached.inputs.get(idx)?,
                FactoryBufferPort::Output(idx) => *cached.outputs.get(idx)?,
            };
            let arc = self.core.segment(factory.segment)?;
            let seg = arc.lock().expect("segment lock poisoned");
            return seg.buffer_slot_info(buffer_id, self.core.universe().slot_limit_registry());
        }
        let info = self.core.factory_buffer_info(factory)?;
        match port {
            FactoryBufferPort::Input(idx) => info.inputs.into_iter().nth(idx),
            FactoryBufferPort::Output(idx) => info.outputs.into_iter().nth(idx),
        }
    }
}

impl<'a> std::ops::Deref for ClientWorldRef<'a> {
    type Target = WorldRef<'a>;
    fn deref(&self) -> &WorldRef<'a> {
        &self.core
    }
}

// =============================================================================
// ClientWorldMut — mutable client-side world view with cache sync.
// =============================================================================

/// Mutable client-side view of a world. Wraps the core [`WorldMut`] and a
/// mutable borrow of [`ClientServices`] so mutations that change observable
/// state (power connections, segment removals, APB drains, …) can invalidate
/// or resync render caches in the same call.
///
/// Every core mutation is exposed as an explicit inherent method rather than
/// through `DerefMut`, so adding a cache-sync requirement to a core method
/// forces a matching change here at compile time.
///
/// **AwaitingResync contract.** The wire-submission path
/// ([`Self::mutations`]) is gated against `awaiting_resync` and returns
/// [`crate::WorldMutationError::AwaitingResync`] for player-input
/// methods. The direct-mutation methods on this facade
/// (`add_segment`, `remove_segment`, fluid ops, …) bypass the wire
/// and so don't surface a structured error; they `debug_assert!` on
/// `awaiting_resync` to catch misuse in development. Listen-host
/// embedders never set `awaiting_resync = true` (the local client
/// short-circuits the resync stream entirely), so the assert is
/// harmless there.
pub struct ClientWorldMut<'a> {
    core: WorldMut<'a>,
    services: &'a mut ClientServices,
    requests: &'a mut ClientRequestBookkeeping,
    /// The paired spatial driver, threaded
    /// alongside `core` so [`Self::commit_segment_batch`] can route
    /// through [`factory_drone::SpatialSim::commit_segment_batch_paired`]
    /// (the canonical station-aware commit).
    spatial: &'a mut factory_drone::SpatialSim,
    /// Snapshot of `SimState.awaiting_resync` at the
    /// `world_mut()` entry point. Forwarded to [`WorldMutator`] so
    /// player-input gates can fire without a fresh `SimState`
    /// reborrow.
    awaiting_resync: bool,
}

impl<'a> ClientWorldMut<'a> {
    pub(crate) fn new(
        core: WorldMut<'a>,
        services: &'a mut ClientServices,
        requests: &'a mut ClientRequestBookkeeping,
        spatial: &'a mut factory_drone::SpatialSim,
        awaiting_resync: bool,
    ) -> Self {
        Self {
            core,
            services,
            requests,
            spatial,
            awaiting_resync,
        }
    }

    /// Returns this world's ID.
    pub fn id(&self) -> WorldId {
        self.core.id()
    }

    /// Reborrow as a read-only [`ClientWorldRef`].
    ///
    /// Named `view` rather than `as_ref` to avoid silently shadowing
    /// [`std::convert::AsRef`].
    pub fn view(&self) -> ClientWorldRef<'_> {
        ClientWorldRef::new(self.core.view(), self.services)
    }

    /// World-scoped wire-submission sub-view for both segment mutations and
    /// power-topology requests. The returned facade holds reborrows of the
    /// request-bookkeeping fields, the render-overlay service, and a
    /// read-only view of the caches the overlay's value resolvers need
    /// at submit time, so `ClientWorldMut` remains usable between
    /// sub-view calls.
    pub fn mutations(&mut self) -> WorldMutator<'_> {
        let world_id = self.core.id();
        let (registries, cache_view) = self.services.split_overlay_mut();
        WorldMutator::new(
            world_id,
            self.core.universe(),
            self.requests,
            registries,
            cache_view,
            self.awaiting_resync,
        )
    }

    /// Debug-mode guard fired by every direct-mutation method on this
    /// facade. Bypassing the wire path during resync would corrupt
    /// state that the bundle is about to REPLACE; the assert catches
    /// misuse in dev/test. Listen-host never trips this (the local
    /// client short-circuits the resync stream).
    #[inline]
    fn assert_not_resyncing(&self, method: &'static str) {
        debug_assert!(
            !self.awaiting_resync,
            "ClientWorldMut::{} called during AwaitingResync — \
             direct mutations bypass the wire-path gate and corrupt state that \
             the upcoming WorldSnapshotBundle will REPLACE. \
             Use `mutations().request_*` for player input.",
            method
        );
    }

    // -------------------------------------------------------------------------
    // Segment lifecycle.
    // -------------------------------------------------------------------------

    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        self.assert_not_resyncing("add_segment");
        self.core.add_segment(segment)
    }

    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.assert_not_resyncing("insert_segment");
        self.core.insert_segment(id, segment)
    }

    /// Removes a segment from this world and clears its render caches.
    ///
    /// Returns `false` if the segment does not belong to this world.
    pub fn remove_segment(&mut self, segment: SegmentId) -> bool {
        self.assert_not_resyncing("remove_segment");
        // World-scoped, exactly like `WorldMut::remove_segment`: a segment that
        // isn't in this world is a no-op returning `false`. Gate the drone-state
        // cleanup on the same membership check so it only ever touches a segment
        // we actually remove — `self.core.universe()` spans every world, so an
        // unguarded cleanup would scrub the drone state of a same-id-resolving
        // segment in *another* world without removing it.
        if !self.core.contains_segment(segment) {
            return false;
        }
        // Clean the paired drone network for this segment's stations
        // BEFORE the core remove (the cleanup reads core station arrays + the
        // spatial `station_index`), matching the per-station removal seam. The
        // helper branches by sim mode: on a client mirror it runs the
        // bookkeeping-only scrub (drone-network maps + the replicated
        // per-segment caches), and on an authoritative sim (the
        // listen-host, which funnels through here, and a standalone
        // authoritative client) it additionally runs the station cascade
        // (flight cleanup), closing the wholesale-removal leak. `core` and
        // `spatial` are disjoint fields, so the borrows do not conflict.
        self.spatial
            .cleanup_drone_state_for_removed_segment(self.core.universe(), segment);
        let removed = self.core.remove_segment(segment);
        if removed {
            self.services.remove_segment(segment);
        }
        removed
    }

    /// Applies an owned [`SegmentMutationBatch`] built outside any
    /// segment lock, then runs the post-commit cache-invalidation pump.
    /// Mirrors [`ClientView::commit_segment_batch`] with an extra
    /// cross-world guard against passing a segment that doesn't
    /// belong to this world.
    ///
    /// Returns `None` if the segment does not belong to this world.
    ///
    /// [`ClientView::commit_segment_batch`]: crate::ClientView::commit_segment_batch
    /// [`SegmentMutationBatch`]: factory_core::world::mutation::SegmentMutationBatch
    #[allow(clippy::result_large_err)]
    pub fn commit_segment_batch(
        &mut self,
        segment: SegmentId,
        batch: SegmentMutationBatch,
    ) -> Option<Result<CommitResult, CommitFailures>> {
        self.assert_not_resyncing("commit_segment_batch");
        // Cross-world guard (mirrors `WorldMut::commit_segment_batch`):
        // `SpatialSim::commit_segment_batch_paired` only checks
        // universe membership, so a segment in a *different* world of
        // the same universe would otherwise commit through this
        // per-world facade. Reject it here to keep the documented
        // "Returns `None` if the segment does not belong to this
        // world" contract.
        if !self.core.view().contains_segment(segment) {
            return None;
        }
        let result =
            self.spatial
                .commit_segment_batch_paired(self.core.universe_mut(), segment, batch);
        self.pump_cache_for_commit(segment, &result);
        result
    }

    /// Cache-pump for [`Self::commit_segment_batch`]. Even on `None`/empty
    /// results it is safe to call (no-op short-circuit); the pump only
    /// runs when the universe-side commit produced a `CommitResult`.
    fn pump_cache_for_commit(
        &mut self,
        segment: SegmentId,
        result: &Option<Result<CommitResult, CommitFailures>>,
    ) {
        if result.is_some() {
            crate::mutation_pump::apply_commit_cache_effects_impl(
                self.core.universe_mut(),
                self.spatial,
                self.services,
                segment,
            );
        }
    }

    // -------------------------------------------------------------------------
    // Power mutations are intentionally absent from the client tier —
    // game clients submit via `mutations().request_power_topology(...)`
    // (server-authoritative), and listen-host goes through the core
    // `WorldMut` facade directly (see `PowerTopologyOp`).
    // -------------------------------------------------------------------------

    // -------------------------------------------------------------------------
    // Fluid mutations. `remove_fluid_node` and the connect/disconnect family
    // report affected factories that need a render-cache resync.
    // -------------------------------------------------------------------------

    pub fn flush_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        self.assert_not_resyncing("flush_fluid_network");
        self.core.flush_fluid_network(network)
    }

    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        self.assert_not_resyncing("add_fluid_node");
        self.core.add_fluid_node(segment_id)
    }

    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        self.assert_not_resyncing("remove_fluid_node");
        let result = self.core.remove_fluid_node(node)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.assert_not_resyncing("connect_fluid_nodes");
        let result = self.core.connect_fluid_nodes(a, b)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn disconnect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
        self.assert_not_resyncing("disconnect_fluid_nodes");
        let result = self.core.disconnect_fluid_nodes(a, b)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        self.assert_not_resyncing("add_tank");
        self.core.add_tank(node, capacity)
    }

    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        self.assert_not_resyncing("remove_tank");
        let result = self.core.remove_tank(segment_id, tank_id)?;
        // Drop the tank ref from observation — `FluidTankId` slots are
        // tombstoned and reused, so a stale ref would silently observe
        // the next tank allocated at this slot. The direct
        // `Universe::remove_tank` path bypasses the segment's
        // `cache_tracking.tank_removed` walk in `apply_dirty_caches`,
        // so we handle the cleanup here.
        let world_id = self.core.id();
        self.services
            .unobserve_fluid_tank(world_id, FluidTankRef::new(segment_id, tank_id));
        Ok(result)
    }

    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        self.assert_not_resyncing("add_passive_fluid_source");
        self.core.add_passive_fluid_source(segment_id, rate)
    }

    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        self.assert_not_resyncing("remove_passive_fluid_source");
        self.core.remove_passive_fluid_source(segment_id, source_id)
    }

    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        self.assert_not_resyncing("attach_passive_fluid_source");
        self.core
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        self.assert_not_resyncing("detach_passive_fluid_source");
        self.core.detach_passive_fluid_source(segment_id, source_id)
    }

    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.assert_not_resyncing("connect_fluid_input");
        let result = self
            .core
            .connect_fluid_input(factory, input_index, junction)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn disconnect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        self.assert_not_resyncing("disconnect_fluid_input");
        let result = self.core.disconnect_fluid_input(factory, input_index)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.assert_not_resyncing("connect_fluid_output");
        let result = self
            .core
            .connect_fluid_output(factory, output_index, junction)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn disconnect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        self.assert_not_resyncing("disconnect_fluid_output");
        let result = self.core.disconnect_fluid_output(factory, output_index)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn connect_factory_fluid_ports(
        &mut self,
        port_a: FactoryFluidPort,
        port_b: FactoryFluidPort,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        self.assert_not_resyncing("connect_factory_fluid_ports");
        let result = self.core.connect_factory_fluid_ports(port_a, port_b)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    // -------------------------------------------------------------------------
    // Storage mutations.
    // -------------------------------------------------------------------------

    // There are deliberately no storage write op shims (set_slot,
    // take_slot, move_stack, split_stack, push_stacks) — callers route
    // through `request_segment` (overlay-tracked, with predictions)
    // or `commit_segment_batch` (in-process, owned batch).
}

// Reads on `ClientWorldMut` are reached via `as_ref()` which yields a
// `ClientWorldRef<'_>` (which in turn derefs to `WorldRef<'_>` for core
// reads). No explicit read forwarders needed on the mutation facade.

// =============================================================================
// ObservationSet — declarative per-world observation set.
// =============================================================================

/// Declarative snapshot of "the entities this frame's renderer is looking at".
///
/// Pass an [`ObservationSet`] into [`ObservationMut::set_observation`] each
/// frame and the library diffs against the per-world observation state, adding
/// caches for newly-visible entities and dropping those that fell out of view.
/// [`ObservationMut::extend_observation`] is additive (observes everything in
/// the set; never removes). [`ObservationMut::clear_observation`] drops the
/// full observation state.
///
/// Kind coverage today: **factories** (per-segment observation caches),
/// **belts** (per-segment observed list gates sync + bounds cache growth),
/// **active power buffers** (per-world caches), **fluid tanks** (per-world
/// caches keyed by tank-resolved network), **stations** (per-segment
/// observation caches), **routers** (per-segment observation caches), and
/// **storages** (per-segment observation caches), and **segment power
/// buffers** (per-segment observation caches, GH #191). Fluid nodes have no
/// observation cache yet. The struct is `#[non_exhaustive]` so adding new
/// kinds is backwards compatible — construct via `new()` /
/// `with_factories()` / `with_belts()` / `with_stations()` /
/// `with_routers()` / `with_storages()` / field updates on a mutable
/// `ObservationSet`.
///
/// Cross-world refs (factory refs whose segment belongs to a different world)
/// are silently skipped by the facade, matching the convention documented on
/// the `ObservationMut` type.
///
/// Active power buffer ids are world-scoped through the enclosing
/// [`ObservationMut`]'s `world_id`, not carried on the id itself.
#[non_exhaustive]
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ObservationSet {
    /// Factories to observe this frame. Refs whose segments belong to a
    /// different world are skipped silently.
    pub factories: Vec<FactoryRef>,
    /// Belts to observe this frame. Refs whose segments belong to a different
    /// world are skipped silently. Belt sync is gated on observation — belts
    /// in segments with an empty observed list are not cached at all.
    pub belts: Vec<BeltRef>,
    /// Active power buffers to observe this frame. Scoped to the
    /// [`ObservationMut`]'s world.
    pub active_power_buffers: Vec<ActivePowerBufferId>,
    /// Fluid tanks to observe this frame. Observation is stored verbatim
    /// (not pre-resolved to a fluid network) so pipe splits/merges that
    /// reassign a tank's network don't strand the observation — the tank
    /// → network lookup happens on each sync tick. Cache entries are
    /// keyed by network, so sibling tanks on the same network share one
    /// entry.
    pub fluid_tanks: Vec<FluidTankRef>,
    /// Stations to observe this frame. Refs whose segments belong to a
    /// different world are skipped silently. Station sync is gated on
    /// observation — segments with an empty observed list are not cached
    /// at all.
    pub stations: Vec<StationRef>,
    /// Routers to observe this frame. Refs whose segments belong to a
    /// different world are skipped silently. Router sync is gated on
    /// observation — segments with an empty observed list are not cached
    /// at all.
    pub routers: Vec<RouterRef>,
    /// Storages to observe this frame. Refs whose segments belong to a
    /// different world are skipped silently. Storage sync is gated on
    /// observation — segments with an empty observed list are not cached
    /// at all.
    pub storages: Vec<StorageRef>,
    /// Segment power buffers to observe this frame (GH #191 P2a — a combat
    /// battery's charge bar). Refs whose segments belong to a different
    /// world are skipped silently. Sync is gated on observation — segments
    /// with an empty observed list are not cached at all.
    pub power_buffers: Vec<PowerBufferRef>,
}

impl ObservationSet {
    /// Creates an empty observation set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a set containing only the given factories.
    pub fn with_factories(factories: Vec<FactoryRef>) -> Self {
        Self {
            factories,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given belts.
    pub fn with_belts(belts: Vec<BeltRef>) -> Self {
        Self {
            belts,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given active power buffers.
    pub fn with_active_power_buffers(active_power_buffers: Vec<ActivePowerBufferId>) -> Self {
        Self {
            active_power_buffers,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given fluid tanks.
    pub fn with_fluid_tanks(fluid_tanks: Vec<FluidTankRef>) -> Self {
        Self {
            fluid_tanks,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given stations.
    pub fn with_stations(stations: Vec<StationRef>) -> Self {
        Self {
            stations,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given routers.
    pub fn with_routers(routers: Vec<RouterRef>) -> Self {
        Self {
            routers,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given storages.
    pub fn with_storages(storages: Vec<StorageRef>) -> Self {
        Self {
            storages,
            ..Self::default()
        }
    }

    /// Creates a set containing only the given segment power buffers.
    pub fn with_power_buffers(power_buffers: Vec<PowerBufferRef>) -> Self {
        Self {
            power_buffers,
            ..Self::default()
        }
    }

    /// Clears all entries.
    pub fn clear(&mut self) {
        self.factories.clear();
        self.belts.clear();
        self.active_power_buffers.clear();
        self.fluid_tanks.clear();
        self.stations.clear();
        self.routers.clear();
        self.storages.clear();
        self.power_buffers.clear();
    }

    /// Returns `true` if every kind in the set is empty.
    pub fn is_empty(&self) -> bool {
        self.factories.is_empty()
            && self.belts.is_empty()
            && self.active_power_buffers.is_empty()
            && self.fluid_tanks.is_empty()
            && self.stations.is_empty()
            && self.routers.is_empty()
            && self.storages.is_empty()
            && self.power_buffers.is_empty()
    }
}

// =============================================================================
// ObservationRef / ObservationMut — world-scoped observation facade.
// =============================================================================

/// World-scoped observation reads. Surfaces the set of observed factories and
/// segment-keyed cache accessors so render code can iterate the currently
/// visible set without going through the mutation facade.
///
/// Every segment-keyed accessor validates that `segment` belongs to this
/// world via [`Universe::world_for_segment`]. Cross-world segments return
/// `None`.
pub struct ObservationRef<'a> {
    services: &'a ClientServices,
    universe: &'a Universe,
    world_id: WorldId,
}

impl<'a> ObservationRef<'a> {
    pub(crate) fn new(
        services: &'a ClientServices,
        universe: &'a Universe,
        world_id: WorldId,
    ) -> Self {
        Self {
            services,
            universe,
            world_id,
        }
    }

    pub fn id(&self) -> WorldId {
        self.world_id
    }

    fn contains_segment(&self, segment: SegmentId) -> bool {
        self.universe.world_for_segment(segment) == Some(self.world_id)
    }

    /// Returns the list of observed factory ids for a segment, or `None` if
    /// no factory cache has been created for that segment yet, or the segment
    /// doesn't belong to this world.
    pub fn observed_factories(&self, segment: SegmentId) -> Option<&[FactoryId]> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.observed_factories(segment)
    }

    /// Returns the sorted list of observed belt ids for a segment, or `None`
    /// if no belts are observed in that segment or the segment doesn't belong
    /// to this world.
    pub fn observed_belts(&self, segment: SegmentId) -> Option<&[BeltId]> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.observed_belts(segment)
    }

    pub fn factory_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FactoryCacheEntry>> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.factory_cache(segment)
    }

    pub fn belt_cache(&self, segment: SegmentId) -> Option<&LocalBeltCache> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.belt_cache(segment)
    }

    pub fn fluid_buffer_cache(
        &self,
        segment: SegmentId,
    ) -> Option<&EntityCache<FactoryId, FluidBufferCacheEntry>> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.fluid_buffer_cache(segment)
    }

    /// Returns the active power buffer cache for this world, or `None` if no
    /// APB has been observed in this world yet (the cache is created lazily).
    pub fn active_power_buffer_cache(
        &self,
    ) -> Option<&EntityCache<ActivePowerBufferId, ActivePowerBufferCacheEntry>> {
        self.services.active_power_buffer_cache(self.world_id)
    }

    /// Returns the list of observed active power buffer ids for this world,
    /// or `None` if no APB cache has been created for this world yet.
    pub fn observed_active_power_buffers(&self) -> Option<&[ActivePowerBufferId]> {
        self.services
            .active_power_buffer_cache(self.world_id)
            .map(|c| c.observed())
    }

    /// Returns the fluid network pool cache for this world, or `None` if no
    /// tank has been observed in this world yet.
    pub fn fluid_network_pool_cache(&self) -> Option<&FluidNetworkPoolCache> {
        self.services.fluid_network_pool_cache(self.world_id)
    }

    /// Returns the list of observed fluid tank refs for this world, or
    /// `None` if no tank cache has been created for this world yet.
    pub fn observed_fluid_tanks(&self) -> Option<&[FluidTankRef]> {
        self.services.observed_fluid_tanks(self.world_id)
    }
}

/// World-scoped observation setters. Immediately syncs the observed caches
/// from current universe state so newly-observed factories without pending
/// wakeups still have populated entries.
///
/// Every segment-keyed method validates that `segment` belongs to this world.
/// Cross-world segments are silently ignored on mutators (unknown
/// segments are a no-op) and return `None` from `*_mut` accessors.
pub struct ObservationMut<'a> {
    services: &'a mut ClientServices,
    universe: &'a mut Universe,
    /// The paired spatial driver, threaded
    /// alongside `universe` so station-observation syncs can join the
    /// spatial-owned `coordinates` / `network_id`.
    spatial: &'a factory_drone::SpatialSim,
    world_id: WorldId,
}

impl<'a> ObservationMut<'a> {
    pub(crate) fn new(
        services: &'a mut ClientServices,
        universe: &'a mut Universe,
        spatial: &'a factory_drone::SpatialSim,
        world_id: WorldId,
    ) -> Self {
        Self {
            services,
            universe,
            spatial,
            world_id,
        }
    }

    /// Public constructor used by sibling concurrent wrappers in other
    /// crates (`factory-host::concurrent::ConcurrentListenHost::with_observation`)
    /// so they can build an `ObservationMut` from the disjoint borrows
    /// they project out of their lock guards. Not for general use —
    /// prefer `client.observation_mut(world)`.
    #[doc(hidden)]
    pub fn from_parts(
        services: &'a mut ClientServices,
        universe: &'a mut Universe,
        spatial: &'a factory_drone::SpatialSim,
        world_id: WorldId,
    ) -> Self {
        Self::new(services, universe, spatial, world_id)
    }

    pub fn id(&self) -> WorldId {
        self.world_id
    }

    fn contains_segment(&self, segment: SegmentId) -> bool {
        self.universe.world_for_segment(segment) == Some(self.world_id)
    }

    /// Reborrow as a read-only observation facade.
    ///
    /// Named `view` rather than `as_ref` to avoid silently shadowing
    /// [`std::convert::AsRef`].
    pub fn view(&self) -> ObservationRef<'_> {
        ObservationRef::new(self.services, self.universe, self.world_id)
    }

    /// Replaces the observed-factory set for `segment` and immediately syncs
    /// cache entries for the new set. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn set_observed_factories(&mut self, segment: SegmentId, ids: &[FactoryId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_factories(segment, ids);
        self.services
            .sync_observed_factories(self.universe, segment);
    }

    /// Adds a single factory to the observation set and immediately syncs its
    /// cache entry from segment state. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn observe_factory(&mut self, segment: SegmentId, id: FactoryId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_factory(segment, id);
        self.services
            .sync_single_factory(self.universe, segment, id);
    }

    /// Removes a factory from the observation set and drops its buffer cache
    /// entry. Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_factory(&mut self, segment: SegmentId, id: FactoryId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_factory(segment, id);
        self.services.invalidate_factory_buffer_cache(segment, id);
    }

    /// Cleans up stale cache entries for `segment`. Call periodically, not
    /// every frame. Silently no-ops if the segment doesn't belong to this
    /// world.
    pub fn cleanup_factory_cache(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.cleanup_factory_cache(segment);
    }

    // -------------------------------------------------------------------------
    // Belt observation (per-segment).
    //
    // Belts sync via the segment's execution bitmap, but the per-tick sync path
    // (`ClientServices::sync_entities`) intersects the bitmap with the observed
    // set — segments with no observed belts skip the belt path entirely. This
    // bounds cache growth to belts the renderer watches.
    //
    // To preserve the "every belt in a loaded segment is cached
    // automatically" default, call [`observe_segment_belts`] once at
    // segment-load time.
    // -------------------------------------------------------------------------

    /// Replaces the observed-belt set for `segment`. Dropped belts have their
    /// cache entries removed immediately. Silently no-ops if the segment
    /// doesn't belong to this world.
    pub fn set_observed_belts(&mut self, segment: SegmentId, ids: &[BeltId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_belts(segment, ids);
    }

    /// Adds a single belt to the observation set. Silently no-ops if the
    /// segment doesn't belong to this world.
    pub fn observe_belt(&mut self, segment: SegmentId, id: BeltId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_belt(segment, id);
    }

    /// Removes a belt from the observation set and drops its cache entry.
    /// Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_belt(&mut self, segment: SegmentId, id: BeltId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_belt(segment, id);
    }

    /// Observes every currently-alive belt in `segment`.
    ///
    /// Preserves the "all belts in a loaded segment stay cached for
    /// free" default — call once at segment-load time if the renderer
    /// wants whole-segment smooth belts. Uses [`Segment::alive_belts`]
    /// to enumerate correctly across tombstones (so deleted belt slots
    /// are skipped and high-indexed alive slots aren't missed).
    ///
    /// Silently no-ops if the segment doesn't belong to this world.
    pub fn observe_segment_belts(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        let Some(segment_arc) = self.universe.segment(segment) else {
            return;
        };
        let seg = segment_arc.lock().expect("segment lock poisoned");
        let ids: Vec<BeltId> = seg.alive_belts().map(|(id, _)| id).collect();
        drop(seg);
        self.services.set_observed_belts(segment, &ids);
    }

    pub fn factory_cache_mut(
        &mut self,
        segment: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FactoryCacheEntry>> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.factory_cache_mut(segment)
    }

    pub fn belt_cache_mut(&mut self, segment: SegmentId) -> Option<&mut LocalBeltCache> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.belt_cache_mut(segment)
    }

    pub fn fluid_buffer_cache_mut(
        &mut self,
        segment: SegmentId,
    ) -> Option<&mut EntityCache<FactoryId, FluidBufferCacheEntry>> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.services.fluid_buffer_cache_mut(segment)
    }

    // -------------------------------------------------------------------------
    // Station observation (per-segment).
    //
    // Stations are segment-local. Synced via `cache_tracking.station_dirty`
    // during `sync_entities` — `execute_station_slot` over-marks every
    // visited station so an executing slot's energy/slot state stays fresh,
    // while idle observed stations skip the resync.
    // -------------------------------------------------------------------------

    /// Replaces the observed-station set for `segment` and immediately syncs
    /// cache entries for the new set. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn set_observed_stations(&mut self, segment: SegmentId, ids: &[StationId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_stations(segment, ids);
        self.services
            .sync_observed_stations(self.universe, self.spatial, segment);
    }

    /// Adds a single station to the observation set and immediately syncs its
    /// cache entry from segment state. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn observe_station(&mut self, segment: SegmentId, id: StationId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_station(segment, id);
        self.services
            .sync_single_station(self.universe, self.spatial, segment, id);
    }

    /// Removes a station from the observation set and drops its cache entry.
    /// Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_station(&mut self, segment: SegmentId, id: StationId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_station(segment, id);
    }

    /// Cleans up stale station cache entries for `segment`. Call periodically,
    /// not every frame. Silently no-ops if the segment doesn't belong to this
    /// world.
    pub fn cleanup_station_cache(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.cleanup_station_cache(segment);
    }

    // -------------------------------------------------------------------------
    // Router observation (per-segment).
    //
    // Routers are segment-local. Topology counts (priority/RR input/output
    // counts) are discrete and synced via `cache_tracking.router_dirty`
    // during `sync_entities` — most ticks the dirty set is empty, making
    // the per-tick cost O(dirty) rather than O(observed).
    // -------------------------------------------------------------------------

    /// Replaces the observed-router set for `segment` and immediately syncs
    /// cache entries for the new set. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn set_observed_routers(&mut self, segment: SegmentId, ids: &[RouterId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_routers(segment, ids);
        self.services.sync_observed_routers(self.universe, segment);
    }

    /// Adds a single router to the observation set and immediately syncs its
    /// cache entry from segment state. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn observe_router(&mut self, segment: SegmentId, id: RouterId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_router(segment, id);
        self.services.sync_single_router(self.universe, segment, id);
    }

    /// Removes a router from the observation set and drops its cache entry.
    /// Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_router(&mut self, segment: SegmentId, id: RouterId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_router(segment, id);
    }

    /// Cleans up stale router cache entries for `segment`. Call periodically,
    /// not every frame. Silently no-ops if the segment doesn't belong to this
    /// world.
    pub fn cleanup_router_cache(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.cleanup_router_cache(segment);
    }

    // -------------------------------------------------------------------------
    // Storage observation (per-segment).
    //
    // Storages are segment-local. Slot contents and cursor positions are
    // discrete state synced via `cache_tracking.storage_dirty` during
    // `sync_entities` — most ticks the dirty set is empty, making the
    // per-tick cost O(dirty) rather than O(observed).
    // -------------------------------------------------------------------------

    /// Replaces the observed-storage set for `segment` and immediately syncs
    /// cache entries for the new set. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn set_observed_storages(&mut self, segment: SegmentId, ids: &[StorageId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_storages(segment, ids);
        self.services.sync_observed_storages(self.universe, segment);
    }

    /// Adds a single storage to the observation set and immediately syncs its
    /// cache entry from segment state. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn observe_storage(&mut self, segment: SegmentId, id: StorageId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_storage(segment, id);
        self.services
            .sync_single_storage(self.universe, segment, id);
    }

    /// Removes a storage from the observation set and drops its cache entry.
    /// Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_storage(&mut self, segment: SegmentId, id: StorageId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_storage(segment, id);
    }

    /// Cleans up stale storage cache entries for `segment`. Call periodically,
    /// not every frame. Silently no-ops if the segment doesn't belong to this
    /// world.
    pub fn cleanup_storage_cache(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.cleanup_storage_cache(segment);
    }

    // -------------------------------------------------------------------------
    // Power-buffer observation (per-segment, GH #191 P2a).
    //
    // Segment power buffers (a combat battery, a station/depot trip-energy
    // foot) charge every tick while attached, so observed entries sync
    // every tick during `sync_entities` (no dirty bitmap) and interpolate
    // sub-tick via the satisfaction-scaled fill rate.
    // -------------------------------------------------------------------------

    /// Replaces the observed power-buffer set for `segment` and immediately
    /// syncs cache entries for the new set. Silently no-ops if the segment
    /// doesn't belong to this world.
    pub fn set_observed_power_buffers(&mut self, segment: SegmentId, ids: &[PowerBufferId]) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.set_observed_power_buffers(segment, ids);
        self.services
            .sync_observed_power_buffers(self.universe, segment);
    }

    /// Adds a single power buffer to the observation set and immediately
    /// syncs its cache entry from segment state. Silently no-ops if the
    /// segment doesn't belong to this world.
    pub fn observe_power_buffer(&mut self, segment: SegmentId, id: PowerBufferId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.observe_power_buffer(segment, id);
        self.services
            .sync_observed_power_buffers(self.universe, segment);
    }

    /// Removes a power buffer from the observation set and drops its cache
    /// entry. Silently no-ops if the segment doesn't belong to this world.
    pub fn unobserve_power_buffer(&mut self, segment: SegmentId, id: PowerBufferId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.unobserve_power_buffer(segment, id);
    }

    /// Cleans up stale power-buffer cache entries for `segment`. Call
    /// periodically, not every frame. Silently no-ops if the segment doesn't
    /// belong to this world.
    pub fn cleanup_power_buffer_cache(&mut self, segment: SegmentId) {
        if !self.contains_segment(segment) {
            return;
        }
        self.services.cleanup_power_buffer_cache(segment);
    }

    // -------------------------------------------------------------------------
    // Active power buffer observation (world-scoped).
    //
    // APB ids are globally unique (`u32`) but the underlying cache partitions
    // by `WorldId` — so observing an APB through a world-B facade observes it
    // in world B's cache only. If the APB isn't actually hosted by this world,
    // the next `sync_*` simply removes the unresolved entry, preventing
    // cross-world observation leaks.
    // -------------------------------------------------------------------------

    /// Replaces the observed APB set for this world and immediately syncs
    /// cache entries from universe state.
    pub fn set_observed_active_power_buffers(&mut self, ids: &[ActivePowerBufferId]) {
        self.services
            .set_observed_active_power_buffers(self.world_id, ids);
        let tick = self.universe.current_tick();
        self.services
            .sync_active_power_buffers(self.universe, self.world_id, tick);
    }

    /// Adds a single APB to this world's observation set and immediately syncs
    /// the cache entry from universe state.
    pub fn observe_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.services.observe_active_power_buffer(self.world_id, id);
        let tick = self.universe.current_tick();
        self.services
            .sync_single_active_power_buffer(self.world_id, id, self.universe, tick);
    }

    /// Removes an APB from this world's observation set. Cache entry is kept
    /// until the next cleanup sweep to avoid HashMap churn.
    pub fn unobserve_active_power_buffer(&mut self, id: ActivePowerBufferId) {
        self.services
            .unobserve_active_power_buffer(self.world_id, id);
    }

    /// Cleans up stale entries from the APB cache for this world.
    pub fn cleanup_active_power_buffer_cache(&mut self) {
        self.services
            .cleanup_active_power_buffer_cache(self.world_id);
    }

    // -------------------------------------------------------------------------
    // Fluid tank observation.
    //
    // Observation is keyed by FluidTankRef (authoritative game handle); the
    // cache is keyed by the tank's currently-resolved FluidNetworkRef.
    // Re-resolution happens on every sync tick so pipe splits/merges don't
    // strand stale observations. Sibling tanks on the same network share
    // one cache entry — unobserving one tank prunes the entry only if no
    // other observed tank still resolves to it.
    // -------------------------------------------------------------------------

    /// Replaces this world's observed-tank set and immediately syncs the
    /// resulting unique-network set from universe state.
    pub fn set_observed_fluid_tanks(&mut self, tanks: &[FluidTankRef]) {
        // Filter cross-world tanks silently.
        let filtered: Vec<FluidTankRef> = tanks
            .iter()
            .copied()
            .filter(|t| self.contains_segment(t.segment))
            .collect();
        self.services
            .set_observed_fluid_tanks(self.world_id, &filtered);
        let tick = self.universe.current_tick();
        self.services
            .sync_fluid_network_pools(self.universe, self.world_id, tick);
    }

    /// Adds a tank to this world's observation set and immediately syncs the
    /// cache entry for the tank's network. Silently no-ops on cross-world.
    pub fn observe_fluid_tank(&mut self, tank: FluidTankRef) {
        if !self.contains_segment(tank.segment) {
            return;
        }
        self.services.observe_fluid_tank(self.world_id, tank);
        let tick = self.universe.current_tick();
        self.services
            .sync_fluid_network_pools(self.universe, self.world_id, tick);
    }

    /// Removes a tank from this world's observation set. The tank's network
    /// cache entry is pruned only if no other observed tank resolves to it.
    pub fn unobserve_fluid_tank(&mut self, tank: FluidTankRef) {
        self.services.unobserve_fluid_tank(self.world_id, tank);
        // Immediately resync so the pruned-network set is up to date.
        let tick = self.universe.current_tick();
        self.services
            .sync_fluid_network_pools(self.universe, self.world_id, tick);
    }

    // -------------------------------------------------------------------------
    // Declarative observation.
    //
    // `set_observation` does a full replace: every segment in this world whose
    // current factory-observation set isn't represented in `set` is cleared,
    // every segment represented in `set` has its set replaced.
    // `extend_observation` is additive. `clear_observation` drops everything.
    // Cross-world refs are silently skipped.
    // -------------------------------------------------------------------------

    /// Returns `true` if this world already has an APB cache partition (i.e.
    /// has observed at least one APB at some point since creation).
    fn has_apb_cache(&self) -> bool {
        self.services
            .active_power_buffer_cache(self.world_id)
            .is_some()
    }

    /// Returns `true` if this world already has a fluid network pool cache.
    fn has_fluid_network_pool_cache(&self) -> bool {
        self.services
            .fluid_network_pool_cache(self.world_id)
            .is_some()
    }

    /// Replaces this world's full observation state with the given set.
    ///
    /// Segments that no longer appear in `set.factories` have their observed
    /// lists cleared; segments with a new list have it applied wholesale.
    /// APBs observed-in-this-world are replaced by the new list. Cache entries
    /// are synced immediately. Cross-world refs are silently skipped.
    ///
    /// Equivalent to [`Self::clear_observation`] when `set.is_empty()`.
    pub fn set_observation(&mut self, set: &ObservationSet) {
        // Group incoming factories by segment, skipping cross-world.
        let mut by_segment: HashMap<SegmentId, Vec<FactoryId>> = HashMap::new();
        for &fref in &set.factories {
            if self.contains_segment(fref.segment) {
                by_segment.entry(fref.segment).or_default().push(fref.local);
            }
        }

        // Every segment already carrying a factory cache that lives in this
        // world: apply the (possibly empty) new set. Services' internal
        // `set_observed_factories` handles the old-vs-new diff via
        // `EntityCache::set_observed` which rebuilds + flags stale cleanup.
        let existing: Vec<SegmentId> = self
            .services
            .factory_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing {
            let new_ids = by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_factories(seg, &new_ids);
            self.services.sync_observed_factories(self.universe, seg);
        }
        // Segments newly entering observation.
        for (seg, ids) in by_segment {
            self.services.set_observed_factories(seg, &ids);
            self.services.sync_observed_factories(self.universe, seg);
        }

        // Belts — same per-segment diff pattern as factories but without the
        // newly-entering-segment sync (belt sync happens on tick execution via
        // sync_entities; we just set the observation list).
        let mut belts_by_segment: HashMap<SegmentId, Vec<BeltId>> = HashMap::new();
        for &bref in &set.belts {
            if self.contains_segment(bref.segment) {
                belts_by_segment
                    .entry(bref.segment)
                    .or_default()
                    .push(bref.local);
            }
        }
        let existing_belts: Vec<SegmentId> = self
            .services
            .belt_observation_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing_belts {
            let new_ids = belts_by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_belts(seg, &new_ids);
        }
        for (seg, ids) in belts_by_segment {
            self.services.set_observed_belts(seg, &ids);
        }

        // Stations — same per-segment diff pattern as factories with eager
        // sync of the new set so newly-observed stations have populated
        // cache entries before the next tick.
        let mut stations_by_segment: HashMap<SegmentId, Vec<StationId>> = HashMap::new();
        for &sref in &set.stations {
            if self.contains_segment(sref.segment) {
                stations_by_segment
                    .entry(sref.segment)
                    .or_default()
                    .push(sref.local);
            }
        }
        let existing_stations: Vec<SegmentId> = self
            .services
            .station_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing_stations {
            let new_ids = stations_by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_stations(seg, &new_ids);
            self.services
                .sync_observed_stations(self.universe, self.spatial, seg);
        }
        for (seg, ids) in stations_by_segment {
            self.services.set_observed_stations(seg, &ids);
            self.services
                .sync_observed_stations(self.universe, self.spatial, seg);
        }

        // Routers — same per-segment diff pattern as stations with eager sync.
        let mut routers_by_segment: HashMap<SegmentId, Vec<RouterId>> = HashMap::new();
        for &rref in &set.routers {
            if self.contains_segment(rref.segment) {
                routers_by_segment
                    .entry(rref.segment)
                    .or_default()
                    .push(rref.local);
            }
        }
        let existing_routers: Vec<SegmentId> = self
            .services
            .router_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing_routers {
            let new_ids = routers_by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_routers(seg, &new_ids);
            self.services.sync_observed_routers(self.universe, seg);
        }
        for (seg, ids) in routers_by_segment {
            self.services.set_observed_routers(seg, &ids);
            self.services.sync_observed_routers(self.universe, seg);
        }

        // Storages — same per-segment diff pattern as routers with eager sync.
        let mut storages_by_segment: HashMap<SegmentId, Vec<StorageId>> = HashMap::new();
        for &sref in &set.storages {
            if self.contains_segment(sref.segment) {
                storages_by_segment
                    .entry(sref.segment)
                    .or_default()
                    .push(sref.local);
            }
        }
        let existing_storages: Vec<SegmentId> = self
            .services
            .storage_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing_storages {
            let new_ids = storages_by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_storages(seg, &new_ids);
            self.services.sync_observed_storages(self.universe, seg);
        }
        for (seg, ids) in storages_by_segment {
            self.services.set_observed_storages(seg, &ids);
            self.services.sync_observed_storages(self.universe, seg);
        }

        // Segment power buffers — same per-segment diff pattern as storages
        // with eager sync.
        let mut power_buffers_by_segment: HashMap<SegmentId, Vec<PowerBufferId>> = HashMap::new();
        for &pref in &set.power_buffers {
            if self.contains_segment(pref.segment) {
                power_buffers_by_segment
                    .entry(pref.segment)
                    .or_default()
                    .push(pref.local);
            }
        }
        let existing_power_buffers: Vec<SegmentId> = self
            .services
            .power_buffer_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in existing_power_buffers {
            let new_ids = power_buffers_by_segment.remove(&seg).unwrap_or_default();
            self.services.set_observed_power_buffers(seg, &new_ids);
            self.services
                .sync_observed_power_buffers(self.universe, seg);
        }
        for (seg, ids) in power_buffers_by_segment {
            self.services.set_observed_power_buffers(seg, &ids);
            self.services
                .sync_observed_power_buffers(self.universe, seg);
        }

        // APBs. Skip when the set is empty and no cache exists yet, so a
        // factories-only renderer doesn't materialize an empty APB partition.
        if !set.active_power_buffers.is_empty() || self.has_apb_cache() {
            self.set_observed_active_power_buffers(&set.active_power_buffers);
        }

        // Fluid tanks. Same empty-partition guard as APBs.
        if !set.fluid_tanks.is_empty() || self.has_fluid_network_pool_cache() {
            self.set_observed_fluid_tanks(&set.fluid_tanks);
        }
    }

    /// Adds the entries in `set` to this world's observation state without
    /// removing anything already observed. Cross-world refs are silently
    /// skipped.
    pub fn extend_observation(&mut self, set: &ObservationSet) {
        for &fref in &set.factories {
            // Route through `self.observe_factory` so the `contains_segment`
            // + cache-sync pair stays in one place; factory and APB paths
            // are symmetric here.
            self.observe_factory(fref.segment, fref.local);
        }
        for &bref in &set.belts {
            self.observe_belt(bref.segment, bref.local);
        }
        for &sref in &set.stations {
            self.observe_station(sref.segment, sref.local);
        }
        for &rref in &set.routers {
            self.observe_router(rref.segment, rref.local);
        }
        for &sref in &set.storages {
            self.observe_storage(sref.segment, sref.local);
        }
        for &pref in &set.power_buffers {
            self.observe_power_buffer(pref.segment, pref.local);
        }
        for &apb_id in &set.active_power_buffers {
            self.observe_active_power_buffer(apb_id);
        }
        // Tanks: register all, then sync ONCE. `observe_fluid_tank` eagerly
        // syncs (which walks every observed tank); calling it in a loop is
        // O(N·M). Register without syncing here and let the batch sync catch
        // up at the end.
        let mut any_tank = false;
        for &tank in &set.fluid_tanks {
            if self.contains_segment(tank.segment) {
                self.services.observe_fluid_tank(self.world_id, tank);
                any_tank = true;
            }
        }
        if any_tank {
            let tick = self.universe.current_tick();
            self.services
                .sync_fluid_network_pools(self.universe, self.world_id, tick);
        }
    }

    /// Drops every observation from this world's state. Cache entries are
    /// kept until the next cleanup sweep to avoid HashMap churn.
    pub fn clear_observation(&mut self) {
        let segments: Vec<SegmentId> = self
            .services
            .factory_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in segments {
            self.services.set_observed_factories(seg, &[]);
        }
        let belt_segments: Vec<SegmentId> = self
            .services
            .belt_observation_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in belt_segments {
            self.services.set_observed_belts(seg, &[]);
        }
        let station_segments: Vec<SegmentId> = self
            .services
            .station_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in station_segments {
            self.services.set_observed_stations(seg, &[]);
        }
        let router_segments: Vec<SegmentId> = self
            .services
            .router_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in router_segments {
            self.services.set_observed_routers(seg, &[]);
        }
        let storage_segments: Vec<SegmentId> = self
            .services
            .storage_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in storage_segments {
            self.services.set_observed_storages(seg, &[]);
        }
        let power_buffer_segments: Vec<SegmentId> = self
            .services
            .power_buffer_cache_segments()
            .filter(|seg| self.universe.world_for_segment(*seg) == Some(self.world_id))
            .collect();
        for seg in power_buffer_segments {
            self.services.set_observed_power_buffers(seg, &[]);
        }
        // Only touch the APB cache if one exists — don't materialize an
        // empty partition for worlds that never observed APBs.
        if self.has_apb_cache() {
            self.services
                .set_observed_active_power_buffers(self.world_id, &[]);
        }
        // Same guard for the fluid tank cache.
        if self.has_fluid_network_pool_cache() {
            self.services.set_observed_fluid_tanks(self.world_id, &[]);
            let tick = self.universe.current_tick();
            self.services
                .sync_fluid_network_pools(self.universe, self.world_id, tick);
        }
    }
}
