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

use factory_core::drone::DroneError;
use factory_core::fluid::{
    FluidConnectionMutationResult, FluidDisconnectionMutationResult, FluidFlushResult,
    FluidNetworkError, FluidNodeError, FluidNodeRemovalResult, PassiveFluidSourceError,
};
use factory_core::logistics::{MultiStack, Stack, StorageMode};
use factory_core::power::{
    ActivePowerBufferError, EnergyBufferError, EnergyBufferInfo, PassiveConsumerError,
    PassiveGeneratorError, PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNodeError,
};
use factory_core::production::{BufferSlotInfo, FactoryBufferPort};
use factory_core::world::mutation::{CommitResult, MutationError, SegmentMutation};
use factory_core::world::segment::Segment;
use factory_core::world::{
    AddSegmentError, InsertError, SegmentEntityError, Universe, WorldMut, WorldRef,
};
use factory_protocol::mutation::MutationScheduled;
use factory_protocol::power_topology::PowerTopologyScheduled;
use factory_types::{
    ActivePowerBufferId, BeltId, BeltRef, CompactEnergy, CompactPower, EnergyBufferId,
    FactoryFluidPort, FactoryId, FactoryRef, FluidNetworkRef, FluidNodeId, FluidNodeRef, FluidRate,
    FluidTankId, FluidTankRef, FluidVolume, GlobalPosition, PassiveConsumerId,
    PassiveFluidSourceId, PassiveGeneratorId, PowerNetworkId, PowerNodeRef, PoweredEntityId,
    SegmentId, SlotLimitConfigId, StationRef, StationSlotId, StorageRef, Ticks, TransportMode,
    WorldId,
};

use std::collections::{BTreeMap, HashMap};

use crate::active_power_buffer_cache::ActivePowerBufferCacheEntry;
use crate::belt_cache::LocalBeltCache;
use crate::entity_cache::EntityCache;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::fluid_network_cache::FluidNetworkPoolCache;
use crate::services::ClientServices;
use crate::world_mutations::WorldMutationClient;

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
    /// requested buffer instead of building the full [`FactoryBufferInfo`].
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
            return seg.buffer_slot_info(buffer_id);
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
pub struct ClientWorldMut<'a> {
    core: WorldMut<'a>,
    services: &'a mut ClientServices,
    pending_requests: &'a mut HashMap<u64, Ticks>,
    next_request_id: &'a mut u64,
    scheduled_mutations: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
    scheduled_power_topology: &'a BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
}

impl<'a> ClientWorldMut<'a> {
    pub(crate) fn new(
        core: WorldMut<'a>,
        services: &'a mut ClientServices,
        pending_requests: &'a mut HashMap<u64, Ticks>,
        next_request_id: &'a mut u64,
        scheduled_mutations: &'a BTreeMap<Ticks, Vec<MutationScheduled>>,
        scheduled_power_topology: &'a BTreeMap<Ticks, Vec<PowerTopologyScheduled>>,
    ) -> Self {
        Self {
            core,
            services,
            pending_requests,
            next_request_id,
            scheduled_mutations,
            scheduled_power_topology,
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
    /// request-bookkeeping fields so `ClientWorldMut` remains usable between
    /// sub-view calls.
    pub fn mutations(&mut self) -> WorldMutationClient<'_> {
        let world_id = self.core.id();
        WorldMutationClient::new(
            world_id,
            &*self.core.universe_mut(),
            self.pending_requests,
            self.next_request_id,
            self.scheduled_mutations,
            self.scheduled_power_topology,
        )
    }

    // -------------------------------------------------------------------------
    // Segment lifecycle.
    // -------------------------------------------------------------------------

    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        self.core.add_segment(segment)
    }

    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.core.insert_segment(id, segment)
    }

    /// Removes a segment from this world and clears its render caches.
    ///
    /// Returns `false` if the segment does not belong to this world.
    pub fn remove_segment(&mut self, segment: SegmentId) -> bool {
        let removed = self.core.remove_segment(segment);
        if removed {
            self.services.remove_segment(segment);
        }
        removed
    }

    /// Applies `f` inside a segment mutation, then applies the resulting
    /// commit's cache-invalidation effects.
    ///
    /// Returns `None` if the segment does not belong to this world.
    pub fn mutate_segment<F>(
        &mut self,
        segment: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        let result = self.core.mutate_segment(segment, f);
        if let Some(Ok(ref commit)) = result {
            crate::mutation_pump::apply_commit_cache_effects_impl(
                self.core.universe_mut(),
                self.services,
                segment,
                commit,
            );
        }
        result
    }

    // -------------------------------------------------------------------------
    // Power network CRUD.
    // -------------------------------------------------------------------------

    pub fn add_power_network(
        &mut self,
        id: PowerNetworkId,
        network: factory_core::power::PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.core.add_power_network(id, network)
    }

    // -------------------------------------------------------------------------
    // Power node graph (cache-sync category c for connect/disconnect/attach/detach).
    // -------------------------------------------------------------------------

    pub fn add_power_node(&mut self) -> factory_types::PowerNodeId {
        self.core.add_power_node()
    }

    pub fn remove_power_node(&mut self, node: PowerNodeRef) -> Result<(), PowerNodeError> {
        self.core.remove_power_node(node)
    }

    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let result = self.core.connect_power_nodes(a, b)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let result = self.core.disconnect_power_nodes(a, b)?;
        let world_id = self.core.id();
        self.services.sync_factory_caches_batch(
            self.core.universe_mut(),
            world_id,
            &result.affected_factories,
        );
        Ok(result)
    }

    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeRef,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        let result = self.core.attach_to_power_node(entity, node)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        let world_id = self.core.id();
        self.services
            .sync_factory_caches_batch(self.core.universe_mut(), world_id, &[factory_ref]);
        Ok(result)
    }

    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        let result = self.core.detach_from_power(entity)?;
        let PoweredEntityId::Factory(factory_ref) = entity;
        let world_id = self.core.id();
        self.services
            .sync_factory_caches_batch(self.core.universe_mut(), world_id, &[factory_ref]);
        Ok(result)
    }

    // -------------------------------------------------------------------------
    // Passive generator.
    // -------------------------------------------------------------------------

    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.core.add_passive_generator(output_per_tick)
    }

    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.core.remove_passive_generator(id)
    }

    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.core.attach_passive_generator(id, node)
    }

    pub fn detach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.core.detach_passive_generator(id)
    }

    // -------------------------------------------------------------------------
    // Energy buffer.
    // -------------------------------------------------------------------------

    pub fn add_energy_buffer(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        self.core.add_energy_buffer(capacity)
    }

    pub fn remove_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.core.remove_energy_buffer(id)
    }

    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeRef,
    ) -> Result<(), EnergyBufferError> {
        self.core.attach_energy_buffer(id, node)
    }

    pub fn detach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.core.detach_energy_buffer(id)
    }

    // -------------------------------------------------------------------------
    // Passive consumer.
    // -------------------------------------------------------------------------

    pub fn add_passive_consumer(&mut self, power: CompactPower) -> PassiveConsumerId {
        self.core.add_passive_consumer(power)
    }

    pub fn remove_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.core.remove_passive_consumer(id)
    }

    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.core.attach_passive_consumer(id, node)
    }

    pub fn detach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.core.detach_passive_consumer(id)
    }

    pub fn set_passive_consumer_power(
        &mut self,
        id: PassiveConsumerId,
        power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.core.set_passive_consumer_power(id, power)
    }

    // -------------------------------------------------------------------------
    // Active power buffer (category d — APB cache resync).
    // -------------------------------------------------------------------------

    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.core.add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    /// Unobserves the buffer and clears its cache entry on success.
    ///
    /// Uses [`ClientServices::active_power_buffer_cache_opt_mut`] rather than
    /// the `_mut` variant so removing an APB in a world that has never
    /// observed one doesn't materialize an empty cache partition just to drop
    /// a non-existent entry.
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        let result = self.core.remove_active_power_buffer(id);
        if result.is_ok() {
            let world_id = self.core.id();
            self.services.unobserve_active_power_buffer(world_id, id);
            if let Some(cache) = self.services.active_power_buffer_cache_opt_mut(world_id) {
                cache.remove(id);
            }
        }
        result
    }

    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.core.attach_active_power_buffer(id, node)
    }

    /// Detaches an active power buffer from its node and re-syncs the cache
    /// so the entry reflects the new offline state (zero fill rate). Without
    /// the resync, the cache would keep extrapolating `charge += fill_rate * dt`
    /// from the pre-detach baseline.
    pub fn detach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        let result = self.core.detach_active_power_buffer(id);
        if result.is_ok() {
            let world_id = self.core.id();
            let tick = self.core.universe_mut().current_tick();
            self.services.sync_single_active_power_buffer(
                world_id,
                id,
                self.core.universe_mut(),
                tick,
            );
        }
        result
    }

    /// Drains energy from an active power buffer and re-syncs the cache so
    /// interpolation restarts from the new baseline.
    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        let result = self.core.drain_active_power_buffer(id, amount);
        if result.is_ok() {
            let world_id = self.core.id();
            let tick = self.core.universe_mut().current_tick();
            self.services.sync_single_active_power_buffer(
                world_id,
                id,
                self.core.universe_mut(),
                tick,
            );
        }
        result
    }

    // -------------------------------------------------------------------------
    // Fluid mutations. `remove_fluid_node` and the connect/disconnect family
    // report affected factories that need a render-cache resync.
    // -------------------------------------------------------------------------

    pub fn flush_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        self.core.flush_fluid_network(network)
    }

    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        self.core.add_fluid_node(segment_id)
    }

    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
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
        self.core.add_tank(node, capacity)
    }

    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        let result = self.core.remove_tank(segment_id, tank_id)?;
        // Drop the tank ref from observation — `FluidTankId` slots are
        // tombstoned and reused, so a stale ref would silently observe the
        // next tank allocated at this slot. The direct `Universe::remove_tank`
        // path does not fire `prune_commit_caches`, so handle the cleanup
        // here.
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
        self.core.add_passive_fluid_source(segment_id, rate)
    }

    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        self.core.remove_passive_fluid_source(segment_id, source_id)
    }

    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        self.core
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        self.core.detach_passive_fluid_source(segment_id, source_id)
    }

    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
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

    pub fn storage_set_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
        stack: Stack,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.core.storage_set_slot(storage, index, stack)
    }

    pub fn storage_take_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.core.storage_take_slot(storage, index)
    }

    pub fn storage_move_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.core.storage_move_stack(storage, from, to)
    }

    pub fn storage_split_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        count: u16,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.core.storage_split_stack(storage, from, count, to)
    }

    pub fn storage_push_stacks(
        &mut self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Result<Vec<Stack>, SegmentEntityError> {
        self.core.storage_push_stacks(storage, stacks)
    }

    pub fn storage_pull(
        &mut self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Result<Vec<MultiStack>, SegmentEntityError> {
        self.core.storage_pull(storage, max_stacks, stack_size)
    }

    pub fn set_storage_mode(
        &mut self,
        storage: StorageRef,
        mode: StorageMode,
    ) -> Result<(), SegmentEntityError> {
        self.core.set_storage_mode(storage, mode)
    }

    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage: StorageRef,
        config_id: SlotLimitConfigId,
    ) -> Result<(), SegmentEntityError> {
        self.core
            .set_storage_slot_limit_config_id(storage, config_id)
    }

    // -------------------------------------------------------------------------
    // Factory buffer mutations.
    // -------------------------------------------------------------------------

    pub fn factory_buffer_push(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Result<u16, SegmentEntityError> {
        self.core.factory_buffer_push(factory, port, stack)
    }

    pub fn factory_buffer_pull(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        count: u16,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        self.core.factory_buffer_pull(factory, port, count)
    }

    // -------------------------------------------------------------------------
    // Station mutations.
    // -------------------------------------------------------------------------

    pub fn set_station_coords(&mut self, station: StationRef, coords: GlobalPosition) {
        self.core.set_station_coords(station, coords);
    }

    pub fn set_station_drone_count(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        self.core.set_station_drone_count(station, mode, count)
    }

    pub fn station_slot_add_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        self.core.station_slot_add_items(station, slot, quantity)
    }

    pub fn station_slot_remove_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        self.core.station_slot_remove_items(station, slot, quantity)
    }

    pub fn add_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Option<u16> {
        self.core.add_station_drones(station, mode, count)
    }

    pub fn remove_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        self.core.remove_station_drones(station, mode, count)
    }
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
/// **belts** (per-segment observed list gates sync + bounds cache growth), and
/// **active power buffers** (per-world caches). Storages, stations, routers,
/// and fluid nodes have no observation caches. The struct is
/// `#[non_exhaustive]` so adding new kinds is backwards compatible —
/// construct via `new()` / `with_factories()` / `with_belts()` / field updates
/// on a mutable `ObservationSet`.
///
/// Cross-world refs (factory refs whose segment belongs to a different world)
/// are silently skipped by the facade, matching the convention documented on
/// the `ObservationMut` type — matching the Phase 4 review D3 rule.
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

    /// Clears all entries.
    pub fn clear(&mut self) {
        self.factories.clear();
        self.belts.clear();
        self.active_power_buffers.clear();
        self.fluid_tanks.clear();
    }

    /// Returns `true` if every kind in the set is empty.
    pub fn is_empty(&self) -> bool {
        self.factories.is_empty()
            && self.belts.is_empty()
            && self.active_power_buffers.is_empty()
            && self.fluid_tanks.is_empty()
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
/// Cross-world segments are silently ignored on mutators (matching pre-Phase-4
/// behavior where unknown segments were a no-op) and return `None` from
/// `*_mut` accessors.
pub struct ObservationMut<'a> {
    services: &'a mut ClientServices,
    universe: &'a mut Universe,
    world_id: WorldId,
}

impl<'a> ObservationMut<'a> {
    pub(crate) fn new(
        services: &'a mut ClientServices,
        universe: &'a mut Universe,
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
    // To preserve the pre-Phase-5.5 "every belt in a loaded segment is cached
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
    /// Preserves the pre-Phase-5.5 "all belts in a loaded segment stay cached
    /// for free" default — call once at segment-load time if the renderer
    /// wants whole-segment smooth belts. Uses [`Segment::alive_belts`] to
    /// enumerate correctly across tombstones (so deleted belt slots are
    /// skipped and high-indexed alive slots aren't missed).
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
    // Active power buffer observation (world-scoped).
    //
    // APB ids are globally unique (`u32`) but the underlying cache partitions
    // by `WorldId` — so observing an APB through a world-B facade observes it
    // in world B's cache only. If the APB isn't actually hosted by this world,
    // the next `sync_*` simply removes the unresolved entry, closing the
    // cross-world observation leak flagged by the Phase 4 review.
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
    // Fluid tank observation (Phase 5.5).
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
    // Declarative observation (Phase 5).
    //
    // `set_observation` does a full replace: every segment in this world whose
    // current factory-observation set isn't represented in `set` is cleared,
    // every segment represented in `set` has its set replaced.
    // `extend_observation` is additive. `clear_observation` drops everything.
    // Cross-world refs are silently skipped (matches Phase 4 review D3).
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
    /// Equivalent to [`clear_observation`] when `set.is_empty()`.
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
