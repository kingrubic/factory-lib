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
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, EnergyBufferId, FactoryFluidPort, FactoryId,
    FactoryRef, FluidNetworkRef, FluidNodeId, FluidNodeRef, FluidRate, FluidTankId, FluidVolume,
    GlobalPosition, PassiveConsumerId, PassiveFluidSourceId, PassiveGeneratorId, PowerNetworkId,
    PowerNodeRef, PoweredEntityId, SegmentId, SlotLimitConfigId, StationRef, StationSlotId,
    StorageRef, TransportMode, WorldId,
};

use crate::belt_cache::LocalBeltCache;
use crate::entity_cache::EntityCache;
use crate::factory_cache::FactoryCacheEntry;
use crate::fluid_buffer_cache::FluidBufferCacheEntry;
use crate::services::ClientServices;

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
}

impl<'a> ClientWorldMut<'a> {
    pub(crate) fn new(core: WorldMut<'a>, services: &'a mut ClientServices) -> Self {
        Self { core, services }
    }

    /// Returns this world's ID.
    pub fn id(&self) -> WorldId {
        self.core.id()
    }

    /// Downgrade to a `ClientWorldRef<'_>`. Useful for passing to code that
    /// only reads.
    pub fn as_ref(&self) -> ClientWorldRef<'_> {
        ClientWorldRef::new(self.core.as_ref(), self.services)
    }

    /// Mutable escape hatch to the core facade — use sparingly; callers that
    /// reach through it bypass cache sync.
    pub fn core_mut(&mut self) -> &mut WorldMut<'a> {
        &mut self.core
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
            crate::apply_commit_cache_effects_impl(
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
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        let result = self.core.remove_active_power_buffer(id);
        if result.is_ok() {
            self.services.unobserve_active_power_buffer(id);
            self.services.active_power_buffer_cache_mut().remove(id);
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
            let tick = self.core.universe_mut().current_tick();
            self.services
                .sync_single_active_power_buffer(id, self.core.universe_mut(), tick);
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
            let tick = self.core.universe_mut().current_tick();
            self.services
                .sync_single_active_power_buffer(id, self.core.universe_mut(), tick);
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
        self.core.remove_tank(segment_id, tank_id)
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
    pub fn as_ref(&self) -> ObservationRef<'_> {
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
}
