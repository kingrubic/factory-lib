//! World-scoped facade over [`Universe`].
//!
//! [`WorldRef`] and [`WorldMut`] are thin, zero-cost views that let callers
//! address a single world's state without threading [`WorldId`] through every
//! call. They wrap [`Universe`] (not [`World`] directly) because a number of
//! per-world operations touch universe-level state: segment lifecycle mutates
//! `segment_to_world` and `next_segment`; `connect_power_nodes` locks segments
//! to sync factory state; fluid/factory/storage/station ops resolve handle
//! `SegmentId`s through the universe-wide mutex map.
//!
//! # World-mismatch validation
//!
//! Every method that takes a handle whose segment could in principle belong to
//! a different world (`FactoryRef`, `BeltRef`, `RouterRef`, `StorageRef`,
//! `StationRef`, `ConnectionBufferRef`, `FluidNetworkRef`, `FluidNodeRef`,
//! `FluidTankRef`, `PassiveFluidSourceRef`) validates membership via
//! [`Universe::world_for_segment`] before delegating. Read methods return
//! `None` on mismatch; mutation methods return the closest existing
//! `*NotFound`-style error variant in the relevant error enum.
//! [`PowerNetworkRef`] and [`PowerNodeRef`] already carry `world` explicitly
//! and the check is a straight field comparison.
//!
//! Per-world slot-index IDs (`EnergyBufferId`, `PassiveConsumerId`,
//! `ActivePowerBufferId`, `PassiveGeneratorId`) route directly through the
//! per-world arrays and cannot cross-pollinate.
//!
//! # Session scope
//!
//! Phase 4 Session 1 lands the struct definitions, segment + power methods,
//! and every handle-taking read method. Phase 4 Session 2+ migrates the
//! remaining fluid/storage/factory-buffer/station mutations and then deletes
//! [`super::power_forwarding`] — the flat-shim layer this facade replaces.

use std::sync::{Arc, Mutex};

use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, CyclicGeneratorId, EnergyBufferId,
    FactoryRef, FluidEntityId, FluidNetworkRef, FluidNodeRef, FluidVolume, GlobalPosition,
    ItemType, PassiveConsumerId, PassiveGeneratorId, PowerNetworkId, PowerNetworkRef, PowerNodeId,
    PowerNodeRef, PoweredEntityId, RouterRef, SegmentId, SlotLimitConfigId, StationRef, StorageRef,
    TransportMode, WorldCoords, WorldId,
};

use super::mutation::{CommitResult, MutationError, SegmentMutation};
use super::orchestrator::{AddSegmentError, InsertError, Universe, World};
use super::segment::Segment;
use crate::drone::StationInfo;
use crate::fluid::FluidNetworkStats;
use crate::logistics::{ObservedStorageState, RouterInfo};
use crate::power::{
    ActivePowerBufferError, ActivePowerBufferInfo, EnergyBufferError, EnergyBufferInfo,
    NetworkStats, PassiveConsumerError, PassiveConsumerInfo, PassiveGeneratorError,
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNetwork, PowerNodeError,
};
use crate::production::{FactoryBufferInfo, FactoryStatus};

// =============================================================================
// WorldRef — immutable world-scoped view.
// =============================================================================

/// Immutable, world-scoped view of [`Universe`] state.
///
/// Constructed via [`Universe::world_view`] (Session 1) / [`Universe::world`]
/// (post-Session-2). Methods that take a cross-segment reference
/// (`FactoryRef`, `BeltRef`, …) return `None` on world-mismatch instead of
/// silently routing to a different world's data.
pub struct WorldRef<'a> {
    universe: &'a Universe,
    world_id: WorldId,
    world: &'a World,
}

impl<'a> WorldRef<'a> {
    /// Crate-private constructor. External callers use [`Universe::world_view`].
    pub(super) fn new(universe: &'a Universe, world_id: WorldId) -> Option<Self> {
        let world = universe.world(world_id)?;
        Some(Self {
            universe,
            world_id,
            world,
        })
    }

    /// Returns this world's ID.
    #[inline]
    pub fn id(&self) -> WorldId {
        self.world_id
    }

    /// Returns this world's position in Universe coordinate space.
    #[inline]
    pub fn coords(&self) -> WorldCoords {
        self.world.coords()
    }

    /// Crate-private escape hatch — returns the backing [`World`] for callers
    /// inside `factory-core` that need direct access to `&World` methods not
    /// yet re-exposed through the facade. External callers should extend the
    /// facade surface instead of using this.
    ///
    /// Unused in Session 1 (additive); Session 2 call-site migration wires
    /// this up where internal code currently uses `Universe::world(id)?`.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn world_data(&self) -> &'a World {
        self.world
    }

    /// Iterates segment IDs in this world (deterministic order).
    pub fn segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        self.world.segment_ids().iter().copied()
    }

    /// Number of segments in this world.
    #[inline]
    pub fn segment_count(&self) -> usize {
        self.world.segment_ids().len()
    }

    /// Returns `true` if `segment` belongs to this world.
    #[inline]
    pub fn contains_segment(&self, segment: SegmentId) -> bool {
        self.universe.world_for_segment(segment) == Some(self.world_id)
    }

    /// Looks up a segment's mutex; returns `None` if the segment is not in
    /// this world.
    pub fn segment(&self, segment: SegmentId) -> Option<Arc<Mutex<Segment>>> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.segment(segment)
    }

    // -------------------------------------------------------------------------
    // Per-segment entity counts.
    // -------------------------------------------------------------------------

    /// Number of factories in `segment`; `None` if the segment isn't in this
    /// world.
    pub fn factory_count(&self, segment: SegmentId) -> Option<usize> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.factory_count(segment)
    }

    /// Number of alive belts in `segment`.
    pub fn belt_count(&self, segment: SegmentId) -> Option<usize> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.belt_count(segment)
    }

    /// Number of storages in `segment`.
    pub fn storage_count(&self, segment: SegmentId) -> Option<usize> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.storage_count(segment)
    }

    /// Number of alive routers in `segment`.
    pub fn router_count(&self, segment: SegmentId) -> Option<usize> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.router_count(segment)
    }

    /// Number of stations in `segment`.
    pub fn station_count(&self, segment: SegmentId) -> Option<usize> {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.station_count(segment)
    }

    // -------------------------------------------------------------------------
    // Factory queries.
    // -------------------------------------------------------------------------

    pub fn factory_status(&self, factory: FactoryRef) -> Option<FactoryStatus> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_status(factory)
    }

    pub fn factory_satisfaction(&self, factory: FactoryRef) -> Option<u64> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_satisfaction(factory)
    }

    pub fn factory_power_network(&self, factory: FactoryRef) -> Option<PowerNetworkRef> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_power_network(factory)
    }

    pub fn factory_network_stats(&self, factory: FactoryRef) -> Option<NetworkStats> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_network_stats(factory)
    }

    pub fn factory_power_delivered(&self, factory: FactoryRef) -> Option<u64> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_power_delivered(factory)
    }

    pub fn factory_buffer_info(&self, factory: FactoryRef) -> Option<FactoryBufferInfo> {
        if !self.contains_segment(factory.segment) {
            return None;
        }
        self.universe.factory_buffer_info(factory)
    }

    // -------------------------------------------------------------------------
    // Router / Storage / Station queries.
    // -------------------------------------------------------------------------

    pub fn router_info(&self, router: RouterRef) -> Option<RouterInfo> {
        if !self.contains_segment(router.segment) {
            return None;
        }
        self.universe.router_info(router)
    }

    pub fn storage_info(&self, storage: StorageRef) -> Option<ObservedStorageState> {
        if !self.contains_segment(storage.segment) {
            return None;
        }
        self.universe.storage_info(storage)
    }

    pub fn storage_item_count(&self, storage: StorageRef) -> Option<u32> {
        if !self.contains_segment(storage.segment) {
            return None;
        }
        self.universe.storage_item_count(storage)
    }

    pub fn storage_item_count_by_type(
        &self,
        storage: StorageRef,
        item_type: ItemType,
    ) -> Option<u32> {
        if !self.contains_segment(storage.segment) {
            return None;
        }
        self.universe.storage_item_count_by_type(storage, item_type)
    }

    pub fn storage_slot_limit_config_id(&self, storage: StorageRef) -> Option<SlotLimitConfigId> {
        if !self.contains_segment(storage.segment) {
            return None;
        }
        self.universe.storage_slot_limit_config_id(storage)
    }

    pub fn station_info(&self, station: StationRef) -> Option<StationInfo> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe.station_info(station)
    }

    pub fn station_energy_level(&self, station: StationRef) -> Option<CompactEnergy> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe.station_energy_level(station)
    }

    pub fn station_drone_counts(
        &self,
        station: StationRef,
        mode: TransportMode,
    ) -> Option<(u16, u16, u16)> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe.station_drone_counts(station, mode)
    }

    pub fn station_coords(&self, station: StationRef) -> Option<GlobalPosition> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe.station_coords(station)
    }

    // -------------------------------------------------------------------------
    // Power reads. Networks/nodes live per-world; `PowerNetworkRef` /
    // `PowerNodeRef` carry `world` explicitly for direct comparison.
    // -------------------------------------------------------------------------

    /// Number of power networks in this world.
    #[inline]
    pub fn power_network_count(&self) -> usize {
        self.world.power_network_count()
    }

    /// Returns `Some(&PowerNetwork)` if the ref belongs to this world.
    pub fn power_network(&self, network: PowerNetworkRef) -> Option<&'a PowerNetwork> {
        if network.world != self.world_id {
            return None;
        }
        self.world.power_network(network.local)
    }

    pub fn power_satisfaction(&self, network: PowerNetworkRef) -> u64 {
        if network.world != self.world_id {
            return 0;
        }
        self.world.power_satisfaction(network.local)
    }

    pub fn network_stats(&self, network: PowerNetworkRef) -> Option<NetworkStats> {
        if network.world != self.world_id {
            return None;
        }
        self.world.network_stats(network.local)
    }

    pub fn power_node_stats(&self, node: PowerNodeRef) -> Option<NetworkStats> {
        if node.world != self.world_id {
            return None;
        }
        self.world.power_node_stats(node.local)
    }

    pub fn network_for_node(&self, node: PowerNodeRef) -> Option<PowerNetworkRef> {
        if node.world != self.world_id {
            return None;
        }
        self.world
            .network_for_node(node.local)
            .map(|local| PowerNetworkRef::new(self.world_id, local))
    }

    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkRef> {
        self.world
            .network_for_entity(entity)
            .map(|local| PowerNetworkRef::new(self.world_id, local))
    }

    pub fn nodes_in_network(&self, network: PowerNetworkRef) -> Vec<PowerNodeRef> {
        if network.world != self.world_id {
            return Vec::new();
        }
        self.world
            .nodes_in_network(network.local)
            .into_iter()
            .map(|local| PowerNodeRef::new(self.world_id, local))
            .collect()
    }

    pub fn entities_on_node(&self, node: PowerNodeRef) -> Vec<PoweredEntityId> {
        if node.world != self.world_id {
            return Vec::new();
        }
        self.world.entities_on_node(node.local)
    }

    pub fn energy_buffer_info(&self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        self.world.energy_buffer_info(id)
    }

    pub fn energy_buffer_charge(&self, id: EnergyBufferId) -> Option<CompactEnergy> {
        self.world.energy_buffer_charge(id)
    }

    pub fn passive_consumer_info(&self, id: PassiveConsumerId) -> Option<PassiveConsumerInfo> {
        self.world.passive_consumer_info(id)
    }

    pub fn active_power_buffer_info(
        &self,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        self.world.active_power_buffer_info(id)
    }

    pub fn active_power_buffer_charge(&self, id: ActivePowerBufferId) -> Option<CompactEnergy> {
        self.world.active_power_buffer_charge(id)
    }

    // -------------------------------------------------------------------------
    // Fluid reads. `FluidNetworkRef` / `FluidNodeRef` are segment-scoped;
    // validate segment membership first.
    // -------------------------------------------------------------------------

    /// Count of fluid networks across all segments in this world.
    pub fn fluid_network_count(&self) -> usize {
        self.segments()
            .filter_map(|seg_id| self.universe.segment(seg_id))
            .map(|seg_arc| {
                seg_arc
                    .lock()
                    .expect("segment lock poisoned")
                    .fluid_network_ids()
                    .count()
            })
            .sum()
    }

    /// All fluid network refs across this world's segments.
    pub fn fluid_network_ids(&self) -> Vec<FluidNetworkRef> {
        let mut out = Vec::new();
        for seg_id in self.segments() {
            if let Some(seg_arc) = self.universe.segment(seg_id) {
                let seg = seg_arc.lock().expect("segment lock poisoned");
                for local in seg.fluid_network_ids() {
                    out.push(FluidNetworkRef::new(seg_id, local));
                }
            }
        }
        out
    }

    pub fn fluid_satisfaction(&self, network: FluidNetworkRef) -> u64 {
        if !self.contains_segment(network.segment) {
            return 0;
        }
        self.universe.fluid_satisfaction(network)
    }

    pub fn fluid_pool_level(&self, network: FluidNetworkRef) -> Option<(FluidVolume, FluidVolume)> {
        if !self.contains_segment(network.segment) {
            return None;
        }
        self.universe.fluid_pool_level(network)
    }

    pub fn fluid_network_stats(&self, network: FluidNetworkRef) -> Option<FluidNetworkStats> {
        if !self.contains_segment(network.segment) {
            return None;
        }
        self.universe.fluid_network_stats(network)
    }

    pub fn fluid_nodes_in_network(&self, network: FluidNetworkRef) -> Vec<FluidNodeRef> {
        if !self.contains_segment(network.segment) {
            return Vec::new();
        }
        self.universe
            .fluid_nodes_in_network(network)
            .into_iter()
            .map(|local| FluidNodeRef::new(network.segment, local))
            .collect()
    }

    pub fn entities_on_fluid_node(&self, node: FluidNodeRef) -> Vec<FluidEntityId> {
        if !self.contains_segment(node.segment) {
            return Vec::new();
        }
        self.universe.entities_on_fluid_node(node)
    }

    pub fn entities_in_fluid_network(&self, network: FluidNetworkRef) -> Vec<FluidEntityId> {
        if !self.contains_segment(network.segment) {
            return Vec::new();
        }
        self.universe.entities_in_fluid_network(network)
    }
}

// =============================================================================
// WorldMut — mutable world-scoped view.
// =============================================================================

/// Mutable, world-scoped view of [`Universe`] state.
///
/// Holds `&mut Universe` + a cached `world_id`. Mutations that need `&mut
/// World` resolve it on demand through `self.universe.world_mut(self.world_id)`
/// (single `DenseMap::get_mut`, O(1)). Cross-world mutations of universe-wide
/// state (`segment_to_world`, `next_segment`) are preserved.
pub struct WorldMut<'a> {
    universe: &'a mut Universe,
    world_id: WorldId,
}

impl<'a> WorldMut<'a> {
    /// Crate-private constructor. External callers use
    /// [`Universe::world_view_mut`].
    pub(super) fn new(universe: &'a mut Universe, world_id: WorldId) -> Option<Self> {
        // Liveness check; a missing world id is a caller bug we want to catch
        // at construction time so downstream methods can elide re-checks.
        universe.world(world_id)?;
        Some(Self { universe, world_id })
    }

    /// Returns this world's ID.
    #[inline]
    pub fn id(&self) -> WorldId {
        self.world_id
    }

    /// Reborrows as a [`WorldRef`] for read-only access.
    pub fn as_ref(&self) -> WorldRef<'_> {
        // Safe: world liveness was established at construction; Universe is
        // not removable and world removal is not supported in Phase 4.
        WorldRef::new(self.universe, self.world_id).expect("world missing under &mut WorldMut")
    }

    /// Crate-private escape hatch — returns `&mut World`.
    #[inline]
    pub(crate) fn world_data_mut(&mut self) -> &mut World {
        self.universe
            .world_mut(self.world_id)
            .expect("world missing under &mut WorldMut")
    }

    /// Crate-private escape hatch — returns `&mut Universe`. Used by helpers
    /// that must reach universe-level state (`segment_to_world`,
    /// `next_segment`, cross-segment locks).
    ///
    /// Unused in Session 1 (additive); Session 2+ wires this up.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn universe_mut(&mut self) -> &mut Universe {
        self.universe
    }

    #[inline]
    fn contains_segment(&self, segment: SegmentId) -> bool {
        self.universe.world_for_segment(segment) == Some(self.world_id)
    }

    // -------------------------------------------------------------------------
    // Segment lifecycle.
    // -------------------------------------------------------------------------

    pub fn add_segment(&mut self, segment: Segment) -> Result<SegmentId, AddSegmentError> {
        self.universe.add_segment(self.world_id, segment)
    }

    pub fn insert_segment(
        &mut self,
        id: SegmentId,
        segment: Segment,
    ) -> Result<(), AddSegmentError> {
        self.universe.insert_segment(self.world_id, id, segment)
    }

    /// Removes a segment from this world. Returns `false` if the segment
    /// isn't in this world (or doesn't exist).
    pub fn remove_segment(&mut self, segment: SegmentId) -> bool {
        if !self.contains_segment(segment) {
            return false;
        }
        self.universe.remove_segment(segment)
    }

    pub fn mutate_segment<F>(
        &mut self,
        segment: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, MutationError>>
    where
        F: FnOnce(&mut SegmentMutation<'_>),
    {
        if !self.contains_segment(segment) {
            return None;
        }
        self.universe.mutate_segment(segment, f)
    }

    // -------------------------------------------------------------------------
    // Power network CRUD.
    // -------------------------------------------------------------------------

    pub fn add_power_network(
        &mut self,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.universe
            .insert_power_network(self.world_id, id, network)
    }

    // -------------------------------------------------------------------------
    // Power node graph.
    // -------------------------------------------------------------------------

    /// Adds a new power node in this world. Returns the local node id; pair
    /// with [`WorldMut::id`] to form a `PowerNodeRef` if needed.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        self.world_data_mut().add_power_node()
    }

    pub fn remove_power_node(&mut self, node: PowerNodeRef) -> Result<(), PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut().remove_power_node(node.local)
    }

    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        if a.world != self.world_id || b.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        self.world_data_mut().connect_power_nodes(a.local, b.local)
    }

    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        if a.world != self.world_id || b.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        self.world_data_mut()
            .disconnect_power_nodes(a.local, b.local)
    }

    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeRef,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut()
            .attach_to_power_node(entity, node.local)
    }

    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        self.world_data_mut().detach_from_power(entity)
    }

    // -------------------------------------------------------------------------
    // Power entity lifecycle — passive generator.
    // -------------------------------------------------------------------------

    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.world_data_mut().add_passive_generator(output_per_tick)
    }

    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.world_data_mut().remove_passive_generator(id)
    }

    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut()
            .attach_passive_generator(id, node.local)
    }

    pub fn detach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.world_data_mut().detach_passive_generator(id)
    }

    // -------------------------------------------------------------------------
    // Power entity lifecycle — energy buffer.
    // -------------------------------------------------------------------------

    pub fn add_energy_buffer(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        self.world_data_mut().add_energy_buffer(capacity)
    }

    pub fn remove_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.world_data_mut().remove_energy_buffer(id)
    }

    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeRef,
    ) -> Result<(), EnergyBufferError> {
        if node.world != self.world_id {
            return Err(EnergyBufferError::NodeNotFound(node.local));
        }
        self.world_data_mut().attach_energy_buffer(id, node.local)
    }

    pub fn detach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.world_data_mut().detach_energy_buffer(id)
    }

    // -------------------------------------------------------------------------
    // Power entity lifecycle — passive consumer.
    // -------------------------------------------------------------------------

    pub fn add_passive_consumer(&mut self, power: CompactPower) -> PassiveConsumerId {
        self.world_data_mut().add_passive_consumer(power)
    }

    pub fn remove_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.world_data_mut().remove_passive_consumer(id)
    }

    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut()
            .attach_passive_consumer(id, node.local)
    }

    pub fn detach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.world_data_mut().detach_passive_consumer(id)
    }

    pub fn set_passive_consumer_power(
        &mut self,
        id: PassiveConsumerId,
        power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.world_data_mut().set_passive_consumer_power(id, power)
    }

    // -------------------------------------------------------------------------
    // Power entity lifecycle — active power buffer.
    // -------------------------------------------------------------------------

    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.world_data_mut()
            .add_active_power_buffer(capacity, charge_rate)
    }

    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.world_data_mut().remove_active_power_buffer(id)
    }

    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut()
            .attach_active_power_buffer(id, node.local)
    }

    pub fn detach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.world_data_mut().detach_active_power_buffer(id)
    }

    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        self.world_data_mut().drain_active_power_buffer(id, amount)
    }

    // -------------------------------------------------------------------------
    // Cyclic generators.
    // -------------------------------------------------------------------------

    pub fn add_cyclic_generator(
        &mut self,
        node: PowerNodeRef,
        cycle_id: crate::power::cycle::PowerCycleId,
        peak_power: CompactPower,
    ) -> Result<CyclicGeneratorId, PowerNodeError> {
        if node.world != self.world_id {
            return Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            });
        }
        self.world_data_mut()
            .add_cyclic_generator(node.local, cycle_id, peak_power)
    }

    pub fn remove_cyclic_generator(
        &mut self,
        id: CyclicGeneratorId,
    ) -> Result<(crate::power::cycle::PowerCycleId, CompactPower), PowerNodeError> {
        self.world_data_mut().remove_cyclic_generator(id)
    }
}

// =============================================================================
// Universe accessors — Session 1 uses `world_view` / `world_view_mut` names to
// avoid colliding with the existing `world(id) -> Option<&World>` accessors.
// Session 2 renames these to `world` / `world_mut` (breaking) once the old
// accessors are removed and `power_forwarding` is deleted.
// =============================================================================

impl Universe {
    /// Returns a world-scoped read view, or `None` if the world id is unknown.
    ///
    /// Session 1 additive API. In Session 2 this replaces the current
    /// [`Universe::world`] which returns `Option<&World>`.
    pub fn world_view(&self, id: WorldId) -> Option<WorldRef<'_>> {
        WorldRef::new(self, id)
    }

    /// Returns a world-scoped mutation view, or `None` if the world id is
    /// unknown.
    ///
    /// Session 1 additive API. In Session 2 this replaces the current
    /// [`Universe::world_mut`] which returns `Option<&mut World>`.
    pub fn world_view_mut(&mut self, id: WorldId) -> Option<WorldMut<'_>> {
        WorldMut::new(self, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn world_view_returns_facade_for_live_world() {
        let universe = Universe::new_sequential();
        let sole = universe.sole_world().expect("single-world test");
        let view = universe.world_view(sole).expect("world view");
        assert_eq!(view.id(), sole);
        assert_eq!(view.segment_count(), 0);
        assert_eq!(view.power_network_count(), 0);
    }

    #[test]
    fn segment_mismatch_rejects_cross_world_handles() {
        let mut universe = Universe::new_sequential();
        let world_a = universe.sole_world().unwrap();
        let _world_b = universe.add_world(WorldCoords::default());

        let view_a = universe.world_view(world_a).unwrap();
        // A SegmentId that belongs to neither world should be rejected.
        let fake_seg = SegmentId::new(u16::MAX - 1, 0);
        assert_eq!(view_a.factory_count(fake_seg), None);
        assert!(!view_a.contains_segment(fake_seg));
    }
}
