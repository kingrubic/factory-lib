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
//! `FluidTankRef`, `PassiveFluidSourceRef`, `PoweredEntityId`) validates
//! membership via [`Universe::world_for_segment`] before delegating.
//! [`PowerNetworkRef`] and [`PowerNodeRef`] already carry `world` explicitly
//! and the check is a straight field comparison.
//!
//! ## Cross-world error convention
//!
//! Read methods return `None` (or an empty `Vec`) on mismatch.
//!
//! Mutation methods distinguish two failure modes:
//! - **`CrossWorld { segment | handle_world, facade_world }`** — segment /
//!   node lives in a *different* world. The new variant on each error enum
//!   (`PowerNodeError::EntityCrossWorld`, `EnergyBufferError::CrossWorld`,
//!   `FluidNodeError::CrossWorld`, `FluidNetworkError::CrossWorld`,
//!   `PassiveFluidSourceError::CrossWorld`, `SegmentEntityError::CrossWorld`,
//!   `DroneError::CrossWorld`) makes the cause distinguishable from a
//!   genuine "doesn't exist" miss.
//! - **`*NotFound` (legacy)** — segment / handle is unknown to *any* world
//!   (dangling ref, pre-`add_segment` bootstrap path, test fixture).
//!   Preserved as the existing variants so callers that intentionally
//!   pre-allocate handles before adding segments keep working.
//!
//! `attach_to_power_node` / `detach_from_power` follow the same split via
//! `PowerNodeError::EntityCrossWorld` for the entity-side; the node-side
//! uses `PowerNodeError::CrossWorldConnection`.
//!
//! Per-world slot-index IDs (`EnergyBufferId`, `PassiveConsumerId`,
//! `ActivePowerBufferId`, `PassiveGeneratorId`) route directly through the
//! per-world arrays and cannot cross-pollinate.

use std::sync::{Arc, Mutex};

use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, CyclicGeneratorId, EnergyBufferId,
    FactoryFluidPort, FactoryRef, FluidEntityId, FluidNetworkRef, FluidNodeId, FluidNodeRef,
    FluidRate, FluidTankId, FluidTankRef, FluidVolume, GlobalPosition, ItemType, PassiveConsumerId,
    PassiveFluidSourceId, PassiveGeneratorId, PowerNetworkId, PowerNetworkRef, PowerNodeId,
    PowerNodeRef, PoweredEntityId, RouterRef, SegmentId, SlotLimitConfigId, StationRef,
    StationSlotId, StorageRef, TransportMode, WorldCoords, WorldId,
};

use super::mutation::{CommitFailures, CommitResult, SegmentMutation};
use super::orchestrator::{AddSegmentError, InsertError, SegmentEntityError, Universe, World};
use super::segment::Segment;
use crate::drone::{DroneError, StationInfo};
use crate::fluid::{
    FluidConnectionMutationResult, FluidDisconnectionMutationResult, FluidFlushResult,
    FluidNetworkError, FluidNetworkStats, FluidNodeError, FluidNodeRemovalResult,
    PassiveFluidSourceError,
};
use crate::logistics::{MultiStack, ObservedStorageState, RouterInfo, Stack, StorageMode};
use crate::power::{
    ActivePowerBufferError, ActivePowerBufferInfo, EnergyBufferError, EnergyBufferInfo,
    NetworkStats, PassiveConsumerError, PassiveConsumerInfo, PassiveGeneratorError,
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNetwork, PowerNodeError,
};
use crate::production::factory::FactoryBufferPort;
use crate::production::{FactoryBufferInfo, FactoryStatus};

// =============================================================================
// WorldRef — immutable world-scoped view.
// =============================================================================

/// Immutable, world-scoped view of [`Universe`] state.
///
/// Constructed via [`Universe::world`]. Methods that take a cross-segment
/// reference (`FactoryRef`, `BeltRef`, …) return `None` on world-mismatch
/// instead of silently routing to a different world's data.
pub struct WorldRef<'a> {
    universe: &'a Universe,
    world_id: WorldId,
    world: &'a World,
}

impl<'a> WorldRef<'a> {
    /// Crate-private constructor. External callers use [`Universe::world`].
    pub(super) fn new(universe: &'a Universe, world_id: WorldId) -> Option<Self> {
        let world = universe.world_data(world_id)?;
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

    /// Returns the enclosing `&Universe`. Escape hatch for callers that
    /// need universe-level state while holding a `WorldRef` —
    /// `power_wire_validate` uses this to reach
    /// [`Universe::validate_*_ref`](Universe). Prefer the scoped
    /// methods on `WorldRef` where possible.
    #[inline]
    pub fn universe(&self) -> &Universe {
        self.universe
    }

    /// Returns this world's position in Universe coordinate space.
    #[inline]
    pub fn coords(&self) -> WorldCoords {
        self.world.coords()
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

    /// Current power production for a network (J/tick).
    pub fn production(&self, network: PowerNetworkRef) -> Option<factory_types::Power> {
        if network.world != self.world_id {
            return None;
        }
        self.world.production(network.local)
    }

    /// Total power consumption for a network (J/tick).
    pub fn consumption(&self, network: PowerNetworkRef) -> Option<factory_types::Power> {
        if network.world != self.world_id {
            return None;
        }
        self.world.consumption(network.local)
    }

    /// Theoretical maximum capacity for a network (J/tick).
    pub fn capacity(&self, network: PowerNetworkRef) -> Option<factory_types::Power> {
        if network.world != self.world_id {
            return None;
        }
        self.world.capacity(network.local)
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

    /// Returns the current intensity for a power cycle (0-1024).
    pub fn power_cycle_intensity(&self, id: crate::power::PowerCycleId) -> u32 {
        self.world.power_cycle_intensity(id)
    }

    /// Computes cyclic intensities from this world's power cycles, in
    /// `PowerCycleId` order.
    pub fn cyclic_intensities(&self) -> Vec<u32> {
        self.world
            .power_cycles
            .iter()
            .map(|c| c.intensity())
            .collect()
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
        // Reject only if the entity's segment lives in a different world.
        // Dangling segments (not in any world) fall through; the underlying
        // graph lookup returns `None` for them, which is the right answer.
        let PoweredEntityId::Factory(factory_ref) = entity;
        if let Some(entity_world) = self.universe.world_for_segment(factory_ref.segment)
            && entity_world != self.world_id
        {
            return None;
        }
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

    /// Signed per-tick pool level delta in mB (positive = filling,
    /// negative = draining). Used by client-side tank cache interpolation.
    pub fn fluid_pool_rate_per_tick(&self, network: FluidNetworkRef) -> Option<i64> {
        if !self.contains_segment(network.segment) {
            return None;
        }
        self.universe.fluid_pool_rate_per_tick(network)
    }

    /// Resolves a tank ref to the fluid network its node currently belongs to.
    /// Returns `None` for cross-world tanks, removed tanks, or tanks on nodes
    /// not attached to any network.
    pub fn fluid_tank_network(&self, tank: FluidTankRef) -> Option<FluidNetworkRef> {
        if !self.contains_segment(tank.segment) {
            return None;
        }
        self.universe.fluid_tank_network(tank)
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
    /// Crate-private constructor. External callers use [`Universe::world_mut`].
    pub(super) fn new(universe: &'a mut Universe, world_id: WorldId) -> Option<Self> {
        // Liveness check; a missing world id is a caller bug we want to catch
        // at construction time so downstream methods can elide re-checks.
        universe.world_data(world_id)?;
        Some(Self { universe, world_id })
    }

    /// Returns this world's ID.
    #[inline]
    pub fn id(&self) -> WorldId {
        self.world_id
    }

    /// Reborrows as a read-only [`WorldRef`].
    ///
    /// Named `view` rather than `as_ref` to avoid shadowing the
    /// [`std::convert::AsRef`] trait — `WorldMut` is not an `AsRef` impl, and
    /// the inherent name would silently win out over a future trait impl.
    pub fn view(&self) -> WorldRef<'_> {
        // Safe: world liveness was established at construction; Universe
        // is not removable and worlds cannot be removed today.
        WorldRef::new(self.universe, self.world_id).expect("world missing under &mut WorldMut")
    }

    /// Crate-private escape hatch — returns `&mut World`.
    #[inline]
    pub(crate) fn world_data_mut(&mut self) -> &mut World {
        self.universe
            .world_data_mut(self.world_id)
            .expect("world missing under &mut WorldMut")
    }

    /// Escape hatch — returns the enclosing `&Universe` by shared reference.
    /// Companion of [`Self::universe_mut`] for call sites that only need
    /// read access (factory-client's `ClientWorldMut::mutations()` uses
    /// this to hand a `&Universe` to `WorldMutationClient` without the
    /// `&*…universe_mut()` reborrow trick).
    #[inline]
    pub fn universe(&self) -> &Universe {
        self.universe
    }

    /// Escape hatch — returns the enclosing `&mut Universe`. Used by cache
    /// sync helpers in `factory-client` that must reach universe-level state
    /// (segment mutex lookups, `collect_network_satisfactions`, current tick)
    /// while holding a `WorldMut`. Callers reach *out* of world scope at
    /// their own risk; prefer the scoped methods on `WorldMut` when possible.
    #[inline]
    pub fn universe_mut(&mut self) -> &mut Universe {
        self.universe
    }

    #[inline]
    fn contains_segment(&self, segment: SegmentId) -> bool {
        self.universe.world_for_segment(segment) == Some(self.world_id)
    }

    // Helpers that pick the right "this segment isn't usable from this
    // facade" error variant: `CrossWorld` if the segment lives in a
    // *different* world, otherwise the legacy `*NotFound` variant for
    // dangling / unknown segments. Callers should invoke these only after
    // `!self.contains_segment(seg)` has returned true.

    fn fluid_node_segment_err(&self, segment: SegmentId) -> FluidNodeError {
        if self.universe.world_for_segment(segment).is_some() {
            FluidNodeError::CrossWorld {
                segment,
                facade_world: self.world_id,
            }
        } else {
            FluidNodeError::SegmentNotFound
        }
    }

    fn fluid_network_segment_err(&self, segment: SegmentId) -> FluidNetworkError {
        if self.universe.world_for_segment(segment).is_some() {
            FluidNetworkError::CrossWorld {
                segment,
                facade_world: self.world_id,
            }
        } else {
            FluidNetworkError::SegmentNotFound
        }
    }

    fn passive_fluid_source_segment_err(
        &self,
        segment: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> PassiveFluidSourceError {
        if self.universe.world_for_segment(segment).is_some() {
            PassiveFluidSourceError::CrossWorld {
                segment,
                facade_world: self.world_id,
            }
        } else {
            PassiveFluidSourceError::SourceNotFound(source_id)
        }
    }

    fn segment_entity_err(&self, segment: SegmentId) -> SegmentEntityError {
        if self.universe.world_for_segment(segment).is_some() {
            SegmentEntityError::CrossWorld {
                segment,
                facade_world: self.world_id,
            }
        } else {
            SegmentEntityError::SegmentNotFound(segment)
        }
    }

    fn drone_segment_err(&self, segment: SegmentId) -> DroneError {
        if self.universe.world_for_segment(segment).is_some() {
            DroneError::CrossWorld {
                segment,
                facade_world: self.world_id,
            }
        } else {
            DroneError::StationNotFound
        }
    }

    /// Validates `node` belongs to this world, returning the local
    /// [`PowerNodeId`] for delegation to `World`-level methods.
    fn check_node(&self, node: PowerNodeRef) -> Result<PowerNodeId, PowerNodeError> {
        if node.world != self.world_id {
            Err(PowerNodeError::CrossWorldConnection {
                a: node.world,
                b: self.world_id,
            })
        } else {
            Ok(node.local)
        }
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

    #[allow(clippy::result_large_err)]
    pub fn mutate_segment<F>(
        &mut self,
        segment: SegmentId,
        f: F,
    ) -> Option<Result<CommitResult, CommitFailures>>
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
        self.world_data_mut().insert_power_network(id, network)
    }

    /// Returns a mutable reference to a power network in this world. Returns
    /// `None` if the ref's world doesn't match this facade.
    pub fn power_network_mut(&mut self, network: PowerNetworkRef) -> Option<&mut PowerNetwork> {
        if network.world != self.world_id {
            return None;
        }
        self.world_data_mut().power_network_mut(network.local)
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
        let local = self.check_node(node)?;
        self.world_data_mut().remove_power_node(local)
    }

    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        // Two-node form keeps its original error shape (a.world vs b.world)
        // so the message names *both* worlds at issue rather than just one
        // node-vs-facade pair. `check_node` is the single-node helper.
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
        let node_local = self.check_node(node)?;
        // Reject only if the entity's segment belongs to a *different* world.
        // Dangling-segment refs (segment not in any world) fall through and
        // are handled by the underlying `World::attach_to_power_node`'s
        // intentional "allow attach when factory/segment doesn't exist"
        // path — required for test fixtures and pre-segment-add bootstrap.
        let PoweredEntityId::Factory(factory_ref) = entity;
        if let Some(entity_world) = self.universe.world_for_segment(factory_ref.segment)
            && entity_world != self.world_id
        {
            return Err(PowerNodeError::EntityCrossWorld {
                segment: factory_ref.segment,
                facade_world: self.world_id,
            });
        }
        self.world_data_mut()
            .attach_to_power_node(entity, node_local)
    }

    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        // Same semantics as `attach_to_power_node`: dangling-segment refs are
        // allowed; cross-world refs are rejected.
        let PoweredEntityId::Factory(factory_ref) = entity;
        if let Some(entity_world) = self.universe.world_for_segment(factory_ref.segment)
            && entity_world != self.world_id
        {
            return Err(PowerNodeError::EntityCrossWorld {
                segment: factory_ref.segment,
                facade_world: self.world_id,
            });
        }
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
        let local = self.check_node(node)?;
        self.world_data_mut().attach_passive_generator(id, local)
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
            return Err(EnergyBufferError::CrossWorld {
                handle_world: node.world,
                facade_world: self.world_id,
            });
        }
        // Note: EnergyBufferError doesn't share PowerNodeError's shape so the
        // `check_node` helper isn't applicable here; the inline check is the
        // only call site for `EnergyBufferError::CrossWorld`.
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
        let local = self.check_node(node)?;
        self.world_data_mut().attach_passive_consumer(id, local)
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
        let local = self.check_node(node)?;
        self.world_data_mut().attach_active_power_buffer(id, local)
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

    /// Registers a power cycle (solar, wind, etc.) on this world.
    pub fn add_power_cycle(
        &mut self,
        cycle: crate::power::PowerCycle,
    ) -> crate::power::PowerCycleId {
        self.world_data_mut().add_power_cycle(cycle)
    }

    pub fn add_cyclic_generator(
        &mut self,
        node: PowerNodeRef,
        cycle_id: crate::power::cycle::PowerCycleId,
        peak_power: CompactPower,
    ) -> Result<CyclicGeneratorId, PowerNodeError> {
        let local = self.check_node(node)?;
        self.world_data_mut()
            .add_cyclic_generator(local, cycle_id, peak_power)
    }

    pub fn remove_cyclic_generator(
        &mut self,
        id: CyclicGeneratorId,
    ) -> Result<(crate::power::cycle::PowerCycleId, CompactPower), PowerNodeError> {
        self.world_data_mut().remove_cyclic_generator(id)
    }

    // -------------------------------------------------------------------------
    // Fluid mutations. `FluidNetworkRef` / `FluidNodeRef` are segment-scoped;
    // validate the segment belongs to this world before delegating.
    // -------------------------------------------------------------------------

    pub fn flush_fluid_network(
        &mut self,
        network: FluidNetworkRef,
    ) -> Result<FluidFlushResult, FluidNetworkError> {
        if !self.contains_segment(network.segment) {
            return Err(self.fluid_network_segment_err(network.segment));
        }
        self.universe.flush_fluid_network(network)
    }

    pub fn add_fluid_node(
        &mut self,
        segment_id: SegmentId,
    ) -> Result<(FluidNodeRef, FluidNetworkRef), FluidNodeError> {
        if !self.contains_segment(segment_id) {
            return Err(self.fluid_node_segment_err(segment_id));
        }
        self.universe.add_fluid_node(segment_id)
    }

    pub fn remove_fluid_node(
        &mut self,
        node: FluidNodeRef,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        if !self.contains_segment(node.segment) {
            return Err(self.fluid_node_segment_err(node.segment));
        }
        self.universe.remove_fluid_node(node)
    }

    pub fn connect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if !self.contains_segment(a.segment) {
            return Err(self.fluid_node_segment_err(a.segment));
        }
        if !self.contains_segment(b.segment) {
            return Err(self.fluid_node_segment_err(b.segment));
        }
        self.universe.connect_fluid_nodes(a, b)
    }

    pub fn disconnect_fluid_nodes(
        &mut self,
        a: FluidNodeRef,
        b: FluidNodeRef,
    ) -> Result<FluidDisconnectionMutationResult, FluidNodeError> {
        if !self.contains_segment(a.segment) {
            return Err(self.fluid_node_segment_err(a.segment));
        }
        if !self.contains_segment(b.segment) {
            return Err(self.fluid_node_segment_err(b.segment));
        }
        self.universe.disconnect_fluid_nodes(a, b)
    }

    pub fn add_tank(
        &mut self,
        node: FluidNodeRef,
        capacity: FluidVolume,
    ) -> Result<FluidTankId, FluidNodeError> {
        if !self.contains_segment(node.segment) {
            return Err(self.fluid_node_segment_err(node.segment));
        }
        self.universe.add_tank(node, capacity)
    }

    pub fn remove_tank(
        &mut self,
        segment_id: SegmentId,
        tank_id: FluidTankId,
    ) -> Result<FluidVolume, FluidNodeError> {
        if !self.contains_segment(segment_id) {
            return Err(self.fluid_node_segment_err(segment_id));
        }
        self.universe.remove_tank(segment_id, tank_id)
    }

    pub fn add_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        rate: FluidRate,
    ) -> Result<PassiveFluidSourceId, FluidNodeError> {
        if !self.contains_segment(segment_id) {
            return Err(self.fluid_node_segment_err(segment_id));
        }
        self.universe.add_passive_fluid_source(segment_id, rate)
    }

    pub fn remove_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<FluidRate, PassiveFluidSourceError> {
        if !self.contains_segment(segment_id) {
            return Err(self.passive_fluid_source_segment_err(segment_id, source_id));
        }
        self.universe
            .remove_passive_fluid_source(segment_id, source_id)
    }

    pub fn attach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
        node: FluidNodeId,
    ) -> Result<(), FluidNodeError> {
        if !self.contains_segment(segment_id) {
            return Err(self.fluid_node_segment_err(segment_id));
        }
        self.universe
            .attach_passive_fluid_source(segment_id, source_id, node)
    }

    pub fn detach_passive_fluid_source(
        &mut self,
        segment_id: SegmentId,
        source_id: PassiveFluidSourceId,
    ) -> Result<(), PassiveFluidSourceError> {
        if !self.contains_segment(segment_id) {
            return Err(self.passive_fluid_source_segment_err(segment_id, source_id));
        }
        self.universe
            .detach_passive_fluid_source(segment_id, source_id)
    }

    pub fn connect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.fluid_node_segment_err(factory.segment));
        }
        if !self.contains_segment(junction.segment) {
            return Err(self.fluid_node_segment_err(junction.segment));
        }
        self.universe
            .connect_fluid_input(factory, input_index, junction)
    }

    pub fn disconnect_fluid_input(
        &mut self,
        factory: FactoryRef,
        input_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.fluid_node_segment_err(factory.segment));
        }
        self.universe.disconnect_fluid_input(factory, input_index)
    }

    pub fn connect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
        junction: FluidNodeRef,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.fluid_node_segment_err(factory.segment));
        }
        if !self.contains_segment(junction.segment) {
            return Err(self.fluid_node_segment_err(junction.segment));
        }
        self.universe
            .connect_fluid_output(factory, output_index, junction)
    }

    pub fn disconnect_fluid_output(
        &mut self,
        factory: FactoryRef,
        output_index: usize,
    ) -> Result<FluidNodeRemovalResult, FluidNodeError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.fluid_node_segment_err(factory.segment));
        }
        self.universe.disconnect_fluid_output(factory, output_index)
    }

    pub fn connect_factory_fluid_ports(
        &mut self,
        port_a: FactoryFluidPort,
        port_b: FactoryFluidPort,
    ) -> Result<FluidConnectionMutationResult, FluidNodeError> {
        if !self.contains_segment(port_a.segment()) {
            return Err(self.fluid_node_segment_err(port_a.segment()));
        }
        if !self.contains_segment(port_b.segment()) {
            return Err(self.fluid_node_segment_err(port_b.segment()));
        }
        self.universe.connect_factory_fluid_ports(port_a, port_b)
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
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_set_slot(storage, index, stack)
    }

    pub fn storage_take_slot(
        &mut self,
        storage: StorageRef,
        index: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_take_slot(storage, index)
    }

    pub fn storage_move_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_move_stack(storage, from, to)
    }

    pub fn storage_split_stack(
        &mut self,
        storage: StorageRef,
        from: usize,
        count: u16,
        to: usize,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_split_stack(storage, from, count, to)
    }

    pub fn storage_push_stacks(
        &mut self,
        storage: StorageRef,
        stacks: &[Stack],
    ) -> Result<Vec<Stack>, SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_push_stacks(storage, stacks)
    }

    pub fn storage_pull(
        &mut self,
        storage: StorageRef,
        max_stacks: u32,
        stack_size: u16,
    ) -> Result<Vec<MultiStack>, SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.storage_pull(storage, max_stacks, stack_size)
    }

    pub fn set_storage_mode(
        &mut self,
        storage: StorageRef,
        mode: StorageMode,
    ) -> Result<(), SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe.set_storage_mode(storage, mode)
    }

    pub fn set_storage_slot_limit_config_id(
        &mut self,
        storage: StorageRef,
        config_id: SlotLimitConfigId,
    ) -> Result<(), SegmentEntityError> {
        if !self.contains_segment(storage.segment) {
            return Err(self.segment_entity_err(storage.segment));
        }
        self.universe
            .set_storage_slot_limit_config_id(storage, config_id)
    }

    // -------------------------------------------------------------------------
    // Factory buffer mutations. `Universe::factory_buffer_*` take `&self`, but
    // we expose them on `WorldMut` for symmetry with other mutations.
    // -------------------------------------------------------------------------

    pub fn factory_buffer_push(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        stack: Stack,
    ) -> Result<u16, SegmentEntityError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.segment_entity_err(factory.segment));
        }
        self.universe.factory_buffer_push(factory, port, stack)
    }

    pub fn factory_buffer_pull(
        &mut self,
        factory: FactoryRef,
        port: FactoryBufferPort,
        count: u16,
    ) -> Result<Option<Stack>, SegmentEntityError> {
        if !self.contains_segment(factory.segment) {
            return Err(self.segment_entity_err(factory.segment));
        }
        self.universe.factory_buffer_pull(factory, port, count)
    }

    // -------------------------------------------------------------------------
    // Station mutations.
    // -------------------------------------------------------------------------

    /// Sets station coordinates. Silently no-ops when the segment is not in
    /// this world (matches `Universe::set_station_coords`'s no-op-on-missing
    /// segment behavior).
    pub fn set_station_coords(&mut self, station: StationRef, coords: GlobalPosition) {
        if !self.contains_segment(station.segment) {
            return;
        }
        self.universe.set_station_coords(station, coords);
    }

    pub fn set_station_drone_count(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        if !self.contains_segment(station.segment) {
            return Err(self.drone_segment_err(station.segment));
        }
        self.universe.set_station_drone_count(station, mode, count)
    }

    pub fn station_slot_add_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe
            .station_slot_add_items(station, slot, quantity)
    }

    pub fn station_slot_remove_items(
        &mut self,
        station: StationRef,
        slot: StationSlotId,
        quantity: u16,
    ) -> Option<u16> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe
            .station_slot_remove_items(station, slot, quantity)
    }

    pub fn add_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Option<u16> {
        if !self.contains_segment(station.segment) {
            return None;
        }
        self.universe.add_station_drones(station, mode, count)
    }

    pub fn remove_station_drones(
        &mut self,
        station: StationRef,
        mode: TransportMode,
        count: u16,
    ) -> Result<u16, DroneError> {
        if !self.contains_segment(station.segment) {
            return Err(self.drone_segment_err(station.segment));
        }
        self.universe.remove_station_drones(station, mode, count)
    }
}

// =============================================================================
// Universe accessors. `Universe::world` / `world_mut` return the world-
// scoped `WorldRef` / `WorldMut` facades; raw `Option<&World>` access
// is `pub(crate)` only via `world_data` / `world_data_mut`.
// =============================================================================

impl Universe {
    /// Returns a world-scoped read view, or `None` if the world id is unknown.
    pub fn world(&self, id: WorldId) -> Option<WorldRef<'_>> {
        WorldRef::new(self, id)
    }

    /// Returns a world-scoped mutation view, or `None` if the world id is
    /// unknown.
    pub fn world_mut(&mut self, id: WorldId) -> Option<WorldMut<'_>> {
        WorldMut::new(self, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn world_returns_facade_for_live_world() {
        let mut universe = Universe::new_sequential();
        universe.add_world(factory_types::WorldCoords::default());
        let sole = universe.sole_world().expect("single-world test");
        let view = universe.world(sole).expect("world view");
        assert_eq!(view.id(), sole);
        assert_eq!(view.segment_count(), 0);
        assert_eq!(view.power_network_count(), 0);
    }

    #[test]
    fn segment_mismatch_rejects_cross_world_handles() {
        let mut universe = Universe::new_sequential();
        universe.add_world(factory_types::WorldCoords::default());
        let world_a = universe.sole_world().unwrap();
        let _world_b = universe.add_world(WorldCoords::default());

        let view_a = universe.world(world_a).unwrap();
        // A SegmentId that belongs to neither world should be rejected.
        let fake_seg = SegmentId::new(u16::MAX - 1, 0);
        assert_eq!(view_a.factory_count(fake_seg), None);
        assert!(!view_a.contains_segment(fake_seg));
    }
}
