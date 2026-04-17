//! Power API forwarding methods for `Universe`.
//!
//! Every method here threads an explicit `WorldId` (or a `PowerNodeRef` /
//! `PowerNetworkRef` whose `world` field carries it). Power state is
//! world-local (see `World` doc comment) — there is no implicit "default
//! world" routing here. Callers that want the universe's initial world can
//! get its id via `Universe::default_world_id()` and pass it explicitly.
//!
//! Cross-world Ref-based helpers (e.g. `connect_power_nodes`) reject
//! mismatched-world inputs with [`PowerNodeError::CrossWorldConnection`].

use super::orchestrator::{InsertError, Universe};
use crate::power::cycle::PowerCycleId;
use crate::power::{
    ActivePowerBufferError, ActivePowerBufferInfo, EnergyBufferError, EnergyBufferInfo,
    NetworkStats, PassiveConsumerError, PassiveConsumerInfo, PassiveGeneratorError,
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNetwork, PowerNodeError,
};
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, CyclicGeneratorId, EnergyBufferId,
    PassiveConsumerId, PassiveGeneratorId, Power, PowerNetworkId, PowerNetworkRef, PowerNodeRef,
    PoweredEntityId, WorldId,
};

impl Universe {
    // =========================================================================
    // Energy Buffer Management
    // =========================================================================

    /// Creates a new energy buffer in the specified world.
    pub fn add_energy_buffer(&mut self, world: WorldId, capacity: CompactEnergy) -> EnergyBufferId {
        self.world_mut(world)
            .expect("world not found")
            .add_energy_buffer(capacity)
    }

    /// Removes an energy buffer. If attached, detaches from its network first.
    pub fn remove_energy_buffer(
        &mut self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.world_mut(world)
            .expect("world not found")
            .remove_energy_buffer(id)
    }

    /// Attaches an energy buffer to a power node. Buffer must live in the same
    /// world as `node`.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeRef,
    ) -> Result<(), EnergyBufferError> {
        self.world_mut(node.world)
            .expect("world not found")
            .attach_energy_buffer(id, node.local)
    }

    /// Detaches an energy buffer from its power node.
    pub fn detach_energy_buffer(
        &mut self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.world_mut(world)
            .expect("world not found")
            .detach_energy_buffer(id)
    }

    /// Returns info about an energy buffer.
    pub fn energy_buffer_info(
        &self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Option<EnergyBufferInfo> {
        self.world(world)
            .expect("world not found")
            .energy_buffer_info(id)
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(
        &self,
        world: WorldId,
        id: EnergyBufferId,
    ) -> Option<CompactEnergy> {
        self.world(world)
            .expect("world not found")
            .energy_buffer_charge(id)
    }

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    /// Creates a new passive consumer in the specified world.
    pub fn add_passive_consumer(
        &mut self,
        world: WorldId,
        power: CompactPower,
    ) -> PassiveConsumerId {
        self.world_mut(world)
            .expect("world not found")
            .add_passive_consumer(power)
    }

    /// Removes a passive consumer.
    pub fn remove_passive_consumer(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.world_mut(world)
            .expect("world not found")
            .remove_passive_consumer(id)
    }

    /// Updates the consumption rate of a passive consumer.
    pub fn set_passive_consumer_power(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
        power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.world_mut(world)
            .expect("world not found")
            .set_passive_consumer_power(id, power)
    }

    /// Attaches a passive consumer to a power node. Consumer must live in the
    /// same world as `node`.
    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .attach_passive_consumer(id, node.local)
    }

    /// Returns info about a passive consumer.
    pub fn passive_consumer_info(
        &self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Option<PassiveConsumerInfo> {
        self.world(world)
            .expect("world not found")
            .passive_consumer_info(id)
    }

    /// Detaches a passive consumer from its power node.
    pub fn detach_passive_consumer(
        &mut self,
        world: WorldId,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.world_mut(world)
            .expect("world not found")
            .detach_passive_consumer(id)
    }

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    /// Creates a new active power buffer in the specified world.
    pub fn add_active_power_buffer(
        &mut self,
        world: WorldId,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.world_mut(world)
            .expect("world not found")
            .add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    pub fn remove_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.world_mut(world)
            .expect("world not found")
            .remove_active_power_buffer(id)
    }

    /// Attaches an active power buffer to a power node.
    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .attach_active_power_buffer(id, node.local)
    }

    /// Detaches an active power buffer from its power node.
    pub fn detach_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.world_mut(world)
            .expect("world not found")
            .detach_active_power_buffer(id)
    }

    /// Drains energy from an active power buffer.
    pub fn drain_active_power_buffer(
        &mut self,
        world: WorldId,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        self.world_mut(world)
            .expect("world not found")
            .drain_active_power_buffer(id, amount)
    }

    /// Returns info about an active power buffer.
    pub fn active_power_buffer_info(
        &self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        self.world(world)
            .expect("world not found")
            .active_power_buffer_info(id)
    }

    /// Returns the current charge of an active power buffer.
    pub fn active_power_buffer_charge(
        &self,
        world: WorldId,
        id: ActivePowerBufferId,
    ) -> Option<CompactEnergy> {
        self.world(world)
            .expect("world not found")
            .active_power_buffer_charge(id)
    }

    // =========================================================================
    // Passive Generator Management
    // =========================================================================

    /// Creates a new passive generator in the specified world.
    pub fn add_passive_generator(
        &mut self,
        world: WorldId,
        output_per_tick: CompactPower,
    ) -> PassiveGeneratorId {
        self.world_mut(world)
            .expect("world not found")
            .add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator. If attached, detaches from its network first.
    pub fn remove_passive_generator(
        &mut self,
        world: WorldId,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.world_mut(world)
            .expect("world not found")
            .remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeRef,
    ) -> Result<(), PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .attach_passive_generator(id, node.local)
    }

    /// Detaches a passive generator from its power node.
    pub fn detach_passive_generator(
        &mut self,
        world: WorldId,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.world_mut(world)
            .expect("world not found")
            .detach_passive_generator(id)
    }

    // =========================================================================
    // Cyclic Generator Management
    // =========================================================================

    /// Adds a cyclic generator bound to a power node.
    pub fn add_cyclic_generator(
        &mut self,
        node: PowerNodeRef,
        cycle_id: PowerCycleId,
        peak_power: CompactPower,
    ) -> Result<CyclicGeneratorId, PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .add_cyclic_generator(node.local, cycle_id, peak_power)
    }

    /// Removes a cyclic generator. Subtracts its peak power from the network.
    pub fn remove_cyclic_generator(
        &mut self,
        world: WorldId,
        id: CyclicGeneratorId,
    ) -> Result<(PowerCycleId, CompactPower), PowerNodeError> {
        self.world_mut(world)
            .expect("world not found")
            .remove_cyclic_generator(id)
    }

    // =========================================================================
    // Power Node & Entity Attachment
    // =========================================================================

    /// Attaches an entity to a power node.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeRef,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .attach_to_power_node(entity, node.local)
    }

    /// Detaches an entity from power.
    pub fn detach_from_power(
        &mut self,
        world: WorldId,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        self.world_mut(world)
            .expect("world not found")
            .detach_from_power(entity)
    }

    /// Returns network statistics for a power node.
    pub fn power_node_stats(&self, node: PowerNodeRef) -> Option<NetworkStats> {
        self.world(node.world)
            .expect("world not found")
            .power_node_stats(node.local)
    }

    // =========================================================================
    // Power Node Graph Management
    // =========================================================================

    /// Adds a new power node in the specified world. Returns a universe-scoped
    /// `PowerNodeRef`.
    pub fn add_power_node(&mut self, world: WorldId) -> PowerNodeRef {
        let local = self
            .world_mut(world)
            .expect("world not found")
            .add_power_node();
        PowerNodeRef::new(world, local)
    }

    /// Removes a power node and all its connections.
    pub fn remove_power_node(&mut self, node: PowerNodeRef) -> Result<(), PowerNodeError> {
        self.world_mut(node.world)
            .expect("world not found")
            .remove_power_node(node.local)
    }

    /// Connects two power nodes in the same world. Returns
    /// [`PowerNodeError::CrossWorldConnection`] if `a.world != b.world`.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        if a.world != b.world {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        let cyclic_intensities: Vec<u32> = self
            .world(a.world)
            .expect("world not found")
            .power_cycles
            .iter()
            .map(|c| c.intensity())
            .collect();
        self.world_mut(a.world)
            .expect("world not found")
            .connect_power_nodes(a.local, b.local, &cyclic_intensities)
    }

    /// Disconnects two power nodes in the same world.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeRef,
        b: PowerNodeRef,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        if a.world != b.world {
            return Err(PowerNodeError::CrossWorldConnection {
                a: a.world,
                b: b.world,
            });
        }
        let cyclic_intensities: Vec<u32> = self
            .world(a.world)
            .expect("world not found")
            .power_cycles
            .iter()
            .map(|c| c.intensity())
            .collect();
        self.world_mut(a.world)
            .expect("world not found")
            .disconnect_power_nodes(a.local, b.local, &cyclic_intensities)
    }

    // =========================================================================
    // Power Network Queries
    // =========================================================================

    /// Returns a reference to a power network.
    pub fn power_network(&self, network: PowerNetworkRef) -> Option<&PowerNetwork> {
        self.world(network.world)?.power_network(network.local)
    }

    /// Returns a mutable reference to a power network.
    pub fn power_network_mut(&mut self, network: PowerNetworkRef) -> Option<&mut PowerNetwork> {
        self.world_mut(network.world)?
            .power_network_mut(network.local)
    }

    /// Returns the number of power networks across all worlds.
    pub fn power_network_count(&self) -> usize {
        self.worlds_iter()
            .map(|(_, w)| w.power_network_count())
            .sum()
    }

    /// Returns the satisfaction ratio for a power network (0-1024, where
    /// 1024 = 100%).
    pub fn power_satisfaction(&self, network: PowerNetworkRef) -> u64 {
        self.world(network.world)
            .expect("world not found")
            .power_satisfaction(network.local)
    }

    /// Returns the current power production for a network.
    pub fn production(&self, network: PowerNetworkRef) -> Option<Power> {
        self.world(network.world)?.production(network.local)
    }

    /// Returns the total power consumption for a network.
    pub fn consumption(&self, network: PowerNetworkRef) -> Option<Power> {
        self.world(network.world)?.consumption(network.local)
    }

    /// Returns the theoretical maximum capacity for a network.
    pub fn capacity(&self, network: PowerNetworkRef) -> Option<Power> {
        self.world(network.world)?.capacity(network.local)
    }

    /// Gets which network an entity is currently on, in the specified world.
    pub fn network_for_entity(
        &self,
        world: WorldId,
        entity: PoweredEntityId,
    ) -> Option<PowerNetworkRef> {
        let local = self.world(world)?.network_for_entity(entity)?;
        Some(PowerNetworkRef::new(world, local))
    }

    /// Gets all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkRef) -> Vec<PowerNodeRef> {
        self.world(network.world)
            .map(|w| {
                w.nodes_in_network(network.local)
                    .into_iter()
                    .map(|local| PowerNodeRef::new(network.world, local))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Gets all entities attached to a node.
    pub fn entities_on_node(&self, node: PowerNodeRef) -> Vec<PoweredEntityId> {
        self.world(node.world)
            .map(|w| w.entities_on_node(node.local))
            .unwrap_or_default()
    }

    /// Inserts a pre-built power network at a specific ID in the specified world.
    pub fn insert_power_network(
        &mut self,
        world: WorldId,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.world_mut(world)
            .expect("world not found")
            .insert_power_network(id, network)
    }
}
