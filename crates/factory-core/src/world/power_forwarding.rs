//! Power API forwarding methods for `Universe`.
//!
//! Every method here is a thin wrapper that routes to the default world. The
//! `&self` wrappers go through [`Universe::default_world`] and the `&mut self`
//! wrappers go through [`Universe::default_world_mut`].
//!
//! Once multi-world execution lands (gh #93), callers will address a world
//! explicitly and these wrappers will either go away or become opinionated
//! "default world" helpers.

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
    PassiveConsumerId, PassiveGeneratorId, Power, PowerNetworkId, PowerNetworkRef, PowerNodeId,
    PowerNodeRef, PoweredEntityId, WorldId,
};

impl Universe {
    // =========================================================================
    // Energy Buffer Management
    // =========================================================================

    /// Creates a new energy buffer with the given capacity (Joules).
    pub fn add_energy_buffer(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        self.default_world_mut().add_energy_buffer(capacity)
    }

    /// Removes an energy buffer. If attached, detaches from its network first.
    pub fn remove_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        self.default_world_mut().remove_energy_buffer(id)
    }

    /// Attaches an energy buffer to a power node.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeId,
    ) -> Result<(), EnergyBufferError> {
        self.default_world_mut().attach_energy_buffer(id, node)
    }

    /// Detaches an energy buffer from its power node.
    pub fn detach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        self.default_world_mut().detach_energy_buffer(id)
    }

    /// Returns info about an energy buffer.
    pub fn energy_buffer_info(&self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        self.default_world().energy_buffer_info(id)
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(&self, id: EnergyBufferId) -> Option<CompactEnergy> {
        self.default_world().energy_buffer_charge(id)
    }

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    /// Creates a new passive consumer with the given drain rate.
    pub fn add_passive_consumer(&mut self, power: CompactPower) -> PassiveConsumerId {
        self.default_world_mut().add_passive_consumer(power)
    }

    /// Removes a passive consumer. If attached, detaches from its network first.
    pub fn remove_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        self.default_world_mut().remove_passive_consumer(id)
    }

    /// Updates the drain rate of a passive consumer.
    pub fn set_passive_consumer_power(
        &mut self,
        id: PassiveConsumerId,
        new_power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        self.default_world_mut()
            .set_passive_consumer_power(id, new_power)
    }

    /// Attaches a passive consumer to a power node.
    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.default_world_mut().attach_passive_consumer(id, node)
    }

    /// Returns info about a passive consumer.
    pub fn passive_consumer_info(&self, id: PassiveConsumerId) -> Option<PassiveConsumerInfo> {
        self.default_world().passive_consumer_info(id)
    }

    /// Detaches a passive consumer from its power node.
    pub fn detach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        self.default_world_mut().detach_passive_consumer(id)
    }

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    /// Creates a new active power buffer.
    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.default_world_mut()
            .add_active_power_buffer(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.default_world_mut().remove_active_power_buffer(id)
    }

    /// Attaches an active power buffer to a power node.
    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.default_world_mut()
            .attach_active_power_buffer(id, node)
    }

    /// Detaches an active power buffer from its power node.
    pub fn detach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        self.default_world_mut().detach_active_power_buffer(id)
    }

    /// Drains energy from an active power buffer.
    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        self.default_world_mut()
            .drain_active_power_buffer(id, amount)
    }

    /// Returns info about an active power buffer.
    pub fn active_power_buffer_info(
        &self,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        self.default_world().active_power_buffer_info(id)
    }

    /// Returns the current charge of an active power buffer.
    pub fn active_power_buffer_charge(&self, id: ActivePowerBufferId) -> Option<CompactEnergy> {
        self.default_world().active_power_buffer_charge(id)
    }

    // =========================================================================
    // Passive Generator Management
    // =========================================================================

    /// Creates a new passive generator with the given output rate.
    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.default_world_mut()
            .add_passive_generator(output_per_tick)
    }

    /// Removes a passive generator. If attached, detaches from its network first.
    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        self.default_world_mut().remove_passive_generator(id)
    }

    /// Attaches a passive generator to a power node.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        self.default_world_mut().attach_passive_generator(id, node)
    }

    /// Detaches a passive generator from its power node.
    pub fn detach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        self.default_world_mut().detach_passive_generator(id)
    }

    // =========================================================================
    // Cyclic Generator Management
    // =========================================================================

    /// Adds a cyclic generator bound to a power node.
    pub fn add_cyclic_generator(
        &mut self,
        node: PowerNodeId,
        cycle_id: PowerCycleId,
        peak_power: CompactPower,
    ) -> Result<CyclicGeneratorId, PowerNodeError> {
        self.default_world_mut()
            .add_cyclic_generator(node, cycle_id, peak_power)
    }

    /// Removes a cyclic generator. Subtracts its peak power from the network.
    pub fn remove_cyclic_generator(
        &mut self,
        id: CyclicGeneratorId,
    ) -> Result<(PowerCycleId, CompactPower), PowerNodeError> {
        self.default_world_mut().remove_cyclic_generator(id)
    }

    // =========================================================================
    // Power Node & Entity Attachment
    // =========================================================================

    /// Attaches an entity to a power node.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        self.default_world_mut().attach_to_power_node(entity, node)
    }

    /// Detaches an entity from power.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        self.default_world_mut().detach_from_power(entity)
    }

    /// Returns network statistics for a power node.
    pub fn power_node_stats(&self, node_id: PowerNodeId) -> Option<NetworkStats> {
        self.default_world().power_node_stats(node_id)
    }

    // =========================================================================
    // Power Node Graph Management
    // =========================================================================

    /// Adds a new power node.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        self.default_world_mut().add_power_node()
    }

    /// Removes a power node and all its connections.
    pub fn remove_power_node(&mut self, node_id: PowerNodeId) -> Result<(), PowerNodeError> {
        self.default_world_mut().remove_power_node(node_id)
    }

    /// Connects two power nodes. Computes cyclic intensities from the default world.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let cyclic_intensities = self.cyclic_intensities();
        self.default_world_mut()
            .connect_power_nodes(a, b, &cyclic_intensities)
    }

    /// Disconnects two power nodes. Computes cyclic intensities from the default world.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let cyclic_intensities = self.cyclic_intensities();
        self.default_world_mut()
            .disconnect_power_nodes(a, b, &cyclic_intensities)
    }

    // =========================================================================
    // Power Network Queries
    // =========================================================================

    /// Returns a reference to a power network.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<&PowerNetwork> {
        self.default_world().power_network(id)
    }

    /// Returns a mutable reference to a power network.
    pub fn power_network_mut(&mut self, id: PowerNetworkId) -> Option<&mut PowerNetwork> {
        self.default_world_mut().power_network_mut(id)
    }

    /// Returns the number of power networks.
    pub fn power_network_count(&self) -> usize {
        self.default_world().power_network_count()
    }

    /// Returns the satisfaction ratio for a power network (0-1024, where 1024 = 100%).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.default_world().power_satisfaction(network_id)
    }

    /// Returns the current power production for a network.
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.default_world().production(network_id)
    }

    /// Returns the total power consumption for a network.
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.default_world().consumption(network_id)
    }

    /// Returns the theoretical maximum capacity for a network.
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.default_world().capacity(network_id)
    }

    /// Gets which network an entity is currently on.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId> {
        self.default_world().network_for_entity(entity)
    }

    /// Gets all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> Vec<PowerNodeId> {
        self.default_world().nodes_in_network(network)
    }

    /// Gets all entities attached to a node.
    pub fn entities_on_node(&self, node: PowerNodeId) -> Vec<PoweredEntityId> {
        self.default_world().entities_on_node(node)
    }

    /// Inserts a pre-built power network at a specific ID.
    pub fn insert_power_network(
        &mut self,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        self.default_world_mut().insert_power_network(id, network)
    }

    // =========================================================================
    // Multi-world helpers
    //
    // These accept an explicit `WorldId` (or `PowerNodeRef` / `PowerNetworkRef`)
    // and route to the named world, unlike the default-world forwarders above.
    // =========================================================================

    /// Adds a new power node to the specified world. Returns a universe-scoped
    /// `PowerNodeRef`.
    pub fn add_power_node_in(&mut self, world: WorldId) -> PowerNodeRef {
        let local = self
            .worlds
            .get_mut(world)
            .expect("world not found")
            .add_power_node();
        PowerNodeRef::new(world, local)
    }

    /// Connects two power nodes in the same world. Errors with
    /// [`PowerNodeError::CrossWorldConnection`] if `a.world != b.world`.
    pub fn connect_power_nodes_ref(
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
            .worlds
            .get(a.world)
            .expect("world not found")
            .power_cycles
            .iter()
            .map(|c| c.intensity())
            .collect();
        self.worlds
            .get_mut(a.world)
            .expect("world not found")
            .connect_power_nodes(a.local, b.local, &cyclic_intensities)
    }

    /// Returns the network for a node in a given world, as a universe-scoped
    /// `PowerNetworkRef` preserving the world.
    pub fn network_for_node_ref(&self, node: PowerNodeRef) -> Option<PowerNetworkRef> {
        let world = self.worlds.get(node.world)?;
        world
            .power_node_graph
            .network_for_node(node.local)
            .map(|local| PowerNetworkRef::new(node.world, local))
    }

    /// Returns the satisfaction ratio (0-1024) for a power network in any world.
    pub fn power_satisfaction_ref(&self, network: PowerNetworkRef) -> u64 {
        self.worlds
            .get(network.world)
            .expect("world not found")
            .power_satisfaction(network.local)
    }

    /// Returns the current power production for a network in any world.
    pub fn production_ref(&self, network: PowerNetworkRef) -> Option<Power> {
        self.worlds
            .get(network.world)
            .expect("world not found")
            .production(network.local)
    }

    /// Returns the total power consumption for a network in any world.
    pub fn consumption_ref(&self, network: PowerNetworkRef) -> Option<Power> {
        self.worlds
            .get(network.world)
            .expect("world not found")
            .consumption(network.local)
    }
}
