//! Power satisfaction APIs for Segment.
//!
//! Contains methods for getting/setting power network satisfaction ratios,
//! power delivery tracking, and factory power queries.

use crate::power::StationPowerBuffers;
use crate::utils::WakeableArrays;
use factory_types::{FactoryId, PowerNetworkId};
use std::collections::HashSet;

use super::Segment;

impl Segment {
    /// Returns a reference to the segment's power buffers.
    pub fn power_buffers(&self) -> &StationPowerBuffers {
        &self.power_buffers
    }

    /// Returns a mutable reference to the segment's power buffers.
    pub fn power_buffers_mut(&mut self) -> &mut StationPowerBuffers {
        &mut self.power_buffers
    }

    /// Sets the network satisfaction ratios for this segment.
    ///
    /// Called by World before each run() to cache satisfaction values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_satisfactions(&mut self, satisfactions: &[u64]) {
        self.network_satisfactions.clear();
        self.network_satisfactions.extend_from_slice(satisfactions);
    }

    /// Returns the satisfaction ratio for a factory's power network.
    ///
    /// Power satisfaction is determined by `PowerRole`:
    /// - `PowerRole::consumer(watts)` with `network_id: Some(id)` → lookup network satisfaction
    /// - `PowerRole::consumer(watts)` with `network_id: None` → 0 (NoPower - no network attached)
    /// - `PowerRole::producer(watts)` or `PowerRole::None` → POWER_SCALE (100%, power-independent)
    ///
    /// Returns 0 if the factory's network doesn't exist (invalid state).
    pub fn factory_satisfaction(&self, factory_id: FactoryId) -> u64 {
        use crate::power::POWER_SCALE;

        if let Some(config) = self.factory_arrays.config(factory_id)
            && config.power_role.is_consumer()
        {
            // Consumer factory - must have a network to get power
            if let Some(network_id) = config.network_id {
                return self
                    .network_satisfactions
                    .get(network_id.0 as usize)
                    .copied()
                    .unwrap_or(0); // Non-existent network = 0% satisfaction
            } else {
                return 0; // Consumer with no network = NoPower
            }
        }
        POWER_SCALE // Not a consumer (None or Producer) = 100% satisfied
    }

    /// Returns consumer factory IDs that are on any of the given power networks.
    ///
    /// Used to find factories that need cache sync when network satisfaction changes.
    pub fn consumer_factories_on_networks(&self, networks: &[PowerNetworkId]) -> Vec<FactoryId> {
        if networks.is_empty() {
            return Vec::new();
        }
        let network_set: HashSet<PowerNetworkId> = networks.iter().copied().collect();
        let mut result = Vec::new();
        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId::new(i as u32, 0);
            if let Some(config) = self.factory_arrays.config(fid)
                && config.power_role.is_consumer()
                && config
                    .network_id
                    .is_some_and(|id| network_set.contains(&id))
            {
                result.push(fid);
            }
        }
        result
    }

    /// Sets the network power_delivered values for this segment.
    ///
    /// Called by World before each run() to cache power accounting values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_power_delivered(&mut self, power_delivered: &[u64]) {
        self.network_power_delivered.clear();
        self.network_power_delivered
            .extend_from_slice(power_delivered);
        self.network_power_delivered_set_by_world = true;
    }

    /// Returns the cumulative power delivered for a factory's power network.
    ///
    /// Returns 0 if the factory has no power requirement.
    pub fn factory_power_delivered(&self, factory_id: FactoryId) -> u64 {
        if let Some(config) = self.factory_arrays.config(factory_id)
            && let Some(network_id) = config.network_id
        {
            return self
                .network_power_delivered
                .get(network_id.0 as usize)
                .copied()
                .unwrap_or(0);
        }
        0 // No power requirement = no power tracking
    }

    /// Returns the power network ID for a factory, if it uses power.
    ///
    /// Convenience method for navigating from factory to its power network.
    /// Returns `None` if:
    /// - Factory ID is invalid
    /// - Factory has no power requirement (unpowered factory)
    pub fn factory_power_network(&self, factory_id: FactoryId) -> Option<PowerNetworkId> {
        self.factory_arrays
            .config(factory_id)
            .and_then(|c| c.network_id)
    }

    /// Called by World during the power phase before segment execution.
    pub fn wake_and_collect_power_changed(
        &mut self,
        networks_to_wake: &HashSet<PowerNetworkId>,
        networks_changed: &HashSet<PowerNetworkId>,
    ) {
        let next_tick = self.current_tick + 1;

        for i in 0..self.factory_arrays.len() {
            let fid = FactoryId::new(i as u32, 0);
            let Some(config) = self.factory_arrays.config(fid) else {
                continue;
            };
            let Some(network_id) = config.network_id else {
                continue;
            };
            let is_consumer = config.power_role.is_consumer();
            let should_wake = networks_to_wake.contains(&network_id);
            let changed = is_consumer && networks_changed.contains(&network_id);
            // Drop config borrow before mutable wake call
            if should_wake {
                self.factory_arrays.wake(fid, next_tick);
            }
            if changed {
                self.sync_satisfaction_changed.set(i);
            }
        }
    }
}
