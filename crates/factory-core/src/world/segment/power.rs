//! Power satisfaction APIs for Segment.
//!
//! Contains methods for getting/setting power network satisfaction ratios,
//! power delivery tracking, and factory power queries.

use crate::power::{PowerBufferArrays, PowerNetwork};
use crate::world::power_api::{POWER_CHANGED_BIT, POWER_WAKE_BIT};
use factory_types::{FactoryId, PowerNetworkId, Ticks};
use std::collections::HashSet;

use super::Segment;

impl Segment {
    /// Returns a reference to the segment's consumer-agnostic power buffers
    /// (GH #191).
    pub fn power_buffer_arrays(&self) -> &PowerBufferArrays {
        &self.power_buffer_arrays
    }

    /// Returns a mutable reference to the segment's consumer-agnostic power
    /// buffers (GH #191).
    pub fn power_buffer_arrays_mut(&mut self) -> &mut PowerBufferArrays {
        &mut self.power_buffer_arrays
    }

    /// Sets the network satisfaction ratios for this segment.
    ///
    /// Called by Universe before each run() to cache satisfaction values.
    /// Index corresponds to PowerNetworkId.
    pub fn set_network_satisfactions(&mut self, satisfactions: &[u64]) {
        self.network_satisfactions.clear();
        self.network_satisfactions.extend_from_slice(satisfactions);
    }

    /// The cached satisfaction ratio (0..=`POWER_SCALE`) for one power
    /// network, as of the last wave-head cache refresh. `0` for a network id
    /// this segment has no cached entry for (matching the fill's semantics —
    /// an unknown network charges nothing). Render-surface read: the client
    /// power-buffer cache derives its interpolation fill rate from this, the
    /// same value [`PowerBufferArrays::fill_power_buffers`] scaled the
    /// wave-head charge by.
    pub fn network_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.network_satisfactions
            .get(network_id.0 as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Caches per-network satisfaction and `power_delivered` directly from
    /// shared `&PowerNetwork` references — same job as
    /// [`Self::set_network_satisfactions`] + [`Self::set_network_power_delivered`]
    /// on a precomputed `Vec<u64>` snapshot, but eliminates the orchestrator-side
    /// intermediate Vecs by reading the values straight off the network refs.
    ///
    /// Index corresponds to `PowerNetworkId.0`. Callers must construct
    /// `networks` so that gaps (network-id slots without a real network) are
    /// filled with `PowerNetwork::placeholder_full_satisfaction()` to preserve
    /// the `POWER_SCALE` default for orphaned consumer factories.
    pub fn cache_network_state_from_refs(
        &mut self,
        networks: &[&PowerNetwork],
        current_tick: Ticks,
    ) {
        self.network_satisfactions.clear();
        self.network_satisfactions.reserve(networks.len());
        self.network_power_delivered.clear();
        self.network_power_delivered.reserve(networks.len());
        for net in networks {
            self.network_satisfactions.push(net.satisfaction());
            self.network_power_delivered
                .push(net.power_delivered(current_tick));
        }
        self.network_power_delivered_set_by_world = true;
    }

    /// Returns the satisfaction ratio for a factory's power network.
    ///
    /// Power satisfaction is determined by `PowerRole`:
    /// - `PowerRole::consumer(power)` with `network_id: Some(id)` → lookup network satisfaction
    /// - `PowerRole::consumer(power)` with `network_id: None` → 0 (NoPower - no network attached)
    /// - `PowerRole::producer(power)` or `PowerRole::None` → POWER_SCALE (100%, power-independent)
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
        for fid in self.factory_arrays.alive_factory_ids() {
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
    /// Called by Universe before each run() to cache power accounting values.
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

    /// Called by Universe during the power phase before segment execution.
    ///
    /// `flags` is a per-network bit slice indexed by `network_id.0`:
    /// - `POWER_WAKE_BIT` — satisfaction increased; wake (consumer or producer)
    /// - `POWER_CHANGED_BIT` — satisfaction changed; mark consumers dirty
    pub fn wake_and_collect_power_changed(&mut self, flags: &[u8]) {
        let next_tick = self.current_tick + 1;

        // Disjoint borrows on FactoryArrays so we can iterate the alive bitmap
        // and reschedule wakes in a single pass — no scratch Vec of FactoryIds.
        let (alive, configs, wake_at_tick) = self.factory_arrays.power_wake_parts();
        let satisfaction_changed = &mut self.sync_satisfaction_changed;

        for idx in alive.iter_set_bits() {
            let config = &configs[idx];
            let Some(network_id) = config.network_id else {
                continue;
            };
            let f = flags.get(network_id.0 as usize).copied().unwrap_or(0);
            if f == 0 {
                continue;
            }
            if (f & POWER_WAKE_BIT) != 0
                && let Some(slot) = wake_at_tick.get_mut(idx)
                && *slot > next_tick
            {
                *slot = next_tick;
            }
            if (f & POWER_CHANGED_BIT) != 0 && config.power_role.is_consumer() {
                satisfaction_changed.set(idx);
            }
        }
    }
}
