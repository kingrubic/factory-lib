//! Power network APIs for the Universe orchestrator.
//!
//! Power node graph management, energy buffer (battery) management,
//! generator CRUD, network merge/split reconciliation, and satisfaction
//! queries.
//!
//! ## Universe-level tombstoned SoA slot lifecycle invariants (#83)
//!
//! `EnergyBufferId`, `PassiveConsumerId`, `PassiveGeneratorId`,
//! `CyclicGeneratorId`, and `ActivePowerBufferId` are narrow `u32` slot
//! indices (post-#83). Each of the five SoA containers carries a per-slot
//! `generations: Vec<u16>` sidecar that is consulted only at wire ingress
//! via `Universe::validate_*_ref` + the corresponding `Validated*Ref` newtype.
//! Internal `is_valid` checks are pure liveness (`is_alive` bitmap).
//!
//! The `add` and `remove` methods are the only sanctioned slot-lifecycle
//! mutators. All other methods treat slot state as read-only. Any new
//! lifecycle-mutating method must update `is_alive`, `free_list`, and
//! `generations` in the same function body — a stale `generations[idx]`
//! that lagged a slot reuse would let a stale wire ref match the new
//! occupant and silently mutate the wrong entity.

use crate::power::cycle::PowerCycleId;
use crate::power::{
    ActivePowerBufferError, ActivePowerBufferInfo, EnergyBufferError, EnergyBufferInfo,
    NetworkStats, PassiveConsumerError, PassiveConsumerInfo, PassiveGeneratorError,
    PowerAttachResult, PowerConnectionMutationResult, PowerDetachResult,
    PowerDisconnectionMutationResult, PowerNetwork, PowerNodeError,
};
use crate::utils::packed_bitmap::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use crate::utils::soa_macros::impl_tombstoned_arrays;
use factory_types::{
    ActivePowerBufferId, CompactEnergy, CompactPower, CyclicGeneratorId, Energy, EnergyBufferId,
    FactoryRef, PassiveConsumerId, PassiveGeneratorId, Power, PowerNetworkId, PowerNodeId,
    PowerRemainder, PowerRole, PoweredEntityId, Ticks,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, RwLock};

use super::Universe;
use super::orchestrator::InsertError;

/// Sentinel: charge is pooled in the network (not locally owned).
pub(crate) const CHARGE_POOLED: CompactEnergy = CompactEnergy::MAX;

// =============================================================================
// Energy Buffer SoA
// =============================================================================

/// Bespoke tombstoned SoA for energy buffers (batteries): narrow `u32`
/// `EnergyBufferId` keys (universe-level scale) with a `PackedBitmap` liveness
/// bitmap and parallel `Vec` columns. See the module doc block for the
/// slot lifecycle invariants and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
///
/// Energy buffers contribute their capacity and charge to the network pool
/// when attached. When detached, they retain a proportional share.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) struct EnergyBufferArrays {
    // === TOMBSTONE TRACKING ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<u16>,
    pub(crate) dead_count: usize,
    pub(crate) free_list: BTreeSet<u32>,

    // === DATA ===
    /// Maximum capacity (Joules).
    pub(crate) capacity: Vec<CompactEnergy>,
    /// Current charge (Joules). `CHARGE_POOLED` when attached to network pool.
    pub(crate) charge: Vec<CompactEnergy>,
    /// Power node this buffer is attached to. `PowerNodeId::NONE` = unattached.
    pub(crate) node: Vec<PowerNodeId>,
}

impl EnergyBufferArrays {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.capacity[idx] = capacity;
            self.charge[idx] = 0;
            self.node[idx] = PowerNodeId::NONE;
            self.dead_count -= 1;
            EnergyBufferId::new(reuse_idx)
        } else {
            let idx = self.capacity.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.capacity.push(capacity);
            self.charge.push(0);
            self.node.push(PowerNodeId::NONE);
            EnergyBufferId::new(idx as u32)
        }
    }

    pub(crate) fn remove(&mut self, id: EnergyBufferId) -> bool {
        self.mark_removed(id)
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self) {
        let len = self.capacity.len();
        debug_assert_eq!(self.charge.len(), len);
        debug_assert_eq!(self.node.len(), len);
        self.sanity_check_tombstone_invariants(len);

        for idx in self.is_alive.iter_set_bits() {
            debug_assert!(
                self.charge[idx] <= self.capacity[idx] || self.charge[idx] == CHARGE_POOLED,
                "buffer[{}]: charge={} > capacity={} and not CHARGE_POOLED",
                idx,
                self.charge[idx],
                self.capacity[idx]
            );
        }
    }
}

impl_tombstoned_arrays!(
    EnergyBufferArrays,
    EnergyBufferId,
    narrow,
    u32,
    columns = [capacity, charge, node]
);

// =============================================================================
// Passive Consumer SoA
// =============================================================================

/// Bespoke tombstoned SoA for passive power consumers (always-on drains):
/// narrow `u32` `PassiveConsumerId` keys, `PackedBitmap` liveness, parallel
/// `Vec` columns. See the module doc block for slot lifecycle invariants
/// and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) struct PassiveConsumerArrays {
    // === TOMBSTONE TRACKING ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<u16>,
    pub(crate) dead_count: usize,
    pub(crate) free_list: BTreeSet<u32>,

    // === DATA ===
    /// Consumption rate (J/tick).
    pub(crate) power: Vec<CompactPower>,
    /// Power node this consumer is attached to. `PowerNodeId::NONE` = unattached.
    pub(crate) node: Vec<PowerNodeId>,
}

impl PassiveConsumerArrays {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, power: CompactPower) -> PassiveConsumerId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.power[idx] = power;
            self.node[idx] = PowerNodeId::NONE;
            self.dead_count -= 1;
            PassiveConsumerId::new(reuse_idx)
        } else {
            let idx = self.power.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.power.push(power);
            self.node.push(PowerNodeId::NONE);
            PassiveConsumerId::new(idx as u32)
        }
    }

    pub(crate) fn remove(&mut self, id: PassiveConsumerId) -> bool {
        self.mark_removed(id)
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self) {
        let len = self.power.len();
        debug_assert_eq!(self.node.len(), len);
        self.sanity_check_tombstone_invariants(len);
    }
}

impl_tombstoned_arrays!(
    PassiveConsumerArrays,
    PassiveConsumerId,
    narrow,
    u32,
    columns = [power, node]
);

// =============================================================================
// Passive Generator SoA
// =============================================================================

/// Bespoke tombstoned SoA for passive power generators (always-on supply):
/// narrow `u32` `PassiveGeneratorId` keys, `PackedBitmap` liveness, parallel
/// `Vec` columns. See the module doc block for slot lifecycle invariants
/// and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) struct PassiveGeneratorArrays {
    // === TOMBSTONE TRACKING ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<u16>,
    pub(crate) dead_count: usize,
    pub(crate) free_list: BTreeSet<u32>,

    // === DATA ===
    /// Output rate (J/tick).
    pub(crate) output: Vec<CompactPower>,
    /// Power node this generator is attached to. `PowerNodeId::NONE` = unattached.
    pub(crate) node: Vec<PowerNodeId>,
}

impl PassiveGeneratorArrays {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, output: CompactPower) -> PassiveGeneratorId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.output[idx] = output;
            self.node[idx] = PowerNodeId::NONE;
            self.dead_count -= 1;
            PassiveGeneratorId::new(reuse_idx)
        } else {
            let idx = self.output.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.output.push(output);
            self.node.push(PowerNodeId::NONE);
            PassiveGeneratorId::new(idx as u32)
        }
    }

    pub(crate) fn remove(&mut self, id: PassiveGeneratorId) -> bool {
        self.mark_removed(id)
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self) {
        let len = self.output.len();
        debug_assert_eq!(self.node.len(), len);
        self.sanity_check_tombstone_invariants(len);
    }
}

impl_tombstoned_arrays!(
    PassiveGeneratorArrays,
    PassiveGeneratorId,
    narrow,
    u32,
    columns = [output, node]
);

// =============================================================================
// Cyclic Generator SoA
// =============================================================================

/// Bespoke tombstoned SoA for cyclic power generators (solar, wind, etc.):
/// narrow `u32` `CyclicGeneratorId` keys, `PackedBitmap` liveness, parallel
/// `Vec` columns. See the module doc block for slot lifecycle invariants
/// and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) struct CyclicGeneratorArrays {
    // === TOMBSTONE TRACKING ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<u16>,
    pub(crate) dead_count: usize,
    pub(crate) free_list: BTreeSet<u32>,

    // === DATA ===
    /// Power cycle this generator belongs to.
    pub(crate) cycle_id: Vec<PowerCycleId>,
    /// Peak output rate (J/tick).
    pub(crate) peak_power: Vec<CompactPower>,
    /// Power node this generator is attached to. `PowerNodeId::NONE` = unattached.
    pub(crate) node: Vec<PowerNodeId>,
}

impl CyclicGeneratorArrays {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(
        &mut self,
        cycle_id: PowerCycleId,
        peak_power: CompactPower,
        node: PowerNodeId,
    ) -> CyclicGeneratorId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.cycle_id[idx] = cycle_id;
            self.peak_power[idx] = peak_power;
            self.node[idx] = node;
            self.dead_count -= 1;
            CyclicGeneratorId::new(reuse_idx)
        } else {
            let idx = self.cycle_id.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.cycle_id.push(cycle_id);
            self.peak_power.push(peak_power);
            self.node.push(node);
            CyclicGeneratorId::new(idx as u32)
        }
    }

    pub(crate) fn remove(&mut self, id: CyclicGeneratorId) -> bool {
        self.mark_removed(id)
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self) {
        let len = self.cycle_id.len();
        debug_assert_eq!(self.peak_power.len(), len);
        debug_assert_eq!(self.node.len(), len);
        self.sanity_check_tombstone_invariants(len);
    }
}

impl_tombstoned_arrays!(
    CyclicGeneratorArrays,
    CyclicGeneratorId,
    narrow,
    u32,
    columns = [cycle_id, peak_power, node]
);

// =============================================================================
// Active Power Buffer SoA
// =============================================================================

/// Bespoke tombstoned SoA for active power buffers (chargeable, externally
/// drainable): narrow `u32` `ActivePowerBufferId` keys, `PackedBitmap`
/// liveness, parallel `Vec` columns iterated every tick in
/// `fill_active_power_buffers`. See the module doc block for slot lifecycle
/// invariants and the atomicity contract in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
///
/// Active power buffers own their charge locally and charge from network
/// satisfaction each tick. Used for drone batteries, vehicle charges, etc.
#[derive(Clone, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub(crate) struct ActivePowerBufferArrays {
    // === TOMBSTONE TRACKING ===
    pub(crate) is_alive: PackedBitmap,
    pub(crate) generations: Vec<u16>,
    pub(crate) dead_count: usize,
    pub(crate) free_list: BTreeSet<u32>,

    // === HOT PATH (every tick in fill_active_power_buffers) ===
    /// Maximum capacity (Joules).
    pub(crate) capacity: Vec<CompactEnergy>,
    /// Charge rate (J/tick at 100% satisfaction).
    pub(crate) charge_rate: Vec<CompactPower>,
    /// Current local charge (Joules).
    pub(crate) charge: Vec<CompactEnergy>,
    /// Fractional energy accumulator (same pattern as StationPowerBuffers).
    pub(crate) energy_remainder: Vec<PowerRemainder>,
    /// Whether this buffer's charge demand is currently reported as online.
    pub(crate) is_charging_online: Vec<bool>,

    // === WARM PATH (attach/detach/info) ===
    /// Power node this buffer is attached to. `PowerNodeId::NONE` = unattached.
    pub(crate) node: Vec<PowerNodeId>,
}

impl ActivePowerBufferArrays {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        if let Some(reuse_idx) = self.free_list.pop_first() {
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].wrapping_add(1);
            self.is_alive.set(idx);
            self.capacity[idx] = capacity;
            self.charge[idx] = 0;
            self.energy_remainder[idx] = 0;
            self.is_charging_online[idx] = false;
            self.charge_rate[idx] = charge_rate;
            self.node[idx] = PowerNodeId::NONE;
            self.dead_count -= 1;
            ActivePowerBufferId::new(reuse_idx)
        } else {
            let idx = self.capacity.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.capacity.push(capacity);
            self.charge.push(0);
            self.energy_remainder.push(0);
            self.is_charging_online.push(false);
            self.charge_rate.push(charge_rate);
            self.node.push(PowerNodeId::NONE);
            ActivePowerBufferId::new(idx as u32)
        }
    }

    pub(crate) fn remove(&mut self, id: ActivePowerBufferId) -> bool {
        self.mark_removed(id)
    }

    #[cfg(feature = "sanity-check")]
    pub(crate) fn sanity_check(&self) {
        let len = self.capacity.len();
        debug_assert_eq!(self.charge.len(), len);
        debug_assert_eq!(self.energy_remainder.len(), len);
        debug_assert_eq!(self.is_charging_online.len(), len);
        debug_assert_eq!(self.charge_rate.len(), len);
        debug_assert_eq!(self.node.len(), len);
        self.sanity_check_tombstone_invariants(len);

        for idx in self.is_alive.iter_set_bits() {
            debug_assert!(
                self.charge[idx] <= self.capacity[idx],
                "active_buffer[{}]: charge={} > capacity={}",
                idx,
                self.charge[idx],
                self.capacity[idx]
            );
        }
    }
}

impl_tombstoned_arrays!(
    ActivePowerBufferArrays,
    ActivePowerBufferId,
    narrow,
    u32,
    columns = [
        capacity,
        charge_rate,
        charge,
        energy_remainder,
        is_charging_online,
        node
    ]
);

/// Computes a buffer's proportional share of the network pool.
///
/// `charge = pool_level * buffer_capacity / pool_capacity`
/// Uses u128 intermediate to avoid overflow for large pool levels.
fn proportional_charge(network: &PowerNetwork, buffer_capacity: CompactEnergy) -> CompactEnergy {
    let pool_capacity = network.pool_capacity();
    if pool_capacity == 0 {
        return 0;
    }
    ((network.pool_level() as u128 * buffer_capacity as u128) / pool_capacity as u128)
        as CompactEnergy
}

/// Wide variant of [`proportional_charge`] for aggregate capacities that may
/// exceed `CompactEnergy` (e.g. sum of all buffers moving during network split).
fn proportional_charge_wide(network: &PowerNetwork, buffer_capacity: Energy) -> Energy {
    let pool_capacity = network.pool_capacity();
    if pool_capacity == 0 {
        return 0;
    }
    ((network.pool_level() as u128 * buffer_capacity as u128) / pool_capacity as u128) as Energy
}

impl Universe {
    // =========================================================================
    // Sanity Checks
    // =========================================================================

    /// Verifies invariants of all power entity SoA arrays and network bookkeeping.
    ///
    /// Recomputes `online_fuel_capacity`, `online_consumption`, `passive_supply`,
    /// and `passive_consumption` per network from ground truth (iterating all
    /// factories and registered entities) and asserts they match the network's
    /// internal counters.  This catches transfer bugs in merge/split paths.
    #[cfg(feature = "sanity-check")]
    pub(super) fn sanity_check_power(&self) {
        self.energy_buffer_arrays.sanity_check();
        self.passive_consumer_arrays.sanity_check();
        self.active_power_buffer_arrays.sanity_check();
        self.passive_generator_arrays.sanity_check();
        self.cyclic_generator_arrays.sanity_check();

        // Recompute per-network bookkeeping from ground truth and compare.
        use std::collections::HashMap;

        let mut expected_online_consumption: HashMap<PowerNetworkId, Power> = HashMap::new();
        let mut expected_online_fuel: HashMap<PowerNetworkId, Power> = HashMap::new();
        let mut expected_registered_consumption: HashMap<PowerNetworkId, Power> = HashMap::new();
        let mut expected_theoretical_fuel: HashMap<PowerNetworkId, Power> = HashMap::new();

        // Walk all segments' factories to recompute power bookkeeping.
        // Theoretical (registered) counts include ALL networked factories.
        // Online counts only include mid-cycle factories.
        // Also includes station charging demand and active buffer charging demand.
        for segment_arc in self.segments.values() {
            let seg = segment_arc.lock().expect("segment lock poisoned");
            let fa = seg.factory_arrays();
            for fid in fa.alive_factory_ids() {
                let Some(config) = fa.config(fid) else {
                    continue;
                };
                let Some(network_id) = config.network_id else {
                    continue;
                };
                // Theoretical capacity: all networked factories (regardless of online state)
                match config.power_role {
                    PowerRole::Consumer { power } => {
                        *expected_registered_consumption
                            .entry(network_id)
                            .or_default() += power;
                    }
                    PowerRole::Producer { power } => {
                        *expected_theoretical_fuel.entry(network_id).or_default() += power;
                    }
                    PowerRole::None => {}
                }
                // Online capacity: only mid-cycle factories
                if !fa.is_online(fid) {
                    continue;
                }
                match config.power_role {
                    PowerRole::Consumer { power } => {
                        *expected_online_consumption.entry(network_id).or_default() += power;
                    }
                    PowerRole::Producer { power } => {
                        *expected_online_fuel.entry(network_id).or_default() += power;
                    }
                    PowerRole::None => {}
                }
            }

            // Station charging demand (drone stations consume power while charging)
            for (network_id, demand) in seg.power_buffers().online_charging_demand() {
                *expected_online_consumption.entry(network_id).or_default() += demand;
            }
        }

        // Active power buffer charging demand
        for idx in self.active_power_buffer_arrays.is_alive.iter_set_bits() {
            if self.active_power_buffer_arrays.is_charging_online[idx] {
                let node_id = self.active_power_buffer_arrays.node[idx];
                if let Some(network_id) = self.power_node_graph.network_for_node(node_id) {
                    *expected_online_consumption.entry(network_id).or_default() +=
                        self.active_power_buffer_arrays.charge_rate[idx] as Power;
                }
            }
        }

        // Recompute passive_supply per network from node_passive_generators
        let mut expected_passive_supply: HashMap<PowerNetworkId, Power> = HashMap::new();
        for (node_id, gen_ids) in self.node_passive_generators.iter() {
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id) {
                for &gen_id in gen_ids {
                    if self.passive_generator_arrays.is_alive.get(gen_id.idx()) {
                        *expected_passive_supply.entry(network_id).or_default() +=
                            self.passive_generator_arrays.output[gen_id.idx()] as Power;
                    }
                }
            }
        }

        // Recompute passive_consumption per network from node_passive_consumers
        let mut expected_passive_consumption: HashMap<PowerNetworkId, Power> = HashMap::new();
        for (node_id, consumer_ids) in self.node_passive_consumers.iter() {
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id) {
                for &cid in consumer_ids {
                    if self.passive_consumer_arrays.is_alive.get(cid.idx()) {
                        *expected_passive_consumption.entry(network_id).or_default() +=
                            self.passive_consumer_arrays.power[cid.idx()] as Power;
                    }
                }
            }
        }

        // Compare against each live network's internal counters.
        // Skip dead networks (absorbed during merge, no nodes map to them).
        let live_networks = self.power_node_graph.all_networks();
        for (network_id, network_arc) in self.power_networks.iter() {
            if !live_networks.contains(&network_id) {
                continue;
            }
            let net = network_arc.read().expect("network lock poisoned");
            let exp_consumption = expected_online_consumption
                .get(&network_id)
                .copied()
                .unwrap_or(0);
            let exp_fuel = expected_online_fuel.get(&network_id).copied().unwrap_or(0);
            let exp_passive = expected_passive_supply
                .get(&network_id)
                .copied()
                .unwrap_or(0);
            let exp_passive_consumption = expected_passive_consumption
                .get(&network_id)
                .copied()
                .unwrap_or(0);
            let exp_registered = expected_registered_consumption
                .get(&network_id)
                .copied()
                .unwrap_or(0);
            let exp_theoretical_fuel = expected_theoretical_fuel
                .get(&network_id)
                .copied()
                .unwrap_or(0);

            debug_assert_eq!(
                net.online_consumption(),
                exp_consumption,
                "network {:?}: online_consumption mismatch (expected {} from factories, got {})",
                network_id,
                exp_consumption,
                net.online_consumption()
            );
            debug_assert_eq!(
                net.online_fuel_capacity(),
                exp_fuel,
                "network {:?}: online_fuel_capacity mismatch (expected {} from factories, got {})",
                network_id,
                exp_fuel,
                net.online_fuel_capacity()
            );
            debug_assert_eq!(
                net.passive_supply(),
                exp_passive,
                "network {:?}: passive_supply mismatch (expected {} from generators, got {})",
                network_id,
                exp_passive,
                net.passive_supply()
            );
            debug_assert_eq!(
                net.passive_consumption(),
                exp_passive_consumption,
                "network {:?}: passive_consumption mismatch (expected {} from consumers, got {})",
                network_id,
                exp_passive_consumption,
                net.passive_consumption()
            );
            debug_assert_eq!(
                net.registered_consumption(),
                exp_registered,
                "network {:?}: registered_consumption mismatch (expected {} from factories, got {})",
                network_id,
                exp_registered,
                net.registered_consumption()
            );
            debug_assert_eq!(
                net.theoretical_fuel_supply(),
                exp_theoretical_fuel,
                "network {:?}: theoretical_fuel_supply mismatch (expected {} from factories, got {})",
                network_id,
                exp_theoretical_fuel,
                net.theoretical_fuel_supply()
            );
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub(super) fn sanity_check_power(&self) {}

    // =========================================================================
    // Power Network CRUD
    // =========================================================================

    /// Inserts a power network with a specific ID (for client sync).
    ///
    /// Grows `power_network_generations` in lockstep so subsequent
    /// `PowerNetAlloc::allocate` calls see a consistent sidecar length.
    pub fn insert_power_network(
        &mut self,
        id: PowerNetworkId,
        network: PowerNetwork,
    ) -> Result<(), InsertError<PowerNetworkId>> {
        if self.power_networks.contains_key(id) {
            return Err(InsertError { id });
        }
        self.power_networks
            .insert(id, Arc::new(RwLock::new(network)));
        let idx = id.idx();
        if self.power_network_generations.len() <= idx {
            self.power_network_generations.resize(idx + 1, 0);
        }
        Ok(())
    }

    /// Returns an Arc to a power network for locking.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<Arc<RwLock<PowerNetwork>>> {
        self.power_networks.get(id).cloned()
    }

    /// Returns the number of power networks in the universe.
    pub fn power_network_count(&self) -> usize {
        self.power_networks.len()
    }

    // =========================================================================
    // Power Node Graph APIs
    // =========================================================================

    /// Add a new power node. Returns the node ID.
    /// The node is created in its own singleton network.
    pub fn add_power_node(&mut self) -> PowerNodeId {
        let mut alloc = crate::power::PowerNetAlloc::new(
            &mut self.power_networks,
            &mut self.power_network_generations,
        );
        // `PowerNetAlloc::allocate` materializes an empty `PowerNetwork`
        // inside the DenseMap at the allocated id, so no follow-up
        // `entry(..).or_insert_with(..)` is needed here.
        self.power_node_graph.add_node(&mut alloc)
    }

    /// Remove a power node and all its connections.
    /// Attached entities become unpowered. May cause network splits.
    pub fn remove_power_node(&mut self, node_id: PowerNodeId) -> Result<(), PowerNodeError> {
        // Detach any energy buffers on this node before removal
        let network_id = self.power_node_graph.network_for_node(node_id);
        let buffers_on_node = self.node_buffers.remove(node_id).unwrap_or_default();

        for &buf_id in &buffers_on_node {
            debug_assert!(self.energy_buffer_arrays.is_valid(buf_id));
            let idx = buf_id.idx();
            let buf_capacity = self.energy_buffer_arrays.capacity[idx];

            let retained = network_id
                .and_then(|nid| self.power_networks.get(nid))
                .map(|net| {
                    let mut net = net.write().expect("network lock poisoned");
                    let charge = proportional_charge(&net, buf_capacity);
                    net.remove_buffer_energy(charge as Energy);
                    net.remove_buffer_capacity(buf_capacity as Energy);
                    charge
                })
                .unwrap_or(0);

            self.energy_buffer_arrays.charge[idx] = retained;
            self.energy_buffer_arrays.node[idx] = PowerNodeId::NONE;
        }

        // Detach passive consumers on this node before removal
        let consumers_on_node = self
            .node_passive_consumers
            .remove(node_id)
            .unwrap_or_default();
        for &consumer_id in &consumers_on_node {
            debug_assert!(self.passive_consumer_arrays.is_valid(consumer_id));
            let idx = consumer_id.idx();
            if let Some(nid) = network_id
                && let Some(net) = self.power_networks.get(nid)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_passive_consumption(self.passive_consumer_arrays.power[idx] as Power);
            }
            self.passive_consumer_arrays.node[idx] = PowerNodeId::NONE;
        }

        // Detach active power buffers on this node before removal
        let active_bufs_on_node = self.node_active_buffers.remove(node_id).unwrap_or_default();
        for &buf_id in &active_bufs_on_node {
            debug_assert!(self.active_power_buffer_arrays.is_valid(buf_id));
            let idx = buf_id.idx();
            if self.active_power_buffer_arrays.is_charging_online[idx] {
                if let Some(nid) = network_id
                    && let Some(net) = self.power_networks.get(nid)
                {
                    net.read()
                        .expect("power network lock poisoned")
                        .report_consumer_offline(
                            self.active_power_buffer_arrays.charge_rate[idx] as Power,
                        );
                }
                self.active_power_buffer_arrays.is_charging_online[idx] = false;
            }
            self.active_power_buffer_arrays.node[idx] = PowerNodeId::NONE;
            // Charge is retained locally
        }

        // Detach passive generators on this node before removal
        let passive_gens_on_node = self
            .node_passive_generators
            .remove(node_id)
            .unwrap_or_default();
        for &gen_id in &passive_gens_on_node {
            debug_assert!(self.passive_generator_arrays.is_valid(gen_id));
            let idx = gen_id.idx();
            if let Some(nid) = network_id
                && let Some(net) = self.power_networks.get(nid)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_passive_generator(self.passive_generator_arrays.output[idx] as Power);
            }
            self.passive_generator_arrays.node[idx] = PowerNodeId::NONE;
        }

        // Detach cyclic generators on this node before removal
        let cyclic_gens_on_node = self
            .node_cyclic_generators
            .remove(node_id)
            .unwrap_or_default();
        for &gen_id in &cyclic_gens_on_node {
            debug_assert!(self.cyclic_generator_arrays.is_valid(gen_id));
            let idx = gen_id.idx();
            if let Some(nid) = network_id
                && let Some(net) = self.power_networks.get(nid)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_cyclic_generator(
                        self.cyclic_generator_arrays.cycle_id[idx],
                        self.cyclic_generator_arrays.peak_power[idx] as Power,
                    );
            }
            self.cyclic_generator_arrays.node[idx] = PowerNodeId::NONE;
        }

        let mut alloc = crate::power::PowerNetAlloc::new(
            &mut self.power_networks,
            &mut self.power_network_generations,
        );
        let removal = self.power_node_graph.remove_node(node_id, &mut alloc)?;

        // Handle network splits: recompute_networks_for_components assigns NEW IDs
        // to ALL surviving components, so the old network ID is now orphaned.
        if !removal.resulting_networks.is_empty() {
            self.reconcile_node_removal_split(removal.old_network, &removal.resulting_networks);
        }

        Ok(())
    }

    /// Reconciles power state after a node removal causes the old network to be
    /// replaced by one or more new network IDs.
    ///
    /// The first resulting network inherits the old PowerNetwork object (re-keyed).
    /// Additional networks (from splits) get fresh PowerNetwork objects with their
    /// share of online consumption and buffer pools transferred from the heir.
    fn reconcile_node_removal_split(
        &mut self,
        old_network: PowerNetworkId,
        resulting_networks: &[PowerNetworkId],
    ) {
        let heir_network = resulting_networks[0];
        let split_networks = &resulting_networks[1..];

        // Re-key old PowerNetwork → heir
        if let Some(old_net) = self.power_networks.remove(old_network) {
            self.power_networks.insert(heir_network, old_net);
        }

        // Remap all factories on the heir network (old_network → heir_network)
        for segment in self.segments.values() {
            let mut seg = segment.lock().expect("segment lock poisoned");
            seg.factory_arrays
                .remap_power_network(old_network, heir_network);
        }

        // Handle each split-off component
        for &new_network in split_networks {
            // Create a fresh PowerNetwork for the split-off component
            self.power_networks
                .entry(new_network)
                .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));

            let mut online_consumption_moving: Power = 0;
            let mut online_fuel_capacity_moving: Power = 0;
            let mut registered_consumption_moving: Power = 0;
            let mut theoretical_fuel_moving: Power = 0;

            let nodes_in_new = self.power_node_graph.nodes_in_network(new_network);
            for node_id in &nodes_in_new {
                let entities = self.power_node_graph.entities_on_node(*node_id);
                for entity in entities {
                    let PoweredEntityId::Factory(factory_ref) = entity;
                    // Track theoretical consumption/production for ALL factories moving
                    if let Some(power) = self.get_factory_consumption(factory_ref) {
                        registered_consumption_moving += power;
                    } else if let Some(power) = self.get_factory_production(factory_ref) {
                        theoretical_fuel_moving += power;
                    }
                    if self.is_factory_online(factory_ref) {
                        if let Some(energy) = self.get_factory_consumption(factory_ref)
                            && energy > 0
                        {
                            online_consumption_moving += energy;
                        }
                        if let Some(power) = self.get_factory_production(factory_ref)
                            && power > 0
                        {
                            online_fuel_capacity_moving += power;
                        }
                    }
                    self.sync_factory_network(factory_ref, Some(new_network));
                }
            }

            // Include active buffer charging demand in online_consumption transfer
            for &node_id in &nodes_in_new {
                if let Some(buf_ids) = self.node_active_buffers.get(node_id) {
                    for &buf_id in buf_ids {
                        debug_assert!(self.active_power_buffer_arrays.is_valid(buf_id));
                        let idx = buf_id.idx();
                        if self.active_power_buffer_arrays.is_charging_online[idx] {
                            online_consumption_moving +=
                                self.active_power_buffer_arrays.charge_rate[idx] as Power;
                        }
                    }
                }
            }

            // Transfer online consumption (factories + active buffers)
            if online_consumption_moving > 0 {
                if let Some(old_net) = self.power_networks.get(heir_network) {
                    old_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_consumer_offline(online_consumption_moving);
                }
                if let Some(new_net) = self.power_networks.get(new_network) {
                    new_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_consumer_online(online_consumption_moving);
                }
            }

            // Transfer online fuel capacity (mid-cycle fuel generators)
            if online_fuel_capacity_moving > 0 {
                if let Some(old_net) = self.power_networks.get(heir_network) {
                    old_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_capacity_offline(online_fuel_capacity_moving);
                }
                if let Some(new_net) = self.power_networks.get(new_network) {
                    new_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_capacity_online(online_fuel_capacity_moving);
                }
            }

            // Transfer theoretical consumption/production from heir to new network
            self.transfer_theoretical_power(
                heir_network,
                new_network,
                registered_consumption_moving,
                theoretical_fuel_moving,
            );

            // Transfer passive consumption for passive consumers on moved nodes
            let mut passive_consumption_moving: Power = 0;
            for &node_id in &nodes_in_new {
                if let Some(consumer_ids) = self.node_passive_consumers.get(node_id) {
                    for &consumer_id in consumer_ids {
                        debug_assert!(self.passive_consumer_arrays.is_valid(consumer_id));
                        passive_consumption_moving +=
                            self.passive_consumer_arrays.power[consumer_id.idx()] as Power;
                    }
                }
            }
            if passive_consumption_moving > 0 {
                if let Some(old_net) = self.power_networks.get(heir_network) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_passive_consumption(passive_consumption_moving);
                }
                if let Some(new_net) = self.power_networks.get(new_network) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_passive_consumption(passive_consumption_moving);
                }
            }

            // Transfer passive generator supply for generators on moved nodes
            let mut passive_supply_moving: Power = 0;
            for &node_id in &nodes_in_new {
                if let Some(gen_ids) = self.node_passive_generators.get(node_id) {
                    for &gen_id in gen_ids {
                        debug_assert!(self.passive_generator_arrays.is_valid(gen_id));
                        passive_supply_moving +=
                            self.passive_generator_arrays.output[gen_id.idx()] as Power;
                    }
                }
            }
            if passive_supply_moving > 0 {
                if let Some(old_net) = self.power_networks.get(heir_network) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_passive_generator(passive_supply_moving);
                }
                if let Some(new_net) = self.power_networks.get(new_network) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_passive_generator(passive_supply_moving);
                }
            }

            // Transfer cyclic generator supply for generators on moved nodes
            let mut cyclic_supply_moving: Vec<(PowerCycleId, Power)> = Vec::new();
            for &node_id in &nodes_in_new {
                if let Some(gen_ids) = self.node_cyclic_generators.get(node_id) {
                    for &gen_id in gen_ids {
                        debug_assert!(self.cyclic_generator_arrays.is_valid(gen_id));
                        let idx = gen_id.idx();
                        let cycle_id = self.cyclic_generator_arrays.cycle_id[idx];
                        let peak = self.cyclic_generator_arrays.peak_power[idx] as Power;
                        // Aggregate by cycle_id
                        if let Some(entry) = cyclic_supply_moving
                            .iter_mut()
                            .find(|(id, _)| *id == cycle_id)
                        {
                            entry.1 += peak;
                        } else {
                            cyclic_supply_moving.push((cycle_id, peak));
                        }
                    }
                }
            }
            for &(cycle_id, peak) in &cyclic_supply_moving {
                if let Some(old_net) = self.power_networks.get(heir_network) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_cyclic_generator(cycle_id, peak);
                }
                if let Some(new_net) = self.power_networks.get(new_network) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_cyclic_generator(cycle_id, peak);
                }
            }

            // Transfer buffer pool shares for buffers on nodes that moved
            let nodes_set: HashSet<PowerNodeId> = nodes_in_new.into_iter().collect();
            let mut capacity_moving: Energy = 0;
            for &node_id in &nodes_set {
                if let Some(buf_ids) = self.node_buffers.get(node_id) {
                    for &buf_id in buf_ids {
                        debug_assert!(self.energy_buffer_arrays.is_valid(buf_id));
                        capacity_moving +=
                            self.energy_buffer_arrays.capacity[buf_id.idx()] as Energy;
                    }
                }
            }

            if capacity_moving > 0 {
                let charge_moving = self
                    .power_networks
                    .get(heir_network)
                    .map(|n| {
                        let mut net = n.write().expect("network lock poisoned");
                        let charge = proportional_charge_wide(&net, capacity_moving);
                        net.remove_buffer_energy(charge);
                        net.remove_buffer_capacity(capacity_moving);
                        charge
                    })
                    .unwrap_or(0);

                if let Some(new_net) = self.power_networks.get(new_network) {
                    let mut net = new_net.write().expect("network lock poisoned");
                    net.add_buffer_capacity(capacity_moving);
                    net.add_buffer_energy(charge_moving);
                }
            }
        }
    }

    /// Connect two power nodes. If they were in different networks, the networks merge.
    /// Automatically updates all factory configs to reflect the merged network.
    /// Returns affected factories for client cache sync.
    pub fn connect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerConnectionMutationResult, PowerNodeError> {
        let result = self.power_node_graph.connect_nodes(a, b)?;

        let mut affected_factories = Vec::new();
        if let Some(absorbed_network) = result.absorbed_network {
            // Merge first so all factory configs are remapped to the resulting network
            self.sync_network_merge(absorbed_network, result.resulting_network);

            // Force satisfaction recalculation on the surviving network so that
            // client cache reads see the post-merge value, not stale satisfaction.
            // Without this, `collect_network_satisfactions()` would return the
            // pre-merge cached value (e.g. 0% for an empty consumer network that
            // just gained a fuel generator via merge).
            if let Some(net_arc) = self.power_networks.get(result.resulting_network) {
                let cyclic_multipliers: Vec<u32> =
                    self.power_cycles.iter().map(|c| c.multiplier()).collect();
                net_arc
                    .write()
                    .expect("network lock poisoned")
                    .flush_satisfaction(&cyclic_multipliers);
            }

            // Collect ALL consumers on the merged network (both sides).
            // Consumers from the absorbed side may have been stalled at 0%, and
            // consumers on the surviving side may benefit from new production.
            for segment in self.segments.values() {
                let seg = segment.lock().expect("segment lock poisoned");
                let segment_id = seg.id();
                for fid in seg.consumer_factories_on_networks(&[result.resulting_network]) {
                    affected_factories.push(FactoryRef::new(segment_id, fid));
                }
            }

            // Wake consumers if the merged network has any production capacity.
            // Use total_production() (includes online_fuel_capacity) instead of
            // satisfaction() which hasn't been recalculated yet.
            let merged_has_power = self
                .power_networks
                .get(result.resulting_network)
                .is_some_and(|n| n.read().expect("network lock poisoned").total_production() > 0);
            if merged_has_power {
                for factory_ref in &affected_factories {
                    if let Some(segment_arc) = self.segments.get(&factory_ref.segment) {
                        let mut seg = segment_arc.lock().expect("segment lock poisoned");
                        let next_tick = seg.current_tick() + 1;
                        seg.factory_arrays.wake(factory_ref.local, next_tick);
                    }
                }
            }
        }

        Ok(PowerConnectionMutationResult {
            connection: result,
            affected_factories,
        })
    }

    /// Disconnect two power nodes. May cause network to split.
    /// Automatically updates factory configs if networks split.
    /// Also transfers power consumption to the new network.
    /// Returns affected factories for client cache sync.
    pub fn disconnect_power_nodes(
        &mut self,
        a: PowerNodeId,
        b: PowerNodeId,
    ) -> Result<PowerDisconnectionMutationResult, PowerNodeError> {
        let mut alloc = crate::power::PowerNetAlloc::new(
            &mut self.power_networks,
            &mut self.power_network_generations,
        );
        let result = self.power_node_graph.disconnect_nodes(a, b, &mut alloc)?;

        let mut affected_factories = Vec::new();

        // If networks split, sync factories that moved to the new network
        // and transfer their online consumption to the new network
        if result.did_split() {
            let mut online_consumption_moving: Power = 0;
            let mut online_fuel_capacity_moving: Power = 0;
            let mut registered_consumption_moving: Power = 0;
            let mut theoretical_fuel_moving: Power = 0;

            // Get all entities that are now on network_b (the new network)
            let nodes_in_new_network = self.power_node_graph.nodes_in_network(result.network_b);
            for node_id in &nodes_in_new_network {
                let entities = self.power_node_graph.entities_on_node(*node_id);
                for entity in entities {
                    let PoweredEntityId::Factory(factory_ref) = entity;
                    // Track theoretical consumption/production for ALL factories moving
                    if let Some(power) = self.get_factory_consumption(factory_ref) {
                        registered_consumption_moving += power;
                    } else if let Some(power) = self.get_factory_production(factory_ref) {
                        theoretical_fuel_moving += power;
                    }
                    // Track online consumption/capacity for mid-cycle factories moving
                    if self.is_factory_online(factory_ref) {
                        if let Some(energy) = self.get_factory_consumption(factory_ref)
                            && energy > 0
                        {
                            online_consumption_moving += energy;
                        }
                        if let Some(power) = self.get_factory_production(factory_ref)
                            && power > 0
                        {
                            online_fuel_capacity_moving += power;
                        }
                    }
                    self.sync_factory_network(factory_ref, Some(result.network_b));
                    affected_factories.push(factory_ref);
                }
            }

            // Include active buffer charging demand in online_consumption transfer
            for &node_id in &nodes_in_new_network {
                if let Some(buf_ids) = self.node_active_buffers.get(node_id) {
                    for &buf_id in buf_ids {
                        debug_assert!(self.active_power_buffer_arrays.is_valid(buf_id));
                        let idx = buf_id.idx();
                        if self.active_power_buffer_arrays.is_charging_online[idx] {
                            online_consumption_moving +=
                                self.active_power_buffer_arrays.charge_rate[idx] as Power;
                        }
                    }
                }
            }

            // Ensure network_b exists before any transfers
            self.power_networks
                .entry(result.network_b)
                .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));

            // Transfer online consumption from old network (network_a) to new network (network_b)
            if online_consumption_moving > 0 {
                if let Some(old_net) = self.power_networks.get(result.network_a) {
                    old_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_consumer_offline(online_consumption_moving);
                }
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    new_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_consumer_online(online_consumption_moving);
                }
            }

            // Transfer online fuel capacity from old network (network_a) to new network (network_b)
            if online_fuel_capacity_moving > 0 {
                if let Some(old_net) = self.power_networks.get(result.network_a) {
                    old_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_capacity_offline(online_fuel_capacity_moving);
                }
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    new_net
                        .read()
                        .expect("power network lock poisoned")
                        .report_capacity_online(online_fuel_capacity_moving);
                }
            }

            // Transfer theoretical consumption/production
            self.transfer_theoretical_power(
                result.network_a,
                result.network_b,
                registered_consumption_moving,
                theoretical_fuel_moving,
            );

            // Transfer passive consumption for passive consumers on moved nodes
            let mut passive_consumption_moving: Power = 0;
            for &node_id in &nodes_in_new_network {
                if let Some(consumer_ids) = self.node_passive_consumers.get(node_id) {
                    for &consumer_id in consumer_ids {
                        debug_assert!(self.passive_consumer_arrays.is_valid(consumer_id));
                        passive_consumption_moving +=
                            self.passive_consumer_arrays.power[consumer_id.idx()] as Power;
                    }
                }
            }
            if passive_consumption_moving > 0 {
                if let Some(old_net) = self.power_networks.get(result.network_a) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_passive_consumption(passive_consumption_moving);
                }
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_passive_consumption(passive_consumption_moving);
                }
            }

            // Transfer passive generator supply for generators on moved nodes
            let mut passive_supply_moving: Power = 0;
            for &node_id in &nodes_in_new_network {
                if let Some(gen_ids) = self.node_passive_generators.get(node_id) {
                    for &gen_id in gen_ids {
                        debug_assert!(self.passive_generator_arrays.is_valid(gen_id));
                        passive_supply_moving +=
                            self.passive_generator_arrays.output[gen_id.idx()] as Power;
                    }
                }
            }
            if passive_supply_moving > 0 {
                if let Some(old_net) = self.power_networks.get(result.network_a) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_passive_generator(passive_supply_moving);
                }
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_passive_generator(passive_supply_moving);
                }
            }

            // Transfer cyclic generator supply for generators on moved nodes
            let mut cyclic_supply_moving: Vec<(PowerCycleId, Power)> = Vec::new();
            for &node_id in &nodes_in_new_network {
                if let Some(gen_ids) = self.node_cyclic_generators.get(node_id) {
                    for &gen_id in gen_ids {
                        debug_assert!(self.cyclic_generator_arrays.is_valid(gen_id));
                        let idx = gen_id.idx();
                        let cycle_id = self.cyclic_generator_arrays.cycle_id[idx];
                        let peak = self.cyclic_generator_arrays.peak_power[idx] as Power;
                        if let Some(entry) = cyclic_supply_moving
                            .iter_mut()
                            .find(|(id, _)| *id == cycle_id)
                        {
                            entry.1 += peak;
                        } else {
                            cyclic_supply_moving.push((cycle_id, peak));
                        }
                    }
                }
            }
            for &(cycle_id, peak) in &cyclic_supply_moving {
                if let Some(old_net) = self.power_networks.get(result.network_a) {
                    old_net
                        .write()
                        .expect("power network lock poisoned")
                        .remove_cyclic_generator(cycle_id, peak);
                }
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    new_net
                        .write()
                        .expect("power network lock poisoned")
                        .add_cyclic_generator(cycle_id, peak);
                }
            }

            // Transfer energy buffer pool shares for buffers on nodes that moved
            let nodes_in_new: HashSet<PowerNodeId> = nodes_in_new_network.into_iter().collect();

            let mut capacity_moving: Energy = 0;
            for &node_id in &nodes_in_new {
                if let Some(buf_ids) = self.node_buffers.get(node_id) {
                    for &buf_id in buf_ids {
                        debug_assert!(self.energy_buffer_arrays.is_valid(buf_id));
                        capacity_moving +=
                            self.energy_buffer_arrays.capacity[buf_id.idx()] as Energy;
                    }
                }
            }

            if capacity_moving > 0 {
                let charge_moving = self
                    .power_networks
                    .get(result.network_a)
                    .map(|n| {
                        let mut net = n.write().expect("network lock poisoned");
                        let charge = proportional_charge_wide(&net, capacity_moving);
                        net.remove_buffer_energy(charge);
                        net.remove_buffer_capacity(capacity_moving);
                        charge
                    })
                    .unwrap_or(0);

                // Ensure new network exists and add pool share
                self.power_networks
                    .entry(result.network_b)
                    .or_insert_with(|| Arc::new(RwLock::new(PowerNetwork::new())));
                if let Some(new_net) = self.power_networks.get(result.network_b) {
                    let mut net = new_net.write().expect("network lock poisoned");
                    net.add_buffer_capacity(capacity_moving);
                    net.add_buffer_energy(charge_moving);
                }
            }
        }

        // Force satisfaction recalculation on affected networks so that
        // client cache reads see post-split values, not stale satisfaction.
        if result.did_split() {
            let cyclic_multipliers: Vec<u32> =
                self.power_cycles.iter().map(|c| c.multiplier()).collect();
            for network_id in [result.network_a, result.network_b] {
                if let Some(net_arc) = self.power_networks.get(network_id) {
                    net_arc
                        .write()
                        .expect("network lock poisoned")
                        .flush_satisfaction(&cyclic_multipliers);
                }
            }
        }

        Ok(PowerDisconnectionMutationResult {
            disconnection: result,
            affected_factories,
        })
    }

    // =========================================================================
    // Entity Power Attachment
    // =========================================================================

    /// Attach a powered entity to a power node.
    /// Entity joins whatever network the node belongs to.
    /// Automatically updates the factory config to reflect the new network.
    ///
    /// # Errors
    ///
    /// Returns `PowerNotRequired` if the factory neither consumes nor produces power.
    /// Factories must have `energy_per_tick > 0` or `power_output_per_tick.is_some()`
    /// to be attached to power nodes.
    pub fn attach_to_power_node(
        &mut self,
        entity: PoweredEntityId,
        node: PowerNodeId,
    ) -> Result<PowerAttachResult, PowerNodeError> {
        // Validate: factories must participate in power network (consume or produce)
        // Only reject if we can find the factory AND it doesn't participate.
        // If factory/segment doesn't exist, allow attachment (for testing/internal use).
        let PoweredEntityId::Factory(factory_ref) = entity;
        if self.factory_participates_in_power(factory_ref) == Some(false) {
            return Err(PowerNodeError::PowerNotRequired);
        }

        // Snapshot the old network BEFORE attachment (needed for cleanup after success).
        let old_network = self.segments.get(&factory_ref.segment).and_then(|s| {
            let seg = s.lock().expect("segment lock poisoned");
            seg.factory_arrays()
                .config(factory_ref.local)
                .and_then(|c| c.network_id)
        });

        self.power_node_graph.attach_entity(entity, node)?;

        // Sync factory config to the node's network
        let network = self.power_node_graph.network_for_node(node).unwrap();

        // Unregister theoretical capacity and report offline from the old network
        // (after attach_entity succeeds, so we don't corrupt state on failure).
        if let Some(old_network) = old_network
            && let Some(network_arc) = self.power_networks.get(old_network)
        {
            // Unregister theoretical capacity
            {
                let mut net = network_arc.write().expect("network lock poisoned");
                if let Some(power) = self.get_factory_consumption(factory_ref) {
                    net.unregister_consumer(power);
                } else if let Some(power) = self.get_factory_production(factory_ref) {
                    net.unregister_fuel_generator(power);
                }
            }
            // Report offline if factory was mid-cycle on the old network
            if self.is_factory_online(factory_ref) {
                let net = network_arc.read().expect("network lock poisoned");
                if let Some(power) = self.get_factory_production(factory_ref) {
                    net.report_capacity_offline(power);
                } else if let Some(energy) = self.get_factory_consumption(factory_ref)
                    && energy > 0
                {
                    net.report_consumer_offline(energy);
                }
            }
        }

        // Register theoretical consumption/production capacity in the new network.
        // This tracks the total demand/supply for stats reporting (network_stats).
        if let Some(network_arc) = self.power_networks.get(network) {
            let mut net = network_arc.write().expect("network lock poisoned");
            if let Some(power) = self.get_factory_consumption(factory_ref) {
                net.register_consumer(power);
            } else if let Some(power) = self.get_factory_production(factory_ref) {
                net.register_fuel_generator(power);
            }
        }

        // If the factory is already mid-cycle, report its capacity/consumption
        // to the new network. Without this, report_capacity_offline or
        // report_consumer_offline will later subtract from a network that never
        // had the value added, causing an underflow.
        if self.is_factory_online(factory_ref)
            && let Some(network_arc) = self.power_networks.get(network)
        {
            let net = network_arc.read().expect("network lock poisoned");
            if let Some(power) = self.get_factory_production(factory_ref) {
                net.report_capacity_online(power);
            } else if let Some(power) = self.get_factory_consumption(factory_ref) {
                net.report_consumer_online(power);
            }
        }

        self.sync_factory_network(factory_ref, Some(network));

        Ok(PowerAttachResult { entity, network })
    }

    /// Detach entity from power. Entity becomes unpowered.
    /// Automatically updates the factory config to remove network assignment.
    pub fn detach_from_power(
        &mut self,
        entity: PoweredEntityId,
    ) -> Result<PowerDetachResult, PowerNodeError> {
        // Get current network BEFORE detaching (for reporting offline)
        let previous_network = self.power_node_graph.network_for_entity(entity);

        self.power_node_graph.detach_entity(entity)?;

        // Sync factory config to unpowered and report offline if mid-cycle
        let PoweredEntityId::Factory(factory_ref) = entity;

        // Unregister theoretical consumption/production capacity from the old network.
        if let Some(network_id) = previous_network
            && let Some(network_arc) = self.power_networks.get(network_id)
        {
            let mut net = network_arc.write().expect("network lock poisoned");
            if let Some(power) = self.get_factory_consumption(factory_ref) {
                net.unregister_consumer(power);
            } else if let Some(power) = self.get_factory_production(factory_ref) {
                net.unregister_fuel_generator(power);
            }
        }

        // Report offline if factory was mid-cycle (producer OR consumer)
        if let Some(network_id) = previous_network
            && self.is_factory_online(factory_ref)
            && let Some(network_arc) = self.power_networks.get(network_id)
        {
            let net = network_arc.read().expect("network lock poisoned");
            if let Some(power) = self.get_factory_production(factory_ref) {
                net.report_capacity_offline(power);
            } else if let Some(energy) = self.get_factory_consumption(factory_ref)
                && energy > 0
            {
                net.report_consumer_offline(energy);
            }
        }

        self.sync_factory_network(factory_ref, None);

        Ok(PowerDetachResult {
            entity,
            previous_network,
        })
    }

    // =========================================================================
    // Power Graph Queries
    // =========================================================================

    /// Get which network a node currently belongs to.
    pub fn network_for_node(&self, node: PowerNodeId) -> Option<PowerNetworkId> {
        self.power_node_graph.network_for_node(node)
    }

    /// Get which network an entity is currently on.
    pub fn network_for_entity(&self, entity: PoweredEntityId) -> Option<PowerNetworkId> {
        self.power_node_graph.network_for_entity(entity)
    }

    /// Get all nodes in a network.
    pub fn nodes_in_network(&self, network: PowerNetworkId) -> Vec<PowerNodeId> {
        self.power_node_graph.nodes_in_network(network)
    }

    /// Get all entities attached to a node.
    pub fn entities_on_node(&self, node: PowerNodeId) -> Vec<PoweredEntityId> {
        self.power_node_graph.entities_on_node(node)
    }

    // =========================================================================
    // Internal Sync Helpers
    // =========================================================================

    /// Transfers theoretical power registration between two networks.
    ///
    /// Unregisters the given consumption/fuel_supply from `from_network` and
    /// registers them on `to_network`. Both networks must already exist in
    /// `self.power_networks`. Skips the transfer direction if the amount is zero.
    fn transfer_theoretical_power(
        &self,
        from_network: PowerNetworkId,
        to_network: PowerNetworkId,
        consumption: Power,
        fuel_supply: Power,
    ) {
        if consumption > 0 {
            if let Some(from_net) = self.power_networks.get(from_network) {
                from_net
                    .write()
                    .expect("network lock poisoned")
                    .unregister_consumer(consumption);
            }
            if let Some(to_net) = self.power_networks.get(to_network) {
                to_net
                    .write()
                    .expect("network lock poisoned")
                    .register_consumer(consumption);
            }
        }
        if fuel_supply > 0 {
            if let Some(from_net) = self.power_networks.get(from_network) {
                from_net
                    .write()
                    .expect("network lock poisoned")
                    .unregister_fuel_generator(fuel_supply);
            }
            if let Some(to_net) = self.power_networks.get(to_network) {
                to_net
                    .write()
                    .expect("network lock poisoned")
                    .register_fuel_generator(fuel_supply);
            }
        }
    }

    /// Sync factory network assignments after a network merge.
    /// Updates all factories on old_network to point to new_network.
    /// Also transfers online power consumption from old network to new network.
    pub(super) fn sync_network_merge(
        &mut self,
        old_network: PowerNetworkId,
        new_network: PowerNetworkId,
    ) {
        // Transfer online consumption from old network to new network
        // (only mid-cycle factories contribute to online_consumption)
        let old_online_consumption = self
            .power_networks
            .get(old_network)
            .map(|n| {
                n.read()
                    .expect("network lock poisoned")
                    .online_consumption()
            })
            .unwrap_or(0);

        if old_online_consumption > 0 {
            // Add to new network
            if let Some(new_net) = self.power_networks.get(new_network) {
                new_net
                    .read()
                    .expect("power network lock poisoned")
                    .report_consumer_online(old_online_consumption);
            }
            // Remove from old network
            if let Some(old_net) = self.power_networks.get(old_network) {
                old_net
                    .read()
                    .expect("power network lock poisoned")
                    .report_consumer_offline(old_online_consumption);
            }
        }

        // Transfer online fuel capacity from old network to new network
        // (only mid-cycle fuel generators contribute to online_fuel_capacity)
        let old_online_fuel = self
            .power_networks
            .get(old_network)
            .map(|n| {
                n.read()
                    .expect("network lock poisoned")
                    .online_fuel_capacity()
            })
            .unwrap_or(0);

        if old_online_fuel > 0 {
            // Add to new network
            if let Some(new_net) = self.power_networks.get(new_network) {
                new_net
                    .read()
                    .expect("power network lock poisoned")
                    .report_capacity_online(old_online_fuel);
            }
            // Remove from old network
            if let Some(old_net) = self.power_networks.get(old_network) {
                old_net
                    .read()
                    .expect("power network lock poisoned")
                    .report_capacity_offline(old_online_fuel);
            }
        }

        // Transfer energy buffer pool from old network to new network
        let (old_pool_level, old_pool_capacity) = self
            .power_networks
            .get(old_network)
            .map(|n| {
                let net = n.read().expect("network lock poisoned");
                (net.pool_level(), net.pool_capacity())
            })
            .unwrap_or((0, 0));

        if old_pool_capacity > 0 {
            if let Some(new_net) = self.power_networks.get(new_network) {
                let mut net = new_net.write().expect("network lock poisoned");
                net.add_buffer_capacity(old_pool_capacity);
                net.add_buffer_energy(old_pool_level);
            }
            if let Some(old_net) = self.power_networks.get(old_network) {
                let mut net = old_net.write().expect("network lock poisoned");
                net.remove_buffer_energy(old_pool_level);
                net.remove_buffer_capacity(old_pool_capacity);
            }
        }

        // Transfer passive supply from old network to new network
        let old_passive_supply = self
            .power_networks
            .get(old_network)
            .map(|n| n.read().expect("network lock poisoned").passive_supply())
            .unwrap_or(0);
        if old_passive_supply > 0
            && let Some(new_net) = self.power_networks.get(new_network)
        {
            new_net
                .write()
                .expect("network lock poisoned")
                .add_passive_generator(old_passive_supply);
        }

        // Transfer cyclic supplies from old network to new network
        let old_cyclic: Vec<_> = self
            .power_networks
            .get(old_network)
            .map(|n| {
                n.read()
                    .expect("network lock poisoned")
                    .cyclic_supplies()
                    .to_vec()
            })
            .unwrap_or_default();
        if !old_cyclic.is_empty()
            && let Some(new_net) = self.power_networks.get(new_network)
        {
            new_net
                .write()
                .expect("network lock poisoned")
                .merge_cyclic_supplies(&old_cyclic);
        }

        // Transfer theoretical consumption/production from old network to new network.
        // Read both values under a single write lock to avoid lock churn.
        let (old_registered_consumption, old_theoretical_fuel) = self
            .power_networks
            .get(old_network)
            .map(|n| {
                let net = n.write().expect("network lock poisoned");
                (net.registered_consumption(), net.theoretical_fuel_supply())
            })
            .unwrap_or((0, 0));
        self.transfer_theoretical_power(
            old_network,
            new_network,
            old_registered_consumption,
            old_theoretical_fuel,
        );

        // Remap factory configs
        for segment in self.segments.values() {
            let mut seg = segment.lock().expect("segment lock poisoned");
            seg.factory_arrays
                .remap_power_network(old_network, new_network);
        }

        // Release the absorbed network slot so it reenters the DenseMap
        // free list. Before #83 Part B this was left behind as dead
        // memory in `power_networks` — a per-merge leak. Now the next
        // `PowerNetAlloc::allocate` reuses this slot and bumps the
        // generation sidecar on the reused index.
        self.power_networks.remove(old_network);
    }

    /// Sync a single factory's network assignment.
    /// Used when attaching/detaching from power nodes.
    pub(super) fn sync_factory_network(
        &mut self,
        factory_ref: FactoryRef,
        network: Option<PowerNetworkId>,
    ) {
        // Direct O(1) lookup using the segment ID from the FactoryRef
        if let Some(segment) = self.segments.get(&factory_ref.segment) {
            segment
                .lock()
                .expect("segment lock poisoned")
                .factory_arrays
                .set_factory_network(factory_ref.local, network);
        }
    }

    /// Returns the power consumption per tick for a factory (consumers only).
    /// Returns None if the segment or factory doesn't exist, or if it's not a consumer.
    pub(super) fn get_factory_consumption(&self, factory_ref: FactoryRef) -> Option<Power> {
        let segment = self.segments.get(&factory_ref.segment)?;
        let segment = segment.lock().expect("segment lock poisoned");
        let config = segment.factory_arrays().config(factory_ref.local)?;
        match config.power_role {
            PowerRole::Consumer { power } => Some(power),
            _ => None,
        }
    }

    /// Returns the power production per tick for a factory (producers only).
    /// Returns None if the segment or factory doesn't exist, or if it's not a producer.
    pub(super) fn get_factory_production(&self, factory_ref: FactoryRef) -> Option<Power> {
        let segment = self.segments.get(&factory_ref.segment)?;
        let segment = segment.lock().expect("segment lock poisoned");
        let config = segment.factory_arrays().config(factory_ref.local)?;
        match config.power_role {
            PowerRole::Producer { power } => Some(power),
            _ => None,
        }
    }

    /// Returns whether a factory is currently mid-cycle (online).
    /// Returns false if the segment or factory doesn't exist.
    pub(super) fn is_factory_online(&self, factory_ref: FactoryRef) -> bool {
        self.segments.get(&factory_ref.segment).is_some_and(|s| {
            s.lock()
                .expect("segment lock poisoned")
                .factory_arrays()
                .is_online(factory_ref.local)
        })
    }

    /// Returns whether the factory participates in the power network.
    /// Returns `Some(true)` if factory consumes or produces power.
    /// Returns `Some(false)` if factory doesn't participate.
    /// Returns `None` if the factory/segment doesn't exist.
    fn factory_participates_in_power(&self, factory_ref: FactoryRef) -> Option<bool> {
        let segment = self.segments.get(&factory_ref.segment)?;
        let segment = segment.lock().expect("segment lock poisoned");
        let config = segment.factory_arrays().config(factory_ref.local)?;
        Some(config.power_role.participates())
    }

    // =========================================================================
    // Power Satisfaction & Statistics
    // =========================================================================

    /// Returns the satisfaction ratio for a power network (0-1024, where 1024 = 100%).
    ///
    /// Returns 0 if the network doesn't exist. Factories without power requirements
    /// should skip this check entirely (they have no network_id).
    pub fn power_satisfaction(&self, network_id: PowerNetworkId) -> u64 {
        self.power_networks
            .get(network_id)
            .map(|n| n.read().expect("network lock poisoned").satisfaction())
            .unwrap_or(0)
    }

    /// Returns the current power production for a network (passive + online fuel).
    pub fn production(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks
            .get(network_id)
            .map(|n| n.read().expect("network lock poisoned").total_production())
    }

    /// Returns the total power consumption for a network.
    pub fn consumption(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks
            .get(network_id)
            .map(|n| n.read().expect("network lock poisoned").total_consumption())
    }

    /// Returns the theoretical maximum capacity for a network
    /// (passive + theoretical fuel + peak cyclic supply).
    pub fn capacity(&self, network_id: PowerNetworkId) -> Option<Power> {
        self.power_networks.get(network_id).map(|n| {
            let network = n.read().expect("network lock poisoned");
            let cyclic_peak: Power = network.cyclic_supplies().iter().map(|(_, p)| *p).sum();
            network.passive_supply() + network.theoretical_fuel_supply() + cyclic_peak
        })
    }

    /// Returns statistics for a power network.
    ///
    /// Returns `None` if the network doesn't exist.
    pub fn network_stats(&self, network_id: PowerNetworkId) -> Option<NetworkStats> {
        let network_arc = self.power_networks.get(network_id)?;
        let network = network_arc.read().expect("network lock poisoned");

        let cyclic_supplies = network.cyclic_supplies();
        let cyclic_supply: Power = cyclic_supplies.iter().map(|(_, peak)| *peak).sum();
        let cyclic_production: Power = cyclic_supplies
            .iter()
            .map(|(id, peak)| {
                let mult = self
                    .power_cycles
                    .get(id.0 as usize)
                    .map(|c| c.multiplier())
                    .unwrap_or(0);
                ((*peak as u128 * mult as u128) >> crate::power::POWER_SHIFT) as u64
            })
            .sum();

        Some(NetworkStats {
            satisfaction: network.satisfaction(),
            production: network.total_production() + cyclic_production,
            consumption: network.total_consumption(),
            passive_consumption: network.passive_consumption(),
            capacity: network.passive_supply() + network.theoretical_fuel_supply() + cyclic_supply,
            cyclic_supply,
            cyclic_production,
            pool_level: network.pool_level(),
            pool_capacity: network.pool_capacity(),
        })
    }

    /// Returns network statistics for a power node.
    ///
    /// Convenience method that looks up the network for the node and returns
    /// its statistics. Returns `None` if the node doesn't exist.
    pub fn power_node_stats(&self, node_id: PowerNodeId) -> Option<NetworkStats> {
        let network_id = self.power_node_graph.network_for_node(node_id)?;
        self.network_stats(network_id)
    }

    /// Collects current power satisfaction values from all networks.
    ///
    /// Returns a `Vec<u64>` indexed by `PowerNetworkId`, suitable for passing to
    /// `Segment::set_network_satisfactions`. Networks that don't exist get
    /// `POWER_SCALE` (100%) as a default.
    pub fn collect_network_satisfactions(&self) -> Vec<u64> {
        let max_network_id = self.power_networks.keys().map(|id| id.0).max().unwrap_or(0);
        let mut satisfactions: Vec<u64> =
            vec![crate::power::POWER_SCALE; max_network_id as usize + 1];
        for (id, network) in &self.power_networks {
            satisfactions[id.0 as usize] = network
                .read()
                .expect("network lock poisoned")
                .satisfaction();
        }
        satisfactions
    }

    // =========================================================================
    // Passive Generators
    // =========================================================================

    /// Creates a new passive generator with the given output rate.
    ///
    /// Starts unattached. Attach to a power node via [`attach_passive_generator`].
    pub fn add_passive_generator(&mut self, output_per_tick: CompactPower) -> PassiveGeneratorId {
        self.passive_generator_arrays.add(output_per_tick)
    }

    /// Removes a passive generator. If attached, detaches from its network first.
    ///
    /// Returns the generator's output (J/tick) on success.
    pub fn remove_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<CompactPower, PassiveGeneratorError> {
        if !self.passive_generator_arrays.is_valid(id) {
            return Err(PassiveGeneratorError::GeneratorNotFound(id));
        }
        let idx = id.idx();
        let output = self.passive_generator_arrays.output[idx];
        let node_id = self.passive_generator_arrays.node[idx];

        if !node_id.is_none() {
            if let Some(ids) = self.node_passive_generators.get_mut(node_id) {
                ids.retain(|&g| g != id);
            }
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                && let Some(net) = self.power_networks.get(network_id)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_passive_generator(output as Power);
            }
        }

        self.passive_generator_arrays.remove(id);
        Ok(output)
    }

    /// Attaches a passive generator to a power node.
    ///
    /// The generator's output is immediately applied to the node's network.
    pub fn attach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        if !self.passive_generator_arrays.is_valid(id) {
            return Err(PowerNodeError::EntityNotFound);
        }
        let idx = id.idx();
        if !self.passive_generator_arrays.node[idx].is_none() {
            return Err(PowerNodeError::EntityAlreadyAttached);
        }
        let output = self.passive_generator_arrays.output[idx] as Power;

        let network_id = self
            .power_node_graph
            .network_for_node(node)
            .ok_or(PowerNodeError::NodeNotFound(node))?;
        if let Some(net) = self.power_networks.get(network_id) {
            net.write()
                .expect("network lock poisoned")
                .add_passive_generator(output);
        }

        self.passive_generator_arrays.node[idx] = node;
        self.node_passive_generators
            .entry(node)
            .or_default()
            .push(id);
        Ok(())
    }

    /// Detaches a passive generator from its power node.
    pub fn detach_passive_generator(
        &mut self,
        id: PassiveGeneratorId,
    ) -> Result<(), PassiveGeneratorError> {
        if !self.passive_generator_arrays.is_valid(id) {
            return Err(PassiveGeneratorError::GeneratorNotFound(id));
        }
        let idx = id.idx();
        let node_id = self.passive_generator_arrays.node[idx];
        if node_id.is_none() {
            return Err(PassiveGeneratorError::NotAttached);
        }
        let output = self.passive_generator_arrays.output[idx] as Power;

        self.passive_generator_arrays.node[idx] = PowerNodeId::NONE;

        if let Some(ids) = self.node_passive_generators.get_mut(node_id) {
            ids.retain(|&g| g != id);
        }
        if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
            && let Some(net) = self.power_networks.get(network_id)
        {
            net.write()
                .expect("network lock poisoned")
                .remove_passive_generator(output);
        }
        Ok(())
    }

    // =========================================================================
    // Cyclic Generators
    // =========================================================================

    /// Registers a power cycle (solar, wind, etc.) and returns its ID.
    ///
    /// Cyclic generators added later reference this ID to associate with
    /// the cycle's multiplier curve.
    pub fn add_power_cycle(
        &mut self,
        cycle: crate::power::PowerCycle,
    ) -> crate::power::PowerCycleId {
        let id = crate::power::PowerCycleId(self.power_cycles.len() as u8);
        self.power_cycles.push(cycle);
        id
    }

    /// Returns the current multiplier for a power cycle (0-1024).
    ///
    /// Returns `POWER_SCALE` if the cycle ID doesn't exist.
    pub fn power_cycle_multiplier(&self, id: crate::power::PowerCycleId) -> u32 {
        self.power_cycles
            .get(id.0 as usize)
            .map(|c| c.multiplier())
            .unwrap_or(crate::power::POWER_SCALE as u32)
    }

    /// Adds a cyclic generator bound to a power node.
    ///
    /// The generator's effective output each tick is
    /// `peak_power × cycle_multiplier / POWER_SCALE`.
    pub fn add_cyclic_generator(
        &mut self,
        node: PowerNodeId,
        cycle_id: crate::power::PowerCycleId,
        peak_power: CompactPower,
    ) -> Result<CyclicGeneratorId, PowerNodeError> {
        let network_id = self
            .power_node_graph
            .network_for_node(node)
            .ok_or(PowerNodeError::NodeNotFound(node))?;
        if let Some(net) = self.power_networks.get(network_id) {
            net.write()
                .expect("network lock poisoned")
                .add_cyclic_generator(cycle_id, peak_power as Power);
        }
        let id = self.cyclic_generator_arrays.add(cycle_id, peak_power, node);
        self.node_cyclic_generators
            .entry(node)
            .or_default()
            .push(id);
        Ok(id)
    }

    /// Removes a cyclic generator. Subtracts its peak power from the network.
    ///
    /// Returns `(cycle_id, peak_power)` on success.
    pub fn remove_cyclic_generator(
        &mut self,
        id: CyclicGeneratorId,
    ) -> Result<(crate::power::PowerCycleId, CompactPower), PowerNodeError> {
        if !self.cyclic_generator_arrays.is_valid(id) {
            return Err(PowerNodeError::EntityNotFound);
        }
        let idx = id.idx();
        let cycle_id = self.cyclic_generator_arrays.cycle_id[idx];
        let peak_power = self.cyclic_generator_arrays.peak_power[idx];
        let node_id = self.cyclic_generator_arrays.node[idx];

        if !node_id.is_none() {
            if let Some(ids) = self.node_cyclic_generators.get_mut(node_id) {
                ids.retain(|&g| g != id);
            }
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                && let Some(net) = self.power_networks.get(network_id)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_cyclic_generator(cycle_id, peak_power as Power);
            }
        }

        self.cyclic_generator_arrays.remove(id);
        Ok((cycle_id, peak_power))
    }

    // =========================================================================
    // Energy Buffer Management
    // =========================================================================

    /// Creates a new energy buffer with the given capacity (Joules).
    ///
    /// The buffer starts empty (charge = 0) and unattached to any network.
    pub fn add_energy_buffer(&mut self, capacity: CompactEnergy) -> EnergyBufferId {
        self.energy_buffer_arrays.add(capacity)
    }

    /// Removes an energy buffer. If attached, detaches from its network first.
    pub fn remove_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<EnergyBufferInfo, EnergyBufferError> {
        if !self.energy_buffer_arrays.is_valid(id) {
            return Err(EnergyBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        let node_id = self.energy_buffer_arrays.node[idx];
        let buf_capacity = self.energy_buffer_arrays.capacity[idx];

        let (charge, network): (CompactEnergy, _) = if !node_id.is_none() {
            // Remove from reverse index
            if let Some(buf_ids) = self.node_buffers.get_mut(node_id) {
                buf_ids.retain(|&b| b != id);
            }
            let network_id = self.power_node_graph.network_for_node(node_id);
            let charge = network_id
                .and_then(|nid| self.power_networks.get(nid))
                .map(|net| {
                    let mut net = net.write().expect("network lock poisoned");
                    let proportional = proportional_charge(&net, buf_capacity);
                    net.remove_buffer_energy(proportional as Energy);
                    net.remove_buffer_capacity(buf_capacity as Energy);
                    proportional
                })
                .unwrap_or(0);
            (charge, network_id)
        } else {
            (self.energy_buffer_arrays.charge[idx], None)
        };

        self.energy_buffer_arrays.remove(id);

        Ok(EnergyBufferInfo {
            capacity: buf_capacity,
            charge,
            node: node_id.to_option(),
            network,
        })
    }

    /// Attaches an energy buffer to a power node.
    ///
    /// The buffer joins whatever network the node belongs to. Its capacity and
    /// current charge are added to the network's pool.
    pub fn attach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
        node: PowerNodeId,
    ) -> Result<(), EnergyBufferError> {
        if !self.energy_buffer_arrays.is_valid(id) {
            return Err(EnergyBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        if !self.energy_buffer_arrays.node[idx].is_none() {
            return Err(EnergyBufferError::AlreadyAttached);
        }
        let local_charge = self.energy_buffer_arrays.charge[idx] as Energy;
        let local_capacity = self.energy_buffer_arrays.capacity[idx] as Energy;

        let network_id = self
            .power_node_graph
            .network_for_node(node)
            .ok_or(EnergyBufferError::NodeNotFound(node))?;
        let network_arc = self
            .power_networks
            .get(network_id)
            .ok_or(EnergyBufferError::NodeNotFound(node))?;
        let mut net = network_arc.write().expect("network lock poisoned");

        net.add_buffer_capacity(local_capacity);
        net.add_buffer_energy(local_charge);
        drop(net);

        self.energy_buffer_arrays.charge[idx] = CHARGE_POOLED;
        self.energy_buffer_arrays.node[idx] = node;
        self.node_buffers.entry(node).or_default().push(id);
        Ok(())
    }

    /// Detaches an energy buffer from its power node.
    ///
    /// The buffer retains a proportional share of the network's pool charge.
    pub fn detach_energy_buffer(
        &mut self,
        id: EnergyBufferId,
    ) -> Result<CompactEnergy, EnergyBufferError> {
        if !self.energy_buffer_arrays.is_valid(id) {
            return Err(EnergyBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        let node_id = self.energy_buffer_arrays.node[idx];
        if node_id.is_none() {
            return Err(EnergyBufferError::NotAttached);
        }
        let buf_capacity = self.energy_buffer_arrays.capacity[idx];

        // Network lookup is infallible if node_id is valid — assert internal consistency.
        let network_id = self
            .power_node_graph
            .network_for_node(node_id)
            .expect("attached node should have a network");
        let network_arc = self
            .power_networks
            .get(network_id)
            .expect("network ID from graph should exist");
        let mut net = network_arc.write().expect("network lock poisoned");

        let retained = proportional_charge(&net, buf_capacity);
        net.remove_buffer_energy(retained as Energy);
        net.remove_buffer_capacity(buf_capacity as Energy);
        drop(net);

        self.energy_buffer_arrays.charge[idx] = retained;
        self.energy_buffer_arrays.node[idx] = PowerNodeId::NONE;

        // Remove from reverse index
        if let Some(buf_ids) = self.node_buffers.get_mut(node_id) {
            buf_ids.retain(|&b| b != id);
        }

        Ok(retained)
    }

    /// Returns info about an energy buffer.
    ///
    /// If attached, charge is computed as the buffer's proportional share
    /// of the network's pool.
    pub fn energy_buffer_info(&self, id: EnergyBufferId) -> Option<EnergyBufferInfo> {
        if !self.energy_buffer_arrays.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let node_id = self.energy_buffer_arrays.node[idx];
        let buf_capacity = self.energy_buffer_arrays.capacity[idx];

        let (charge, network): (CompactEnergy, _) = if !node_id.is_none() {
            let network_id = self.power_node_graph.network_for_node(node_id);
            let charge = network_id
                .and_then(|nid| self.power_networks.get(nid))
                .map(|net| {
                    let net = net.read().expect("network lock poisoned");
                    proportional_charge(&net, buf_capacity)
                })
                .unwrap_or(0);
            (charge, network_id)
        } else {
            (self.energy_buffer_arrays.charge[idx], None)
        };

        Some(EnergyBufferInfo {
            capacity: buf_capacity,
            charge,
            node: node_id.to_option(),
            network,
        })
    }

    /// Returns the current charge of an energy buffer.
    pub fn energy_buffer_charge(&self, id: EnergyBufferId) -> Option<CompactEnergy> {
        self.energy_buffer_info(id).map(|info| info.charge)
    }

    // =========================================================================
    // Passive Consumer Management
    // =========================================================================

    /// Creates a new passive consumer with the given drain rate.
    ///
    /// Starts unattached. Attach to a power node via [`attach_passive_consumer`].
    pub fn add_passive_consumer(&mut self, power: CompactPower) -> PassiveConsumerId {
        self.passive_consumer_arrays.add(power)
    }

    /// Removes a passive consumer. If attached, detaches from its network first.
    pub fn remove_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<CompactPower, PassiveConsumerError> {
        if !self.passive_consumer_arrays.is_valid(id) {
            return Err(PassiveConsumerError::ConsumerNotFound(id));
        }
        let idx = id.idx();
        let power = self.passive_consumer_arrays.power[idx];
        let node_id = self.passive_consumer_arrays.node[idx];

        if !node_id.is_none() {
            if let Some(ids) = self.node_passive_consumers.get_mut(node_id) {
                ids.retain(|&c| c != id);
            }
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                && let Some(net) = self.power_networks.get(network_id)
            {
                net.write()
                    .expect("network lock poisoned")
                    .remove_passive_consumption(power as Power);
            }
        }

        self.passive_consumer_arrays.remove(id);
        Ok(power)
    }

    /// Attaches a passive consumer to a power node.
    ///
    /// The consumer's drain is immediately applied to the node's network.
    pub fn attach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        if !self.passive_consumer_arrays.is_valid(id) {
            return Err(PowerNodeError::EntityNotFound);
        }
        let idx = id.idx();
        if !self.passive_consumer_arrays.node[idx].is_none() {
            return Err(PowerNodeError::EntityAlreadyAttached);
        }
        let power = self.passive_consumer_arrays.power[idx] as Power;

        let network_id = self
            .power_node_graph
            .network_for_node(node)
            .ok_or(PowerNodeError::NodeNotFound(node))?;
        if let Some(net) = self.power_networks.get(network_id) {
            net.write()
                .expect("network lock poisoned")
                .add_passive_consumption(power);
        }

        self.passive_consumer_arrays.node[idx] = node;
        self.node_passive_consumers
            .entry(node)
            .or_default()
            .push(id);
        Ok(())
    }

    /// Detaches a passive consumer from its power node.
    pub fn detach_passive_consumer(
        &mut self,
        id: PassiveConsumerId,
    ) -> Result<(), PassiveConsumerError> {
        if !self.passive_consumer_arrays.is_valid(id) {
            return Err(PassiveConsumerError::ConsumerNotFound(id));
        }
        let idx = id.idx();
        let node_id = self.passive_consumer_arrays.node[idx];
        if node_id.is_none() {
            return Err(PassiveConsumerError::NotAttached);
        }
        let power = self.passive_consumer_arrays.power[idx] as Power;

        self.passive_consumer_arrays.node[idx] = PowerNodeId::NONE;

        if let Some(ids) = self.node_passive_consumers.get_mut(node_id) {
            ids.retain(|&c| c != id);
        }
        if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
            && let Some(net) = self.power_networks.get(network_id)
        {
            net.write()
                .expect("network lock poisoned")
                .remove_passive_consumption(power);
        }
        Ok(())
    }

    /// Updates the drain rate of a passive consumer.
    ///
    /// If attached, adjusts the network's passive consumption accordingly.
    pub fn set_passive_consumer_power(
        &mut self,
        id: PassiveConsumerId,
        new_power: CompactPower,
    ) -> Result<(), PassiveConsumerError> {
        if !self.passive_consumer_arrays.is_valid(id) {
            return Err(PassiveConsumerError::ConsumerNotFound(id));
        }
        let idx = id.idx();
        let old_power = self.passive_consumer_arrays.power[idx] as Power;
        self.passive_consumer_arrays.power[idx] = new_power;

        let node_id = self.passive_consumer_arrays.node[idx];
        if !node_id.is_none()
            && let Some(network_id) = self.power_node_graph.network_for_node(node_id)
            && let Some(net) = self.power_networks.get(network_id)
        {
            let mut net = net.write().expect("network lock poisoned");
            net.remove_passive_consumption(old_power);
            net.add_passive_consumption(new_power as Power);
        }
        Ok(())
    }

    /// Returns info about a passive consumer.
    pub fn passive_consumer_info(&self, id: PassiveConsumerId) -> Option<PassiveConsumerInfo> {
        if !self.passive_consumer_arrays.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let node_id = self.passive_consumer_arrays.node[idx];
        let network = node_id
            .to_option()
            .and_then(|n| self.power_node_graph.network_for_node(n));
        Some(PassiveConsumerInfo {
            power: self.passive_consumer_arrays.power[idx],
            node: node_id.to_option(),
            network,
        })
    }

    // =========================================================================
    // Active Power Buffer Management
    // =========================================================================

    /// Creates a new active power buffer.
    ///
    /// Starts empty and unattached. Attach to a power node to begin charging.
    pub fn add_active_power_buffer(
        &mut self,
        capacity: CompactEnergy,
        charge_rate: CompactPower,
    ) -> ActivePowerBufferId {
        self.active_power_buffer_arrays.add(capacity, charge_rate)
    }

    /// Removes an active power buffer. If attached, reports offline first.
    pub fn remove_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return Err(ActivePowerBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        let charge = self.active_power_buffer_arrays.charge[idx];
        let node_id = self.active_power_buffer_arrays.node[idx];

        if !node_id.is_none() {
            if let Some(ids) = self.node_active_buffers.get_mut(node_id) {
                ids.retain(|&b| b != id);
            }
            if self.active_power_buffer_arrays.is_charging_online[idx]
                && let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                && let Some(net) = self.power_networks.get(network_id)
            {
                net.read()
                    .expect("power network lock poisoned")
                    .report_consumer_offline(
                        self.active_power_buffer_arrays.charge_rate[idx] as Power,
                    );
            }
        }

        self.active_power_buffer_arrays.remove(id);
        Ok(charge)
    }

    /// Attaches an active power buffer to a power node.
    ///
    /// The buffer begins charging from the node's network on the next tick.
    /// Charge is retained from before attachment.
    pub fn attach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        node: PowerNodeId,
    ) -> Result<(), PowerNodeError> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return Err(PowerNodeError::EntityNotFound);
        }
        let idx = id.idx();
        if !self.active_power_buffer_arrays.node[idx].is_none() {
            return Err(PowerNodeError::EntityAlreadyAttached);
        }
        self.power_node_graph
            .network_for_node(node)
            .ok_or(PowerNodeError::NodeNotFound(node))?;

        self.active_power_buffer_arrays.node[idx] = node;
        self.node_active_buffers.entry(node).or_default().push(id);
        // Demand reporting happens in fill_active_power_buffers phase
        Ok(())
    }

    /// Detaches an active power buffer from its power node.
    ///
    /// The buffer retains its current local charge.
    pub fn detach_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
    ) -> Result<CompactEnergy, ActivePowerBufferError> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return Err(ActivePowerBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        let node_id = self.active_power_buffer_arrays.node[idx];
        if node_id.is_none() {
            return Err(ActivePowerBufferError::NotAttached);
        }
        let charge = self.active_power_buffer_arrays.charge[idx];

        self.active_power_buffer_arrays.node[idx] = PowerNodeId::NONE;

        if let Some(ids) = self.node_active_buffers.get_mut(node_id) {
            ids.retain(|&b| b != id);
        }
        if self.active_power_buffer_arrays.is_charging_online[idx] {
            if let Some(network_id) = self.power_node_graph.network_for_node(node_id)
                && let Some(net) = self.power_networks.get(network_id)
            {
                net.read()
                    .expect("power network lock poisoned")
                    .report_consumer_offline(
                        self.active_power_buffer_arrays.charge_rate[idx] as Power,
                    );
            }
            self.active_power_buffer_arrays.is_charging_online[idx] = false;
        }
        Ok(charge)
    }

    /// Drains energy from an active power buffer.
    ///
    /// Returns `Ok(())` if the full amount was consumed.
    pub fn drain_active_power_buffer(
        &mut self,
        id: ActivePowerBufferId,
        amount: CompactEnergy,
    ) -> Result<(), ActivePowerBufferError> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return Err(ActivePowerBufferError::BufferNotFound(id));
        }
        let idx = id.idx();
        if self.active_power_buffer_arrays.charge[idx] >= amount {
            self.active_power_buffer_arrays.charge[idx] -= amount;
            Ok(())
        } else {
            Err(ActivePowerBufferError::InsufficientCharge {
                available: self.active_power_buffer_arrays.charge[idx],
                requested: amount,
            })
        }
    }

    /// Returns info about an active power buffer.
    pub fn active_power_buffer_info(
        &self,
        id: ActivePowerBufferId,
    ) -> Option<ActivePowerBufferInfo> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let node_id = self.active_power_buffer_arrays.node[idx];
        let network = node_id
            .to_option()
            .and_then(|n| self.power_node_graph.network_for_node(n));
        let satisfaction = network
            .and_then(|nid| self.power_networks.get(nid))
            .map(|n| n.read().expect("network lock poisoned").satisfaction())
            .unwrap_or(0);
        Some(ActivePowerBufferInfo {
            capacity: self.active_power_buffer_arrays.capacity[idx],
            charge_rate: self.active_power_buffer_arrays.charge_rate[idx],
            charge: self.active_power_buffer_arrays.charge[idx],
            node: node_id.to_option(),
            network,
            satisfaction,
        })
    }

    /// Returns the current charge of an active power buffer.
    pub fn active_power_buffer_charge(&self, id: ActivePowerBufferId) -> Option<CompactEnergy> {
        if !self.active_power_buffer_arrays.is_valid(id) {
            return None;
        }
        Some(self.active_power_buffer_arrays.charge[id.idx()])
    }

    // =========================================================================
    // Active Power Buffer Fill Phase
    // =========================================================================

    /// Fills active power buffers based on network satisfaction ratios.
    ///
    /// Uses the same fractional accumulator pattern as `StationPowerBuffers`.
    /// Reports charging demand online/offline on the power network.
    ///
    /// Called once per tick during Phase 1c, after satisfaction is computed
    /// but before segment execution.
    pub(super) fn fill_active_power_buffers(&mut self) {
        use crate::power::POWER_SCALE;
        const DIVISOR: u64 = POWER_SCALE;

        // Phase 1: pre-collect (idx, network_id, satisfaction) with immutable borrows
        let arrays = &self.active_power_buffer_arrays;
        let graph = &self.power_node_graph;
        let nets = &self.power_networks;

        let buffer_networks: Vec<(usize, PowerNetworkId, u64)> = arrays
            .is_alive
            .iter_set_bits()
            .filter_map(|idx| {
                let node_id = arrays.node[idx];
                if node_id.is_none() {
                    return None;
                }
                let network_id = graph.network_for_node(node_id)?;
                let satisfaction = nets
                    .get(network_id)
                    .map(|n| n.read().expect("network lock poisoned").satisfaction())
                    .unwrap_or(0);
                Some((idx, network_id, satisfaction))
            })
            .collect();

        // Phase 2: charge buffers (mutable access to arrays only)
        // Collect demand transitions to apply after to avoid borrow conflict
        let mut demand_changes: Vec<(PowerNetworkId, Power, bool)> = Vec::new();
        let arrays = &mut self.active_power_buffer_arrays;

        for (idx, network_id, satisfaction) in buffer_networks {
            // Charge based on satisfaction (same formula as StationPowerBuffers)
            if satisfaction > 0 {
                let energy_scaled = arrays.charge_rate[idx] as u64 * satisfaction;
                let accum = arrays.energy_remainder[idx] as u64 + energy_scaled;
                let add_amount = accum / DIVISOR;
                arrays.energy_remainder[idx] = (accum % DIVISOR) as PowerRemainder;
                let new_charge =
                    (arrays.charge[idx] as u64 + add_amount).min(arrays.capacity[idx] as u64);
                arrays.charge[idx] = new_charge as CompactEnergy;
            }

            // Report demand transitions
            let is_full = arrays.charge[idx] >= arrays.capacity[idx];
            if !is_full && !arrays.is_charging_online[idx] {
                demand_changes.push((network_id, arrays.charge_rate[idx] as Power, true));
                arrays.is_charging_online[idx] = true;
            } else if is_full && arrays.is_charging_online[idx] {
                demand_changes.push((network_id, arrays.charge_rate[idx] as Power, false));
                arrays.is_charging_online[idx] = false;
            }
        }

        // Phase 3: apply demand transitions to power networks
        for (network_id, rate, online) in demand_changes {
            if let Some(net) = self.power_networks.get(network_id) {
                if online {
                    net.read()
                        .expect("power network lock poisoned")
                        .report_consumer_online(rate);
                } else {
                    net.read()
                        .expect("power network lock poisoned")
                        .report_consumer_offline(rate);
                }
            }
        }
    }

    // =========================================================================
    // Power Wake & Network Updates
    // =========================================================================

    /// Wakes factories on networks with increased satisfaction and sets bits
    /// on each segment's `sync_satisfaction_changed` bitmap for consumer factories
    /// on networks with any satisfaction change.
    ///
    /// Single pass over all segments — replaces separate wake + collect passes.
    pub(super) fn wake_and_collect_power_changes(
        &self,
        networks_to_wake: &HashSet<PowerNetworkId>,
        networks_changed: &HashSet<PowerNetworkId>,
    ) {
        for segment_arc in self.segments.values() {
            let mut segment = segment_arc.lock().expect("segment lock poisoned");
            segment.wake_and_collect_power_changed(networks_to_wake, networks_changed);
        }
    }

    /// Updates all power networks for the current tick, optionally in parallel.
    ///
    /// When the thread pool is enabled and there are 2+ networks,
    /// uses the thread pool to parallelize updates across networks.
    pub(super) fn update_power_networks(
        &self,
        cyclic_multipliers: &[u32],
        any_cycle_changed: bool,
    ) {
        if self.power_networks.is_empty() {
            return;
        }

        // Mark networks with cyclic supply as dirty when any cycle multiplier changed
        if any_cycle_changed {
            for network_arc in self.power_networks.values() {
                let network = network_arc.read().expect("network lock poisoned");
                if network.has_cyclic_supply() {
                    network.mark_dirty();
                }
            }
        }

        let current_tick = self.current_tick;
        if self.is_parallel() && self.power_networks.len() >= 2 {
            self.update_power_networks_parallel(current_tick, cyclic_multipliers);
        } else {
            for network_arc in self.power_networks.values() {
                network_arc
                    .write()
                    .expect("network lock poisoned")
                    .update(current_tick, cyclic_multipliers);
            }
        }
    }

    /// Parallel power network update using the thread pool.
    ///
    /// Each network is assigned to a worker thread via the pool.
    fn update_power_networks_parallel(&self, current_tick: Ticks, cyclic_multipliers: &[u32]) {
        let multipliers: Vec<u32> = cyclic_multipliers.to_vec();
        let jobs: Vec<_> = self
            .power_networks
            .values()
            .map(|network_arc| {
                let network_arc = Arc::clone(network_arc);
                let multipliers = multipliers.clone();
                move || {
                    network_arc
                        .write()
                        .expect("network lock poisoned")
                        .update(current_tick, &multipliers);
                }
            })
            .collect();

        self.pool.execute_batch(jobs);
    }
}

#[cfg(test)]
mod compact_tail_tests {
    use super::*;

    #[test]
    fn energy_buffer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = EnergyBufferArrays::new();
        let ids: Vec<_> = (0..10).map(|i| arr.add(100 + i as CompactEnergy)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        assert_eq!(arr.add(999).idx(), 5);
    }

    #[test]
    fn passive_consumer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = PassiveConsumerArrays::new();
        let ids: Vec<_> = (0..10).map(|i| arr.add(i as CompactPower)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        assert_eq!(arr.add(999).idx(), 5);
    }

    #[test]
    fn passive_generator_compact_tail_drops_trailing_dead_slots() {
        let mut arr = PassiveGeneratorArrays::new();
        let ids: Vec<_> = (0..10).map(|i| arr.add(i as CompactPower)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
        assert_eq!(arr.add(999).idx(), 5);
    }

    #[test]
    fn cyclic_generator_compact_tail_drops_trailing_dead_slots() {
        let mut arr = CyclicGeneratorArrays::new();
        let ids: Vec<_> = (0..10)
            .map(|i| arr.add(PowerCycleId(0), i as CompactPower, PowerNodeId::NONE))
            .collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
    }

    #[test]
    fn active_power_buffer_compact_tail_drops_trailing_dead_slots() {
        let mut arr = ActivePowerBufferArrays::new();
        let ids: Vec<_> = (0..10).map(|i| arr.add(1000, i as CompactPower)).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id);
        }
        arr.compact_tail();
        assert_eq!(arr.generations().len(), 5);
        assert_eq!(arr.dead_count(), 0);
    }
}
