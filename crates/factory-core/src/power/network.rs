//! Power network using satisfaction ratios instead of per-consumer buffers.
//!
//! Power networks track total production and consumption, computing a satisfaction
//! ratio (0-1024, where 1024 = 100%). Factories operate at reduced efficiency
//! proportional to this ratio (brownout model).
//!
//! # Generator Types
//!
//! **Passive generators** produce power continuously when linked to the network.
//! They require no per-tick execution — their supply is added on registration
//! and subtracted on removal.
//!
//! **Fuel generators** are factories with `power_output_per_tick` that report
//! online/offline when starting/ending cycles. The network tracks their theoretical
//! max supply separately from the actual online capacity.

use factory_types::{Energy, Power, Ticks};
use rkyv::with::{AtomicLoad, Relaxed};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::cycle::{PowerCycle, PowerCycleId};

/// Scale factor for satisfaction ratio (1024 = 100%).
pub const POWER_SCALE: u64 = 1024;

/// Bit shift for satisfaction calculations (log2 of POWER_SCALE).
pub const POWER_SHIFT: u32 = 10;

/// A power network using satisfaction ratios for power distribution.
///
/// Instead of per-consumer buffers, the network computes a satisfaction ratio
/// based on total production vs consumption. Factories operate at reduced
/// efficiency proportional to this ratio (brownout model).
///
/// The network only recalculates satisfaction when production or consumption
/// changes, making steady-state operation zero-cost.
#[derive(Archive, RkyvDeserialize, RkyvSerialize)]
pub struct PowerNetwork {
    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,

    // === Passive Generator Tracking ===
    /// Total power supply from passive generators (added on registration, subtracted on removal).
    passive_supply: Power,

    // === Passive Consumer Tracking ===
    /// Total power drain from passive consumers (always-on, like turrets/lights).
    /// Updated on registration/removal, mirroring `passive_supply`.
    passive_consumption: Power,

    // === Fuel Generator Tracking (theoretical capacity) ===
    /// Total theoretical fuel supply (sum of all registered fuel generator capacities).
    /// Tracks ALL fuel generators regardless of online/offline status.
    theoretical_fuel_supply: Power,

    // === Satisfaction tracking ===
    /// Total power consumption per tick (sum of all registered consumers).
    total_consumption: Power,

    /// Current satisfaction ratio (0-1024, where 1024 = 100%).
    current_satisfaction: u64,

    /// Previous satisfaction (for detecting 0 -> >0 transitions).
    previous_satisfaction: u64,

    // === Cumulative Power Tracking ===
    /// Cumulative power units delivered: sum of (satisfaction × ticks) over time.
    /// Factories compute their share via: current - last_observed.
    power_delivered: u64,

    /// Tick when power_delivered was last updated.
    last_delivery_tick: Ticks,

    // === Online Capacity (from power-generating factories currently running) ===
    /// Power capacity from fuel generators currently online (mid-cycle).
    /// Updated atomically by factories with Release ordering.
    /// Read during power phase with Acquire ordering.
    /// This allows multiple segments to update the same network concurrently.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    online_fuel_capacity: AtomicU64,

    // === Online Consumption (from consumer factories currently mid-cycle) ===
    /// Power consumption from consumer factories currently mid-cycle.
    /// Updated atomically by factories when they start/complete cycles.
    /// Idle factories (waiting for inputs/outputs) don't consume power.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    online_consumption: AtomicU64,

    /// Dirty flag: set when production or consumption changes.
    /// Atomic because report_capacity_online/offline use &self.
    /// Recalculation only happens in update() when this is set.
    #[rkyv(with = AtomicLoad<Relaxed>)]
    dirty: AtomicBool,

    // === Cyclic Generator Tracking ===
    /// Per-cycle peak supply from cyclic generators (solar, wind, etc.).
    /// Each entry maps a `PowerCycleId` to the sum of peak power for all
    /// generators on this network driven by that cycle.
    /// Expected to be very small (0-3 entries).
    cyclic_supplies: Vec<(PowerCycleId, Power)>,

    // === Energy Buffer Pool ===
    /// Current energy stored in the pool (Joules).
    /// Surplus production fills this; deficit consumption drains it.
    pool_level: Energy,

    /// Maximum pool capacity (Joules). Sum of all attached buffer capacities.
    pool_capacity: Energy,
}

impl PowerNetwork {
    /// Creates a new empty power network.
    pub fn new() -> Self {
        Self {
            current_tick: 0,
            passive_supply: 0,
            passive_consumption: 0,
            theoretical_fuel_supply: 0,
            total_consumption: 0,
            current_satisfaction: 0, // 0% when empty (no production, no consumption)
            previous_satisfaction: 0, // Start at 0 so first generation triggers wake broadcast
            power_delivered: 0,
            last_delivery_tick: 0,
            online_fuel_capacity: AtomicU64::new(0),
            online_consumption: AtomicU64::new(0),
            dirty: AtomicBool::new(true), // Start dirty to ensure first update() recalculates
            cyclic_supplies: Vec::new(),
            pool_level: 0,
            pool_capacity: 0,
        }
    }

    /// Sentinel placeholder used to fill gaps in index-addressed reference
    /// tables (see `Universe::run_phase2`). Reads `satisfaction()` as 100%
    /// so consumers attached to non-existent networks behave as fully
    /// powered — preserves the prior `collect_network_satisfactions`
    /// `POWER_SCALE` default when no `Vec<u64>` snapshot is built.
    pub fn placeholder_full_satisfaction() -> Self {
        let mut net = Self::new();
        net.current_satisfaction = POWER_SCALE;
        net
    }

    // === Passive Generator Management ===

    /// Adds a passive generator to the network.
    ///
    /// Passive generators produce power continuously while linked.
    /// Their supply is added immediately and requires no per-tick execution.
    pub fn add_passive_generator(&mut self, output_per_tick: Power) {
        self.passive_supply += output_per_tick;
        self.dirty.store(true, Ordering::Release);
    }

    /// Removes a passive generator from the network.
    pub fn remove_passive_generator(&mut self, output_per_tick: Power) {
        self.passive_supply = self.passive_supply.saturating_sub(output_per_tick);
        self.dirty.store(true, Ordering::Release);
    }

    /// Sets the passive supply to a specific value (for rebuild after split/merge).
    pub fn set_passive_supply(&mut self, supply: Power) {
        self.passive_supply = supply;
        self.dirty.store(true, Ordering::Release);
    }

    // === Cyclic Generator Management ===

    /// Adds a cyclic generator to the network.
    ///
    /// Cyclic generators produce power modulated by a [`PowerCycle`](super::cycle::PowerCycle).
    /// Their peak output is registered here; effective output each tick is
    /// `peak_power × cycle_intensity / POWER_SCALE`.
    pub fn add_cyclic_generator(&mut self, cycle_id: PowerCycleId, peak_power: Power) {
        if let Some(entry) = self
            .cyclic_supplies
            .iter_mut()
            .find(|(id, _)| *id == cycle_id)
        {
            entry.1 += peak_power;
        } else {
            self.cyclic_supplies.push((cycle_id, peak_power));
        }
        self.dirty.store(true, Ordering::Release);
    }

    /// Removes a cyclic generator from the network.
    pub fn remove_cyclic_generator(&mut self, cycle_id: PowerCycleId, peak_power: Power) {
        if let Some(entry) = self
            .cyclic_supplies
            .iter_mut()
            .find(|(id, _)| *id == cycle_id)
        {
            entry.1 = entry.1.saturating_sub(peak_power);
            if entry.1 == 0 {
                self.cyclic_supplies.retain(|(id, _)| *id != cycle_id);
            }
        }
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the peak cyclic supply for a given cycle, or 0 if none.
    pub fn cyclic_supply(&self, cycle_id: PowerCycleId) -> Power {
        self.cyclic_supplies
            .iter()
            .find(|(id, _)| *id == cycle_id)
            .map(|(_, power)| *power)
            .unwrap_or(0)
    }

    /// Returns true if this network has any cyclic generators.
    pub fn has_cyclic_supply(&self) -> bool {
        !self.cyclic_supplies.is_empty()
    }

    /// Returns the cyclic supplies slice (for merge/split transfer).
    pub fn cyclic_supplies(&self) -> &[(PowerCycleId, Power)] {
        &self.cyclic_supplies
    }

    /// Transfers all cyclic supplies from another network into this one.
    pub fn merge_cyclic_supplies(&mut self, other: &[(PowerCycleId, Power)]) {
        for &(cycle_id, peak_power) in other {
            if let Some(entry) = self
                .cyclic_supplies
                .iter_mut()
                .find(|(id, _)| *id == cycle_id)
            {
                entry.1 += peak_power;
            } else {
                self.cyclic_supplies.push((cycle_id, peak_power));
            }
        }
        if !other.is_empty() {
            self.dirty.store(true, Ordering::Release);
        }
    }

    /// Replaces cyclic supplies with a new set (for rebuild after split/merge).
    pub fn set_cyclic_supplies(&mut self, supplies: Vec<(PowerCycleId, Power)>) {
        self.cyclic_supplies = supplies;
        self.dirty.store(true, Ordering::Release);
    }

    // === Passive Consumer Management ===

    /// Adds a passive consumer to the network.
    ///
    /// Passive consumers drain power continuously while linked (always-on).
    /// Unlike factory consumers which report online/offline during cycles,
    /// passive consumption is constant once registered.
    pub fn add_passive_consumption(&mut self, consumption_per_tick: Power) {
        self.passive_consumption += consumption_per_tick;
        self.dirty.store(true, Ordering::Release);
    }

    /// Removes a passive consumer from the network.
    pub fn remove_passive_consumption(&mut self, consumption_per_tick: Power) {
        self.passive_consumption = self
            .passive_consumption
            .saturating_sub(consumption_per_tick);
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the total passive consumption per tick.
    pub fn passive_consumption(&self) -> Power {
        self.passive_consumption
    }

    // === Fuel Generator Management (theoretical capacity tracking) ===

    /// Registers a fuel generator's theoretical capacity.
    ///
    /// Call this when a power-generating factory is added to a segment.
    /// This tracks the theoretical maximum output, not current production.
    /// Use `report_capacity_online/offline` for actual production tracking.
    pub fn register_fuel_generator(&mut self, output_per_tick: Power) {
        self.theoretical_fuel_supply += output_per_tick;
    }

    /// Unregisters a fuel generator's theoretical capacity.
    ///
    /// Call this when a power-generating factory is removed from a segment.
    pub fn unregister_fuel_generator(&mut self, output_per_tick: Power) {
        self.theoretical_fuel_supply = self.theoretical_fuel_supply.saturating_sub(output_per_tick);
    }

    /// Updates the power network for the current tick.
    ///
    /// Advances the energy buffer pool by the net production/consumption rate,
    /// then recalculates satisfaction if dirty or if the pool crossed a boundary
    /// (empty ↔ non-empty) that changes the satisfaction regime.
    ///
    /// `cyclic_intensities` is indexed by `PowerCycleId.0`; pass `&[]` when
    /// no power cycles are registered.
    ///
    /// Call this once per tick during the power phase.
    /// Forces satisfaction recalculation if the network is dirty, without
    /// advancing the energy pool or changing tick state.
    ///
    /// Use this after topology mutations (merge/split) to ensure
    /// `satisfaction()` reflects transferred production/consumption before
    /// the next tick. Does nothing if the network isn't dirty.
    pub fn flush_satisfaction(&mut self, cycles: &[PowerCycle]) {
        if self.dirty.load(Ordering::Acquire) {
            self.recalculate_satisfaction(cycles);
            self.dirty.store(false, Ordering::Release);
        }
    }

    pub fn update(&mut self, current_tick: Ticks, cycles: &[PowerCycle]) {
        // Clear transition state from previous tick.
        // If recalculate_satisfaction runs, it will set previous to the pre-change value.
        // If not dirty, previous stays equal to current, so no transition detected.
        self.previous_satisfaction = self.current_satisfaction;

        self.current_tick = current_tick;

        // Track pool state before advancing
        let pool_was_empty = self.pool_level == 0;

        // Advance pool by net surplus/deficit
        self.update_pool(cycles);

        // Check if pool crossed a boundary that changes satisfaction regime
        let pool_is_empty = self.pool_level == 0;
        let pool_boundary_crossed = pool_was_empty != pool_is_empty;

        if self.dirty.load(Ordering::Acquire) || pool_boundary_crossed {
            self.recalculate_satisfaction(cycles);
            self.dirty.store(false, Ordering::Release);
        }
    }

    // === Consumer Registration (theoretical capacity tracking) ===

    /// Registers a consumer's theoretical consumption capacity.
    ///
    /// This tracks the theoretical maximum consumption, not current draw.
    /// For actual consumption tracking, use `report_consumer_online/offline`.
    ///
    /// Note: Satisfaction calculation uses `online_consumption`, not `total_consumption`.
    pub fn register_consumer(&mut self, consumption_per_tick: Power) {
        self.total_consumption += consumption_per_tick;
        // Don't mark dirty - theoretical capacity doesn't affect satisfaction
    }

    /// Unregisters a consumer's theoretical consumption capacity.
    ///
    /// Note: Satisfaction calculation uses `online_consumption`, not `total_consumption`.
    pub fn unregister_consumer(&mut self, consumption_per_tick: Power) {
        self.total_consumption = self.total_consumption.saturating_sub(consumption_per_tick);
        // Don't mark dirty - theoretical capacity doesn't affect satisfaction
    }

    // === Satisfaction Queries ===

    /// Returns the current satisfaction ratio (0-1024, where 1024 = 100%).
    pub fn satisfaction(&self) -> u64 {
        self.current_satisfaction
    }

    /// Returns true if satisfaction increased since the last update.
    ///
    /// Use this to wake mid-cycle factories when power conditions improve,
    /// so they can reschedule their wake_at_tick for earlier completion.
    /// This includes both 0→>0 transitions AND satisfaction improvements (e.g., 50%→100%).
    pub fn satisfaction_increased(&self) -> bool {
        self.current_satisfaction > self.previous_satisfaction
    }

    /// Returns true if satisfaction changed since the last update.
    ///
    /// Use this to wake mid-cycle factories when power conditions change,
    /// so they can recompute their wake_at_tick based on new satisfaction.
    pub fn satisfaction_changed(&self) -> bool {
        self.previous_satisfaction != self.current_satisfaction
    }

    /// Returns the previous satisfaction ratio (before the last update).
    ///
    /// Useful for determining the direction of satisfaction change.
    pub fn previous_satisfaction(&self) -> u64 {
        self.previous_satisfaction
    }

    /// Returns cumulative power units delivered up to the given tick.
    ///
    /// This is a pure query - it computes the value without mutating state.
    /// The actual "committing" of power only happens in `recalculate_satisfaction()`
    /// when the satisfaction rate changes (to lock in power at the old rate).
    ///
    /// This is used for exact power accounting in lazy factory evaluation.
    /// Factories snapshot this value when executed, then compute power received
    /// during sleep via: `network.power_delivered(tick) - factory.last_observed`.
    ///
    /// Units: satisfaction × ticks (so 1024 × 100 ticks = 102400 units = 100 effective ticks).
    pub fn power_delivered(&self, current_tick: Ticks) -> u64 {
        let elapsed = current_tick.saturating_sub(self.last_delivery_tick);
        self.power_delivered + self.current_satisfaction * elapsed as u64
    }

    /// Returns the total passive supply per tick.
    pub fn passive_supply(&self) -> Power {
        self.passive_supply
    }

    /// Returns the total production capacity per tick (passive + online fuel).
    ///
    /// Does not include cyclic supply (which varies with the cycle intensity).
    pub fn total_production(&self) -> Power {
        self.passive_supply + self.online_fuel_capacity.load(Ordering::Acquire)
    }

    /// Marks the network dirty so satisfaction is recalculated on the next `update()`.
    ///
    /// Takes `&self` (not `&mut self`) because the dirty flag is atomic.
    /// Used by the orchestrator when cyclic intensities change.
    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the theoretical total consumption capacity per tick.
    ///
    /// Includes both registered factory consumption (theoretical) and passive
    /// consumption (always-on). Use `online_consumption()` for factory-only
    /// active consumption.
    pub fn total_consumption(&self) -> Power {
        self.total_consumption + self.passive_consumption
    }

    /// Returns only the registered factory consumption (excluding passive consumers).
    ///
    /// Use this when transferring consumption between networks during merge/split,
    /// since passive consumption is transferred separately.
    pub fn registered_consumption(&self) -> Power {
        self.total_consumption
    }

    // === Online Capacity Reporting (for power-generating factories) ===

    /// Called by power-generating factories when they start a cycle.
    /// IMPORTANT: Takes &self (not &mut self) - atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    /// Marks dirty; recalculation happens in next `update()`.
    pub fn report_capacity_online(&self, capacity: Power) {
        self.online_fuel_capacity
            .fetch_add(capacity, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Called by power-generating factories when they go idle.
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    /// Marks dirty; recalculation happens in next `update()`.
    pub fn report_capacity_offline(&self, capacity: Power) {
        self.online_fuel_capacity
            .fetch_sub(capacity, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the currently online fuel capacity (from mid-cycle factories).
    pub fn online_fuel_capacity(&self) -> Power {
        self.online_fuel_capacity.load(Ordering::Acquire)
    }

    // === Online Consumption Reporting (for consumer factories) ===

    /// Called by consumer factories when they start a cycle.
    /// IMPORTANT: Takes &self (not &mut self) - atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    /// Marks dirty; recalculation happens in next `update()`.
    pub fn report_consumer_online(&self, consumption: Power) {
        self.online_consumption
            .fetch_add(consumption, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Called by consumer factories when they go idle (complete cycle, waiting for inputs/outputs).
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    /// Marks dirty; recalculation happens in next `update()`.
    pub fn report_consumer_offline(&self, consumption: Power) {
        self.online_consumption
            .fetch_sub(consumption, Ordering::Release);
        self.dirty.store(true, Ordering::Release);
    }

    /// Returns the currently online consumption (from mid-cycle consumer factories).
    pub fn online_consumption(&self) -> Power {
        self.online_consumption.load(Ordering::Acquire)
    }

    /// Returns the theoretical maximum fuel supply (all registered fuel generators).
    pub fn theoretical_fuel_supply(&self) -> Power {
        self.theoretical_fuel_supply
    }

    // === Energy Buffer Pool ===

    /// Adds buffer capacity to the network's pool.
    pub fn add_buffer_capacity(&mut self, capacity: Energy) {
        self.pool_capacity += capacity;
    }

    /// Removes buffer capacity from the network's pool.
    ///
    /// If `pool_level` exceeds the new capacity, it is clamped down. In practice
    /// this branch should never fire when callers withdraw the buffer's
    /// proportional energy share via `remove_buffer_energy` first — the
    /// proportional withdrawal is mathematically guaranteed to leave
    /// `pool_level <= remaining capacity`. The clamp is retained as a safety net.
    pub fn remove_buffer_capacity(&mut self, capacity: Energy) {
        self.pool_capacity = self.pool_capacity.saturating_sub(capacity);
        if self.pool_level > self.pool_capacity {
            let was_nonzero = self.pool_level > 0;
            self.pool_level = self.pool_capacity;
            // Clamping may drain pool to zero → brownout regime change
            if was_nonzero && self.pool_level == 0 {
                self.dirty.store(true, Ordering::Release);
            }
        }
    }

    /// Adds energy directly to the pool (e.g., attaching a charged buffer).
    ///
    /// Clamped to pool capacity.
    pub fn add_buffer_energy(&mut self, amount: Energy) {
        let was_empty = self.pool_level == 0;
        self.pool_level = (self.pool_level + amount).min(self.pool_capacity);
        // Pool going from empty to non-empty ends brownout
        if was_empty && self.pool_level > 0 {
            self.dirty.store(true, Ordering::Release);
        }
    }

    /// Removes energy from the pool (e.g., detaching a buffer with proportional charge).
    ///
    /// Clamped to `pool_level`. In practice the `amount` is a proportional share
    /// (`pool_level * buf_capacity / pool_capacity`) which is always `<= pool_level`,
    /// so the clamp should never fire. Returns the amount actually removed.
    pub fn remove_buffer_energy(&mut self, amount: Energy) -> Energy {
        let removed = amount.min(self.pool_level);
        self.pool_level -= removed;
        // Pool draining to zero → brownout regime change
        if removed > 0 && self.pool_level == 0 {
            self.dirty.store(true, Ordering::Release);
        }
        removed
    }

    /// Returns the current pool level (Joules).
    pub fn pool_level(&self) -> Energy {
        self.pool_level
    }

    /// Returns the maximum pool capacity (Joules).
    pub fn pool_capacity(&self) -> Energy {
        self.pool_capacity
    }

    // === Internal ===

    /// Computes total production including cyclic supply at current intensities.
    fn total_production_with_cyclic(&self, cycles: &[PowerCycle]) -> Power {
        let online_fuel = self.online_fuel_capacity.load(Ordering::Acquire);
        let cyclic_effective: u64 = self
            .cyclic_supplies
            .iter()
            .map(|(id, peak)| {
                let intensity = cycles
                    .get(id.0 as usize)
                    .map(|c| c.intensity())
                    .unwrap_or(0);
                ((*peak as u128 * intensity as u128) >> POWER_SHIFT) as u64
            })
            .sum();
        self.passive_supply + online_fuel + cyclic_effective
    }

    /// Advances pool level by the net production/consumption rate.
    ///
    /// Power rates are integer J/tick, so no fractional accumulator is needed
    /// (unlike FluidNetwork which uses scaled rates).
    fn update_pool(&mut self, cycles: &[PowerCycle]) {
        if self.pool_capacity == 0 {
            return;
        }

        let total_prod = self.total_production_with_cyclic(cycles);
        let active_consumption =
            self.online_consumption.load(Ordering::Acquire) + self.passive_consumption;

        if total_prod >= active_consumption {
            // Surplus: fill pool
            let surplus = total_prod - active_consumption;
            self.pool_level = (self.pool_level + surplus).min(self.pool_capacity);
        } else {
            // Deficit: drain pool
            let deficit = active_consumption - total_prod;
            self.pool_level = self.pool_level.saturating_sub(deficit);
        }
    }

    /// Recalculates satisfaction ratio from production and consumption.
    ///
    /// Before changing satisfaction, flushes pending power at the old rate.
    /// This ensures exact power accounting for lazy factory evaluation.
    ///
    /// Total production includes passive generators, online fuel capacity,
    /// and cyclic generators at their current intensities.
    /// Consumption uses only online_consumption (mid-cycle factories), not total_consumption.
    fn recalculate_satisfaction(&mut self, cycles: &[PowerCycle]) {
        // Flush pending power at OLD rate before changing satisfaction
        let elapsed = self.current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.power_delivered += self.current_satisfaction * elapsed as u64;
            self.last_delivery_tick = self.current_tick;
        }

        self.previous_satisfaction = self.current_satisfaction;

        let total_prod = self.total_production_with_cyclic(cycles);

        // Active consumption = mid-cycle factories + always-on passive consumers
        let active_consumption =
            self.online_consumption.load(Ordering::Acquire) + self.passive_consumption;

        if total_prod == 0 && active_consumption == 0 {
            // Empty network: 100% if pool has energy, 0% otherwise
            self.current_satisfaction = if self.pool_level > 0 { POWER_SCALE } else { 0 };
        } else if active_consumption == 0 {
            // Has production but no active consumption = 100% satisfaction
            self.current_satisfaction = POWER_SCALE;
        } else if self.pool_level > 0 || total_prod >= active_consumption {
            // Pool draining or production meets/exceeds consumption = 100%
            self.current_satisfaction = POWER_SCALE;
        } else {
            // Pool empty and consumption > production: brownout
            self.current_satisfaction =
                ((total_prod << POWER_SHIFT) / active_consumption).min(POWER_SCALE);
        }
    }
}

impl Default for PowerNetwork {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for PowerNetwork {
    fn clone(&self) -> Self {
        Self {
            current_tick: self.current_tick,
            passive_supply: self.passive_supply,
            passive_consumption: self.passive_consumption,
            theoretical_fuel_supply: self.theoretical_fuel_supply,
            total_consumption: self.total_consumption,
            current_satisfaction: self.current_satisfaction,
            previous_satisfaction: self.previous_satisfaction,
            power_delivered: self.power_delivered,
            last_delivery_tick: self.last_delivery_tick,
            online_fuel_capacity: AtomicU64::new(self.online_fuel_capacity.load(Ordering::Relaxed)),
            online_consumption: AtomicU64::new(self.online_consumption.load(Ordering::Relaxed)),
            dirty: AtomicBool::new(self.dirty.load(Ordering::Relaxed)),
            cyclic_supplies: self.cyclic_supplies.clone(),
            pool_level: self.pool_level,
            pool_capacity: self.pool_capacity,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_network_has_zero_satisfaction() {
        let mut network = PowerNetwork::new();
        network.update(10, &[]);
        // No production, no consumption = 0% satisfaction (empty infrastructure)
        assert_eq!(network.satisfaction(), 0);
        assert_eq!(network.total_production(), 0);
    }

    #[test]
    fn production_only_network_has_full_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.update(1, &[]);
        assert_eq!(network.total_production(), 100);
        // Has production but no consumers = 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn passive_generator_adds_to_production() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.update(1, &[]);
        assert_eq!(network.total_production(), 100);
        // Has production, no consumers = 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_ratio_calculation() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.update(1, &[]);

        // Report a consumer coming online (mid-cycle) with 100 power/tick consumption
        network.report_consumer_online(100);
        network.update(2, &[]);
        // production = 100, consumption = 100 -> 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Report another consumer coming online with 100 power/tick
        network.report_consumer_online(100);
        network.update(3, &[]);
        // production = 100, consumption = 200 -> 50% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn satisfaction_clamped_to_100_percent() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(1000);
        network.report_consumer_online(100);
        network.update(1, &[]);
        // production = 1000, consumption = 100 -> should clamp to 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_zero_when_no_production() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1, &[]);
        // No generators, but has active consumer -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn satisfaction_increased_detects_transitions() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1, &[]);
        // No production -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
        assert!(!network.satisfaction_increased());

        // Add a generator
        network.add_passive_generator(100);
        network.update(2, &[]);
        // Now has production -> satisfaction > 0
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert!(network.satisfaction_increased()); // 0 -> 1024

        // Next tick - no longer a transition
        network.update(3, &[]);
        assert!(!network.satisfaction_increased()); // 1024 -> 1024
    }

    #[test]
    fn consumer_offline_increases_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.report_consumer_online(100);
        network.report_consumer_online(100);
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // One consumer goes offline (idle)
        network.report_consumer_offline(100);
        network.update(2, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn power_delivered_accumulates_correctly() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.report_consumer_online(100);

        // Initialize satisfaction at tick 0 (network starts at 0% until first update)
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE); // 100% with 100 prod / 100 cons

        // Update for 10 ticks at 100% satisfaction
        for tick in 1..=10 {
            network.update(tick, &[]);
        }

        // 10 ticks × 1024 = 10240 power units
        let power = network.power_delivered(10);
        assert_eq!(power, 10 * POWER_SCALE);
    }

    #[test]
    fn power_delivered_flushes_on_satisfaction_change() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.report_consumer_online(100);

        // Initialize satisfaction at tick 0 (network starts at 0% until first update)
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Update for 5 ticks at 100% (ticks 1-5)
        for tick in 1..=5 {
            network.update(tick, &[]);
        }
        // Power at tick 5: 5 × 1024 = 5120
        assert_eq!(network.power_delivered(5), 5 * POWER_SCALE);

        // Another consumer comes online -> 50% satisfaction
        // The flush at the OLD rate happens in update(6) for the tick 5->6 period
        network.report_consumer_online(100);
        network.update(6, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Update for 4 more ticks at 50% (ticks 7-10)
        for tick in 7..=10 {
            network.update(tick, &[]);
        }

        // Power accounting with dirty-bit approach:
        // - Ticks 1-5: 5 x 1024 = 5120 (flushed by power_delivered(5))
        // - Tick 5->6: 1 x 1024 = 1024 (flushed at OLD rate in update(6) before recalc)
        // - Ticks 6->10: 4 x 512 = 2048 (flushed at new rate)
        // Total: 5120 + 1024 + 2048 = 8192
        let power = network.power_delivered(10);
        assert_eq!(power, 6 * POWER_SCALE + 4 * (POWER_SCALE / 2));
    }

    #[test]
    fn online_capacity_contributes_to_satisfaction() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1, &[]);
        // No production -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);

        // Report fuel generator coming online
        network.report_capacity_online(100);
        network.update(2, &[]);
        // 100 fuel capacity / 100 consumption = 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Report fuel generator going offline
        network.report_capacity_offline(100);
        network.update(3, &[]);
        // Back to 0%
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn idle_consumers_dont_affect_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);

        // Register theoretical consumption (idle factory)
        network.register_consumer(100);
        network.update(1, &[]);
        // No active consumption -> 100% satisfaction (production only)
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Factory starts cycle (comes online)
        network.report_consumer_online(100);
        network.update(2, &[]);
        // Now active -> 100% satisfaction (100 prod / 100 cons)
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Factory goes idle
        network.report_consumer_offline(100);
        network.update(3, &[]);
        // Back to 100% (no active consumption)
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn no_spurious_wake_when_satisfaction_stays_at_100_percent() {
        let mut network = PowerNetwork::new();
        // Start with excess production: 200 prod, 100 cons = 100% (clamped)
        network.add_passive_generator(200);
        network.report_consumer_online(100);
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // First update DOES trigger wake (0->100% is a real transition)
        assert!(network.satisfaction_increased()); // 0 -> 1024

        // Second tick establishes baseline at 100%
        network.update(2, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert!(!network.satisfaction_increased()); // No longer a transition

        // Add another consumer: 200 prod, 200 cons = 100% (exact match)
        // Satisfaction stays at 100% (was 100%, now 100%)
        network.report_consumer_online(100);
        network.update(3, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // Should NOT trigger wake - satisfaction stayed at 100%
        assert!(!network.satisfaction_increased());
        assert!(!network.satisfaction_changed()); // Both 1024 -> 1024

        // Remove a consumer: 200 prod, 100 cons = 100% (excess again)
        network.report_consumer_offline(100);
        network.update(4, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // Should NOT trigger wake - satisfaction stayed at 100%
        assert!(!network.satisfaction_increased());
        assert!(!network.satisfaction_changed()); // Both 1024 -> 1024
    }

    #[test]
    fn remove_passive_generator_reduces_production() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.add_passive_generator(100);
        network.update(1, &[]);
        assert_eq!(network.passive_supply(), 200);

        // Remove one generator
        network.remove_passive_generator(100);
        network.update(2, &[]);
        assert_eq!(network.passive_supply(), 100);

        // Remove the other
        network.remove_passive_generator(100);
        network.update(3, &[]);
        assert_eq!(network.passive_supply(), 0);

        // Removing from zero saturates to zero
        network.remove_passive_generator(100);
        assert_eq!(network.passive_supply(), 0);
    }

    #[test]
    fn fuel_generator_registration_tracks_theoretical_supply() {
        let mut network = PowerNetwork::new();

        // Register fuel generators
        network.register_fuel_generator(100);
        network.register_fuel_generator(100);
        network.register_fuel_generator(500);
        assert_eq!(network.theoretical_fuel_supply(), 700);

        // Unregister one
        network.unregister_fuel_generator(100);
        assert_eq!(network.theoretical_fuel_supply(), 600);

        // Unregister another
        network.unregister_fuel_generator(500);
        assert_eq!(network.theoretical_fuel_supply(), 100);
    }

    // =========================================================================
    // Energy Buffer Pool Tests
    // =========================================================================

    #[test]
    fn pool_fills_with_surplus_production() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_passive_generator(200);
        network.report_consumer_online(100);

        // Surplus = 100/tick. Each update() advances pool by one tick.
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 100);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        network.update(2, &[]);
        assert_eq!(network.pool_level(), 200);
    }

    #[test]
    fn pool_drains_with_deficit_consumption() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_buffer_energy(5000);
        network.add_passive_generator(50);
        network.report_consumer_online(100);

        // Deficit = 50/tick. Pool drains but satisfaction stays at 100%
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 4950);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn brownout_when_pool_empty() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        // Pool starts empty, no buffer energy added
        network.add_passive_generator(50);
        network.report_consumer_online(100);

        // update(0): dirty=true → recalculate. Pool empty + deficit → brownout (50%)
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // update(1): pool still 0, no boundary cross, not dirty → satisfaction unchanged
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 0);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn regime_transition_draining_to_empty_to_brownout() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_buffer_energy(100);
        network.add_passive_generator(50);
        network.report_consumer_online(100);

        // Deficit = 50/tick. Pool = 100. Will last 2 ticks.
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 50);
        assert_eq!(network.satisfaction(), POWER_SCALE); // Pool still has energy

        network.update(2, &[]);
        assert_eq!(network.pool_level(), 0);
        // Pool just emptied → brownout
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn pool_capped_at_capacity() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(100);
        network.add_buffer_energy(90);
        network.add_passive_generator(50);
        // No consumers, so all surplus goes to pool
        network.update(0, &[]);

        network.update(1, &[]);
        // 90 + 50 = 140, capped at 100
        assert_eq!(network.pool_level(), 100);
    }

    #[test]
    fn pool_floors_at_zero() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_buffer_energy(10);
        network.report_consumer_online(100);
        network.update(0, &[]);

        network.update(1, &[]);
        // 10 - 100 = -90, floored at 0
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn no_pool_advancement_when_zero_capacity() {
        // When no buffers are attached, pool mechanics are completely skipped
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.report_consumer_online(100);

        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert_eq!(network.pool_level(), 0);
        assert_eq!(network.pool_capacity(), 0);

        // Surplus production doesn't create phantom pool level
        network.report_consumer_offline(100);
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn add_remove_buffer_capacity() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(500);
        network.add_buffer_capacity(300);
        assert_eq!(network.pool_capacity(), 800);

        network.remove_buffer_capacity(200);
        assert_eq!(network.pool_capacity(), 600);
    }

    #[test]
    fn remove_capacity_clamps_pool_level() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        network.add_buffer_energy(800);

        network.remove_buffer_capacity(500);
        assert_eq!(network.pool_capacity(), 500);
        assert_eq!(network.pool_level(), 500); // Clamped
    }

    #[test]
    fn add_buffer_energy_clamps_to_capacity() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(100);
        network.add_buffer_energy(200);
        assert_eq!(network.pool_level(), 100); // Clamped to capacity
    }

    #[test]
    fn remove_buffer_energy_returns_actual() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        network.add_buffer_energy(50);

        let removed = network.remove_buffer_energy(200);
        assert_eq!(removed, 50); // Only 50 available
        assert_eq!(network.pool_level(), 0);
    }

    #[test]
    fn power_delivered_correct_with_pool_transition() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_buffer_energy(100);
        network.add_passive_generator(50);
        network.report_consumer_online(100);

        // Each update() advances pool by one tick of deficit (50/tick).
        // - update(1): dirty=true, recalculate.
        //   Flush: elapsed=1, power_delivered += 0*1=0 (initial sat=0). last_delivery=1.
        //   Pool: 100-50=50. pool>0 → satisfaction=1024.
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE); // Pool covers deficit

        // - update(2): pool 50→0. Boundary crossed → recalculate.
        //   Flush: elapsed=1, power_delivered += 1024*1=1024. last_delivery=2.
        //   Pool empty, cons>prod → satisfaction=512.
        network.update(2, &[]);
        assert_eq!(network.pool_level(), 0);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // - update(3-5): pool stays 0. No boundary cross, not dirty.
        network.update(3, &[]);
        network.update(4, &[]);
        network.update(5, &[]);

        // power_delivered(5) = 1024 + 512*(5-2) = 1024 + 1536 = 2560
        assert_eq!(network.power_delivered(5), 1024 + 3 * (POWER_SCALE / 2));
    }

    #[test]
    fn empty_network_with_pool_has_full_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        network.add_buffer_energy(500);
        // No producers, no consumers, but pool has energy
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn existing_behavior_preserved_without_buffers() {
        // Verify all existing behavior is unchanged when pool_capacity=0
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.report_consumer_online(200);
        network.update(1, &[]);
        // 100/200 = 50% (no pool to cover deficit)
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    // =========================================================================
    // Dirty Flag Propagation Tests
    // =========================================================================

    #[test]
    fn add_buffer_energy_sets_dirty_when_pool_was_empty() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        // Initial update: dirty=true → recalculate (empty network = 0%)
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), 0);

        // Add energy between ticks: pool 0→500 → should set dirty
        network.add_buffer_energy(500);

        // Next update should recalculate: empty network with pool energy = 100%
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn remove_buffer_energy_sets_dirty_when_pool_drains() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        network.add_buffer_energy(500);
        // Initial update: pool has energy, empty network → 100%
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Remove all energy between ticks: pool 500→0 → should set dirty
        network.remove_buffer_energy(500);

        // Next update: empty network, pool empty → 0%
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn remove_buffer_capacity_clamp_sets_dirty_when_pool_drains() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(1000);
        network.add_buffer_energy(500);
        network.update(0, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Reduce capacity to 0 → clamps pool to 0 → should set dirty
        network.remove_buffer_capacity(1000);
        assert_eq!(network.pool_level(), 0);

        network.update(1, &[]);
        assert_eq!(network.satisfaction(), 0);
    }

    // =========================================================================
    // Passive Consumption Tests
    // =========================================================================

    #[test]
    fn passive_consumption_affects_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.add_passive_consumption(100);
        network.update(1, &[]);
        // 100 prod / 100 passive cons = 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);

        network.add_passive_consumption(100);
        network.update(2, &[]);
        // 100 prod / 200 passive cons = 50%
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn passive_consumption_combines_with_online() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.add_passive_consumption(50);
        network.report_consumer_online(50);
        network.update(1, &[]);
        // 100 prod / (50 passive + 50 online = 100) = 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);

        network.add_passive_consumption(100);
        network.update(2, &[]);
        // 100 prod / (150 passive + 50 online = 200) = 50%
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn passive_consumption_drains_pool() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_buffer_energy(200);
        network.add_passive_generator(50);
        network.add_passive_consumption(100);

        // Deficit = 50/tick. Pool = 200.
        network.update(1, &[]);
        assert_eq!(network.pool_level(), 150);
        assert_eq!(network.satisfaction(), POWER_SCALE); // Pool covers deficit

        network.update(2, &[]);
        assert_eq!(network.pool_level(), 100);

        network.update(3, &[]);
        assert_eq!(network.pool_level(), 50);

        network.update(4, &[]);
        assert_eq!(network.pool_level(), 0);
        // Pool just emptied → brownout
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn remove_passive_consumption_restores_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(100);
        network.add_passive_consumption(200);
        network.update(1, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        network.remove_passive_consumption(100);
        network.update(2, &[]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn total_consumption_includes_passive() {
        let mut network = PowerNetwork::new();
        network.register_consumer(100);
        network.add_passive_consumption(50);
        assert_eq!(network.total_consumption(), 150);
    }

    // =========================================================================
    // Cyclic Generator Tests
    // =========================================================================

    #[test]
    fn cyclic_supply_at_full_intensity() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.report_consumer_online(100);

        // Full intensity (1024) → 100 effective supply, 100 consumption → 100%
        network.update(1, &[PowerCycle::fixed_intensity(POWER_SCALE as u32)]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn cyclic_supply_at_half_intensity() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.report_consumer_online(100);

        // Half intensity (512) → 50 effective supply, 100 consumption → 50%
        network.update(1, &[PowerCycle::fixed_intensity(POWER_SCALE as u32 / 2)]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn cyclic_supply_at_zero_intensity() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.report_consumer_online(100);

        // Zero intensity → 0 effective supply → 0%
        network.update(1, &[PowerCycle::fixed_intensity(0)]);
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn cyclic_plus_passive_supply() {
        let mut network = PowerNetwork::new();
        network.add_passive_generator(50);
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.report_consumer_online(100);

        // 50 passive + 50 cyclic (half intensity) = 100 vs 100 consumption → 100%
        network.update(1, &[PowerCycle::fixed_intensity(POWER_SCALE as u32 / 2)]);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn multiple_cycles_on_same_network() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100); // solar
        network.add_cyclic_generator(PowerCycleId(1), 100); // wind
        network.report_consumer_online(200);

        // Solar at full (1024), wind at full (1024) → 200 supply, 200 consumption → 100%
        network.update(
            1,
            &[
                PowerCycle::fixed_intensity(POWER_SCALE as u32),
                PowerCycle::fixed_intensity(POWER_SCALE as u32),
            ],
        );
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Solar at full, wind at zero → 100 supply, 200 consumption → 50%
        network.mark_dirty();
        network.update(
            2,
            &[
                PowerCycle::fixed_intensity(POWER_SCALE as u32),
                PowerCycle::fixed_intensity(0),
            ],
        );
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn cyclic_supply_contributes_to_pool() {
        let mut network = PowerNetwork::new();
        network.add_buffer_capacity(10000);
        network.add_cyclic_generator(PowerCycleId(0), 200);
        network.report_consumer_online(100);

        // 200 cyclic at full intensity - 100 consumption = 100 surplus per tick
        network.update(1, &[PowerCycle::fixed_intensity(POWER_SCALE as u32)]);
        assert_eq!(network.pool_level(), 100);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn remove_cyclic_generator() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.add_cyclic_generator(PowerCycleId(0), 50);
        assert_eq!(network.cyclic_supply(PowerCycleId(0)), 150);

        network.remove_cyclic_generator(PowerCycleId(0), 100);
        assert_eq!(network.cyclic_supply(PowerCycleId(0)), 50);

        // Remove remaining → entry is cleaned up
        network.remove_cyclic_generator(PowerCycleId(0), 50);
        assert!(!network.has_cyclic_supply());
    }

    #[test]
    fn power_delivered_accounts_for_cyclic_changes() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.report_consumer_online(100);

        // Initialize at full intensity → 100% satisfaction
        network.update(0, &[PowerCycle::fixed_intensity(POWER_SCALE as u32)]);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Run 5 ticks at full
        for tick in 1..=5 {
            network.update(tick, &[PowerCycle::fixed_intensity(POWER_SCALE as u32)]);
        }
        assert_eq!(network.power_delivered(5), 5 * POWER_SCALE);

        // Drop to half intensity → 50% satisfaction
        network.mark_dirty();
        network.update(6, &[PowerCycle::fixed_intensity(POWER_SCALE as u32 / 2)]);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Run 4 more ticks at half
        for tick in 7..=10 {
            network.update(tick, &[PowerCycle::fixed_intensity(POWER_SCALE as u32 / 2)]);
        }

        // 6 ticks at 1024 + 4 ticks at 512 = 6144 + 2048 = 8192
        assert_eq!(
            network.power_delivered(10),
            6 * POWER_SCALE + 4 * (POWER_SCALE / 2)
        );
    }

    #[test]
    fn merge_cyclic_supplies() {
        let mut network = PowerNetwork::new();
        network.add_cyclic_generator(PowerCycleId(0), 100);
        network.add_cyclic_generator(PowerCycleId(1), 50);

        let other_supplies = vec![
            (PowerCycleId(0), 200), // merge with existing
            (PowerCycleId(2), 75),  // new cycle
        ];
        network.merge_cyclic_supplies(&other_supplies);

        assert_eq!(network.cyclic_supply(PowerCycleId(0)), 300);
        assert_eq!(network.cyclic_supply(PowerCycleId(1)), 50);
        assert_eq!(network.cyclic_supply(PowerCycleId(2)), 75);
    }
}
