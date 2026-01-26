//! Power network using satisfaction ratios instead of per-consumer buffers.
//!
//! Power networks track total production and consumption, computing a satisfaction
//! ratio (0-1024, where 1024 = 100%). Factories operate at reduced efficiency
//! proportional to this ratio (brownout model).
//!
//! # Generator Types
//!
//! **Constant generators** produce power continuously when linked to the network.
//! They're tracked by capacity tier (e.g., "3 generators at 100W, 2 at 500W").
//!
//! **Fuel generators** are factories with `power_output_per_tick` that report
//! online/offline when starting/ending cycles. The network tracks their theoretical
//! max capacity by tier, while actual production comes from online capacity.

use factory_types::{Power, Ticks};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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
pub struct PowerNetwork {
    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,

    // === Constant Generator Tracking ===
    /// Count of constant generators by capacity tier.
    /// Key: power output per tick, Value: count of generators at that tier.
    constant_generators: HashMap<Power, u32>,

    // === Fuel Generator Tracking (theoretical capacity) ===
    /// Count of fuel generators by capacity tier (for theoretical max calculation).
    /// Key: power output per tick, Value: count of generators at that tier.
    /// This tracks ALL fuel generators, regardless of online/offline status.
    fuel_generators: HashMap<Power, u32>,

    // === Satisfaction tracking ===
    /// Total power production capacity per tick (sum of all constant generators).
    /// Updated incrementally when generators are added/removed.
    total_constant_production: Power,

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
    online_fuel_capacity: AtomicU64,

    // === Online Consumption (from consumer factories currently mid-cycle) ===
    /// Power consumption from consumer factories currently mid-cycle.
    /// Updated atomically by factories when they start/complete cycles.
    /// Idle factories (waiting for inputs/outputs) don't consume power.
    online_consumption: AtomicU64,

    /// Dirty flag: set when production or consumption changes.
    /// Atomic because report_capacity_online/offline use &self.
    /// Recalculation only happens in update() when this is set.
    dirty: AtomicBool,
}

impl PowerNetwork {
    /// Creates a new empty power network.
    pub fn new() -> Self {
        Self {
            current_tick: 0,
            constant_generators: HashMap::new(),
            fuel_generators: HashMap::new(),
            total_constant_production: 0,
            total_consumption: 0,
            current_satisfaction: 0, // 0% when empty (no production, no consumption)
            previous_satisfaction: 0, // Start at 0 so first generation triggers wake broadcast
            power_delivered: 0,
            last_delivery_tick: 0,
            online_fuel_capacity: AtomicU64::new(0),
            online_consumption: AtomicU64::new(0),
            dirty: AtomicBool::new(true), // Start dirty to ensure first update() recalculates
        }
    }

    // === Constant Generator Management ===

    /// Adds a constant generator to the network.
    ///
    /// Constant generators produce power continuously while linked.
    /// Tracks generators by capacity tier for statistics.
    pub fn add_constant_generator(&mut self, output_per_tick: Power) {
        *self.constant_generators.entry(output_per_tick).or_insert(0) += 1;
        self.total_constant_production += output_per_tick;
        self.dirty.store(true, Ordering::Release);
    }

    /// Removes a constant generator from the network.
    ///
    /// Returns false if no generator exists at this capacity tier.
    pub fn remove_constant_generator(&mut self, output_per_tick: Power) -> bool {
        if let Some(count) = self.constant_generators.get_mut(&output_per_tick)
            && *count > 0
        {
            *count -= 1;
            if *count == 0 {
                self.constant_generators.remove(&output_per_tick);
            }
            self.total_constant_production -= output_per_tick;
            self.dirty.store(true, Ordering::Release);
            return true;
        }
        false
    }

    // === Fuel Generator Management (theoretical capacity tracking) ===

    /// Registers a fuel generator's theoretical capacity.
    ///
    /// Call this when a power-generating factory is added to a segment.
    /// This tracks the theoretical maximum output, not current production.
    /// Use `report_capacity_online/offline` for actual production tracking.
    pub fn register_fuel_generator(&mut self, output_per_tick: Power) {
        *self.fuel_generators.entry(output_per_tick).or_insert(0) += 1;
    }

    /// Unregisters a fuel generator's theoretical capacity.
    ///
    /// Call this when a power-generating factory is removed from a segment.
    /// Returns false if no generator exists at this capacity tier.
    pub fn unregister_fuel_generator(&mut self, output_per_tick: Power) -> bool {
        if let Some(count) = self.fuel_generators.get_mut(&output_per_tick)
            && *count > 0
        {
            *count -= 1;
            if *count == 0 {
                self.fuel_generators.remove(&output_per_tick);
            }
            return true;
        }
        false
    }

    /// Updates the power network for the current tick.
    ///
    /// If the dirty flag is set (production or consumption changed), recalculates
    /// the satisfaction ratio. Otherwise, just updates the current tick for
    /// power delivery tracking.
    ///
    /// Call this once per tick during the power phase.
    pub fn update(&mut self, current_tick: Ticks) {
        // Clear transition state from previous tick.
        // If recalculate_satisfaction runs, it will set previous to the pre-change value.
        // If not dirty, previous stays equal to current, so no transition detected.
        self.previous_satisfaction = self.current_satisfaction;

        self.current_tick = current_tick;

        if self.dirty.load(Ordering::Acquire) {
            self.recalculate_satisfaction();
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
        self.total_consumption = self.total_consumption.wrapping_add(consumption_per_tick);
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
        self.power_delivered + self.current_satisfaction * elapsed
    }

    /// Returns the total constant production capacity per tick.
    pub fn total_constant_production(&self) -> Power {
        self.total_constant_production
    }

    /// Returns the total production capacity per tick (constant + online fuel).
    pub fn total_production(&self) -> Power {
        self.total_constant_production + self.online_fuel_capacity.load(Ordering::Acquire)
    }

    /// Returns the theoretical total consumption capacity per tick.
    ///
    /// Note: This returns the registered (theoretical) consumption, not the actual
    /// active consumption. Use `online_consumption()` for active consumption.
    pub fn total_consumption(&self) -> Power {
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

    /// Returns the theoretical maximum fuel capacity (all registered fuel generators).
    pub fn theoretical_fuel_capacity(&self) -> Power {
        self.fuel_generators
            .iter()
            .map(|(cap, count)| cap * (*count as u64))
            .sum()
    }

    // === Internal ===

    /// Recalculates satisfaction ratio from production and consumption.
    ///
    /// Before changing satisfaction, flushes pending power at the old rate.
    /// This ensures exact power accounting for lazy factory evaluation.
    ///
    /// Total production includes both constant generators and online fuel capacity.
    /// Consumption uses only online_consumption (mid-cycle factories), not total_consumption.
    fn recalculate_satisfaction(&mut self) {
        // Flush pending power at OLD rate before changing satisfaction
        let elapsed = self.current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.power_delivered += self.current_satisfaction * elapsed;
            self.last_delivery_tick = self.current_tick;
        }

        self.previous_satisfaction = self.current_satisfaction;

        // Total production = constant generators + online fuel generators
        let online_fuel = self.online_fuel_capacity.load(Ordering::Acquire);
        let total_prod = self.total_constant_production + online_fuel;

        // Only count consumption from mid-cycle factories (idle factories don't consume)
        let active_consumption = self.online_consumption.load(Ordering::Acquire);

        if total_prod == 0 && active_consumption == 0 {
            // Empty network (no generators, no active consumers) = 0% satisfaction
            self.current_satisfaction = 0;
        } else if active_consumption == 0 {
            // Has production but no active consumption = 100% satisfaction
            self.current_satisfaction = POWER_SCALE;
        } else {
            // satisfaction = (production << 10) / consumption, clamped to 1024
            self.current_satisfaction =
                ((total_prod << POWER_SHIFT) / active_consumption).min(POWER_SCALE);
        }
    }

    // === Statistics ===

    /// Returns the number of constant generators in the network.
    pub fn constant_generator_count(&self) -> usize {
        self.constant_generators.values().map(|c| *c as usize).sum()
    }

    /// Returns the number of fuel generators in the network (theoretical).
    pub fn fuel_generator_count(&self) -> usize {
        self.fuel_generators.values().map(|c| *c as usize).sum()
    }

    /// Returns the number of capacity tiers for constant generators.
    pub fn constant_generator_tiers(&self) -> usize {
        self.constant_generators.len()
    }

    /// Returns the number of capacity tiers for fuel generators.
    pub fn fuel_generator_tiers(&self) -> usize {
        self.fuel_generators.len()
    }
}

impl Default for PowerNetwork {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_network_has_zero_satisfaction() {
        let mut network = PowerNetwork::new();
        network.update(10);
        // No production, no consumption = 0% satisfaction (empty infrastructure)
        assert_eq!(network.satisfaction(), 0);
        assert_eq!(network.total_production(), 0);
    }

    #[test]
    fn production_only_network_has_full_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.update(1);
        assert_eq!(network.total_production(), 100);
        // Has production but no consumers = 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn constant_generator_adds_to_production() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.update(1);
        assert_eq!(network.total_production(), 100);
        // Has production, no consumers = 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_ratio_calculation() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.update(1);

        // Report a consumer coming online (mid-cycle) with 100 power/tick consumption
        network.report_consumer_online(100);
        network.update(2);
        // production = 100, consumption = 100 -> 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Report another consumer coming online with 100 power/tick
        network.report_consumer_online(100);
        network.update(3);
        // production = 100, consumption = 200 -> 50% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn satisfaction_clamped_to_100_percent() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(1000);
        network.report_consumer_online(100);
        network.update(1);
        // production = 1000, consumption = 100 -> should clamp to 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_zero_when_no_production() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1);
        // No generators, but has active consumer -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn satisfaction_increased_detects_transitions() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1);
        // No production -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
        assert!(!network.satisfaction_increased());

        // Add a generator
        network.add_constant_generator(100);
        network.update(2);
        // Now has production -> satisfaction > 0
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert!(network.satisfaction_increased()); // 0 -> 1024

        // Next tick - no longer a transition
        network.update(3);
        assert!(!network.satisfaction_increased()); // 1024 -> 1024
    }

    #[test]
    fn consumer_offline_increases_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.report_consumer_online(100);
        network.report_consumer_online(100);
        network.update(1);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // One consumer goes offline (idle)
        network.report_consumer_offline(100);
        network.update(2);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn power_delivered_accumulates_correctly() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.report_consumer_online(100);

        // Initialize satisfaction at tick 0 (network starts at 0% until first update)
        network.update(0);
        assert_eq!(network.satisfaction(), POWER_SCALE); // 100% with 100 prod / 100 cons

        // Update for 10 ticks at 100% satisfaction
        for tick in 1..=10 {
            network.update(tick);
        }

        // 10 ticks × 1024 = 10240 power units
        let power = network.power_delivered(10);
        assert_eq!(power, 10 * POWER_SCALE);
    }

    #[test]
    fn power_delivered_flushes_on_satisfaction_change() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.report_consumer_online(100);

        // Initialize satisfaction at tick 0 (network starts at 0% until first update)
        network.update(0);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Update for 5 ticks at 100% (ticks 1-5)
        for tick in 1..=5 {
            network.update(tick);
        }
        // Power at tick 5: 5 × 1024 = 5120
        assert_eq!(network.power_delivered(5), 5 * POWER_SCALE);

        // Another consumer comes online → 50% satisfaction
        // The flush at the OLD rate happens in update(6) for the tick 5→6 period
        network.report_consumer_online(100);
        network.update(6);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Update for 4 more ticks at 50% (ticks 7-10)
        for tick in 7..=10 {
            network.update(tick);
        }

        // Power accounting with dirty-bit approach:
        // - Ticks 1-5: 5 × 1024 = 5120 (flushed by power_delivered(5))
        // - Tick 5→6: 1 × 1024 = 1024 (flushed at OLD rate in update(6) before recalc)
        // - Ticks 6→10: 4 × 512 = 2048 (flushed at new rate)
        // Total: 5120 + 1024 + 2048 = 8192
        let power = network.power_delivered(10);
        assert_eq!(power, 6 * POWER_SCALE + 4 * (POWER_SCALE / 2));
    }

    #[test]
    fn online_capacity_contributes_to_satisfaction() {
        let mut network = PowerNetwork::new();
        network.report_consumer_online(100);
        network.update(1);
        // No production -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);

        // Report fuel generator coming online
        network.report_capacity_online(100);
        network.update(2);
        // 100 fuel capacity / 100 consumption = 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Report fuel generator going offline
        network.report_capacity_offline(100);
        network.update(3);
        // Back to 0%
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn idle_consumers_dont_affect_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);

        // Register theoretical consumption (idle factory)
        network.register_consumer(100);
        network.update(1);
        // No active consumption -> 100% satisfaction (production only)
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Factory starts cycle (comes online)
        network.report_consumer_online(100);
        network.update(2);
        // Now active -> 100% satisfaction (100 prod / 100 cons)
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Factory goes idle
        network.report_consumer_offline(100);
        network.update(3);
        // Back to 100% (no active consumption)
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn no_spurious_wake_when_satisfaction_stays_at_100_percent() {
        let mut network = PowerNetwork::new();
        // Start with excess production: 200 prod, 100 cons = 100% (clamped)
        network.add_constant_generator(200);
        network.report_consumer_online(100);
        network.update(1);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // First update DOES trigger wake (0→100% is a real transition)
        assert!(network.satisfaction_increased()); // 0 -> 1024

        // Second tick establishes baseline at 100%
        network.update(2);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert!(!network.satisfaction_increased()); // No longer a transition

        // Add another consumer: 200 prod, 200 cons = 100% (exact match)
        // Satisfaction stays at 100% (was 100%, now 100%)
        network.report_consumer_online(100);
        network.update(3);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // Should NOT trigger wake - satisfaction stayed at 100%
        assert!(!network.satisfaction_increased());
        assert!(!network.satisfaction_changed()); // Both 1024 → 1024

        // Remove a consumer: 200 prod, 100 cons = 100% (excess again)
        network.report_consumer_offline(100);
        network.update(4);
        assert_eq!(network.satisfaction(), POWER_SCALE);
        // Should NOT trigger wake - satisfaction stayed at 100%
        assert!(!network.satisfaction_increased());
        assert!(!network.satisfaction_changed()); // Both 1024 → 1024
    }

    #[test]
    fn remove_constant_generator_reduces_production() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(100);
        network.add_constant_generator(100);
        network.update(1);
        assert_eq!(network.total_constant_production(), 200);
        assert_eq!(network.constant_generator_count(), 2);

        // Remove one generator
        assert!(network.remove_constant_generator(100));
        network.update(2);
        assert_eq!(network.total_constant_production(), 100);
        assert_eq!(network.constant_generator_count(), 1);

        // Remove the other
        assert!(network.remove_constant_generator(100));
        network.update(3);
        assert_eq!(network.total_constant_production(), 0);
        assert_eq!(network.constant_generator_count(), 0);

        // Try to remove non-existent
        assert!(!network.remove_constant_generator(100));
    }

    #[test]
    fn fuel_generator_registration_tracks_theoretical_capacity() {
        let mut network = PowerNetwork::new();

        // Register fuel generators at different tiers
        network.register_fuel_generator(100);
        network.register_fuel_generator(100);
        network.register_fuel_generator(500);
        assert_eq!(network.fuel_generator_count(), 3);
        assert_eq!(network.theoretical_fuel_capacity(), 700); // 2*100 + 500

        // Unregister one
        assert!(network.unregister_fuel_generator(100));
        assert_eq!(network.fuel_generator_count(), 2);
        assert_eq!(network.theoretical_fuel_capacity(), 600); // 100 + 500

        // Try to unregister non-existent tier
        assert!(!network.unregister_fuel_generator(200));
    }

    #[test]
    fn generator_tier_counting() {
        let mut network = PowerNetwork::new();

        // Add constant generators at different tiers
        network.add_constant_generator(100);
        network.add_constant_generator(100);
        network.add_constant_generator(500);
        assert_eq!(network.constant_generator_count(), 3);
        assert_eq!(network.constant_generator_tiers(), 2); // 100 and 500

        // Add fuel generators at different tiers
        network.register_fuel_generator(200);
        network.register_fuel_generator(200);
        network.register_fuel_generator(1000);
        assert_eq!(network.fuel_generator_count(), 3);
        assert_eq!(network.fuel_generator_tiers(), 2); // 200 and 1000
    }
}
