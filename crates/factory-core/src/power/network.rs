//! Power network using satisfaction ratios instead of per-consumer buffers.
//!
//! Power networks track total production and consumption, computing a satisfaction
//! ratio (0-1024, where 1024 = 100%). Factories operate at reduced efficiency
//! proportional to this ratio (brownout model).

use crate::logistics::BufferedInputConnection;
use crate::power::generator::{ConstantGeneratorConfig, FuelGeneratorConfig, GeneratorArrays};
use factory_types::{ConstantGeneratorId, FuelGeneratorId, Power, Ticks};
use std::sync::atomic::{AtomicU64, Ordering};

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
    /// SoA execution state for all generators.
    generators: GeneratorArrays,

    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,

    // === Satisfaction tracking ===
    /// Total power production capacity per tick (sum of all enabled generators).
    total_production: Power,

    /// Total power consumption per tick (sum of all registered consumers).
    total_consumption: Power,

    /// Current satisfaction ratio (0-1024, where 1024 = 100%).
    current_satisfaction: u64,

    /// Minimum satisfaction observed since last reset (for lazy eval).
    min_satisfaction_since: u64,

    /// Tick when min_satisfaction_since was last reset.
    last_satisfaction_tick: Ticks,

    /// Previous satisfaction (for detecting 0 -> >0 transitions).
    previous_satisfaction: u64,

    // === Cumulative Power Tracking ===
    /// Cumulative power units delivered: sum of (satisfaction × ticks) over time.
    /// Factories compute their share via: current - last_observed.
    power_delivered: u64,

    /// Tick when power_delivered was last updated.
    last_delivery_tick: Ticks,

    // === Fuel Generator Capacity (from power-generating factories) ===
    /// Fuel generator capacity contributed by power-generating factories.
    /// Updated atomically by factories with Release ordering.
    /// Read during power phase with Acquire ordering.
    /// This allows multiple segments to update the same network concurrently.
    fuel_capacity: AtomicU64,
}

impl PowerNetwork {
    /// Creates a new empty power network.
    pub fn new() -> Self {
        Self {
            generators: GeneratorArrays::new(),
            current_tick: 0,
            total_production: 0,
            total_consumption: 0,
            current_satisfaction: POWER_SCALE, // 100% when no consumption
            min_satisfaction_since: POWER_SCALE,
            last_satisfaction_tick: 0,
            previous_satisfaction: 0, // Start at 0 so first generation triggers wake broadcast
            power_delivered: 0,
            last_delivery_tick: 0,
            fuel_capacity: AtomicU64::new(0),
        }
    }

    /// Adds a constant generator to the network.
    pub fn add_constant_generator(
        &mut self,
        config: ConstantGeneratorConfig,
    ) -> ConstantGeneratorId {
        self.generators.add_constant(config)
    }

    /// Adds a fuel-based generator to the network.
    pub fn add_fuel_generator(
        &mut self,
        config: FuelGeneratorConfig,
        fuel_buffer_capacity: u16,
    ) -> FuelGeneratorId {
        self.generators.add_fuel(config, fuel_buffer_capacity)
    }

    /// Returns a mutable reference to a fuel generator's input connection.
    pub fn fuel_input_mut(&mut self, id: FuelGeneratorId) -> Option<&mut BufferedInputConnection> {
        self.generators.fuel_input_mut(id)
    }

    /// Returns a reference to a fuel generator's input connection.
    pub fn fuel_input(&self, id: FuelGeneratorId) -> Option<&BufferedInputConnection> {
        self.generators.fuel_input(id)
    }

    /// Wakes a fuel generator (call when fuel is delivered to its input).
    pub fn wake_fuel_generator(&mut self, id: FuelGeneratorId) {
        self.generators.wake_fuel(id);
    }

    /// Generate power and update satisfaction ratio.
    ///
    /// This runs generators to consume fuel and updates total_production based
    /// on enabled generators. The satisfaction ratio is then recalculated.
    ///
    /// Fuel generators use lazy evaluation and only run when awake.
    pub fn generate(&mut self, ticks: Ticks) {
        self.current_tick = self.current_tick.wrapping_add(ticks);

        // Wake fuel generators that have fuel
        // (catches fuel delivered in previous tick's Phase 3)
        self.generators.wake_fuel_generators_with_fuel();

        // Run generators to consume fuel and update wake state
        let _ = self.generators.produce_constant(ticks);
        let _ = self.generators.produce_fuel_lazy(ticks, self.current_tick);

        // Update production capacity from generators
        self.total_production = self.generators.total_output_per_tick();

        // Recalculate satisfaction
        self.recalculate_satisfaction();
    }

    // === Consumer Registration ===

    /// Registers a consumer with the network, adding to total consumption.
    ///
    /// Call this when a factory is added to a segment bound to this network.
    pub fn register_consumer(&mut self, consumption_per_tick: Power) {
        self.total_consumption = self.total_consumption.wrapping_add(consumption_per_tick);
        self.recalculate_satisfaction();
    }

    /// Unregisters a consumer from the network, removing from total consumption.
    ///
    /// Call this when a factory is removed or disabled.
    pub fn unregister_consumer(&mut self, consumption_per_tick: Power) {
        self.total_consumption = self.total_consumption.saturating_sub(consumption_per_tick);
        self.recalculate_satisfaction();
    }

    // === Satisfaction Queries ===

    /// Returns the current satisfaction ratio (0-1024, where 1024 = 100%).
    pub fn satisfaction(&self) -> u64 {
        self.current_satisfaction
    }

    /// Returns the minimum satisfaction since the given tick (for lazy eval).
    ///
    /// If `since_tick` is at or after `last_satisfaction_tick`, returns current satisfaction.
    /// Otherwise returns the tracked minimum.
    pub fn min_satisfaction_since(&self, since_tick: Ticks) -> u64 {
        if since_tick >= self.last_satisfaction_tick {
            self.current_satisfaction
        } else {
            self.min_satisfaction_since
        }
    }

    /// Takes the minimum satisfaction and resets tracking for a new observation period.
    ///
    /// Returns the minimum satisfaction observed since the last reset, then resets
    /// the minimum to the current satisfaction for the next observation period.
    pub fn take_min_satisfaction(&mut self) -> u64 {
        let min = self.min_satisfaction_since;
        self.min_satisfaction_since = self.current_satisfaction;
        self.last_satisfaction_tick = self.current_tick;
        min
    }

    /// Returns true if satisfaction just transitioned from 0 to >0.
    ///
    /// Use this to broadcast wake events when power becomes available.
    pub fn satisfaction_just_became_available(&self) -> bool {
        self.previous_satisfaction == 0 && self.current_satisfaction > 0
    }

    /// Returns cumulative power units delivered, flushing any pending accumulation.
    ///
    /// This is used for exact power accounting in lazy factory evaluation.
    /// Factories snapshot this value when executed, then compute power received
    /// during sleep via: `network.power_delivered() - factory.last_observed`.
    ///
    /// Units: satisfaction × ticks (so 1024 × 100 ticks = 102400 units = 100 effective ticks).
    pub fn power_delivered(&mut self, current_tick: Ticks) -> u64 {
        // Flush pending power at current rate
        let elapsed = current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.power_delivered += self.current_satisfaction * elapsed;
            self.last_delivery_tick = current_tick;
        }
        self.power_delivered
    }

    /// Returns the total production capacity per tick.
    pub fn total_production(&self) -> Power {
        self.total_production
    }

    /// Returns the total consumption per tick.
    pub fn total_consumption(&self) -> Power {
        self.total_consumption
    }

    // === Fuel Capacity Reporting (for power-generating factories) ===

    /// Called by power-generating factories when they start a cycle.
    /// IMPORTANT: Takes &self (not &mut self) - atomics don't need mutable borrow.
    /// This allows multiple segments to update the same network concurrently.
    pub fn report_fuel_online(&self, capacity: Power) {
        self.fuel_capacity.fetch_add(capacity, Ordering::Release);
    }

    /// Called by power-generating factories when they go idle.
    /// IMPORTANT: Takes &self (not &mut self) for concurrent segment access.
    pub fn report_fuel_offline(&self, capacity: Power) {
        self.fuel_capacity.fetch_sub(capacity, Ordering::Release);
    }

    /// Returns the fuel capacity from power-generating factories.
    /// Called during power phase with Acquire ordering.
    pub fn fuel_capacity(&self) -> Power {
        self.fuel_capacity.load(Ordering::Acquire)
    }

    // === Internal ===

    /// Recalculates satisfaction ratio from production and consumption.
    ///
    /// Before changing satisfaction, flushes pending power at the old rate.
    /// This ensures exact power accounting for lazy factory evaluation.
    ///
    /// Total production includes both constant generators (from self.total_production)
    /// and fuel capacity from power-generating factories (from self.fuel_capacity).
    fn recalculate_satisfaction(&mut self) {
        // Flush pending power at OLD rate before changing satisfaction
        let elapsed = self.current_tick.saturating_sub(self.last_delivery_tick);
        if elapsed > 0 {
            self.power_delivered += self.current_satisfaction * elapsed;
            self.last_delivery_tick = self.current_tick;
        }

        self.previous_satisfaction = self.current_satisfaction;

        if self.total_consumption == 0 {
            self.current_satisfaction = POWER_SCALE; // 100% if no consumption
        } else {
            // Total production = constant generators + fuel from power-generating factories
            let fuel = self.fuel_capacity.load(Ordering::Acquire);
            let total_prod = self.total_production + fuel;
            // satisfaction = (production << 10) / consumption, clamped to 1024
            self.current_satisfaction =
                ((total_prod << POWER_SHIFT) / self.total_consumption).min(POWER_SCALE);
        }

        // Update min tracking
        if self.current_satisfaction < self.min_satisfaction_since {
            self.min_satisfaction_since = self.current_satisfaction;
        }
    }

    /// Returns the number of constant generators in the network.
    pub fn constant_generator_count(&self) -> usize {
        self.generators.constant_count()
    }

    /// Returns the number of fuel generators in the network.
    pub fn fuel_generator_count(&self) -> usize {
        self.generators.fuel_count()
    }

    /// Returns a reference to the generator arrays.
    pub fn generators(&self) -> &GeneratorArrays {
        &self.generators
    }

    /// Returns a mutable reference to the generator arrays.
    pub fn generators_mut(&mut self) -> &mut GeneratorArrays {
        &mut self.generators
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
    fn empty_network_has_full_satisfaction() {
        let mut network = PowerNetwork::new();
        network.generate(10);
        // No consumption = 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert_eq!(network.total_production(), 0);
    }

    #[test]
    fn constant_generator_adds_to_production() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });
        network.generate(1);
        assert_eq!(network.total_production(), 100);
        // Still 100% - no consumers registered
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_ratio_calculation() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });
        network.generate(1);

        // Register a consumer with 100 power/tick consumption
        network.register_consumer(100);
        // production = 100, consumption = 100 -> 100% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Register another consumer with 100 power/tick
        network.register_consumer(100);
        // production = 100, consumption = 200 -> 50% satisfaction
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);
    }

    #[test]
    fn satisfaction_clamped_to_100_percent() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 1000,
        });
        network.generate(1);
        network.register_consumer(100);
        // production = 1000, consumption = 100 -> should clamp to 100%
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn satisfaction_zero_when_no_production() {
        let mut network = PowerNetwork::new();
        network.register_consumer(100);
        network.generate(1);
        // No generators, but has consumer -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
    }

    #[test]
    fn satisfaction_transition_detection() {
        let mut network = PowerNetwork::new();
        network.register_consumer(100);
        network.generate(1);
        // No production -> 0% satisfaction
        assert_eq!(network.satisfaction(), 0);
        assert!(!network.satisfaction_just_became_available());

        // Add a generator
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });
        network.generate(1);
        // Now has production -> satisfaction > 0
        assert_eq!(network.satisfaction(), POWER_SCALE);
        assert!(network.satisfaction_just_became_available());

        // Next tick - no longer a transition
        network.generate(1);
        assert!(!network.satisfaction_just_became_available());
    }

    #[test]
    fn min_satisfaction_tracking() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });

        // Generate first to establish production
        network.generate(1);
        assert_eq!(network.total_production(), 100);

        // Now register consumer - satisfaction should be 100%
        network.register_consumer(100);
        assert_eq!(network.satisfaction(), POWER_SCALE);

        // Take min - should be POWER_SCALE since we had production before consumer
        let min1 = network.take_min_satisfaction();
        assert_eq!(min1, POWER_SCALE);

        // Add more consumers, reducing satisfaction to 50%
        network.register_consumer(100);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Min should now be 50%
        let min2 = network.take_min_satisfaction();
        assert_eq!(min2, POWER_SCALE / 2);

        // After take, min resets to current (50%)
        let min3 = network.take_min_satisfaction();
        assert_eq!(min3, POWER_SCALE / 2);
    }

    #[test]
    fn unregister_consumer_increases_satisfaction() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });
        network.register_consumer(100);
        network.register_consumer(100);
        network.generate(1);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Unregister one consumer
        network.unregister_consumer(100);
        assert_eq!(network.satisfaction(), POWER_SCALE);
    }

    #[test]
    fn fuel_generator_contributes_to_production() {
        let mut network = PowerNetwork::new();
        network.add_fuel_generator(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );
        network.generate(1);
        // Fuel generator contributes max_output_per_tick to total production capacity
        assert_eq!(network.total_production(), 500);
    }

    #[test]
    fn power_delivered_accumulates_correctly() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });

        // Generate first to establish production, then register consumer
        network.generate(1); // tick 1: establishes 100 production
        network.register_consumer(100); // 100% satisfaction (100 prod / 100 cons)

        // Generate for 9 more ticks (ticks 2-10)
        for _ in 0..9 {
            network.generate(1);
        }

        // At 100% satisfaction for ticks 2-10 (9 ticks), plus tick 1 was 100% (no consumer yet)
        // But tick 1 was flushed at 100% before we registered consumer
        // Total: 10 × 1024 = 10240 power units
        let power = network.power_delivered(10);
        assert_eq!(power, 10 * POWER_SCALE);
    }

    #[test]
    fn power_delivered_flushes_on_satisfaction_change() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
        });

        // Generate first to establish production
        network.generate(1); // tick 1
        network.register_consumer(100); // 100% satisfaction

        // Generate for 4 more ticks at 100% (ticks 2-5)
        for _ in 0..4 {
            network.generate(1);
        }
        // Power at tick 5: 5 × 1024 = 5120
        assert_eq!(network.power_delivered(5), 5 * POWER_SCALE);

        // Add another consumer → 50% satisfaction
        // This should flush power at the OLD rate before changing
        network.register_consumer(100);
        assert_eq!(network.satisfaction(), POWER_SCALE / 2);

        // Generate for 5 more ticks at 50% (ticks 6-10)
        for _ in 0..5 {
            network.generate(1);
        }

        // Total power: 5 ticks × 1024 + 5 ticks × 512 = 5120 + 2560 = 7680
        let power = network.power_delivered(10);
        assert_eq!(power, 5 * POWER_SCALE + 5 * (POWER_SCALE / 2));
    }
}
