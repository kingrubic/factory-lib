//! Power network using satisfaction ratios instead of per-consumer buffers.
//!
//! Power networks track total production and consumption, computing a satisfaction
//! ratio (0-1024, where 1024 = 100%). Factories operate at reduced efficiency
//! proportional to this ratio (brownout model).

use crate::logistics::BufferedInputConnection;
use crate::power::generator::{
    ConstantGeneratorConfig, ConstantGeneratorId, FuelGeneratorConfig, FuelGeneratorId,
    GeneratorArrays,
};
use crate::types::{Power, Ticks};

/// Scale factor for satisfaction ratio (1024 = 100%).
pub const POWER_SCALE: u64 = 1024;

/// Bit shift for satisfaction calculations (log2 of POWER_SCALE).
pub const POWER_SHIFT: u32 = 10;

/// Identifier for a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PowerNetworkId(pub usize);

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
            previous_satisfaction: POWER_SCALE,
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
    /// This runs generators to maintain their internal state (fuel consumption,
    /// buffer management) and updates total_production based on enabled generators.
    /// The satisfaction ratio is then recalculated.
    ///
    /// Fuel generators use lazy evaluation and only run when awake.
    pub fn generate(&mut self, ticks: Ticks) {
        self.current_tick = self.current_tick.wrapping_add(ticks);

        // Wake fuel generators that have fuel and need refilling
        // (catches fuel delivered in previous tick's Phase 3)
        self.generators.wake_fuel_generators_needing_refill();

        // Run generators to maintain their internal state
        // (fuel consumption, buffer levels, sleep/wake)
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

    /// Returns the total production capacity per tick.
    pub fn total_production(&self) -> Power {
        self.total_production
    }

    /// Returns the total consumption per tick.
    pub fn total_consumption(&self) -> Power {
        self.total_consumption
    }

    // === Internal ===

    /// Recalculates satisfaction ratio from production and consumption.
    fn recalculate_satisfaction(&mut self) {
        self.previous_satisfaction = self.current_satisfaction;

        if self.total_consumption == 0 {
            self.current_satisfaction = POWER_SCALE; // 100% if no consumption
        } else {
            // satisfaction = (production << 10) / consumption, clamped to 1024
            self.current_satisfaction =
                ((self.total_production << POWER_SHIFT) / self.total_consumption).min(POWER_SCALE);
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
            buffer_capacity: 10000,
            refill_threshold: 200,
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );
        network.generate(1);
        // Fuel generator contributes max_output_per_tick to total production capacity
        assert_eq!(network.total_production(), 500);
    }
}
