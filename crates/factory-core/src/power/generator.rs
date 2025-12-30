//! Power generators that produce energy for the power network.

use crate::logistics::BufferedInputConnection;
use crate::logistics::buffered_connection::Connection;
use factory_types::{ConstantGeneratorId, Energy, FuelGeneratorId, ItemType, Ticks};

// ============================================================================
// Config Structs (Immutable)
// ============================================================================

/// Immutable configuration for a constant generator.
#[derive(Debug, Clone)]
pub struct ConstantGeneratorConfig {
    /// Power output in Joules per tick.
    pub output_per_tick: Energy,
}

/// Immutable configuration for a fuel generator.
#[derive(Debug, Clone)]
pub struct FuelGeneratorConfig {
    /// Which item type is valid fuel.
    pub fuel_type: ItemType,
    /// Energy produced per fuel item consumed.
    pub joules_per_fuel_item: Energy,
    /// Maximum power output per tick (throttles consumption).
    pub max_output_per_tick: Energy,
}

// ============================================================================
// GeneratorArrays (SoA Layout)
// ============================================================================

/// Structure of Arrays for generator execution data.
///
/// Uses separate arrays for constant and fuel generators since they have
/// different update patterns and data requirements. Fuel generators support
/// lazy evaluation while constant generators run every tick (trivial O(1) logic).
///
/// Generators produce energy directly to the network each tick - no internal buffers.
/// This matches the satisfaction-based consumption model used by factories.
#[derive(Debug, Default)]
pub struct GeneratorArrays {
    // === CONSTANT GENERATORS (simple, no lazy eval needed) ===
    /// Whether each constant generator is enabled.
    constant_enabled: Vec<bool>,
    /// Immutable configuration for constant generators.
    constant_configs: Vec<ConstantGeneratorConfig>,

    // === FUEL GENERATORS - HOT PATH ===
    /// Whether generator is awake (needs to run this tick).
    fuel_is_awake: Vec<bool>,
    /// Scheduled wake tick (one-shot, cleared after firing).
    fuel_wake_at_tick: Vec<Option<Ticks>>,
    /// Last tick when generator was computed (for lazy fast-forward).
    fuel_last_computed_tick: Vec<Ticks>,

    // === FUEL GENERATORS - WARM PATH ===
    /// Whether each fuel generator is enabled.
    fuel_enabled: Vec<bool>,
    /// Fuel input connections (contains buffered fuel items).
    fuel_inputs: Vec<BufferedInputConnection>,

    // === FUEL GENERATORS - COLD PATH ===
    /// Immutable configuration for fuel generators.
    fuel_configs: Vec<FuelGeneratorConfig>,
}

impl GeneratorArrays {
    /// Creates a new empty GeneratorArrays.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a constant generator and returns its ID.
    pub fn add_constant(&mut self, config: ConstantGeneratorConfig) -> ConstantGeneratorId {
        let id = ConstantGeneratorId(self.constant_enabled.len());
        self.constant_enabled.push(true);
        self.constant_configs.push(config);
        id
    }

    /// Adds a fuel generator and returns its ID.
    pub fn add_fuel(
        &mut self,
        config: FuelGeneratorConfig,
        fuel_buffer_capacity: u16,
    ) -> FuelGeneratorId {
        let id = FuelGeneratorId(self.fuel_enabled.len());

        // Hot path
        self.fuel_is_awake.push(true); // Start awake to run initial tick
        self.fuel_wake_at_tick.push(None);
        self.fuel_last_computed_tick.push(0);

        // Warm path
        self.fuel_enabled.push(true);
        self.fuel_inputs.push(BufferedInputConnection::new(
            fuel_buffer_capacity,
            Some(vec![config.fuel_type]),
        ));

        // Cold path
        self.fuel_configs.push(config);

        id
    }

    /// Returns the number of constant generators.
    pub fn constant_count(&self) -> usize {
        self.constant_enabled.len()
    }

    /// Returns the number of fuel generators.
    pub fn fuel_count(&self) -> usize {
        self.fuel_enabled.len()
    }

    /// Returns a mutable reference to a fuel generator's input connection.
    pub fn fuel_input_mut(&mut self, id: FuelGeneratorId) -> Option<&mut BufferedInputConnection> {
        self.fuel_inputs.get_mut(id.0)
    }

    /// Returns a reference to a fuel generator's input connection.
    pub fn fuel_input(&self, id: FuelGeneratorId) -> Option<&BufferedInputConnection> {
        self.fuel_inputs.get(id.0)
    }

    /// Wakes a fuel generator (call when fuel is delivered).
    ///
    /// Wakes the generator so it can consume the newly delivered fuel.
    pub fn wake_fuel(&mut self, id: FuelGeneratorId) {
        let idx = id.0;
        if idx >= self.fuel_enabled.len() {
            return;
        }
        self.fuel_is_awake[idx] = true;
    }

    /// Enables or disables a constant generator.
    pub fn set_constant_enabled(&mut self, id: ConstantGeneratorId, enabled: bool) {
        if let Some(e) = self.constant_enabled.get_mut(id.0) {
            *e = enabled;
        }
    }

    /// Enables or disables a fuel generator.
    pub fn set_fuel_enabled(&mut self, id: FuelGeneratorId, enabled: bool) {
        if let Some(e) = self.fuel_enabled.get_mut(id.0) {
            *e = enabled;
            if enabled {
                // Wake when re-enabled
                self.fuel_is_awake[id.0] = true;
            }
        }
    }

    /// Returns whether a constant generator is enabled.
    pub fn is_constant_enabled(&self, id: ConstantGeneratorId) -> bool {
        self.constant_enabled.get(id.0).copied().unwrap_or(false)
    }

    /// Returns whether a fuel generator is enabled.
    pub fn is_fuel_enabled(&self, id: FuelGeneratorId) -> bool {
        self.fuel_enabled.get(id.0).copied().unwrap_or(false)
    }

    /// Returns the total output capacity per tick across all enabled generators.
    ///
    /// This is the sum of:
    /// - `output_per_tick` for enabled constant generators
    /// - `max_output_per_tick` for enabled fuel generators
    pub fn total_output_per_tick(&self) -> Energy {
        let mut total: Energy = 0;

        // Constant generators
        for i in 0..self.constant_enabled.len() {
            if self.constant_enabled[i] {
                total += self.constant_configs[i].output_per_tick;
            }
        }

        // Fuel generators (use max_output_per_tick as capacity)
        for i in 0..self.fuel_enabled.len() {
            if self.fuel_enabled[i] {
                total += self.fuel_configs[i].max_output_per_tick;
            }
        }

        total
    }

    /// Produce energy from all constant generators.
    ///
    /// Constant generators produce directly - no buffers to manage.
    /// Returns the total energy produced (for API compatibility, though
    /// satisfaction is calculated from total_output_per_tick()).
    pub fn produce_constant(&mut self, ticks: Ticks) -> Energy {
        let mut total = 0;
        for i in 0..self.constant_enabled.len() {
            if self.constant_enabled[i] {
                total += self.constant_configs[i].output_per_tick * ticks;
            }
        }
        total
    }

    /// Produce energy from fuel generators using lazy evaluation.
    ///
    /// Fuel generators consume fuel at their max_output_per_tick rate each tick.
    /// Generators sleep when no fuel is available and wake when fuel arrives.
    pub fn produce_fuel_lazy(&mut self, ticks: Ticks, current_tick: Ticks) -> Energy {
        let mut total = 0;

        for i in 0..self.fuel_is_awake.len() {
            // Check if should run
            if !self.should_run_fuel(i, current_tick) {
                continue;
            }

            // Clear wake state
            self.fuel_is_awake[i] = false;
            self.fuel_wake_at_tick[i] = None;
            self.fuel_last_computed_tick[i] = current_tick;

            if !self.fuel_enabled[i] {
                continue;
            }

            let config = &self.fuel_configs[i];
            let input = &mut self.fuel_inputs[i];

            // Consume fuel for this tick's output
            if input.current_item_type() == Some(config.fuel_type)
                && config.joules_per_fuel_item > 0
            {
                let energy_needed = config.max_output_per_tick * ticks;
                let fuel_needed = energy_needed.div_ceil(config.joules_per_fuel_item);
                let available_fuel = input.buffered_item_count() as u64;
                let fuel_to_consume = available_fuel.min(fuel_needed) as u16;

                if fuel_to_consume > 0 {
                    input.dec_item_count(fuel_to_consume);
                    // Energy produced is based on fuel consumed
                    total += fuel_to_consume as u64 * config.joules_per_fuel_item;
                }
            }

            // Determine next sleep state based on fuel availability
            self.update_fuel_sleep_state(i);
        }

        total
    }

    /// Check if a fuel generator should run this tick.
    fn should_run_fuel(&self, idx: usize, current_tick: Ticks) -> bool {
        if self.fuel_is_awake[idx] {
            return true;
        }
        if let Some(wake_tick) = self.fuel_wake_at_tick[idx] {
            return current_tick >= wake_tick;
        }
        false
    }

    /// Update sleep state for a fuel generator after it runs.
    fn update_fuel_sleep_state(&mut self, idx: usize) {
        let has_fuel = self.fuel_inputs[idx].buffered_item_count() > 0;

        // If no fuel, sleep until fuel arrives (wake_fuel will be called)
        if !has_fuel {
            // Sleep indefinitely until wake_fuel() is called
            return;
        }

        // Has fuel - stay awake for next tick
        self.fuel_is_awake[idx] = true;
    }

    /// Wake fuel generators that have fuel available.
    ///
    /// Called to wake sleeping generators when fuel may have been delivered.
    pub fn wake_fuel_generators_with_fuel(&mut self) {
        for i in 0..self.fuel_enabled.len() {
            if !self.fuel_enabled[i] {
                continue;
            }
            let has_fuel = self.fuel_inputs[i].buffered_item_count() > 0;

            if has_fuel {
                self.fuel_is_awake[i] = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // Constant Generator Tests
    // ========================================================================

    #[test]
    fn constant_generator_produces_energy() {
        let mut arrays = GeneratorArrays::new();
        arrays.add_constant(ConstantGeneratorConfig {
            output_per_tick: 100,
        });

        let energy = arrays.produce_constant(1);
        assert_eq!(energy, 100);

        let energy = arrays.produce_constant(5);
        assert_eq!(energy, 500);
    }

    #[test]
    fn constant_generator_disabled_produces_nothing() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_constant(ConstantGeneratorConfig {
            output_per_tick: 100,
        });

        arrays.set_constant_enabled(id, false);
        let energy = arrays.produce_constant(5);
        assert_eq!(energy, 0);
    }

    // ========================================================================
    // Fuel Generator Tests
    // ========================================================================

    #[test]
    fn fuel_generator_consumes_fuel_and_produces_energy() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Add fuel
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 10);

        // Generate for 1 tick - consumes 1 fuel item (1000J), produces 1000J
        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 1000); // 1 fuel item consumed * 1000J/item
        assert_eq!(arrays.fuel_input(id).unwrap().buffered_item_count(), 9);
    }

    #[test]
    fn fuel_generator_without_fuel_produces_nothing() {
        let mut arrays = GeneratorArrays::new();
        arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_wrong_fuel_type_produces_nothing() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Add wrong fuel type (type 2 instead of type 1)
        // Note: BufferedInputConnection filters by type, so this won't actually add
        arrays.fuel_input_mut(id).unwrap().inc_item_count(2, 10);

        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_large_ticks_consumes_available_fuel() {
        let ticks: u64 = 65535;
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1,
                max_output_per_tick: 1,
            },
            ticks as u16,
        );

        arrays
            .fuel_input_mut(id)
            .unwrap()
            .inc_item_count(1, ticks as u16);

        let energy = arrays.produce_fuel_lazy(ticks, 1);
        assert_eq!(energy, ticks);
        assert_eq!(arrays.fuel_input(id).unwrap().buffered_item_count(), 0);
    }

    // ========================================================================
    // Wake Functionality Tests
    // ========================================================================

    #[test]
    fn fuel_generator_sleeps_when_no_fuel_available() {
        let mut arrays = GeneratorArrays::new();
        arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 100,
                max_output_per_tick: 50,
            },
            100,
        );

        // First tick: generator runs (starts awake) but produces nothing
        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);

        // Second tick: generator should be sleeping, won't run
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_wakes_when_fuel_delivered() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // First tick: no fuel, produces nothing, goes to sleep
        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);

        // Second tick: still sleeping
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0);

        // Add fuel and wake the generator
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 10);
        arrays.wake_fuel(id);

        // Third tick: generator wakes and produces (1 fuel = 1000J)
        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(energy, 1000);
    }

    #[test]
    fn fuel_generator_stays_awake_while_has_fuel() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 100,
                max_output_per_tick: 50,
            },
            100,
        );

        // Add enough fuel for several ticks
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 50);

        // Run multiple ticks - should produce each time (1 fuel = 100J each tick)
        for tick in 1..=5 {
            let energy = arrays.produce_fuel_lazy(1, tick);
            assert_eq!(energy, 100, "Should produce on tick {}", tick);
        }
    }

    #[test]
    fn disabled_fuel_generator_does_not_produce() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Add fuel
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 10);

        // Disable the generator
        arrays.set_fuel_enabled(id, false);

        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);
    }

    #[test]
    fn reenabling_fuel_generator_wakes_it() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Add fuel and disable
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 10);
        arrays.set_fuel_enabled(id, false);

        // First tick: disabled, no production
        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 0);

        // Re-enable (which should also wake it)
        arrays.set_fuel_enabled(id, true);

        // Second tick: should produce (1 fuel = 1000J)
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 1000);
    }

    #[test]
    fn wake_fuel_generators_with_fuel_wakes_sleeping_generators() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Run once without fuel - generator goes to sleep
        arrays.produce_fuel_lazy(1, 1);

        // Case 1: NO fuel -> should NOT wake
        arrays.wake_fuel_generators_with_fuel();
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Should not wake when no fuel available");

        // Add fuel
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 5);

        // Case 2: HAS fuel -> should wake
        arrays.wake_fuel_generators_with_fuel();
        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(energy, 1000, "Should wake when fuel available");

        // Verify generator stays awake while it has fuel
        let energy = arrays.produce_fuel_lazy(1, 4);
        assert!(energy > 0, "Generator should continue producing with fuel");
    }

    #[test]
    fn wake_fuel_generators_with_fuel_does_not_wake_without_fuel() {
        let mut arrays = GeneratorArrays::new();
        arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Run once - no fuel, generator goes to sleep
        arrays.produce_fuel_lazy(1, 1);

        // No fuel available - wake_fuel_generators_with_fuel should NOT wake
        arrays.wake_fuel_generators_with_fuel();

        // Generator should still be sleeping, produce nothing
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Generator should stay asleep without fuel");
    }

    #[test]
    fn wake_fuel_wakes_generator_when_fuel_added() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
            },
            100,
        );

        // Run once without fuel - generator sleeps
        arrays.produce_fuel_lazy(1, 1);

        // Try wake_fuel_generators_with_fuel - should NOT wake (no fuel)
        arrays.wake_fuel_generators_with_fuel();
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Should not wake without fuel");

        // Add fuel AND wake
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 5);
        arrays.wake_fuel(id);

        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(energy, 1000, "Should produce after fuel added and woken");
    }
}
