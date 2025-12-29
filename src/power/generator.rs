//! Power generators that produce energy for the power network.

use crate::logistics::BufferedInputConnection;
use crate::logistics::buffered_connection::Connection;
use crate::types::{Energy, ItemType, Ticks};

// ============================================================================
// ID Types
// ============================================================================

/// Identifier for a constant generator within a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConstantGeneratorId(pub usize);

/// Identifier for a fuel generator within a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FuelGeneratorId(pub usize);

// ============================================================================
// Config Structs (Immutable)
// ============================================================================

/// Immutable configuration for a constant generator.
#[derive(Debug, Clone)]
pub struct ConstantGeneratorConfig {
    /// Power output in Joules per tick.
    pub output_per_tick: Energy,
    /// Maximum energy stored in the generator buffer.
    pub buffer_capacity: Energy,
    /// Refill trigger threshold for the buffer.
    pub refill_threshold: Energy,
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
    /// Maximum energy stored in the generator buffer.
    pub buffer_capacity: Energy,
    /// Refill trigger threshold for the buffer.
    pub refill_threshold: Energy,
}

// ============================================================================
// GeneratorArrays (SoA Layout)
// ============================================================================

/// Structure of Arrays for generator execution data.
///
/// Uses separate arrays for constant and fuel generators since they have
/// different update patterns and data requirements. Fuel generators support
/// lazy evaluation while constant generators run every tick (trivial O(1) logic).
#[derive(Debug, Default)]
pub struct GeneratorArrays {
    // === CONSTANT GENERATORS (simple, no lazy eval needed) ===
    /// Current energy in each constant generator's buffer.
    constant_buffers: Vec<Energy>,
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
    /// Current energy in each fuel generator's buffer.
    fuel_buffers: Vec<Energy>,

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
        assert!(
            config.output_per_tick < config.buffer_capacity,
            "output per tick must be less than buffer capacity"
        );
        assert!(
            config.refill_threshold <= config.buffer_capacity,
            "refill threshold must not exceed buffer capacity"
        );

        let id = ConstantGeneratorId(self.constant_buffers.len());
        self.constant_buffers.push(0);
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
        assert!(
            config.max_output_per_tick < config.buffer_capacity,
            "max output per tick must be less than buffer capacity"
        );
        assert!(
            config.refill_threshold <= config.buffer_capacity,
            "refill threshold must not exceed buffer capacity"
        );

        let id = FuelGeneratorId(self.fuel_buffers.len());

        // Hot path
        self.fuel_is_awake.push(true); // Start awake to run initial tick
        self.fuel_wake_at_tick.push(None);
        self.fuel_last_computed_tick.push(0);
        self.fuel_buffers.push(0);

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
        self.constant_buffers.len()
    }

    /// Returns the number of fuel generators.
    pub fn fuel_count(&self) -> usize {
        self.fuel_buffers.len()
    }

    /// Returns a mutable reference to a fuel generator's input connection.
    pub fn fuel_input_mut(&mut self, id: FuelGeneratorId) -> Option<&mut BufferedInputConnection> {
        self.fuel_inputs.get_mut(id.0)
    }

    /// Returns a reference to a fuel generator's input connection.
    pub fn fuel_input(&self, id: FuelGeneratorId) -> Option<&BufferedInputConnection> {
        self.fuel_inputs.get(id.0)
    }

    /// Wakes a fuel generator if it needs refilling (call when fuel is delivered).
    ///
    /// Only wakes the generator if its buffer is below the refill threshold.
    /// If the buffer is already full, there's no need to wake - the generator
    /// will be woken when power is consumed and the buffer drops.
    pub fn wake_fuel(&mut self, id: FuelGeneratorId) {
        let idx = id.0;
        if idx >= self.fuel_buffers.len() {
            return;
        }
        let config = &self.fuel_configs[idx];
        // Only wake if buffer needs refilling
        if self.fuel_buffers[idx] < config.refill_threshold {
            self.fuel_is_awake[idx] = true;
        }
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

    /// Returns the current buffer level of a fuel generator.
    pub fn fuel_buffer(&self, id: FuelGeneratorId) -> Energy {
        self.fuel_buffers.get(id.0).copied().unwrap_or(0)
    }

    /// Returns the total output capacity per tick across all enabled generators.
    ///
    /// This is the sum of:
    /// - `output_per_tick` for enabled constant generators
    /// - `max_output_per_tick` for enabled fuel generators
    pub fn total_output_per_tick(&self) -> Energy {
        let mut total: Energy = 0;

        // Constant generators
        for i in 0..self.constant_buffers.len() {
            if self.constant_enabled[i] {
                total += self.constant_configs[i].output_per_tick;
            }
        }

        // Fuel generators (use max_output_per_tick as capacity)
        for i in 0..self.fuel_buffers.len() {
            if self.fuel_enabled[i] {
                total += self.fuel_configs[i].max_output_per_tick;
            }
        }

        total
    }

    /// Produce energy from all constant generators.
    ///
    /// Constant generators have trivial O(1) logic and don't benefit from lazy evaluation.
    pub fn produce_constant(&mut self, ticks: Ticks) -> Energy {
        let mut total = 0;
        for i in 0..self.constant_buffers.len() {
            if !self.constant_enabled[i] {
                continue;
            }
            let config = &self.constant_configs[i];
            let buffer = &mut self.constant_buffers[i];

            if *buffer < config.refill_threshold {
                *buffer = config.buffer_capacity;
            }

            let desired = config.output_per_tick * ticks;
            let produced = desired.min(*buffer);
            *buffer -= produced;
            total += produced;
        }
        total
    }

    /// Produce energy from fuel generators using lazy evaluation.
    ///
    /// Only awake generators run. After producing, generators sleep if:
    /// - Buffer is at capacity (no need to consume fuel)
    /// - No fuel available and buffer is empty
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
            let buffer = &mut self.fuel_buffers[i];
            let input = &mut self.fuel_inputs[i];

            // Refill buffer from fuel if needed
            if *buffer < config.refill_threshold
                && input.current_item_type() == Some(config.fuel_type)
                && config.joules_per_fuel_item > 0
            {
                let missing = config.buffer_capacity.saturating_sub(*buffer);
                let fuel_needed = missing.div_ceil(config.joules_per_fuel_item);
                let available_fuel = input.buffered_item_count() as u64;
                let fuel_to_consume = available_fuel.min(fuel_needed) as u16;

                if fuel_to_consume > 0 {
                    let leftover = input.dec_item_count(fuel_to_consume);
                    let consumed = fuel_to_consume - leftover;
                    let added = consumed as u64 * config.joules_per_fuel_item;
                    *buffer = (*buffer + added).min(config.buffer_capacity);
                }
            }

            // Produce energy
            let desired = config.max_output_per_tick * ticks;
            let produced = desired.min(*buffer);
            *buffer -= produced;
            total += produced;

            // Determine next sleep state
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
        let config = &self.fuel_configs[idx];
        let buffer = self.fuel_buffers[idx];
        let has_fuel = self.fuel_inputs[idx].buffered_item_count() > 0;

        // If buffer is at capacity, sleep until power is consumed
        if buffer >= config.buffer_capacity {
            // Sleep indefinitely until wake_fuel() is called
            return;
        }

        // If no fuel and buffer below threshold, sleep until fuel arrives
        if !has_fuel && buffer < config.refill_threshold {
            // Sleep indefinitely until wake_fuel() is called
            return;
        }

        // Otherwise, stay awake for next tick (still has fuel to consume or power to produce)
        self.fuel_is_awake[idx] = true;
    }

    /// Wake fuel generators that need refilling AND have fuel available.
    ///
    /// Called after power distribution when generators may need to refill.
    /// Only wakes generators where BOTH conditions are met:
    /// 1. Buffer is below refill threshold (needs refilling)
    /// 2. Fuel is available in the input connection (can refill)
    pub fn wake_fuel_generators_needing_refill(&mut self) {
        for i in 0..self.fuel_buffers.len() {
            if !self.fuel_enabled[i] {
                continue;
            }
            let config = &self.fuel_configs[i];
            let needs_refill = self.fuel_buffers[i] < config.refill_threshold;
            let has_fuel = self.fuel_inputs[i].buffered_item_count() > 0;

            // Only wake if buffer needs refilling AND fuel is available
            if needs_refill && has_fuel {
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
            buffer_capacity: 1000,
            refill_threshold: 200,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Add fuel
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 10);

        // Generate for 1 tick (max 500J, needs 1 fuel item at 1000J/item)
        let energy = arrays.produce_fuel_lazy(1, 1);
        assert_eq!(energy, 500); // Capped at max_output_per_tick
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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
                buffer_capacity: ticks,
                refill_threshold: 1,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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

        // Third tick: generator wakes and produces
        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(energy, 500);
    }

    #[test]
    fn fuel_generator_stays_awake_while_has_fuel() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 100,
                max_output_per_tick: 50,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Add enough fuel for several ticks
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 50);

        // Run multiple ticks - should produce each time
        for tick in 1..=5 {
            let energy = arrays.produce_fuel_lazy(1, tick);
            assert_eq!(energy, 50, "Should produce on tick {}", tick);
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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
                buffer_capacity: 1000,
                refill_threshold: 200,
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

        // Second tick: should produce
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 500);
    }

    #[test]
    fn wake_fuel_generators_needing_refill_requires_both_conditions() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Run once without fuel - generator goes to sleep with buffer = 0
        arrays.produce_fuel_lazy(1, 1);
        assert_eq!(arrays.fuel_buffer(id), 0);

        // Case 1: Buffer low, NO fuel -> should NOT wake
        arrays.wake_fuel_generators_needing_refill();
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Should not wake when no fuel available");

        // Add fuel now (buffer is still 0, below threshold)
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 5);

        // Case 2: Buffer low, HAS fuel -> should wake
        arrays.wake_fuel_generators_needing_refill();
        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(
            energy, 500,
            "Should wake when buffer low AND fuel available"
        );

        // Now buffer is high (500 consumed from 1000 = buffer at 500, above threshold 200)
        // Run until buffer is drained below threshold
        for tick in 4..=6 {
            arrays.produce_fuel_lazy(1, tick);
        }
        // Buffer should still be above threshold (500 - 3*500 = would need more fuel refills)
        // But with fuel available it stays awake and refills

        // Verify generator stays awake while it has fuel and buffer needs attention
        let energy = arrays.produce_fuel_lazy(1, 7);
        assert!(energy > 0, "Generator should continue producing with fuel");
    }

    // ========================================================================
    // AND Condition Wake Tests
    // ========================================================================

    #[test]
    fn wake_fuel_only_wakes_when_buffer_below_threshold() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 500,
                max_output_per_tick: 100,
                buffer_capacity: 500,
                refill_threshold: 200,
            },
            100,
        );

        // Add fuel, run once to consume fuel and produce energy
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 1);
        arrays.produce_fuel_lazy(1, 1);
        // Buffer = 500 - 100 = 400 (above threshold 200)

        // Run until buffer drops below threshold
        // tick 2: 400 - 100 = 300
        // tick 3: 300 - 100 = 200 (at threshold)
        // tick 4: 200 - 100 = 100 (below threshold, generator goes to sleep since no fuel)
        for tick in 2..=4 {
            arrays.produce_fuel_lazy(1, tick);
        }
        assert_eq!(arrays.fuel_buffer(id), 100);

        // Generator is now sleeping (buffer below threshold, no fuel)
        // Verify it's sleeping by checking no production
        let energy = arrays.produce_fuel_lazy(1, 5);
        assert_eq!(energy, 0, "Generator should be sleeping");
        assert_eq!(
            arrays.fuel_buffer(id),
            100,
            "Buffer unchanged while sleeping"
        );

        // Add fuel
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 1);

        // wake_fuel should wake it since buffer (100) < threshold (200)
        arrays.wake_fuel(id);
        let energy = arrays.produce_fuel_lazy(1, 6);
        assert_eq!(energy, 100, "Should wake when buffer < threshold");
    }

    #[test]
    fn wake_fuel_generators_needing_refill_does_not_wake_without_fuel() {
        let mut arrays = GeneratorArrays::new();
        arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Run once - no fuel, generator goes to sleep
        arrays.produce_fuel_lazy(1, 1);

        // Buffer is 0 (below threshold), but no fuel available
        // wake_fuel_generators_needing_refill should NOT wake
        arrays.wake_fuel_generators_needing_refill();

        // Generator should still be sleeping, produce nothing
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Generator should stay asleep without fuel");
    }

    #[test]
    fn wake_requires_both_low_buffer_and_fuel_available() {
        let mut arrays = GeneratorArrays::new();
        let id = arrays.add_fuel(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Run once without fuel - generator sleeps
        arrays.produce_fuel_lazy(1, 1);
        assert_eq!(arrays.fuel_buffer(id), 0);

        // Try wake_fuel_generators_needing_refill - should NOT wake (no fuel)
        arrays.wake_fuel_generators_needing_refill();
        let energy = arrays.produce_fuel_lazy(1, 2);
        assert_eq!(energy, 0, "Should not wake without fuel");

        // Now add fuel AND wake - should wake (both conditions met)
        arrays.fuel_input_mut(id).unwrap().inc_item_count(1, 5);
        arrays.wake_fuel(id); // This should wake because buffer < threshold

        let energy = arrays.produce_fuel_lazy(1, 3);
        assert_eq!(energy, 500, "Should produce after fuel added and woken");
    }
}
