//! Power generators that produce energy for the power network.

use crate::logistics::BufferedInputConnection;
use crate::logistics::buffered_connection::Connection;
use crate::types::{Energy, ItemType};

/// A generator that produces constant power regardless of demand.
#[derive(Debug, Clone)]
pub struct ConstantGenerator {
    /// Power output in Joules per tick.
    output_per_tick: Energy,
    /// Whether the generator is currently enabled.
    enabled: bool,
}

impl ConstantGenerator {
    /// Creates a new constant generator with the specified output per tick.
    pub fn new(output_per_tick: Energy) -> Self {
        Self {
            output_per_tick,
            enabled: true,
        }
    }

    /// Returns the energy produced over the given number of ticks.
    pub fn generate(&self, ticks: u32) -> Energy {
        if self.enabled {
            self.output_per_tick * ticks as u64
        } else {
            0
        }
    }

    /// Enables or disables the generator.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Returns whether the generator is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns the output per tick.
    pub fn output_per_tick(&self) -> Energy {
        self.output_per_tick
    }
}

/// A generator that consumes fuel items to produce power.
#[derive(Debug, Clone)]
pub struct FuelGenerator {
    /// Input connection for fuel (follows existing pattern).
    fuel_input: BufferedInputConnection,
    /// Which item type is valid fuel.
    fuel_type: ItemType,
    /// Energy produced per fuel item consumed.
    joules_per_fuel_item: Energy,
    /// Maximum power output per tick (throttles consumption).
    max_output_per_tick: Energy,
    /// Whether the generator is currently enabled.
    enabled: bool,
}

impl FuelGenerator {
    /// Creates a new fuel-based generator.
    pub fn new(
        fuel_type: ItemType,
        fuel_buffer_capacity: u16,
        joules_per_fuel_item: Energy,
        max_output_per_tick: Energy,
    ) -> Self {
        Self {
            fuel_input: BufferedInputConnection::new(fuel_buffer_capacity, Some(vec![fuel_type])),
            fuel_type,
            joules_per_fuel_item,
            max_output_per_tick,
            enabled: true,
        }
    }

    /// Returns a mutable reference to the fuel input for belt connections.
    pub fn fuel_input_mut(&mut self) -> &mut BufferedInputConnection {
        &mut self.fuel_input
    }

    /// Returns a reference to the fuel input.
    pub fn fuel_input(&self) -> &BufferedInputConnection {
        &self.fuel_input
    }

    /// Generate power by consuming fuel. Returns actual energy produced.
    pub fn generate(&mut self, ticks: u32) -> Energy {
        if !self.enabled {
            return 0;
        }

        let max_energy = self.max_output_per_tick * ticks as u64;

        // Check if we have the right fuel type
        if self.fuel_input.current_item_type() != Some(self.fuel_type) {
            return 0;
        }

        // Calculate how much fuel we need for max output
        let fuel_needed = max_energy.div_ceil(self.joules_per_fuel_item) as u16;
        let available_fuel = self.fuel_input.buffered_item_count();
        let fuel_to_consume = fuel_needed.min(available_fuel);

        if fuel_to_consume == 0 {
            return 0;
        }

        // Consume fuel
        let leftover = self.fuel_input.dec_item_count(fuel_to_consume);
        let consumed = fuel_to_consume - leftover;

        // Calculate actual energy (may be less than max due to fuel shortage)
        let actual_energy = consumed as u64 * self.joules_per_fuel_item;
        actual_energy.min(max_energy)
    }

    /// Enables or disables the generator.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Returns whether the generator is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns the fuel type this generator consumes.
    pub fn fuel_type(&self) -> ItemType {
        self.fuel_type
    }

    /// Returns the energy produced per fuel item.
    pub fn joules_per_fuel_item(&self) -> Energy {
        self.joules_per_fuel_item
    }

    /// Returns the maximum output per tick.
    pub fn max_output_per_tick(&self) -> Energy {
        self.max_output_per_tick
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_generator_produces_energy() {
        let generator = ConstantGenerator::new(100);
        assert_eq!(generator.generate(1), 100);
        assert_eq!(generator.generate(5), 500);
    }

    #[test]
    fn constant_generator_disabled_produces_nothing() {
        let mut generator = ConstantGenerator::new(100);
        generator.set_enabled(false);
        assert_eq!(generator.generate(5), 0);
    }

    #[test]
    fn fuel_generator_consumes_fuel_and_produces_energy() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500);

        // Add fuel
        generator.fuel_input_mut().inc_item_count(1, 10);

        // Generate for 1 tick (max 500J, needs 1 fuel item at 1000J/item)
        let energy = generator.generate(1);
        assert_eq!(energy, 500); // Capped at max_output_per_tick
        assert_eq!(generator.fuel_input().buffered_item_count(), 9);
    }

    #[test]
    fn fuel_generator_without_fuel_produces_nothing() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500);

        let energy = generator.generate(1);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_wrong_fuel_type_produces_nothing() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500);

        // Add wrong fuel type
        generator.fuel_input_mut().inc_item_count(2, 10);

        let energy = generator.generate(1);
        assert_eq!(energy, 0);
    }
}
