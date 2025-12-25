//! Power generators that produce energy for the power network.

use crate::logistics::BufferedInputConnection;
use crate::logistics::buffered_connection::Connection;
use crate::types::{Energy, ItemType, Ticks};

/// A generator that produces constant power regardless of demand.
#[derive(Debug, Clone)]
pub struct ConstantGenerator {
    /// Power output in Joules per tick.
    output_per_tick: Energy,
    /// Maximum energy stored in the generator buffer.
    buffer_capacity: Energy,
    /// Refill trigger threshold for the buffer.
    refill_threshold: Energy,
    /// Whether the generator is currently enabled.
    enabled: bool,
}

impl ConstantGenerator {
    /// Creates a new constant generator with the specified output per tick and buffer settings.
    pub fn new(output_per_tick: Energy, buffer_capacity: Energy, refill_threshold: Energy) -> Self {
        assert!(
            output_per_tick < buffer_capacity,
            "output per tick must be less than buffer capacity"
        );
        assert!(
            refill_threshold <= buffer_capacity,
            "refill threshold must not exceed buffer capacity"
        );

        Self {
            output_per_tick,
            buffer_capacity,
            refill_threshold,
            enabled: true,
        }
    }

    /// Produces energy by drawing from the generator buffer.
    pub fn produce(&self, ticks: Ticks, buffer: &mut Energy) -> Energy {
        if !self.enabled {
            return 0;
        }

        if ticks == 0 {
            return 0;
        }

        let rate = self.output_per_tick;
        if rate == 0 {
            if *buffer < self.refill_threshold {
                *buffer = self.buffer_capacity;
            }
            return 0;
        }

        let mut remaining = ticks as u64;
        let mut produced = 0;
        while remaining > 0 {
            if *buffer < self.refill_threshold {
                *buffer = self.buffer_capacity;
            }

            if self.refill_threshold == 0 && *buffer == 0 {
                break;
            }

            let block = if self.refill_threshold == 0 {
                ticks_to_drain(*buffer, rate)
            } else {
                ticks_until_refill(*buffer, rate, self.refill_threshold)
            }
            .min(remaining);

            let desired = rate.saturating_mul(block);
            let produced_block = desired.min(*buffer);
            *buffer -= produced_block;
            produced += produced_block;
            remaining -= block;

            if self.refill_threshold == 0 && *buffer == 0 {
                break;
            }
        }

        produced
    }

    /// Returns the max ticks that can be batched given the current buffer state.
    pub fn safe_horizon(&self, buffer: Energy) -> Ticks {
        if !self.enabled || self.output_per_tick == 0 {
            return Ticks::MAX;
        }

        let available = if self.refill_threshold == 0 {
            buffer
        } else {
            Energy::MAX
        };

        ticks_from_energy(available, self.output_per_tick)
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

    /// Returns the buffer capacity.
    pub fn buffer_capacity(&self) -> Energy {
        self.buffer_capacity
    }

    /// Returns the refill threshold.
    pub fn refill_threshold(&self) -> Energy {
        self.refill_threshold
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
    /// Maximum energy stored in the generator buffer.
    buffer_capacity: Energy,
    /// Refill trigger threshold for the buffer.
    refill_threshold: Energy,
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
        buffer_capacity: Energy,
        refill_threshold: Energy,
    ) -> Self {
        assert!(
            max_output_per_tick < buffer_capacity,
            "max output per tick must be less than buffer capacity"
        );
        assert!(
            refill_threshold <= buffer_capacity,
            "refill threshold must not exceed buffer capacity"
        );

        Self {
            fuel_input: BufferedInputConnection::new(fuel_buffer_capacity, Some(vec![fuel_type])),
            fuel_type,
            joules_per_fuel_item,
            max_output_per_tick,
            buffer_capacity,
            refill_threshold,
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

    /// Produce energy by drawing from the generator buffer, refilling from fuel when needed.
    pub fn produce(&mut self, ticks: Ticks, buffer: &mut Energy) -> Energy {
        if !self.enabled {
            return 0;
        }

        if ticks == 0 {
            return 0;
        }

        let rate = self.max_output_per_tick;
        if rate == 0 {
            if *buffer < self.refill_threshold {
                self.try_refill(buffer);
            }
            return 0;
        }

        let mut remaining = ticks as u64;
        let mut produced = 0;
        while remaining > 0 {
            if *buffer < self.refill_threshold {
                let refilled = self.try_refill(buffer);
                if !refilled && *buffer == 0 {
                    break;
                }
            }

            let block = if self.refill_threshold == 0 || *buffer < self.refill_threshold {
                ticks_to_drain(*buffer, rate)
            } else {
                ticks_until_refill(*buffer, rate, self.refill_threshold)
            }
            .min(remaining);

            let desired = rate.saturating_mul(block);
            let produced_block = desired.min(*buffer);
            *buffer -= produced_block;
            produced += produced_block;
            remaining -= block;

            if self.refill_threshold == 0 && *buffer == 0 {
                break;
            }
        }

        produced
    }

    /// Returns the max ticks that can be batched given the current buffer and fuel state.
    pub fn safe_horizon(&self, buffer: Energy) -> Ticks {
        if !self.enabled || self.max_output_per_tick == 0 {
            return Ticks::MAX;
        }

        let mut available = buffer;
        if self.refill_threshold > 0
            && self.joules_per_fuel_item > 0
            && self.fuel_input.current_item_type() == Some(self.fuel_type)
        {
            let fuel_items = self.fuel_input.buffered_item_count() as u64;
            available = available.saturating_add(fuel_items * self.joules_per_fuel_item);
        }

        ticks_from_energy(available, self.max_output_per_tick)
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

    /// Returns the buffer capacity.
    pub fn buffer_capacity(&self) -> Energy {
        self.buffer_capacity
    }

    /// Returns the refill threshold.
    pub fn refill_threshold(&self) -> Energy {
        self.refill_threshold
    }

    fn try_refill(&mut self, buffer: &mut Energy) -> bool {
        if *buffer >= self.refill_threshold {
            return false;
        }

        // assume we have the correct fuel type, as the connection filters it
        debug_assert_eq!(self.fuel_input.item_filter(), Some(&[self.fuel_type][..]));

        if self.fuel_input.current_item_type() != Some(self.fuel_type)
            || self.joules_per_fuel_item == 0
        {
            return false;
        }

        let missing = self.buffer_capacity.saturating_sub(*buffer);
        if missing == 0 {
            return false;
        }

        let fuel_needed = missing.div_ceil(self.joules_per_fuel_item);
        let available_fuel = self.fuel_input.buffered_item_count() as u64;
        let fuel_to_consume = available_fuel.min(fuel_needed) as u16;
        if fuel_to_consume == 0 {
            return false;
        }

        let leftover = self.fuel_input.dec_item_count(fuel_to_consume);
        let consumed = fuel_to_consume - leftover;
        let added = consumed as u64 * self.joules_per_fuel_item;
        let before = *buffer;
        *buffer = (*buffer + added).min(self.buffer_capacity);
        *buffer > before
    }
}

fn ticks_until_refill(buffer: Energy, rate: Energy, threshold: Energy) -> u64 {
    if rate == 0 || buffer < threshold {
        return 0;
    }
    let diff = buffer - threshold;
    (diff / rate) + 1
}

fn ticks_to_drain(buffer: Energy, rate: Energy) -> u64 {
    if rate == 0 || buffer == 0 {
        return 0;
    }
    buffer.div_ceil(rate)
}

fn ticks_from_energy(available: Energy, rate: Energy) -> Ticks {
    if available == 0 || rate == 0 {
        return Ticks::MAX;
    }
    let ticks = available.div_ceil(rate);
    let capped = ticks.min(Ticks::MAX as u64);
    capped as Ticks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_generator_produces_energy() {
        let generator = ConstantGenerator::new(100, 1000, 200);
        let mut buffer = 0;
        assert_eq!(generator.produce(1, &mut buffer), 100);
        assert_eq!(generator.produce(5, &mut buffer), 500);
    }

    #[test]
    fn constant_generator_batches_across_refills() {
        let generator = ConstantGenerator::new(100, 250, 200);
        let mut buffer = 0;

        let produced = generator.produce(5, &mut buffer);
        assert_eq!(produced, 500);
        assert_eq!(buffer, 150);
    }

    #[test]
    fn constant_generator_safe_horizon_unbounded_with_refill() {
        let generator = ConstantGenerator::new(100, 250, 200);
        assert_eq!(generator.safe_horizon(0), Ticks::MAX);
    }

    #[test]
    fn constant_generator_safe_horizon_tracks_buffer_without_refill() {
        let generator = ConstantGenerator::new(100, 250, 0);
        assert_eq!(generator.safe_horizon(250), 3);
    }

    #[test]
    fn constant_generator_disabled_produces_nothing() {
        let mut generator = ConstantGenerator::new(100, 1000, 200);
        generator.set_enabled(false);
        let mut buffer = 0;
        assert_eq!(generator.produce(5, &mut buffer), 0);
    }

    #[test]
    fn fuel_generator_consumes_fuel_and_produces_energy() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500, 1000, 200);
        let mut buffer = 0;

        // Add fuel
        generator.fuel_input_mut().inc_item_count(1, 10);

        // Generate for 1 tick (max 500J, needs 1 fuel item at 1000J/item)
        let energy = generator.produce(1, &mut buffer);
        assert_eq!(energy, 500); // Capped at max_output_per_tick
        assert_eq!(generator.fuel_input().buffered_item_count(), 9);
    }

    #[test]
    fn fuel_generator_batches_across_refills() {
        let mut generator = FuelGenerator::new(1, 100, 100, 100, 300, 200);
        let mut buffer = 0;
        generator.fuel_input_mut().inc_item_count(1, 10);

        let produced = generator.produce(5, &mut buffer);
        assert_eq!(produced, 500);
        assert_eq!(buffer, 200);
        assert_eq!(generator.fuel_input().buffered_item_count(), 3);
    }

    #[test]
    fn fuel_generator_safe_horizon_includes_fuel_energy() {
        let mut generator = FuelGenerator::new(1, 100, 100, 100, 300, 200);
        generator.fuel_input_mut().inc_item_count(1, 3);

        assert_eq!(generator.safe_horizon(50), 4);
    }

    #[test]
    fn fuel_generator_safe_horizon_ignores_wrong_fuel() {
        let mut generator = FuelGenerator::new(1, 100, 100, 100, 300, 200);
        generator.fuel_input_mut().inc_item_count(2, 5);

        assert_eq!(generator.safe_horizon(150), 2);
    }

    #[test]
    fn fuel_generator_without_fuel_produces_nothing() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500, 1000, 200);
        let mut buffer = 0;

        let energy = generator.produce(1, &mut buffer);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_wrong_fuel_type_produces_nothing() {
        let mut generator = FuelGenerator::new(1, 100, 1000, 500, 1000, 200);
        let mut buffer = 0;

        // Add wrong fuel type
        generator.fuel_input_mut().inc_item_count(2, 10);

        let energy = generator.produce(1, &mut buffer);
        assert_eq!(energy, 0);
    }

    #[test]
    fn fuel_generator_large_ticks_consumes_available_fuel() {
        let mut generator = FuelGenerator::new(1, u16::MAX, 1, 1, u16::MAX as u64, 1);
        let mut buffer = 0;
        generator.fuel_input_mut().inc_item_count(1, u16::MAX);

        let energy = generator.produce(u16::MAX, &mut buffer);
        assert_eq!(energy, u16::MAX as u64);
        assert_eq!(generator.fuel_input().buffered_item_count(), 0);
    }
}
