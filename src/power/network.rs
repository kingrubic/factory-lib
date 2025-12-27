//! Power network that distributes energy from generators to consumers.

use crate::logistics::BufferedInputConnection;
use crate::power::generator::{
    ConstantGeneratorConfig, ConstantGeneratorId, FuelGeneratorConfig, FuelGeneratorId,
    GeneratorArrays,
};
use crate::scheduling::WakeEvent;
use crate::types::{Energy, Ticks};
use crate::world::segment::{PowerConsumerType, Segment};

/// Identifier for a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PowerNetworkId(pub usize);

/// A power network that generates energy and distributes it to segment-local buffers.
///
/// The network operates in two phases per update:
/// 1. **Generate**: Collect energy from all generators (with lazy evaluation for fuel generators)
/// 2. **Distribute**: Fill segment-local consumer buffers proportionally
///
/// Consumer energy buffers live in segments, not in the network.
/// Fuel generators use lazy evaluation and sleep when buffer is full or no fuel is available.
pub struct PowerNetwork {
    /// SoA execution state for all generators.
    generators: GeneratorArrays,

    /// Total energy available in the network this update (regenerated each update).
    available_energy: Energy,

    /// Current simulation tick (for lazy evaluation).
    current_tick: Ticks,
}

impl PowerNetwork {
    /// Creates a new empty power network.
    pub fn new() -> Self {
        Self {
            generators: GeneratorArrays::new(),
            available_energy: 0,
            current_tick: 0,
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

    /// Phase 1: Generate power from all sources.
    ///
    /// This collects energy from all generators and stores it in `available_energy`.
    /// Fuel generators use lazy evaluation and only run when awake.
    ///
    /// At the start of each generate cycle, sleeping fuel generators are checked
    /// and woken if they have fuel available AND their buffer needs refilling.
    /// This catches fuel delivered in the previous tick's segment.run() phase.
    pub fn generate(&mut self, ticks: Ticks) {
        self.current_tick = self.current_tick.wrapping_add(ticks);
        self.available_energy = 0;

        // Wake fuel generators that have fuel and need refilling
        // (catches fuel delivered in previous tick's Phase 3)
        self.generators.wake_fuel_generators_needing_refill();

        // Collect from constant generators (always run, trivial O(1) logic)
        self.available_energy += self.generators.produce_constant(ticks);

        // Collect from fuel generators (lazy evaluation)
        self.available_energy += self.generators.produce_fuel_lazy(ticks, self.current_tick);
    }

    /// Phase 2: Distribute power to segment-local consumer buffers.
    ///
    /// Distribution strategy:
    /// - Calculate total demand across all segments for this network
    /// - If supply >= demand: fill all buffers completely
    /// - If supply < demand: distribute proportionally
    ///
    /// Also emits wake events for factories that were waiting for power and now have enough.
    /// After distribution, wakes fuel generators whose buffers dropped below threshold.
    pub fn distribute_to_segments(&mut self, segments: &mut [Segment], network_id: PowerNetworkId) {
        if self.available_energy == 0 {
            return;
        }

        // Calculate total demand from all segments
        let mut total_demand: Energy = 0;
        for segment in segments.iter() {
            total_demand += segment.power_buffers().demand_for_network(network_id);
        }

        if total_demand == 0 {
            return;
        }

        // Fill segment buffers and collect consumers to wake
        for segment in segments.iter_mut() {
            let woken_consumers = segment.power_buffers_mut().fill_from_network(
                network_id,
                self.available_energy,
                total_demand,
            );

            // Queue wake events for consumers that now have power
            for consumer in woken_consumers {
                match consumer {
                    PowerConsumerType::Factory(factory_id) => {
                        segment.wake_queue_mut().push(WakeEvent::PowerAvailable {
                            factory: factory_id,
                        });
                    }
                    PowerConsumerType::Station(station_id) => {
                        segment
                            .wake_queue_mut()
                            .push(WakeEvent::StationPowerAvailable {
                                station: station_id,
                            });
                    }
                }
            }
        }

        // Update remaining energy
        if self.available_energy >= total_demand {
            self.available_energy -= total_demand;
        } else {
            self.available_energy = 0;
        }
    }

    /// Returns the current available energy in the network.
    pub fn available_energy(&self) -> Energy {
        self.available_energy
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
    fn empty_network_produces_no_energy() {
        let mut network = PowerNetwork::new();
        network.generate(10);
        assert_eq!(network.available_energy(), 0);
    }

    #[test]
    fn constant_generator_fills_network() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 100,
            buffer_capacity: 1000,
            refill_threshold: 200,
        });
        network.generate(5);
        assert_eq!(network.available_energy(), 500);
    }

    #[test]
    fn fuel_generator_lazy_evaluation() {
        use crate::logistics::buffered_connection::Connection;

        let mut network = PowerNetwork::new();
        let fuel_id = network.add_fuel_generator(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 1000,
                max_output_per_tick: 500,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Initially awake, but no fuel - produces nothing
        network.generate(1);
        assert_eq!(network.available_energy(), 0);

        // Generator should now be sleeping (no fuel)
        // Add fuel
        network
            .fuel_input_mut(fuel_id)
            .unwrap()
            .inc_item_count(1, 10);

        // Wake the generator
        network.wake_fuel_generator(fuel_id);

        // Now should produce energy
        network.generate(1);
        assert_eq!(network.available_energy(), 500);
    }

    #[test]
    fn fuel_generator_sleeps_when_no_fuel() {
        let mut network = PowerNetwork::new();
        let _fuel_id = network.add_fuel_generator(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 100,
                max_output_per_tick: 50,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // First tick: generator runs but produces nothing (no fuel)
        network.generate(1);
        assert_eq!(network.available_energy(), 0);

        // Second tick: generator should be sleeping (no fuel, empty buffer)
        // Since it's sleeping, calling generate again won't wake it
        network.generate(1);
        assert_eq!(network.available_energy(), 0);
    }

    #[test]
    fn fuel_generator_produces_continuously_with_fuel() {
        use crate::logistics::buffered_connection::Connection;

        let mut network = PowerNetwork::new();
        let fuel_id = network.add_fuel_generator(
            FuelGeneratorConfig {
                fuel_type: 1,
                joules_per_fuel_item: 100,
                max_output_per_tick: 50,
                buffer_capacity: 1000,
                refill_threshold: 200,
            },
            100,
        );

        // Add fuel
        network
            .fuel_input_mut(fuel_id)
            .unwrap()
            .inc_item_count(1, 20);

        // Run multiple times - generator should produce consistently
        let mut total_produced = 0;
        for _ in 0..10 {
            network.generate(1);
            total_produced += network.available_energy();
        }

        // Should have produced 50J per tick for 10 ticks = 500J total
        assert_eq!(total_produced, 500);
    }
}
