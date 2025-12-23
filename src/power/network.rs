//! Power network that distributes energy from generators to consumers.

use crate::power::generator::{ConstantGenerator, FuelGenerator};
use crate::types::Energy;
use crate::world::segment::Segment;

/// Identifier for a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PowerNetworkId(pub usize);

/// Identifier for a generator within a power network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GeneratorId(pub usize);

/// A power network that generates energy and distributes it to segment-local buffers.
///
/// The network operates in two phases per tick:
/// 1. **Generate**: Collect energy from all generators
/// 2. **Distribute**: Fill segment-local consumer buffers proportionally
///
/// Consumer energy buffers now live in segments, not in the network.
pub struct PowerNetwork {
    // === Generator storage ===
    constant_generators: Vec<ConstantGenerator>,
    fuel_generators: Vec<FuelGenerator>,

    /// Total energy available in the network this tick (regenerated each tick).
    available_energy: Energy,
}

impl PowerNetwork {
    /// Creates a new empty power network.
    pub fn new() -> Self {
        Self {
            constant_generators: Vec::new(),
            fuel_generators: Vec::new(),
            available_energy: 0,
        }
    }

    /// Adds a constant generator to the network.
    pub fn add_constant_generator(&mut self, generator: ConstantGenerator) -> GeneratorId {
        let id = GeneratorId(self.constant_generators.len());
        self.constant_generators.push(generator);
        id
    }

    /// Adds a fuel-based generator to the network.
    pub fn add_fuel_generator(&mut self, generator: FuelGenerator) -> GeneratorId {
        let id = GeneratorId(self.fuel_generators.len());
        self.fuel_generators.push(generator);
        id
    }

    /// Returns a mutable reference to a constant generator.
    pub fn constant_generator_mut(&mut self, id: GeneratorId) -> Option<&mut ConstantGenerator> {
        self.constant_generators.get_mut(id.0)
    }

    /// Returns a mutable reference to a fuel generator.
    pub fn fuel_generator_mut(&mut self, id: GeneratorId) -> Option<&mut FuelGenerator> {
        self.fuel_generators.get_mut(id.0)
    }

    /// Phase 1: Generate power from all sources.
    ///
    /// This collects energy from all generators and stores it in `available_energy`.
    /// Fuel generators consume fuel during this phase.
    pub fn generate(&mut self, ticks: u32) {
        self.available_energy = 0;

        // Collect from constant generators
        for generator in &self.constant_generators {
            self.available_energy += generator.generate(ticks);
        }

        // Collect from fuel generators (consumes fuel)
        for generator in &mut self.fuel_generators {
            self.available_energy += generator.generate(ticks);
        }
    }

    /// Phase 2: Distribute power to segment-local consumer buffers.
    ///
    /// Distribution strategy:
    /// - Calculate total demand across all segments for this network
    /// - If supply >= demand: fill all buffers completely
    /// - If supply < demand: distribute proportionally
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

        // Fill segment buffers
        for segment in segments.iter_mut() {
            segment.power_buffers_mut().fill_from_network(
                network_id,
                self.available_energy,
                total_demand,
            );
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
        self.constant_generators.len()
    }

    /// Returns the number of fuel generators in the network.
    pub fn fuel_generator_count(&self) -> usize {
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
    fn empty_network_produces_no_energy() {
        let mut network = PowerNetwork::new();
        network.generate(10);
        assert_eq!(network.available_energy(), 0);
    }

    #[test]
    fn constant_generator_fills_network() {
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGenerator::new(100));
        network.generate(5);
        assert_eq!(network.available_energy(), 500);
    }
}
