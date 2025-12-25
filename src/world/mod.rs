pub mod segment;
pub mod serde;

use crate::power::{PowerNetwork, PowerNetworkId};
use crate::types::Ticks;
use segment::Segment;

/// Identifier for a segment within the world.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentId(pub usize);

/// The world contains all segments and power networks.
///
/// Execution order per tick:
/// 1. Generate power from all networks
/// 2. Distribute power to segment-local buffers
/// 3. Run all segments independently
pub struct World {
    segments: Vec<Segment>,
    power_networks: Vec<PowerNetwork>,
}

impl World {
    /// Creates a new empty world.
    pub fn new() -> Self {
        Self {
            segments: Vec::new(),
            power_networks: Vec::new(),
        }
    }

    /// Adds a segment to the world and returns its ID.
    pub fn add_segment(&mut self, segment: Segment) -> SegmentId {
        let id = SegmentId(self.segments.len());
        self.segments.push(segment);
        id
    }

    /// Adds a power network to the world and returns its ID.
    pub fn add_power_network(&mut self, network: PowerNetwork) -> PowerNetworkId {
        let id = PowerNetworkId(self.power_networks.len());
        self.power_networks.push(network);
        id
    }

    /// Returns a mutable reference to a segment.
    pub fn segment_mut(&mut self, id: SegmentId) -> Option<&mut Segment> {
        self.segments.get_mut(id.0)
    }

    /// Returns a reference to a segment.
    pub fn segment(&self, id: SegmentId) -> Option<&Segment> {
        self.segments.get(id.0)
    }

    /// Returns a mutable reference to a power network.
    pub fn power_network_mut(&mut self, id: PowerNetworkId) -> Option<&mut PowerNetwork> {
        self.power_networks.get_mut(id.0)
    }

    /// Returns a reference to a power network.
    pub fn power_network(&self, id: PowerNetworkId) -> Option<&PowerNetwork> {
        self.power_networks.get(id.0)
    }

    /// Returns the number of segments in the world.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Returns the number of power networks in the world.
    pub fn power_network_count(&self) -> usize {
        self.power_networks.len()
    }

    /// Run the world for the given number of ticks.
    ///
    /// Execution order:
    /// 1. Generate power from all networks
    /// 2. Distribute power to segment-local buffers
    /// 3. Run all segments independently
    pub fn run(&mut self, ticks: Ticks) {
        // Phase 1: Generate power from all networks
        for network in &mut self.power_networks {
            network.generate(ticks);
        }

        // Phase 2: Distribute power to segment-local buffers
        for (network_idx, network) in self.power_networks.iter_mut().enumerate() {
            let network_id = PowerNetworkId(network_idx);
            network.distribute_to_segments(&mut self.segments, network_id);
        }

        // Phase 3: Run all segments independently (can be parallelized later)
        for segment in &mut self.segments {
            segment.run(ticks);
        }
    }

    /// Compute the minimum safe horizon across all segments.
    ///
    /// The safe horizon is the maximum number of ticks that can be batched
    /// while maintaining determinism (no buffer overflow/underflow).
    pub fn compute_safe_horizon(&self) -> Ticks {
        let mut horizon = Ticks::MAX;

        for network in &self.power_networks {
            horizon = horizon.min(network.safe_horizon());
        }

        for segment in &self.segments {
            horizon = horizon.min(segment.compute_safe_horizon());
        }

        horizon.max(1)
    }

    /// Run the world with automatic batch optimization.
    ///
    /// This computes the safe horizon and runs in batches, recomputing
    /// the horizon after each batch as buffer states change.
    ///
    /// Execution order per batch:
    /// 1. Compute global safe horizon (minimum across all segments)
    /// 2. Generate power from all networks for the batch
    /// 3. Distribute power to segment-local buffers
    /// 4. Run all segments for the batch
    pub fn run_batched(&mut self, mut remaining: Ticks) {
        while remaining > 0 {
            let batch = self.run_batched_once(remaining);
            remaining -= batch;
        }
    }

    /// Execute a single batch up to the safe horizon.
    ///
    /// Returns the actual number of ticks that were batched.
    /// This computes the safe horizon, generates and distributes power,
    /// and runs all segments for the batch.
    pub fn run_batched_once(&mut self, max_ticks: Ticks) -> Ticks {
        // Phase 1: Compute global safe horizon
        let batch = self.compute_safe_horizon().min(max_ticks);

        // Phase 2: Generate power for this batch
        for network in &mut self.power_networks {
            network.generate(batch);
        }

        // Phase 3: Distribute power to segment-local buffers
        for (network_idx, network) in self.power_networks.iter_mut().enumerate() {
            let network_id = PowerNetworkId(network_idx);
            network.distribute_to_segments(&mut self.segments, network_id);
        }

        // Phase 4: Run all segments for this batch
        for segment in &mut self.segments {
            segment.run(batch);
        }

        batch
    }
}

impl Default for World {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffered_connection::Connection;
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection};
    use crate::power::{ConstantGenerator, PowerNetwork};
    use crate::production::{Factory, FactoryCoreParams, FactoryPowerParams};
    use crate::types::ItemBatch;
    use segment::{FactoryId, NodeId, SegmentSinks};

    #[test]
    fn world_runs_segment_without_power() {
        let mut world = World::new();

        let factory = Factory::new(FactoryCoreParams {
            input_requirements: vec![],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 1,
        });

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        let segment_id = world.add_segment(segment);
        world.run(1);

        assert_eq!(
            world.segment_mut(segment_id).unwrap().factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            2
        );
    }

    #[test]
    fn world_runs_segment_with_power() {
        let mut world = World::new();

        // Create power network with enough power
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGenerator::new(200, 2000, 400)); // 200 J per tick
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        // Note: Segment::new() will auto-register this factory with the power buffers
        let factory = Factory::with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - should generate and distribute power, then run factory
        world.run(1);

        // Factory should have produced output
        assert_eq!(
            world.segment_mut(segment_id).unwrap().factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            2
        );

        // Power buffer should have been consumed (200 generated, 100 consumed = 100 left)
        // The buffer is now segment-local
        let segment = world.segment_mut(segment_id).unwrap();
        let consumer_id = segment.factories_mut()[0].power_consumer_id().unwrap();
        assert_eq!(segment.power_buffers().buffer_level(consumer_id), 100);
    }

    #[test]
    fn factory_stalls_without_power() {
        let mut world = World::new();

        // Create power network with NO generators
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let factory = Factory::with_power(
            FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
                ticks_per_cycle: 1,
            },
            FactoryPowerParams {
                energy_per_tick: 100,
                energy_buffer_capacity: 1000,
                network_id: power_network_id,
            },
        );

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - no power, factory should stall
        world.run(1);

        // Factory should NOT have produced output (stalled due to no power)
        assert_eq!(
            world.segment_mut(segment_id).unwrap().factories_mut()[0]
                .output_connection_mut(0)
                .unwrap()
                .buffered_item_count(),
            0
        );
    }

    #[test]
    fn run_batched_equivalent_to_sequential() {
        // Test that run_batched produces the same result as repeated run(1)

        // Create two identical worlds
        fn create_test_world() -> World {
            let mut world = World::new();

            let factory = Factory::new(FactoryCoreParams {
                input_requirements: vec![],
                input_connections: vec![BufferedInputConnection::new(10, None)],
                output_products: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_connections: vec![BufferedOutputConnection::new(100, 1, None)],
                ticks_per_cycle: 1,
            });

            let segment = Segment::new(
                vec![],
                vec![factory],
                vec![],
                vec![],
                vec![],
                SegmentSinks {
                    sinks: vec![NodeId::Factory(FactoryId(0))],
                },
            );

            world.add_segment(segment);
            world
        }

        let mut world_batched = create_test_world();
        let mut world_sequential = create_test_world();

        // Run batched
        world_batched.run_batched(10);

        // Run sequential
        for _ in 0..10 {
            world_sequential.run(1);
        }

        // Compare output
        let batched_output = world_batched
            .segment_mut(SegmentId(0))
            .unwrap()
            .factories_mut()[0]
            .output_connection_mut(0)
            .unwrap()
            .buffered_item_count();

        let sequential_output = world_sequential
            .segment_mut(SegmentId(0))
            .unwrap()
            .factories_mut()[0]
            .output_connection_mut(0)
            .unwrap()
            .buffered_item_count();

        assert_eq!(batched_output, sequential_output);
    }

    #[test]
    fn compute_safe_horizon_returns_positive() {
        let mut world = World::new();

        let factory = Factory::new(FactoryCoreParams {
            input_requirements: vec![ItemBatch {
                item_type: 1,
                quantity: 2,
            }],
            input_connections: vec![BufferedInputConnection::new(10, None)],
            output_products: vec![ItemBatch {
                item_type: 2,
                quantity: 3,
            }],
            output_connections: vec![BufferedOutputConnection::new(10, 1, None)],
            ticks_per_cycle: 2,
        });

        let segment = Segment::new(
            vec![],
            vec![factory],
            vec![],
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![NodeId::Factory(FactoryId(0))],
            },
        );

        world.add_segment(segment);

        // Safe horizon should always be at least 1
        let horizon = world.compute_safe_horizon();
        assert!(
            horizon >= 1,
            "Safe horizon should be at least 1, got {}",
            horizon
        );
    }
}
