pub mod segment;
pub mod serde;

use crate::power::{PowerNetwork, PowerNetworkId};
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

    /// Run the world for a single tick.
    ///
    /// Execution order:
    /// 1. Generate power from all networks
    /// 2. Distribute power to segment-local buffers
    /// 3. Run all segments independently
    pub fn run(&mut self) {
        // Phase 1: Generate power from all networks
        for network in &mut self.power_networks {
            network.generate(1);
        }

        // Phase 2: Distribute power to segment-local buffers
        for (network_idx, network) in self.power_networks.iter_mut().enumerate() {
            let network_id = PowerNetworkId(network_idx);
            network.distribute_to_segments(&mut self.segments, network_id);
        }

        // Phase 3: Run all segments independently (can be parallelized later)
        for segment in &mut self.segments {
            segment.run();
        }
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
    use crate::logistics::{BufferedInputConnection, BufferedOutputConnection, RouterArrays};
    use crate::power::{ConstantGeneratorConfig, PowerNetwork};
    use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
    use crate::types::ItemBatch;
    use segment::{NodeId, SegmentSinks, SinkId};

    #[test]
    fn world_runs_segment_without_power() {
        let mut world = World::new();

        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory(FactoryCoreParams {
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
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

        let segment_id = world.add_segment(segment);
        world.run();

        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            2
        );
    }

    #[test]
    fn world_runs_segment_with_power() {
        let mut world = World::new();

        // Create power network with enough power
        let mut network = PowerNetwork::new();
        network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 200, // 200 J per tick
            buffer_capacity: 2000,
            refill_threshold: 400,
        });
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        // Note: Segment::new() will auto-register this factory with the power buffers
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory_with_power(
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
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - should generate and distribute power, then run factory
        world.run();

        // Factory should have produced output
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            2
        );

        // Power buffer should have been consumed (200 generated, 100 consumed = 100 left)
        // The buffer is now segment-local
        let segment = world.segment(segment_id).unwrap();
        let consumer_id = segment
            .factory_arrays()
            .power_consumer_id(FactoryId(0))
            .unwrap();
        assert_eq!(segment.power_buffers().buffer_level(consumer_id), 100);
    }

    #[test]
    fn factory_stalls_without_power() {
        let mut world = World::new();

        // Create power network with NO generators
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory_with_power(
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
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - no power, factory should stall
        world.run();

        // Factory should NOT have produced output (stalled due to no power)
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(FactoryId(0))[0]
                .buffered_item_count(),
            0
        );
    }

    #[test]
    fn factory_wakes_when_power_becomes_available() {
        let mut world = World::new();

        // Create power network with NO generators initially
        let network = PowerNetwork::new();
        let power_network_id = world.add_power_network(network);

        // Create a factory that requires power
        let mut factory_arrays = FactoryArrays::new();
        factory_arrays.add_factory_with_power(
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
            factory_arrays,
            RouterArrays::new(),
            vec![],
            vec![],
            SegmentSinks {
                sinks: vec![SinkId::Node(NodeId::Factory(FactoryId(0)))],
            },
        );

        let segment_id = world.add_segment(segment);

        // Run for 1 tick - no power, factory should stall and sleep
        world.run();

        // Factory should NOT have produced (no power)
        let fid = FactoryId(0);
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(fid)[0]
                .buffered_item_count(),
            0
        );

        // Factory should be sleeping (not awake, waiting for power)
        assert!(
            !world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .sleep_state(fid)
                .is_awake,
            "Factory should be sleeping when starved of power"
        );

        // Verify factory is marked as waiting for power
        let consumer_id = world
            .segment(segment_id)
            .unwrap()
            .factory_arrays()
            .power_consumer_id(fid)
            .unwrap();
        assert!(
            world
                .segment(segment_id)
                .unwrap()
                .power_buffers()
                .is_waiting_for_power(consumer_id),
            "Factory should be waiting for power"
        );

        // Now add a generator to the power network
        world
            .power_network_mut(power_network_id)
            .unwrap()
            .add_constant_generator(ConstantGeneratorConfig {
                output_per_tick: 200,
                buffer_capacity: 2000,
                refill_threshold: 400,
            });

        // Run another tick - power should be distributed, factory should wake and produce
        world.run();

        // Factory should have produced output (power arrived, factory woke)
        assert_eq!(
            world
                .segment(segment_id)
                .unwrap()
                .factory_arrays()
                .output_connections(fid)[0]
                .buffered_item_count(),
            2,
            "Factory should produce after power becomes available"
        );

        // Factory should no longer be waiting for power
        let consumer_id = world
            .segment(segment_id)
            .unwrap()
            .factory_arrays()
            .power_consumer_id(fid)
            .unwrap();
        assert!(
            !world
                .segment(segment_id)
                .unwrap()
                .power_buffers()
                .is_waiting_for_power(consumer_id),
            "Factory should no longer be waiting for power"
        );
    }
}
