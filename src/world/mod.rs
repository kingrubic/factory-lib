pub mod segment;
pub mod serde;

use crate::drone::{DroneNetwork, FlightArrays, StationArrays};
use crate::power::{PowerNetwork, PowerNetworkId};
use crate::types::{Coordinates, DroneNetworkId, StationId, Ticks};
use segment::Segment;

pub use crate::drone::station::{StationConfig, StationSlotConfig};
pub use crate::types::SegmentId;

/// The world contains all segments, power networks, and drone logistics.
///
/// Execution order per tick:
/// 1. Generate power from all networks
/// 2. Distribute power to segment-local buffers
/// 3. Distribute power to station energy buffers
/// 4. Process drone arrivals and departures
/// 5. Run all segments independently
pub struct World {
    segments: Vec<Segment>,
    power_networks: Vec<PowerNetwork>,

    // Drone logistics
    drone_networks: Vec<DroneNetwork>,
    station_arrays: StationArrays,
    flight_arrays: FlightArrays,
    current_tick: Ticks,
}

impl World {
    /// Creates a new empty world.
    pub fn new() -> Self {
        Self {
            segments: Vec::new(),
            power_networks: Vec::new(),
            drone_networks: Vec::new(),
            station_arrays: StationArrays::new(),
            flight_arrays: FlightArrays::new(),
            current_tick: 0,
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

    // -------------------------------------------------------------------------
    // Drone Logistics
    // -------------------------------------------------------------------------

    /// Adds a drone network to the world and returns its ID.
    pub fn add_drone_network(&mut self) -> DroneNetworkId {
        let id = DroneNetworkId(self.drone_networks.len());
        self.drone_networks.push(DroneNetwork::new(id));
        id
    }

    /// Adds a logistics station to the world and returns its ID.
    pub fn add_station(
        &mut self,
        config: StationConfig,
        coordinates: Coordinates,
        network_id: DroneNetworkId,
    ) -> StationId {
        self.station_arrays.add(config, coordinates, network_id)
    }

    /// Sets the power network for a station.
    pub fn set_station_power_network(&mut self, station_id: StationId, network_id: PowerNetworkId) {
        self.station_arrays
            .set_power_network(station_id, network_id);
    }

    /// Binds a station to a segment for belt integration.
    /// Also registers the station as a power consumer in the segment's power buffers.
    pub fn bind_station_to_segment(&mut self, station_id: StationId, segment_id: SegmentId) {
        self.station_arrays.bind_to_segment(station_id, segment_id);

        // Register the station as a power consumer in the segment's power buffers
        if let Some(segment) = self.segments.get_mut(segment_id.0) {
            let power_network_id = self.station_arrays.power_network_id(station_id);
            let buffer_capacity = self
                .station_arrays
                .config(station_id)
                .map(|c| c.energy_buffer_capacity)
                .unwrap_or(0);

            let consumer_id = segment.power_buffers_mut().add_station_consumer(
                power_network_id,
                buffer_capacity,
                station_id,
            );
            self.station_arrays
                .set_power_consumer_id(station_id, consumer_id);
        }
    }

    /// Returns a reference to the station arrays.
    pub fn station_arrays(&self) -> &StationArrays {
        &self.station_arrays
    }

    /// Returns a mutable reference to the station arrays.
    pub fn station_arrays_mut(&mut self) -> &mut StationArrays {
        &mut self.station_arrays
    }

    /// Returns a reference to the flight arrays.
    pub fn flight_arrays(&self) -> &FlightArrays {
        &self.flight_arrays
    }

    /// Returns the number of drone networks.
    pub fn drone_network_count(&self) -> usize {
        self.drone_networks.len()
    }

    /// Returns the current world tick.
    pub fn current_tick(&self) -> Ticks {
        self.current_tick
    }

    // -------------------------------------------------------------------------
    // Execution
    // -------------------------------------------------------------------------

    /// Run the world for a single tick.
    ///
    /// Execution order:
    /// 1. Generate power from all networks
    /// 2. Distribute power to segment-local buffers
    /// 3. Run all segments independently
    ///
    /// Note: Drone logistics are currently disabled pending scheduler integration.
    pub fn run(&mut self) {
        // =====================================================================
        // PHASE 1: Power Generation & Distribution
        // =====================================================================
        for network in &mut self.power_networks {
            network.generate(1);
        }

        for (network_idx, network) in self.power_networks.iter_mut().enumerate() {
            let network_id = PowerNetworkId(network_idx);
            network.distribute_to_segments(&mut self.segments, network_id);
        }

        // =====================================================================
        // PHASE 2: Run Segments
        // =====================================================================
        for segment in &mut self.segments {
            segment.run();
        }

        self.current_tick = self.current_tick.wrapping_add(1);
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

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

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

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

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

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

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

        let segment = Segment::new(vec![], factory_arrays, RouterArrays::new(), vec![], vec![]);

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

    #[test]
    #[ignore = "Drone logistics disabled pending scheduler integration"]
    fn drone_logistics_end_to_end() {
        use crate::drone::station::StationSlotConfig;
        use crate::logistics::RouterArrays;
        use crate::production::FactoryArrays;
        use crate::types::StationSlotId;
        use crate::world::segment::Segment;

        let mut world = World::new();

        // Create power network for drone energy
        let mut power_network = PowerNetwork::new();
        power_network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 1000,
            buffer_capacity: 10000,
            refill_threshold: 2000,
        });
        let power_network_id = world.add_power_network(power_network);

        // Create drone network
        let drone_network_id = world.add_drone_network();

        // Create an empty segment for station power buffer management
        let segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let segment_id = world.add_segment(segment);

        // Create supplier station at origin with items
        let supplier_config = StationConfig::new(vec![StationSlotConfig::supply(1, 100, false)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let supplier_id = world.add_station(
            supplier_config,
            Coordinates::new(0.0, 0.0),
            drone_network_id,
        );
        world.set_station_power_network(supplier_id, power_network_id);
        world.bind_station_to_segment(supplier_id, segment_id);

        // Add items to supplier
        if let Some(state) = world
            .station_arrays_mut()
            .slot_state_mut(supplier_id, StationSlotId(0))
        {
            state.item_count = 50;
        }

        // Create demander station at (30, 40) - distance 50
        let demander_config = StationConfig::new(vec![StationSlotConfig::demand(1, 100)])
            .with_drones(1)
            .with_drone_speed(10.0)
            .with_energy_per_distance(1)
            .with_energy_buffer_capacity(1000);
        let demander_id = world.add_station(
            demander_config,
            Coordinates::new(30.0, 40.0),
            drone_network_id,
        );
        world.set_station_power_network(demander_id, power_network_id);
        world.bind_station_to_segment(demander_id, segment_id);

        // Initial state: demander has no items
        assert_eq!(
            world
                .station_arrays()
                .slot_state(demander_id, StationSlotId(0))
                .unwrap()
                .item_count,
            0
        );

        // Run world for several ticks to allow:
        // - Power distribution to stations
        // - Trip scheduling (demander pulls from supplier)
        // - Flight arrival
        // - Return flight
        for _ in 0..20 {
            world.run();
        }

        // Demander should have received items
        let demander_items = world
            .station_arrays()
            .slot_state(demander_id, StationSlotId(0))
            .unwrap()
            .item_count;
        assert!(
            demander_items > 0,
            "Demander should have received items via drone, but has {}",
            demander_items
        );

        // Supplier should have fewer items
        let supplier_items = world
            .station_arrays()
            .slot_state(supplier_id, StationSlotId(0))
            .unwrap()
            .item_count;
        assert!(
            supplier_items < 50,
            "Supplier should have fewer items after shipping, but has {}",
            supplier_items
        );
    }

    #[test]
    #[ignore = "Drone logistics disabled pending scheduler integration"]
    fn segment_local_capacity_broadcasting() {
        use crate::drone::station::{StationConfig, StationSlotConfig};
        use crate::logistics::RouterArrays;
        use crate::production::FactoryArrays;
        use crate::types::{DroneNetworkId, SegmentId};
        use crate::world::segment::Segment;

        let mut world = World::new();

        // Create power network
        let mut power_network = PowerNetwork::new();
        power_network.add_constant_generator(ConstantGeneratorConfig {
            output_per_tick: 1000,
            buffer_capacity: 10000,
            refill_threshold: 2000,
        });
        let power_network_id = world.add_power_network(power_network);

        // Create drone network
        let _drone_network_id = world.add_drone_network();

        // Create two segments (simulating parallel segments)
        let segment_0 = Segment::with_id(
            SegmentId(0),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let segment_0_id = world.add_segment(segment_0);

        let segment_1 = Segment::with_id(
            SegmentId(1),
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );
        let segment_1_id = world.add_segment(segment_1);

        // Add a supplier station to segment 0 using segment-local API
        let item_type = 42;
        let supplier_config =
            StationConfig::new(vec![StationSlotConfig::supply(item_type, 100, false)])
                .with_drones(2)
                .with_energy_buffer_capacity(1000);

        // Get mutable segment and add station
        let segments = &mut world.segments;
        let supplier_global_id = segments[segment_0_id.0].add_station(
            supplier_config,
            Coordinates::new(10.0, 20.0),
            DroneNetworkId(0),
            Some(power_network_id),
        );

        // Add some items to the supplier slot
        segments[segment_0_id.0].station_arrays_mut().add_items(
            supplier_global_id.local_id,
            crate::types::StationSlotId(0),
            50,
        );

        // Verify initial state: segment 1's cache should be empty
        assert!(
            segments[segment_1_id.0]
                .drone_queues()
                .supplier_cache()
                .is_empty(),
            "Segment 1 cache should be empty initially"
        );

        // Run world for enough ticks to trigger capacity broadcast
        // (broadcast happens every CAPACITY_BROADCAST_INTERVAL ticks)
        for _ in 0..15 {
            world.run();
        }

        // Now segment 1's cache should have the supplier's capacity
        let cache = world.segments[segment_1_id.0]
            .drone_queues()
            .supplier_cache();

        // Try to find the supplier in segment 1's cache
        let demander_coords = Coordinates::new(50.0, 50.0);
        let found = cache.find_supplier(item_type, 1, demander_coords);

        assert!(
            found.is_some(),
            "Segment 1's cache should contain supplier from segment 0"
        );

        let (found_station, found_slot, capacity) = found.unwrap();
        assert_eq!(
            found_station.segment_id,
            SegmentId(0),
            "Supplier should be from segment 0"
        );
        assert_eq!(
            found_station.local_id, supplier_global_id.local_id,
            "Should find the correct supplier"
        );
        assert_eq!(found_slot, crate::types::StationSlotId(0));
        assert_eq!(
            capacity.available, 50,
            "Cached capacity should match supplier items"
        );
    }
}
