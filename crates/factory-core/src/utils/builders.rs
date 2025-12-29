//! Production-ready builders for constructing segments from compact descriptions.
//!
//! These builders are suitable for use outside of tests, e.g., in game/simulation code.

use crate::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage,
};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use crate::world::segment::{ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId};
use factory_types::{Energy, ITEM_SIZE, ItemBatch, ItemType, Ticks};

// =============================================================================
// FactorySpec - Compact Factory Description
// =============================================================================

/// Power requirements for a factory.
#[derive(Debug, Clone, Copy)]
pub struct FactoryPowerSpec {
    pub energy_per_tick: Energy,
    pub buffer_capacity: Energy,
    pub network_id: PowerNetworkId,
}

/// Compact specification for a factory.
/// Converts to `FactoryCoreParams` with sensible defaults.
#[derive(Debug, Clone)]
pub struct FactorySpec {
    /// Items consumed per cycle: `Vec<(item_type, quantity)>`
    pub inputs: Vec<(ItemType, u32)>,
    /// Items produced per cycle: `Vec<(item_type, quantity)>`
    pub outputs: Vec<(ItemType, u32)>,
    /// Ticks per production cycle
    pub cycle_ticks: Ticks,
    /// Buffer capacity for input connections (default: 10)
    pub input_buffer: u16,
    /// Buffer capacity for output connections (default: 10)
    pub output_buffer: u16,
    /// Output stack size (default: 1)
    pub output_stack_size: u16,
    /// Optional power requirements
    pub power: Option<FactoryPowerSpec>,
}

impl FactorySpec {
    /// Creates a source factory (no inputs, single output type).
    pub fn source(output_type: ItemType, quantity: u32, cycle_ticks: Ticks) -> Self {
        Self {
            inputs: vec![],
            outputs: vec![(output_type, quantity)],
            cycle_ticks,
            input_buffer: 10,
            output_buffer: 10,
            output_stack_size: 1,
            power: None,
        }
    }

    /// Creates a processing factory (consumes inputs, produces outputs).
    pub fn processor(
        inputs: Vec<(ItemType, u32)>,
        outputs: Vec<(ItemType, u32)>,
        cycle_ticks: Ticks,
    ) -> Self {
        Self {
            inputs,
            outputs,
            cycle_ticks,
            input_buffer: 10,
            output_buffer: 10,
            output_stack_size: 1,
            power: None,
        }
    }

    /// Creates a sink factory (consumes inputs, no outputs).
    pub fn sink(inputs: Vec<(ItemType, u32)>, cycle_ticks: Ticks) -> Self {
        Self {
            inputs,
            outputs: vec![],
            cycle_ticks,
            input_buffer: 10,
            output_buffer: 10,
            output_stack_size: 1,
            power: None,
        }
    }

    /// Adds power requirements to this factory.
    pub fn with_power(
        mut self,
        energy_per_tick: Energy,
        buffer_capacity: Energy,
        network_id: PowerNetworkId,
    ) -> Self {
        self.power = Some(FactoryPowerSpec {
            energy_per_tick,
            buffer_capacity,
            network_id,
        });
        self
    }

    /// Sets buffer capacities for connections.
    pub fn with_buffers(mut self, input_buffer: u16, output_buffer: u16) -> Self {
        self.input_buffer = input_buffer;
        self.output_buffer = output_buffer;
        self
    }

    /// Sets output stack size.
    pub fn with_output_stack_size(mut self, stack_size: u16) -> Self {
        self.output_stack_size = stack_size;
        self
    }

    /// Converts to `FactoryCoreParams`.
    pub fn to_core_params(&self) -> FactoryCoreParams {
        let input_requirements: Vec<ItemBatch> = self
            .inputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        // Create input connections with filters based on requirements
        let input_connections: Vec<BufferedInputConnection> = if self.inputs.is_empty() {
            vec![]
        } else {
            // One connection per input type, with filter
            self.inputs
                .iter()
                .map(|&(item_type, _)| {
                    BufferedInputConnection::new(self.input_buffer, Some(vec![item_type]))
                })
                .collect()
        };

        let output_products: Vec<ItemBatch> = self
            .outputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        let output_connections: Vec<BufferedOutputConnection> = if self.outputs.is_empty() {
            vec![]
        } else {
            vec![BufferedOutputConnection::new(
                self.output_buffer,
                self.output_stack_size,
                None,
            )]
        };

        FactoryCoreParams {
            input_requirements,
            input_connections,
            output_products,
            output_connections,
            ticks_per_cycle: self.cycle_ticks,
        }
    }

    /// Adds this factory to a `FactoryArrays` and returns the ID.
    pub fn add_to(&self, arrays: &mut FactoryArrays) -> FactoryId {
        let core = self.to_core_params();
        match &self.power {
            Some(power) => arrays.add_factory_with_power(
                core,
                FactoryPowerParams {
                    energy_per_tick: power.energy_per_tick,
                    energy_buffer_capacity: power.buffer_capacity,
                    network_id: power.network_id,
                },
            ),
            None => arrays.add_factory(core),
        }
    }
}

// =============================================================================
// NodeSpec - Compact Node Reference
// =============================================================================

/// Compact node reference for edge specifications.
#[derive(Debug, Clone, Copy)]
pub enum NodeSpec {
    Factory(usize),
    Storage(usize),
}

// =============================================================================
// EdgeSpec - Compact Edge Description
// =============================================================================

/// Compact specification for a belt edge between nodes.
#[derive(Debug, Clone)]
pub struct EdgeSpec {
    /// Source node
    pub from: NodeSpec,
    /// Source output index
    pub from_index: usize,
    /// Destination node
    pub to: NodeSpec,
    /// Destination input index
    pub to_index: usize,
    /// Belt length (default: ITEM_SIZE)
    pub belt_length: u32,
    /// Belt speed (default: ITEM_SIZE)
    pub belt_speed: u32,
}

impl EdgeSpec {
    /// Creates an edge from factory output to storage input.
    pub fn factory_to_storage(factory_idx: usize, storage_idx: usize) -> Self {
        Self {
            from: NodeSpec::Factory(factory_idx),
            from_index: 0,
            to: NodeSpec::Storage(storage_idx),
            to_index: 0,
            belt_length: ITEM_SIZE,
            belt_speed: ITEM_SIZE,
        }
    }

    /// Creates an edge from storage output to factory input.
    pub fn storage_to_factory(storage_idx: usize, factory_idx: usize, input_idx: usize) -> Self {
        Self {
            from: NodeSpec::Storage(storage_idx),
            from_index: 0,
            to: NodeSpec::Factory(factory_idx),
            to_index: input_idx,
            belt_length: ITEM_SIZE,
            belt_speed: ITEM_SIZE,
        }
    }

    /// Creates an edge between factories.
    pub fn factory_to_factory(
        from_factory: usize,
        from_output: usize,
        to_factory: usize,
        to_input: usize,
    ) -> Self {
        Self {
            from: NodeSpec::Factory(from_factory),
            from_index: from_output,
            to: NodeSpec::Factory(to_factory),
            to_index: to_input,
            belt_length: ITEM_SIZE,
            belt_speed: ITEM_SIZE,
        }
    }

    /// Sets belt dimensions.
    pub fn with_belt(mut self, length: u32, speed: u32) -> Self {
        self.belt_length = length;
        self.belt_speed = speed;
        self
    }

    /// Creates the Belt for this edge.
    pub fn create_belt(&self) -> Belt {
        Belt::new(self.belt_length, self.belt_speed)
    }

    /// Creates the Edge with the given belt ID.
    pub fn to_edge(&self, belt_id: BeltId) -> Edge {
        let from_node = match self.from {
            NodeSpec::Factory(idx) => NodeId::Factory(FactoryId(idx)),
            NodeSpec::Storage(idx) => NodeId::Storage(StorageId(idx)),
        };
        let to_node = match self.to {
            NodeSpec::Factory(idx) => NodeId::Factory(FactoryId(idx)),
            NodeSpec::Storage(idx) => NodeId::Storage(StorageId(idx)),
        };

        Edge::new(
            belt_id,
            ConnectionHandle {
                node: from_node,
                kind: ConnectionKind::Output,
                index: self.from_index,
            },
            ConnectionHandle {
                node: to_node,
                kind: ConnectionKind::Input,
                index: self.to_index,
            },
        )
    }
}

// =============================================================================
// RouterSpec - Compact Router Description
// =============================================================================

/// Compact router specification.
/// References belts by builder index (resolved during build).
#[derive(Debug, Clone, Default)]
pub struct RouterSpec {
    /// Priority input belt indices (processed first, in order)
    pub priority_inputs: Vec<usize>,
    /// Round-robin input belt indices
    pub rr_inputs: Vec<usize>,
    /// Priority output belt indices (filled first, in order)
    pub priority_outputs: Vec<usize>,
    /// Round-robin output belt indices
    pub rr_outputs: Vec<usize>,
}

impl RouterSpec {
    /// Creates a new empty router spec.
    pub fn new() -> Self {
        Self::default()
    }

    /// Splitter: 1 input -> N outputs (round-robin).
    pub fn splitter(input_belt: usize, output_belts: Vec<usize>) -> Self {
        Self {
            priority_inputs: vec![input_belt],
            rr_outputs: output_belts,
            ..Default::default()
        }
    }

    /// Merger: N inputs -> 1 output (round-robin).
    pub fn merger(input_belts: Vec<usize>, output_belt: usize) -> Self {
        Self {
            rr_inputs: input_belts,
            priority_outputs: vec![output_belt],
            ..Default::default()
        }
    }

    /// Load balancer: N inputs -> M outputs (all round-robin).
    pub fn balancer(inputs: Vec<usize>, outputs: Vec<usize>) -> Self {
        Self {
            rr_inputs: inputs,
            rr_outputs: outputs,
            ..Default::default()
        }
    }

    /// Sets priority inputs.
    pub fn with_priority_inputs(mut self, belts: Vec<usize>) -> Self {
        self.priority_inputs = belts;
        self
    }

    /// Sets round-robin inputs.
    pub fn with_rr_inputs(mut self, belts: Vec<usize>) -> Self {
        self.rr_inputs = belts;
        self
    }

    /// Sets priority outputs.
    pub fn with_priority_outputs(mut self, belts: Vec<usize>) -> Self {
        self.priority_outputs = belts;
        self
    }

    /// Sets round-robin outputs.
    pub fn with_rr_outputs(mut self, belts: Vec<usize>) -> Self {
        self.rr_outputs = belts;
        self
    }
}

// =============================================================================
// BeltSpec - Compact Belt Description
// =============================================================================

/// Compact belt specification for explicit belt creation.
#[derive(Debug, Clone)]
pub struct BeltSpec {
    pub length: u32,
    pub speed: u32,
}

impl Default for BeltSpec {
    fn default() -> Self {
        Self {
            length: ITEM_SIZE,
            speed: ITEM_SIZE,
        }
    }
}

impl BeltSpec {
    /// Creates a belt with the given length and speed.
    pub fn new(length: u32, speed: u32) -> Self {
        Self { length, speed }
    }

    /// Creates a standard belt (ITEM_SIZE length and speed).
    pub fn standard() -> Self {
        Self::default()
    }

    /// Creates a fast belt (1000 length, 128 speed) for throughput tests.
    pub fn fast() -> Self {
        Self {
            length: 1000,
            speed: 128,
        }
    }

    /// Creates the Belt from this spec.
    pub fn create(&self) -> Belt {
        Belt::new(self.length, self.speed)
    }
}

// =============================================================================
// SegmentBuilder - Fluent Segment Construction
// =============================================================================

/// Fluent builder for constructing Segments.
#[derive(Default)]
pub struct SegmentBuilder {
    factories: Vec<FactorySpec>,
    storages: Vec<Storage>,
    edges: Vec<EdgeSpec>,
    explicit_belts: Vec<BeltSpec>,
    routers: Vec<RouterSpec>,
}

impl SegmentBuilder {
    /// Creates a new empty segment builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a factory from a spec.
    pub fn factory(mut self, spec: FactorySpec) -> Self {
        self.factories.push(spec);
        self
    }

    /// Adds a storage with the given capacity.
    pub fn storage(mut self, capacity: u32) -> Self {
        self.storages.push(Storage::new(capacity, u16::MAX));
        self
    }

    /// Adds a storage with custom stack limit.
    pub fn storage_with_limit(mut self, capacity: u32, stack_limit: u16) -> Self {
        self.storages.push(Storage::new(capacity, stack_limit));
        self
    }

    /// Adds an edge specification.
    pub fn edge(mut self, spec: EdgeSpec) -> Self {
        self.edges.push(spec);
        self
    }

    /// Connects factory output to storage input (convenience method).
    pub fn connect_factory_to_storage(self, factory_idx: usize, storage_idx: usize) -> Self {
        self.edge(EdgeSpec::factory_to_storage(factory_idx, storage_idx))
    }

    /// Connects storage output to factory input (convenience method).
    pub fn connect_storage_to_factory(
        self,
        storage_idx: usize,
        factory_idx: usize,
        input_idx: usize,
    ) -> Self {
        self.edge(EdgeSpec::storage_to_factory(
            storage_idx,
            factory_idx,
            input_idx,
        ))
    }

    /// Connects two factories (convenience method).
    pub fn connect_factories(
        self,
        from_factory: usize,
        from_output: usize,
        to_factory: usize,
        to_input: usize,
    ) -> Self {
        self.edge(EdgeSpec::factory_to_factory(
            from_factory,
            from_output,
            to_factory,
            to_input,
        ))
    }

    /// Adds an explicit belt (returns current belt index for router references).
    pub fn belt(mut self, spec: BeltSpec) -> Self {
        self.explicit_belts.push(spec);
        self
    }

    /// Adds a standard belt (ITEM_SIZE x ITEM_SIZE).
    pub fn standard_belt(self) -> Self {
        self.belt(BeltSpec::standard())
    }

    /// Adds a router specification.
    pub fn router(mut self, spec: RouterSpec) -> Self {
        self.routers.push(spec);
        self
    }

    /// Returns the current count of explicit belts (for router belt index references).
    pub fn belt_count(&self) -> usize {
        self.explicit_belts.len()
    }

    /// Builds the Segment.
    pub fn build(self) -> Segment {
        // Build factories
        let mut factory_arrays = FactoryArrays::new();
        for spec in &self.factories {
            spec.add_to(&mut factory_arrays);
        }

        // Build explicit belts first (routers reference these by index)
        let mut belts: Vec<Belt> = self.explicit_belts.iter().map(|s| s.create()).collect();

        // Build edges (each edge creates a belt)
        let mut edges: Vec<Edge> = Vec::new();
        for edge_spec in &self.edges {
            let belt_id = BeltId(belts.len());
            belts.push(edge_spec.create_belt());
            edges.push(edge_spec.to_edge(belt_id));
        }

        // Build routers - convert builder indices to BeltIds
        let mut router_arrays = RouterArrays::new();
        for spec in &self.routers {
            // Validate that all belt indices are within bounds
            let max_belt = belts.len();
            let validate_indices = |indices: &[usize], name: &str| {
                for &idx in indices {
                    assert!(
                        idx < max_belt,
                        "Router {name} belt index {idx} out of bounds (max: {max_belt})"
                    );
                }
            };
            validate_indices(&spec.priority_inputs, "priority_input");
            validate_indices(&spec.rr_inputs, "rr_input");
            validate_indices(&spec.priority_outputs, "priority_output");
            validate_indices(&spec.rr_outputs, "rr_output");

            router_arrays.add(
                spec.priority_inputs.iter().map(|&i| BeltId(i)).collect(),
                spec.rr_inputs.iter().map(|&i| BeltId(i)).collect(),
                spec.priority_outputs.iter().map(|&i| BeltId(i)).collect(),
                spec.rr_outputs.iter().map(|&i| BeltId(i)).collect(),
            );
        }

        Segment::new(belts, factory_arrays, router_arrays, self.storages, edges)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn factory_spec_source() {
        let spec = FactorySpec::source(1, 2, 5);
        assert!(spec.inputs.is_empty());
        assert_eq!(spec.outputs, vec![(1, 2)]);
        assert_eq!(spec.cycle_ticks, 5);
    }

    #[test]
    fn factory_spec_processor() {
        let spec = FactorySpec::processor(vec![(1, 2)], vec![(2, 1)], 10);
        assert_eq!(spec.inputs, vec![(1, 2)]);
        assert_eq!(spec.outputs, vec![(2, 1)]);
        assert_eq!(spec.cycle_ticks, 10);
    }

    #[test]
    fn factory_spec_to_core_params() {
        let spec = FactorySpec::processor(vec![(1, 2), (2, 3)], vec![(3, 1)], 5);
        let core = spec.to_core_params();

        assert_eq!(core.input_requirements.len(), 2);
        assert_eq!(core.input_connections.len(), 2);
        assert_eq!(core.output_products.len(), 1);
        assert_eq!(core.output_connections.len(), 1);
        assert_eq!(core.ticks_per_cycle, 5);
    }

    #[test]
    fn segment_builder_basic() {
        let segment = SegmentBuilder::new()
            .factory(FactorySpec::source(1, 1, 1))
            .storage(100)
            .connect_factory_to_storage(0, 0)
            .build();

        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.storages().len(), 1);
        assert_eq!(segment.belts().len(), 1);
    }

    #[test]
    fn segment_builder_with_router() {
        let segment = SegmentBuilder::new()
            .standard_belt() // index 0
            .standard_belt() // index 1
            .standard_belt() // index 2
            .router(RouterSpec::splitter(0, vec![1, 2]))
            .build();

        assert_eq!(segment.belts().len(), 3);
        assert_eq!(segment.router_arrays().len(), 1);
    }

    #[test]
    fn router_spec_splitter() {
        let spec = RouterSpec::splitter(0, vec![1, 2]);
        assert_eq!(spec.priority_inputs, vec![0]);
        assert!(spec.rr_inputs.is_empty());
        assert!(spec.priority_outputs.is_empty());
        assert_eq!(spec.rr_outputs, vec![1, 2]);
    }

    #[test]
    fn router_spec_merger() {
        let spec = RouterSpec::merger(vec![0, 1], 2);
        assert!(spec.priority_inputs.is_empty());
        assert_eq!(spec.rr_inputs, vec![0, 1]);
        assert_eq!(spec.priority_outputs, vec![2]);
        assert!(spec.rr_outputs.is_empty());
    }
}
