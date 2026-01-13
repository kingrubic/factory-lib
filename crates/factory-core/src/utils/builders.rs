//! Builders for constructing test factories, segments, and common patterns.
//!
//! These builders are designed for tests and examples. For production code,
//! use the `World` API to add segments and `World::mutate_segment` to modify
//! segment internals.

use std::collections::HashMap;

use crate::logistics::buffer::{BufferRef, ConnectionBufferArrays, ConnectionBufferId};
use crate::logistics::{Belt, RouterArrays, Storage};
use crate::power::PowerNetwork;
use crate::production::FactoryArrays;
use crate::production::factory::FactoryConfig;
use crate::world::graph::{GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphNode};
use crate::world::segment::Segment;
use factory_types::{
    BeltId, Energy, FactoryId, ITEM_SIZE, ItemBatch, ItemType, PowerNetworkId, PowerNodeId,
    SegmentId, StorageId, Ticks,
};

// =============================================================================
// FactoryBuilder - Compact Factory Description
// =============================================================================

/// Power requirements for a factory.
#[derive(Debug, Clone, Copy)]
pub struct FactoryPowerSpec {
    pub energy_per_tick: Energy,
    pub network_id: PowerNetworkId,
}

/// Compact specification for a factory.
/// Converts to `FactoryConfig` with sensible defaults.
#[derive(Debug, Clone)]
pub struct FactoryBuilder {
    /// Items consumed per cycle: `Vec<(item_type, quantity)>`
    pub inputs: Vec<(ItemType, u32)>,
    /// Items produced per cycle: `Vec<(item_type, u32)>`
    pub outputs: Vec<(ItemType, u32)>,
    /// Ticks per production cycle
    pub cycle_ticks: Ticks,
    /// Buffer capacity for input connections (default: 10)
    pub input_buffer: u16,
    /// Buffer capacity for output connections (default: 10)
    pub output_buffer: u16,
    /// Output stack size (default: 1)
    pub output_stack_size: u16,
    /// Number of output connections (default: 1 if has outputs, 0 otherwise)
    pub output_connection_count: Option<usize>,
    /// Optional power requirements (deprecated: use power_node_id instead)
    pub power: Option<FactoryPowerSpec>,
    /// Optional power node ID (preferred over power)
    pub power_node_id: Option<PowerNodeId>,
    /// Energy consumption per tick (used with power_node_id)
    pub energy_per_tick: Energy,
    /// Optional power output (for fuel generators that produce power)
    pub power_output: Option<Energy>,
}

impl FactoryBuilder {
    /// Creates a source factory (no inputs, single output type).
    pub fn source(output_type: ItemType, quantity: u32, cycle_ticks: Ticks) -> Self {
        Self {
            inputs: vec![],
            outputs: vec![(output_type, quantity)],
            cycle_ticks,
            input_buffer: 10,
            output_buffer: 10,
            output_stack_size: 1,
            output_connection_count: None,
            power: None,
            power_node_id: None,
            energy_per_tick: 0,
            power_output: None,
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
            output_connection_count: None,
            power: None,
            power_node_id: None,
            energy_per_tick: 0,
            power_output: None,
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
            output_connection_count: None,
            power: None,
            power_node_id: None,
            energy_per_tick: 0,
            power_output: None,
        }
    }

    /// Adds power requirements to this factory.
    pub fn with_power(mut self, energy_per_tick: Energy, network_id: PowerNetworkId) -> Self {
        self.power = Some(FactoryPowerSpec {
            energy_per_tick,
            network_id,
        });
        self
    }

    /// Adds power requirements to this factory via a power node.
    ///
    /// This is the preferred method for spatial power grids. The factory will
    /// attach to the specified power node and consume energy from whatever
    /// network the node belongs to.
    pub fn with_power_node(mut self, energy_per_tick: Energy, node_id: PowerNodeId) -> Self {
        self.power_node_id = Some(node_id);
        self.energy_per_tick = energy_per_tick;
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

    /// Sets the number of output connections.
    /// Use when a factory needs to output to multiple destinations.
    pub fn with_output_connections(mut self, count: usize) -> Self {
        self.output_connection_count = Some(count);
        self
    }

    /// Sets power output per tick (for fuel generators that produce power).
    ///
    /// A fuel generator typically has:
    /// - `energy_per_tick: 0` (doesn't consume power)
    /// - `power_output > 0` (produces power for the network)
    /// - Input requirements (fuel items)
    pub fn with_power_output(mut self, power_output: Energy) -> Self {
        self.power_output = Some(power_output);
        self
    }

    /// Converts to `FactoryConfig`.
    pub fn to_config(&self) -> FactoryConfig {
        let input_requirements: Vec<ItemBatch> = self
            .inputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        let output_products: Vec<ItemBatch> = self
            .outputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        FactoryConfig {
            input_requirements,
            output_products,
            // Prefer power_node_id energy, fall back to legacy power spec
            energy_per_tick: if self.power_node_id.is_some() {
                self.energy_per_tick
            } else {
                self.power.map(|p| p.energy_per_tick).unwrap_or(0)
            },
            network_id: self.power.map(|p| p.network_id),
            power_output_per_tick: self.power_output,
        }
    }

    /// Adds this factory to a `FactoryArrays` and returns the ID.
    pub fn add_to(&self, arrays: &mut FactoryArrays) -> FactoryId {
        arrays.add_from_config(self.to_config(), self.cycle_ticks)
    }

    /// Converts to `mutation::FactorySpec` for use with `SegmentMutation`.
    pub fn to_mutation_spec(&self) -> crate::world::mutation::FactorySpec {
        use crate::world::mutation::FactorySpec as MutationFactorySpec;

        let input_requirements: Vec<ItemBatch> = self
            .inputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        let output_products: Vec<ItemBatch> = self
            .outputs
            .iter()
            .map(|&(item_type, quantity)| ItemBatch {
                item_type,
                quantity,
            })
            .collect();

        // Derive input filters from input types (each input gets a filter for its item type)
        let input_filters = if self.inputs.is_empty() {
            None
        } else {
            Some(
                self.inputs
                    .iter()
                    .map(|&(item_type, _)| Some(vec![item_type]))
                    .collect(),
            )
        };

        MutationFactorySpec {
            input_requirements,
            output_products,
            // Prefer power_node_id energy, fall back to legacy power spec
            energy_per_tick: if self.power_node_id.is_some() {
                self.energy_per_tick
            } else {
                self.power.map(|p| p.energy_per_tick).unwrap_or(0)
            },
            network_id: self.power.map(|p| p.network_id),
            power_node_id: self.power_node_id,
            power_output_per_tick: self.power_output,
            ticks_per_cycle: self.cycle_ticks,
            num_inputs: self.inputs.len(),
            num_outputs: if self.outputs.is_empty() { 0 } else { 1 },
            input_buffer_capacity: self.input_buffer as u32,
            output_buffer_capacity: self.output_buffer as u32,
            output_stack_size: self.output_stack_size as u32,
            input_filters,
        }
    }
}

/// Router port type for edge specifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterPort {
    /// Priority input (processed first, in order).
    PriorityInput,
    /// Round-robin input.
    RrInput,
    /// Priority output (filled first, in order).
    PriorityOutput,
    /// Round-robin output.
    RrOutput,
}

impl RouterPort {
    /// Returns true if this is an input port.
    pub fn is_input(self) -> bool {
        matches!(self, RouterPort::PriorityInput | RouterPort::RrInput)
    }

    /// Returns true if this is an output port.
    pub fn is_output(self) -> bool {
        !self.is_input()
    }

    /// Converts to GraphConnectionKind.
    pub fn to_graph_kind(self) -> GraphConnectionKind {
        match self {
            RouterPort::PriorityInput => GraphConnectionKind::RouterPriorityInput,
            RouterPort::RrInput => GraphConnectionKind::RouterRrInput,
            RouterPort::PriorityOutput => GraphConnectionKind::RouterPriorityOutput,
            RouterPort::RrOutput => GraphConnectionKind::RouterRrOutput,
        }
    }
}

// =============================================================================
// Endpoint - Unified Node Reference for Edges
// =============================================================================

/// Represents one endpoint of an edge (source or destination).
///
/// Unifies factory, storage, and router connections into a single type.
/// For routers, the port type (priority/round-robin, input/output) is embedded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    /// Factory connection: (factory_index, port_index).
    Factory(usize, usize),
    /// Storage connection: (storage_index).
    Storage(usize),
    /// Router connection: (router_index, port_type).
    Router(usize, RouterPort),
}

impl Endpoint {
    /// Factory with default port 0.
    pub fn factory(idx: usize) -> Self {
        Self::Factory(idx, 0)
    }

    /// Factory with explicit port index.
    pub fn factory_port(idx: usize, port: usize) -> Self {
        Self::Factory(idx, port)
    }

    /// Storage endpoint.
    pub fn storage(idx: usize) -> Self {
        Self::Storage(idx)
    }

    /// Router priority input.
    pub fn router_pri_in(idx: usize) -> Self {
        Self::Router(idx, RouterPort::PriorityInput)
    }

    /// Router round-robin input.
    pub fn router_rr_in(idx: usize) -> Self {
        Self::Router(idx, RouterPort::RrInput)
    }

    /// Router priority output.
    pub fn router_pri_out(idx: usize) -> Self {
        Self::Router(idx, RouterPort::PriorityOutput)
    }

    /// Router round-robin output.
    pub fn router_rr_out(idx: usize) -> Self {
        Self::Router(idx, RouterPort::RrOutput)
    }

    /// Returns true if this is a router input endpoint.
    pub fn is_router_input(&self) -> bool {
        matches!(self, Self::Router(_, port) if port.is_input())
    }

    /// Returns true if this is a router output endpoint.
    pub fn is_router_output(&self) -> bool {
        matches!(self, Self::Router(_, port) if port.is_output())
    }

    /// Returns the router index if this is a router endpoint.
    pub fn router_idx(&self) -> Option<usize> {
        match self {
            Self::Router(idx, _) => Some(*idx),
            _ => None,
        }
    }
}

// =============================================================================
// EdgeSpec - Compact Edge Description
// =============================================================================

/// Compact specification for a belt edge between nodes.
///
/// Supports factory, storage, and router endpoints via the unified `Endpoint` type.
/// Router port direction is embedded in the endpoint, simplifying the API.
#[derive(Debug, Clone)]
pub struct EdgeSpec {
    /// Source endpoint
    pub from: Endpoint,
    /// Destination endpoint
    pub to: Endpoint,
    /// Belt length (default: ITEM_SIZE)
    pub belt_length: u32,
    /// Belt speed (default: ITEM_SIZE)
    pub belt_speed: u32,
}

impl EdgeSpec {
    /// Creates an edge between any two endpoints.
    ///
    /// Validates router port directions at construction time.
    pub fn new(from: Endpoint, to: Endpoint) -> Self {
        // Validate router port directions
        if let Endpoint::Router(_, port) = from {
            assert!(
                port.is_output(),
                "Source router endpoint must be an output port"
            );
        }
        if let Endpoint::Router(_, port) = to {
            assert!(
                port.is_input(),
                "Destination router endpoint must be an input port"
            );
        }

        Self {
            from,
            to,
            belt_length: ITEM_SIZE,
            belt_speed: ITEM_SIZE,
        }
    }

    /// Creates an edge from factory output to storage input.
    pub fn factory_to_storage(factory_idx: usize, storage_idx: usize) -> Self {
        Self::new(
            Endpoint::factory(factory_idx),
            Endpoint::storage(storage_idx),
        )
    }

    /// Creates an edge from storage output to factory input.
    pub fn storage_to_factory(storage_idx: usize, factory_idx: usize, input_idx: usize) -> Self {
        Self::new(
            Endpoint::storage(storage_idx),
            Endpoint::factory_port(factory_idx, input_idx),
        )
    }

    /// Creates an edge between factories.
    pub fn factory_to_factory(
        from_factory: usize,
        from_output: usize,
        to_factory: usize,
        to_input: usize,
    ) -> Self {
        Self::new(
            Endpoint::factory_port(from_factory, from_output),
            Endpoint::factory_port(to_factory, to_input),
        )
    }

    /// Creates an edge from any endpoint to a router input.
    pub fn to_router(from: Endpoint, router_idx: usize, port: RouterPort) -> Self {
        assert!(port.is_input(), "to_router requires an input port");
        Self::new(from, Endpoint::Router(router_idx, port))
    }

    /// Creates an edge from a router output to any endpoint.
    pub fn from_router(router_idx: usize, port: RouterPort, to: Endpoint) -> Self {
        assert!(port.is_output(), "from_router requires an output port");
        Self::new(Endpoint::Router(router_idx, port), to)
    }

    /// Creates an edge between two routers.
    pub fn router_to_router(
        from_router: usize,
        from_port: RouterPort,
        to_router: usize,
        to_port: RouterPort,
    ) -> Self {
        Self::new(
            Endpoint::Router(from_router, from_port),
            Endpoint::Router(to_router, to_port),
        )
    }

    /// Shorthand: factory to router priority input.
    pub fn factory_to_router_pri(factory_idx: usize, router_idx: usize) -> Self {
        Self::to_router(
            Endpoint::factory(factory_idx),
            router_idx,
            RouterPort::PriorityInput,
        )
    }

    /// Shorthand: factory to router round-robin input.
    pub fn factory_to_router_rr(factory_idx: usize, router_idx: usize) -> Self {
        Self::to_router(
            Endpoint::factory(factory_idx),
            router_idx,
            RouterPort::RrInput,
        )
    }

    /// Shorthand: router round-robin output to factory.
    pub fn router_rr_to_factory(router_idx: usize, factory_idx: usize) -> Self {
        Self::from_router(
            router_idx,
            RouterPort::RrOutput,
            Endpoint::factory(factory_idx),
        )
    }

    /// Shorthand: router priority output to factory.
    pub fn router_pri_to_factory(router_idx: usize, factory_idx: usize) -> Self {
        Self::from_router(
            router_idx,
            RouterPort::PriorityOutput,
            Endpoint::factory(factory_idx),
        )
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

    /// Returns the connection kind and index for the source endpoint.
    fn source_connection(&self) -> (GraphConnectionKind, usize) {
        match self.from {
            Endpoint::Factory(_, port) => (GraphConnectionKind::Output, port),
            Endpoint::Storage(_) => (GraphConnectionKind::Output, 0),
            Endpoint::Router(_, port) => (port.to_graph_kind(), 0),
        }
    }

    /// Returns the connection kind and index for the destination endpoint.
    fn dest_connection(&self) -> (GraphConnectionKind, usize) {
        match self.to {
            Endpoint::Factory(_, port) => (GraphConnectionKind::Input, port),
            Endpoint::Storage(_) => (GraphConnectionKind::Input, 0),
            Endpoint::Router(_, port) => (port.to_graph_kind(), 0),
        }
    }

    /// Creates the GraphEdge with the given belt ID.
    pub fn to_graph_edge(
        &self,
        belt_id: BeltId,
        from_buffer: BufferRef,
        to_buffer: BufferRef,
    ) -> GraphEdge {
        let from_node = match self.from {
            Endpoint::Factory(idx, _) => GraphNode::Factory(FactoryId::new(idx as u32, 0)),
            Endpoint::Storage(idx) => GraphNode::Storage(StorageId::new(idx as u32, 0)),
            Endpoint::Router(idx, _) => {
                GraphNode::Router(factory_types::RouterId::new(idx as u32, 0))
            }
        };
        let to_node = match self.to {
            Endpoint::Factory(idx, _) => GraphNode::Factory(FactoryId::new(idx as u32, 0)),
            Endpoint::Storage(idx) => GraphNode::Storage(StorageId::new(idx as u32, 0)),
            Endpoint::Router(idx, _) => {
                GraphNode::Router(factory_types::RouterId::new(idx as u32, 0))
            }
        };

        let (from_kind, from_index) = self.source_connection();
        let (to_kind, to_index) = self.dest_connection();

        GraphEdge::new(
            belt_id,
            GraphConnectionHandle::new(from_node, from_kind, from_index),
            GraphConnectionHandle::new(to_node, to_kind, to_index),
            from_buffer,
            to_buffer,
        )
    }
}

// =============================================================================
// RouterBuilder - Compact Router Description
// =============================================================================

/// Compact router specification.
/// References belts by builder index (resolved during build).
#[derive(Debug, Clone, Default)]
pub struct RouterBuilder {
    /// Priority input belt indices (processed first, in order)
    pub priority_inputs: Vec<usize>,
    /// Round-robin input belt indices
    pub rr_inputs: Vec<usize>,
    /// Priority output belt indices (filled first, in order)
    pub priority_outputs: Vec<usize>,
    /// Round-robin output belt indices
    pub rr_outputs: Vec<usize>,
}

impl RouterBuilder {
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
    segment_id: Option<SegmentId>,
    factories: Vec<FactoryBuilder>,
    storages: Vec<Storage>,
    edges: Vec<EdgeSpec>,
    explicit_belts: Vec<BeltSpec>,
    routers: Vec<RouterBuilder>,
}

impl SegmentBuilder {
    /// Creates a new empty segment builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the segment ID for this segment.
    pub fn with_id(mut self, segment_id: SegmentId) -> Self {
        self.segment_id = Some(segment_id);
        self
    }

    /// Adds a factory from a spec.
    pub fn factory(mut self, spec: FactoryBuilder) -> Self {
        self.factories.push(spec);
        self
    }

    /// Adds multiple identical factories from a spec.
    /// Returns the index of the first factory added.
    pub fn factories(mut self, count: usize, spec: FactoryBuilder) -> Self {
        for _ in 0..count {
            self.factories.push(spec.clone());
        }
        self
    }

    /// Returns the current count of factories.
    pub fn factory_count(&self) -> usize {
        self.factories.len()
    }

    /// Returns the index of the last factory (or None if no factories).
    pub fn last_factory_index(&self) -> Option<usize> {
        if self.factories.is_empty() {
            None
        } else {
            Some(self.factories.len() - 1)
        }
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

    /// Adds a storage pre-populated with items.
    pub fn storage_with_items(mut self, item_type: ItemType, quantity: u16) -> Self {
        use crate::logistics::Stack;
        self.storages.push(Storage::with_contents(
            1000, // default capacity
            u16::MAX,
            vec![Stack::new(item_type, quantity)],
        ));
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

    /// Connects factories in a linear chain (output 0 -> input 0).
    /// For example, connect_chain(&[0, 1, 2]) creates: 0->1, 1->2
    pub fn connect_chain(mut self, factory_indices: &[usize]) -> Self {
        for window in factory_indices.windows(2) {
            self = self.connect_factories(window[0], 0, window[1], 0);
        }
        self
    }

    /// Connects factories pairwise in parallel (1:1 connections, output 0 -> input 0).
    /// For example, connect_pairwise(&[0, 1], &[2, 3]) creates: 0->2, 1->3
    /// Panics if the slices have different lengths.
    pub fn connect_pairwise(mut self, from_indices: &[usize], to_indices: &[usize]) -> Self {
        assert_eq!(
            from_indices.len(),
            to_indices.len(),
            "connect_pairwise requires equal length slices"
        );
        for (from, to) in from_indices.iter().zip(to_indices.iter()) {
            self = self.connect_factories(*from, 0, *to, 0);
        }
        self
    }

    /// Connects one factory to many factories (fan-out pattern).
    /// Each connection uses the specified output index from the source factory
    /// and connects to input 0 of each destination factory.
    ///
    /// Example: connect_one_to_many(0, 0, &[1, 2, 3]) creates: 0->1, 0->2, 0->3
    ///
    /// Note: The source factory needs multiple output connections configured
    /// via .with_output_connections(count) on the FactoryBuilder.
    pub fn connect_one_to_many(
        mut self,
        from_idx: usize,
        from_output: usize,
        to_indices: &[usize],
    ) -> Self {
        for to in to_indices {
            self = self.connect_factories(from_idx, from_output, *to, 0);
        }
        self
    }

    /// Connects many factories to one factory (fan-in pattern, output 0 -> specified inputs).
    /// Each source factory's output 0 connects to a sequential input on the destination factory.
    ///
    /// Example: connect_many_to_one(&[0, 1, 2], 3) creates:
    ///   0->3(input 0), 1->3(input 1), 2->3(input 2)
    pub fn connect_many_to_one(mut self, from_indices: &[usize], to_idx: usize) -> Self {
        for (input_idx, from) in from_indices.iter().enumerate() {
            self = self.connect_factories(*from, 0, to_idx, input_idx);
        }
        self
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
    pub fn router(mut self, spec: RouterBuilder) -> Self {
        self.routers.push(spec);
        self
    }

    /// Returns the current count of explicit belts (for router belt index references).
    pub fn belt_count(&self) -> usize {
        self.explicit_belts.len()
    }

    // =========================================================================
    // High-Level Router Patterns (using unified EdgeSpec)
    // =========================================================================

    /// Creates a splitter pattern: one source -> router -> multiple destinations.
    ///
    /// The source connects to the router's priority input, and each destination
    /// receives items via round-robin output.
    ///
    /// # Example
    /// ```ignore
    /// // Factory 0 -> Router 0 -> Factories 1, 2, 3, 4
    /// .splitter(Endpoint::factory(0), 0, (1..=4).map(Endpoint::factory))
    /// ```
    pub fn splitter<I>(mut self, source: Endpoint, router_idx: usize, dests: I) -> Self
    where
        I: IntoIterator<Item = Endpoint>,
    {
        self = self.edge(EdgeSpec::to_router(
            source,
            router_idx,
            RouterPort::PriorityInput,
        ));
        for dest in dests {
            self = self.edge(EdgeSpec::from_router(
                router_idx,
                RouterPort::RrOutput,
                dest,
            ));
        }
        self
    }

    /// Creates a merger pattern: multiple sources -> router -> one destination.
    ///
    /// Each source connects to the router's round-robin input, and the destination
    /// receives items via priority output.
    ///
    /// # Example
    /// ```ignore
    /// // Factories 1, 2, 3, 4 -> Router 1 -> Factory 5
    /// .merger((1..=4).map(Endpoint::factory), 1, Endpoint::factory(5))
    /// ```
    pub fn merger<I>(mut self, sources: I, router_idx: usize, dest: Endpoint) -> Self
    where
        I: IntoIterator<Item = Endpoint>,
    {
        for source in sources {
            self = self.edge(EdgeSpec::to_router(source, router_idx, RouterPort::RrInput));
        }
        self = self.edge(EdgeSpec::from_router(
            router_idx,
            RouterPort::PriorityOutput,
            dest,
        ));
        self
    }

    /// Creates a load balancer pattern: N sources -> router -> M destinations.
    ///
    /// All inputs and outputs use round-robin scheduling for fair distribution.
    ///
    /// # Example
    /// ```ignore
    /// // Factories 0, 1 -> Router 0 -> Factories 2, 3, 4, 5
    /// .balancer((0..=1).map(Endpoint::factory), 0, (2..=5).map(Endpoint::factory))
    /// ```
    pub fn balancer<I, J>(mut self, sources: I, router_idx: usize, dests: J) -> Self
    where
        I: IntoIterator<Item = Endpoint>,
        J: IntoIterator<Item = Endpoint>,
    {
        for source in sources {
            self = self.edge(EdgeSpec::to_router(source, router_idx, RouterPort::RrInput));
        }
        for dest in dests {
            self = self.edge(EdgeSpec::from_router(
                router_idx,
                RouterPort::RrOutput,
                dest,
            ));
        }
        self
    }

    /// Builds the Segment using the mutation API for factories and storages.
    pub fn build(self) -> Segment {
        use crate::logistics::Stack;
        use crate::world::mutation::StorageSpec;

        // Create empty segment to mutate
        let mut segment = match self.segment_id {
            Some(id) => Segment::with_id(
                id,
                vec![],
                FactoryArrays::new(),
                RouterArrays::new(),
                vec![],
                ConnectionBufferArrays::new(),
                vec![],
            ),
            None => Segment::new(
                vec![],
                FactoryArrays::new(),
                RouterArrays::new(),
                vec![],
                ConnectionBufferArrays::new(),
                vec![],
            ),
        };

        // Use mutation API to add factories and storages
        {
            let mut mutation = segment.begin_mutation();

            // Add factories via mutation API
            for factory_spec in &self.factories {
                mutation.add_factory(factory_spec.to_mutation_spec());
            }

            // Add storages via mutation API
            for storage in &self.storages {
                // Extract storage contents for mutation spec
                let contents: Vec<Stack> = storage.slots().iter().cloned().collect();
                mutation.add_storage(StorageSpec::with_contents(
                    storage.capacity(),
                    storage.default_stack_limit() as u32,
                    contents,
                ));
            }

            // Commit mutation - factories and storages are now in the segment
            mutation
                .commit()
                .expect("SegmentBuilder mutation should not fail");
        }

        // Now handle belts, edges, and routers using Segment's add_belt/add_edge methods

        // Add explicit belts (for non-router edges or direct belt access)
        for belt_spec in &self.explicit_belts {
            segment.add_belt(belt_spec.create());
        }

        // Add edges from EdgeSpec (each creates a belt + graph edge)
        // Track allocated buffer IDs for each factory output connection
        let mut factory_output_buffers: HashMap<(usize, usize), ConnectionBufferId> =
            HashMap::new();
        // Track allocated buffer IDs for each factory input connection
        let mut factory_input_buffers: HashMap<(usize, usize), ConnectionBufferId> = HashMap::new();
        // Track router endpoint buffers for later linking (after routers are created)
        // Key: (router_idx, port), Value: (buffer_id, is_output_buffer)
        let mut router_endpoint_buffers: Vec<(usize, RouterPort, ConnectionBufferId)> = Vec::new();

        for edge_spec in &self.edges {
            let belt = edge_spec.create_belt();
            let belt_id = segment.add_belt(belt);

            // Allocate or reuse buffer for source (from)
            let from_buffer = match edge_spec.from {
                Endpoint::Storage(idx) => BufferRef::Storage(StorageId::new(idx as u32, 0)),
                Endpoint::Factory(idx, port) => {
                    let key = (idx, port);
                    if let Some(&id) = factory_output_buffers.get(&key) {
                        BufferRef::Buffer(id)
                    } else {
                        // Get factory spec to determine buffer params
                        let factory_spec = &self.factories[idx];
                        let id = segment.connection_buffers_mut().allocate_output_item(
                            factory_spec.output_buffer,
                            factory_spec.output_stack_size,
                            None,
                        );
                        factory_output_buffers.insert(key, id);
                        BufferRef::Buffer(id)
                    }
                }
                Endpoint::Router(rid, port) => {
                    // Router outputs use passthrough buffers
                    let id = segment.connection_buffers_mut().allocate_output_stack();
                    router_endpoint_buffers.push((rid, port, id));
                    BufferRef::Buffer(id)
                }
            };

            // Allocate or reuse buffer for destination (to)
            let to_buffer = match edge_spec.to {
                Endpoint::Storage(idx) => BufferRef::Storage(StorageId::new(idx as u32, 0)),
                Endpoint::Factory(idx, port) => {
                    let key = (idx, port);
                    if let Some(&id) = factory_input_buffers.get(&key) {
                        BufferRef::Buffer(id)
                    } else {
                        // Get factory spec to determine buffer params
                        let factory_spec = &self.factories[idx];
                        let id = segment
                            .connection_buffers_mut()
                            .allocate_input_item(factory_spec.input_buffer, None);
                        factory_input_buffers.insert(key, id);
                        BufferRef::Buffer(id)
                    }
                }
                Endpoint::Router(rid, port) => {
                    // Router inputs use passthrough buffers
                    let id = segment.connection_buffers_mut().allocate_input_stack();
                    router_endpoint_buffers.push((rid, port, id));
                    BufferRef::Buffer(id)
                }
            };

            let graph_edge = edge_spec.to_graph_edge(belt_id, from_buffer, to_buffer);
            segment.add_graph_edge(graph_edge);
        }

        // === ROUTER HANDLING ===
        //
        // All routers use buffer mode with connection buffers via GraphEdges.

        // Determine how many routers we need from EdgeSpec
        let router_count = self
            .edges
            .iter()
            .flat_map(|e| [e.from.router_idx(), e.to.router_idx()])
            .flatten()
            .map(|idx| idx + 1)
            .max()
            .unwrap_or(0);

        if router_count > 0 {
            // Count connections per router per port type
            let mut priority_input_counts: Vec<usize> = vec![0; router_count];
            let mut rr_input_counts: Vec<usize> = vec![0; router_count];
            let mut priority_output_counts: Vec<usize> = vec![0; router_count];
            let mut rr_output_counts: Vec<usize> = vec![0; router_count];

            // Count from EdgeSpec with Endpoint::Router
            for edge_spec in &self.edges {
                // Count source router endpoint (must be output)
                if let Endpoint::Router(rid, port) = edge_spec.from {
                    match port {
                        RouterPort::PriorityOutput => priority_output_counts[rid] += 1,
                        RouterPort::RrOutput => rr_output_counts[rid] += 1,
                        _ => {} // Should not happen due to validation in EdgeSpec::new
                    }
                }
                // Count destination router endpoint (must be input)
                if let Endpoint::Router(rid, port) = edge_spec.to {
                    match port {
                        RouterPort::PriorityInput => priority_input_counts[rid] += 1,
                        RouterPort::RrInput => rr_input_counts[rid] += 1,
                        _ => {} // Should not happen due to validation in EdgeSpec::new
                    }
                }
            }

            // Create buffer-only routers with the correct connection counts
            for idx in 0..router_count {
                segment.router_arrays_mut().add_buffer_only(
                    priority_input_counts[idx],
                    rr_input_counts[idx],
                    priority_output_counts[idx],
                    rr_output_counts[idx],
                );
            }

            // Track port indices as we assign them (for unified EdgeSpec)
            let mut edge_priority_input_indices: Vec<usize> = vec![0; router_count];
            let mut edge_rr_input_indices: Vec<usize> = vec![0; router_count];
            let mut edge_priority_output_indices: Vec<usize> = vec![0; router_count];
            let mut edge_rr_output_indices: Vec<usize> = vec![0; router_count];

            // Link router endpoint buffers from unified EdgeSpec
            for (rid, port, buffer_id) in router_endpoint_buffers {
                let router_id = factory_types::RouterId::new(rid as u32, 0);
                let port_index = match port {
                    RouterPort::PriorityInput => {
                        let idx = edge_priority_input_indices[rid];
                        edge_priority_input_indices[rid] += 1;
                        idx
                    }
                    RouterPort::RrInput => {
                        let idx = edge_rr_input_indices[rid];
                        edge_rr_input_indices[rid] += 1;
                        idx
                    }
                    RouterPort::PriorityOutput => {
                        let idx = edge_priority_output_indices[rid];
                        edge_priority_output_indices[rid] += 1;
                        idx
                    }
                    RouterPort::RrOutput => {
                        let idx = edge_rr_output_indices[rid];
                        edge_rr_output_indices[rid] += 1;
                        idx
                    }
                };
                segment
                    .router_arrays_mut()
                    .set_port_connection(router_id, port, port_index, buffer_id);
            }
        }

        // RouterBuilder is no longer supported - use EdgeSpec with router endpoints.
        if !self.routers.is_empty() {
            panic!(
                "RouterBuilder is no longer supported. \
                 Use EdgeSpec with Endpoint::Router and high-level patterns like splitter()/merger()."
            );
        }

        // Populate factory buffer IDs in FactoryArrays from the allocated buffers.
        // Group buffer IDs by factory index, then set them on the factory.
        {
            // Process output buffers
            let mut factory_outputs: HashMap<usize, Vec<(usize, ConnectionBufferId)>> =
                HashMap::new();
            for ((factory_idx, conn_idx), buffer_id) in factory_output_buffers {
                factory_outputs
                    .entry(factory_idx)
                    .or_default()
                    .push((conn_idx, buffer_id));
            }
            for (factory_idx, mut buffers) in factory_outputs {
                // Sort by connection index to maintain order
                buffers.sort_by_key(|(idx, _)| *idx);
                let ids: Vec<ConnectionBufferId> = buffers.into_iter().map(|(_, id)| id).collect();
                let factory_id = FactoryId::new(factory_idx as u32, 0);
                segment
                    .factory_arrays_mut()
                    .set_output_buffer_ids(factory_id, ids);
            }

            // Process input buffers
            let mut factory_inputs: HashMap<usize, Vec<(usize, ConnectionBufferId)>> =
                HashMap::new();
            for ((factory_idx, conn_idx), buffer_id) in factory_input_buffers {
                factory_inputs
                    .entry(factory_idx)
                    .or_default()
                    .push((conn_idx, buffer_id));
            }
            for (factory_idx, mut buffers) in factory_inputs {
                // Sort by connection index to maintain order
                buffers.sort_by_key(|(idx, _)| *idx);
                let ids: Vec<ConnectionBufferId> = buffers.into_iter().map(|(_, id)| id).collect();
                let factory_id = FactoryId::new(factory_idx as u32, 0);
                segment
                    .factory_arrays_mut()
                    .set_input_buffer_ids(factory_id, ids);
            }
        }

        // Mark execution order dirty to recompute after all modifications
        segment.mark_order_dirty();

        segment
    }
}

// =============================================================================
// Standalone Test Helpers
// =============================================================================
//
// These provide quick factory/segment creation for tests without using the
// builder pattern. For more control, use FactoryBuilder/SegmentBuilder.

/// Creates a dummy buffer reference for testing.
/// Uses a simple incrementing index; generation is always 0.
fn dummy_buffer_ref(idx: u32) -> BufferRef {
    BufferRef::Buffer(ConnectionBufferId::new(idx, 0))
}

// -----------------------------------------------------------------------------
// Factory Creation Shortcuts
// -----------------------------------------------------------------------------

/// Creates a source factory (no inputs, produces items).
pub fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a sink factory (consumes items, no outputs).
pub fn sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity,
            }],
            output_products: vec![],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a processing factory (1 input type -> 1 output type).
pub fn processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_qty,
            }],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a dual-input processing factory (2 input types -> 1 output type).
#[allow(clippy::too_many_arguments)]
pub fn dual_input_processor_factory(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input1_qty: u32,
    input2_type: ItemType,
    input2_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: input1_qty,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: input2_qty,
                },
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            energy_per_tick: 0,
            network_id: None,
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a powered source factory.
pub fn powered_source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a powered processing factory.
#[allow(clippy::too_many_arguments)]
pub fn powered_processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity: input_qty,
            }],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a powered sink factory (consumes items, no outputs).
pub fn powered_sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: input_type,
                quantity,
            }],
            output_products: vec![],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a powered dual-input processing factory (2 input types -> 1 output type).
#[allow(clippy::too_many_arguments)]
pub fn powered_dual_input_processor_factory(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input1_qty: u32,
    input2_type: ItemType,
    input2_qty: u32,
    output_type: ItemType,
    output_qty: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: input1_qty,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: input2_qty,
                },
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: output_qty,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a source factory with two outputs (for splitting to two processors).
///
/// Useful for testing production chains where a single source feeds multiple processors.
pub fn source_factory_dual_output(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a dual-input processor factory (from factory_helpers).
///
/// Consumes one item each of two input types per cycle, produces one output item.
pub fn processor_factory_dual_input(
    arrays: &mut FactoryArrays,
    input1_type: ItemType,
    input2_type: ItemType,
    output_type: ItemType,
    cycle_ticks: Ticks,
    energy_per_tick: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![
                ItemBatch {
                    item_type: input1_type,
                    quantity: 1,
                },
                ItemBatch {
                    item_type: input2_type,
                    quantity: 1,
                },
            ],
            output_products: vec![ItemBatch {
                item_type: output_type,
                quantity: 1,
            }],
            energy_per_tick,
            network_id: Some(network_id),
            power_output_per_tick: None,
        },
        cycle_ticks,
    )
}

/// Creates a fuel generator factory that consumes fuel and produces power.
///
/// A fuel generator:
/// - Consumes `quantity` items of `fuel_type` per cycle
/// - Produces `power_output` power units per tick for the network
/// - Does NOT consume power itself (energy_per_tick = 0)
/// - Has NO item outputs (just produces power)
pub fn fuel_generator(
    arrays: &mut FactoryArrays,
    fuel_type: ItemType,
    quantity: u32,
    cycle_ticks: Ticks,
    power_output: Energy,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            input_requirements: vec![ItemBatch {
                item_type: fuel_type,
                quantity,
            }],
            output_products: vec![], // No item outputs - just power
            energy_per_tick: 0,      // Doesn't consume power
            network_id: Some(network_id),
            power_output_per_tick: Some(power_output),
        },
        cycle_ticks,
    )
}

// -----------------------------------------------------------------------------
// Power Network Helpers
// -----------------------------------------------------------------------------

/// Creates a power network with sufficient capacity for the specified number of factories.
///
/// Adds 25% headroom to the required energy.
pub fn create_power_network(energy_per_tick: Energy, num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required = energy_per_tick * num_factories as u64;
    let with_headroom = required + required / 4; // 25% headroom
    network.add_constant_generator(with_headroom);
    network
}

// -----------------------------------------------------------------------------
// Edge/Belt Shortcuts
// -----------------------------------------------------------------------------

/// Creates a graph edge connecting a factory output to a storage input.
pub fn edge_factory_to_storage(
    belt_id: BeltId,
    factory_idx: usize,
    storage_idx: usize,
) -> GraphEdge {
    let storage_id = StorageId::new(storage_idx as u32, 0);
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Storage(storage_id),
            GraphConnectionKind::Input,
            0,
        ),
        dummy_buffer_ref(0),            // Factory output buffer
        BufferRef::Storage(storage_id), // Storage is its own sink
    )
}

/// Creates a graph edge connecting a storage output to a factory input.
pub fn edge_storage_to_factory(
    belt_id: BeltId,
    storage_idx: usize,
    factory_idx: usize,
    input_idx: usize,
) -> GraphEdge {
    let storage_id = StorageId::new(storage_idx as u32, 0);
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Storage(storage_id),
            GraphConnectionKind::Output,
            0,
        ),
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
            GraphConnectionKind::Input,
            input_idx,
        ),
        BufferRef::Storage(storage_id), // Storage is its own source
        dummy_buffer_ref(0),            // Factory input buffer
    )
}

/// Creates a graph edge connecting two factories.
pub fn edge_factory_to_factory(
    belt_id: BeltId,
    from_factory: usize,
    from_output: usize,
    to_factory: usize,
    to_input: usize,
) -> GraphEdge {
    GraphEdge::new(
        belt_id,
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(from_factory as u32, 0)),
            GraphConnectionKind::Output,
            from_output,
        ),
        GraphConnectionHandle::new(
            GraphNode::Factory(FactoryId::new(to_factory as u32, 0)),
            GraphConnectionKind::Input,
            to_input,
        ),
        dummy_buffer_ref(0), // Factory output buffer
        dummy_buffer_ref(1), // Factory input buffer
    )
}

/// Creates a standard belt (ITEM_SIZE length and speed).
pub fn standard_belt() -> Belt {
    Belt::new(ITEM_SIZE, ITEM_SIZE)
}

/// Long belt for router and multi-hop tests (10x ITEM_SIZE length).
///
/// Items take 10 ticks to traverse at standard speed.
pub fn long_belt() -> Belt {
    Belt::new(ITEM_SIZE * 10, ITEM_SIZE)
}

/// Creates a fast belt (1000 length, 128 speed) for throughput tests.
pub fn fast_belt() -> Belt {
    Belt::new(1000, 128)
}

// -----------------------------------------------------------------------------
// Segment Shortcuts
// -----------------------------------------------------------------------------

/// Creates an empty segment (no belts, factories, storages, or edges).
pub fn empty_segment() -> Segment {
    Segment::new(
        vec![],
        FactoryArrays::new(),
        RouterArrays::new(),
        vec![],
        ConnectionBufferArrays::new(),
        vec![],
    )
}

/// Creates a segment with just factories (no belts or edges).
/// Allocates pool buffers based on factory config (one buffer per input/output requirement).
pub fn factories_only_segment(mut factory_arrays: FactoryArrays) -> Segment {
    let mut pool = ConnectionBufferArrays::new();

    // First pass: collect counts for each factory (to avoid borrow issues)
    let counts: Vec<_> = (0..factory_arrays.len())
        .map(|idx| {
            let fid = FactoryId::new(idx as u32, 0);
            factory_arrays
                .config(fid)
                .map(|config| {
                    (
                        fid,
                        config.input_requirements.len(),
                        config.output_products.len(),
                    )
                })
                .unwrap_or((fid, 0, 0))
        })
        .collect();

    // Second pass: allocate pool buffers and set IDs
    for (fid, input_count, output_count) in counts {
        if output_count > 0 {
            let output_buffer_ids: Vec<_> = (0..output_count)
                .map(|_| pool.allocate_output_item(10, 1, None))
                .collect();
            factory_arrays.set_output_buffer_ids(fid, output_buffer_ids);
        }

        if input_count > 0 {
            let input_buffer_ids: Vec<_> = (0..input_count)
                .map(|_| pool.allocate_input_item(10, None))
                .collect();
            factory_arrays.set_input_buffer_ids(fid, input_buffer_ids);
        }
    }

    Segment::new(
        vec![],
        factory_arrays,
        RouterArrays::new(),
        vec![],
        pool,
        vec![],
    )
}

/// Creates a simple source->storage segment.
/// Source factory produces `output_type` with quantity 1 every `cycle_ticks`.
pub fn source_to_storage_segment(
    output_type: ItemType,
    cycle_ticks: Ticks,
    storage_capacity: u32,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, output_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, u16::MAX);
    let graph_edge = edge_factory_to_storage(BeltId::new(0, 0), 0, 0);

    Segment::new(
        vec![belt],
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![graph_edge],
    )
}

/// Creates a simple storage->sink segment.
/// Sink factory consumes `input_type` with quantity 1 every `cycle_ticks`.
pub fn storage_to_sink_segment(
    input_type: ItemType,
    cycle_ticks: Ticks,
    storage_capacity: u32,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    sink_factory(&mut factory_arrays, input_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, u16::MAX);
    let graph_edge = edge_storage_to_factory(BeltId::new(0, 0), 0, 0, 0);

    Segment::new(
        vec![belt],
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        vec![graph_edge],
    )
}

/// Creates a source->processor->storage chain.
pub fn chain_segment(raw_type: ItemType, product_type: ItemType, cycle_ticks: Ticks) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, raw_type, 1, cycle_ticks);
    processor_factory(
        &mut factory_arrays,
        raw_type,
        1,
        product_type,
        1,
        cycle_ticks,
    );

    let belts = vec![standard_belt(), standard_belt()];
    let storage = Storage::new(100, u16::MAX);

    let graph_edges = vec![
        edge_factory_to_factory(BeltId::new(0, 0), 0, 0, 1, 0),
        edge_factory_to_storage(BeltId::new(1, 0), 1, 0),
    ];

    Segment::new(
        belts,
        factory_arrays,
        RouterArrays::new(),
        vec![storage],
        ConnectionBufferArrays::new(),
        graph_edges,
    )
}

#[cfg(test)]
#[allow(deprecated)] // Tests cover deprecated API for backwards compatibility
mod tests {
    use super::*;

    #[test]
    fn factory_builder_source() {
        let spec = FactoryBuilder::source(1, 2, 5);
        assert!(spec.inputs.is_empty());
        assert_eq!(spec.outputs, vec![(1, 2)]);
        assert_eq!(spec.cycle_ticks, 5);
    }

    #[test]
    fn factory_builder_processor() {
        let spec = FactoryBuilder::processor(vec![(1, 2)], vec![(2, 1)], 10);
        assert_eq!(spec.inputs, vec![(1, 2)]);
        assert_eq!(spec.outputs, vec![(2, 1)]);
        assert_eq!(spec.cycle_ticks, 10);
    }

    #[test]
    fn factory_builder_to_config() {
        let spec = FactoryBuilder::processor(vec![(1, 2), (2, 3)], vec![(3, 1)], 5);
        let config = spec.to_config();

        assert_eq!(config.input_requirements.len(), 2);
        assert_eq!(config.output_products.len(), 1);
        assert_eq!(config.energy_per_tick, 0);
        assert!(config.network_id.is_none());
    }

    #[test]
    fn segment_builder_basic() {
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .storage(100)
            .connect_factory_to_storage(0, 0)
            .build();

        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.storages().len(), 1);
        assert_eq!(segment.belts().len(), 1);
    }

    #[test]
    fn segment_builder_populates_factory_buffer_ids() {
        // Create a chain: Source Factory 0 -> Processor Factory 1 -> Storage
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 5)) // Factory 0: produces item type 1
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 5)) // Factory 1
            .storage(100)
            .connect_factories(0, 0, 1, 0) // Factory 0 output 0 -> Factory 1 input 0
            .connect_factory_to_storage(1, 0)
            .build();

        let fid0 = FactoryId::new(0, 0);
        let fid1 = FactoryId::new(1, 0);

        // Factory 0 has 1 output buffer (connection to Factory 1)
        let output_ids_0 = segment.factory_arrays().output_buffer_ids(fid0);
        assert_eq!(
            output_ids_0.len(),
            1,
            "Factory 0 should have 1 output buffer ID"
        );

        // Factory 1 has 1 input buffer (from Factory 0) and 1 output buffer (to Storage)
        let input_ids_1 = segment.factory_arrays().input_buffer_ids(fid1);
        let output_ids_1 = segment.factory_arrays().output_buffer_ids(fid1);
        assert_eq!(
            input_ids_1.len(),
            1,
            "Factory 1 should have 1 input buffer ID"
        );
        assert_eq!(
            output_ids_1.len(),
            1,
            "Factory 1 should have 1 output buffer ID"
        );

        // Verify the buffers are valid in the pool
        assert!(
            segment.connection_buffers().is_valid(output_ids_0[0]),
            "Factory 0 output buffer should be valid"
        );
        assert!(
            segment.connection_buffers().is_valid(input_ids_1[0]),
            "Factory 1 input buffer should be valid"
        );
        assert!(
            segment.connection_buffers().is_valid(output_ids_1[0]),
            "Factory 1 output buffer should be valid"
        );

        // Verify buffer types: outputs are Output variant, inputs are Input variant
        let output_buf_0 = segment.connection_buffers().get(output_ids_0[0]).unwrap();
        assert!(
            output_buf_0.as_output_item().is_some(),
            "Factory 0 output buffer should be Output variant"
        );

        let input_buf_1 = segment.connection_buffers().get(input_ids_1[0]).unwrap();
        assert!(
            input_buf_1.as_input_item().is_some(),
            "Factory 1 input buffer should be Input variant"
        );
    }

    #[test]
    fn segment_builder_with_router() {
        // Create a splitter: Storage 0 -> Router 0 -> (Storage 1, Storage 2)
        let segment = SegmentBuilder::new()
            .storage(100) // Storage 0: source
            .storage(100) // Storage 1: destination 1
            .storage(100) // Storage 2: destination 2
            .splitter(
                Endpoint::storage(0),
                0,
                [Endpoint::storage(1), Endpoint::storage(2)],
            )
            .build();

        // 3 belts (one for each connection) and 1 router
        assert_eq!(segment.belts().len(), 3);
        assert_eq!(segment.router_arrays().len(), 1);

        // Verify it's using buffer mode
        let rid = factory_types::RouterId::new(0, 0);
        assert!(segment.router_arrays().uses_buffer_model(rid));
    }

    #[test]
    fn router_builder_splitter() {
        let spec = RouterBuilder::splitter(0, vec![1, 2]);
        assert_eq!(spec.priority_inputs, vec![0]);
        assert!(spec.rr_inputs.is_empty());
        assert!(spec.priority_outputs.is_empty());
        assert_eq!(spec.rr_outputs, vec![1, 2]);
    }

    #[test]
    fn router_builder_merger() {
        let spec = RouterBuilder::merger(vec![0, 1], 2);
        assert!(spec.priority_inputs.is_empty());
        assert_eq!(spec.rr_inputs, vec![0, 1]);
        assert_eq!(spec.priority_outputs, vec![2]);
        assert!(spec.rr_outputs.is_empty());
    }

    #[test]
    fn segment_builder_with_router_edges() {
        // Create a segment using the new EdgeSpec API
        // Factory 0 → Router 0 (priority input) → Factory 1
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 2))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(0),
                0,
                RouterPort::PriorityInput,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPort::RrOutput,
                Endpoint::factory(1),
            ))
            .build();

        // Should have 1 router and 2 belts (one for each router edge)
        assert_eq!(segment.router_arrays().len(), 1);
        assert_eq!(segment.belts().len(), 2);
        assert_eq!(segment.factory_count(), 2);
    }

    #[test]
    fn segment_builder_multiple_routers() {
        // Create a chain of 2 routers using EdgeSpec
        // Factory 0 -> Router 0 -> Storage 0
        // Factory 1 -> Router 1 -> Storage 1
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::source(2, 1, 1))
            .storage(100)
            .storage(100)
            // Router 0: Factory 0 -> Storage 0
            .splitter(Endpoint::factory(0), 0, [Endpoint::storage(0)])
            // Router 1: Factory 1 -> Storage 1
            .merger([Endpoint::factory(1)], 1, Endpoint::storage(1))
            .build();

        // Should have 2 routers and 4 belts (2 per router)
        assert_eq!(segment.router_arrays().len(), 2);
        assert_eq!(segment.belts().len(), 4);

        // Both routers should use buffer mode
        let rid0 = factory_types::RouterId::new(0, 0);
        let rid1 = factory_types::RouterId::new(1, 0);
        assert!(segment.router_arrays().uses_buffer_model(rid0));
        assert!(segment.router_arrays().uses_buffer_model(rid1));
    }

    #[test]
    fn segment_builder_router_to_router() {
        // Create a chain: Storage 0 -> Router 0 -> Router 1 -> Storage 1
        // This tests the router-to-router connection capability
        let segment = SegmentBuilder::new()
            .storage_with_items(1, 10) // Storage 0: source with 10 items
            .storage(100) // Storage 1: destination
            // Router 0: receives from storage, outputs to router 1
            .edge(EdgeSpec::to_router(
                Endpoint::storage(0),
                0,
                RouterPort::PriorityInput,
            ))
            .edge(EdgeSpec::router_to_router(
                0,
                RouterPort::RrOutput,
                1,
                RouterPort::PriorityInput,
            ))
            // Router 1: receives from router 0, outputs to storage
            .edge(EdgeSpec::from_router(
                1,
                RouterPort::RrOutput,
                Endpoint::storage(1),
            ))
            .build();

        // Should have 2 routers and 3 belts
        assert_eq!(segment.router_arrays().len(), 2);
        assert_eq!(segment.belts().len(), 3);

        // Both routers should use buffer mode
        let rid0 = factory_types::RouterId::new(0, 0);
        let rid1 = factory_types::RouterId::new(1, 0);
        assert!(segment.router_arrays().uses_buffer_model(rid0));
        assert!(segment.router_arrays().uses_buffer_model(rid1));

        // Should have 3 graph edges (storage->R0, R0->R1, R1->storage)
        assert_eq!(segment.graph_edges().len(), 3);
    }

    // -------------------------------------------------------------------------
    // Standalone helper tests (moved from utils/test.rs)
    // -------------------------------------------------------------------------

    #[test]
    fn source_factory_creates_factory() {
        let mut arrays = FactoryArrays::new();
        let id = source_factory(&mut arrays, 1, 2, 5);
        assert_eq!(id, FactoryId::new(0, 0));
        assert_eq!(arrays.len(), 1);
    }

    #[test]
    fn processor_factory_creates_factory() {
        let mut arrays = FactoryArrays::new();
        let id = processor_factory(&mut arrays, 1, 2, 2, 1, 10);
        assert_eq!(id, FactoryId::new(0, 0));
        assert_eq!(arrays.len(), 1);
    }

    #[test]
    fn empty_segment_is_empty() {
        let segment = empty_segment();
        assert_eq!(segment.factory_count(), 0);
        assert_eq!(segment.belts().len(), 0);
        assert_eq!(segment.storages().len(), 0);
    }

    #[test]
    fn source_to_storage_segment_builds() {
        let segment = source_to_storage_segment(1, 5, 100);
        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.belts().len(), 1);
        assert_eq!(segment.storages().len(), 1);
    }

    #[test]
    fn chain_segment_builds() {
        let segment = chain_segment(1, 2, 5);
        assert_eq!(segment.factory_count(), 2);
        assert_eq!(segment.belts().len(), 2);
        assert_eq!(segment.storages().len(), 1);
    }
}
