//! Production-ready builders for constructing segments from compact descriptions.
//!
//! These builders are suitable for use outside of tests, e.g., in game/simulation code.

use crate::logistics::{
    Belt, BeltId, BufferedInputConnection, BufferedOutputConnection, RouterArrays, Storage,
};
use crate::power::PowerNetworkId;
use crate::production::{FactoryArrays, FactoryCoreParams, FactoryId, FactoryPowerParams};
use crate::world::graph::{GraphConnectionKind, GraphNode};
use crate::world::segment::{ConnectionHandle, ConnectionKind, Edge, NodeId, Segment, StorageId};
use factory_types::{Energy, ITEM_SIZE, ItemBatch, ItemType, Ticks};
use std::collections::HashMap;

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
/// Converts to `FactoryCoreParams` with sensible defaults.
#[derive(Debug, Clone)]
pub struct FactoryBuilder {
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
    pub fn with_power(mut self, energy_per_tick: Energy, network_id: PowerNetworkId) -> Self {
        self.power = Some(FactoryPowerSpec {
            energy_per_tick,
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
                    network_id: power.network_id,
                },
            ),
            None => arrays.add_factory(core),
        }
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
            energy_per_tick: self.power.map(|p| p.energy_per_tick).unwrap_or(0),
            network_id: self.power.map(|p| p.network_id),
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
            NodeSpec::Factory(idx) => NodeId::Factory(FactoryId::new(idx as u32, 0)),
            NodeSpec::Storage(idx) => NodeId::Storage(StorageId::new(idx as u32, 0)),
        };
        let to_node = match self.to {
            NodeSpec::Factory(idx) => NodeId::Factory(FactoryId::new(idx as u32, 0)),
            NodeSpec::Storage(idx) => NodeId::Storage(StorageId::new(idx as u32, 0)),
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
// RouterEdgeSpec - Router Connection Description
// =============================================================================

/// Kind of router connection (input or output, priority or round-robin).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterConnectionKind {
    /// Priority input (processed first, in order).
    PriorityInput,
    /// Round-robin input.
    RrInput,
    /// Priority output (filled first, in order).
    PriorityOutput,
    /// Round-robin output.
    RrOutput,
}

impl RouterConnectionKind {
    /// Converts to the corresponding GraphConnectionKind.
    pub fn to_graph_kind(self) -> GraphConnectionKind {
        match self {
            RouterConnectionKind::PriorityInput => GraphConnectionKind::RouterPriorityInput,
            RouterConnectionKind::RrInput => GraphConnectionKind::RouterRrInput,
            RouterConnectionKind::PriorityOutput => GraphConnectionKind::RouterPriorityOutput,
            RouterConnectionKind::RrOutput => GraphConnectionKind::RouterRrOutput,
        }
    }

    /// Returns true if this is an input connection.
    pub fn is_input(self) -> bool {
        matches!(
            self,
            RouterConnectionKind::PriorityInput | RouterConnectionKind::RrInput
        )
    }
}

/// Specification for a router edge connecting a node to a router or vice versa.
///
/// This creates both the belt and the proper graph edge with router semantics.
#[derive(Debug, Clone)]
pub struct RouterEdgeSpec {
    /// Source: either a node (Factory/Storage) or router index.
    pub from_node: Option<NodeSpec>,
    /// Source router index (if source is a router).
    pub from_router: Option<usize>,
    /// Connection kind for the router endpoint.
    pub router_connection: RouterConnectionKind,
    /// Router index that this edge connects to/from.
    pub router_idx: usize,
    /// Destination node (if dest is a node).
    pub to_node: Option<NodeSpec>,
    /// Belt length.
    pub belt_length: u32,
    /// Belt speed.
    pub belt_speed: u32,
}

impl RouterEdgeSpec {
    /// Creates an edge from a node to a router input.
    pub fn node_to_router(
        from: NodeSpec,
        router_idx: usize,
        connection: RouterConnectionKind,
    ) -> Self {
        assert!(
            connection.is_input(),
            "node_to_router requires an input connection kind"
        );
        Self {
            from_node: Some(from),
            from_router: None,
            router_connection: connection,
            router_idx,
            to_node: None,
            belt_length: ITEM_SIZE,
            belt_speed: ITEM_SIZE,
        }
    }

    /// Creates an edge from a router output to a node.
    pub fn router_to_node(
        router_idx: usize,
        connection: RouterConnectionKind,
        to: NodeSpec,
    ) -> Self {
        assert!(
            !connection.is_input(),
            "router_to_node requires an output connection kind"
        );
        Self {
            from_node: None,
            from_router: Some(router_idx),
            router_connection: connection,
            router_idx,
            to_node: Some(to),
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
}

// =============================================================================
// SegmentBuilder - Fluent Segment Construction
// =============================================================================

/// Fluent builder for constructing Segments.
#[derive(Default)]
pub struct SegmentBuilder {
    factories: Vec<FactoryBuilder>,
    storages: Vec<Storage>,
    edges: Vec<EdgeSpec>,
    explicit_belts: Vec<BeltSpec>,
    routers: Vec<RouterBuilder>,
    /// Router edge specs for explicit node-router connections.
    router_edges: Vec<RouterEdgeSpec>,
}

impl SegmentBuilder {
    /// Creates a new empty segment builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a factory from a spec.
    pub fn factory(mut self, spec: FactoryBuilder) -> Self {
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

    /// Adds a router edge specification.
    pub fn router_edge(mut self, spec: RouterEdgeSpec) -> Self {
        self.router_edges.push(spec);
        self
    }

    /// Connects a factory output to a router input.
    ///
    /// Creates a belt from the factory's output to the router's input.
    /// The belt will be created automatically.
    pub fn connect_factory_to_router(
        self,
        factory_idx: usize,
        router_idx: usize,
        connection: RouterConnectionKind,
    ) -> Self {
        self.router_edge(RouterEdgeSpec::node_to_router(
            NodeSpec::Factory(factory_idx),
            router_idx,
            connection,
        ))
    }

    /// Connects a storage output to a router input.
    ///
    /// Creates a belt from the storage's output to the router's input.
    /// The belt will be created automatically.
    pub fn connect_storage_to_router(
        self,
        storage_idx: usize,
        router_idx: usize,
        connection: RouterConnectionKind,
    ) -> Self {
        self.router_edge(RouterEdgeSpec::node_to_router(
            NodeSpec::Storage(storage_idx),
            router_idx,
            connection,
        ))
    }

    /// Connects a router output to a factory input.
    ///
    /// Creates a belt from the router's output to the factory's input.
    /// The belt will be created automatically.
    pub fn connect_router_to_factory(
        self,
        router_idx: usize,
        connection: RouterConnectionKind,
        factory_idx: usize,
    ) -> Self {
        self.router_edge(RouterEdgeSpec::router_to_node(
            router_idx,
            connection,
            NodeSpec::Factory(factory_idx),
        ))
    }

    /// Connects a router output to a storage input.
    ///
    /// Creates a belt from the router's output to the storage's input.
    /// The belt will be created automatically.
    pub fn connect_router_to_storage(
        self,
        router_idx: usize,
        connection: RouterConnectionKind,
        storage_idx: usize,
    ) -> Self {
        self.router_edge(RouterEdgeSpec::router_to_node(
            router_idx,
            connection,
            NodeSpec::Storage(storage_idx),
        ))
    }

    /// Builds the Segment using the mutation API for factories and storages.
    pub fn build(self) -> Segment {
        use crate::logistics::Stack;
        use crate::world::mutation::StorageSpec;

        // Create empty segment to mutate
        let mut segment = Segment::new(
            vec![],
            FactoryArrays::new(),
            RouterArrays::new(),
            vec![],
            vec![],
        );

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
        // (Routers reference belts by index, so we add explicit belts first)

        // Add explicit belts first (routers reference these by index 0..M)
        let explicit_belt_count = self.explicit_belts.len();
        for belt_spec in &self.explicit_belts {
            segment.add_belt(belt_spec.create());
        }

        // Add edges from EdgeSpec (each creates a belt + edge)
        for edge_spec in &self.edges {
            let belt = edge_spec.create_belt();
            let belt_id = BeltId::new(segment.belts().len() as u32, 0);
            let edge = edge_spec.to_edge(belt_id);
            segment.add_edge(belt, edge);
        }

        // Now handle routers (they reference explicit belts by index)

        // Determine how many routers we need
        let router_count = {
            let from_specs = self.routers.len();
            let from_edges = self
                .router_edges
                .iter()
                .map(|e| e.router_idx + 1)
                .max()
                .unwrap_or(0);
            from_specs.max(from_edges)
        };

        // Initialize per-router belt collections
        let mut router_priority_inputs: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];
        let mut router_rr_inputs: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];
        let mut router_priority_outputs: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];
        let mut router_rr_outputs: Vec<Vec<BeltId>> = vec![Vec::new(); router_count];

        // Populate from RouterBuilder specs
        // Router belt indices refer to explicit belts (indices 0..explicit_belt_count)
        for (idx, spec) in self.routers.iter().enumerate() {
            let max_belt = explicit_belt_count;
            let validate_indices = |indices: &[usize], name: &str| {
                for &i in indices {
                    assert!(
                        i < max_belt,
                        "Router {name} belt index {i} out of bounds (max: {max_belt})"
                    );
                }
            };
            validate_indices(&spec.priority_inputs, "priority_input");
            validate_indices(&spec.rr_inputs, "rr_input");
            validate_indices(&spec.priority_outputs, "priority_output");
            validate_indices(&spec.rr_outputs, "rr_output");

            router_priority_inputs[idx].extend(
                spec.priority_inputs
                    .iter()
                    .map(|&i| BeltId::new(i as u32, 0)),
            );
            router_rr_inputs[idx].extend(spec.rr_inputs.iter().map(|&i| BeltId::new(i as u32, 0)));
            router_priority_outputs[idx].extend(
                spec.priority_outputs
                    .iter()
                    .map(|&i| BeltId::new(i as u32, 0)),
            );
            router_rr_outputs[idx]
                .extend(spec.rr_outputs.iter().map(|&i| BeltId::new(i as u32, 0)));
        }

        // Process router edges: create belts, register with routers, and collect endpoints
        let mut router_belt_sources: HashMap<BeltId, GraphNode> = HashMap::new();
        let mut router_belt_destinations: HashMap<BeltId, GraphNode> = HashMap::new();

        for edge_spec in &self.router_edges {
            // Add belt to segment using add_belt (handles belt_sleep_arrays)
            let belt_id = segment.add_belt(edge_spec.create_belt());

            let rid = edge_spec.router_idx;
            assert!(
                rid < router_count,
                "Router edge references router index {rid} but only {router_count} routers exist"
            );

            // Add belt to appropriate router list
            match edge_spec.router_connection {
                RouterConnectionKind::PriorityInput => {
                    router_priority_inputs[rid].push(belt_id);
                }
                RouterConnectionKind::RrInput => {
                    router_rr_inputs[rid].push(belt_id);
                }
                RouterConnectionKind::PriorityOutput => {
                    router_priority_outputs[rid].push(belt_id);
                }
                RouterConnectionKind::RrOutput => {
                    router_rr_outputs[rid].push(belt_id);
                }
            }

            // Record explicit endpoints for this belt AND create partial edges
            // For input connections (node → router): source is the node
            if let Some(from_node) = &edge_spec.from_node {
                let source = match from_node {
                    NodeSpec::Factory(idx) => GraphNode::Factory(FactoryId::new(*idx as u32, 0)),
                    NodeSpec::Storage(idx) => GraphNode::Storage(StorageId::new(*idx as u32, 0)),
                };
                router_belt_sources.insert(belt_id, source);

                // Create partial edge for belt execution (valid source, invalid sink)
                let node_id = match from_node {
                    NodeSpec::Factory(idx) => NodeId::Factory(FactoryId::new(*idx as u32, 0)),
                    NodeSpec::Storage(idx) => NodeId::Storage(StorageId::new(*idx as u32, 0)),
                };
                segment.add_edge_for_existing_belt(Edge::new(
                    belt_id,
                    ConnectionHandle {
                        node: node_id,
                        kind: ConnectionKind::Output, // Valid source
                        index: 0,
                    },
                    ConnectionHandle {
                        node: node_id,                // Dummy - doesn't matter
                        kind: ConnectionKind::Output, // INVALID sink
                        index: 0,
                    },
                ));
            }
            // For output connections (router → node): destination is the node
            if let Some(to_node) = &edge_spec.to_node {
                let dest = match to_node {
                    NodeSpec::Factory(idx) => GraphNode::Factory(FactoryId::new(*idx as u32, 0)),
                    NodeSpec::Storage(idx) => GraphNode::Storage(StorageId::new(*idx as u32, 0)),
                };
                router_belt_destinations.insert(belt_id, dest);

                // Create partial edge for belt execution (invalid source, valid sink)
                let node_id = match to_node {
                    NodeSpec::Factory(idx) => NodeId::Factory(FactoryId::new(*idx as u32, 0)),
                    NodeSpec::Storage(idx) => NodeId::Storage(StorageId::new(*idx as u32, 0)),
                };
                segment.add_edge_for_existing_belt(Edge::new(
                    belt_id,
                    ConnectionHandle {
                        node: node_id,               // Dummy - doesn't matter
                        kind: ConnectionKind::Input, // INVALID source
                        index: 0,
                    },
                    ConnectionHandle {
                        node: node_id,
                        kind: ConnectionKind::Input, // Valid sink
                        index: 0,
                    },
                ));
            }
        }

        // Add routers to segment
        for idx in 0..router_count {
            segment.router_arrays_mut().add(
                std::mem::take(&mut router_priority_inputs[idx]),
                std::mem::take(&mut router_rr_inputs[idx]),
                std::mem::take(&mut router_priority_outputs[idx]),
                std::mem::take(&mut router_rr_outputs[idx]),
            );
        }

        // Set router belt endpoints if any were collected
        if !router_belt_sources.is_empty() || !router_belt_destinations.is_empty() {
            segment.set_router_belt_endpoints(router_belt_sources, router_belt_destinations);
        }

        // Mark execution order dirty to recompute after all modifications
        segment.mark_order_dirty();

        segment
    }
}

#[cfg(test)]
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
    fn factory_builder_to_core_params() {
        let spec = FactoryBuilder::processor(vec![(1, 2), (2, 3)], vec![(3, 1)], 5);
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
            .factory(FactoryBuilder::source(1, 1, 1))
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
            .router(RouterBuilder::splitter(0, vec![1, 2]))
            .build();

        assert_eq!(segment.belts().len(), 3);
        assert_eq!(segment.router_arrays().len(), 1);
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
    fn router_edge_spec_node_to_router() {
        let spec = RouterEdgeSpec::node_to_router(
            NodeSpec::Factory(0),
            1,
            RouterConnectionKind::PriorityInput,
        );
        assert!(spec.from_node.is_some());
        assert!(spec.to_node.is_none());
        assert_eq!(spec.router_idx, 1);
        assert_eq!(spec.router_connection, RouterConnectionKind::PriorityInput);
    }

    #[test]
    fn router_edge_spec_router_to_node() {
        let spec =
            RouterEdgeSpec::router_to_node(0, RouterConnectionKind::RrOutput, NodeSpec::Storage(2));
        assert!(spec.from_node.is_none());
        assert!(spec.to_node.is_some());
        assert_eq!(spec.router_idx, 0);
        assert_eq!(spec.router_connection, RouterConnectionKind::RrOutput);
    }

    #[test]
    fn segment_builder_with_router_edges() {
        // Create a segment using the new router edge methods
        // Factory 0 → Router 0 (priority input) → Factory 1
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 2))
            .connect_factory_to_router(0, 0, RouterConnectionKind::PriorityInput)
            .connect_router_to_factory(0, RouterConnectionKind::RrOutput, 1)
            .build();

        // Should have 1 router and 2 belts (one for each router edge)
        assert_eq!(segment.router_arrays().len(), 1);
        assert_eq!(segment.belts().len(), 2);
        assert_eq!(segment.factory_count(), 2);
    }

    #[test]
    fn segment_builder_mixed_router_and_router_edges() {
        // Use both RouterSpec and router_edge methods together
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 2))
            .storage(100)
            // Explicit belts for RouterSpec
            .standard_belt() // index 0
            .standard_belt() // index 1
            // Router 0 uses explicit belts
            .router(
                RouterBuilder::new()
                    .with_priority_inputs(vec![0])
                    .with_rr_outputs(vec![1]),
            )
            // Router 1 uses router_edge methods
            .connect_factory_to_router(0, 1, RouterConnectionKind::RrInput)
            .connect_router_to_storage(1, RouterConnectionKind::PriorityOutput, 0)
            .build();

        // Should have 2 routers
        assert_eq!(segment.router_arrays().len(), 2);
        // 2 explicit belts + 2 from router edges = 4 belts
        assert_eq!(segment.belts().len(), 4);
    }
}
