//! Builders for constructing test factories, segments, and common patterns.
//!
//! These builders are designed for tests and examples. For production code,
//! use the `World` API to add segments and `World::mutate_segment` to modify
//! segment internals.

use crate::logistics::buffer::{
    BufferFilter, BufferRef, ConnectionBufferArrays, ConnectionBufferId,
};
use crate::logistics::config::{SlotLimitConfig, SlotLimitConfigRegistry};
use crate::logistics::{Belt, RouterArrays, Storage, StorageMode};
use crate::power::PowerNetwork;
use crate::production::FactoryArrays;
use crate::production::factory::{FactoryConfig, Recipe};
use crate::world::World;
use crate::world::graph::{
    GraphConnectionHandle, GraphConnectionKind, GraphEdge, GraphEndpoint, GraphNode,
};
use crate::world::segment::Segment;
use factory_types::{
    BeltDistance, BeltId, BeltSpeed, CompactFluidVolume, FactoryId, FluidNetworkId,
    FluidRequirement, FluidType, ITEM_SIZE, ItemBatch, ItemType, Power, PowerNetworkId,
    PowerNodeId, PowerRole, SegmentId, SlotLimitConfigId, StorageId,
};

// =============================================================================
// FactoryBuilder - Compact Factory Description
// =============================================================================

/// Compact specification for a factory.
/// Converts to `FactoryConfig` with sensible defaults.
#[derive(Debug, Clone)]
pub struct FactoryBuilder {
    /// Items consumed per cycle: `Vec<(item_type, quantity)>`
    pub inputs: Vec<(ItemType, u16)>,
    /// Items produced per cycle: `Vec<(item_type, u32)>`
    pub outputs: Vec<(ItemType, u16)>,
    /// Ticks per production cycle (u16: max 65535 ticks).
    pub cycle_ticks: u16,
    /// Output stack size override. `None` = use global `StackSizeConfig`.
    pub output_stack_size: Option<u16>,
    /// Number of output connections (default: 1 if has outputs, 0 otherwise)
    pub output_connection_count: Option<usize>,
    /// Power node this factory attaches to
    pub power_node_id: Option<PowerNodeId>,
    /// How this factory interacts with the power network
    pub power_role: PowerRole,
    /// Power network ID (normally set by World, but can be set explicitly for tests)
    pub network_id: Option<PowerNetworkId>,
    /// Slot limit config for connection buffers
    pub slot_limit_config_id: Option<SlotLimitConfigId>,
    /// Fluid inputs consumed per cycle
    pub fluid_inputs: Vec<FluidRequirement>,
    /// Fluid outputs produced per cycle
    pub fluid_outputs: Vec<FluidRequirement>,
    /// Research contribution per cycle completion
    pub research_contribution: Option<factory_types::ResearchContribution>,
}

impl FactoryBuilder {
    /// Creates a source factory (no inputs, single output type).
    pub fn source(output_type: ItemType, quantity: u16, cycle_ticks: u16) -> Self {
        Self {
            inputs: vec![],
            outputs: vec![(output_type, quantity)],
            cycle_ticks,
            output_stack_size: None,
            output_connection_count: None,
            power_node_id: None,
            power_role: PowerRole::None,
            network_id: None,
            slot_limit_config_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        }
    }

    /// Creates a processing factory (consumes inputs, produces outputs).
    pub fn processor(
        inputs: Vec<(ItemType, u16)>,
        outputs: Vec<(ItemType, u16)>,
        cycle_ticks: u16,
    ) -> Self {
        Self {
            inputs,
            outputs,
            cycle_ticks,
            output_stack_size: None,
            output_connection_count: None,
            power_node_id: None,
            power_role: PowerRole::None,
            network_id: None,
            slot_limit_config_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        }
    }

    /// Creates a sink factory (consumes inputs, no outputs).
    pub fn sink(inputs: Vec<(ItemType, u16)>, cycle_ticks: u16) -> Self {
        Self {
            inputs,
            outputs: vec![],
            cycle_ticks,
            output_stack_size: None,
            output_connection_count: None,
            power_node_id: None,
            power_role: PowerRole::None,
            network_id: None,
            slot_limit_config_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        }
    }

    /// Adds power consumer requirements to this factory via a power node.
    ///
    /// This is the preferred method for spatial power grids. The factory will
    /// attach to the specified power node and consume energy from whatever
    /// network the node belongs to.
    pub fn with_power_consumer(mut self, node_id: PowerNodeId, power: Power) -> Self {
        self.power_node_id = Some(node_id);
        self.power_role = PowerRole::consumer(power);
        self
    }

    /// Makes this factory a power producer (fuel generator).
    ///
    /// A fuel generator:
    /// - Produces power for the network while mid-cycle
    /// - Typically has input requirements (fuel items)
    /// - Must be attached to a power node
    pub fn with_power_producer(mut self, node_id: PowerNodeId, power: Power) -> Self {
        self.power_node_id = Some(node_id);
        self.power_role = PowerRole::producer(power);
        self
    }

    /// Sets the slot limit config ID for connection buffers.
    pub fn with_slot_limit_config(mut self, config_id: SlotLimitConfigId) -> Self {
        self.slot_limit_config_id = Some(config_id);
        self
    }

    /// Sets output stack size override.
    pub fn with_output_stack_size(mut self, stack_size: u16) -> Self {
        self.output_stack_size = Some(stack_size);
        self
    }

    /// Sets the number of output connections.
    /// Use when a factory needs to output to multiple destinations.
    pub fn with_output_connections(mut self, count: usize) -> Self {
        self.output_connection_count = Some(count);
        self
    }

    /// Explicitly sets the network ID for this factory.
    ///
    /// This is primarily for tests that bypass `World.add_segment()` and run
    /// segments directly. Normal usage should rely on `World.add_segment()` which
    /// automatically sets `network_id` based on the factory's `power_node_id`.
    pub fn with_network_id(mut self, network_id: PowerNetworkId) -> Self {
        self.network_id = Some(network_id);
        self
    }

    /// Adds a fluid input requirement to this factory.
    pub fn with_fluid_input(
        mut self,
        fluid_type: FluidType,
        volume_per_cycle: CompactFluidVolume,
        buffer_capacity: CompactFluidVolume,
        network_id: FluidNetworkId,
    ) -> Self {
        self.fluid_inputs.push(FluidRequirement {
            fluid_type,
            volume_per_cycle,
            buffer_capacity,
            network_id: Some(network_id),
        });
        self
    }

    /// Adds a fluid input requirement without attaching to a network.
    ///
    /// Use this when the buffer will be attached via the node-based API
    /// (`attach_fluid_input_to_node`) after segment construction.
    pub fn with_fluid_input_unattached(
        mut self,
        fluid_type: FluidType,
        volume_per_cycle: CompactFluidVolume,
        buffer_capacity: CompactFluidVolume,
    ) -> Self {
        self.fluid_inputs.push(FluidRequirement {
            fluid_type,
            volume_per_cycle,
            buffer_capacity,
            network_id: None,
        });
        self
    }

    /// Adds a fluid output requirement to this factory.
    pub fn with_fluid_output(
        mut self,
        fluid_type: FluidType,
        volume_per_cycle: CompactFluidVolume,
        buffer_capacity: CompactFluidVolume,
        network_id: FluidNetworkId,
    ) -> Self {
        self.fluid_outputs.push(FluidRequirement {
            fluid_type,
            volume_per_cycle,
            buffer_capacity,
            network_id: Some(network_id),
        });
        self
    }

    /// Adds a fluid output requirement without attaching to a network.
    ///
    /// Use this when the buffer will be attached via the node-based API
    /// (`attach_fluid_output_to_node`) after segment construction.
    pub fn with_fluid_output_unattached(
        mut self,
        fluid_type: FluidType,
        volume_per_cycle: CompactFluidVolume,
        buffer_capacity: CompactFluidVolume,
    ) -> Self {
        self.fluid_outputs.push(FluidRequirement {
            fluid_type,
            volume_per_cycle,
            buffer_capacity,
            network_id: None,
        });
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
            recipe: Some(Recipe::new(input_requirements, output_products)),
            power_role: self.power_role,
            power_node_id: self.power_node_id,
            network_id: self.network_id, // Normally set by World, can be set explicitly for tests
            fluid_inputs: self.fluid_inputs.clone(),
            fluid_outputs: self.fluid_outputs.clone(),
            research_contribution: self.research_contribution,
        }
    }

    /// Adds this factory to a `FactoryArrays` and returns the ID.
    pub fn add_to(
        &self,
        arrays: &mut FactoryArrays,
        slot_limit_config_id: SlotLimitConfigId,
    ) -> FactoryId {
        arrays.add_from_config(self.to_config(), self.cycle_ticks, slot_limit_config_id)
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
                    .map(|&(item_type, _)| BufferFilter::Typed(item_type))
                    .collect(),
            )
        };

        // Use explicit output_connection_count if specified, otherwise use recipe output count
        let num_outputs = self.output_connection_count.unwrap_or(self.outputs.len());

        MutationFactorySpec {
            input_requirements: Some(input_requirements),
            output_products: Some(output_products),
            power_role: self.power_role,
            power_node_id: self.power_node_id,
            network_id: self.network_id,
            ticks_per_cycle: self.cycle_ticks,
            num_inputs: self.inputs.len(),
            num_outputs,
            slot_limit_config_id: self.slot_limit_config_id.unwrap_or(SlotLimitConfigId(0)),
            output_stack_size: self.output_stack_size.map(|s| s as u32),
            input_filters,
            fluid_inputs: self.fluid_inputs.clone(),
            fluid_outputs: self.fluid_outputs.clone(),
            research_contribution: self.research_contribution,
        }
    }

    /// Sets research contribution for this factory.
    pub fn with_research(
        mut self,
        research_type: factory_types::ResearchTypeId,
        amount: u16,
    ) -> Self {
        self.research_contribution = Some(factory_types::ResearchContribution {
            research_type,
            amount,
        });
        self
    }
}

// Re-export RouterPortKind from its canonical location in the router module.
pub use crate::logistics::router::RouterPortKind;

// =============================================================================
// Endpoint - Unified Node Reference for Edges
// =============================================================================

/// Represents one endpoint of an edge (source or destination).
///
/// Unifies factory, storage, and router connections into a single type.
/// For routers, only the port kind (priority/round-robin) is specified;
/// direction (input/output) is derived from context (source = output, destination = input).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    /// Factory connection: (factory_index, port_index).
    Factory(usize, usize),
    /// Storage connection: (storage_index).
    Storage(usize),
    /// Router connection: (router_index, port_kind).
    Router(usize, RouterPortKind),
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

    /// Router with priority port kind.
    pub fn router_priority(idx: usize) -> Self {
        Self::Router(idx, RouterPortKind::Priority)
    }

    /// Router with round-robin port kind.
    pub fn router_rr(idx: usize) -> Self {
        Self::Router(idx, RouterPortKind::RoundRobin)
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
/// Router port direction is derived from position: `from` = output, `to` = input.
#[derive(Debug, Clone)]
pub struct EdgeSpec {
    /// Source endpoint
    pub from: Endpoint,
    /// Destination endpoint
    pub to: Endpoint,
    /// Belt length (default: ITEM_SIZE)
    pub belt_length: BeltDistance,
    /// Belt speed (default: ITEM_SIZE)
    pub belt_speed: BeltSpeed,
}

impl EdgeSpec {
    /// Creates an edge between any two endpoints.
    pub fn new(from: Endpoint, to: Endpoint) -> Self {
        Self {
            from,
            to,
            belt_length: ITEM_SIZE as BeltDistance,
            belt_speed: ITEM_SIZE as BeltSpeed,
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

    /// Creates an edge from any endpoint to a router.
    pub fn to_router(from: Endpoint, router_idx: usize, kind: RouterPortKind) -> Self {
        Self::new(from, Endpoint::Router(router_idx, kind))
    }

    /// Creates an edge from a router to any endpoint.
    pub fn from_router(router_idx: usize, kind: RouterPortKind, to: Endpoint) -> Self {
        Self::new(Endpoint::Router(router_idx, kind), to)
    }

    /// Creates an edge between two routers.
    pub fn router_to_router(
        from_router: usize,
        from_kind: RouterPortKind,
        to_router: usize,
        to_kind: RouterPortKind,
    ) -> Self {
        Self::new(
            Endpoint::Router(from_router, from_kind),
            Endpoint::Router(to_router, to_kind),
        )
    }

    /// Shorthand: factory to router priority input.
    pub fn factory_to_router_pri(factory_idx: usize, router_idx: usize) -> Self {
        Self::to_router(
            Endpoint::factory(factory_idx),
            router_idx,
            RouterPortKind::Priority,
        )
    }

    /// Shorthand: factory to router round-robin input.
    pub fn factory_to_router_rr(factory_idx: usize, router_idx: usize) -> Self {
        Self::to_router(
            Endpoint::factory(factory_idx),
            router_idx,
            RouterPortKind::RoundRobin,
        )
    }

    /// Shorthand: router round-robin output to factory.
    pub fn router_rr_to_factory(router_idx: usize, factory_idx: usize) -> Self {
        Self::from_router(
            router_idx,
            RouterPortKind::RoundRobin,
            Endpoint::factory(factory_idx),
        )
    }

    /// Shorthand: router priority output to factory.
    pub fn router_pri_to_factory(router_idx: usize, factory_idx: usize) -> Self {
        Self::from_router(
            router_idx,
            RouterPortKind::Priority,
            Endpoint::factory(factory_idx),
        )
    }

    /// Sets belt dimensions.
    pub fn with_belt(mut self, length: BeltDistance, speed: BeltSpeed) -> Self {
        self.belt_length = length;
        self.belt_speed = speed;
        self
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
    pub length: BeltDistance,
    pub speed: BeltSpeed,
}

impl Default for BeltSpec {
    fn default() -> Self {
        Self {
            length: ITEM_SIZE as BeltDistance,
            speed: ITEM_SIZE as BeltSpeed,
        }
    }
}

impl BeltSpec {
    /// Creates a belt with the given length and speed.
    pub fn new(length: BeltDistance, speed: BeltSpeed) -> Self {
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
    segment: Option<SegmentId>,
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
    pub fn with_id(mut self, segment: SegmentId) -> Self {
        self.segment = Some(segment);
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
    pub fn storage(mut self, capacity: u32, config_id: SlotLimitConfigId) -> Self {
        self.storages.push(Storage::new(capacity, config_id));
        self
    }

    /// Adds a storage with the given capacity and extraction mode.
    pub fn storage_with_mode(
        mut self,
        capacity: u32,
        config_id: SlotLimitConfigId,
        mode: StorageMode,
    ) -> Self {
        let mut storage = Storage::new(capacity, config_id);
        storage.set_mode(mode);
        self.storages.push(storage);
        self
    }

    /// Adds a storage pre-populated with items.
    pub fn storage_with_items(
        mut self,
        config_id: SlotLimitConfigId,
        item_type: ItemType,
        quantity: u16,
    ) -> Self {
        use crate::logistics::Stack;
        self.storages.push(Storage::with_contents(
            1000, // default capacity
            config_id,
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
            RouterPortKind::Priority,
        ));
        for dest in dests {
            self = self.edge(EdgeSpec::from_router(
                router_idx,
                RouterPortKind::RoundRobin,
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
            self = self.edge(EdgeSpec::to_router(
                source,
                router_idx,
                RouterPortKind::RoundRobin,
            ));
        }
        self = self.edge(EdgeSpec::from_router(
            router_idx,
            RouterPortKind::Priority,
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
            self = self.edge(EdgeSpec::to_router(
                source,
                router_idx,
                RouterPortKind::RoundRobin,
            ));
        }
        for dest in dests {
            self = self.edge(EdgeSpec::from_router(
                router_idx,
                RouterPortKind::RoundRobin,
                dest,
            ));
        }
        self
    }

    /// Builds the Segment using the mutation API for all entities.
    ///
    /// Uses an internal unlimited registry for commit validation. If you need
    /// a specific registry (e.g., from a `World`), use [`build_with_registry`].
    pub fn build(self) -> Segment {
        let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
        self.build_with_registry(&registry)
    }

    /// Builds the Segment using the provided registry for commit validation.
    pub fn build_with_registry(self, registry: &SlotLimitConfigRegistry) -> Segment {
        use crate::logistics::Stack;
        use crate::world::mutation::{
            BeltEndpointRef, ConnectionTarget, PendingEdgeSpec, PendingRouterId, RouterRef,
            RouterSpec, StorageSpec,
        };

        // RouterBuilder is no longer supported - use EdgeSpec with router endpoints.
        if !self.routers.is_empty() {
            panic!(
                "RouterBuilder is no longer supported. \
                 Use EdgeSpec with Endpoint::Router and high-level patterns like splitter()/merger()."
            );
        }

        // Create empty segment to mutate
        let mut segment = match self.segment {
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

        // Use a single mutation batch for all entities
        let mut mutation = segment.begin_mutation();

        // Add factories
        let pending_factories: Vec<_> = self
            .factories
            .iter()
            .map(|f| mutation.add_factory(f.to_mutation_spec()))
            .collect();

        // Add storages
        let pending_storages: Vec<_> = self
            .storages
            .iter()
            .map(|storage| {
                let contents: Vec<Stack> = storage.slots().iter().flatten().cloned().collect();
                let mut spec = StorageSpec::with_contents(
                    storage.capacity(),
                    storage.slot_limit_config_id(),
                    contents,
                );
                spec.output_stack_size = storage.output_stack_size_override().map(|s| s as u32);
                mutation.add_storage(spec)
            })
            .collect();

        // Count router ports from edges to build RouterSpec
        #[derive(Default)]
        struct RouterPortCounts {
            priority_inputs: usize,
            rr_inputs: usize,
            priority_outputs: usize,
            rr_outputs: usize,
        }

        let mut router_ports: std::collections::HashMap<usize, RouterPortCounts> =
            std::collections::HashMap::new();

        for edge_spec in &self.edges {
            // from = source = router output port
            if let Endpoint::Router(rid, kind) = edge_spec.from {
                let counts = router_ports.entry(rid).or_default();
                match kind {
                    RouterPortKind::Priority => counts.priority_outputs += 1,
                    RouterPortKind::RoundRobin => counts.rr_outputs += 1,
                }
            }
            // to = destination = router input port
            if let Endpoint::Router(rid, kind) = edge_spec.to {
                let counts = router_ports.entry(rid).or_default();
                match kind {
                    RouterPortKind::Priority => counts.priority_inputs += 1,
                    RouterPortKind::RoundRobin => counts.rr_inputs += 1,
                }
            }
        }

        // Add routers (before edges, so edges can reference pre-allocated port buffers)
        let router_count = self
            .edges
            .iter()
            .flat_map(|e| [e.from.router_idx(), e.to.router_idx()])
            .flatten()
            .map(|idx| idx + 1)
            .max()
            .unwrap_or(0);

        for idx in 0..router_count {
            let counts = router_ports.remove(&idx).unwrap_or_default();
            mutation.add_router(RouterSpec {
                priority_input_count: counts.priority_inputs,
                rr_input_count: counts.rr_inputs,
                priority_output_count: counts.priority_outputs,
                rr_output_count: counts.rr_outputs,
            });
        }

        // Helper to convert EdgeSpec endpoint to BeltEndpointRef
        let make_endpoint = |endpoint: &Endpoint,
                             pending_factories: &[crate::world::mutation::PendingFactoryId],
                             pending_storages: &[crate::world::mutation::PendingStorageId]|
         -> BeltEndpointRef {
            match *endpoint {
                Endpoint::Factory(idx, port) => {
                    BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                        node: crate::world::mutation::BufferedNodeRef::PendingFactory(
                            pending_factories[idx],
                        ),
                        index: port,
                    })
                }
                Endpoint::Storage(idx) => BeltEndpointRef::Connected(ConnectionTarget::Buffered {
                    node: crate::world::mutation::BufferedNodeRef::PendingStorage(
                        pending_storages[idx],
                    ),
                    index: 0,
                }),
                Endpoint::Router(rid, kind) => {
                    BeltEndpointRef::Connected(ConnectionTarget::Router {
                        router: RouterRef::Pending(PendingRouterId(rid)),
                        kind,
                    })
                }
            }
        };

        // Add all edges uniformly (no special-casing for routers)
        for edge_spec in &self.edges {
            let from_endpoint =
                make_endpoint(&edge_spec.from, &pending_factories, &pending_storages);
            let to_endpoint = make_endpoint(&edge_spec.to, &pending_factories, &pending_storages);

            mutation.add_edge(PendingEdgeSpec {
                from: from_endpoint,
                to: to_endpoint,
                belt_length: edge_spec.belt_length,
                belt_speed: edge_spec.belt_speed,
            });
        }

        // Add explicit (dangling) belts
        for belt_spec in &self.explicit_belts {
            mutation.add_edge(PendingEdgeSpec {
                from: BeltEndpointRef::Dangling,
                to: BeltEndpointRef::Dangling,
                belt_length: belt_spec.length,
                belt_speed: belt_spec.speed,
            });
        }

        // Commit all entities atomically
        mutation
            .commit_with_registry(registry)
            .expect("SegmentBuilder mutation should not fail");

        segment
    }

    /// Builds the Segment and auto-resolves `network_id` for factories based on their `power_node_id`.
    ///
    /// This is a convenience method for tests that run segments directly without using
    /// `World::add_segment()`. It performs the same network_id resolution that World does
    /// when inserting segments.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut world = World::new();
    /// let power_node = world.add_power_node();
    ///
    /// // Without build_with_world: must manually add .with_network_id(network_id)
    /// // With build_with_world: network_id is resolved automatically
    /// let segment = SegmentBuilder::new()
    ///     .factory(FactoryBuilder::source(1, 1, 5)
    ///         .with_power_consumer(power_node, 100))
    ///     .storage(1000)
    ///     .connect_factory_to_storage(0, 0)
    ///     .build_with_world(&world);
    /// ```
    pub fn build_with_world(self, world: &World) -> Segment {
        let mut segment = self.build_with_registry(world.slot_limit_registry());

        // Resolve network_id for factories with power_node_id set
        for idx in 0..segment.factory_count() {
            let factory_id = FactoryId::new(idx as u32, 0);
            if let Some(config) = segment.factory_arrays().config(factory_id)
                && let Some(power_node_id) = config.power_node_id
                && config.network_id.is_none()
                && let Some(network_id) = world.network_for_node(power_node_id)
            {
                segment
                    .factory_arrays_mut()
                    .set_factory_network(factory_id, Some(network_id));
            }
        }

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

/// Default config ID used by test helper functions.
/// Tests that need specific configs should use `FactoryBuilder` instead.
const TEST_CONFIG_ID: SlotLimitConfigId = SlotLimitConfigId(0);

/// Creates a source factory (no inputs, produces items).
pub fn source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: output_type,
                    quantity,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a sink factory (consumes items, no outputs).
pub fn sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: input_type,
                    quantity,
                }],
                vec![],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a processing factory (1 input type -> 1 output type).
pub fn processor_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    input_qty: u16,
    output_type: ItemType,
    output_qty: u16,
    cycle_ticks: u16,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: input_type,
                    quantity: input_qty,
                }],
                vec![ItemBatch {
                    item_type: output_type,
                    quantity: output_qty,
                }],
            )),
            power_role: PowerRole::None,
            power_node_id: None,
            network_id: None,
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a powered source factory.
pub fn powered_source_factory(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
    power: Power,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: output_type,
                    quantity,
                }],
            )),
            power_role: PowerRole::consumer(power),
            power_node_id: None,
            network_id: Some(network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a powered sink factory (consumes items, no outputs).
pub fn powered_sink_factory(
    arrays: &mut FactoryArrays,
    input_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
    power: Power,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: input_type,
                    quantity,
                }],
                vec![],
            )),
            power_role: PowerRole::consumer(power),
            power_node_id: None,
            network_id: Some(network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a source factory with two outputs (for splitting to two processors).
///
/// Useful for testing production chains where a single source feeds multiple processors.
pub fn source_factory_dual_output(
    arrays: &mut FactoryArrays,
    output_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
    power: Power,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![],
                vec![ItemBatch {
                    item_type: output_type,
                    quantity,
                }],
            )),
            power_role: PowerRole::consumer(power),
            power_node_id: None,
            network_id: Some(network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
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
    cycle_ticks: u16,
    power: Power,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![
                    ItemBatch {
                        item_type: input1_type,
                        quantity: 1,
                    },
                    ItemBatch {
                        item_type: input2_type,
                        quantity: 1,
                    },
                ],
                vec![ItemBatch {
                    item_type: output_type,
                    quantity: 1,
                }],
            )),
            power_role: PowerRole::consumer(power),
            power_node_id: None,
            network_id: Some(network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

/// Creates a fuel generator factory that consumes fuel and produces power.
///
/// A fuel generator:
/// - Consumes `quantity` items of `fuel_type` per cycle
/// - Produces `power` J/tick for the network while mid-cycle
/// - Has NO item outputs (just produces power)
pub fn fuel_generator(
    arrays: &mut FactoryArrays,
    fuel_type: ItemType,
    quantity: u16,
    cycle_ticks: u16,
    power: Power,
    network_id: PowerNetworkId,
) -> FactoryId {
    arrays.add_from_config(
        FactoryConfig {
            recipe: Some(Recipe::new(
                vec![ItemBatch {
                    item_type: fuel_type,
                    quantity,
                }],
                vec![], // No item outputs - just power
            )),
            power_role: PowerRole::producer(power),
            power_node_id: None,
            network_id: Some(network_id),
            fluid_inputs: Vec::new(),
            fluid_outputs: Vec::new(),
            research_contribution: None,
        },
        cycle_ticks,
        TEST_CONFIG_ID,
    )
}

// -----------------------------------------------------------------------------
// Power Network Helpers
// -----------------------------------------------------------------------------

/// Creates a power network with sufficient capacity for the specified number of factories.
///
/// Adds 25% headroom to the required power.
pub fn create_power_network(power_per_factory: Power, num_factories: usize) -> PowerNetwork {
    let mut network = PowerNetwork::new();
    let required = power_per_factory * num_factories as u64;
    let with_headroom = required + required / 4; // 25% headroom
    network.add_passive_generator(with_headroom);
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
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
                GraphConnectionKind::Output,
                0,
            ),
            dummy_buffer_ref(0), // Factory output buffer
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(storage_id),
                GraphConnectionKind::Input,
                0,
            ),
            BufferRef::Storage(storage_id), // Storage is its own sink
        ),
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
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Storage(storage_id),
                GraphConnectionKind::Output,
                0,
            ),
            BufferRef::Storage(storage_id), // Storage is its own source
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(factory_idx as u32, 0)),
                GraphConnectionKind::Input,
                input_idx,
            ),
            dummy_buffer_ref(0), // Factory input buffer
        ),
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
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(from_factory as u32, 0)),
                GraphConnectionKind::Output,
                from_output,
            ),
            dummy_buffer_ref(0), // Factory output buffer
        ),
        GraphEndpoint::new(
            GraphConnectionHandle::new(
                GraphNode::Factory(FactoryId::new(to_factory as u32, 0)),
                GraphConnectionKind::Input,
                to_input,
            ),
            dummy_buffer_ref(1), // Factory input buffer
        ),
    )
}

/// Creates a standard belt (ITEM_SIZE length and speed).
pub fn standard_belt() -> Belt {
    Belt::new(ITEM_SIZE as BeltDistance, ITEM_SIZE as BeltSpeed)
}

/// Long belt for router and multi-hop tests (10x ITEM_SIZE length).
///
/// Items take 10 ticks to traverse at standard speed.
pub fn long_belt() -> Belt {
    Belt::new(ITEM_SIZE as BeltDistance * 10, ITEM_SIZE as BeltSpeed)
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
    let buffer_config = SlotLimitConfig::unlimited();
    let mut pool = ConnectionBufferArrays::new();

    // First pass: collect recipe info for each factory (to avoid borrow issues)
    let factory_info: Vec<_> = (0..factory_arrays.len())
        .map(|idx| {
            let fid = FactoryId::new(idx as u32, 0);
            factory_arrays
                .config(fid)
                .map(|config| {
                    let inputs: Vec<ItemType> = config.recipe.as_ref().map_or(vec![], |r| {
                        r.input_requirements.iter().map(|b| b.item_type).collect()
                    });
                    let outputs: Vec<ItemType> = config.recipe.as_ref().map_or(vec![], |r| {
                        r.output_products.iter().map(|b| b.item_type).collect()
                    });
                    (fid, inputs, outputs)
                })
                .unwrap_or((fid, vec![], vec![]))
        })
        .collect();

    // Second pass: allocate pool buffers and set IDs
    for (fid, inputs, outputs) in factory_info {
        if !outputs.is_empty() {
            let output_buffer_ids: Vec<_> = outputs
                .iter()
                .map(|&item_type| {
                    pool.allocate_output_item(
                        TEST_CONFIG_ID,
                        &buffer_config,
                        Some(1),
                        BufferFilter::Typed(item_type),
                    )
                })
                .collect();
            factory_arrays.set_output_buffer_ids(fid, &output_buffer_ids);
        }

        if !inputs.is_empty() {
            let input_buffer_ids: Vec<_> = inputs
                .iter()
                .map(|&item_type| {
                    pool.allocate_input_item(
                        TEST_CONFIG_ID,
                        &buffer_config,
                        BufferFilter::Typed(item_type),
                    )
                })
                .collect();
            factory_arrays.set_input_buffer_ids(fid, &input_buffer_ids);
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
    cycle_ticks: u16,
    storage_capacity: u32,
    config_id: SlotLimitConfigId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    source_factory(&mut factory_arrays, output_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, config_id);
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
    cycle_ticks: u16,
    storage_capacity: u32,
    config_id: SlotLimitConfigId,
) -> Segment {
    let mut factory_arrays = FactoryArrays::new();
    sink_factory(&mut factory_arrays, input_type, 1, cycle_ticks);

    let belt = standard_belt();
    let storage = Storage::new(storage_capacity, config_id);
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
pub fn chain_segment(
    raw_type: ItemType,
    product_type: ItemType,
    cycle_ticks: u16,
    config_id: SlotLimitConfigId,
) -> Segment {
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
    let storage = Storage::new(100, config_id);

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
mod tests {
    use super::*;
    use crate::utils::TombstonedArrays;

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

        assert_eq!(config.input_requirements().len(), 2);
        assert_eq!(config.output_products().len(), 1);
        assert_eq!(config.power_role, PowerRole::None);
        assert!(config.network_id.is_none());
    }

    #[test]
    fn segment_builder_basic() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .storage(100, cfg)
            .connect_factory_to_storage(0, 0)
            .build();

        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.storages().len(), 1);
        assert_eq!(segment.belts().len(), 1);
    }

    #[test]
    fn segment_builder_populates_factory_buffer_ids() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        // Create a chain: Source Factory 0 -> Processor Factory 1 -> Storage
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 5)) // Factory 0: produces item type 1
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 5)) // Factory 1
            .storage(100, cfg)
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
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        // Create a splitter: Storage 0 -> Router 0 -> (Storage 1, Storage 2)
        let segment = SegmentBuilder::new()
            .storage(100, cfg) // Storage 0: source
            .storage(100, cfg) // Storage 1: destination 1
            .storage(100, cfg) // Storage 2: destination 2
            .splitter(
                Endpoint::storage(0),
                0,
                [Endpoint::storage(1), Endpoint::storage(2)],
            )
            .build();

        // 3 belts (one for each connection) and 1 router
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
    fn segment_builder_with_router_edges() {
        // Create a segment using the new EdgeSpec API
        // Factory 0 → Router 0 (priority input) → Factory 1
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::processor(vec![(1, 1)], vec![(2, 1)], 2))
            .edge(EdgeSpec::to_router(
                Endpoint::factory(0),
                0,
                RouterPortKind::Priority,
            ))
            .edge(EdgeSpec::from_router(
                0,
                RouterPortKind::RoundRobin,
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
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        // Create a chain of 2 routers using EdgeSpec
        // Factory 0 -> Router 0 -> Storage 0
        // Factory 1 -> Router 1 -> Storage 1
        let segment = SegmentBuilder::new()
            .factory(FactoryBuilder::source(1, 1, 1))
            .factory(FactoryBuilder::source(2, 1, 1))
            .storage(100, cfg)
            .storage(100, cfg)
            // Router 0: Factory 0 -> Storage 0
            .splitter(Endpoint::factory(0), 0, [Endpoint::storage(0)])
            // Router 1: Factory 1 -> Storage 1
            .merger([Endpoint::factory(1)], 1, Endpoint::storage(1))
            .build();

        // Should have 2 routers and 4 belts (2 per router)
        assert_eq!(segment.router_arrays().len(), 2);
        assert_eq!(segment.belts().len(), 4);
    }

    #[test]
    fn segment_builder_router_to_router() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        // Create a chain: Storage 0 -> Router 0 -> Router 1 -> Storage 1
        // This tests the router-to-router connection capability
        let segment = SegmentBuilder::new()
            .storage_with_items(cfg, 1, 10) // Storage 0: source with 10 items
            .storage(100, cfg) // Storage 1: destination
            // Router 0: receives from storage, outputs to router 1
            .edge(EdgeSpec::to_router(
                Endpoint::storage(0),
                0,
                RouterPortKind::Priority,
            ))
            .edge(EdgeSpec::router_to_router(
                0,
                RouterPortKind::RoundRobin,
                1,
                RouterPortKind::Priority,
            ))
            // Router 1: receives from router 0, outputs to storage
            .edge(EdgeSpec::from_router(
                1,
                RouterPortKind::RoundRobin,
                Endpoint::storage(1),
            ))
            .build();

        // Should have 2 routers and 3 belts
        assert_eq!(segment.router_arrays().len(), 2);
        assert_eq!(segment.belts().len(), 3);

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
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let segment = source_to_storage_segment(1, 5, 100, cfg);
        assert_eq!(segment.factory_count(), 1);
        assert_eq!(segment.belts().len(), 1);
        assert_eq!(segment.storages().len(), 1);
    }

    #[test]
    fn chain_segment_builds() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let segment = chain_segment(1, 2, 5, cfg);
        assert_eq!(segment.factory_count(), 2);
        assert_eq!(segment.belts().len(), 2);
        assert_eq!(segment.storages().len(), 1);
    }
}
