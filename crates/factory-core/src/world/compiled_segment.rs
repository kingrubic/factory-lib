//! Compiled segment execution logic.
//!
//! This module contains the `impl Segment` methods for compilation,
//! validation, and compiled-mode execution (mega-factory mode).
//!
//! # Compiled Execution
//!
//! When a segment is compiled, only source and destination nodes execute:
//! - Source nodes: run production, consume external inputs, internal outputs absorbed
//! - Dest nodes: run production, emit external outputs, internal inputs provided
//! - Intermediate factories: skipped (power accounted in network consumption)
//!
//! # Related Modules
//!
//! - [`execution::compiled`](crate::execution) - State types (CompiledSegmentState, InterruptionReason)
//! - [`world::validation`](super::validation) - Flow graph analysis and throughput validation
//! - [`world::segment`](super::segment) - Core Segment struct and interpreted execution

use crate::power::{POWER_SCALE, PowerConsumerId, PowerNetwork, PowerNetworkId};
use crate::production::FactoryId;
use factory_types::Energy;
use std::collections::HashSet;

use super::graph::GraphNode;
use super::segment::{NodeId, Segment};

impl Segment {
    // =========================================================================
    // Validation
    // =========================================================================

    /// Validates this segment for compilation.
    ///
    /// A segment is valid for compilation if:
    /// 1. It has at least one source node AND at least one dest node (not cycle-only)
    /// 2. All factories have sufficient input/output connections
    /// 3. All belt speeds can handle required throughput
    /// 4. Upstream production can satisfy downstream consumption
    pub fn validate(&self) -> crate::world::validation::ValidationResult {
        use crate::world::validation::{FlowGraph, ValidationError, ValidationResult};

        let mut result = ValidationResult::new();

        // Build the flow graph
        let flow_graph = FlowGraph::build(self);

        // Detect source and dest nodes
        result.source_nodes = flow_graph.source_nodes();
        result.dest_nodes = flow_graph.dest_nodes();

        // Validate not cycle-only
        if result.source_nodes.is_empty() {
            result.errors.push(ValidationError::NoSourceNodes {
                cycle_sccs: flow_graph.compute_cycle_sccs(),
            });
        }
        if result.dest_nodes.is_empty() {
            result.errors.push(ValidationError::NoDestNodes {
                cycle_sccs: flow_graph.compute_cycle_sccs(),
            });
        }

        // Throughput validation
        result
            .errors
            .extend(crate::world::validation::validate_throughput(&flow_graph));

        result.is_valid = result.errors.is_empty();
        result
    }

    // =========================================================================
    // Compilation Lifecycle
    // =========================================================================

    /// Returns true if this segment is currently compiled (in mega-factory mode).
    pub fn is_compiled(&self) -> bool {
        self.compiled_state.is_some()
    }

    /// Returns the compiled state, if any.
    pub fn compiled_state(&self) -> Option<&crate::execution::CompiledSegmentState> {
        self.compiled_state.as_ref()
    }

    /// Compiles this segment into compiled execution mode.
    ///
    /// This validates the segment first and returns an error if validation fails.
    /// When compiled, only source and destination nodes execute:
    /// - Source nodes run normally but their internal outputs are ignored
    /// - Dest nodes run normally but their internal input requirements are waived
    /// - Everything in between (belts, routers, intermediate factories) is skipped
    ///
    /// Additionally, entry and exit zone layers are executed:
    /// - Entry zone: layers before first factory (feed source factories)
    /// - Exit zone: layers after last factory (drain to storage)
    ///
    /// # Arguments
    /// - `mode`: Compilation mode (Soft or Hard) for interruption handling
    ///
    /// # Returns
    /// - `Ok(())` if compilation succeeded
    /// - `Err(ValidationResult)` if validation failed
    pub fn compile(
        &mut self,
        mode: crate::execution::CompilationMode,
    ) -> Result<(), crate::world::validation::ValidationResult> {
        // Recompute execution order if topology changed (batch_schedule must be fresh)
        if self.order_dirty {
            self.recompute_execution_order();
        }

        // Validate first
        let validation = self.validate();
        if !validation.is_valid {
            return Err(validation);
        }

        // Collect unique network IDs from all factories
        let mut network_ids: HashSet<PowerNetworkId> = HashSet::new();
        for i in 0..self.factory_arrays.len() {
            if let Some(config) = self.factory_arrays.config(FactoryId::new(i as u32, 0))
                && let Some(network_id) = config.network_id
            {
                network_ids.insert(network_id);
            }
        }

        // Compiled segments require all factories on same network
        if network_ids.len() > 1 {
            // Create a validation result with an error
            let mut invalid_result = validation.clone();
            invalid_result.is_valid = false;
            invalid_result.errors.push(
                crate::world::validation::ValidationError::MultipleNetworksInCompiledSegment {
                    network_ids: network_ids.iter().copied().collect(),
                },
            );
            return Err(invalid_result);
        }

        // Get the single network ID (if any)
        let network_id = network_ids.into_iter().next();

        // Compute exit factories (factories with no downstream factories)
        let exit_factory_ids = self.compute_exit_factories();

        // Validate that exit factories are ready (either mid-cycle or have inputs)
        // This prevents compiled mode from "creating items from nothing"
        let unready_factories = self.check_exit_factories_ready(&exit_factory_ids);
        if !unready_factories.is_empty() {
            let mut invalid_result = validation.clone();
            invalid_result.is_valid = false;
            for (factory, missing_inputs) in unready_factories {
                invalid_result.errors.push(
                    crate::world::validation::ValidationError::ExitFactoryNotReady {
                        factory,
                        missing_inputs,
                    },
                );
            }
            return Err(invalid_result);
        }

        // Compute zone boundaries
        let (entry_zone_end, exit_zone_start) = self.compute_zone_boundaries();

        // Create compiled state with source and dest nodes from validation
        let compiled = crate::execution::CompiledSegmentState::new(
            mode,
            validation.source_nodes,
            validation.dest_nodes,
            network_id,
            exit_factory_ids,
            entry_zone_end,
            exit_zone_start,
        );

        self.compiled_state = Some(compiled);
        Ok(())
    }

    /// Checks if exit factories are ready for compilation.
    ///
    /// An exit factory is ready if ANY of:
    /// - It's mid-cycle (`remaining_ticks_in_cycle > 0`), OR
    /// - It was active this tick (`last_computed_tick == current_tick`), OR
    /// - All input requirements are satisfied (aggregated by item type)
    ///
    /// The `last_computed_tick` check is critical because factories consume inputs
    /// immediately when starting a cycle, so `buffered_item_count()` is unreliable
    /// for actively producing factories.
    ///
    /// Uses the same per-item-type aggregation as `can_start_cycle`: requirements
    /// for the same item type are summed, and available items are counted from
    /// connections whose `current_item_type()` matches.
    ///
    /// Returns a list of (factory_id, missing_inputs) for factories that aren't ready.
    /// `missing_inputs` is a vec of (item_type, needed, available).
    #[allow(clippy::type_complexity)]
    fn check_exit_factories_ready(
        &self,
        exit_factory_ids: &[FactoryId],
    ) -> Vec<(FactoryId, Vec<(factory_types::ItemType, u32, u32)>)> {
        use factory_types::ItemType;
        use std::collections::HashMap;

        let mut unready = Vec::new();

        for &fid in exit_factory_ids {
            // If mid-cycle, the factory is ready (will complete current cycle)
            if self.factory_arrays.remaining_ticks_in_cycle(fid) > 0 {
                continue;
            }

            // If factory was active this tick (and we've run at least one tick),
            // it's in the production flow. This handles the case where a factory
            // just completed a cycle and consumed its inputs for the next cycle.
            // We require current_tick > 0 to avoid accepting factories at tick 0
            // where last_computed_tick == 0 is just the initial value.
            let current_tick = self.current_tick;
            if current_tick > 0 && self.factory_arrays.last_computed_tick(fid) == current_tick {
                continue;
            }

            // At this point remaining == 0 and factory wasn't just computed.
            // Check if inputs are available to start a new cycle.

            let Some(config) = self.factory_arrays.config(fid) else {
                continue;
            };

            // Aggregate requirements by item type (same logic as can_start_cycle)
            let mut required_by_type: HashMap<ItemType, u32> = HashMap::new();
            for req in &config.input_requirements {
                *required_by_type.entry(req.item_type).or_insert(0) += req.quantity;
            }

            // Check available items by type (filtering by current_item_type)
            let input_ids = self.factory_arrays.input_buffer_ids(fid);
            let mut missing_inputs: Vec<(ItemType, u32, u32)> = Vec::new();

            for (&item_type, &needed) in &required_by_type {
                let available: u32 = input_ids
                    .iter()
                    .filter_map(|&id| self.connection_buffers.get(id))
                    .filter_map(|buf| buf.as_input_item())
                    .filter(|c| c.current_item_type() == Some(item_type))
                    .map(|c| c.buffered_item_count() as u32)
                    .sum();

                if available < needed {
                    missing_inputs.push((item_type, needed, available));
                }
            }

            if !missing_inputs.is_empty() {
                unready.push((fid, missing_inputs));
            }
        }

        unready
    }

    /// Computes factories that have no downstream factories.
    ///
    /// These are "exit factories" - the last layer of factories that produce
    /// items destined for non-factory nodes (storage, station slots, etc.).
    fn compute_exit_factories(&self) -> Vec<FactoryId> {
        let factory_set: HashSet<NodeId> = (0..self.factory_arrays.len())
            .map(|i| NodeId::Factory(FactoryId::new(i as u32, 0)))
            .collect();

        (0..self.factory_arrays.len())
            .map(|i| FactoryId::new(i as u32, 0))
            .filter(|&fid| {
                // A factory is an exit factory if all its downstream edges go to non-factories
                // (or if it has no downstream edges at all)
                let factory_node = crate::world::graph::GraphNode::Factory(fid);
                self.graph_edges()
                    .iter()
                    .filter(|e| e.from.node == factory_node)
                    .all(|e| !factory_set.contains(&e.to.node.to_node_id()))
            })
            .collect()
    }

    /// Finds first and last factory layers in the batch schedule.
    ///
    /// Returns (entry_zone_end, exit_zone_start) where:
    /// - Entry zone = layers [0, entry_zone_end)
    /// - Exit zone = layers [exit_zone_start, num_layers)
    fn compute_zone_boundaries(&self) -> (usize, usize) {
        use crate::execution::{BatchStep, ExecutionStep};

        let num_layers = self.batch_schedule().layers.len();
        let mut first_factory_layer = num_layers;
        let mut last_factory_layer = 0;
        let mut found_factory = false;

        for (layer_idx, layer) in self.batch_schedule().layers.iter().enumerate() {
            // Check if this layer contains any factories
            let has_factory = !layer.factory_batches.is_empty()
                || layer.steps.iter().any(|s| {
                    matches!(
                        s,
                        BatchStep::FactoryBatch(_)
                            | BatchStep::Scalar(ExecutionStep::Node(GraphNode::Factory(_)))
                    )
                });

            if has_factory {
                first_factory_layer = first_factory_layer.min(layer_idx);
                last_factory_layer = last_factory_layer.max(layer_idx);
                found_factory = true;
            }
        }

        let entry_zone_end = first_factory_layer;
        let exit_zone_start = if found_factory && last_factory_layer + 1 < num_layers {
            last_factory_layer + 1
        } else {
            num_layers
        };

        (entry_zone_end, exit_zone_start)
    }

    /// Decompiles this segment back to interpreted execution mode.
    ///
    /// This clears the compiled state and resumes normal per-component execution.
    pub fn decompile(&mut self) {
        self.compiled_state = None;
    }

    // =========================================================================
    // Compiled Execution
    // =========================================================================

    /// Compiled execution mode with zone-based processing.
    ///
    /// In compiled mode, the segment is partitioned into zones:
    /// 1. **Entry Zone**: Layers before first factory (feed source factories)
    /// 2. **Source Factories**: Consume from entry zone, outputs absorbed
    /// 3. **Exit Factories**: Inputs assumed available, emit outputs
    /// 4. **Exit Zone**: Layers after last factory (drain to storage)
    ///
    /// Intermediate factories don't execute (their power is accounted in network consumption
    /// and throughput is validated at compile time).
    ///
    /// Uses batch execution for cache-efficient SoA access.
    ///
    /// The `networks` parameter allows power-generating factories in entry/exit zones
    /// to report online/offline transitions atomically.
    pub(super) fn run_compiled(&mut self, networks: &[&PowerNetwork]) {
        let _phase = tracing::trace_span!("run_compiled").entered();
        // Check network satisfaction - if 0, segment makes no progress
        // Wake will come via NetworkPowerRestored event when satisfaction > 0
        let satisfaction = self.compiled_satisfaction();
        if satisfaction == 0 {
            return;
        }
        let power_delivered = self.compiled_power_delivered();

        // Must have compiled state
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        // Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);
        let current_tick = self.current_tick;

        // === 0. Collect due components at tick start (like interpreted mode) ===
        // Work set is fixed at tick start - wakes scheduled during this tick run next tick.
        // This ensures compiled and interpreted modes have identical timing.
        let due_factories = self.process_factory_timed_wakes();
        let due_belts = self.process_belt_timed_wakes();
        let due_routers = self.process_router_timed_wakes();
        let due_factory_set: std::collections::HashSet<FactoryId> =
            due_factories.into_iter().collect();
        let due_belt_set: std::collections::HashSet<crate::logistics::BeltId> =
            due_belts.into_iter().collect();
        let due_router_set: std::collections::HashSet<crate::logistics::RouterId> =
            due_routers.into_iter().collect();

        // === 1. Run Entry Zone Layers ===
        // These layers feed source factories from external inputs
        // Force-wake entry zone components (external interface)
        {
            let _entry_span = tracing::trace_span!("entry_zone").entered();
            for layer_idx in 0..compiled.entry_zone_end {
                self.wake_layer_components(layer_idx);
                // In compiled mode, entry zone components are forced to run
                let (zone_factories, zone_belts, zone_routers) =
                    self.collect_layer_components(layer_idx);
                self.execute_layer(
                    layer_idx,
                    current_tick,
                    networks,
                    &zone_factories,
                    &zone_belts,
                    &zone_routers,
                );
            }
        }

        // === 2. Run Source Factories ===
        // Source factories have no inputs, but emit outputs to feed exit factories
        let mut source_emitted: Vec<FactoryId> = Vec::new();
        if !compiled.source_factory_ids.is_empty() {
            let _source_span = tracing::trace_span!("source_factories").entered();
            let classified = self.factory_arrays.classify_compiled_batch(
                &compiled.source_factory_ids,
                current_tick,
                satisfaction,
                power_delivered,
            );

            // Mid-cycle factories: classify_compiled_batch already applied fast-forward
            // with satisfaction scaling and updated remaining_ticks. Nothing more to do.

            // Emit outputs for cycle_complete (those that just finished a cycle)
            source_emitted = self.factory_arrays.emit_outputs_batch(
                &classified.cycle_complete,
                current_tick,
                &mut self.connection_buffers,
            );

            // Combine cycle_complete and idle - atomic emit+start means both transition together
            let transitioning: Vec<_> = classified
                .cycle_complete
                .iter()
                .chain(classified.idle.iter())
                .copied()
                .collect();

            // Start new cycle for all transitioning source factories (no inputs to consume)
            self.factory_arrays.consume_start_batch(
                &transitioning,
                current_tick,
                &mut self.connection_buffers,
            );
        }

        // Wake downstream belts for source factories that emitted (for NEXT tick)
        // This matches interpreted mode's wake scheduling behavior
        {
            let next_tick = current_tick + 1;
            let factory_to_downstream = &self.factory_to_downstream_belts;
            let belt_sleep = &mut self.belt_sleep_arrays;
            for fid in source_emitted {
                if let Some(belts) = factory_to_downstream.get(fid.idx()) {
                    for &belt in belts {
                        belt_sleep.wake(belt, next_tick);
                    }
                }
            }
        }

        // === 2.5. Run Internal Layers ===
        // These layers transport items from source factory outputs to exit factory inputs.
        // NO force-wake here - only run components that were due at tick start.
        // This ensures the same tick-by-tick timing as interpreted mode.
        {
            let _internal_span = tracing::trace_span!("internal_layers").entered();
            for layer_idx in compiled.entry_zone_end..compiled.exit_zone_start {
                // Use due sets from tick start (NOT force-wake)
                self.execute_layer(
                    layer_idx,
                    current_tick,
                    networks,
                    &due_factory_set,
                    &due_belt_set,
                    &due_router_set,
                );
            }
        }

        // === 3. Run Exit Factories ===
        // Exit factories need inputs from internal layers to start cycles
        let mut exit_emitted: Vec<FactoryId> = Vec::new();
        if !compiled.exit_factory_ids.is_empty() {
            let _exit_span = tracing::trace_span!("exit_factories").entered();
            let classified = self.factory_arrays.classify_compiled_batch(
                &compiled.exit_factory_ids,
                current_tick,
                satisfaction,
                power_delivered,
            );

            // Mid-cycle factories: nothing more to do

            // Emit outputs for cycle_complete (those that just finished a cycle)
            exit_emitted = self.factory_arrays.emit_outputs_batch(
                &classified.cycle_complete,
                current_tick,
                &mut self.connection_buffers,
            );

            // Filter to factories that can actually start (have inputs available)
            // This handles warmup period when items are still flowing through internal layers
            let can_start: Vec<_> = classified
                .cycle_complete
                .iter()
                .chain(classified.idle.iter())
                .filter(|&&fid| {
                    self.factory_arrays
                        .can_start_cycle_from_config(fid, &self.connection_buffers)
                })
                .copied()
                .collect();

            // Start new cycle only for factories that have inputs
            self.factory_arrays.consume_start_batch(
                &can_start,
                current_tick,
                &mut self.connection_buffers,
            );
        }

        // Wake downstream belts for exit factories that emitted (for NEXT tick)
        {
            let next_tick = current_tick + 1;
            let factory_to_downstream = &self.factory_to_downstream_belts;
            let belt_sleep = &mut self.belt_sleep_arrays;
            for fid in exit_emitted {
                if let Some(belts) = factory_to_downstream.get(fid.idx()) {
                    for &belt in belts {
                        belt_sleep.wake(belt, next_tick);
                    }
                }
            }
        }

        // === 4. Run Exit Zone Layers ===
        // These layers drain from exit factories to storage
        // Force-wake exit zone components (external interface)
        {
            let _exit_zone_span = tracing::trace_span!("exit_zone").entered();
            let num_layers = self.batch_schedule().layers.len();
            for layer_idx in compiled.exit_zone_start..num_layers {
                self.wake_layer_components(layer_idx);
                // In compiled mode, exit zone components are forced to run
                let (zone_factories, zone_belts, zone_routers) =
                    self.collect_layer_components(layer_idx);
                self.execute_layer(
                    layer_idx,
                    current_tick,
                    networks,
                    &zone_factories,
                    &zone_belts,
                    &zone_routers,
                );
            }
        }

        // Restore compiled state
        self.compiled_state = Some(compiled);
    }

    /// Sets SoA wake flags for all components in a layer (for unconditional execution).
    ///
    /// This is used in compiled mode to force execution of entry/exit zone layers
    /// regardless of the normal wake-based scheduling.
    fn wake_layer_components(&mut self, layer_idx: usize) {
        let Some(layer) = self.batch_schedule().layers.get(layer_idx).cloned() else {
            return;
        };

        // Wake all belts in this layer
        for batch in &layer.belt_batches {
            for &bid in &batch.ids {
                self.belt_sleep_arrays.wake(bid, self.current_tick);
            }
        }

        // Wake all routers in this layer
        for batch in &layer.router_batches {
            for &rid in &batch.ids {
                self.router_arrays.wake(rid, self.current_tick);
            }
        }

        // Wake all factories in this layer (for zone layers, should be empty)
        for batch in &layer.factory_batches {
            for &fid in &batch.ids {
                self.factory_arrays.wake(fid, self.current_tick);
            }
        }

        // Storages are passive - no wake state needed
    }

    /// Checks if the interruption conditions have been resolved.
    ///
    /// Returns true if the interruption conditions have been resolved:
    /// - MissingInput: Input connection now has enough items
    /// - BlockedOutput: Output connection now has space
    /// - InsufficientPower: Power buffer now has enough energy
    pub(super) fn check_resumption_conditions(&self) -> bool {
        let Some(ref compiled) = self.compiled_state else {
            return false;
        };
        let Some(reason) = compiled.interruption_reason() else {
            return false;
        };

        match reason {
            crate::execution::InterruptionReason::MissingInput {
                node,
                conn_idx,
                needed,
                ..
            } => {
                // Check if input connection now has enough items
                match node {
                    NodeId::Factory(factory_id) => {
                        if let Some(&buf_id) = self
                            .factory_arrays
                            .input_buffer_ids(*factory_id)
                            .get(*conn_idx)
                        {
                            if let Some(conn) = self
                                .connection_buffers
                                .get(buf_id)
                                .and_then(|b| b.as_input_item())
                            {
                                conn.buffered_item_count() as u32 >= *needed
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    }
                    NodeId::Storage(_) => {
                        // Storage doesn't have input connections in the same way
                        // For now, assume it's satisfied
                        true
                    }
                    NodeId::StationSlot(_, _) => true,
                    NodeId::Router(_) => {
                        // Routers use buffer-based connections, assume satisfied for now
                        true
                    }
                }
            }
            crate::execution::InterruptionReason::BlockedOutput {
                node,
                conn_idx,
                blocked,
                ..
            } => {
                // Check if output connection now has space
                match node {
                    NodeId::Factory(factory_id) => {
                        if let Some(&buf_id) = self
                            .factory_arrays
                            .output_buffer_ids(*factory_id)
                            .get(*conn_idx)
                        {
                            if let Some(conn) = self
                                .connection_buffers
                                .get(buf_id)
                                .and_then(|b| b.as_output_item())
                            {
                                conn.max_acceptable_item_count() as u32 >= *blocked
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    }
                    NodeId::Storage(_) => {
                        // Storage doesn't have output connections in the same way
                        true
                    }
                    NodeId::StationSlot(_, _) => true,
                    NodeId::Router(_) => {
                        // Routers use buffer-based connections, assume satisfied for now
                        true
                    }
                }
            }
            crate::execution::InterruptionReason::InsufficientPower {
                network_id,
                required,
                ..
            } => {
                // Check if any consumer on this network now has enough power
                // We check if the total energy across all consumers on this network >= required
                let total_energy: Energy = (0..self.power_buffers.len())
                    .filter(|&i| {
                        self.power_buffers
                            .network_id(PowerConsumerId(i))
                            .is_some_and(|nid| nid == *network_id)
                    })
                    .map(|i| self.power_buffers.buffer_level(PowerConsumerId(i)))
                    .sum();
                total_energy >= *required
            }
        }
    }

    /// Returns the satisfaction ratio for the compiled segment's power network.
    ///
    /// Returns POWER_SCALE (100%) if no network is configured (unpowered segment).
    /// Since all factories in a compiled segment must be on the same network,
    /// we only need to look up one network's satisfaction.
    fn compiled_satisfaction(&self) -> u64 {
        let Some(ref compiled) = self.compiled_state else {
            return POWER_SCALE;
        };
        let Some(network_id) = compiled.network_id else {
            return POWER_SCALE; // No power requirement
        };
        self.network_satisfactions
            .get(network_id.0)
            .copied()
            .unwrap_or(POWER_SCALE)
    }

    /// Returns the cumulative power delivered for the compiled segment's power network.
    ///
    /// Returns 0 if no network is configured (unpowered segment).
    /// Since all factories in a compiled segment must be on the same network,
    /// we only need to look up one network's power_delivered.
    fn compiled_power_delivered(&self) -> u64 {
        let Some(ref compiled) = self.compiled_state else {
            return 0;
        };
        let Some(network_id) = compiled.network_id else {
            return 0; // No power requirement = no power tracking
        };
        self.network_power_delivered
            .get(network_id.0)
            .copied()
            .unwrap_or(0)
    }
}
