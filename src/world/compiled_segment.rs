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

use crate::logistics::buffered_connection::Connection;
use crate::power::{POWER_SCALE, PowerConsumerId, PowerNetworkId};
use crate::production::FactoryId;
use crate::types::{Energy, Ticks};
use std::collections::HashSet;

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
        // Validate first
        let validation = self.validate();
        if !validation.is_valid {
            return Err(validation);
        }

        // Collect unique network IDs from all factories
        let mut network_ids: HashSet<PowerNetworkId> = HashSet::new();
        for i in 0..self.factory_arrays.len() {
            if let Some(config) = self.factory_arrays.config(FactoryId(i))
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

        // Create compiled state with source and dest nodes from validation
        let compiled = crate::execution::CompiledSegmentState::new(
            mode,
            validation.source_nodes,
            validation.dest_nodes,
            network_id,
        );

        self.compiled_state = Some(compiled);
        Ok(())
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

    /// Compiled execution mode.
    ///
    /// In compiled mode, only source and destination nodes execute:
    /// - Source nodes: run their production cycle, consume external inputs,
    ///   but skip emitting to internal outputs (they're "absorbed" by the segment)
    /// - Dest nodes: run their production cycle, emit to external outputs,
    ///   but skip checking internal inputs (they're "provided" by the segment)
    /// - Intermediate factories: don't execute (their power is accounted in network consumption)
    pub(super) fn run_compiled(&mut self) {
        // Check network satisfaction - if 0, segment makes no progress
        // Wake will come via NetworkPowerRestored event when satisfaction > 0
        let satisfaction = self.compiled_satisfaction();
        if satisfaction == 0 {
            return;
        }

        // Must have compiled state
        let Some(compiled) = self.compiled_state.take() else {
            return;
        };

        // Advance global tick counter
        self.current_tick = self.current_tick.wrapping_add(1);
        let current_tick = self.current_tick;

        // Note: Intermediate factories don't need per-tick power consumption anymore.
        // Their power is accounted for in the network's total_consumption, and the
        // satisfaction ratio already reflects the overall power availability.

        // Run source node factories (consume external inputs, skip internal outputs)
        for source_node in &compiled.source_nodes {
            if let NodeId::Factory(factory_id) = source_node {
                self.run_factory_as_source(*factory_id, current_tick, satisfaction);
            }
        }

        // Run dest node factories (skip internal inputs, emit external outputs)
        for dest_node in &compiled.dest_nodes {
            if let NodeId::Factory(factory_id) = dest_node {
                self.run_factory_as_dest(*factory_id, current_tick, satisfaction);
            }
        }

        // Restore compiled state
        self.compiled_state = Some(compiled);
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
                        if let Some(conn) = self
                            .factory_arrays
                            .input_connections(*factory_id)
                            .get(*conn_idx)
                        {
                            conn.buffered_item_count() as u32 >= *needed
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
                        if let Some(conn) = self
                            .factory_arrays
                            .output_connections(*factory_id)
                            .get(*conn_idx)
                        {
                            conn.max_acceptable_item_count() as u32 >= *blocked
                        } else {
                            false
                        }
                    }
                    NodeId::Storage(_) => {
                        // Storage doesn't have output connections in the same way
                        true
                    }
                    NodeId::StationSlot(_, _) => true,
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
                    .map(|i| self.power_buffers.energy_buffer(PowerConsumerId(i)))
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

    /// Runs a factory as a source node in compiled mode.
    ///
    /// Source nodes consume from their external input connections and run their
    /// production cycle, but their outputs are ignored (absorbed by the compiled segment).
    ///
    /// Power satisfaction is checked at the compiled segment level before this is called.
    fn run_factory_as_source(
        &mut self,
        factory_id: FactoryId,
        current_tick: Ticks,
        _satisfaction: u64,
    ) {
        // Note: Power is handled at compiled segment level via satisfaction ratio.
        // No per-factory buffer consumption needed.

        // Get factory state
        let mut remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        let last_computed = self.factory_arrays.last_computed_tick(factory_id);
        let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(factory_id);

        if ticks_per_cycle == 0 {
            return;
        }

        // Fast-forward if we've been sleeping
        // TODO: Apply brownout scaling with satisfaction
        let elapsed = current_tick.saturating_sub(last_computed);
        if elapsed > 0 && remaining > 0 {
            remaining = remaining.saturating_sub(elapsed);
        }

        self.factory_arrays.mark_computed(factory_id, current_tick);

        // Get config for input requirements
        let config = self.factory_arrays.config(factory_id).cloned();

        // If cycle completed, try to start a new one
        if remaining == 0 {
            // Try to consume inputs for a new cycle (ignore output space for source nodes)
            if let Some(ref cfg) = config
                && self
                    .factory_arrays
                    .can_start_cycle(factory_id, &cfg.input_requirements, &[])
            {
                self.factory_arrays
                    .consume_inputs(factory_id, &cfg.input_requirements);
                // Start new cycle
                self.factory_arrays
                    .set_remaining_ticks_in_cycle(factory_id, ticks_per_cycle - 1);
            }
            // Note: we DON'T emit outputs for source nodes
        } else {
            // Mid-cycle: decrement remaining
            remaining -= 1;
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, remaining);
            // Note: we DON'T emit outputs even when cycle completes
        }
    }

    /// Runs a factory as a dest node in compiled mode.
    ///
    /// Dest nodes run their production cycle assuming inputs are always available
    /// (provided by the compiled segment), and emit to their external output connections.
    ///
    /// Power satisfaction is checked at the compiled segment level before this is called.
    fn run_factory_as_dest(
        &mut self,
        factory_id: FactoryId,
        current_tick: Ticks,
        _satisfaction: u64,
    ) {
        // Note: Power is handled at compiled segment level via satisfaction ratio.
        // No per-factory buffer consumption needed.

        // Get factory state
        let mut remaining = self.factory_arrays.remaining_ticks_in_cycle(factory_id);
        let last_computed = self.factory_arrays.last_computed_tick(factory_id);
        let ticks_per_cycle = self.factory_arrays.ticks_per_cycle(factory_id);

        if ticks_per_cycle == 0 {
            return;
        }

        // Fast-forward if we've been sleeping
        // TODO: Apply brownout scaling with satisfaction
        let elapsed = current_tick.saturating_sub(last_computed);
        if elapsed > 0 && remaining > 0 {
            remaining = remaining.saturating_sub(elapsed);
        }

        self.factory_arrays.mark_computed(factory_id, current_tick);

        // Get config for output emission
        let config = self.factory_arrays.config(factory_id).cloned();

        // If cycle completed, emit outputs and try to start a new one
        if remaining == 0 {
            // Emit outputs from any previously completed cycle
            if let Some(ref cfg) = config {
                self.factory_arrays
                    .emit_outputs(factory_id, &cfg.output_products);
            }

            // Start new cycle immediately (inputs are assumed available)
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, ticks_per_cycle - 1);
        } else {
            // Mid-cycle: decrement remaining
            remaining -= 1;
            self.factory_arrays
                .set_remaining_ticks_in_cycle(factory_id, remaining);

            // If cycle just completed, emit outputs
            if remaining == 0
                && let Some(ref cfg) = config
            {
                self.factory_arrays
                    .emit_outputs(factory_id, &cfg.output_products);
            }
        }
    }
}
