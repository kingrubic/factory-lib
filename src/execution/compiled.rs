//! Compiled segment execution.
//!
//! This module provides a "compilation" feature that replaces per-tick
//! component execution with simplified edge-node execution for segments
//! that meet correctness requirements.
//!
//! ## Compilation Benefits
//!
//! When a segment is compiled:
//! - Internal component execution (belts, routers, intermediate factories) is skipped
//! - Only source nodes (no internal inputs) and dest nodes (no internal outputs) execute
//! - Source nodes run normally but their internal outputs are ignored
//! - Dest nodes run normally but their internal input requirements are waived
//! - This rewards players for building optimized, modular layouts
//!
//! ## Compilation Modes
//!
//! - **Soft**: On interruption (missing external input, blocked external output, power failure),
//!   immediately decompile and resume interpreted execution
//! - **Hard**: On interruption, sleep and wait for conditions to be met,
//!   then resume compiled execution

use crate::power::PowerNetworkId;
use crate::types::{Energy, ItemType, Ticks};
use crate::world::segment::NodeId;

// =============================================================================
// Compilation Mode
// =============================================================================

/// Compilation mode determines behavior on interruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompilationMode {
    /// Soft compilation: on interruption, immediately decompile and continue
    /// with interpreted execution.
    #[default]
    Soft,
    /// Hard compilation: on interruption, sleep until conditions are met,
    /// then resume compiled execution.
    Hard,
}

// =============================================================================
// Execution State
// =============================================================================

/// Reason for compilation interruption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InterruptionReason {
    /// Missing input items at a source node's external connection.
    MissingInput {
        node: NodeId,
        conn_idx: usize,
        item_type: ItemType,
        needed: u32,
        available: u32,
    },
    /// Output is blocked at a destination node's external connection.
    BlockedOutput {
        node: NodeId,
        conn_idx: usize,
        item_type: ItemType,
        blocked: u32,
    },
    /// Insufficient power available from a network.
    InsufficientPower {
        network_id: PowerNetworkId,
        required: Energy,
        available: Energy,
    },
}

/// Current execution state of a compiled segment.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CompiledExecutionState {
    /// Segment is running normally in compiled mode.
    #[default]
    Running,
    /// Segment is interrupted and waiting for conditions to be met (hard mode).
    Interrupted {
        reason: InterruptionReason,
        tick: Ticks,
    },
    /// Segment has been decompiled and will run interpreted next tick (soft mode).
    Decompiled { reason: InterruptionReason },
}

// =============================================================================
// Compiled Segment State
// =============================================================================

/// State for a compiled segment.
///
/// When a segment is compiled, only source and destination nodes execute.
/// Everything in between (belts, routers, intermediate factories) is skipped
/// because validation has already proven the internal segment is correct.
#[derive(Debug, Clone)]
pub struct CompiledSegmentState {
    /// Compilation mode (soft or hard).
    pub mode: CompilationMode,
    /// Source nodes (factories with no internal inputs).
    /// These run normally but their internal outputs are ignored.
    pub source_nodes: Vec<NodeId>,
    /// Destination nodes (factories with no internal outputs).
    /// These run normally but their internal input requirements are waived.
    pub dest_nodes: Vec<NodeId>,
    /// Current execution state.
    pub execution_state: CompiledExecutionState,
    /// Flag indicating the compiled segment is waiting for power.
    /// When true, execution is paused until all factories have sufficient power.
    /// This is checked every tick until power is restored.
    ///
    /// TODO: Implement lazy evaluation wake events for power availability
    /// instead of polling every tick. Should emit PowerAvailable wake event
    /// from PowerNetwork::distribute_to_segments when power becomes available.
    pub waiting_for_power: bool,
}

impl CompiledSegmentState {
    /// Creates a new compiled segment state.
    ///
    /// # Arguments
    /// - `mode`: Compilation mode (soft or hard)
    /// - `source_nodes`: Nodes with no internal inputs
    /// - `dest_nodes`: Nodes with no internal outputs
    pub fn new(mode: CompilationMode, source_nodes: Vec<NodeId>, dest_nodes: Vec<NodeId>) -> Self {
        Self {
            mode,
            source_nodes,
            dest_nodes,
            execution_state: CompiledExecutionState::Running,
            waiting_for_power: false,
        }
    }

    /// Returns true if the segment is waiting for power.
    pub fn is_waiting_for_power(&self) -> bool {
        self.waiting_for_power
    }

    /// Marks the segment as waiting for power.
    pub fn set_waiting_for_power(&mut self, waiting: bool) {
        self.waiting_for_power = waiting;
    }

    /// Marks the segment as interrupted.
    pub fn interrupt(&mut self, reason: InterruptionReason, tick: Ticks) {
        match self.mode {
            CompilationMode::Soft => {
                self.execution_state = CompiledExecutionState::Decompiled { reason };
            }
            CompilationMode::Hard => {
                self.execution_state = CompiledExecutionState::Interrupted { reason, tick };
            }
        }
    }

    /// Returns true if the segment is currently running.
    pub fn is_running(&self) -> bool {
        matches!(self.execution_state, CompiledExecutionState::Running)
    }

    /// Returns true if the segment needs decompilation.
    pub fn needs_decompilation(&self) -> bool {
        matches!(
            self.execution_state,
            CompiledExecutionState::Decompiled { .. }
        )
    }

    /// Returns true if the segment is interrupted (hard mode).
    pub fn is_interrupted(&self) -> bool {
        matches!(
            self.execution_state,
            CompiledExecutionState::Interrupted { .. }
        )
    }

    /// Resumes from interrupted state (hard mode).
    /// Call this after checking that interruption conditions are resolved.
    pub fn resume(&mut self) {
        if matches!(
            self.execution_state,
            CompiledExecutionState::Interrupted { .. }
        ) {
            self.execution_state = CompiledExecutionState::Running;
        }
    }

    /// Returns the interruption reason if the segment is interrupted.
    pub fn interruption_reason(&self) -> Option<&InterruptionReason> {
        match &self.execution_state {
            CompiledExecutionState::Interrupted { reason, .. } => Some(reason),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::production::FactoryId;

    #[test]
    fn compiled_state_basic() {
        let source_nodes = vec![NodeId::Factory(FactoryId(0))];
        let dest_nodes = vec![NodeId::Factory(FactoryId(1))];

        let state = CompiledSegmentState::new(CompilationMode::Soft, source_nodes, dest_nodes);

        assert!(state.is_running());
        assert_eq!(state.source_nodes.len(), 1);
        assert_eq!(state.dest_nodes.len(), 1);
    }

    #[test]
    fn compiled_state_interruption_soft() {
        let mut state = CompiledSegmentState::new(CompilationMode::Soft, vec![], vec![]);

        assert!(state.is_running());

        state.interrupt(
            InterruptionReason::MissingInput {
                node: NodeId::Factory(FactoryId(0)),
                conn_idx: 0,
                item_type: 1,
                needed: 5,
                available: 2,
            },
            5,
        );

        assert!(!state.is_running());
        assert!(state.needs_decompilation());
        assert!(!state.is_interrupted());
    }

    #[test]
    fn compiled_state_interruption_hard() {
        let mut state = CompiledSegmentState::new(CompilationMode::Hard, vec![], vec![]);

        assert!(state.is_running());

        state.interrupt(
            InterruptionReason::BlockedOutput {
                node: NodeId::Factory(FactoryId(0)),
                conn_idx: 0,
                item_type: 1,
                blocked: 5,
            },
            5,
        );

        assert!(!state.is_running());
        assert!(!state.needs_decompilation());
        assert!(state.is_interrupted());

        // Resume
        state.resume();
        assert!(state.is_running());
    }
}
