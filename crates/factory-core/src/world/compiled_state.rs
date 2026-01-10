//! Compiled segment state for optimized steady-state execution.
//!
//! When a segment reaches balanced steady-state, it can be "compiled" to skip
//! intermediate factory execution while preserving externally observable behavior.
//! Internal state is frozen; only external I/O and power side-effects are simulated.

use std::collections::HashMap;

use factory_types::{FactoryId, ItemType, PowerNetworkId, RouterId, StorageId, Ticks};

/// External connection from a factory output to storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalOutput {
    /// The storage this output connects to.
    pub storage: StorageId,
    /// The item type produced by this output.
    pub item_type: ItemType,
    /// Quantity produced per cycle.
    pub quantity: u32,
}

/// External connection from storage to a factory input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalInput {
    /// The storage this input connects from.
    pub storage: StorageId,
    /// The item type consumed by this input.
    pub item_type: ItemType,
    /// Quantity consumed per cycle.
    pub quantity: u32,
}

/// Snapshot of router state for restoration on decompile.
///
/// Captures the round-robin indices that determine deterministic routing behavior.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterStateSnapshot {
    /// Round-robin index for input selection.
    pub input_rr_index: usize,
    /// Round-robin index for output selection.
    pub output_rr_index: usize,
}

/// State captured when a segment is compiled for optimized execution.
///
/// During compiled execution:
/// - **Executed factories**: Sources, exits, power generators, and any factory with external I/O
/// - **Intermediate factories**: Completely skipped (frozen state)
/// - **Routers/belts**: Not executed; state frozen and restored on decompile
/// - **Power scaling**: Uniform (same as interpreted mode)
#[derive(Debug, Clone)]
pub struct CompiledSegmentState {
    /// Power network ID (all factories must be on the same network).
    /// None if no powered factories exist.
    pub power_network_id: Option<PowerNetworkId>,

    /// Factories that produce items from external inputs (no intra-segment inputs).
    pub source_factories: Vec<FactoryId>,

    /// Factories that consume items to external outputs (no intra-segment outputs).
    pub exit_factories: Vec<FactoryId>,

    /// All factories that execute during compiled mode.
    /// Includes sources, exits, power generators, and any factory with external I/O.
    pub executed_factories: Vec<FactoryId>,

    /// Factories that are skipped during compiled execution.
    /// Their state is frozen and restored on decompile.
    pub intermediate_factories: Vec<FactoryId>,

    /// Tick at which compilation occurred.
    pub compilation_tick: Ticks,

    /// Snapshot of ALL factory `remaining_ticks_in_cycle` for decompile restoration.
    /// Keyed by FactoryId for O(1) lookup.
    pub factory_phases: HashMap<FactoryId, Ticks>,

    /// Router state snapshot for deterministic routing restoration.
    /// Captures round-robin indices at compile time.
    pub router_state: HashMap<RouterId, RouterStateSnapshot>,

    /// Cumulative power delivered at compile time.
    /// Used for phase restoration when power fluctuates during compiled execution.
    pub power_delivered_at_compile: u64,

    /// External outputs: factory outputs that connect directly to storage.
    /// Keyed by FactoryId, contains list of external outputs.
    pub external_outputs: HashMap<FactoryId, Vec<ExternalOutput>>,

    /// External inputs: factory inputs that connect directly from storage.
    /// Keyed by FactoryId, contains list of external inputs.
    pub external_inputs: HashMap<FactoryId, Vec<ExternalInput>>,
}

impl CompiledSegmentState {
    /// Creates a new compiled segment state.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        power_network_id: Option<PowerNetworkId>,
        source_factories: Vec<FactoryId>,
        exit_factories: Vec<FactoryId>,
        executed_factories: Vec<FactoryId>,
        intermediate_factories: Vec<FactoryId>,
        compilation_tick: Ticks,
        factory_phases: HashMap<FactoryId, Ticks>,
        router_state: HashMap<RouterId, RouterStateSnapshot>,
        power_delivered_at_compile: u64,
        external_outputs: HashMap<FactoryId, Vec<ExternalOutput>>,
        external_inputs: HashMap<FactoryId, Vec<ExternalInput>>,
    ) -> Self {
        Self {
            power_network_id,
            source_factories,
            exit_factories,
            executed_factories,
            intermediate_factories,
            compilation_tick,
            factory_phases,
            router_state,
            power_delivered_at_compile,
            external_outputs,
            external_inputs,
        }
    }

    /// Returns true if the given factory is executed during compiled mode.
    pub fn is_executed(&self, factory: FactoryId) -> bool {
        self.executed_factories.contains(&factory)
    }

    /// Returns true if the given factory is intermediate (skipped during compiled mode).
    pub fn is_intermediate(&self, factory: FactoryId) -> bool {
        self.intermediate_factories.contains(&factory)
    }

    /// Returns true if the given factory is a source factory.
    pub fn is_source(&self, factory: FactoryId) -> bool {
        self.source_factories.contains(&factory)
    }

    /// Returns true if the given factory is an exit factory.
    pub fn is_exit(&self, factory: FactoryId) -> bool {
        self.exit_factories.contains(&factory)
    }
}

/// Reason why a compiled segment was decompiled back to interpreted mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecompileReason {
    /// Source or power generator factory's external input was depleted.
    SourceInputDepleted {
        /// The factory that ran out of input.
        factory: FactoryId,
        /// The item type that was depleted.
        item_type: ItemType,
    },

    /// Exit factory's external output buffer was blocked (full).
    ExitOutputBlocked {
        /// The factory whose output was blocked.
        factory: FactoryId,
        /// The item type that couldn't be output.
        item_type: ItemType,
    },

    /// Power network satisfaction dropped to zero.
    NoPower,

    /// Segment topology changed (factory/belt/router added or removed).
    TopologyChanged,

    /// User or API explicitly requested decompilation.
    UserRequested,

    /// Storage overflowed when trying to deposit factory output.
    StorageOverflow {
        /// The factory that produced the items.
        factory: FactoryId,
        /// The storage that overflowed.
        storage: StorageId,
        /// The item type that couldn't be stored.
        item_type: ItemType,
    },
}

impl std::fmt::Display for DecompileReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecompileReason::SourceInputDepleted { factory, item_type } => {
                write!(
                    f,
                    "Source factory {:?} depleted input item type {}",
                    factory, item_type
                )
            }
            DecompileReason::ExitOutputBlocked { factory, item_type } => {
                write!(
                    f,
                    "Exit factory {:?} output blocked for item type {}",
                    factory, item_type
                )
            }
            DecompileReason::NoPower => write!(f, "Power network satisfaction dropped to zero"),
            DecompileReason::TopologyChanged => write!(f, "Segment topology changed"),
            DecompileReason::UserRequested => write!(f, "Decompilation requested by user"),
            DecompileReason::StorageOverflow {
                factory,
                storage,
                item_type,
            } => {
                write!(
                    f,
                    "Storage {:?} overflowed for factory {:?} output item type {}",
                    storage, factory, item_type
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compiled_state_factory_classification() {
        let state = CompiledSegmentState::new(
            Some(PowerNetworkId(0)),
            vec![FactoryId::new(0, 0)],
            vec![FactoryId::new(2, 0)],
            vec![FactoryId::new(0, 0), FactoryId::new(2, 0)],
            vec![FactoryId::new(1, 0)],
            100,
            HashMap::new(),
            HashMap::new(),
            0,
            HashMap::new(),
            HashMap::new(),
        );

        assert!(state.is_source(FactoryId::new(0, 0)));
        assert!(!state.is_source(FactoryId::new(1, 0)));

        assert!(state.is_exit(FactoryId::new(2, 0)));
        assert!(!state.is_exit(FactoryId::new(0, 0)));

        assert!(state.is_executed(FactoryId::new(0, 0)));
        assert!(state.is_executed(FactoryId::new(2, 0)));
        assert!(!state.is_executed(FactoryId::new(1, 0)));

        assert!(state.is_intermediate(FactoryId::new(1, 0)));
        assert!(!state.is_intermediate(FactoryId::new(0, 0)));
    }

    #[test]
    fn test_decompile_reason_display() {
        let reason = DecompileReason::SourceInputDepleted {
            factory: FactoryId::new(0, 0),
            item_type: 42,
        };
        assert!(reason.to_string().contains("depleted"));

        let reason = DecompileReason::NoPower;
        assert!(reason.to_string().contains("zero"));
    }
}
