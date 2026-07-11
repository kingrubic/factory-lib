//! Compiled segment state for optimized steady-state execution.
//!
//! When a segment reaches balanced steady-state, it can be "compiled" to skip
//! intermediate factory execution while preserving externally observable behavior.
//! Internal state is frozen; only external I/O and power side-effects are simulated.

use std::collections::BTreeMap;

use factory_types::{FactoryId, ItemType, PowerNetworkId, StorageId, Ticks};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// External connection from a factory output to storage.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ExternalOutput {
    /// The storage this output connects to.
    pub storage: StorageId,
    /// The item type produced by this output.
    pub item_type: ItemType,
    /// Quantity produced per cycle.
    pub quantity: u16,
    /// Recipe output-product slot index this push maps to. Recorded so the
    /// `StorageOverflow` decompile path — a hardened backstop since, made
    /// unreachable by the plan-pass `Storage::can_accept_all` pre-check — can
    /// land any push remainder into the factory's own output buffer for that
    /// exact slot (an O(1), same-item-type-ambiguity-free lookup, unlike
    /// matching by item type).
    pub output_index: usize,
}

/// External connection from storage to a factory input.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct ExternalInput {
    /// The storage this input connects from.
    pub storage: StorageId,
    /// The item type consumed by this input.
    pub item_type: ItemType,
    /// Quantity consumed per cycle.
    pub quantity: u16,
}

/// State captured when a segment is compiled for optimized execution.
///
/// During compiled execution:
/// - **Executed factories**: Sources, exits, power generators (one tick of
///   advancement per tick, exactly as interpreted mode does).
/// - **Intermediate factories / routers / belts**: Skipped entirely. Their
///   state is preserved across compiled execution untouched.
/// - **Power scaling**: Uniform — any brownout decompiles atomically.
///
/// `decompile()` does not restore factory or router state from snapshots:
/// `run_compiled` keeps phase progression bit-exact with interpreted mode and
/// updates lazy-compute accounting per executed factory each tick, so the
/// post-decompile state is already a valid interpreted resume point.
///
/// **Persistence.** This state rides the save blob and the
/// welcome/full-resync `Segment` snapshot via the rkyv derives below (it is no
/// longer `Skip`ped on `Segment::compiled_state`). A restored compiled segment
/// is trusted as-is — every invalidating change decompiles at its source, so a
/// serialized compiled segment is eligible by construction (see
/// `Segment::debug_assert_restored_compiled_eligibility`, which hard-fails
/// corruption under `sanity-check` rather than silently decompiling one peer).
#[derive(Debug, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct CompiledSegmentState {
    /// Power network ID (all factories must be on the same network).
    /// None if no powered factories exist.
    pub power_network_id: Option<PowerNetworkId>,

    /// Factories that produce items from external inputs (no intra-segment inputs).
    pub source_factories: Vec<FactoryId>,

    /// Factories that consume items to external outputs (no intra-segment outputs).
    pub exit_factories: Vec<FactoryId>,

    /// All factories that execute during compiled mode.
    /// Includes sources, exits, and power generators. Sorted by `FactoryId.idx()`
    /// for deterministic iteration in `run_compiled` and cache-friendly access
    /// to parallel SoA arrays in `factory_arrays`.
    pub executed_factories: Vec<FactoryId>,

    /// Factories that are skipped during compiled execution. Their state is
    /// preserved untouched.
    pub intermediate_factories: Vec<FactoryId>,

    /// Tick at which compilation occurred.
    pub compilation_tick: Ticks,

    /// External outputs: factory outputs that connect directly to storage.
    /// Keyed by FactoryId, contains list of external outputs. `BTreeMap` to
    /// make ordered iteration the type-level default — `run_compiled` only
    /// looks these up by key, but anything that iterates (sanity checks,
    /// debug output) gets a deterministic order across processes.
    ///
    /// TODO(#99): once a profile flags compiled-mode tick cost, flatten
    /// alongside `executed_factories` into parallel SoA arrays
    /// (offsets + flat `Vec<ExternalOutput>`) so `run_compiled` can walk
    /// in lockstep without per-FactoryId map lookups.
    pub external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>>,

    /// External inputs: factory inputs that connect directly from storage.
    /// Keyed by FactoryId, contains list of external inputs. `BTreeMap` for
    /// the same reason as `external_outputs`. TODO(#99): see note on
    /// `external_outputs` — same SoA-flattening opportunity.
    pub external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>>,
}

impl CompiledSegmentState {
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

    /// A power-topology op (attach/detach/split/merge/re-key) changed the
    /// power-network membership of an entity inside the compiled segment.
    /// Distinct from `TopologyChanged` so the UI can surface the cause; the
    /// coarse segment-mutation hook never fires for world-tier power ops
    /// (they mutate factory configs directly, bypassing `commit_inner`).
    PowerTopologyChanged,

    /// A raise of a slot-limit config cited by a priority output target in the
    /// compiled segment. Slot limits are an anti-monotone eligibility input for
    /// priority-bearing segments (a raise toward unlimited re-enters the
    /// starvation regime the eligibility rules reject), and the raise applies at
    /// the universe tier — bypassing the coarse `commit_inner` hook, like
    /// `PowerTopologyChanged` — so it needs its own decompile hook on the
    /// config-raise apply path.
    SlotLimitConfigRaised,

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

    /// Factory's research type is at cap — cannot emit output.
    ResearchCapped {
        /// The factory that is blocked by research cap.
        factory: FactoryId,
    },
}

/// Whether a segment carries a **standing intent** to stay compiled.
///
/// `OneShot` (the default) is the original policy: a compile is a single event,
/// and any decompile leaves the segment interpreted until a player re-issues
/// `CompileSegment`. `Sticky` records that the player asked the segment to
/// *keep* itself compiled — while decompiled it is re-attempted on a
/// deterministic cadence (`Universe::attempt_sticky_recompiles`) and recompiles
/// the tick it passes eligibility + the plan-pass pre-checks, identically on
/// every peer.
///
/// **Persisted + replicated.** A normal archived `Segment` field (NOT inside
/// `compiled_state`, so it survives decompile), included in
/// `PartialEq`/`state_hash`, riding the welcome/full-resync `Segment` bundle
/// wholesale — restore/late-join inherit the intent with no separate path.
/// Armed only by a `CompileSegment { sticky: true }`; cleared only by an
/// explicit `DecompileSegment` op — every sim-internal decompile leaves it set
/// (that is the feature).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum CompileIntent {
    /// One-shot compile — no auto-recompile (the original policy).
    #[default]
    OneShot,
    /// Keep the segment compiled — deterministic auto-recompile while
    /// decompiled.
    Sticky,
}

/// Why a segment transitioned interpreted→compiled this tick — the compile
/// event's cause, the mirror of [`DecompileReason`].
///
/// **Determinism-inert per-tick observability**: pushed onto a `Skip`'d
/// segment log (never hashed or serialized), drained per tick into
/// `ClientOutput::SegmentCompiled` / `LocalClientEvent::SegmentCompiled` (or
/// discarded on a dedicated server). Both peers compute the same compiles, so
/// this is mirror-reproduced with no wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompileTrigger {
    /// A user/API `CompileSegment` op (replicated). Full observability — its
    /// event is never suppressed.
    UserRequested,
    /// A sticky-intent deterministic auto-recompile
    /// (`Universe::attempt_sticky_recompiles`). A recompile that aborts before
    /// apply on its very first tick (zero-lifetime) has its event pair
    /// suppressed on both peers.
    StickyRecompile,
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
            DecompileReason::PowerTopologyChanged => {
                write!(
                    f,
                    "Power-network membership changed for the compiled segment"
                )
            }
            DecompileReason::SlotLimitConfigRaised => {
                write!(
                    f,
                    "A slot-limit config cited by a priority output target was raised"
                )
            }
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
            DecompileReason::ResearchCapped { factory } => {
                write!(f, "Factory {factory:?} blocked by research cap")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compiled_state_factory_classification() {
        let state = CompiledSegmentState {
            power_network_id: Some(PowerNetworkId(0)),
            source_factories: vec![FactoryId::new(0)],
            exit_factories: vec![FactoryId::new(2)],
            executed_factories: vec![FactoryId::new(0), FactoryId::new(2)],
            intermediate_factories: vec![FactoryId::new(1)],
            compilation_tick: 100,
            external_outputs: BTreeMap::new(),
            external_inputs: BTreeMap::new(),
        };

        assert!(state.is_source(FactoryId::new(0)));
        assert!(!state.is_source(FactoryId::new(1)));

        assert!(state.is_exit(FactoryId::new(2)));
        assert!(!state.is_exit(FactoryId::new(0)));

        assert!(state.is_executed(FactoryId::new(0)));
        assert!(state.is_executed(FactoryId::new(2)));
        assert!(!state.is_executed(FactoryId::new(1)));

        assert!(state.is_intermediate(FactoryId::new(1)));
        assert!(!state.is_intermediate(FactoryId::new(0)));
    }

    #[test]
    fn test_decompile_reason_display() {
        let reason = DecompileReason::SourceInputDepleted {
            factory: FactoryId::new(0),
            item_type: 42,
        };
        assert!(reason.to_string().contains("depleted"));

        let reason = DecompileReason::NoPower;
        assert!(reason.to_string().contains("zero"));
    }
}
