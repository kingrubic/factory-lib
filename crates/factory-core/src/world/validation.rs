//! Validation module for segment compilation eligibility.
//!
//! This module provides tools to determine whether a segment is eligible for
//! compilation - replacing per-tick component execution with aggregated
//! "mega-factory" execution.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use factory_types::{
    BeltId, FactoryId, FluidNetworkId, ItemType, PowerNetworkId, PowerRole, RouterId, StorageId,
    Ticks,
};

use crate::fluid::FLUID_SCALE;
use crate::utils::TombstonedArrays;

use super::graph::{GraphConnectionKind, GraphNode};
use super::segment::NodeId;
use crate::logistics::config::SlotLimitConfigRegistry;

// =============================================================================
// Throughput Rate (Rational Representation)
// =============================================================================

/// Throughput rate represented as a rational number for precision.
///
/// Rates are expressed as `items / per_ticks` to avoid floating point errors
/// when comparing factory production/consumption rates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ThroughputRate {
    /// Number of items.
    pub items: u64,
    /// Number of ticks for those items.
    pub per_ticks: u64,
}

impl ThroughputRate {
    /// Creates a new throughput rate.
    pub fn new(items: u64, per_ticks: u64) -> Self {
        Self { items, per_ticks }
    }

    /// Creates a rate of zero items.
    pub fn zero() -> Self {
        Self {
            items: 0,
            per_ticks: 1,
        }
    }

    /// Creates a rate from items per single tick.
    pub fn items_per_tick(items: u64) -> Self {
        Self {
            items,
            per_ticks: 1,
        }
    }

    /// Returns true if this rate can satisfy the required rate.
    /// Compares: self >= other using cross-multiplication to avoid floats.
    pub fn can_satisfy(&self, other: &Self) -> bool {
        if other.items == 0 {
            return true;
        }
        if self.per_ticks == 0 || other.per_ticks == 0 {
            return false;
        }
        // a/b >= c/d iff a*d >= c*b
        self.items * other.per_ticks >= other.items * self.per_ticks
    }

    /// Adds two rates, finding a common denominator.
    /// Uses saturating arithmetic to avoid overflow for large rates.
    pub fn add(&self, other: &Self) -> Self {
        if self.items == 0 {
            return *other;
        }
        if other.items == 0 {
            return *self;
        }
        // Simplify both rates first to reduce overflow risk
        let a = self.simplify();
        let b = other.simplify();

        // a/b + c/d = (a*d + c*b) / (b*d)
        // Use checked arithmetic and fall back to simplified approximation
        let new_per_ticks = match a.per_ticks.checked_mul(b.per_ticks) {
            Some(v) => v,
            None => {
                // Overflow: use approximation by keeping per_ticks reasonable
                let scale = (a.per_ticks.max(b.per_ticks) / 1000).max(1);
                let scaled_a = Self {
                    items: a.items,
                    per_ticks: a.per_ticks / scale,
                };
                let scaled_b = Self {
                    items: b.items,
                    per_ticks: b.per_ticks / scale,
                };
                return scaled_a.add(&scaled_b);
            }
        };

        let term1 = a.items.saturating_mul(b.per_ticks);
        let term2 = b.items.saturating_mul(a.per_ticks);
        let new_items = term1.saturating_add(term2);

        Self {
            items: new_items,
            per_ticks: new_per_ticks,
        }
        .simplify()
    }

    /// Returns the minimum of two rates.
    pub fn min(&self, other: &Self) -> Self {
        if self.can_satisfy(other) {
            *other
        } else {
            *self
        }
    }

    /// Saturating subtraction: `max(self - other, 0)` as a rational.
    ///
    /// The demand-attributed belt-flow assignment uses this to track a
    /// producer's / router's *remaining* supply as it fills its outgoing edges
    /// demand-first. Mirrors [`Self::add`]'s common-denominator + overflow
    /// fallback so the two stay representation-consistent.
    pub fn saturating_sub(&self, other: &Self) -> Self {
        if other.items == 0 {
            return *self;
        }
        if self.items == 0 {
            return Self::zero();
        }
        let a = self.simplify();
        let b = other.simplify();
        // a/b - c/d = (a*d - c*b) / (b*d), clamped at 0.
        let new_per_ticks = match a.per_ticks.checked_mul(b.per_ticks) {
            Some(v) => v,
            None => {
                // Overflow: keep the denominator reasonable, same shape as `add`.
                let scale = (a.per_ticks.max(b.per_ticks) / 1000).max(1);
                let scaled_a = Self {
                    items: a.items,
                    per_ticks: a.per_ticks / scale,
                };
                let scaled_b = Self {
                    items: b.items,
                    per_ticks: b.per_ticks / scale,
                };
                return scaled_a.saturating_sub(&scaled_b);
            }
        };
        let term1 = a.items.saturating_mul(b.per_ticks);
        let term2 = b.items.saturating_mul(a.per_ticks);
        // Saturating at 0: an assigned split never exceeds the remaining supply,
        // but clamp defensively so an over-subtraction can never wrap.
        let new_items = term1.saturating_sub(term2);
        if new_items == 0 {
            return Self::zero();
        }
        Self {
            items: new_items,
            per_ticks: new_per_ticks,
        }
        .simplify()
    }

    /// Simplifies the rate by dividing by GCD.
    pub fn simplify(&self) -> Self {
        if self.items == 0 || self.per_ticks == 0 {
            return *self;
        }
        let g = gcd(self.items, self.per_ticks);
        Self {
            items: self.items / g,
            per_ticks: self.per_ticks / g,
        }
    }
}

impl std::fmt::Display for ThroughputRate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.per_ticks == 1 {
            write!(f, "{} items/tick", self.items)
        } else {
            write!(f, "{} items/{} ticks", self.items, self.per_ticks)
        }
    }
}

/// Computes the greatest common divisor using Euclidean algorithm.
pub fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Computes the least common multiple of two values.
pub fn lcm(a: u64, b: u64) -> u64 {
    if a == 0 || b == 0 {
        0
    } else {
        (a / gcd(a, b)) * b
    }
}

// =============================================================================
// Validation Result and Errors
// =============================================================================

/// Result of segment validation for compilation eligibility.
#[derive(Debug, Clone)]
pub struct ValidationResult {
    /// Whether the segment is valid for compilation.
    pub is_valid: bool,
    /// Detected source nodes (no intra-segment inputs).
    pub source_nodes: Vec<NodeId>,
    /// Detected destination nodes (no intra-segment outputs).
    pub dest_nodes: Vec<NodeId>,
    /// Validation errors (prevent compilation).
    pub errors: Vec<ValidationError>,
    /// Validation warnings (non-fatal, informational).
    pub warnings: Vec<ValidationWarning>,
}

impl ValidationResult {
    /// Creates a new empty validation result (invalid until proven valid).
    pub fn new() -> Self {
        Self {
            is_valid: false,
            source_nodes: Vec::new(),
            dest_nodes: Vec::new(),
            errors: Vec::new(),
            warnings: Vec::new(),
        }
    }
}

impl Default for ValidationResult {
    fn default() -> Self {
        Self::new()
    }
}

/// Errors that prevent segment compilation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationError {
    /// Segment contains only cycles with no source nodes.
    NoSourceNodes {
        /// SCCs that form pure cycles (each SCC is a list of nodes).
        cycle_sccs: Vec<Vec<NodeId>>,
    },
    /// Segment contains only cycles with no destination nodes.
    NoDestNodes {
        /// SCCs that form pure cycles.
        cycle_sccs: Vec<Vec<NodeId>>,
    },
    /// An executed factory with an externally-attributed input side has a
    /// recipe input slot with no edge at all. Such a slot escapes the
    /// mixed-I/O check (no internal edge) and the balance domain (the whole
    /// side is excluded once any slot is externally attributed), yet
    /// `run_compiled` drains only attributed slots — the unwired input would
    /// be conjured from nothing every completed cycle.
    InsufficientInputConnections {
        factory: FactoryId,
        /// Recipe inputs with no storage attribution (the unwired slots).
        required: Vec<(ItemType, u32)>,
        /// Recipe inputs that do have a storage attribution.
        available: Vec<(ItemType, u32)>,
    },
    /// An executed factory with an externally-attributed output side has a
    /// recipe output slot with no edge at all — the mirror of
    /// [`Self::InsufficientInputConnections`]: `run_compiled` pushes only
    /// attributed slots, so the unwired output would be silently dropped
    /// every completed cycle.
    InsufficientOutputConnections {
        factory: FactoryId,
        /// Recipe outputs with no storage attribution (the unwired slots).
        products: Vec<(ItemType, u32)>,
        /// Recipe outputs that do have a storage attribution.
        available: Vec<(ItemType, u32)>,
    },
    /// Belt speed is insufficient for required throughput.
    BeltSpeedInsufficient {
        belt: BeltId,
        /// Required throughput.
        required: ThroughputRate,
        /// Belt's actual capacity.
        capacity: ThroughputRate,
    },
    /// Internal-flow consumption exceeds internal-flow production for an item
    /// type within a connected component. Compiled mode has no back-pressure,
    /// so an unbalanced component drifts. (Storage-fed / storage-drained slots
    /// are excluded from the internal-flow equation — those flows are owned by
    /// the external drain/push machinery and the depletion horizon.)
    ProductionDeficit {
        /// The consuming node.
        consumer: NodeId,
        /// Item type that is short.
        item_type: ItemType,
        /// Required (internal consumption) rate.
        required: ThroughputRate,
        /// Available (internal production) rate.
        available: ThroughputRate,
    },
    /// Internal-flow production exceeds internal-flow consumption for an item
    /// type within a connected component. The mirror of `ProductionDeficit`:
    /// compiled mode freezes intermediates, so a surplus that the interpreted
    /// path would back-pressure instead accumulates unmodeled and diverges.
    ProductionSurplus {
        /// A producing node in the imbalanced component.
        producer: NodeId,
        /// Item type that is in surplus.
        item_type: ItemType,
        /// Internal production rate.
        produced: ThroughputRate,
        /// Internal consumption rate.
        consumed: ThroughputRate,
    },
    /// Router is a throughput bottleneck.
    RouterBottleneck {
        router: RouterId,
        /// Total input belt capacity.
        input_capacity: ThroughputRate,
        /// Total output belt capacity.
        output_capacity: ThroughputRate,
        /// Required throughput from upstream.
        required_throughput: ThroughputRate,
    },
    /// Router input belt is overloaded by upstream production.
    RouterInputOverflow {
        router: RouterId,
        belt: BeltId,
        /// Rate from upstream producer.
        upstream_rate: ThroughputRate,
        /// Belt's capacity.
        belt_capacity: ThroughputRate,
    },
    /// Compiled segment contains factories on multiple power networks.
    /// All factories in a compiled segment must be on the same power network.
    MultipleNetworksInCompiledSegment {
        /// The distinct network IDs found in the segment.
        network_ids: Vec<PowerNetworkId>,
    },
    /// Compiled segment contains an *executed* factory with fluid I/O.
    ///
    /// v1 compiled-mode freezes the whole fluid layer (pools, satisfaction,
    /// buffers), which is observationally sound only for **intermediate**
    /// (frozen) fluid factories — their item flows are already virtualized by
    /// the item balance law, so their fluid flows can be virtual too. An
    /// *executed* factory (storage-touching, graph source/dest, or a
    /// power-generator term) really steps every tick; its fluid I/O would need
    /// real drain/fill machinery (`ExternalFluid*` carriers, fluid pre-checks,
    /// a fluid horizon term) — the v2 follow-up. Reject in v1.
    FluidExecutedFactoriesInCompiledSegment {
        /// Executed factories that have fluid inputs or outputs.
        factories: Vec<FactoryId>,
    },
    /// A fluid network in the segment is not rate-sustainable, so freezing it
    /// at compile-instant satisfaction would diverge from interpreted mode.
    ///
    /// Sources + producers must exactly equal consumers (`S + P == C`) for every
    /// consumer-bearing network. Surplus diverges: with `P > 0` it backs up into
    /// producer buffers → those factories output-block and stall (interpreted
    /// throughput sinks below nominal while compiled runs at nominal forever);
    /// with `P == 0` a passive source keeps filling the pool (`update_pool` fills
    /// until it clamps at capacity) while compiled freezes `pool_level`, so the
    /// frozen pool diverges without bound. Deficit brownouts consumers below
    /// nominal in either case. Rates are exact rationals (`vpc/tpc`), not the
    /// ceiled `fluid_rate_per_tick`.
    FluidNetworkUnbalanced {
        /// The unbalanced networks.
        networks: Vec<FluidNetworkId>,
    },
    /// A fluid network with attached consumers is not currently sustaining them
    /// at nominal (`current_satisfaction < FLUID_SCALE`) at compile time.
    ///
    /// The fluid mirror of `FactoryOffline`: satisfaction is exactly 1024 in the
    /// pool-covered regime and uncapped above in surplus, so `< 1024` means
    /// consumers are mid-brownout — compiled-at-nominal would overdraw. Also
    /// catches the ceil-adverse edge (exact rational balance whose ceiled
    /// fixed-point rates read as deficit while the pool is empty). Transient:
    /// re-compile once the network reaches full satisfaction.
    FluidNetworkUnsatisfied {
        /// The under-satisfied networks.
        networks: Vec<FluidNetworkId>,
    },
    /// A fluid network with factory producers (`P > 0`) has insufficient pool
    /// capacity to carry one tick of total inflow.
    ///
    /// The pool is the transfer medium between producer buffers and consumers;
    /// a tankless (`pool_capacity == 0`) `P > 0` network can never drain a
    /// producer buffer, so producers output-block permanently in interpreted
    /// while compiled runs nominal. Rate balance alone does not catch this, so
    /// require `pool_capacity >= ceil(one tick of S + P)`.
    FluidPoolCapacityInsufficient {
        /// The networks with insufficient pool capacity.
        networks: Vec<FluidNetworkId>,
    },
    /// A live factory fluid buffer row (consumer or producer) is not attached to
    /// any fluid network (`network_ids[i] == FluidNetworkId::NONE`).
    ///
    /// A detached consumer never fills → the factory never cycles in
    /// interpreted; a detached producer eventually output-blocks. Both diverge
    /// from compiled-at-nominal.
    FluidPortDetached {
        /// Factories with at least one detached fluid buffer row.
        factories: Vec<FactoryId>,
    },
    /// A factory (executed or intermediate) is not ready for compilation: it
    /// is at cycle end (`remaining == 0`) yet cannot cleanly start a new cycle.
    /// A frozen intermediate in this state has an ambiguous steady-state rate,
    /// and an executed factory here would misbehave at the first compiled tick.
    FactoryNotReady {
        /// The factory that isn't ready.
        factory: FactoryId,
        /// Input requirements that aren't satisfied (item_type, needed, available).
        missing_inputs: Vec<(ItemType, u16, u16)>,
    },
    /// An *executed* factory (one that runs during compiled mode) is not in a
    /// clean mid-cycle steady state at compile time — it sits at `remaining ==
    /// 0` (idle/just-completed) or carries a pending emission. Compiled mode's
    /// completer predicate would phantom-emit on the first tick, and the frozen
    /// power demand would be wrong. Executed factories must be strictly
    /// mid-cycle with no pending emission.
    ExecutedFactoryNotSteadyState {
        /// The executed factory that isn't in a clean steady state.
        factory: FactoryId,
        /// `true` if the factory has a pending (blocked) emission; `false` if
        /// it is merely idle at `remaining == 0`.
        emission_pending: bool,
    },
    /// An *intermediate* (frozen) factory carries research contributions.
    /// Frozen factories never complete cycles during compiled execution, so
    /// their research would silently stop accruing (executed factories accrue
    /// correctly). Reject rather than silently drop research progress.
    ResearchIntermediateInCompiledSegment {
        /// The intermediate factories with non-empty research contributions.
        factories: Vec<FactoryId>,
    },
    /// The segment has a belt that dangles (exactly one endpoint connected).
    /// A half-connected belt is either a cross-segment seam or a dead-end that
    /// compiled mode cannot model: an outbound dangling edge would let a
    /// producer compile-and-freeze while its real downstream starves, and an
    /// inbound one has no modeled supply. Both directions reject.
    CrossSegmentFlowInCompiledSegment {
        /// The dangling belts.
        belts: Vec<BeltId>,
    },
    /// A priority output edge targets a storage on a router that also bears a
    /// demanded sibling output. A storage is a non-back-pressuring sink, so the
    /// priority branch takes the whole flow and starves the sibling in *both*
    /// buffer regimes — a model-independent steal.
    PriorityOutputSinkStarvation {
        /// The router bearing the priority output.
        router: RouterId,
        /// The belt of the priority output edge into the storage.
        belt: BeltId,
    },
    /// A priority output edge feeds a factory (or logistics port) whose
    /// back-pressure is effectively absent, on a router with a demanded
    /// sibling. For a factory target the per-item slot limit of some flowing
    /// item resolves to unlimited (`SlotLimitConfig::get(item) == u16::MAX`);
    /// for a port target compiled mode does not yet model port back-pressure
    /// at all. Without back-pressure the priority branch never spills, starving
    /// the sibling in the unlimited-buffer regime. Slot limits are therefore an
    /// anti-monotone eligibility input **for the factory-target case**: a
    /// `SetSlotLimitConfig` raise to unlimited re-enters this regime and
    /// decompiles the segment. The port-target case is slot-limit-invariant
    /// (it rejects on the demanded-sibling predicate alone), so a raise does
    /// not decompile a port-fed priority segment.
    PriorityOutputUnbackpressured {
        /// The router bearing the priority output.
        router: RouterId,
        /// The belt of the priority output edge.
        belt: BeltId,
    },
    /// An output edge of a priority-bearing router carries more than one item
    /// per `ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS` — the belt wake-handshake
    /// round-trip cap. A priority-bearing router's contested branches sustain
    /// only ~one item per round-trip interpreted, so a branch attributed above
    /// the cap would run below nominal while compiled runs at nominal.
    PriorityBranchThroughputExceeded {
        /// The priority-bearing router.
        router: RouterId,
        /// The over-capacity output belt.
        belt: BeltId,
        /// The attributed flow that exceeds the cap.
        required: ThroughputRate,
    },
    /// A priority output edge's target has another internal supplier converging
    /// on it (a second incoming internal edge). The second supplier keeps the
    /// target's buffer oscillating near-full, so the priority branch alternates
    /// win / spill and its sustained rate degrades — the driver behind every
    /// measured priority-vs-round-robin divergence.
    PriorityTargetContended {
        /// The router bearing the priority output.
        router: RouterId,
        /// The contended target node.
        target: NodeId,
    },
    /// A power-consuming factory is offline (not cycling) at compile time.
    ///
    /// Frozen power demand pins each factory's
    /// compile-instant online state into the network accumulators for the
    /// whole compiled window. An offline consumer would under-count the
    /// segment's steady-state draw on a shared network for as long as it
    /// stays compiled, so every consumer must be online when compiled. An
    /// idle consumer is offline by definition (online flips on cycle start),
    /// so this is a transient — re-compile after the factory starts.
    FactoryOffline {
        /// The offline power-consuming factory.
        factory: FactoryId,
    },
    /// Executed factory has both external (storage) and internal
    /// (belt/factory/router) edges on the same side.
    ///
    /// Compiled mode requires each executed factory's I/O to be all-external
    /// or all-internal per side, so that recipe quantities map unambiguously
    /// to draining/filling external storage. Mixed I/O is under-determined:
    /// the recipe doesn't carry a per-edge quantity split, so we'd have to
    /// either over-attribute (today's bug) or invent a rule.
    MixedExternalInternalIO {
        /// The factory with mixed I/O.
        factory: FactoryId,
        /// `true` if the mix is on the input side, `false` for output side.
        on_input_side: bool,
    },
    /// Two or more external storage edges feed the same input slot of an
    /// executed factory (or drain from the same output slot). The mapping
    /// from recipe item to storage is ambiguous.
    AmbiguousExternalIO {
        /// The factory with the conflict.
        factory: FactoryId,
        /// Slot index on the factory.
        slot_index: usize,
        /// `true` if the conflict is on the input side, `false` for output side.
        on_input_side: bool,
    },
    /// A graph edge references a factory slot index that doesn't exist in the
    /// recipe (e.g., edge into input slot 3 on a factory whose recipe has only
    /// two input requirements). Without this check, the I/O map silently drops
    /// the edge and compiled mode runs the factory ignoring a real connection.
    OutOfRangeFactorySlot {
        /// The factory with the out-of-range slot.
        factory: FactoryId,
        /// The slot index on the factory that the edge points at.
        slot_index: usize,
        /// `true` if the slot is on the input side, `false` for output side.
        on_input_side: bool,
    },
}

/// A compact, wire-serializable mirror of a [`ValidationError`]'s *kind*
/// (discriminant only, no payload). Carried by
/// [`MutationError::CompileRejected`](crate::world::mutation::MutationError::CompileRejected)
/// and its wire twin (`SegmentMutationErrorKind::CompileRejected`) so a
/// user-initiated `CompileSegment` op that fails apply-time eligibility
/// validation can report *why* in one compact discriminant without shipping the
/// heavy `ValidationError` payload (node lists, rate pairs, factory vecs) across
/// the wire. The client's read-only `can_compile`
/// pre-submit validator (`WorldRef::can_compile`) still returns the full
/// `Vec<ValidationError>` for UI detail; only the on-the-wire per-op failure is
/// compacted.
///
/// One variant per [`ValidationError`] kind. [`ValidationError::rejection_kind`]
/// is the exhaustive mapping — a new `ValidationError` variant forces a matching
/// variant here at compile time.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompileRejectionKind {
    NoSourceNodes,
    NoDestNodes,
    InsufficientInputConnections,
    InsufficientOutputConnections,
    BeltSpeedInsufficient,
    ProductionDeficit,
    ProductionSurplus,
    RouterBottleneck,
    RouterInputOverflow,
    MultipleNetworksInCompiledSegment,
    FluidExecutedFactoriesInCompiledSegment,
    FluidNetworkUnbalanced,
    FluidNetworkUnsatisfied,
    FluidPoolCapacityInsufficient,
    FluidPortDetached,
    FactoryNotReady,
    ExecutedFactoryNotSteadyState,
    ResearchIntermediateInCompiledSegment,
    CrossSegmentFlowInCompiledSegment,
    PriorityOutputSinkStarvation,
    PriorityOutputUnbackpressured,
    PriorityBranchThroughputExceeded,
    PriorityTargetContended,
    MixedExternalInternalIO,
    AmbiguousExternalIO,
    OutOfRangeFactorySlot,
    FactoryOffline,
}

impl ValidationError {
    /// The compact wire-mirror [`CompileRejectionKind`] of this error
    /// (discriminant only). Used to build
    /// [`MutationError::CompileRejected`](crate::world::mutation::MutationError::CompileRejected)
    /// from the first error a failed compile produced.
    pub fn rejection_kind(&self) -> CompileRejectionKind {
        match self {
            Self::NoSourceNodes { .. } => CompileRejectionKind::NoSourceNodes,
            Self::NoDestNodes { .. } => CompileRejectionKind::NoDestNodes,
            Self::InsufficientInputConnections { .. } => {
                CompileRejectionKind::InsufficientInputConnections
            }
            Self::InsufficientOutputConnections { .. } => {
                CompileRejectionKind::InsufficientOutputConnections
            }
            Self::BeltSpeedInsufficient { .. } => CompileRejectionKind::BeltSpeedInsufficient,
            Self::ProductionDeficit { .. } => CompileRejectionKind::ProductionDeficit,
            Self::ProductionSurplus { .. } => CompileRejectionKind::ProductionSurplus,
            Self::RouterBottleneck { .. } => CompileRejectionKind::RouterBottleneck,
            Self::RouterInputOverflow { .. } => CompileRejectionKind::RouterInputOverflow,
            Self::MultipleNetworksInCompiledSegment { .. } => {
                CompileRejectionKind::MultipleNetworksInCompiledSegment
            }
            Self::FluidExecutedFactoriesInCompiledSegment { .. } => {
                CompileRejectionKind::FluidExecutedFactoriesInCompiledSegment
            }
            Self::FluidNetworkUnbalanced { .. } => CompileRejectionKind::FluidNetworkUnbalanced,
            Self::FluidNetworkUnsatisfied { .. } => CompileRejectionKind::FluidNetworkUnsatisfied,
            Self::FluidPoolCapacityInsufficient { .. } => {
                CompileRejectionKind::FluidPoolCapacityInsufficient
            }
            Self::FluidPortDetached { .. } => CompileRejectionKind::FluidPortDetached,
            Self::FactoryNotReady { .. } => CompileRejectionKind::FactoryNotReady,
            Self::ExecutedFactoryNotSteadyState { .. } => {
                CompileRejectionKind::ExecutedFactoryNotSteadyState
            }
            Self::ResearchIntermediateInCompiledSegment { .. } => {
                CompileRejectionKind::ResearchIntermediateInCompiledSegment
            }
            Self::CrossSegmentFlowInCompiledSegment { .. } => {
                CompileRejectionKind::CrossSegmentFlowInCompiledSegment
            }
            Self::PriorityOutputSinkStarvation { .. } => {
                CompileRejectionKind::PriorityOutputSinkStarvation
            }
            Self::PriorityOutputUnbackpressured { .. } => {
                CompileRejectionKind::PriorityOutputUnbackpressured
            }
            Self::PriorityBranchThroughputExceeded { .. } => {
                CompileRejectionKind::PriorityBranchThroughputExceeded
            }
            Self::PriorityTargetContended { .. } => CompileRejectionKind::PriorityTargetContended,
            Self::MixedExternalInternalIO { .. } => CompileRejectionKind::MixedExternalInternalIO,
            Self::AmbiguousExternalIO { .. } => CompileRejectionKind::AmbiguousExternalIO,
            Self::OutOfRangeFactorySlot { .. } => CompileRejectionKind::OutOfRangeFactorySlot,
            Self::FactoryOffline { .. } => CompileRejectionKind::FactoryOffline,
        }
    }
}

/// Warnings that do not prevent compilation but indicate potential issues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValidationWarning {
    /// Belt has more capacity than needed (oversized).
    OversizedBelt {
        belt: BeltId,
        used_capacity: ThroughputRate,
        total_capacity: ThroughputRate,
    },
    /// Node has no downstream consumers (dead-end output).
    DeadEndOutput { node: NodeId, output_index: usize },
    /// Node has no upstream producers (external input expected).
    ExternalInputRequired { node: NodeId, input_index: usize },
}

impl std::fmt::Display for ValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSourceNodes { cycle_sccs } => {
                write!(
                    f,
                    "segment has no source nodes; {} cycle(s) found",
                    cycle_sccs.len()
                )
            }
            Self::NoDestNodes { cycle_sccs } => {
                write!(
                    f,
                    "segment has no destination nodes; {} cycle(s) found",
                    cycle_sccs.len()
                )
            }
            Self::InsufficientInputConnections {
                factory,
                required,
                available,
            } => {
                write!(
                    f,
                    "factory {:?} has insufficient input connections: required {:?}, available {:?}",
                    factory, required, available
                )
            }
            Self::InsufficientOutputConnections {
                factory,
                products,
                available,
            } => {
                write!(
                    f,
                    "factory {:?} has insufficient output connections: products {:?}, available {:?}",
                    factory, products, available
                )
            }
            Self::BeltSpeedInsufficient {
                belt,
                required,
                capacity,
            } => {
                write!(
                    f,
                    "belt {:?} speed insufficient: requires {}, capacity {}",
                    belt, required, capacity
                )
            }
            Self::ProductionDeficit {
                consumer,
                item_type,
                required,
                available,
            } => {
                write!(
                    f,
                    "production deficit at {:?}: item {} requires {}, available {}",
                    consumer, item_type, required, available
                )
            }
            Self::RouterBottleneck {
                router,
                input_capacity,
                output_capacity,
                required_throughput,
            } => {
                write!(
                    f,
                    "router {:?} bottleneck: input {}, output {}, required {}",
                    router, input_capacity, output_capacity, required_throughput
                )
            }
            Self::RouterInputOverflow {
                router,
                belt,
                upstream_rate,
                belt_capacity,
            } => {
                write!(
                    f,
                    "router {:?} input overflow on belt {:?}: upstream {}, belt capacity {}",
                    router, belt, upstream_rate, belt_capacity
                )
            }
            Self::MultipleNetworksInCompiledSegment { network_ids } => {
                write!(
                    f,
                    "compiled segment contains factories on {} different power networks",
                    network_ids.len()
                )
            }
            Self::FluidExecutedFactoriesInCompiledSegment { factories } => {
                write!(
                    f,
                    "compiled segment contains {} executed fluid factory(ies); executed factories \
                     with fluid I/O are not yet supported in compiled mode",
                    factories.len()
                )
            }
            Self::FluidNetworkUnbalanced { networks } => {
                write!(
                    f,
                    "{} fluid network(s) are rate-unbalanced (sources + producers != consumers); \
                     compiled-at-nominal would diverge from interpreted",
                    networks.len()
                )
            }
            Self::FluidNetworkUnsatisfied { networks } => {
                write!(
                    f,
                    "{} fluid network(s) are below full satisfaction at compile time (mid-brownout); \
                     re-compile once consumers are sustained at nominal",
                    networks.len()
                )
            }
            Self::FluidPoolCapacityInsufficient { networks } => {
                write!(
                    f,
                    "{} fluid network(s) with producers have insufficient pool capacity to carry \
                     one tick of inflow; add tank capacity",
                    networks.len()
                )
            }
            Self::FluidPortDetached { factories } => {
                write!(
                    f,
                    "{} factory(ies) have a fluid buffer with no attached network; \
                     attach every fluid port before compiling",
                    factories.len()
                )
            }
            Self::FactoryNotReady {
                factory,
                missing_inputs,
            } => {
                write!(
                    f,
                    "factory {:?} not ready to compile (idle at cycle end, cannot start): \
                     {} input type(s) missing",
                    factory,
                    missing_inputs.len()
                )
            }
            Self::ExecutedFactoryNotSteadyState {
                factory,
                emission_pending,
            } => {
                write!(
                    f,
                    "executed factory {:?} not in clean mid-cycle steady state ({})",
                    factory,
                    if *emission_pending {
                        "pending emission"
                    } else {
                        "idle at cycle end"
                    }
                )
            }
            Self::ResearchIntermediateInCompiledSegment { factories } => {
                write!(
                    f,
                    "compiled segment has {} intermediate factory(ies) with research \
                     contributions that would stop accruing while frozen",
                    factories.len()
                )
            }
            Self::CrossSegmentFlowInCompiledSegment { belts } => {
                write!(
                    f,
                    "compiled segment has {} dangling/cross-segment belt(s) whose flow \
                     cannot be modeled",
                    belts.len()
                )
            }
            Self::PriorityOutputSinkStarvation { router, belt } => {
                write!(
                    f,
                    "router {router:?} priority output (belt {belt:?}) feeds a storage while a \
                     demanded sibling branch exists; the storage sink starves the sibling"
                )
            }
            Self::PriorityOutputUnbackpressured { router, belt } => {
                write!(
                    f,
                    "router {router:?} priority output (belt {belt:?}) feeds an unbackpressured \
                     target (unlimited slot limit for a flowing item, or a logistics port) while \
                     a demanded sibling branch exists; the priority branch never spills"
                )
            }
            Self::PriorityBranchThroughputExceeded {
                router,
                belt,
                required,
            } => {
                write!(
                    f,
                    "priority-bearing router {router:?} output belt {belt:?} carries {required}, \
                     above the single-branch wake-handshake cap (1 item / \
                     {ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS} ticks)"
                )
            }
            Self::PriorityTargetContended { router, target } => {
                write!(
                    f,
                    "router {router:?} priority output target {target:?} has another internal \
                     supplier converging on it; contention degrades the priority branch"
                )
            }
            Self::FactoryOffline { factory } => {
                write!(
                    f,
                    "factory {factory:?} consumes power but is offline (not cycling); \
                     compiled mode pins compile-instant demand, so an offline consumer \
                     would under-count the network draw — start it before compiling"
                )
            }
            Self::ProductionSurplus {
                producer,
                item_type,
                produced,
                consumed,
            } => {
                write!(
                    f,
                    "production surplus at {:?}: item {} produces {}, consumes {}",
                    producer, item_type, produced, consumed
                )
            }
            Self::MixedExternalInternalIO {
                factory,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} has both external (storage) and internal edges on the {} side; \
                     compiled mode requires all-external or all-internal per side",
                    factory,
                    if *on_input_side { "input" } else { "output" }
                )
            }
            Self::AmbiguousExternalIO {
                factory,
                slot_index,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} {} slot {} has multiple external storage edges; \
                     mapping recipe item to storage is ambiguous",
                    factory,
                    if *on_input_side { "input" } else { "output" },
                    slot_index
                )
            }
            Self::OutOfRangeFactorySlot {
                factory,
                slot_index,
                on_input_side,
            } => {
                write!(
                    f,
                    "factory {:?} has a graph edge into {} slot {} but its recipe \
                     does not declare that slot",
                    factory,
                    if *on_input_side { "input" } else { "output" },
                    slot_index
                )
            }
        }
    }
}

impl std::error::Error for ValidationError {}

impl std::fmt::Display for ValidationWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OversizedBelt {
                belt,
                used_capacity,
                total_capacity,
            } => {
                write!(
                    f,
                    "belt {:?} oversized: using {}, capacity {}",
                    belt, used_capacity, total_capacity
                )
            }
            Self::DeadEndOutput { node, output_index } => {
                write!(
                    f,
                    "node {:?} output {} has no downstream consumers",
                    node, output_index
                )
            }
            Self::ExternalInputRequired { node, input_index } => {
                write!(
                    f,
                    "node {:?} input {} has no upstream producers",
                    node, input_index
                )
            }
        }
    }
}

// =============================================================================
// Flow Graph Types
// =============================================================================

// Note: GraphNode has been replaced by GraphNode from universe/graph.rs
// which provides a unified representation for all node types including routers.

/// An edge in the flow graph (belt connecting two graph nodes).
#[derive(Debug, Clone)]
pub struct FlowEdge {
    /// The belt this edge represents.
    pub belt: BeltId,
    /// Source graph node.
    pub from: GraphNode,
    /// Destination graph node.
    pub to: GraphNode,
    /// Throughput capacity of the belt (items per tick).
    pub throughput_capacity: ThroughputRate,
}

/// Complete flow graph for validation.
///
/// This graph includes routers as nodes, enabling throughput
/// analysis across M:N manifolds and multi-layer router chains.
#[derive(Debug, Clone, Default)]
pub struct FlowGraph {
    /// All nodes in the flow graph.
    nodes: Vec<GraphNode>,
    /// All edges in the flow graph.
    edges: Vec<FlowEdge>,
    /// Production rate per node per item type.
    node_production: HashMap<GraphNode, HashMap<ItemType, ThroughputRate>>,
    /// Consumption rate per node per item type.
    node_consumption: HashMap<GraphNode, HashMap<ItemType, ThroughputRate>>,
    /// Set of nodes for O(1) lookup.
    node_set: HashSet<GraphNode>,
}

impl FlowGraph {
    /// Creates a new empty flow graph.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a node to the flow graph.
    pub fn add_node(&mut self, node: GraphNode) {
        if self.node_set.insert(node) {
            self.nodes.push(node);
        }
    }

    /// Adds an edge to the flow graph.
    pub fn add_edge(&mut self, edge: FlowEdge) {
        self.edges.push(edge);
    }

    /// Sets the production rate for a node and item type.
    pub fn set_production(&mut self, node: GraphNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_production
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Sets the consumption rate for a node and item type.
    pub fn set_consumption(&mut self, node: GraphNode, item_type: ItemType, rate: ThroughputRate) {
        self.node_consumption
            .entry(node)
            .or_default()
            .insert(item_type, rate);
    }

    /// Returns all nodes in the flow graph.
    pub fn nodes(&self) -> &[GraphNode] {
        &self.nodes
    }

    /// Returns all edges in the flow graph.
    pub fn edges(&self) -> &[FlowEdge] {
        &self.edges
    }

    /// Returns the production rates for a node.
    pub fn production(&self, node: GraphNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_production.get(&node)
    }

    /// Returns the consumption rates for a node.
    pub fn consumption(&self, node: GraphNode) -> Option<&HashMap<ItemType, ThroughputRate>> {
        self.node_consumption.get(&node)
    }

    /// Returns all edges originating from a given node.
    pub fn outgoing_edges(&self, node: GraphNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.from == node)
    }

    /// Returns all edges targeting a given node.
    pub fn incoming_edges(&self, node: GraphNode) -> impl Iterator<Item = &FlowEdge> {
        self.edges.iter().filter(move |e| e.to == node)
    }

    /// Computes which nodes have intra-segment inputs.
    pub fn nodes_with_inputs(&self) -> HashSet<GraphNode> {
        self.edges.iter().map(|e| e.to).collect()
    }

    /// Computes which nodes have intra-segment outputs.
    pub fn nodes_with_outputs(&self) -> HashSet<GraphNode> {
        self.edges.iter().map(|e| e.from).collect()
    }

    /// Returns source nodes (nodes with no intra-segment inputs).
    /// Only returns actual nodes, not routers.
    pub fn source_nodes(&self) -> Vec<NodeId> {
        let has_input = self.nodes_with_inputs();
        self.nodes
            .iter()
            .filter(|&&node| !node.is_router() && !has_input.contains(&node))
            .map(|&node| node.to_node_id())
            .collect()
    }

    /// Returns destination nodes (nodes with no intra-segment outputs).
    /// Only returns actual nodes, not routers.
    pub fn dest_nodes(&self) -> Vec<NodeId> {
        let has_output = self.nodes_with_outputs();
        self.nodes
            .iter()
            .filter(|&&node| !node.is_router() && !has_output.contains(&node))
            .map(|&node| node.to_node_id())
            .collect()
    }

    /// Computes strongly connected components that form cycles.
    ///
    /// Returns SCCs that contain:
    /// - More than one node (multi-node cycle), or
    /// - A single node with a self-loop
    ///
    /// Only NodeId entries are returned; routers are excluded from the result.
    pub fn compute_cycle_sccs(&self) -> Vec<Vec<NodeId>> {
        if self.nodes.is_empty() {
            return Vec::new();
        }

        // Build node index mapping
        let mut node_to_idx: HashMap<GraphNode, usize> = HashMap::new();
        for (idx, &node) in self.nodes.iter().enumerate() {
            node_to_idx.insert(node, idx);
        }

        // Build adjacency list
        let n = self.nodes.len();
        let mut graph: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut has_self_loop: Vec<bool> = vec![false; n];

        for edge in &self.edges {
            if let (Some(&from_idx), Some(&to_idx)) =
                (node_to_idx.get(&edge.from), node_to_idx.get(&edge.to))
            {
                if from_idx == to_idx {
                    has_self_loop[from_idx] = true;
                } else {
                    graph[from_idx].push(to_idx);
                }
            }
        }

        // Run Tarjan's SCC algorithm
        let sccs = tarjan_scc(&graph);

        // Filter to cycle SCCs and convert back to NodeIds
        sccs.into_iter()
            .filter(|scc| {
                // Multi-node SCC is always a cycle
                if scc.len() > 1 {
                    return true;
                }
                // Single-node SCC is a cycle only if it has a self-loop
                scc.len() == 1 && has_self_loop[scc[0]]
            })
            .map(|scc| {
                scc.into_iter()
                    .filter(|&idx| !self.nodes[idx].is_router())
                    .map(|idx| self.nodes[idx].to_node_id())
                    .collect()
            })
            .filter(|scc: &Vec<NodeId>| !scc.is_empty())
            .collect()
    }
}

// =============================================================================
// Tarjan's Strongly Connected Components Algorithm
// =============================================================================

/// Tarjan's strongly connected components algorithm.
/// Returns a list of SCCs, where each SCC is a list of vertex indices.
fn tarjan_scc(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = graph.len();
    let mut state = TarjanState {
        graph,
        index_counter: 0,
        stack: Vec::new(),
        on_stack: vec![false; n],
        index: vec![usize::MAX; n],
        lowlink: vec![usize::MAX; n],
        sccs: Vec::new(),
    };

    for v in 0..n {
        if state.index[v] == usize::MAX {
            state.strongconnect(v);
        }
    }

    state.sccs
}

struct TarjanState<'a> {
    graph: &'a [Vec<usize>],
    index_counter: usize,
    stack: Vec<usize>,
    on_stack: Vec<bool>,
    index: Vec<usize>,
    lowlink: Vec<usize>,
    sccs: Vec<Vec<usize>>,
}

impl TarjanState<'_> {
    fn strongconnect(&mut self, v: usize) {
        self.index[v] = self.index_counter;
        self.lowlink[v] = self.index_counter;
        self.index_counter += 1;
        self.stack.push(v);
        self.on_stack[v] = true;

        for i in 0..self.graph[v].len() {
            let w = self.graph[v][i];
            if self.index[w] == usize::MAX {
                self.strongconnect(w);
                self.lowlink[v] = self.lowlink[v].min(self.lowlink[w]);
            } else if self.on_stack[w] {
                self.lowlink[v] = self.lowlink[v].min(self.index[w]);
            }
        }

        if self.lowlink[v] == self.index[v] {
            let mut scc = Vec::new();
            loop {
                let w = self.stack.pop().unwrap();
                self.on_stack[w] = false;
                scc.push(w);
                if w == v {
                    break;
                }
            }
            self.sccs.push(scc);
        }
    }
}

// =============================================================================
// Flow Graph Construction
// =============================================================================

use super::segment::Segment;
use factory_types::ITEM_SIZE;

impl FlowGraph {
    /// Builds a flow graph from a segment.
    ///
    /// This constructs a graph that includes:
    /// - All factories and storages as nodes
    /// - All routers as pseudo-nodes
    /// - Edges from the segment's edge list (direct node-to-node connections)
    /// - Edges inferred from router belt configurations
    pub fn build(segment: &Segment) -> Self {
        let mut graph = FlowGraph::new();

        // 1. Add all live factories as nodes. Tombstoned slots are skipped
        //    (matching the storage loop below): a dead factory is an isolated
        //    node whose edges were cascade-removed, so `source_nodes()` /
        //    `dest_nodes()` would classify it as *both* a graph source and dest
        //    and pull the dead slot into the compiled executed set. Worse, a
        //    tombstone keeps stale cycle state — `FactoryArrays::remove` resets
        //    the config to recipe-less `Default` but leaves
        //    `ticks_per_cycle_stored` untouched, so the `ticks_per_cycle > 0`
        //    branch below would call `output_products()` on a recipe-less
        //    config and panic. Skipping dead slots closes both.
        for fid in 0..segment.factory_arrays().len() {
            if !segment
                .factory_arrays()
                .is_valid(FactoryId::new(fid as u16))
            {
                continue;
            }
            let node = GraphNode::Factory(FactoryId::new(fid as u16));
            graph.add_node(node);

            // Set production and consumption rates
            if let Some(config) = segment.factory_arrays().config(FactoryId::new(fid as u16)) {
                let ticks_per_cycle = segment
                    .factory_arrays()
                    .ticks_per_cycle(FactoryId::new(fid as u16));
                if ticks_per_cycle > 0 {
                    // Production rates
                    for product in config.output_products() {
                        graph.set_production(
                            node,
                            product.item_type,
                            ThroughputRate::new(product.quantity as u64, ticks_per_cycle as u64),
                        );
                    }
                    // Consumption rates
                    for input in config.input_requirements() {
                        graph.set_consumption(
                            node,
                            input.item_type,
                            ThroughputRate::new(input.quantity as u64, ticks_per_cycle as u64),
                        );
                    }
                }
            }
        }

        // 2. Add all live storages as nodes
        for sid in 0..segment.storage_arrays().len() {
            let id = StorageId::new(sid as u16);
            if segment.storage_arrays().is_valid(id) {
                graph.add_node(GraphNode::Storage(id));
            }
        }

        // 3. Add all routers as pseudo-nodes
        for rid in 0..segment.router_arrays().len() {
            graph.add_node(GraphNode::Router(RouterId::new(rid as u16)));
        }

        // 4. Add edges from the segment's graph edge list
        // Skip dangling edges (edges without both endpoints) as they don't contribute to flow
        for graph_edge in segment.graph_edges() {
            if let (Some(from), Some(to)) = (&graph_edge.from, &graph_edge.to) {
                let capacity = compute_belt_capacity(segment, graph_edge.belt);
                graph.add_edge(FlowEdge {
                    belt: graph_edge.belt,
                    from: from.node(),
                    to: to.node(),
                    throughput_capacity: capacity,
                });
            }
        }

        graph
    }
}

/// Computes the throughput capacity of a belt (items per tick).
fn compute_belt_capacity(segment: &Segment, belt_id: BeltId) -> ThroughputRate {
    if let Some(belt) = segment.belts().get(belt_id.idx()) {
        let items_per_tick = belt.speed() as u64 / ITEM_SIZE as u64;
        ThroughputRate::items_per_tick(items_per_tick)
    } else {
        ThroughputRate::zero()
    }
}

// =============================================================================
// LCM Calculation for Factory Cycles
// =============================================================================

/// Computes the LCM of all factory cycle times.
pub fn compute_lcm_cycle(ticks_per_cycle: impl Iterator<Item = u16>) -> Ticks {
    // Widen to u64 for intermediate LCM computation to avoid overflow,
    // then saturate back to Ticks (u32).
    let result = ticks_per_cycle.fold(
        1u64,
        |acc, tpc| if tpc > 0 { lcm(acc, tpc as u64) } else { acc },
    );
    result.min(Ticks::MAX as u64) as Ticks
}

// =============================================================================
// Throughput Validation
// =============================================================================

impl FlowGraph {
    /// Validates belt throughput: each belt must carry its demand-attributed
    /// flow.
    ///
    /// A single flow model assigns each edge the rate that actually crosses it,
    /// then checks that rate against the belt's capacity. Router-output edges no
    /// longer read a bogus zero requirement (the pre-gap that let a
    /// belt-bottlenecked fan-out compile and run at nominal): a round-robin
    /// router's incoming flow is split **demand-adaptively** across its outputs,
    /// so an undersized branch belt is caught against exactly its branch's
    /// demand. See `assign_edge_flows`.
    ///
    /// Iterates `self.edges` in Vec order — the first `BeltSpeedInsufficient`
    /// rides the wire in `CompileRejected`, so error order must not depend on
    /// `HashMap` iteration.
    pub fn validate_belt_throughput(&self) -> Vec<ValidationError> {
        let flow = self.assign_edge_flows();
        let mut errors = Vec::new();
        for (i, edge) in self.edges.iter().enumerate() {
            let required = flow[i];
            if !edge.throughput_capacity.can_satisfy(&required) {
                errors.push(ValidationError::BeltSpeedInsufficient {
                    belt: edge.belt,
                    required,
                    capacity: edge.throughput_capacity,
                });
            }
        }
        errors
    }

    /// Assigns each edge the rate of items that crosses it — the demand-attributed
    /// per-edge flow model behind the belt-throughput check.
    ///
    /// Two passes per item type (item types are drawn from `node_production` and
    /// iterated in a **sorted** set so accumulation never depends on `HashMap`
    /// order; all edge/node iteration is in `self.edges` / `self.nodes` Vec order):
    ///
    /// 1. **Producing factories push** their production onto their internal
    ///    outgoing edges (to factories / routers / ports), filling each edge up
    ///    to its downstream demand ([`Self::downstream_demand`]) in edge order and
    ///    carrying the remainder to the next edge. This sets every router-incoming
    ///    edge (router→router is forbidden, so a router is only ever fed by
    ///    non-routers).
    /// 2. **Routers split** their now-known incoming flow across their outgoing
    ///    edges the same demand-adaptive way — each output takes
    ///    `min(remaining, its downstream demand)`. Round-robin routers back-pressure
    ///    a filled branch and spill to the next, so demand-adaptive (not even) is
    ///    the faithful model. Priority routers share this attribution; the
    ///    priority-router eligibility rules (`validate_priority_router_eligibility`)
    ///    bound the shapes where it holds.
    ///
    /// Factory→storage edges are external outputs: the storage absorbs the whole
    /// product every cycle, so they carry the factory's total production (there is
    /// no per-item downstream demand to attribute, and this matches the pre-
    /// requirement for these edges). Storage-sourced edges (external inputs) keep
    /// carrying an unassigned zero, as before.
    ///
    /// The summed-across-items result; [`Self::assign_edge_item_flows`] keeps the
    /// per-item breakdown for callers that resolve a per-item slot limit against
    /// the flowing items.
    fn assign_edge_flows(&self) -> Vec<ThroughputRate> {
        let mut flow: Vec<ThroughputRate> = self
            .assign_edge_item_flows()
            .iter()
            .map(|per_item| {
                per_item
                    .values()
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(rate))
            })
            .collect();

        // External-output edges: an executed factory pushes its whole product to
        // storage every cycle (no per-item downstream demand to attribute). The
        // per-item model skips storage targets, so overwrite here — matching the
        // total-production requirement these edges carry.
        for (i, edge) in self.edges.iter().enumerate() {
            if matches!(edge.from, GraphNode::Factory(_))
                && matches!(edge.to, GraphNode::Storage(_))
            {
                flow[i] = self.total_production_at(edge.from);
            }
        }

        flow
    }

    /// The per-item breakdown behind [`Self::assign_edge_flows`]: for each edge,
    /// the attributed flow per item type (nonzero entries only). Internal edges
    /// only — factory→storage external-output edges are attributed their total
    /// production separately in `assign_edge_flows` and read empty here.
    ///
    /// Runs the identical two-pass demand-adaptive model, keeping each item's
    /// per-edge `flow_x` instead of folding them into one total. Item types are
    /// drawn from `node_production` and iterated in a **sorted** `BTreeSet`, and
    /// all edge/node iteration is in `self.edges` / `self.nodes` Vec order, so the
    /// result is `HashMap`-order-independent.
    fn assign_edge_item_flows(&self) -> Vec<BTreeMap<ItemType, ThroughputRate>> {
        let mut per_item: Vec<BTreeMap<ItemType, ThroughputRate>> =
            vec![BTreeMap::new(); self.edges.len()];

        let mut items: BTreeSet<ItemType> = BTreeSet::new();
        for rates in self.node_production.values() {
            items.extend(rates.keys().copied());
        }

        for &item_type in &items {
            // Per-item scratch: keeps a router's phase-2 incoming sum reading
            // only *this* item's phase-1 flow.
            let mut flow_x = vec![ThroughputRate::zero(); self.edges.len()];

            // Pass 1: producing factories push onto internal outgoing edges.
            for &node in &self.nodes {
                if !matches!(node, GraphNode::Factory(_)) {
                    continue;
                }
                let production = self
                    .node_production
                    .get(&node)
                    .and_then(|p| p.get(&item_type))
                    .copied()
                    .unwrap_or_else(ThroughputRate::zero);
                if production.items == 0 {
                    continue;
                }
                self.distribute_demand_adaptive(node, production, item_type, &mut flow_x);
            }

            // Pass 2: routers split their incoming flow onto their outgoing edges.
            for &node in &self.nodes {
                if !matches!(node, GraphNode::Router(_)) {
                    continue;
                }
                let mut incoming = ThroughputRate::zero();
                for (i, edge) in self.edges.iter().enumerate() {
                    if edge.to == node {
                        incoming = incoming.add(&flow_x[i]);
                    }
                }
                self.distribute_demand_adaptive(node, incoming, item_type, &mut flow_x);
            }

            for (i, x) in flow_x.iter().enumerate() {
                if x.items > 0 {
                    per_item[i].insert(item_type, *x);
                }
            }
        }

        per_item
    }

    /// Distributes `supply` of `item_type` from `node` across its outgoing edges,
    /// demand-first: each edge takes `min(remaining, downstream demand)` in
    /// `self.edges` Vec order, and the remainder flows to the next edge. Storage
    /// targets (external outputs) are skipped here — they are attributed at the
    /// source rate in [`Self::assign_edge_flows`].
    fn distribute_demand_adaptive(
        &self,
        node: GraphNode,
        supply: ThroughputRate,
        item_type: ItemType,
        flow_x: &mut [ThroughputRate],
    ) {
        let mut remaining = supply;
        for (i, edge) in self.edges.iter().enumerate() {
            if edge.from != node {
                continue;
            }
            if matches!(edge.to, GraphNode::Storage(_)) {
                continue;
            }
            let demand = self.downstream_demand(edge.to, item_type);
            let assigned = remaining.min(&demand);
            flow_x[i] = flow_x[i].add(&assigned);
            remaining = remaining.saturating_sub(&assigned);
        }
    }

    /// Demand a node draws for `item_type` looking downstream — the cycle-safe
    /// structural mirror of [`Self::trace_upstream_production_inner`] (the same
    /// per-query, never-removed visited-set discipline).
    ///
    /// A factory *consumes* the item (a terminal sink — its outputs are other
    /// item types with their own demand trace), so it contributes exactly its
    /// `node_consumption` and does not relay. Every other node (router, storage,
    /// port) *relays*: it forwards the sum of its outgoing targets' demand. The
    /// never-removed visited set counts each node at most once per query,
    /// cutting cycles AND deduplicating converging paths (a consumer reachable
    /// via two routes is still one consumer).
    ///
    /// Deliberately **query-local — no cross-query memo**: a demand computed
    /// while a cycle back-edge was being cut is correct only for that query's
    /// ancestor path, so caching it would poison a later query that reaches
    /// the node with the cut ancestor off-path (understated demand →
    /// under-assigned flow → a false belt accept). Gating a cache on
    /// cut-freeness closes the poisoning but re-expands uncacheable regions
    /// per path, which a legal router↔storage relay lattice inside one cycle
    /// makes exponential; the per-query trace is poison-immune and stays
    /// polynomial on any graph (each node expands at most once per query).
    fn downstream_demand(&self, node: GraphNode, item_type: ItemType) -> ThroughputRate {
        let mut visited = HashSet::new();
        self.downstream_demand_inner(node, item_type, &mut visited)
    }

    fn downstream_demand_inner(
        &self,
        node: GraphNode,
        item_type: ItemType,
        visited: &mut HashSet<GraphNode>,
    ) -> ThroughputRate {
        if !visited.insert(node) {
            // Already counted on this query (cycle back-edge or a second
            // converging path) — contribute nothing.
            return ThroughputRate::zero();
        }

        if matches!(node, GraphNode::Factory(_)) {
            // Terminal sink: the factory consumes this item; it does not relay it.
            return self
                .node_consumption
                .get(&node)
                .and_then(|c| c.get(&item_type))
                .copied()
                .unwrap_or_else(ThroughputRate::zero);
        }

        // Relay (router / storage / port): forward downstream demand. Iterate
        // `self.edges` in Vec order for deterministic accumulation.
        let mut total = ThroughputRate::zero();
        for edge in &self.edges {
            if edge.from == node {
                let d = self.downstream_demand_inner(edge.to, item_type, visited);
                total = total.add(&d);
            }
        }
        total
    }

    /// Validates router throughput: each router must have sufficient I/O capacity.
    ///
    /// For each router:
    /// - Sum all input belt capacities
    /// - Sum all output belt capacities
    /// - Sum all upstream production flowing into the router
    /// - Verify: upstream_production <= min(input_capacity, output_capacity)
    pub fn validate_router_throughput(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        // Collect routers
        for &node in &self.nodes {
            if let GraphNode::Router(router_id) = node {
                let router_node = GraphNode::Router(router_id);

                // Sum input belt capacities
                let input_capacity = self
                    .incoming_edges(router_node)
                    .map(|e| e.throughput_capacity)
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate));

                // Sum output belt capacities
                let output_capacity = self
                    .outgoing_edges(router_node)
                    .map(|e| e.throughput_capacity)
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate));

                // Sum upstream production (items flowing into this router)
                let upstream_production = self.compute_incoming_throughput(router_node);

                // Router capacity is the minimum of input and output
                let router_capacity = input_capacity.min(&output_capacity);

                if !router_capacity.can_satisfy(&upstream_production) {
                    errors.push(ValidationError::RouterBottleneck {
                        router: router_id,
                        input_capacity,
                        output_capacity,
                        required_throughput: upstream_production,
                    });
                }
            }
        }

        errors
    }

    /// Validates production balance: each consumer must have sufficient upstream supply.
    ///
    /// For each consuming node, traces upstream through the flow graph (including
    /// through routers) to sum all producer rates and verify >= consumption rate.
    pub fn validate_production_balance(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        // For each node that consumes items
        for &node in &self.nodes {
            // Only check non-router nodes for production deficits
            if !node.is_router()
                && let Some(consumption) = self.node_consumption.get(&node)
            {
                let node_id = node.to_node_id();
                for (&item_type, &required_rate) in consumption {
                    // Trace upstream to find total production of this item type
                    let available = self.trace_upstream_production(node, item_type);

                    if !available.can_satisfy(&required_rate) {
                        errors.push(ValidationError::ProductionDeficit {
                            consumer: node_id,
                            item_type,
                            required: required_rate,
                            available,
                        });
                    }
                }
            }
        }

        errors
    }

    /// Computes total production rate at a node (sum across all item types).
    fn total_production_at(&self, node: GraphNode) -> ThroughputRate {
        self.node_production
            .get(&node)
            .map(|rates| {
                rates
                    .values()
                    .fold(ThroughputRate::zero(), |acc, rate| acc.add(rate))
            })
            .unwrap_or_else(ThroughputRate::zero)
    }

    /// Computes incoming throughput to a node (sum of upstream production).
    fn compute_incoming_throughput(&self, node: GraphNode) -> ThroughputRate {
        self.incoming_edges(node)
            .map(|e| self.total_production_at(e.from))
            .fold(ThroughputRate::zero(), |acc, rate| acc.add(&rate))
    }

    /// Traces upstream from a node to find total production of a specific item type.
    ///
    /// This recursively follows incoming edges, passing through routers,
    /// to sum all production of the given item type.
    fn trace_upstream_production(&self, node: GraphNode, item_type: ItemType) -> ThroughputRate {
        let mut visited = HashSet::new();
        self.trace_upstream_production_inner(node, item_type, &mut visited)
    }

    fn trace_upstream_production_inner(
        &self,
        node: GraphNode,
        item_type: ItemType,
        visited: &mut HashSet<GraphNode>,
    ) -> ThroughputRate {
        if !visited.insert(node) {
            // Already visited (cycle detection)
            return ThroughputRate::zero();
        }

        let mut total = ThroughputRate::zero();

        // Check if this node produces the item
        if let Some(production) = self.node_production.get(&node)
            && let Some(&rate) = production.get(&item_type)
        {
            total = total.add(&rate);
        }

        // Trace through incoming edges
        for edge in self.incoming_edges(node).collect::<Vec<_>>() {
            let upstream = self.trace_upstream_production_inner(edge.from, item_type, visited);
            total = total.add(&upstream);
        }

        total
    }
}

/// Validates a segment's throughput characteristics.
///
/// This performs all throughput-related validation:
/// - Belt capacity vs. required throughput
/// - Router bottleneck detection
/// - Production/consumption balance
///
/// These are the raw-flow-graph analysis primitives. The compiled-mode
/// eligibility path does **not** call this directly — it composes the belt and
/// router capacity checks with the stricter `validate_internal_flow_balance`
/// (which needs the segment's external-I/O attribution and is exact, both
/// directions) in place of the surplus-tolerant `FlowGraph::validate_production_balance`.
pub fn validate_throughput(graph: &FlowGraph) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    errors.extend(graph.validate_belt_throughput());
    errors.extend(graph.validate_router_throughput());
    errors.extend(graph.validate_production_balance());
    errors
}

/// Exact per-connected-component internal-flow balance (the compiled-mode
/// conservation gate — rejects surplus and fan-out over-count).
///
/// The **balance domain is the intra-segment internal flow only**: a factory's
/// externally-attributed I/O (a declared `ExternalInput` drain / `ExternalOutput`
/// push, listed in the maps) is excluded — an external drain is not internal
/// consumption and an external push is not internal production (those flows are
/// owned by the drain/push machinery, the depletion horizon, and the runtime
/// pre-checks). A `storage → factory → storage` pure converter therefore has
/// empty internal flow for its item and is trivially balanced.
///
/// For every item type, the internal flow graph is partitioned into connected
/// components (storage-touching edges cut the graph — storages are external
/// boundaries), and within each component internal production must exactly
/// equal internal consumption. **Per-component, not segment-wide:** two
/// disjoint sub-flows of the same item can hide a surplus in one against a
/// deficit in the other. Rational equality via cross-multiplication. Both
/// directions reject — compiled mode has no back-pressure, so imbalance either
/// way drifts.
fn validate_internal_flow_balance(
    graph: &FlowGraph,
    external_inputs: &BTreeMap<FactoryId, Vec<ExternalInput>>,
    external_outputs: &BTreeMap<FactoryId, Vec<ExternalOutput>>,
) -> Vec<ValidationError> {
    let nodes = graph.nodes();
    if nodes.is_empty() {
        return Vec::new();
    }

    // Index nodes for union-find.
    let mut node_index: HashMap<GraphNode, usize> = HashMap::with_capacity(nodes.len());
    for (idx, &node) in nodes.iter().enumerate() {
        node_index.insert(node, idx);
    }
    let mut uf = UnionFind::new(nodes.len());

    // Union over INTERNAL edges only. A factory↔storage edge is an external
    // boundary (attributed to the drain/push machinery), so it does not join
    // components — this keeps two sub-flows separated by a storage in distinct
    // components, and isolates each storage as its own external boundary.
    for edge in graph.edges() {
        if matches!(edge.from, GraphNode::Storage(_)) || matches!(edge.to, GraphNode::Storage(_)) {
            continue;
        }
        if let (Some(&a), Some(&b)) = (node_index.get(&edge.from), node_index.get(&edge.to)) {
            uf.union(a, b);
        }
    }

    // Accumulate internal production / consumption per (component, item type),
    // and remember a representative producer / consumer node for diagnostics.
    let mut comp_prod: HashMap<(usize, ItemType), ThroughputRate> = HashMap::new();
    let mut comp_cons: HashMap<(usize, ItemType), ThroughputRate> = HashMap::new();
    let mut producer_rep: HashMap<(usize, ItemType), NodeId> = HashMap::new();
    let mut consumer_rep: HashMap<(usize, ItemType), NodeId> = HashMap::new();

    for &node in nodes {
        let GraphNode::Factory(fid) = node else {
            continue;
        };
        let Some(&idx) = node_index.get(&node) else {
            continue;
        };
        let root = uf.find(idx);

        // Output side is internal unless the factory has a declared external
        // output (mixed-I/O is rejected upstream, so external => whole side).
        if !external_outputs.contains_key(&fid)
            && let Some(production) = graph.production(node)
        {
            for (&item_type, &rate) in production {
                let entry = comp_prod
                    .entry((root, item_type))
                    .or_insert_with(ThroughputRate::zero);
                *entry = entry.add(&rate);
                producer_rep
                    .entry((root, item_type))
                    .or_insert(NodeId::Factory(fid));
            }
        }

        // Input side is internal unless the factory has a declared external input.
        if !external_inputs.contains_key(&fid)
            && let Some(consumption) = graph.consumption(node)
        {
            for (&item_type, &rate) in consumption {
                let entry = comp_cons
                    .entry((root, item_type))
                    .or_insert_with(ThroughputRate::zero);
                *entry = entry.add(&rate);
                consumer_rep
                    .entry((root, item_type))
                    .or_insert(NodeId::Factory(fid));
            }
        }
    }

    // Compare production vs consumption per (component, item). Iterate a
    // deterministic key set (BTreeSet) so error order is stable across runs.
    let mut keys: std::collections::BTreeSet<(usize, ItemType)> = std::collections::BTreeSet::new();
    keys.extend(comp_prod.keys().copied());
    keys.extend(comp_cons.keys().copied());

    let mut errors = Vec::new();
    for key in keys {
        let (_, item_type) = key;
        let produced = comp_prod
            .get(&key)
            .copied()
            .unwrap_or_else(ThroughputRate::zero);
        let consumed = comp_cons
            .get(&key)
            .copied()
            .unwrap_or_else(ThroughputRate::zero);

        let prod_covers_cons = produced.can_satisfy(&consumed);
        let cons_covers_prod = consumed.can_satisfy(&produced);
        if prod_covers_cons && cons_covers_prod {
            continue; // exact balance
        }
        if !prod_covers_cons {
            // production < consumption
            let consumer = consumer_rep
                .get(&key)
                .copied()
                .unwrap_or(NodeId::Factory(FactoryId::new(0)));
            errors.push(ValidationError::ProductionDeficit {
                consumer,
                item_type,
                required: consumed,
                available: produced,
            });
        } else {
            // consumption < production
            let producer = producer_rep
                .get(&key)
                .copied()
                .unwrap_or(NodeId::Factory(FactoryId::new(0)));
            errors.push(ValidationError::ProductionSurplus {
                producer,
                item_type,
                produced,
                consumed,
            });
        }
    }
    errors
}

/// Minimal union-find (disjoint-set) with path compression + union by size,
/// over dense `0..n` indices. Used to partition the internal flow graph into
/// connected components for the per-component balance check.
struct UnionFind {
    parent: Vec<usize>,
    size: Vec<usize>,
}

impl UnionFind {
    fn new(n: usize) -> Self {
        Self {
            parent: (0..n).collect(),
            size: vec![1; n],
        }
    }

    fn find(&mut self, x: usize) -> usize {
        let mut root = x;
        while self.parent[root] != root {
            root = self.parent[root];
        }
        // Path compression.
        let mut cur = x;
        while self.parent[cur] != root {
            let next = self.parent[cur];
            self.parent[cur] = root;
            cur = next;
        }
        root
    }

    fn union(&mut self, a: usize, b: usize) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra == rb {
            return;
        }
        // Union by size.
        let (big, small) = if self.size[ra] >= self.size[rb] {
            (ra, rb)
        } else {
            (rb, ra)
        };
        self.parent[small] = big;
        self.size[big] += self.size[small];
    }
}

// =============================================================================
// Compilation Eligibility Validation
// =============================================================================

use super::compiled_state::{ExternalInput, ExternalOutput};

/// Result of compilation eligibility validation.
#[derive(Debug, Clone)]
pub struct CompilationEligibility {
    /// Whether the segment is eligible for compilation.
    pub is_eligible: bool,
    /// Errors that prevent compilation.
    pub errors: Vec<ValidationError>,
    /// Source factories (no intra-segment inputs).
    pub source_factories: Vec<FactoryId>,
    /// Exit factories (no intra-segment outputs).
    pub exit_factories: Vec<FactoryId>,
    /// All factories that would execute during compiled mode.
    pub executed_factories: Vec<FactoryId>,
    /// Intermediate factories that would be skipped.
    pub intermediate_factories: Vec<FactoryId>,
    /// Power network ID (if all factories are on the same network).
    pub power_network_id: Option<PowerNetworkId>,
    /// External outputs: factory outputs that connect to storage.
    pub external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>>,
    /// External inputs: factory inputs that connect from storage.
    pub external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>>,
}

impl CompilationEligibility {
    /// Creates a new eligibility result indicating failure.
    pub fn ineligible(errors: Vec<ValidationError>) -> Self {
        Self {
            is_eligible: false,
            errors,
            source_factories: Vec::new(),
            exit_factories: Vec::new(),
            executed_factories: Vec::new(),
            intermediate_factories: Vec::new(),
            power_network_id: None,
            external_outputs: BTreeMap::new(),
            external_inputs: BTreeMap::new(),
        }
    }

    /// Creates a new eligibility result indicating success.
    pub fn eligible(
        source_factories: Vec<FactoryId>,
        exit_factories: Vec<FactoryId>,
        executed_factories: Vec<FactoryId>,
        intermediate_factories: Vec<FactoryId>,
        power_network_id: Option<PowerNetworkId>,
        external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>>,
        external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>>,
    ) -> Self {
        Self {
            is_eligible: true,
            errors: Vec::new(),
            source_factories,
            exit_factories,
            executed_factories,
            intermediate_factories,
            power_network_id,
            external_outputs,
            external_inputs,
        }
    }
}

/// Validates whether a segment is eligible for compilation.
///
/// Compilation requirements:
/// 1. Single power network - all powered factories must be on the same network
/// 2. Balanced throughput - production/consumption rates must balance
/// 3. Factory readiness - executed factories must be able to start/continue cycles
///
/// Returns eligibility result with source/exit/executed factory classifications.
pub fn validate_compilation_eligibility(
    segment: &Segment,
    slot_limit_registry: &SlotLimitConfigRegistry,
) -> CompilationEligibility {
    let mut errors = Vec::new();

    // Build flow graph for analysis
    let flow_graph = FlowGraph::build(segment);

    // 1. Check single power network
    let power_network_id = validate_single_power_network(segment);
    if let Err(ref network_ids) = power_network_id {
        errors.push(ValidationError::MultipleNetworksInCompiledSegment {
            network_ids: network_ids.clone(),
        });
    }

    // 2. Identify factory classifications.
    //
    //    executed = graph-sources ∪ graph-dests ∪ power generators ∪
    //    storage-touching factories. A factory that touches a storage is
    //    executed because a factory↔storage edge is an *external I/O boundary*
    //    that compiled mode must perform every cycle (drain the source
    //    storage, fill the exit storage). Leaving such a factory frozen would
    //    silently stop that I/O and break conservation — so any storage-fed or
    //    storage-pushing factory (even one with internal I/O on its other
    //    side, e.g. the terminal factory of a `source → proc → proc → storage`
    //    chain) runs in compiled mode. The mixed-I/O / ambiguous-I/O rules
    //    (`validate_and_build_external_io`) keep the enlarged set safe.
    let source_nodes = flow_graph.source_nodes();
    let dest_nodes = flow_graph.dest_nodes();

    // Extract factory IDs from NodeIds.
    //
    // D4 (pure-fluid classification refinement): a factory whose recipe has
    // fluid I/O but zero item inputs AND zero item outputs (a fluid-to-fluid
    // converter) has no belt edges, so `FlowGraph` sees an isolated node —
    // which classifies as *both* a graph source and a graph dest, forcing it
    // executed (→ D1 reject). But such a factory has nothing to externally
    // attribute (no item side at all), so exclude it from the source/dest
    // executed terms and let it classify intermediate. The storage-touch and
    // generator terms below still apply and still force D1 rejection for a
    // fluid factory that genuinely does external work.
    let source_factories: Vec<FactoryId> = source_nodes
        .iter()
        .filter_map(|node| match node {
            NodeId::Factory(fid) if !is_pure_fluid_converter(segment, *fid) => Some(*fid),
            _ => None,
        })
        .collect();

    let exit_factories: Vec<FactoryId> = dest_nodes
        .iter()
        .filter_map(|node| match node {
            NodeId::Factory(fid) if !is_pure_fluid_converter(segment, *fid) => Some(*fid),
            _ => None,
        })
        .collect();

    let mut executed_set: HashSet<FactoryId> = HashSet::new();
    executed_set.extend(source_factories.iter().copied());
    executed_set.extend(exit_factories.iter().copied());

    // Add power generators to executed set
    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        if let Some(config) = segment.factory_arrays().config(fid)
            && config.power_role.is_producer()
        {
            executed_set.insert(fid);
        }
    }

    // Add storage-touching factories: any factory with a graph edge to/from a
    // storage does external I/O and therefore runs in compiled mode.
    for &fid in &storage_touching_factories(segment) {
        executed_set.insert(fid);
    }

    // `executed_factories` is iterated every tick by `run_compiled` and
    // accesses parallel SoA arrays in `factory_arrays` (remaining_ticks,
    // configs, etc.). Sort by index for (a) deterministic iteration order
    // — `HashSet` is non-deterministic — and (b) cache-friendly sequential
    // access to those arrays.
    let mut executed_factories: Vec<FactoryId> = executed_set.iter().copied().collect();
    executed_factories.sort_by_key(|f| f.idx());

    // Intermediate factories = all LIVE factories not in the executed set.
    // Ordered by construction (0..n). Tombstoned slots are excluded (they are
    // already absent from `executed_set` via the `FlowGraph::build` guard, but
    // filter here too so a dead slot never lands in the frozen set — it has no
    // state to freeze), so executed ∪ intermediate partitions the LIVE
    // factories exactly (asserted in `Segment::sanity_check`).
    let intermediate_factories: Vec<FactoryId> = (0..segment.factory_arrays().len())
        .map(|i| FactoryId::new(i as u16))
        .filter(|fid| segment.factory_arrays().is_valid(*fid) && !executed_set.contains(fid))
        .collect();

    // 3. Validate external/internal I/O classification + build the I/O maps
    //    in one pass. Detects three structural problems before they can
    //    violate conservation in `run_compiled`:
    //      - mixed external+internal edges on the same side of an executed
    //        factory (under-determined recipe-quantity attribution);
    //      - multiple external storage edges feeding the same factory slot
    //        (ambiguous storage→recipe-item mapping);
    //      - an unwired recipe slot on an externally-attributed side
    //        (the runtime would drop the output / conjure the input, and the
    //        balance check below excludes the whole attributed side).
    //    `Port` edges are treated as internal here: compiled mode does
    //    not yet drain/fill slots, so a slot-fed executed
    //    factory must be all-internal on that side or the segment is rejected.
    //    Built before the balance check because the balance domain excludes
    //    the external-attributed I/O these maps identify.
    let (io_errors, external_outputs, external_inputs) =
        validate_and_build_external_io(segment, &executed_set);
    errors.extend(io_errors);

    // 4. Throughput. Physical belt/router capacity (production-based
    //    primitives, conservative) + the exact per-component internal-flow
    //    balance (the conservation gate — surplus and deficit both reject) +
    //    the priority-router-eligibility and cross-segment structural guards.
    errors.extend(flow_graph.validate_belt_throughput());
    errors.extend(flow_graph.validate_router_throughput());
    errors.extend(validate_internal_flow_balance(
        &flow_graph,
        &external_inputs,
        &external_outputs,
    ));
    errors.extend(validate_priority_router_eligibility(
        segment,
        &flow_graph,
        slot_limit_registry,
    ));
    errors.extend(validate_no_cross_segment_flow(segment));

    // 5. Factory readiness: executed factories must be strictly mid-cycle with
    //    no pending emission; every factory (executed or intermediate) must be
    //    mid-cycle or cleanly startable.
    errors.extend(validate_factory_readiness(
        segment,
        &executed_set,
        slot_limit_registry,
    ));

    // 6. Research guard: an intermediate (frozen) factory with research
    //    contributions would silently stop accruing.
    errors.extend(validate_no_research_intermediates(segment, &executed_set));

    // 7. Fluid guards: v1 freezes the whole fluid layer, which is
    //    observationally sound only for intermediate fluid factories on
    //    rate-sustainable, fully-satisfied, adequately-buffered networks.
    //      - D1: an executed factory with fluid I/O rejects (its fluid flows
    //        would need real drain/fill machinery — the v2 follow-up).
    //      - D3: per-network sustainability law (exact `vpc/tpc` rationals,
    //        against *effective* demand — inert no-output consumers count
    //        zero) + static pool-capacity floor for producer-fed
    //        networks.
    //      - D5: every consumer-bearing network must be at full satisfaction,
    //        and every live fluid buffer row must be attached to a network.
    errors.extend(validate_fluid_networks(segment, &executed_set));

    if !errors.is_empty() {
        return CompilationEligibility::ineligible(errors);
    }

    // Extract the power network ID from the result (already reported error above if Err)
    let network_id = power_network_id.unwrap_or_default();

    CompilationEligibility::eligible(
        source_factories,
        exit_factories,
        executed_factories,
        intermediate_factories,
        network_id,
        external_outputs,
        external_inputs,
    )
}

/// Validates I/O classification and builds external I/O maps in one pass.
///
/// For each executed factory, walks the segment's graph edges and:
///   - emits `MixedExternalInternalIO` if the factory has both external
///     (storage) and internal (factory/router/slot/dangling) edges
///     on the same side;
///   - emits `AmbiguousExternalIO` if two or more external storage edges
///     feed the same factory slot;
///   - emits `InsufficientInputConnections` / `InsufficientOutputConnections`
///     if an externally-attributed side leaves a sibling recipe slot with no
///     edge at all — the runtime materializes external I/O only for
///     attributed slots, and external attribution excludes the whole side
///     from the balance domain, so nothing else would catch the unwired slot;
///   - otherwise records each external storage edge in the I/O map keyed by
///     factory and recipe slot index, so each recipe input/output gets
///     exactly one storage attribution.
#[allow(clippy::type_complexity)] // local helper; tuple shape is the natural return.
fn validate_and_build_external_io(
    segment: &Segment,
    executed_set: &HashSet<FactoryId>,
) -> (
    Vec<ValidationError>,
    BTreeMap<FactoryId, Vec<ExternalOutput>>,
    BTreeMap<FactoryId, Vec<ExternalInput>>,
) {
    // `BTreeMap` instead of `HashMap` everywhere here so iteration is by
    // key order — deterministic across processes — without an explicit
    // `.sort()` step. The N is tiny (one entry per executed factory; one
    // entry per slot index per factory), so log-N lookup vs O(1) is a wash.
    #[derive(Default)]
    struct SlotMapping {
        /// slot index → external storages feeding this input slot
        input_external: BTreeMap<usize, Vec<StorageId>>,
        /// slot index → external storages drained by this output slot
        output_external: BTreeMap<usize, Vec<StorageId>>,
        has_internal_inputs: bool,
        has_internal_outputs: bool,
    }

    let mut per_factory: BTreeMap<FactoryId, SlotMapping> = BTreeMap::new();

    // Walk every graph edge and classify each side independently. Dangling
    // endpoints (`Some, None` and `None, Some`) count as internal-side I/O on
    // whichever endpoint touches an executed factory: a "connected to nothing"
    // upstream/downstream is not external storage and the recipe-quantity
    // attribution is under-determined, just like a true internal edge.
    for edge in segment.graph_edges() {
        // Input side: edge points TO an executed factory's input slot.
        if let Some(to) = &edge.to
            && let GraphNode::Factory(fid) = to.node()
            && executed_set.contains(&fid)
            && to.kind().is_input()
        {
            let entry = per_factory.entry(fid).or_default();
            match edge.from.as_ref().map(|f| f.node()) {
                Some(GraphNode::Storage(sid)) => {
                    entry
                        .input_external
                        .entry(to.index())
                        .or_default()
                        .push(sid);
                }
                // Internal: factory / router / slot, OR dangling source.
                _ => {
                    entry.has_internal_inputs = true;
                }
            }
        }

        // Output side: edge points FROM an executed factory's output slot.
        if let Some(from) = &edge.from
            && let GraphNode::Factory(fid) = from.node()
            && executed_set.contains(&fid)
            && from.kind().is_output()
        {
            let entry = per_factory.entry(fid).or_default();
            match edge.to.as_ref().map(|t| t.node()) {
                Some(GraphNode::Storage(sid)) => {
                    entry
                        .output_external
                        .entry(from.index())
                        .or_default()
                        .push(sid);
                }
                // Internal: factory / router / slot, OR dangling sink.
                _ => {
                    entry.has_internal_outputs = true;
                }
            }
        }
    }

    let mut errors = Vec::new();
    let mut external_outputs: BTreeMap<FactoryId, Vec<ExternalOutput>> = BTreeMap::new();
    let mut external_inputs: BTreeMap<FactoryId, Vec<ExternalInput>> = BTreeMap::new();

    // BTreeMap iteration is in key (FactoryId) order — naturally stable
    // for error reporting without an explicit sort.
    for (fid, mapping) in &per_factory {
        let fid = *fid;

        // Mixed I/O check: any external + any internal on the same side
        if !mapping.input_external.is_empty() && mapping.has_internal_inputs {
            errors.push(ValidationError::MixedExternalInternalIO {
                factory: fid,
                on_input_side: true,
            });
        }
        if !mapping.output_external.is_empty() && mapping.has_internal_outputs {
            errors.push(ValidationError::MixedExternalInternalIO {
                factory: fid,
                on_input_side: false,
            });
        }

        // Ambiguous-slot check (BTreeMap iterates by slot_index — sorted)
        for (&slot_index, storages) in &mapping.input_external {
            if storages.len() > 1 {
                errors.push(ValidationError::AmbiguousExternalIO {
                    factory: fid,
                    slot_index,
                    on_input_side: true,
                });
            }
        }
        for (&slot_index, storages) in &mapping.output_external {
            if storages.len() > 1 {
                errors.push(ValidationError::AmbiguousExternalIO {
                    factory: fid,
                    slot_index,
                    on_input_side: false,
                });
            }
        }

        // Build the I/O maps, range-checking the slot index against the
        // recipe. An out-of-range slot is an error rather than a silent
        // drop — silently ignoring the edge would let compiled mode run
        // the factory while a real graph connection went unaccounted for.
        let Some(config) = segment.factory_arrays().config(fid) else {
            continue;
        };

        for (&slot_index, storages) in &mapping.input_external {
            if storages.len() != 1 {
                continue;
            }
            let Some(input_req) = config.input_requirements().get(slot_index) else {
                errors.push(ValidationError::OutOfRangeFactorySlot {
                    factory: fid,
                    slot_index,
                    on_input_side: true,
                });
                continue;
            };
            external_inputs.entry(fid).or_default().push(ExternalInput {
                storage: storages[0],
                item_type: input_req.item_type,
                quantity: input_req.quantity,
            });
        }
        for (&slot_index, storages) in &mapping.output_external {
            if storages.len() != 1 {
                continue;
            }
            let Some(product) = config.output_products().get(slot_index) else {
                errors.push(ValidationError::OutOfRangeFactorySlot {
                    factory: fid,
                    slot_index,
                    on_input_side: false,
                });
                continue;
            };
            external_outputs
                .entry(fid)
                .or_default()
                .push(ExternalOutput {
                    storage: storages[0],
                    item_type: product.item_type,
                    quantity: product.quantity,
                    output_index: slot_index,
                });
        }

        // Connection-completeness: once a side is *externally*
        // attributed, every recipe slot on that side must carry its own
        // storage edge. An unwired sibling slot escapes every other gate —
        // it has no internal edge (that would have been
        // MixedExternalInternalIO above), and external attribution excludes
        // the whole side from the internal-flow balance domain — yet
        // `run_compiled` materializes I/O only for attributed slots, so an
        // unwired output is silently dropped (and an unwired input conjured
        // from nothing) every completed cycle. All-internal sides need no
        // check here: they stay in the balance domain, where an unwired slot
        // surfaces as ProductionSurplus / ProductionDeficit.
        if !mapping.input_external.is_empty() && !mapping.has_internal_inputs {
            let unwired: Vec<(ItemType, u32)> = config
                .input_requirements()
                .iter()
                .enumerate()
                .filter(|(i, _)| !mapping.input_external.contains_key(i))
                .map(|(_, batch)| (batch.item_type, u32::from(batch.quantity)))
                .collect();
            if !unwired.is_empty() {
                let attributed: Vec<(ItemType, u32)> = config
                    .input_requirements()
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mapping.input_external.contains_key(i))
                    .map(|(_, batch)| (batch.item_type, u32::from(batch.quantity)))
                    .collect();
                errors.push(ValidationError::InsufficientInputConnections {
                    factory: fid,
                    required: unwired,
                    available: attributed,
                });
            }
        }
        if !mapping.output_external.is_empty() && !mapping.has_internal_outputs {
            let unwired: Vec<(ItemType, u32)> = config
                .output_products()
                .iter()
                .enumerate()
                .filter(|(i, _)| !mapping.output_external.contains_key(i))
                .map(|(_, batch)| (batch.item_type, u32::from(batch.quantity)))
                .collect();
            if !unwired.is_empty() {
                let attributed: Vec<(ItemType, u32)> = config
                    .output_products()
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mapping.output_external.contains_key(i))
                    .map(|(_, batch)| (batch.item_type, u32::from(batch.quantity)))
                    .collect();
                errors.push(ValidationError::InsufficientOutputConnections {
                    factory: fid,
                    products: unwired,
                    available: attributed,
                });
            }
        }
    }

    (errors, external_outputs, external_inputs)
}

/// Validates that all powered factories are on the same power network.
///
/// Returns Ok(Some(network_id)) if all on same network,
/// Ok(None) if no powered factories,
/// Err(network_ids) if multiple networks found.
fn validate_single_power_network(
    segment: &Segment,
) -> Result<Option<PowerNetworkId>, Vec<PowerNetworkId>> {
    let mut network_ids: HashSet<PowerNetworkId> = HashSet::new();

    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        if let Some(config) = segment.factory_arrays().config(fid)
            && let Some(network_id) = config.network_id
        {
            network_ids.insert(network_id);
        }
    }

    match network_ids.len() {
        0 => Ok(None),
        1 => Ok(network_ids.into_iter().next()),
        _ => Err(network_ids.into_iter().collect()),
    }
}

/// Validates that every factory is ready for compiled execution.
///
/// Two tiers (eligibility rejection, not a runtime gate):
///
/// - **Executed factories** (they *run* in compiled mode) must be strictly
///   mid-cycle (`remaining > 0`) with no pending emission. An executed factory
///   at `remaining == 0` is idle/just-completed; compiled mode's completer
///   predicate (`remaining <= 1`) would treat it as completing and phantom-emit
///   on the first tick, and the frozen power demand would be wrong. A
///   pending emission means a completed cycle's output is still undelivered —
///   compiling over it would double-count.
/// - **Intermediate factories** (frozen) may be mid-cycle *or* cleanly
///   startable. A frozen factory stuck at `remaining == 0` that cannot start
///   has an ambiguous steady-state rate, so the nominal-rate balance analysis
///   would not reflect reality; reject it.
/// - **Power-online (all tiers):** every power-consuming factory must be
///   online (cycling). Compiled mode pins compile-instant demand into the
///   network accumulators (the frozen-demand contract), so an offline
///   consumer would under-count the segment's steady-state draw on a shared
///   network for the whole compiled window. Executed factories are online
///   whenever strictly mid-cycle; this clause bites exactly the
///   idle-but-startable consumer window (a transient — retry after it
///   starts).
///
/// **Compile-time-only check.** Asked once at compile; the answer is then
/// thrown away. Exit factories explicitly skip the input check at *runtime*
/// (their inputs are intra-segment intermediate flow trusted by the balance
/// validator); source factories' external-input availability is rechecked
/// dynamically inside `run_compiled` (`SourceInputDepleted`). Don't refactor
/// this into a runtime gate.
fn validate_factory_readiness(
    segment: &Segment,
    executed_set: &HashSet<FactoryId>,
    slot_limit_registry: &SlotLimitConfigRegistry,
) -> Vec<ValidationError> {
    let mut errors = Vec::new();

    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        // Skip tombstoned slots. A dead slot carries stale cycle state
        // (`remove()` resets the config but not `remaining_ticks_in_cycle`), so
        // without this guard a factory removed while idle (`remaining == 0`)
        // would trip the executed-tier `ExecutedFactoryNotSteadyState` check
        // and reject an otherwise-eligible compile citing a factory that no
        // longer exists.
        if !segment.factory_arrays().is_valid(fid) {
            continue;
        }
        let remaining = segment.factory_arrays().remaining_ticks_in_cycle(fid);

        // Power-online clause (all tiers): frozen demand pins each factory's
        // compile-instant online state for the whole compiled window.
        if let Some(config) = segment.factory_arrays().config(fid)
            && matches!(config.power_role, PowerRole::Consumer { .. })
            && !segment.factory_arrays().is_online(fid)
        {
            errors.push(ValidationError::FactoryOffline { factory: fid });
        }

        if executed_set.contains(&fid) {
            // Strict tier: mid-cycle, no pending emission.
            if segment.has_emission_pending(fid) {
                errors.push(ValidationError::ExecutedFactoryNotSteadyState {
                    factory: fid,
                    emission_pending: true,
                });
            } else if remaining == 0 {
                errors.push(ValidationError::ExecutedFactoryNotSteadyState {
                    factory: fid,
                    emission_pending: false,
                });
            }
            continue;
        }

        // Intermediate tier: mid-cycle is fine.
        if remaining > 0 {
            continue;
        }

        // Idle intermediate: must be cleanly startable.
        if let Some(config) = segment.factory_arrays().config(fid) {
            let slot_limit_config =
                slot_limit_registry.get(segment.factory_arrays().slot_limit_config_id(fid));
            let can_start = segment.factory_arrays().can_start_cycle(
                fid,
                config.input_requirements(),
                config.output_products(),
                segment.connection_buffers(),
                slot_limit_config,
            );

            if !can_start {
                let missing_inputs: Vec<(ItemType, u16, u16)> = config
                    .input_requirements()
                    .iter()
                    .map(|req| (req.item_type, req.quantity, 0u16))
                    .collect();

                if !missing_inputs.is_empty() {
                    errors.push(ValidationError::FactoryNotReady {
                        factory: fid,
                        missing_inputs,
                    });
                }
            }
        }
    }

    errors
}

/// Returns the factories that have at least one graph edge to or from a
/// storage. These do external I/O and therefore run during compiled execution
/// (see the classification comment in `validate_compilation_eligibility`).
fn storage_touching_factories(segment: &Segment) -> Vec<FactoryId> {
    let mut set: HashSet<FactoryId> = HashSet::new();
    for edge in segment.graph_edges() {
        let from = edge.from.as_ref().map(|e| e.node());
        let to = edge.to.as_ref().map(|e| e.node());
        // Factory → Storage (external output) or Storage → Factory (external input).
        if let (Some(GraphNode::Factory(fid)), Some(GraphNode::Storage(_))) = (from, to) {
            set.insert(fid);
        }
        if let (Some(GraphNode::Storage(_)), Some(GraphNode::Factory(fid))) = (from, to) {
            set.insert(fid);
        }
    }
    let mut out: Vec<FactoryId> = set.into_iter().collect();
    out.sort_by_key(|f| f.idx());
    out
}

/// Returns `true` if the factory has fluid I/O but zero item inputs AND zero
/// item outputs — a fluid-to-fluid converter.
///
/// Such a factory has no belt edges, so `FlowGraph` sees it as an isolated node
/// that classifies as *both* a graph source and a graph dest (→ executed → D1
/// reject). D4 excludes it from those executed terms so it classifies
/// intermediate. Scoped to fluid-bearing factories only — a degenerate
/// no-item-no-fluid factory keeps today's (executed) behavior.
fn is_pure_fluid_converter(segment: &Segment, fid: FactoryId) -> bool {
    let Some(config) = segment.factory_arrays().config(fid) else {
        return false;
    };
    if config.fluid_inputs.is_empty() && config.fluid_outputs.is_empty() {
        return false;
    }
    // Item-recipe-free: no item inputs and no item outputs. A fluid-bearing
    // factory always carries a recipe (fluid I/O is set from the recipe), so a
    // `None` recipe here is unreachable — treat it as not-a-converter.
    match &config.recipe {
        Some(recipe) => recipe.input_requirements.is_empty() && recipe.output_products.is_empty(),
        None => false,
    }
}

/// Fluid-layer compilation guards: the D1 executed-fluid reject, the D3
/// per-network sustainability law + pool-capacity floor, and the D5
/// satisfaction + detached-port readiness checks.
///
/// v1 compiled mode freezes the entire fluid layer (pools, satisfaction,
/// buffers) for free — `run_compiled` never touches fluid state. That freeze is
/// observationally sound only when every fluid-touching factory is a frozen
/// *intermediate* on a network whose rates would have sustained every consumer
/// at nominal forever. These guards enforce exactly that.
///
/// The law compares inflow against **effective** demand: an inert
/// consumer (fluid input, no item I/O, no fluid outputs) never cycles at
/// runtime, so its config demand is excluded — and any network with net flow
/// (`S + P != effective C`, including source-only pool-fill) rejects.
///
/// Rates are **exact rationals** (`vpc/tpc` accumulated by cross-multiplication,
/// the `ThroughputRate` pattern from the item balance) — never the ceiled
/// fixed-point `fluid_rate_per_tick`, whose rounding breaks exactness. Rows are
/// enumerated via factory ownership (`fluid_consumer_ids`/`fluid_producer_ids`)
/// with a `debug_assert!` that each row's vpc matches the config, so the
/// row-basis (law) and config-basis (D1 classification) cannot silently diverge.
fn validate_fluid_networks(
    segment: &Segment,
    executed_set: &HashSet<FactoryId>,
) -> Vec<ValidationError> {
    let factory_arrays = segment.factory_arrays();
    let buffers = segment.fluid_buffers();

    // Per-network exact-rational rate accumulators over live attached rows,
    // keyed by network id (lookup/membership only — never iterated for output).
    // The error-list ordering is fixed by the `fluid_network_ids()` and
    // `0..factory_arrays.len()` loops below, not by these containers.
    let mut cons_rate: BTreeMap<FluidNetworkId, ThroughputRate> = BTreeMap::new();
    let mut prod_rate: BTreeMap<FluidNetworkId, ThroughputRate> = BTreeMap::new();
    let mut networks_with_consumers: BTreeSet<FluidNetworkId> = BTreeSet::new();

    let mut executed_fluid: Vec<FactoryId> = Vec::new();
    let mut detached: Vec<FactoryId> = Vec::new();

    for fid_idx in 0..factory_arrays.len() {
        let fid = FactoryId::new(fid_idx as u16);
        if !factory_arrays.is_valid(fid) {
            continue;
        }
        let Some(config) = factory_arrays.config(fid) else {
            continue;
        };
        if config.fluid_inputs.is_empty() && config.fluid_outputs.is_empty() {
            continue;
        }

        // D1: an executed factory with fluid I/O rejects.
        if executed_set.contains(&fid) {
            executed_fluid.push(fid);
        }

        let tpc = factory_arrays.ticks_per_cycle(fid) as u64;
        let mut factory_detached = false;

        // Effective demand: a consumer row on an *inert* factory — a
        // pure-fluid converter with no fluid outputs, i.e. a fluid input and
        // nothing else — contributes ZERO drain. Nothing ever drives such a
        // factory's cycle (item arrivals wake item-recipe factories; fluid-out
        // converters cycle to fill their output buffers), so its config `vpc`
        // is fictional demand: counting it toward the law would let a passive
        // source fill the pool unopposed in interpreted mode while compiled
        // freezes `pool_level` — the same unbounded divergence class as the
        // fixed `P==0 ∧ S>C` false-accept, via a config that *looks* balanced.
        // Factories with item inputs DO cycle (belt-driven, at the nominal
        // rate the item balance guarantees) — their fluid demand is real.
        let inert_consumer =
            is_pure_fluid_converter(segment, fid) && config.fluid_outputs.is_empty();

        // Consumers. `vpc` comes from the row basis; assert config coherence.
        for (i, &cid) in factory_arrays.fluid_consumer_ids(fid).iter().enumerate() {
            let vpc = buffers.consumer_volume_per_cycle(cid) as u64;
            debug_assert_eq!(
                config
                    .fluid_inputs
                    .get(i)
                    .map(|b| b.volume_per_cycle as u64),
                Some(vpc),
                "fluid consumer row vpc diverges from config: factory {fid:?} slot {i}"
            );
            match buffers.consumer_network_id(cid) {
                Some(nid) => {
                    // The attached-row fact (D5 satisfaction scope) and the
                    // detached check below stay demand-independent.
                    networks_with_consumers.insert(nid);
                    if !inert_consumer {
                        let entry = cons_rate.entry(nid).or_insert_with(ThroughputRate::zero);
                        *entry = entry.add(&ThroughputRate::new(vpc, tpc));
                    }
                }
                None => factory_detached = true,
            }
        }

        // Producers. The producer row stores no tpc; use the factory cycle,
        // matching the runtime rate reporter (`collect_fluid_production_online`).
        for (i, &pid) in factory_arrays.fluid_producer_ids(fid).iter().enumerate() {
            let vpc = buffers.producer_volume_per_cycle(pid) as u64;
            debug_assert_eq!(
                config
                    .fluid_outputs
                    .get(i)
                    .map(|b| b.volume_per_cycle as u64),
                Some(vpc),
                "fluid producer row vpc diverges from config: factory {fid:?} slot {i}"
            );
            match buffers.producer_network_id(pid) {
                Some(nid) => {
                    let entry = prod_rate.entry(nid).or_insert_with(ThroughputRate::zero);
                    *entry = entry.add(&ThroughputRate::new(vpc, tpc));
                }
                None => factory_detached = true,
            }
        }

        if factory_detached {
            detached.push(fid);
        }
    }

    let mut errors = Vec::new();

    if !executed_fluid.is_empty() {
        executed_fluid.sort_by_key(|f| f.idx());
        errors.push(ValidationError::FluidExecutedFactoriesInCompiledSegment {
            factories: executed_fluid,
        });
    }
    if !detached.is_empty() {
        // Already in FactoryId order (0..n loop).
        errors.push(ValidationError::FluidPortDetached {
            factories: detached,
        });
    }

    // Per-network sustainability law + pool-capacity floor + satisfaction.
    let mut unbalanced: Vec<FluidNetworkId> = Vec::new();
    let mut low_capacity: Vec<FluidNetworkId> = Vec::new();
    let mut unsatisfied: Vec<FluidNetworkId> = Vec::new();

    for nid in segment.fluid_network_ids() {
        let Some(network) = segment.fluid_network(nid) else {
            continue;
        };
        let c = cons_rate
            .get(&nid)
            .copied()
            .unwrap_or_else(ThroughputRate::zero);
        let p = prod_rate
            .get(&nid)
            .copied()
            .unwrap_or_else(ThroughputRate::zero);
        // S = Σ passive-source rates (mB/tick, exact integer → rate/1).
        let s = ThroughputRate::items_per_tick(network.passive_production() as u64);

        // Unified sustainability law: ANY fluid activity on the
        // network — inflow (passive sources + producers) or *effective*
        // consumer demand (`c` excludes inert consumers, see the accumulation
        // loop) — must balance EXACTLY: `S + P == C`. Surplus is not benign —
        // `update_pool` fills the pool from sources/producers unconditionally
        // until it clamps at capacity (producer surplus additionally backs up
        // into producer buffers → output-block → stall), while compiled mode
        // freezes `pool_level`, so any net-flow network diverges without
        // bound (interpreted fills to cap; compiled stays frozen). Deficit
        // brownouts consumers. Only the net-zero steady state is freeze-sound.
        // The activity gate (vs. the old `P > 0` / `C > 0` branches) also
        // rejects the degenerate source-only network — S > 0 with no
        // effective drain fills a tank interpreted-side while compiled
        // freezes it.
        let inflow = s.add(&p);
        if inflow.items > 0 || c.items > 0 {
            let balanced = inflow.can_satisfy(&c) && c.can_satisfy(&inflow);
            if !balanced {
                unbalanced.push(nid);
            }
        }
        if p.items > 0 {
            // Static pool-capacity floor: the pool is the transfer medium; a
            // tankless producer-fed network can never drain a producer buffer.
            // Require capacity >= ceil(one tick of total inflow).
            let inflow_per_tick = if inflow.per_ticks == 0 {
                0
            } else {
                inflow.items.div_ceil(inflow.per_ticks)
            };
            if (network.pool_capacity() as u64) < inflow_per_tick {
                low_capacity.push(nid);
            }
        }

        // D5 satisfaction: a network with >= 1 attached consumer row must be
        // sustaining consumers at nominal at compile time (the fluid mirror of
        // `FactoryOffline`). Frozen while compiled → restore-assert invariant.
        if networks_with_consumers.contains(&nid) && network.satisfaction() < FLUID_SCALE {
            unsatisfied.push(nid);
        }
    }

    if !unbalanced.is_empty() {
        errors.push(ValidationError::FluidNetworkUnbalanced {
            networks: unbalanced,
        });
    }
    if !low_capacity.is_empty() {
        errors.push(ValidationError::FluidPoolCapacityInsufficient {
            networks: low_capacity,
        });
    }
    if !unsatisfied.is_empty() {
        errors.push(ValidationError::FluidNetworkUnsatisfied {
            networks: unsatisfied,
        });
    }

    errors
}

/// The belt wake-handshake round-trip period. After routing, a router wakes its
/// upstream/downstream belts at `current_tick + 1`
/// (`segment::scalar_exec::run_router_buffer_scalar`), so a contested branch
/// completes a supply round-trip every two ticks and sustains at most one item
/// per period. This is the per-branch throughput cap the
/// `PriorityBranchThroughputExceeded` check enforces on a priority-bearing
/// router — a named mechanism, not a magic number.
pub const ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS: u64 = 2;

/// Priority-router compile eligibility — the successor to the old blanket
/// priority-port reject. Instead of rejecting every priority port wholesale, it
/// admits the measured envelope where a priority-bearing router's interpreted
/// steady state matches compiled-at-nominal, and rejects the rest narrowly and
/// diagnosably. Any priority port of *either* direction makes a router
/// **priority-bearing**.
///
/// The checks (all iteration anchored on the flow graph's / segment's edge Vec
/// order so the first wire-carried `CompileRejected` is peer-identical):
/// - `PriorityOutputSinkStarvation` — a priority output to a storage with a
///   demanded sibling: the non-back-pressuring sink absorbs the whole priority
///   branch and starves the sibling (a model-independent steal).
/// - `PriorityOutputUnbackpressured` — a priority output to a factory whose
///   per-item slot limit is unlimited for a flowing item, with a demanded
///   sibling: no back-pressure ⇒ the unlimited-buffer starvation regime. A
///   priority output to a logistics port reuses this variant (port
///   back-pressure is unmodeled; the port relaxation is future work).
/// - `PriorityBranchThroughputExceeded` — any output edge of a priority-bearing
///   router whose attributed flow exceeds one item per
///   `ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS`. A priority *input* alone makes the
///   router priority-bearing, so an admitted priority-input router's output
///   branches are still capped.
/// - `PriorityTargetContended` — a priority output whose (non-storage) target
///   has another internal supplier converging on it (the oscillation driver
///   behind every measured priority-vs-round-robin divergence).
fn validate_priority_router_eligibility(
    segment: &Segment,
    flow_graph: &FlowGraph,
    slot_limit_registry: &SlotLimitConfigRegistry,
) -> Vec<ValidationError> {
    // Priority-bearing routers: ≥1 priority port of EITHER direction.
    let mut priority_bearing: HashSet<RouterId> = HashSet::new();
    for edge in segment.graph_edges() {
        for endpoint in [edge.from.as_ref(), edge.to.as_ref()].into_iter().flatten() {
            if let GraphNode::Router(rid) = endpoint.node()
                && matches!(
                    endpoint.kind(),
                    GraphConnectionKind::RouterPriorityInput
                        | GraphConnectionKind::RouterPriorityOutput
                )
            {
                priority_bearing.insert(rid);
            }
        }
    }
    if priority_bearing.is_empty() {
        return Vec::new();
    }

    let mut errors = Vec::new();

    // Per-edge, per-item attributed flow (one computation; the aggregate a
    // router-output edge carries is the sum of its per-item entries — the
    // factory→storage external-output override never applies to a router edge).
    let item_flow = flow_graph.assign_edge_item_flows();
    let edge_total = |i: usize| {
        item_flow[i]
            .values()
            .fold(ThroughputRate::zero(), |acc, r| acc.add(r))
    };
    let mut belt_to_flow_idx: HashMap<BeltId, usize> = HashMap::new();
    for (i, e) in flow_graph.edges().iter().enumerate() {
        belt_to_flow_idx.insert(e.belt, i);
    }

    // Branch-flow cap: every output edge of a priority-bearing router, in
    // flow-graph edge Vec order (`PriorityBranchThroughputExceeded`).
    let cap = ThroughputRate::new(1, ROUTER_OUTPUT_WAKE_ROUNDTRIP_TICKS);
    for (i, edge) in flow_graph.edges().iter().enumerate() {
        if let GraphNode::Router(rid) = edge.from
            && priority_bearing.contains(&rid)
        {
            let flow = edge_total(i);
            if !cap.can_satisfy(&flow) {
                errors.push(ValidationError::PriorityBranchThroughputExceeded {
                    router: rid,
                    belt: edge.belt,
                    required: flow,
                });
            }
        }
    }

    // Per output edge of a priority-bearing router, in segment edge Vec order:
    // the sink-steal check applies to output edges of EVERY port kind (a
    // storage sink absorbs whatever reaches it regardless of which kind of
    // port feeds it, and the interpreted split routes real flow onto that
    // branch that the flow model attributes as zero — on a priority-bearing
    // router the admitted-class fidelity contract requires rejecting the
    // shape; round-robin-only routers keep the modeled baseline, whose
    // storage-share gap is tracked as its own flow-model issue). The
    // unbackpressured-target and target-contention checks stay
    // priority-output-only (their mechanisms — no back-pressure reaching the
    // preferring port, and the win/spill oscillation — are properties of a
    // *priority* branch).
    for edge in segment.graph_edges() {
        let (Some(from), Some(to)) = (edge.from.as_ref(), edge.to.as_ref()) else {
            continue;
        };
        let GraphNode::Router(rid) = from.node() else {
            continue;
        };
        let is_output = matches!(
            from.kind(),
            GraphConnectionKind::RouterPriorityOutput | GraphConnectionKind::RouterRrOutput
        );
        if !is_output || !priority_bearing.contains(&rid) {
            continue;
        }
        let is_priority_output = from.kind() == GraphConnectionKind::RouterPriorityOutput;
        let router = GraphNode::Router(rid);
        let target = to.node();

        let carried = router_incoming_items(flow_graph, &item_flow, router);
        let demanded_sibling = router_has_demanded_sibling(flow_graph, router, edge.belt, &carried);

        match target {
            GraphNode::Storage(_) => {
                // Any output kind (see the loop comment). Target contention is
                // N/A here — a non-back-pressuring storage sink is the
                // sink-steal's domain, not the oscillation driver's.
                if demanded_sibling {
                    errors.push(ValidationError::PriorityOutputSinkStarvation {
                        router: rid,
                        belt: edge.belt,
                    });
                }
            }
            GraphNode::Factory(fid) if is_priority_output => {
                // Unbackpressured target: some flowing item's per-item slot
                // limit resolves to unlimited (no runtime back-pressure) on a
                // demanded router.
                //
                // The factory-level config id is read as the input-buffer
                // back-pressure config: sound because factory input buffers are
                // pre-allocated from the factory spec's config id and resolve
                // it fresh from the factory each run — there is no per-buffer
                // config id to desynchronize. A future per-input-buffer
                // reassign op (the slot-bank/storage siblings have one) would
                // break this proxy and must extend this read (and the
                // slot-limit-raise decompile hook) to the per-buffer config.
                if demanded_sibling && let Some(&idx) = belt_to_flow_idx.get(&edge.belt) {
                    let config_id = segment.factory_arrays().slot_limit_config_id(fid);
                    let unbackpressured = item_flow[idx].iter().any(|(&it, rate)| {
                        rate.items > 0
                            && slot_limit_registry
                                .try_get(config_id)
                                .map_or(u16::MAX, |c| c.get(it))
                                == u16::MAX
                    });
                    if unbackpressured {
                        errors.push(ValidationError::PriorityOutputUnbackpressured {
                            router: rid,
                            belt: edge.belt,
                        });
                    }
                }
                // Target contention: another internal supplier converges on it.
                if target_has_other_internal_supplier(segment, target, edge.belt) {
                    errors.push(ValidationError::PriorityTargetContended {
                        router: rid,
                        target: target.to_node_id(),
                    });
                }
            }
            GraphNode::Port(_) if is_priority_output => {
                // Port back-pressure is unmodeled ⇒ treat a demanded priority →
                // port like an unbackpressured factory target.
                if demanded_sibling {
                    errors.push(ValidationError::PriorityOutputUnbackpressured {
                        router: rid,
                        belt: edge.belt,
                    });
                }
                if target_has_other_internal_supplier(segment, target, edge.belt) {
                    errors.push(ValidationError::PriorityTargetContended {
                        router: rid,
                        target: target.to_node_id(),
                    });
                }
            }
            // Round-robin output edges to factory/port targets: the
            // priority-branch mechanisms don't apply; the branch-flow cap
            // above is what bounds them.
            GraphNode::Factory(_) | GraphNode::Port(_) => {}
            GraphNode::Router(_) => {
                // Router→router edges are mutation-API-forbidden — no case.
            }
        }
    }

    errors
}

/// Item types with positive attributed flow on any edge feeding `router`.
fn router_incoming_items(
    flow_graph: &FlowGraph,
    item_flow: &[BTreeMap<ItemType, ThroughputRate>],
    router: GraphNode,
) -> BTreeSet<ItemType> {
    let mut items = BTreeSet::new();
    for (i, edge) in flow_graph.edges().iter().enumerate() {
        if edge.to == router {
            for (&it, rate) in &item_flow[i] {
                if rate.items > 0 {
                    items.insert(it);
                }
            }
        }
    }
    items
}

/// True if `router` has an output edge other than `priority_belt` whose target
/// draws positive downstream demand for some item the router carries.
fn router_has_demanded_sibling(
    flow_graph: &FlowGraph,
    router: GraphNode,
    priority_belt: BeltId,
    carried: &BTreeSet<ItemType>,
) -> bool {
    for edge in flow_graph.outgoing_edges(router) {
        if edge.belt == priority_belt {
            continue;
        }
        for &it in carried {
            if flow_graph.downstream_demand(edge.to, it).items > 0 {
                return true;
            }
        }
    }
    false
}

/// True if `target` has an incoming *internal* edge other than `priority_belt`.
/// A converging factory / router / port supplier is the oscillation driver;
/// external storage inputs are finite reservoirs, not converging rate suppliers,
/// so they are excluded (and a storage + router into one executed factory input
/// is already `MixedExternalInternalIO`-rejected).
fn target_has_other_internal_supplier(
    segment: &Segment,
    target: GraphNode,
    priority_belt: BeltId,
) -> bool {
    for edge in segment.graph_edges() {
        if edge.belt == priority_belt {
            continue;
        }
        let (Some(from), Some(to)) = (edge.from.as_ref(), edge.to.as_ref()) else {
            continue;
        };
        if to.node() == target && !matches!(from.node(), GraphNode::Storage(_)) {
            return true;
        }
    }
    false
}

/// Rejects a segment that has any dangling belt (exactly one endpoint
/// connected). A half-connected belt is a cross-segment seam or a dead-end
/// whose flow compiled mode cannot model: an outbound dangling edge would let a
/// producer compile-and-freeze while its real downstream starves; an inbound
/// one has no modeled supply. Fully-disconnected belts (both ends `None`)
/// carry no flow and are ignored.
fn validate_no_cross_segment_flow(segment: &Segment) -> Vec<ValidationError> {
    let mut belts: Vec<BeltId> = segment
        .graph_edges()
        .iter()
        .filter(|e| e.from.is_some() != e.to.is_some())
        .map(|e| e.belt)
        .collect();
    if belts.is_empty() {
        return Vec::new();
    }
    belts.sort_by_key(|b| b.idx());
    vec![ValidationError::CrossSegmentFlowInCompiledSegment { belts }]
}

/// Rejects a segment where any *intermediate* (frozen) factory carries research
/// contributions. A frozen factory never completes a cycle during compiled
/// execution, so its research would silently stop accruing. Executed factories
/// accrue correctly in `run_compiled`, so they are exempt.
fn validate_no_research_intermediates(
    segment: &Segment,
    executed_set: &HashSet<FactoryId>,
) -> Vec<ValidationError> {
    let mut factories = Vec::new();
    for fid_idx in 0..segment.factory_arrays().len() {
        let fid = FactoryId::new(fid_idx as u16);
        if executed_set.contains(&fid) {
            continue;
        }
        if let Some(config) = segment.factory_arrays().config(fid)
            && !config.research_contributions().is_empty()
        {
            factories.push(fid);
        }
    }
    if factories.is_empty() {
        return Vec::new();
    }
    vec![ValidationError::ResearchIntermediateInCompiledSegment { factories }]
}
