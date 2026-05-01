//! Belt execution protocol types: endpoints, classification enums, and result types.
//!
//! These types define the interface between belts and the segment execution system.
//! They are separate from the `Belt` data structure itself to keep concerns focused.

use crate::logistics::buffer::{BeltSink, BeltSource, InputItemBuffer, InputStackBuffer};
use crate::logistics::config::{SlotLimitConfig, StackSizeConfig};
use crate::logistics::{Stack, Storage};
use factory_types::{BeltId, TICK_NEVER, Ticks};
use std::fmt;

// ============================================================================
// Belt Batch Classification
// ============================================================================

/// Quick belt state classification (no endpoint info needed).
///
/// Used as the first step in batch classification to quickly bucket belts
/// before considering endpoint configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeltBasicState {
    /// Belt has no items.
    Empty,
    /// Belt has items, but none at the front (empty_space_front > 0).
    HasItems,
    /// Belt has an item at the front (empty_space_front == 0).
    ItemAtFront,
}

/// Belt execution state for batch classification.
///
/// Belts are classified each tick to group those with the same execution
/// requirements, enabling batch processing for cache-efficient execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeltBatchClassification {
    /// Empty belt, no input source → sleep immediately.
    /// Conditions: items.is_empty() && no input endpoint && not a router input.
    EmptyNoInput,

    /// Empty belt, has input source → may receive items.
    /// Conditions: items.is_empty() && has input endpoint (or router input).
    EmptyWithInput,

    /// Has items, can advance internally (no I/O this tick).
    /// Conditions: has items, empty_space_front > 0, no endpoints or router connections.
    CanAdvanceInternal,

    /// Has endpoints (input/output/router) and needs full endpoint run.
    /// Conditions: has items (not at front) OR empty with input endpoint.
    NeedsEndpointRun,

    /// Has items at front, needs output drain → I/O required.
    /// Conditions: empty_space_front == 0 && has output endpoint.
    NeedsOutputDrain,

    /// Items at front but no output → stalled.
    /// Conditions: empty_space_front == 0 && no output endpoint.
    StalledNoOutput,

    /// Complex state requiring scalar execution.
    /// Conditions: SCC membership, router contention, endpoint conflicts.
    NeedsScalar,
}

// ============================================================================
// Result Types
// ============================================================================

/// Result from advancing a belt internally (no endpoint I/O).
#[derive(Debug, Clone, Copy)]
pub struct BeltAdvanceResult {
    /// Absolute tick when this belt should next run.
    /// Uses `TICK_NEVER` if no wake is scheduled.
    pub wake_at_tick: Ticks,
    /// Whether an item newly reached the front (for downstream wake).
    pub item_newly_at_front: bool,
    /// Whether space newly opened at the back (for upstream wake).
    pub space_newly_at_back: bool,
}

impl Default for BeltAdvanceResult {
    fn default() -> Self {
        Self {
            wake_at_tick: TICK_NEVER,
            item_newly_at_front: false,
            space_newly_at_back: false,
        }
    }
}

/// Result of batch belt classification.
#[derive(Debug, Default, Clone)]
pub struct BeltClassificationResult {
    /// Belts that are sleeping (not awake).
    pub sleeping: Vec<BeltId>,
    /// Empty belts with no input (can sleep).
    pub empty_no_input: Vec<BeltId>,
    /// Empty belts with input (may receive items).
    pub empty_with_input: Vec<BeltId>,
    /// Belts that can advance internally (batchable).
    pub can_advance: Vec<BeltId>,
    /// Belts that must run full endpoint logic (batchable if conflict-free).
    pub needs_endpoint_run: Vec<BeltId>,
    /// Belts needing output drain (I/O required).
    pub needs_output: Vec<BeltId>,
    /// Belts stalled at front (no output).
    pub stalled: Vec<BeltId>,
    /// Belts needing scalar execution.
    pub scalar: Vec<BeltId>,
}

impl BeltClassificationResult {
    /// Clears all vectors without deallocating, preserving capacity for reuse.
    pub fn clear(&mut self) {
        self.sleeping.clear();
        self.empty_no_input.clear();
        self.empty_with_input.clear();
        self.can_advance.clear();
        self.needs_endpoint_run.clear();
        self.needs_output.clear();
        self.stalled.clear();
        self.scalar.clear();
    }
}

/// Result from running a belt with external sleep state (SoA pattern).
#[derive(Debug, Clone, Copy)]
pub struct BeltRunResult {
    /// Whether the belt transferred items or changed state meaningfully.
    pub transferred: bool,
    /// Absolute tick when this belt should next run.
    /// Uses `TICK_NEVER` if no wake is scheduled.
    pub wake_at_tick: Ticks,
    /// Whether an item newly reached the front (for downstream wake).
    pub item_newly_at_front: bool,
    /// Whether space newly opened at the back (for upstream wake).
    pub space_newly_at_back: bool,
    /// Whether the output endpoint blocked (buffer full, filter rejection, etc.).
    /// When true, `wake_at_tick` is set to `TICK_NEVER` so the belt sleeps
    /// until event-woken rather than busy-waiting.
    pub output_blocked: bool,
    /// Whether items were pulled from the source (back) buffer this tick.
    pub back_consumed: bool,
    /// Whether the source buffer's wake threshold was crossed (one-shot).
    /// Set externally after belt execution by checking the source buffer.
    pub back_threshold_crossed: bool,
    /// Whether the sink buffer has an active input wake threshold.
    /// When true, `transferred`-based wakes are suppressed in favor of threshold-based wakes.
    pub front_has_threshold: bool,
    /// Whether the sink buffer's input wake threshold was crossed (one-shot).
    /// Set externally after belt execution by checking the sink buffer.
    pub front_threshold_crossed: bool,
}

// ============================================================================
// Belt Endpoints
// ============================================================================

/// The output (sink) side of a belt endpoint.
///
/// Each variant captures the concrete type plus any config needed for correct
/// item acceptance. Config resolution happens at construction time (in
/// `make_sink_endpoint` / `endpoints_for_buffer_refs`), so callers of
/// `try_accept_stack` never need to worry about limit resolution.
pub enum SinkEndpoint<'a> {
    /// No output connection (dangling belt end or disconnected).
    Disconnected,
    /// Output goes to a router input (single-stack passthrough, no config needed).
    StackBuffer(&'a mut InputStackBuffer),
    /// Output goes to a factory/station input buffer (config-aware slot limits).
    ItemBuffer {
        buffer: &'a mut InputItemBuffer,
        config: &'a SlotLimitConfig,
    },
    /// Output goes to a storage container (config-aware slot limits).
    Storage {
        storage: &'a mut Storage,
        config: &'a SlotLimitConfig,
    },
}

impl SinkEndpoint<'_> {
    /// Tries to accept a stack into this endpoint.
    ///
    /// Returns `None` if disconnected, otherwise the leftover item count
    /// (0 = fully accepted, `stack.item_count` = fully rejected).
    ///
    /// Per-item-type slot limits are resolved automatically.
    #[inline]
    pub fn try_accept_stack(&mut self, stack: &Stack) -> Option<u16> {
        match self {
            Self::Disconnected => None,
            Self::StackBuffer(b) => Some(b.try_accept_stack(stack)),
            Self::ItemBuffer { buffer, config } => Some(buffer.try_accept_stack(stack, config)),
            Self::Storage { storage, config } => {
                Some(storage.try_accept_stack_with_config(stack, config))
            }
        }
    }

    /// Returns `true` if this endpoint has no output connection.
    pub fn is_disconnected(&self) -> bool {
        matches!(self, SinkEndpoint::Disconnected)
    }
}

impl fmt::Debug for SinkEndpoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SinkEndpoint::Disconnected => write!(f, "Disconnected"),
            SinkEndpoint::StackBuffer(_) => write!(f, "StackBuffer(..)"),
            SinkEndpoint::ItemBuffer { .. } => write!(f, "ItemBuffer(..)"),
            SinkEndpoint::Storage { .. } => write!(f, "Storage(..)"),
        }
    }
}

/// Endpoints used when running a belt. Endpoints are borrowed from upstream/downstream
/// components rather than owned by the belt.
pub struct BeltEndpoints<'a> {
    /// Source of items for the belt (where items come from).
    pub input: Option<&'a mut dyn BeltSource>,
    /// Sink for items from the belt (where items go to).
    pub output: SinkEndpoint<'a>,
    /// Global stack size configuration (for output stack sizes on belt sources).
    pub stack_size_config: &'a StackSizeConfig,
}

impl<'a> BeltEndpoints<'a> {
    pub fn new(
        input: Option<&'a mut dyn BeltSource>,
        output: SinkEndpoint<'a>,
        stack_size_config: &'a StackSizeConfig,
    ) -> Self {
        Self {
            input,
            output,
            stack_size_config,
        }
    }

    pub fn disconnected(stack_size_config: &'a StackSizeConfig) -> Self {
        Self {
            input: None,
            output: SinkEndpoint::Disconnected,
            stack_size_config,
        }
    }
}
