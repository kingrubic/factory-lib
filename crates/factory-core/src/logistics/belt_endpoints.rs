//! Belt execution protocol types: endpoints, classification enums, and result types.
//!
//! These types define the interface between belts and the segment execution system.
//! They are separate from the `Belt` data structure itself to keep concerns focused.

use crate::logistics::buffer::{BeltSink, BeltSource, ItemBufferBeltSink};
use crate::logistics::config::StackSizeConfig;
use crate::logistics::storage::StorageBeltSink;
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
#[derive(Debug, Default)]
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
}

// ============================================================================
// Belt Endpoints
// ============================================================================

/// The output (sink) side of a belt endpoint.
///
/// Encodes the buffer-vs-storage distinction at the type level:
/// - `Buffer` wraps a connection buffer (`InputStackBuffer`, `InputItemBuffer`)
/// - `Storage` wraps a `StorageBeltSink` which pairs a `&mut Storage` with its
///   required `SlotLimitConfigRegistry`
///
/// This makes it impossible to use a Storage sink without providing the registry.
pub enum SinkEndpoint<'a> {
    /// No output connection (dangling belt end or disconnected).
    Disconnected,
    /// Output goes to a connection buffer (router input or stack buffer).
    Buffer(&'a mut dyn BeltSink),
    /// Output goes to an item buffer (factory/station input, config-aware).
    ItemBuffer(ItemBufferBeltSink<'a>),
    /// Output goes to a storage container (requires registry for slot limits).
    Storage(StorageBeltSink<'a>),
}

impl<'a> SinkEndpoint<'a> {
    /// Returns the sink as a `&mut dyn BeltSink`, or `None` if disconnected.
    pub fn as_sink_mut(&mut self) -> Option<&mut dyn BeltSink> {
        match self {
            SinkEndpoint::Disconnected => None,
            SinkEndpoint::Buffer(b) => Some(&mut **b),
            SinkEndpoint::ItemBuffer(b) => Some(b),
            SinkEndpoint::Storage(s) => Some(s),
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
            SinkEndpoint::Buffer(_) => write!(f, "Buffer(..)"),
            SinkEndpoint::ItemBuffer(_) => write!(f, "ItemBuffer(..)"),
            SinkEndpoint::Storage(_) => write!(f, "Storage(..)"),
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
