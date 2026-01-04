//! Router system for merging and splitting item flows between belts.
//!
//! Routers are graph nodes that connect to belts via single-item connection buffers.
//! They route items from input buffers to output buffers based on configurable priority
//! and round-robin rules.
//!
//! # Architecture
//!
//! - **RouterArrays**: SoA storage for router configuration and state (segment-local)
//! - **ConnectionBufferArrays**: Unified pool for all connection buffers (in segment)
//! - **InputStackBuffer / OutputStackBuffer**: Single-stack buffers for router connections
//! - **Router**: Temporary execution type for buffer-to-buffer routing
//! - Routers use timed wakes via `wake_at_tick` and sleep when inputs are empty or outputs are full
//!
//! # Buffer Model
//!
//! Each router connection has a single-item buffer:
//! - Input buffers receive items from upstream belts
//! - Output buffers hold items for downstream belts
//! - Routers transfer items between their input and output buffers
//!
//! This design makes routers proper graph nodes, enabling router-to-router chains (manifolds).
//!
//! # Priority System
//!
//! Routers process items in three phases per tick:
//!
//! 1. **Priority inputs → Priority outputs (then RR outputs)**: Process priority input buffers
//!    in order, routing items to priority outputs first, then round-robin outputs
//! 2. **RR inputs → Priority outputs**: Fill any remaining space in priority outputs using
//!    round-robin inputs
//! 3. **RR inputs → RR outputs**: Distribute remaining items from RR inputs to RR outputs
//!    using round-robin for both
//!
//! Round-robin indices persist between ticks to ensure fairness.
//!
//! # Common Patterns (using SegmentBuilder)
//!
//! ## 1:N Splitter
//! ```
//! use factory_core::utils::builders::{SegmentBuilder, RouterConnectionKind};
//!
//! // Split items from storage 0 to storages 1 and 2 (round-robin)
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(1, 100)  // Storage 0: source
//!     .storage(1000)               // Storage 1: output
//!     .storage(1000)               // Storage 2: output
//!     .connect_storage_to_router(0, 0, RouterConnectionKind::PriorityInput)
//!     .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 1)
//!     .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 2)
//!     .build();
//! ```
//!
//! ## N:1 Merger
//! ```
//! use factory_core::utils::builders::{SegmentBuilder, RouterConnectionKind};
//!
//! // Merge storages 0, 1, 2 into storage 3
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(1, 100)  // Storage 0
//!     .storage_with_items(2, 100)  // Storage 1
//!     .storage_with_items(3, 100)  // Storage 2
//!     .storage(1000)               // Storage 3: output
//!     .connect_storage_to_router(0, 0, RouterConnectionKind::RrInput)
//!     .connect_storage_to_router(1, 0, RouterConnectionKind::RrInput)
//!     .connect_storage_to_router(2, 0, RouterConnectionKind::RrInput)
//!     .connect_router_to_storage(0, RouterConnectionKind::PriorityOutput, 3)
//!     .build();
//! ```
//!
//! ## M:N Balancer
//! ```
//! use factory_core::utils::builders::{SegmentBuilder, RouterConnectionKind};
//!
//! // Balance 2 inputs to 3 outputs
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(1, 100)  // Storage 0
//!     .storage_with_items(2, 100)  // Storage 1
//!     .storage(1000)               // Storage 2
//!     .storage(1000)               // Storage 3
//!     .storage(1000)               // Storage 4
//!     .connect_storage_to_router(0, 0, RouterConnectionKind::RrInput)
//!     .connect_storage_to_router(1, 0, RouterConnectionKind::RrInput)
//!     .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 2)
//!     .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 3)
//!     .connect_router_to_storage(0, RouterConnectionKind::RrOutput, 4)
//!     .build();
//! ```
//!
//! ## Router Chain (Manifold)
//! ```
//! use factory_core::utils::builders::{SegmentBuilder, RouterConnectionKind};
//!
//! // Chain routers: Storage -> R0 -> R1 -> Storage
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(1, 100)  // Storage 0: source
//!     .storage(1000)               // Storage 1: output
//!     .connect_storage_to_router(0, 0, RouterConnectionKind::PriorityInput)
//!     .connect_routers(0, RouterConnectionKind::PriorityOutput, 1, RouterConnectionKind::PriorityInput)
//!     .connect_router_to_storage(1, RouterConnectionKind::PriorityOutput, 1)
//!     .build();
//! ```
//!
//! # Sleep/Wake Behavior
//!
//! Routers sleep when:
//! - All input buffers are empty (no items to route)
//! - All output buffers are full (nowhere to route items)
//!
//! Routers wake on:
//! - `WakeEvent::ItemsArrived` - An input buffer received an item
//! - `WakeEvent::SpaceAvailable` - An output buffer has space
//!
//! # Round-Robin Fairness
//!
//! Round-robin indices are stored in `RouterArrays` and persist between ticks, ensuring
//! fair distribution even when routers process items across multiple ticks. This prevents
//! starvation of later connections in the round-robin order.
//!
//! # Integration with Segment Execution
//!
//! Routers are executed during the segment's execution phase:
//! - `Segment::run()` executes routing for awake routers
//! - Items flow from input buffers through the router to output buffers
//! - After execution, RR indices are updated in RouterArrays
//! - Wake events are dispatched to downstream components
//!
//! See `factory-core/tests/router_tests.rs` for integration test examples.

use crate::logistics::buffer::{ConnectionBufferArrays, ConnectionBufferId};
use crate::logistics::{Belt, MultiStack};
use crate::utils::PackedBitmap;
use factory_types::{RouterId, Ticks};

// =============================================================================
// Wake Wheel Configuration
// =============================================================================

/// Size of the router timing wheel (power of 2 for fast modulo).
const ROUTER_WHEEL_SIZE: usize = 1024;

/// Mask for computing bucket index: tick & ROUTER_WHEEL_MASK.
const ROUTER_WHEEL_MASK: usize = ROUTER_WHEEL_SIZE - 1;

/// Threshold for switching from O(n) scan to O(k) wake wheel.
/// Below this, we scan all routers. Above this, we use the wheel.
pub const ROUTER_WAKE_LIST_THRESHOLD: usize = 64;

// =============================================================================
// Router Wake Wheel
// =============================================================================

/// Timing wheel for O(k) router wake processing.
///
/// Routers are inserted into buckets based on their wake tick.
/// Each tick, we process only the current bucket instead of scanning all routers.
///
/// Bucket index = tick & ROUTER_WHEEL_MASK.
/// Far-future wakes (tick > now + WHEEL_SIZE) may collide with current bucket,
/// so process_bucket() filters by actual tick.
///
/// The SoA `wake_at_tick` field remains the source of truth; the wheel is a
/// secondary index for efficient per-tick scanning.
#[derive(Debug, Clone, PartialEq)]
pub struct RouterWakeWheel {
    buckets: Box<[Vec<(Ticks, RouterId)>; ROUTER_WHEEL_SIZE]>,
}

impl Default for RouterWakeWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl RouterWakeWheel {
    /// Creates a new empty wake wheel.
    pub fn new() -> Self {
        let buckets: Vec<Vec<(Ticks, RouterId)>> =
            (0..ROUTER_WHEEL_SIZE).map(|_| Vec::new()).collect();
        Self {
            buckets: buckets.try_into().unwrap_or_else(|_| {
                // Fallback: create boxed array manually
                Box::new(std::array::from_fn(|_| Vec::new()))
            }),
        }
    }

    /// Inserts a wake entry for the given tick and router.
    /// O(1) - just pushes to the appropriate bucket.
    #[inline]
    pub fn insert(&mut self, tick: Ticks, id: RouterId) {
        let idx = (tick as usize) & ROUTER_WHEEL_MASK;
        self.buckets[idx].push((tick, id));
    }

    /// Processes a bucket for the given tick.
    ///
    /// Returns entries where `stored_tick <= now` (due entries).
    /// Entries where `stored_tick > now` (far-future) are kept in the bucket.
    ///
    /// The caller should filter the returned entries against the SoA
    /// `wake_at_tick` field to handle stale/cancelled wakes.
    pub fn process_bucket(&mut self, now: Ticks) -> Vec<(Ticks, RouterId)> {
        let idx = (now as usize) & ROUTER_WHEEL_MASK;
        let bucket = std::mem::take(&mut self.buckets[idx]);

        // Partition: due entries vs far-future entries
        let (due, keep): (Vec<_>, Vec<_>) = bucket.into_iter().partition(|(tick, _)| *tick <= now);

        // Re-store far-future entries
        self.buckets[idx] = keep;

        due
    }

    /// Returns the number of entries across all buckets (for debugging/metrics).
    #[allow(dead_code)]
    pub fn total_entries(&self) -> usize {
        self.buckets.iter().map(|b| b.len()).sum()
    }
}

// =============================================================================
// Router Port Kind
// =============================================================================

/// Distinguishes priority from round-robin router ports.
///
/// Used to identify which type of connection to access when getting
/// buffer references from routers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RouterPortKind {
    /// Priority port (processed/filled first, in order).
    Priority,
    /// Round-robin port (processed/filled after priority, round-robin).
    RoundRobin,
}

// =============================================================================
// Router Execution Types
// =============================================================================

/// Router execution state for batch classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouterBatchClassification {
    /// Has work to do - inputs have items AND outputs have space.
    HasWork,
    /// No work - either no inputs with items, or no outputs with space.
    NoWork,
    /// Needs scalar execution (e.g., in SCC block).
    NeedsScalar,
}

/// Result of classifying a batch of routers.
#[derive(Debug, Default)]
pub struct RouterClassificationResult {
    /// Routers that have work to do and can be batched.
    pub has_work: Vec<RouterId>,
    /// Routers with no work (skip execution).
    pub no_work: Vec<RouterId>,
    /// Routers that need scalar execution.
    pub needs_scalar: Vec<RouterId>,
}

/// SoA layout for router execution data.
/// Indexed by RouterId (dense indices within segment).
///
/// Routers only wake on events (no timed wakes), so we don't need
/// `wake_at_tick` or `last_computed_tick` like factories.
///
/// # Usage
///
/// RouterArrays stores configuration and state for all routers in a segment:
/// - **Connection buffers**: Input and output buffers for item flow
/// - **Configuration**: Connection counts for priority/RR inputs and outputs
/// - **State**: Wake flags and round-robin indices (mutable per tick)
///
/// ## Buffer Model
///
/// Routers use single-item connection buffers for input and output. Items flow:
/// 1. Belt output → Router input buffer
/// 2. Router executes → Transfers items to output buffers
/// 3. Router output buffer → Belt input
///
/// This makes routers proper graph nodes, enabling router-to-router chains.
///
/// # Example
///
/// ```
/// use factory_core::logistics::RouterArrays;
///
/// let mut router_arrays = RouterArrays::new();
///
/// // Create a splitter with 1 priority input and 2 RR outputs
/// let splitter = router_arrays.add_buffer_only(1, 0, 0, 2);
///
/// // Create a merger with 2 RR inputs and 1 priority output
/// let merger = router_arrays.add_buffer_only(0, 2, 1, 0);
///
/// // Wake both routers for initial execution at tick 1
/// router_arrays.wake(splitter, 1);
/// router_arrays.wake(merger, 1);
///
/// // Check round-robin state
/// let (input_idx, output_idx) = router_arrays.rr_indices(splitter);
/// assert_eq!(input_idx, 0);
/// assert_eq!(output_idx, 0);
///
/// // Check that they use buffer model
/// assert!(router_arrays.uses_buffer_model(splitter));
/// assert!(router_arrays.uses_buffer_model(merger));
/// ```
#[derive(Debug, Default, Clone, PartialEq)]
pub struct RouterArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<u32>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Free list of reusable slot indices (from removed routers).
    free_list: Vec<u32>,

    // === HOT PATH (every tick) ===
    /// Wake state - router runs when wake_at_tick <= current_tick
    wake_at_tick: Vec<Option<Ticks>>,

    // === WARM PATH (execution) ===
    /// Current round-robin index for inputs (persistent across ticks).
    input_rr_indices: Vec<usize>,
    /// Current round-robin index for outputs (persistent across ticks).
    output_rr_indices: Vec<usize>,

    // === BUFFER STORAGE (graph-unified model) ===
    /// Connection IDs for priority input buffers (stored in segment's ConnectionBufferArrays).
    priority_input_connections: Vec<Vec<ConnectionBufferId>>,
    /// Connection IDs for round-robin input buffers (stored in segment's ConnectionBufferArrays).
    rr_input_connections: Vec<Vec<ConnectionBufferId>>,
    /// Connection IDs for priority output buffers (stored in segment's ConnectionBufferArrays).
    priority_output_connections: Vec<Vec<ConnectionBufferId>>,
    /// Connection IDs for round-robin output buffers (stored in segment's ConnectionBufferArrays).
    rr_output_connections: Vec<Vec<ConnectionBufferId>>,

    // === WAKE WHEEL ===
    /// Timing wheel for O(k) wake scanning in large segments.
    wake_wheel: RouterWakeWheel,
    /// Flag indicating wakes may exist in SoA but not in wheel (after threshold crossing).
    may_have_unwheeled_wakes: bool,
}

impl RouterArrays {
    /// Creates a new empty router arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of routers tracked.
    pub fn len(&self) -> usize {
        self.wake_at_tick.len()
    }

    /// Returns true if there are no routers.
    pub fn is_empty(&self) -> bool {
        self.wake_at_tick.is_empty()
    }

    /// Adds a router with the specified connection counts.
    ///
    /// This creates a router that will use the segment's `ConnectionBufferArrays` pool.
    /// Connection buffer IDs should be assigned later via `set_port_connections` after
    /// allocating buffers from the pool.
    ///
    /// Returns the RouterId for the new router.
    pub fn add_buffer_only(
        &mut self,
        num_priority_inputs: usize,
        num_rr_inputs: usize,
        num_priority_outputs: usize,
        num_rr_outputs: usize,
    ) -> RouterId {
        let was_below = self.alive_count() < ROUTER_WAKE_LIST_THRESHOLD;

        let idx = self.wake_at_tick.len();
        let id = RouterId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(Some(1)); // Schedule for tick 1

        // Pre-allocate connection ID vectors (to be populated later)
        self.priority_input_connections
            .push(vec![ConnectionBufferId::default(); num_priority_inputs]);
        self.rr_input_connections
            .push(vec![ConnectionBufferId::default(); num_rr_inputs]);
        self.priority_output_connections
            .push(vec![ConnectionBufferId::default(); num_priority_outputs]);
        self.rr_output_connections
            .push(vec![ConnectionBufferId::default(); num_rr_outputs]);

        self.input_rr_indices.push(0);
        self.output_rr_indices.push(0);

        // Insert into wake wheel if above threshold
        if self.alive_count() >= ROUTER_WAKE_LIST_THRESHOLD {
            self.wake_wheel.insert(1, id);
        }

        // Track threshold crossing
        if was_below && self.alive_count() >= ROUTER_WAKE_LIST_THRESHOLD {
            self.may_have_unwheeled_wakes = true;
        }

        id
    }

    /// Sets the connection buffer ID for a specific router port.
    ///
    /// This is called by SegmentBuilder after allocating router buffers from the pool.
    pub fn set_port_connection(
        &mut self,
        router_id: RouterId,
        port: crate::utils::builders::RouterPort,
        port_index: usize,
        buffer_id: ConnectionBufferId,
    ) {
        use crate::utils::builders::RouterPort;
        let idx = router_id.idx();
        match port {
            RouterPort::PriorityInput => {
                if let Some(slot) = self
                    .priority_input_connections
                    .get_mut(idx)
                    .and_then(|conns| conns.get_mut(port_index))
                {
                    *slot = buffer_id;
                }
            }
            RouterPort::RrInput => {
                if let Some(slot) = self
                    .rr_input_connections
                    .get_mut(idx)
                    .and_then(|conns| conns.get_mut(port_index))
                {
                    *slot = buffer_id;
                }
            }
            RouterPort::PriorityOutput => {
                if let Some(slot) = self
                    .priority_output_connections
                    .get_mut(idx)
                    .and_then(|conns| conns.get_mut(port_index))
                {
                    *slot = buffer_id;
                }
            }
            RouterPort::RrOutput => {
                if let Some(slot) = self
                    .rr_output_connections
                    .get_mut(idx)
                    .and_then(|conns| conns.get_mut(port_index))
                {
                    *slot = buffer_id;
                }
            }
        }
    }

    /// Adds a buffer-only router with explicit state (for deserialization).
    #[allow(clippy::too_many_arguments)]
    pub fn add_buffer_only_with_state(
        &mut self,
        num_priority_inputs: usize,
        num_rr_inputs: usize,
        num_priority_outputs: usize,
        num_rr_outputs: usize,
        input_rr_index: usize,
        output_rr_index: usize,
        wake_at_tick: Option<Ticks>,
    ) -> RouterId {
        let was_below = self.alive_count() < ROUTER_WAKE_LIST_THRESHOLD;

        let idx = self.wake_at_tick.len();
        let id = RouterId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(wake_at_tick);

        // Pre-allocate connection ID vectors (to be populated later)
        self.priority_input_connections
            .push(vec![ConnectionBufferId::default(); num_priority_inputs]);
        self.rr_input_connections
            .push(vec![ConnectionBufferId::default(); num_rr_inputs]);
        self.priority_output_connections
            .push(vec![ConnectionBufferId::default(); num_priority_outputs]);
        self.rr_output_connections
            .push(vec![ConnectionBufferId::default(); num_rr_outputs]);

        self.input_rr_indices.push(input_rr_index);
        self.output_rr_indices.push(output_rr_index);

        // Insert into wake wheel if above threshold and has a wake scheduled
        if self.alive_count() >= ROUTER_WAKE_LIST_THRESHOLD
            && let Some(tick) = wake_at_tick
        {
            self.wake_wheel.insert(tick, id);
        }

        // Track threshold crossing
        if was_below && self.alive_count() >= ROUTER_WAKE_LIST_THRESHOLD {
            self.may_have_unwheeled_wakes = true;
        }

        id
    }

    /// Returns the connection ID for a specific router port.
    ///
    /// This is used when building GraphEdges to connect belts to router buffers.
    pub fn connection_id_for_port(
        &self,
        id: RouterId,
        port: crate::utils::builders::RouterPort,
        port_index: usize,
    ) -> Option<ConnectionBufferId> {
        use crate::utils::builders::RouterPort;
        let idx = id.idx();
        match port {
            RouterPort::PriorityInput => self
                .priority_input_connections
                .get(idx)?
                .get(port_index)
                .copied(),
            RouterPort::RrInput => self.rr_input_connections.get(idx)?.get(port_index).copied(),
            RouterPort::PriorityOutput => self
                .priority_output_connections
                .get(idx)?
                .get(port_index)
                .copied(),
            RouterPort::RrOutput => self
                .rr_output_connections
                .get(idx)?
                .get(port_index)
                .copied(),
        }
    }

    // === Tombstone Methods ===

    /// Returns whether a router ID is valid (alive with matching generation).
    #[inline]
    pub fn is_valid(&self, id: RouterId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation
    }

    /// Removes a router, marking it as a tombstone.
    ///
    /// Returns the connection buffer IDs if the router was removed (so the caller
    /// can remove them from the pool), or `None` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    pub fn remove(&mut self, id: RouterId) -> Option<Vec<ConnectionBufferId>> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();

        // Collect all connection buffer IDs for caller to remove from pool
        let mut buffer_ids = Vec::new();
        buffer_ids.extend(self.priority_input_connections[idx].iter().copied());
        buffer_ids.extend(self.rr_input_connections[idx].iter().copied());
        buffer_ids.extend(self.priority_output_connections[idx].iter().copied());
        buffer_ids.extend(self.rr_output_connections[idx].iter().copied());

        // Clear connection lists
        self.priority_input_connections[idx].clear();
        self.rr_input_connections[idx].clear();
        self.priority_output_connections[idx].clear();
        self.rr_output_connections[idx].clear();

        self.is_alive.clear_bit(idx);
        self.wake_at_tick[idx] = None;
        self.dead_count += 1;
        self.free_list.push(id.index);
        Some(buffer_ids)
    }

    /// Returns the number of tombstoned (dead) slots.
    #[inline]
    pub fn dead_count(&self) -> usize {
        self.dead_count
    }

    /// Returns the number of alive routers.
    #[inline]
    pub fn alive_count(&self) -> usize {
        self.len().saturating_sub(self.dead_count)
    }

    // === Sleep State Methods ===

    /// Schedules a router to run at the given tick.
    /// If already scheduled for an earlier tick, keeps the earlier wake.
    #[inline]
    pub fn wake(&mut self, id: RouterId, tick: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            match *slot {
                Some(existing) if existing <= tick => (),
                _ => {
                    *slot = Some(tick);
                    // Insert into wake wheel if above threshold
                    if self.alive_count() >= ROUTER_WAKE_LIST_THRESHOLD {
                        self.wake_wheel.insert(tick, id);
                    }
                }
            }
        }
    }

    /// Collects routers due to run at the given tick.
    ///
    /// Returns router IDs where `wake_at_tick <= current_tick`.
    /// Clears the wake (one-shot) for returned routers.
    ///
    /// Uses O(n) scan when below threshold, O(k) wake wheel when above.
    pub fn drain_due_routers(&mut self, current_tick: Ticks) -> Vec<RouterId> {
        let mut result = Vec::with_capacity(ROUTER_WAKE_LIST_THRESHOLD);

        let use_scan =
            self.alive_count() < ROUTER_WAKE_LIST_THRESHOLD || self.may_have_unwheeled_wakes;

        if use_scan {
            // O(n) scan
            for i in 0..self.len() {
                if !self.is_alive.get(i) {
                    continue;
                }
                let timed_wake_due = self.wake_at_tick[i].is_some_and(|t| t <= current_tick);

                if timed_wake_due {
                    self.wake_at_tick[i] = None; // One-shot: clear after firing
                    let rid = RouterId {
                        index: i as u32,
                        generation: self.generations[i],
                    };
                    result.push(rid);
                }
            }
            self.may_have_unwheeled_wakes = false;
        } else {
            // O(k) wheel
            let due_entries = self.wake_wheel.process_bucket(current_tick);
            for (_, id) in due_entries {
                if let Some(wake_tick) = self.wake_at_tick.get(id.idx()).copied().flatten()
                    && wake_tick <= current_tick
                {
                    if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
                        *slot = None; // One-shot: clear after firing
                    }
                    result.push(id);
                }
            }
        }
        result
    }

    // === Connection Buffer Accessors ===

    /// Returns the priority input connection IDs for a router.
    pub fn priority_input_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.priority_input_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin input connection IDs for a router.
    pub fn rr_input_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.rr_input_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the priority output connection IDs for a router.
    pub fn priority_output_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.priority_output_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin output connection IDs for a router.
    pub fn rr_output_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.rr_output_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns an iterator over all input connections for a router.
    pub fn all_input_connections(
        &self,
        id: RouterId,
    ) -> impl Iterator<Item = ConnectionBufferId> + '_ {
        self.priority_input_connections(id)
            .iter()
            .copied()
            .chain(self.rr_input_connections(id).iter().copied())
    }

    /// Returns an iterator over all output connections for a router.
    pub fn all_output_connections(
        &self,
        id: RouterId,
    ) -> impl Iterator<Item = ConnectionBufferId> + '_ {
        self.priority_output_connections(id)
            .iter()
            .copied()
            .chain(self.rr_output_connections(id).iter().copied())
    }

    /// Returns the current round-robin indices (input, output).
    pub fn rr_indices(&self, id: RouterId) -> (usize, usize) {
        let input = self.input_rr_indices.get(id.idx()).copied().unwrap_or(0);
        let output = self.output_rr_indices.get(id.idx()).copied().unwrap_or(0);
        (input, output)
    }

    /// Sets the round-robin indices for a router.
    pub fn set_rr_indices(&mut self, id: RouterId, input: usize, output: usize) {
        if let Some(slot) = self.input_rr_indices.get_mut(id.idx()) {
            *slot = input;
        }
        if let Some(slot) = self.output_rr_indices.get_mut(id.idx()) {
            *slot = output;
        }
    }

    // === Buffer-based Execution Helpers ===

    /// Returns true if a router uses the buffer model (graph-unified).
    ///
    /// All routers now use the buffer model - this method is retained for API
    /// compatibility but always returns true for valid router IDs.
    pub fn uses_buffer_model(&self, id: RouterId) -> bool {
        let idx = id.idx();
        if idx >= self.priority_input_connections.len() {
            return false;
        }
        // All routers use the buffer model
        !self.priority_input_connections[idx].is_empty()
            || !self.rr_input_connections[idx].is_empty()
            || !self.priority_output_connections[idx].is_empty()
            || !self.rr_output_connections[idx].is_empty()
    }

    /// Returns true if any input buffer has an item.
    pub fn any_input_buffer_has_item(&self, id: RouterId, pool: &ConnectionBufferArrays) -> bool {
        let check_conn = |conn_id: &ConnectionBufferId| -> bool {
            pool.get(*conn_id)
                .map(|b| b.as_input_stack().is_some_and(|r| r.has_item()))
                .unwrap_or(false)
        };

        self.priority_input_connections(id).iter().any(check_conn)
            || self.rr_input_connections(id).iter().any(check_conn)
    }

    /// Returns true if any output buffer has space (is empty).
    pub fn any_output_buffer_has_space(&self, id: RouterId, pool: &ConnectionBufferArrays) -> bool {
        let check_conn = |conn_id: &ConnectionBufferId| -> bool {
            pool.get(*conn_id)
                .map(|b| b.as_output_stack().is_some_and(|r| r.is_empty()))
                .unwrap_or(false)
        };

        self.priority_output_connections(id).iter().any(check_conn)
            || self.rr_output_connections(id).iter().any(check_conn)
    }

    // === Batch Classification Methods ===

    /// Classify a single router for batch execution.
    ///
    /// Routers use buffer-model classification, checking connection buffer state.
    pub fn classify_single(
        &self,
        id: RouterId,
        is_batchable: bool,
        pool: &ConnectionBufferArrays,
    ) -> RouterBatchClassification {
        if !is_batchable {
            return RouterBatchClassification::NeedsScalar;
        }

        // Buffer-model routers: check buffer state
        let has_input = self.any_input_buffer_has_item(id, pool);
        let has_output_space = self.any_output_buffer_has_space(id, pool);

        if has_input && has_output_space {
            RouterBatchClassification::NeedsScalar
        } else {
            RouterBatchClassification::NoWork
        }
    }

    /// Classify a batch of routers for execution.
    pub fn classify_batch(
        &self,
        router_ids: &[RouterId],
        is_batchable_fn: impl Fn(RouterId) -> bool,
        pool: &ConnectionBufferArrays,
    ) -> RouterClassificationResult {
        let mut result = RouterClassificationResult::default();

        for &rid in router_ids {
            match self.classify_single(rid, is_batchable_fn(rid), pool) {
                RouterBatchClassification::HasWork => result.has_work.push(rid),
                RouterBatchClassification::NoWork => result.no_work.push(rid),
                RouterBatchClassification::NeedsScalar => result.needs_scalar.push(rid),
            }
        }

        result
    }

    // === Execution ===

    /// Executes routing for a router with pre-gathered belt references.
    ///
    /// This is the core routing algorithm that routes items from input belts to output belts.
    /// Priority inputs/outputs are processed first, then round-robin distribution.
    ///
    /// Updates the round-robin indices in place.
    pub fn execute_routing(
        &mut self,
        id: RouterId,
        priority_inputs: &mut [&mut Belt],
        rr_inputs: &mut [&mut Belt],
        priority_outputs: &mut [&mut Belt],
        rr_outputs: &mut [&mut Belt],
    ) {
        let (mut input_rr_idx, mut output_rr_idx) = self.rr_indices(id);

        // Normalize RR indices
        if rr_inputs.is_empty() {
            input_rr_idx = 0;
        } else if input_rr_idx >= rr_inputs.len() {
            input_rr_idx %= rr_inputs.len();
        }
        if rr_outputs.is_empty() {
            output_rr_idx = 0;
        } else if output_rr_idx >= rr_outputs.len() {
            output_rr_idx %= rr_outputs.len();
        }

        // Phase 1: Drain priority inputs to priority outputs, then RR outputs
        for input in priority_inputs.iter_mut() {
            loop {
                let Some((stack, _)) = input.peek_front_stack() else {
                    break;
                };
                if !Self::try_assign_to_outputs(
                    &stack,
                    priority_outputs,
                    rr_outputs,
                    &mut output_rr_idx,
                ) {
                    break;
                }
                input.remove_item();
            }
        }

        // Phase 2: RR inputs → Priority outputs (fill remaining priority space)
        if !priority_outputs.is_empty() {
            let mut progress = true;
            while progress {
                progress = false;
                for input in rr_inputs.iter_mut() {
                    loop {
                        let Some((stack, _)) = input.peek_front_stack() else {
                            break;
                        };
                        if !Self::try_assign_to_priority(&stack, priority_outputs) {
                            break;
                        }
                        input.remove_item();
                        progress = true;
                    }
                }
            }
        }

        // Phase 3: RR inputs → RR outputs (round-robin distribution)
        let input_len = rr_inputs.len();
        if input_len > 0 && !rr_outputs.is_empty() {
            if input_rr_idx >= input_len {
                input_rr_idx %= input_len;
            }

            let mut progress = true;
            while progress {
                progress = false;
                for _ in 0..input_len {
                    let idx = input_rr_idx;
                    let assigned = if let Some((stack, _)) = rr_inputs[idx].peek_front_stack() {
                        Self::try_assign_rr(&stack, rr_outputs, &mut output_rr_idx)
                    } else {
                        false
                    };
                    if assigned {
                        rr_inputs[idx].remove_item();
                        progress = true;
                    }
                    input_rr_idx = (input_rr_idx + 1) % input_len;
                }
            }
        }

        self.set_rr_indices(id, input_rr_idx, output_rr_idx);
    }

    /// Try to assign a stack to priority outputs first, then RR outputs.
    fn try_assign_to_outputs(
        stack: &MultiStack,
        priority_outputs: &mut [&mut Belt],
        rr_outputs: &mut [&mut Belt],
        output_rr_idx: &mut usize,
    ) -> bool {
        if Self::try_assign_to_priority(stack, priority_outputs) {
            return true;
        }
        Self::try_assign_rr(stack, rr_outputs, output_rr_idx)
    }

    /// Try to assign a stack to priority outputs (in order).
    fn try_assign_to_priority(stack: &MultiStack, priority_outputs: &mut [&mut Belt]) -> bool {
        for output in priority_outputs.iter_mut() {
            if output.add_item(MultiStack::new(stack.item_type, stack.item_count)) {
                return true;
            }
        }
        false
    }

    /// Try to assign a stack to RR outputs using round-robin.
    fn try_assign_rr(
        stack: &MultiStack,
        rr_outputs: &mut [&mut Belt],
        output_rr_idx: &mut usize,
    ) -> bool {
        let len = rr_outputs.len();
        if len == 0 {
            return false;
        }
        if *output_rr_idx >= len {
            *output_rr_idx %= len;
        }
        for offset in 0..len {
            let idx = (*output_rr_idx + offset) % len;
            if rr_outputs[idx].add_item(MultiStack::new(stack.item_type, stack.item_count)) {
                *output_rr_idx = (idx + 1) % len;
                return true;
            }
        }
        false
    }

    // =========================================================================
    // Buffer-based routing (graph-unified model)
    // =========================================================================

    /// Executes buffer-based routing for a router.
    ///
    /// This is the graph-unified routing algorithm that operates directly on
    /// connection buffers instead of borrowing belts. Items are moved from
    /// input buffers to output buffers following the same priority/RR logic.
    ///
    /// Returns `true` if any items were routed.
    pub fn execute_buffer_routing(
        &mut self,
        id: RouterId,
        pool: &mut ConnectionBufferArrays,
    ) -> bool {
        let idx = id.idx();
        if idx >= self.is_alive.len() || !self.is_alive.get(idx) {
            return false;
        }

        let (mut input_rr_idx, mut output_rr_idx) = self.rr_indices(id);
        let mut routed_any = false;

        // Normalize RR indices
        let rr_input_count = self.rr_input_connections[idx].len();
        let rr_output_count = self.rr_output_connections[idx].len();
        if rr_input_count == 0 {
            input_rr_idx = 0;
        } else if input_rr_idx >= rr_input_count {
            input_rr_idx %= rr_input_count;
        }
        if rr_output_count == 0 {
            output_rr_idx = 0;
        } else if output_rr_idx >= rr_output_count {
            output_rr_idx %= rr_output_count;
        }

        // Clone connection ID lists to avoid borrow conflicts
        let priority_inputs = self.priority_input_connections[idx].clone();
        let rr_inputs = self.rr_input_connections[idx].clone();
        let priority_outputs = self.priority_output_connections[idx].clone();
        let rr_outputs = self.rr_output_connections[idx].clone();

        // Phase 1: Priority inputs → Priority outputs → RR outputs
        for &input_conn in &priority_inputs {
            if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                if Self::try_assign_buffer_to_outputs(
                    pool,
                    &stack,
                    &priority_outputs,
                    &rr_outputs,
                    &mut output_rr_idx,
                ) {
                    routed_any = true;
                } else {
                    // Put the stack back if we couldn't route it
                    Self::put_to_input_buffer(pool, input_conn, stack);
                }
            }
        }

        // Phase 2: RR inputs → Priority outputs (fill remaining priority space)
        if !priority_outputs.is_empty() {
            for &input_conn in &rr_inputs {
                if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                    if Self::try_assign_buffer_to_priority(pool, &stack, &priority_outputs) {
                        routed_any = true;
                    } else {
                        // Put the stack back if we couldn't route it
                        Self::put_to_input_buffer(pool, input_conn, stack);
                    }
                }
            }
        }

        // Phase 3: RR inputs → RR outputs (round-robin distribution)
        if !rr_inputs.is_empty() && !rr_outputs.is_empty() {
            for _ in 0..rr_inputs.len() {
                let input_conn = rr_inputs[input_rr_idx];
                if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                    if Self::try_assign_buffer_rr(pool, &stack, &rr_outputs, &mut output_rr_idx) {
                        routed_any = true;
                    } else {
                        // Put the stack back if we couldn't route it
                        Self::put_to_input_buffer(pool, input_conn, stack);
                    }
                }
                input_rr_idx = (input_rr_idx + 1) % rr_inputs.len();
            }
        }

        self.set_rr_indices(id, input_rr_idx, output_rr_idx);
        routed_any
    }

    /// Takes a stack from an input stack buffer in the pool.
    fn take_from_input_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
    ) -> Option<MultiStack> {
        pool.get_mut(conn_id)
            .and_then(|b| b.as_input_stack_mut())
            .and_then(|r| r.take())
            .map(|s| s.into())
    }

    /// Puts a stack into an input stack buffer in the pool (for putting back on routing failure).
    fn put_to_input_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
        stack: MultiStack,
    ) -> bool {
        let simple_stack = stack.to_stack();
        pool.get_mut(conn_id)
            .and_then(|b| b.as_input_stack_mut())
            .map(|r| r.put(simple_stack))
            .unwrap_or(false)
    }

    /// Puts a stack into an output stack buffer in the pool.
    fn put_to_output_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
        stack: MultiStack,
    ) -> bool {
        let simple_stack = stack.to_stack();
        pool.get_mut(conn_id)
            .and_then(|b| b.as_output_stack_mut())
            .map(|r| r.put(simple_stack))
            .unwrap_or(false)
    }

    /// Checks if an output stack buffer in the pool is empty.
    fn is_output_buffer_empty(pool: &ConnectionBufferArrays, conn_id: ConnectionBufferId) -> bool {
        pool.get(conn_id)
            .and_then(|b| b.as_output_stack())
            .map(|r| r.is_empty())
            .unwrap_or(true)
    }

    /// Try to assign a stack to priority output buffers first, then RR output buffers.
    fn try_assign_buffer_to_outputs(
        pool: &mut ConnectionBufferArrays,
        stack: &MultiStack,
        priority_outputs: &[ConnectionBufferId],
        rr_outputs: &[ConnectionBufferId],
        output_rr_idx: &mut usize,
    ) -> bool {
        if Self::try_assign_buffer_to_priority(pool, stack, priority_outputs) {
            return true;
        }
        Self::try_assign_buffer_rr(pool, stack, rr_outputs, output_rr_idx)
    }

    /// Try to assign a stack to priority output buffers (in order).
    fn try_assign_buffer_to_priority(
        pool: &mut ConnectionBufferArrays,
        stack: &MultiStack,
        priority_outputs: &[ConnectionBufferId],
    ) -> bool {
        for &output_conn in priority_outputs {
            if Self::is_output_buffer_empty(pool, output_conn) {
                // Create a new stack with multiplicity=1 for the buffer
                let buffer_stack = MultiStack::new(stack.item_type, stack.item_count);
                if Self::put_to_output_buffer(pool, output_conn, buffer_stack) {
                    return true;
                }
            }
        }
        false
    }

    /// Try to assign a stack to RR output buffers using round-robin.
    fn try_assign_buffer_rr(
        pool: &mut ConnectionBufferArrays,
        stack: &MultiStack,
        rr_outputs: &[ConnectionBufferId],
        output_rr_idx: &mut usize,
    ) -> bool {
        let len = rr_outputs.len();
        if len == 0 {
            return false;
        }
        if *output_rr_idx >= len {
            *output_rr_idx %= len;
        }
        for offset in 0..len {
            let idx = (*output_rr_idx + offset) % len;
            let output_conn = rr_outputs[idx];
            if Self::is_output_buffer_empty(pool, output_conn) {
                let buffer_stack = MultiStack::new(stack.item_type, stack.item_count);
                if Self::put_to_output_buffer(pool, output_conn, buffer_stack) {
                    *output_rr_idx = (idx + 1) % len;
                    return true;
                }
            }
        }
        false
    }
}

/// A router that merges and splits items between belts.
///
/// **Note:** Production code should prefer `RouterArrays::execute_routing()` which
/// integrates directly with the SoA storage. This struct is primarily useful for
/// testing and scenarios requiring direct belt reference management.
#[derive(Debug)]
pub struct Router<'a> {
    priority_inputs: Vec<&'a mut Belt>,
    rr_inputs: Vec<&'a mut Belt>,
    priority_outputs: Vec<&'a mut Belt>,
    rr_outputs: Vec<&'a mut Belt>,
    input_rr_index: usize,
    output_rr_index: usize,
}

impl<'a> Router<'a> {
    /// Creates a new router with the given belt references.
    pub fn new(
        priority_inputs: Vec<&'a mut Belt>,
        rr_inputs: Vec<&'a mut Belt>,
        priority_outputs: Vec<&'a mut Belt>,
        rr_outputs: Vec<&'a mut Belt>,
    ) -> Self {
        Self {
            priority_inputs,
            rr_inputs,
            priority_outputs,
            rr_outputs,
            input_rr_index: 0,
            output_rr_index: 0,
        }
    }

    /// Creates a new router with the given belt references and initial round-robin indices.
    /// This is used when restoring a router's state from a previous run.
    pub fn new_with_indices(
        priority_inputs: Vec<&'a mut Belt>,
        rr_inputs: Vec<&'a mut Belt>,
        priority_outputs: Vec<&'a mut Belt>,
        rr_outputs: Vec<&'a mut Belt>,
        input_rr_index: usize,
        output_rr_index: usize,
    ) -> Self {
        Self {
            priority_inputs,
            rr_inputs,
            priority_outputs,
            rr_outputs,
            input_rr_index,
            output_rr_index,
        }
    }

    /// Returns the current round-robin indices (input, output).
    pub fn rr_indices(&self) -> (usize, usize) {
        (self.input_rr_index, self.output_rr_index)
    }

    /// Advances the router by a single tick.
    /// Belts need to be run separately - without running the belts, no new items
    /// will arrive at the router inputs, and no items will be moved along the
    /// belts after being output by the router.
    pub fn run(&mut self) {
        self.run_once();
    }

    /// Runs a single tick of the router. Only the belt ends are touched: items are read from
    /// the head of input belts and appended to the tail of output belts.
    /// Priority inputs feed priority outputs first, then RR outputs. Round-robin inputs fill
    /// any remaining priority outputs before participating in RR distribution.
    fn run_once(&mut self) {
        if self.rr_inputs.is_empty() {
            self.input_rr_index = 0;
        } else if self.input_rr_index >= self.rr_inputs.len() {
            self.input_rr_index %= self.rr_inputs.len();
        }

        if self.rr_outputs.is_empty() {
            self.output_rr_index = 0;
        } else if self.output_rr_index >= self.rr_outputs.len() {
            self.output_rr_index %= self.rr_outputs.len();
        }

        self.drain_priority_inputs();
        self.drain_rr_inputs_to_priority();
        self.drain_rr_inputs_to_rr();
    }

    fn drain_priority_inputs(&mut self) {
        // Process priority inputs one at a time to work around borrow checker
        for input_idx in 0..self.priority_inputs.len() {
            loop {
                let Some((stack, _)) = self.priority_inputs[input_idx].peek_front_stack() else {
                    break;
                };

                if !self.try_assign_full(&stack) {
                    break;
                }

                let removed = self.priority_inputs[input_idx].remove_item();
                debug_assert!(removed.is_some());
            }
        }
    }

    fn drain_rr_inputs_to_priority(&mut self) {
        if self.priority_outputs.is_empty() {
            return;
        }

        let mut progress = true;
        while progress {
            progress = false;
            for input_idx in 0..self.rr_inputs.len() {
                loop {
                    let Some((stack, _)) = self.rr_inputs[input_idx].peek_front_stack() else {
                        break;
                    };

                    if !self.try_assign_priority(&stack) {
                        break;
                    }

                    let removed = self.rr_inputs[input_idx].remove_item();
                    debug_assert!(removed.is_some());
                    progress = true;
                }
            }
        }
    }

    fn drain_rr_inputs_to_rr(&mut self) {
        let input_len = self.rr_inputs.len();
        if input_len == 0 || self.rr_outputs.is_empty() {
            return;
        }

        if self.input_rr_index >= input_len {
            self.input_rr_index %= input_len;
        }

        let mut progress = true;
        while progress {
            progress = false;

            for _ in 0..input_len {
                let idx = self.input_rr_index;

                let assigned = if let Some((stack, _)) = self.rr_inputs[idx].peek_front_stack() {
                    self.try_assign_rr(&stack)
                } else {
                    false
                };

                if assigned {
                    let removed = self.rr_inputs[idx].remove_item();
                    debug_assert!(removed.is_some());
                    progress = true;
                }

                self.input_rr_index = (self.input_rr_index + 1) % input_len;
            }
        }
    }

    fn try_assign_full(&mut self, stack: &MultiStack) -> bool {
        if self.try_assign_priority(stack) {
            return true;
        }

        self.try_assign_rr(stack)
    }

    fn try_assign_priority(&mut self, stack: &MultiStack) -> bool {
        let item_type = stack.item_type;
        let item_count = stack.item_count;

        for output in self.priority_outputs.iter_mut() {
            if output.add_item(MultiStack::new(item_type, item_count)) {
                return true;
            }
        }

        false
    }

    fn try_assign_rr(&mut self, stack: &MultiStack) -> bool {
        let len = self.rr_outputs.len();
        if len == 0 {
            return false;
        }

        if self.output_rr_index >= len {
            self.output_rr_index %= len;
        }

        let item_type = stack.item_type;
        let item_count = stack.item_count;

        for offset in 0..len {
            let idx = (self.output_rr_index + offset) % len;
            if self.rr_outputs[idx].add_item(MultiStack::new(item_type, item_count)) {
                self.output_rr_index = (idx + 1) % len;
                return true;
            }
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::ITEM_SIZE;

    fn stack(item_type: u16, item_count: u16) -> MultiStack {
        MultiStack::new(item_type, item_count)
    }

    #[test]
    fn priority_input_to_priority_output() {
        let mut input = Belt::new(ITEM_SIZE, 1);
        let mut output = Belt::new(ITEM_SIZE * 2, 1);

        assert!(input.add_item(stack(10, 3)));

        let mut router = Router::new(vec![&mut input], vec![], vec![&mut output], vec![]);

        router.run();

        drop(router);

        assert!(input.is_empty());
        assert_eq!(output.item_count(), 1);
    }

    #[test]
    fn priority_input_round_robins_outputs() {
        let mut input_a = Belt::new(ITEM_SIZE, 1);
        let mut input_b = Belt::new(ITEM_SIZE, 1);
        let mut output_a = Belt::new(ITEM_SIZE, 1);
        let mut output_b = Belt::new(ITEM_SIZE, 1);

        // Use two priority inputs, each with one item at the front
        assert!(input_a.add_item(stack(1, 1)));
        assert!(input_b.add_item(stack(1, 1)));

        {
            let mut router = Router::new(
                vec![&mut input_a, &mut input_b],
                vec![],
                vec![],
                vec![&mut output_a, &mut output_b],
            );

            router.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(output_a.item_count(), 1);
        assert_eq!(output_b.item_count(), 1);
    }

    #[test]
    fn rr_inputs_fill_priority_outputs_first() {
        let mut input_a = Belt::new(ITEM_SIZE, 1);
        let mut input_b = Belt::new(ITEM_SIZE, 1);
        let mut priority_output_a = Belt::new(ITEM_SIZE, 1);
        let mut priority_output_b = Belt::new(ITEM_SIZE, 1);

        assert!(input_a.add_item(stack(5, 1)));
        assert!(input_b.add_item(stack(5, 1)));

        {
            let mut router = Router::new(
                vec![],
                vec![&mut input_a, &mut input_b],
                vec![&mut priority_output_a, &mut priority_output_b],
                vec![],
            );

            router.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(priority_output_a.item_count(), 1);
        assert_eq!(priority_output_b.item_count(), 1);
    }

    #[test]
    fn rr_inputs_round_robin_to_rr_outputs() {
        let mut input_a = Belt::new(ITEM_SIZE, 1);
        let mut input_b = Belt::new(ITEM_SIZE, 1);
        let mut rr_output_a = Belt::new(ITEM_SIZE, 1);
        let mut rr_output_b = Belt::new(ITEM_SIZE, 1);

        assert!(input_a.add_item(stack(7, 2)));
        assert!(input_b.add_item(stack(7, 2)));

        {
            let mut router = Router::new(
                vec![],
                vec![&mut input_a, &mut input_b],
                vec![],
                vec![&mut rr_output_a, &mut rr_output_b],
            );

            router.run();
        }

        assert!(input_a.is_empty());
        assert!(input_b.is_empty());
        assert_eq!(rr_output_a.item_count(), 1);
        assert_eq!(rr_output_b.item_count(), 1);
    }

    #[test]
    fn input_stalls_when_outputs_full() {
        let mut input = Belt::new(ITEM_SIZE, 1);
        let mut output = Belt::new(ITEM_SIZE, 1);

        assert!(input.add_item(stack(3, 2)));
        assert!(output.add_item(stack(3, 2)));

        {
            let mut router = Router::new(vec![&mut input], vec![], vec![&mut output], vec![]);

            router.run();
        }

        assert_eq!(input.item_count(), 1);
        assert_eq!(output.item_count(), 1);
    }
}
