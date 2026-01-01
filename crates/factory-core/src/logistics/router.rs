//! Router system for merging and splitting item flows between belts.
//!
//! Routers are graph nodes that connect to belts via single-item connection buffers.
//! They route items from input buffers to output buffers based on configurable priority
//! and round-robin rules.
//!
//! # Architecture
//!
//! - **RouterArrays**: SoA storage for router configuration and state (segment-local)
//! - **RouterConnectionArrays**: SoA storage for connection buffers (single-item per connection)
//! - **RouterBuffer**: Single-item buffer for each router connection
//! - **Router**: Temporary execution type for buffer-to-buffer routing
//! - Routers are event-driven (no timed wakes) and sleep when inputs are empty or outputs are full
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

use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::{Belt, BeltId, Stack};
use crate::utils::PackedBitmap;
use factory_types::{ITEM_SIZE, ItemType, RouterId};

// =============================================================================
// Router Buffer Types (Phase 2 of router graph unification)
// =============================================================================

/// A single-item buffer for router connections.
///
/// Unlike belts which track distance between items, router buffers are simple
/// single-stack holders. Each router input/output connection has one buffer.
/// Stacks in router buffers always have `multiplicity=1` (enforced at the API).
///
/// This enables routers to be proper graph nodes with buffered connections,
/// allowing router-to-router edges and eliminating the "partial edge" hack.
#[derive(Debug, Clone, Default)]
pub struct RouterBuffer {
    /// Single stack buffer (None = empty, Some = holds one item stack)
    stack: Option<Stack>,
}

impl RouterBuffer {
    /// Creates a new empty router buffer.
    pub fn new() -> Self {
        Self { stack: None }
    }

    /// Returns true if the buffer is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.stack.is_none()
    }

    /// Returns true if the buffer has an item.
    #[inline]
    pub fn has_item(&self) -> bool {
        self.stack.is_some()
    }

    /// Peeks at the buffered stack without removing it.
    #[inline]
    pub fn peek(&self) -> Option<&Stack> {
        self.stack.as_ref()
    }

    /// Takes the buffered stack (removes and returns it).
    #[inline]
    pub fn take(&mut self) -> Option<Stack> {
        self.stack.take()
    }

    /// Puts a stack into the buffer.
    ///
    /// Returns `true` if the stack was accepted, `false` if the buffer was already full.
    /// The stack must have `multiplicity=1` (enforced by assertion in debug builds).
    pub fn put(&mut self, stack: Stack) -> bool {
        debug_assert_eq!(
            stack.multiplicity, 1,
            "Router buffers only accept stacks with multiplicity=1"
        );
        if self.stack.is_some() {
            return false;
        }
        self.stack = Some(stack);
        true
    }

    /// Returns the item type if the buffer has items.
    #[inline]
    pub fn item_type(&self) -> Option<ItemType> {
        self.stack.as_ref().map(|s| s.item_type)
    }

    /// Returns the item count in the buffer (0 or the stack's item_count).
    #[inline]
    pub fn item_count(&self) -> u16 {
        self.stack.as_ref().map(|s| s.item_count).unwrap_or(0)
    }
}

impl BeltSink for RouterBuffer {
    fn max_acceptable_stacks(&self, _stack: &Stack) -> u32 {
        if self.is_empty() { 1 } else { 0 }
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        // Create a new stack with multiplicity=1 (router buffers don't preserve multiplicity)
        let single_stack = Stack::new(stack.item_type, stack.item_count);
        self.put(single_stack)
    }
}

impl BeltSource for RouterBuffer {
    fn has_items(&self) -> bool {
        self.has_item()
    }

    fn pull_for_belt(&mut self, max_stacks: u32) -> Vec<Stack> {
        if max_stacks == 0 {
            return Vec::new();
        }
        self.take().into_iter().collect()
    }
}

/// Unique identifier for a router connection buffer slot.
///
/// Uses generational indexing for stable IDs across removals:
/// - `index`: Slot index into connection arrays
/// - `generation`: Incremented on slot reuse to detect stale IDs
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct RouterConnectionId {
    /// Slot index into connection arrays.
    pub index: u32,
    /// Generation counter for stale ID detection.
    pub generation: u32,
}

impl RouterConnectionId {
    /// Creates a new router connection ID.
    #[inline]
    pub const fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slot index as usize for array indexing.
    #[inline]
    pub const fn idx(&self) -> usize {
        self.index as usize
    }
}

/// SoA storage for router connection buffers.
///
/// Stores input and output buffers for all routers in a segment. Each buffer
/// holds at most one stack, enabling proper edge connections to router nodes.
#[derive(Debug, Default, Clone)]
pub struct RouterConnectionArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive.
    is_alive: PackedBitmap,
    /// Generation counter per slot.
    generations: Vec<u32>,
    /// Number of dead slots.
    dead_count: usize,
    /// Free list for slot reuse.
    free_list: Vec<u32>,

    // === BUFFER DATA ===
    /// The actual buffer content (one stack per slot).
    buffers: Vec<RouterBuffer>,
    /// Owning router for each buffer.
    owner_router: Vec<RouterId>,
}

impl RouterConnectionArrays {
    /// Creates a new empty connection arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of connection slots (including dead slots).
    pub fn len(&self) -> usize {
        self.buffers.len()
    }

    /// Returns true if there are no connection slots.
    pub fn is_empty(&self) -> bool {
        self.buffers.is_empty()
    }

    /// Returns the number of alive connections.
    pub fn alive_count(&self) -> usize {
        self.len().saturating_sub(self.dead_count)
    }

    /// Adds a new connection buffer for a router.
    ///
    /// Returns the connection ID for the new buffer.
    pub fn add(&mut self, owner: RouterId) -> RouterConnectionId {
        if let Some(reuse_idx) = self.free_list.pop() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.buffers[idx] = RouterBuffer::new();
            self.owner_router[idx] = owner;
            self.dead_count -= 1;
            RouterConnectionId::new(reuse_idx, generation)
        } else {
            // Append new slot
            let idx = self.buffers.len();
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.buffers.push(RouterBuffer::new());
            self.owner_router.push(owner);
            RouterConnectionId::new(idx as u32, 0)
        }
    }

    /// Returns whether a connection ID is valid (alive with matching generation).
    #[inline]
    pub fn is_valid(&self, id: RouterConnectionId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation
    }

    /// Removes a connection, marking it as a tombstone.
    ///
    /// Returns `true` if removed, `false` if the ID was invalid.
    pub fn remove(&mut self, id: RouterConnectionId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.buffers[idx] = RouterBuffer::new(); // Clear the buffer
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns true if the buffer at this connection is empty.
    #[inline]
    pub fn is_empty_at(&self, id: RouterConnectionId) -> bool {
        self.buffers
            .get(id.idx())
            .map(|b| b.is_empty())
            .unwrap_or(true)
    }

    /// Returns true if the buffer at this connection has an item.
    #[inline]
    pub fn has_item_at(&self, id: RouterConnectionId) -> bool {
        self.buffers
            .get(id.idx())
            .map(|b| b.has_item())
            .unwrap_or(false)
    }

    /// Peeks at the buffer content without removing.
    #[inline]
    pub fn peek(&self, id: RouterConnectionId) -> Option<&Stack> {
        self.buffers.get(id.idx()).and_then(|b| b.peek())
    }

    /// Takes the stack from a buffer.
    #[inline]
    pub fn take(&mut self, id: RouterConnectionId) -> Option<Stack> {
        self.buffers.get_mut(id.idx()).and_then(|b| b.take())
    }

    /// Puts a stack into a buffer.
    ///
    /// Returns `true` if accepted, `false` if the buffer was full.
    #[inline]
    pub fn put(&mut self, id: RouterConnectionId, stack: Stack) -> bool {
        self.buffers
            .get_mut(id.idx())
            .map(|b| b.put(stack))
            .unwrap_or(false)
    }

    /// Returns a reference to the buffer at this connection.
    #[inline]
    pub fn buffer(&self, id: RouterConnectionId) -> Option<&RouterBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get(id.idx())
    }

    /// Returns a mutable reference to the buffer at this connection.
    #[inline]
    pub fn buffer_mut(&mut self, id: RouterConnectionId) -> Option<&mut RouterBuffer> {
        if !self.is_valid(id) {
            return None;
        }
        self.buffers.get_mut(id.idx())
    }

    /// Returns the owning router for a connection.
    #[inline]
    pub fn owner(&self, id: RouterConnectionId) -> Option<RouterId> {
        if !self.is_valid(id) {
            return None;
        }
        self.owner_router.get(id.idx()).copied()
    }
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
/// // Wake both routers for initial execution
/// router_arrays.wake(splitter);
/// router_arrays.wake(merger);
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
#[derive(Debug, Default, Clone)]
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
    /// Wake state - checked every tick to skip sleeping routers
    is_awake: Vec<bool>,

    // === WARM PATH (execution) ===
    /// Belt indices for priority inputs (processed first, in order).
    /// DEPRECATED: Will be replaced by connection buffers in Phase 4.
    priority_input_belts: Vec<Vec<BeltId>>,
    /// Belt indices for round-robin inputs.
    /// DEPRECATED: Will be replaced by connection buffers in Phase 4.
    rr_input_belts: Vec<Vec<BeltId>>,
    /// Belt indices for priority outputs (filled first, in order).
    /// DEPRECATED: Will be replaced by connection buffers in Phase 4.
    priority_output_belts: Vec<Vec<BeltId>>,
    /// Belt indices for round-robin outputs.
    /// DEPRECATED: Will be replaced by connection buffers in Phase 4.
    rr_output_belts: Vec<Vec<BeltId>>,
    /// Current round-robin index for inputs (persistent across ticks).
    input_rr_indices: Vec<usize>,
    /// Current round-robin index for outputs (persistent across ticks).
    output_rr_indices: Vec<usize>,

    // === BUFFER STORAGE (graph-unified model) ===
    /// Connection IDs for priority input buffers.
    priority_input_connections: Vec<Vec<RouterConnectionId>>,
    /// Connection IDs for round-robin input buffers.
    rr_input_connections: Vec<Vec<RouterConnectionId>>,
    /// Connection IDs for priority output buffers.
    priority_output_connections: Vec<Vec<RouterConnectionId>>,
    /// Connection IDs for round-robin output buffers.
    rr_output_connections: Vec<Vec<RouterConnectionId>>,
    /// SoA storage for all input connection buffers (shared across routers).
    input_buffers: RouterConnectionArrays,
    /// SoA storage for all output connection buffers (shared across routers).
    output_buffers: RouterConnectionArrays,
}

impl RouterArrays {
    /// Creates a new empty router arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of routers tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no routers.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a router's execution state to the arrays.
    /// Returns the RouterId for the new entry.
    ///
    /// If there are tombstoned slots available, one will be reused with an
    /// incremented generation. Otherwise, a new slot is appended.
    ///
    /// This method creates connection buffers for each input/output slot,
    /// enabling the graph-unified model where belts connect to router buffers.
    pub fn add(
        &mut self,
        priority_input_belts: Vec<BeltId>,
        rr_input_belts: Vec<BeltId>,
        priority_output_belts: Vec<BeltId>,
        rr_output_belts: Vec<BeltId>,
    ) -> RouterId {
        if let Some(reuse_idx) = self.free_list.pop() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.is_awake[idx] = true;
            self.dead_count -= 1;
            let id = RouterId::new(reuse_idx, generation);

            // Remove old connection buffers and create new ones
            for &conn_id in &self.priority_input_connections[idx] {
                self.input_buffers.remove(conn_id);
            }
            for &conn_id in &self.rr_input_connections[idx] {
                self.input_buffers.remove(conn_id);
            }
            for &conn_id in &self.priority_output_connections[idx] {
                self.output_buffers.remove(conn_id);
            }
            for &conn_id in &self.rr_output_connections[idx] {
                self.output_buffers.remove(conn_id);
            }

            // Create new connection buffers
            self.priority_input_connections[idx] = priority_input_belts
                .iter()
                .map(|_| self.input_buffers.add(id))
                .collect();
            self.rr_input_connections[idx] = rr_input_belts
                .iter()
                .map(|_| self.input_buffers.add(id))
                .collect();
            self.priority_output_connections[idx] = priority_output_belts
                .iter()
                .map(|_| self.output_buffers.add(id))
                .collect();
            self.rr_output_connections[idx] = rr_output_belts
                .iter()
                .map(|_| self.output_buffers.add(id))
                .collect();

            // Update belt lists (deprecated, for backward compatibility)
            self.priority_input_belts[idx] = priority_input_belts;
            self.rr_input_belts[idx] = rr_input_belts;
            self.priority_output_belts[idx] = priority_output_belts;
            self.rr_output_belts[idx] = rr_output_belts;
            self.input_rr_indices[idx] = 0;
            self.output_rr_indices[idx] = 0;

            id
        } else {
            // Append new slot
            let idx = self.is_awake.len();
            let id = RouterId::new(idx as u32, 0);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.is_awake.push(true); // Start awake

            // Create connection buffers for each input/output
            let priority_input_conns: Vec<_> = priority_input_belts
                .iter()
                .map(|_| self.input_buffers.add(id))
                .collect();
            let rr_input_conns: Vec<_> = rr_input_belts
                .iter()
                .map(|_| self.input_buffers.add(id))
                .collect();
            let priority_output_conns: Vec<_> = priority_output_belts
                .iter()
                .map(|_| self.output_buffers.add(id))
                .collect();
            let rr_output_conns: Vec<_> = rr_output_belts
                .iter()
                .map(|_| self.output_buffers.add(id))
                .collect();

            self.priority_input_connections.push(priority_input_conns);
            self.rr_input_connections.push(rr_input_conns);
            self.priority_output_connections.push(priority_output_conns);
            self.rr_output_connections.push(rr_output_conns);

            // Belt lists (deprecated, for backward compatibility)
            self.priority_input_belts.push(priority_input_belts);
            self.rr_input_belts.push(rr_input_belts);
            self.priority_output_belts.push(priority_output_belts);
            self.rr_output_belts.push(rr_output_belts);
            self.input_rr_indices.push(0);
            self.output_rr_indices.push(0);

            id
        }
    }

    /// Adds a router with specified round-robin indices. Used for deserialization.
    ///
    /// Note: This always appends (no slot reuse) since it's used for
    /// restoring serialized state where indices must be preserved.
    #[allow(clippy::too_many_arguments)]
    pub fn add_with_state(
        &mut self,
        priority_input_belts: Vec<BeltId>,
        rr_input_belts: Vec<BeltId>,
        priority_output_belts: Vec<BeltId>,
        rr_output_belts: Vec<BeltId>,
        input_rr_index: usize,
        output_rr_index: usize,
        is_awake: bool,
    ) -> RouterId {
        let idx = self.is_awake.len();
        let id = RouterId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(is_awake);

        // Create connection buffers for each input/output
        let priority_input_conns: Vec<_> = priority_input_belts
            .iter()
            .map(|_| self.input_buffers.add(id))
            .collect();
        let rr_input_conns: Vec<_> = rr_input_belts
            .iter()
            .map(|_| self.input_buffers.add(id))
            .collect();
        let priority_output_conns: Vec<_> = priority_output_belts
            .iter()
            .map(|_| self.output_buffers.add(id))
            .collect();
        let rr_output_conns: Vec<_> = rr_output_belts
            .iter()
            .map(|_| self.output_buffers.add(id))
            .collect();

        self.priority_input_connections.push(priority_input_conns);
        self.rr_input_connections.push(rr_input_conns);
        self.priority_output_connections.push(priority_output_conns);
        self.rr_output_connections.push(rr_output_conns);

        // Belt lists (deprecated, for backward compatibility)
        self.priority_input_belts.push(priority_input_belts);
        self.rr_input_belts.push(rr_input_belts);
        self.priority_output_belts.push(priority_output_belts);
        self.rr_output_belts.push(rr_output_belts);
        self.input_rr_indices.push(input_rr_index);
        self.output_rr_indices.push(output_rr_index);
        id
    }

    /// Adds a buffer-only router for the graph-unified model.
    ///
    /// Unlike `add()`, this creates a router with only connection buffers and
    /// NO belt IDs. This is for the pure buffer model where belts connect to
    /// router buffers via GraphEdges.
    ///
    /// Returns the RouterId for the new router.
    pub fn add_buffer_only(
        &mut self,
        num_priority_inputs: usize,
        num_rr_inputs: usize,
        num_priority_outputs: usize,
        num_rr_outputs: usize,
    ) -> RouterId {
        let idx = self.is_awake.len();
        let id = RouterId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(true); // Start awake

        // Create connection buffers (no belt IDs)
        let priority_input_conns: Vec<_> = (0..num_priority_inputs)
            .map(|_| self.input_buffers.add(id))
            .collect();
        let rr_input_conns: Vec<_> = (0..num_rr_inputs)
            .map(|_| self.input_buffers.add(id))
            .collect();
        let priority_output_conns: Vec<_> = (0..num_priority_outputs)
            .map(|_| self.output_buffers.add(id))
            .collect();
        let rr_output_conns: Vec<_> = (0..num_rr_outputs)
            .map(|_| self.output_buffers.add(id))
            .collect();

        self.priority_input_connections.push(priority_input_conns);
        self.rr_input_connections.push(rr_input_conns);
        self.priority_output_connections.push(priority_output_conns);
        self.rr_output_connections.push(rr_output_conns);

        // Empty belt lists (buffer-only model)
        self.priority_input_belts.push(vec![]);
        self.rr_input_belts.push(vec![]);
        self.priority_output_belts.push(vec![]);
        self.rr_output_belts.push(vec![]);
        self.input_rr_indices.push(0);
        self.output_rr_indices.push(0);

        id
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
        is_awake: bool,
    ) -> RouterId {
        let idx = self.is_awake.len();
        let id = RouterId::new(idx as u32, 0);
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(is_awake);

        // Create connection buffers (no belt IDs)
        let priority_input_conns: Vec<_> = (0..num_priority_inputs)
            .map(|_| self.input_buffers.add(id))
            .collect();
        let rr_input_conns: Vec<_> = (0..num_rr_inputs)
            .map(|_| self.input_buffers.add(id))
            .collect();
        let priority_output_conns: Vec<_> = (0..num_priority_outputs)
            .map(|_| self.output_buffers.add(id))
            .collect();
        let rr_output_conns: Vec<_> = (0..num_rr_outputs)
            .map(|_| self.output_buffers.add(id))
            .collect();

        self.priority_input_connections.push(priority_input_conns);
        self.rr_input_connections.push(rr_input_conns);
        self.priority_output_connections.push(priority_output_conns);
        self.rr_output_connections.push(rr_output_conns);

        // Empty belt lists (buffer-only model)
        self.priority_input_belts.push(vec![]);
        self.rr_input_belts.push(vec![]);
        self.priority_output_belts.push(vec![]);
        self.rr_output_belts.push(vec![]);
        self.input_rr_indices.push(input_rr_index);
        self.output_rr_indices.push(output_rr_index);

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
    ) -> Option<RouterConnectionId> {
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
    /// Returns `true` if the router was removed, `false` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    /// Also removes all associated connection buffers.
    pub fn remove(&mut self, id: RouterId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();

        // Remove connection buffers
        for &conn_id in &self.priority_input_connections[idx] {
            self.input_buffers.remove(conn_id);
        }
        for &conn_id in &self.rr_input_connections[idx] {
            self.input_buffers.remove(conn_id);
        }
        for &conn_id in &self.priority_output_connections[idx] {
            self.output_buffers.remove(conn_id);
        }
        for &conn_id in &self.rr_output_connections[idx] {
            self.output_buffers.remove(conn_id);
        }

        self.is_alive.clear_bit(idx);
        self.is_awake[idx] = false;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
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

    /// Returns whether a router is awake.
    #[inline]
    pub fn is_awake(&self, id: RouterId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Wakes a router.
    #[inline]
    pub fn wake(&mut self, id: RouterId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = true;
        }
    }

    /// Clears the awake flag for a router.
    #[inline]
    pub fn clear_awake(&mut self, id: RouterId) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = false;
        }
    }

    // === Configuration Accessors ===

    /// Returns the priority input belts for a router.
    pub fn priority_input_belts(&self, id: RouterId) -> &[BeltId] {
        self.priority_input_belts
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin input belts for a router.
    pub fn rr_input_belts(&self, id: RouterId) -> &[BeltId] {
        self.rr_input_belts
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the priority output belts for a router.
    pub fn priority_output_belts(&self, id: RouterId) -> &[BeltId] {
        self.priority_output_belts
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin output belts for a router.
    pub fn rr_output_belts(&self, id: RouterId) -> &[BeltId] {
        self.rr_output_belts
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns an iterator over all input belts for a router (priority + round-robin).
    pub fn all_input_belts(&self, id: RouterId) -> impl Iterator<Item = BeltId> + '_ {
        self.priority_input_belts(id)
            .iter()
            .copied()
            .chain(self.rr_input_belts(id).iter().copied())
    }

    /// Returns an iterator over all output belts for a router (priority + round-robin).
    pub fn all_output_belts(&self, id: RouterId) -> impl Iterator<Item = BeltId> + '_ {
        self.priority_output_belts(id)
            .iter()
            .copied()
            .chain(self.rr_output_belts(id).iter().copied())
    }

    // === Connection Buffer Accessors ===

    /// Returns the priority input connection IDs for a router.
    pub fn priority_input_connections(&self, id: RouterId) -> &[RouterConnectionId] {
        self.priority_input_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin input connection IDs for a router.
    pub fn rr_input_connections(&self, id: RouterId) -> &[RouterConnectionId] {
        self.rr_input_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the priority output connection IDs for a router.
    pub fn priority_output_connections(&self, id: RouterId) -> &[RouterConnectionId] {
        self.priority_output_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns the round-robin output connection IDs for a router.
    pub fn rr_output_connections(&self, id: RouterId) -> &[RouterConnectionId] {
        self.rr_output_connections
            .get(id.idx())
            .map(|v| v.as_slice())
            .unwrap_or(&[])
    }

    /// Returns an iterator over all input connections for a router.
    pub fn all_input_connections(
        &self,
        id: RouterId,
    ) -> impl Iterator<Item = RouterConnectionId> + '_ {
        self.priority_input_connections(id)
            .iter()
            .copied()
            .chain(self.rr_input_connections(id).iter().copied())
    }

    /// Returns an iterator over all output connections for a router.
    pub fn all_output_connections(
        &self,
        id: RouterId,
    ) -> impl Iterator<Item = RouterConnectionId> + '_ {
        self.priority_output_connections(id)
            .iter()
            .copied()
            .chain(self.rr_output_connections(id).iter().copied())
    }

    /// Returns a reference to the input buffers storage.
    pub fn input_buffers(&self) -> &RouterConnectionArrays {
        &self.input_buffers
    }

    /// Returns a mutable reference to the input buffers storage.
    pub fn input_buffers_mut(&mut self) -> &mut RouterConnectionArrays {
        &mut self.input_buffers
    }

    /// Returns a reference to the output buffers storage.
    pub fn output_buffers(&self) -> &RouterConnectionArrays {
        &self.output_buffers
    }

    /// Returns a mutable reference to the output buffers storage.
    pub fn output_buffers_mut(&mut self) -> &mut RouterConnectionArrays {
        &mut self.output_buffers
    }

    /// Returns mutable references to both input and output buffer storages.
    ///
    /// This enables simultaneous mutable access to both buffer pools, which is
    /// safe because they are stored in separate fields.
    pub fn buffers_mut(&mut self) -> (&mut RouterConnectionArrays, &mut RouterConnectionArrays) {
        (&mut self.input_buffers, &mut self.output_buffers)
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

    // === Execution Helpers ===

    /// Returns true if any input belt has an item at its front.
    pub fn any_input_has_front_item(&self, id: RouterId, belts: &[Belt]) -> bool {
        let check_belt = |belt_id: &BeltId| -> bool {
            belts
                .get(belt_id.idx())
                .is_some_and(|b| b.peek_front_stack().is_some())
        };

        self.priority_input_belts(id).iter().any(check_belt)
            || self.rr_input_belts(id).iter().any(check_belt)
    }

    /// Returns true if any output belt has space at its back.
    pub fn any_output_has_back_space(&self, id: RouterId, belts: &[Belt]) -> bool {
        let check_belt = |belt_id: &BeltId| -> bool {
            belts
                .get(belt_id.idx())
                .is_some_and(|b| b.empty_space_back() >= ITEM_SIZE)
        };

        self.priority_output_belts(id).iter().any(check_belt)
            || self.rr_output_belts(id).iter().any(check_belt)
    }

    // === Buffer-based Execution Helpers ===

    /// Returns true if a router uses the buffer model (graph-unified).
    ///
    /// A router uses the buffer model if it has connection buffers but NO belt IDs.
    /// Legacy routers created via `add()` have both belt IDs and connection buffers,
    /// so they should use the belt model. Pure buffer-model routers only have
    /// connection buffers.
    pub fn uses_buffer_model(&self, id: RouterId) -> bool {
        let idx = id.idx();
        if idx >= self.priority_input_connections.len() {
            return false;
        }
        // A router uses the buffer model only if it has connection buffers
        // AND no belt IDs (pure buffer-model router)
        let has_connections = !self.priority_input_connections[idx].is_empty()
            || !self.rr_input_connections[idx].is_empty()
            || !self.priority_output_connections[idx].is_empty()
            || !self.rr_output_connections[idx].is_empty();
        let has_belts = !self.priority_input_belts[idx].is_empty()
            || !self.rr_input_belts[idx].is_empty()
            || !self.priority_output_belts[idx].is_empty()
            || !self.rr_output_belts[idx].is_empty();
        has_connections && !has_belts
    }

    /// Returns true if any input buffer has an item.
    pub fn any_input_buffer_has_item(&self, id: RouterId) -> bool {
        let check_conn =
            |conn_id: &RouterConnectionId| -> bool { self.input_buffers.has_item_at(*conn_id) };

        self.priority_input_connections(id).iter().any(check_conn)
            || self.rr_input_connections(id).iter().any(check_conn)
    }

    /// Returns true if any output buffer has space (is empty).
    pub fn any_output_buffer_has_space(&self, id: RouterId) -> bool {
        let check_conn =
            |conn_id: &RouterConnectionId| -> bool { self.output_buffers.is_empty_at(*conn_id) };

        self.priority_output_connections(id).iter().any(check_conn)
            || self.rr_output_connections(id).iter().any(check_conn)
    }

    // === Batch Classification Methods ===

    /// Classify a single router for batch execution.
    ///
    /// Supports both buffer-model routers (created via `add_buffer_only`) and
    /// legacy belt-based routers (created via `add`). Buffer-model routers
    /// check their connection buffers; legacy routers check belt state.
    pub fn classify_single(
        &self,
        id: RouterId,
        belts: &[Belt],
        is_batchable: bool,
    ) -> RouterBatchClassification {
        if !is_batchable {
            return RouterBatchClassification::NeedsScalar;
        }

        if self.uses_buffer_model(id) {
            // Buffer-model routers: check buffer state
            let has_input = self.any_input_buffer_has_item(id);
            let has_output_space = self.any_output_buffer_has_space(id);

            if has_input && has_output_space {
                RouterBatchClassification::NeedsScalar
            } else {
                RouterBatchClassification::NoWork
            }
        } else {
            // Legacy belt-based routers: check belt state
            let has_input = self.any_input_has_front_item(id, belts);
            let has_output_space = self.any_output_has_back_space(id, belts);

            if has_input && has_output_space {
                RouterBatchClassification::HasWork
            } else {
                RouterBatchClassification::NoWork
            }
        }
    }

    /// Classify a batch of routers for execution.
    pub fn classify_batch(
        &self,
        router_ids: &[RouterId],
        belts: &[Belt],
        is_batchable_fn: impl Fn(RouterId) -> bool,
    ) -> RouterClassificationResult {
        let mut result = RouterClassificationResult::default();

        for &rid in router_ids {
            match self.classify_single(rid, belts, is_batchable_fn(rid)) {
                RouterBatchClassification::HasWork => result.has_work.push(rid),
                RouterBatchClassification::NoWork => result.no_work.push(rid),
                RouterBatchClassification::NeedsScalar => result.needs_scalar.push(rid),
            }
        }

        result
    }

    /// Clear awake flag for a batch of routers.
    pub fn clear_awake_batch(&mut self, router_ids: &[RouterId]) {
        for &rid in router_ids {
            self.clear_awake(rid);
        }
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
        stack: &Stack,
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
    fn try_assign_to_priority(stack: &Stack, priority_outputs: &mut [&mut Belt]) -> bool {
        for output in priority_outputs.iter_mut() {
            if output.add_item(Stack::new(stack.item_type, stack.item_count)) {
                return true;
            }
        }
        false
    }

    /// Try to assign a stack to RR outputs using round-robin.
    fn try_assign_rr(
        stack: &Stack,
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
            if rr_outputs[idx].add_item(Stack::new(stack.item_type, stack.item_count)) {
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
    pub fn execute_buffer_routing(&mut self, id: RouterId) -> bool {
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
            if let Some(stack) = self.input_buffers.take(input_conn) {
                if self.try_assign_buffer_to_outputs(
                    &stack,
                    &priority_outputs,
                    &rr_outputs,
                    &mut output_rr_idx,
                ) {
                    routed_any = true;
                } else {
                    // Put the stack back if we couldn't route it
                    self.input_buffers.put(input_conn, stack);
                }
            }
        }

        // Phase 2: RR inputs → Priority outputs (fill remaining priority space)
        if !priority_outputs.is_empty() {
            for &input_conn in &rr_inputs {
                if let Some(stack) = self.input_buffers.take(input_conn) {
                    if self.try_assign_buffer_to_priority(&stack, &priority_outputs) {
                        routed_any = true;
                    } else {
                        // Put the stack back if we couldn't route it
                        self.input_buffers.put(input_conn, stack);
                    }
                }
            }
        }

        // Phase 3: RR inputs → RR outputs (round-robin distribution)
        if !rr_inputs.is_empty() && !rr_outputs.is_empty() {
            for _ in 0..rr_inputs.len() {
                let input_conn = rr_inputs[input_rr_idx];
                if let Some(stack) = self.input_buffers.take(input_conn) {
                    if self.try_assign_buffer_rr(&stack, &rr_outputs, &mut output_rr_idx) {
                        routed_any = true;
                    } else {
                        // Put the stack back if we couldn't route it
                        self.input_buffers.put(input_conn, stack);
                    }
                }
                input_rr_idx = (input_rr_idx + 1) % rr_inputs.len();
            }
        }

        self.set_rr_indices(id, input_rr_idx, output_rr_idx);
        routed_any
    }

    /// Try to assign a stack to priority output buffers first, then RR output buffers.
    fn try_assign_buffer_to_outputs(
        &mut self,
        stack: &Stack,
        priority_outputs: &[RouterConnectionId],
        rr_outputs: &[RouterConnectionId],
        output_rr_idx: &mut usize,
    ) -> bool {
        if self.try_assign_buffer_to_priority(stack, priority_outputs) {
            return true;
        }
        self.try_assign_buffer_rr(stack, rr_outputs, output_rr_idx)
    }

    /// Try to assign a stack to priority output buffers (in order).
    fn try_assign_buffer_to_priority(
        &mut self,
        stack: &Stack,
        priority_outputs: &[RouterConnectionId],
    ) -> bool {
        for &output_conn in priority_outputs {
            if self.output_buffers.is_empty_at(output_conn) {
                // Create a new stack with multiplicity=1 for the buffer
                let buffer_stack = Stack::new(stack.item_type, stack.item_count);
                if self.output_buffers.put(output_conn, buffer_stack) {
                    return true;
                }
            }
        }
        false
    }

    /// Try to assign a stack to RR output buffers using round-robin.
    fn try_assign_buffer_rr(
        &mut self,
        stack: &Stack,
        rr_outputs: &[RouterConnectionId],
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
            if self.output_buffers.is_empty_at(output_conn) {
                let buffer_stack = Stack::new(stack.item_type, stack.item_count);
                if self.output_buffers.put(output_conn, buffer_stack) {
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

    fn try_assign_full(&mut self, stack: &Stack) -> bool {
        if self.try_assign_priority(stack) {
            return true;
        }

        self.try_assign_rr(stack)
    }

    fn try_assign_priority(&mut self, stack: &Stack) -> bool {
        let item_type = stack.item_type;
        let item_count = stack.item_count;

        for output in self.priority_outputs.iter_mut() {
            if output.add_item(Stack::new(item_type, item_count)) {
                return true;
            }
        }

        false
    }

    fn try_assign_rr(&mut self, stack: &Stack) -> bool {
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
            if self.rr_outputs[idx].add_item(Stack::new(item_type, item_count)) {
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

    fn stack(item_type: u16, item_count: u16) -> Stack {
        Stack::new(item_type, item_count)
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
