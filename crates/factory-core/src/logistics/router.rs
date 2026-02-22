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
//! use factory_core::logistics::config::SlotLimitConfigRegistry;
//! use factory_core::utils::builders::{Endpoint, SegmentBuilder};
//!
//! let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
//! // Split items from storage 0 to storages 1 and 2 (round-robin)
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(cfg, 1, 100)  // Storage 0: source
//!     .storage(1000, cfg)               // Storage 1: output
//!     .storage(1000, cfg)               // Storage 2: output
//!     .splitter(Endpoint::storage(0), 0, [Endpoint::storage(1), Endpoint::storage(2)])
//!     .build();
//! ```
//!
//! ## N:1 Merger
//! ```
//! use factory_core::logistics::config::SlotLimitConfigRegistry;
//! use factory_core::utils::builders::{Endpoint, SegmentBuilder};
//!
//! let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
//! // Merge storages 0, 1, 2 into storage 3
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(cfg, 1, 100)  // Storage 0
//!     .storage_with_items(cfg, 2, 100)  // Storage 1
//!     .storage_with_items(cfg, 3, 100)  // Storage 2
//!     .storage(1000, cfg)               // Storage 3: output
//!     .merger((0..3).map(Endpoint::storage), 0, Endpoint::storage(3))
//!     .build();
//! ```
//!
//! ## M:N Balancer
//! ```
//! use factory_core::logistics::config::SlotLimitConfigRegistry;
//! use factory_core::utils::builders::{Endpoint, SegmentBuilder};
//!
//! let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
//! // Balance 2 inputs to 3 outputs
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(cfg, 1, 100)  // Storage 0
//!     .storage_with_items(cfg, 2, 100)  // Storage 1
//!     .storage(1000, cfg)               // Storage 2
//!     .storage(1000, cfg)               // Storage 3
//!     .storage(1000, cfg)               // Storage 4
//!     .balancer((0..2).map(Endpoint::storage), 0, (2..5).map(Endpoint::storage))
//!     .build();
//! ```
//!
//! ## Router Chain (Manifold)
//! ```
//! use factory_core::logistics::config::SlotLimitConfigRegistry;
//! use factory_core::utils::builders::{EdgeSpec, Endpoint, SegmentBuilder};
//! use factory_core::logistics::RouterPortKind;
//!
//! let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
//! // Chain routers: Storage -> R0 -> R1 -> Storage
//! let segment = SegmentBuilder::new()
//!     .storage_with_items(cfg, 1, 100)  // Storage 0: source
//!     .storage(1000, cfg)               // Storage 1: output
//!     .edge(EdgeSpec::to_router(Endpoint::storage(0), 0, RouterPortKind::Priority))
//!     .edge(EdgeSpec::router_to_router(0, RouterPortKind::Priority, 1, RouterPortKind::Priority))
//!     .edge(EdgeSpec::from_router(1, RouterPortKind::Priority, Endpoint::storage(1)))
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
use crate::logistics::{Belt, MultiStack, Stack};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{RouterId, TICK_NEVER, Ticks};

// =============================================================================
// Router Port Types
// =============================================================================

/// Distinguishes priority from round-robin router ports.
///
/// Used at API boundaries where direction (input/output) is inferred from context,
/// such as `NodeRef::ExistingRouter` and `connect_belt_to_router`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RouterPortKind {
    /// Priority port (processed/filled first, in order).
    Priority,
    /// Round-robin port (processed/filled after priority, round-robin).
    RoundRobin,
}

/// Direction of a router port: whether items flow into or out of the router.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PortDirection {
    /// Items flow into the router through this port.
    Input,
    /// Items flow out of the router through this port.
    Output,
}

/// Router port combining kind (priority/round-robin) with direction (input/output).
///
/// Used internally by `RouterArrays` and the graph layer to identify specific port
/// lists. Public APIs that know direction from context use `RouterPortKind` instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RouterPort {
    pub kind: RouterPortKind,
    pub direction: PortDirection,
}

impl RouterPort {
    pub const PRIORITY_INPUT: Self = Self {
        kind: RouterPortKind::Priority,
        direction: PortDirection::Input,
    };
    pub const PRIORITY_OUTPUT: Self = Self {
        kind: RouterPortKind::Priority,
        direction: PortDirection::Output,
    };
    pub const RR_INPUT: Self = Self {
        kind: RouterPortKind::RoundRobin,
        direction: PortDirection::Input,
    };
    pub const RR_OUTPUT: Self = Self {
        kind: RouterPortKind::RoundRobin,
        direction: PortDirection::Output,
    };

    /// Creates a `RouterPort` from a kind and direction.
    pub fn new(kind: RouterPortKind, direction: PortDirection) -> Self {
        Self { kind, direction }
    }

    /// Returns true if this is an input port.
    pub fn is_input(self) -> bool {
        self.direction == PortDirection::Input
    }

    /// Returns true if this is an output port.
    #[cfg(test)]
    pub fn is_output(self) -> bool {
        self.direction == PortDirection::Output
    }
}

// =============================================================================
// Router Info (for queries)
// =============================================================================

/// Information about a router's connection topology.
///
/// Returned by query APIs at the `RouterArrays`, `Segment`, `World`, and
/// `ClientSubsystem` levels. Provides enough information for UI display
/// of router state.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RouterInfo {
    /// Number of priority input connections.
    pub num_priority_inputs: usize,
    /// Number of round-robin input connections.
    pub num_rr_inputs: usize,
    /// Number of priority output connections.
    pub num_priority_outputs: usize,
    /// Number of round-robin output connections.
    pub num_rr_outputs: usize,
}

impl RouterInfo {
    /// Total number of input connections (priority + round-robin).
    pub fn num_inputs(&self) -> usize {
        self.num_priority_inputs + self.num_rr_inputs
    }

    /// Total number of output connections (priority + round-robin).
    pub fn num_outputs(&self) -> usize {
        self.num_priority_outputs + self.num_rr_outputs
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
/// use factory_core::utils::WakeableArrays;
///
/// let mut router_arrays = RouterArrays::new();
///
/// // Create routers — ports start empty, added as belts connect
/// let splitter = router_arrays.add_buffer_only();
/// let merger = router_arrays.add_buffer_only();
///
/// // Wake both routers for initial execution at tick 1
/// router_arrays.wake(splitter, 1);
/// router_arrays.wake(merger, 1);
///
/// // Check round-robin state
/// let (input_idx, output_idx) = router_arrays.rr_indices(splitter);
/// assert_eq!(input_idx, 0);
/// assert_eq!(output_idx, 0);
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
    /// Wake state - router runs when wake_at_tick <= current_tick.
    /// Uses `TICK_NEVER` to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,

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

    // === PRE-ALLOCATED BUFFERS (not yet connected to belts) ===
    /// Pre-allocated priority input buffers awaiting belt connection.
    preallocated_priority_inputs: Vec<Vec<ConnectionBufferId>>,
    /// Pre-allocated round-robin input buffers awaiting belt connection.
    preallocated_rr_inputs: Vec<Vec<ConnectionBufferId>>,
    /// Pre-allocated priority output buffers awaiting belt connection.
    preallocated_priority_outputs: Vec<Vec<ConnectionBufferId>>,
    /// Pre-allocated round-robin output buffers awaiting belt connection.
    preallocated_rr_outputs: Vec<Vec<ConnectionBufferId>>,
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

    /// Adds a router with empty port lists.
    ///
    /// This creates a router that will use the segment's `ConnectionBufferArrays` pool.
    /// Ports are registered dynamically via `append_port` as belts connect to them.
    ///
    /// Returns the RouterId for the new router.
    pub fn add_buffer_only(&mut self) -> RouterId {
        if let Some(reuse_idx) = self.free_list.pop() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            let generation = self.generations[idx].wrapping_add(1);
            self.generations[idx] = generation;
            self.is_alive.set(idx);
            self.wake_at_tick[idx] = 1; // Schedule for tick 1

            // Clear connection lists (already empty from remove(), but be explicit)
            self.priority_input_connections[idx].clear();
            self.rr_input_connections[idx].clear();
            self.priority_output_connections[idx].clear();
            self.rr_output_connections[idx].clear();

            // Clear pre-allocated buffer lists
            self.preallocated_priority_inputs[idx].clear();
            self.preallocated_rr_inputs[idx].clear();
            self.preallocated_priority_outputs[idx].clear();
            self.preallocated_rr_outputs[idx].clear();

            self.input_rr_indices[idx] = 0;
            self.output_rr_indices[idx] = 0;

            self.dead_count -= 1;
            RouterId::new(reuse_idx, generation)
        } else {
            // Append new slot
            let idx = self.wake_at_tick.len();
            let id = RouterId::new(idx as u32, 0);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.wake_at_tick.push(1); // Schedule for tick 1

            // Empty connection lists — ports added via append_port when belts connect
            self.priority_input_connections.push(Vec::new());
            self.rr_input_connections.push(Vec::new());
            self.priority_output_connections.push(Vec::new());
            self.rr_output_connections.push(Vec::new());

            // Empty pre-allocated buffer lists
            self.preallocated_priority_inputs.push(Vec::new());
            self.preallocated_rr_inputs.push(Vec::new());
            self.preallocated_priority_outputs.push(Vec::new());
            self.preallocated_rr_outputs.push(Vec::new());

            self.input_rr_indices.push(0);
            self.output_rr_indices.push(0);

            id
        }
    }

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: wake(), drain_due() provided by WakeableArrays trait

    /// Removes a router, marking it as a tombstone.
    ///
    /// Returns the connection buffer IDs if the router was removed (so the caller
    /// can remove them from the pool), or `None` if the ID was invalid.
    /// The slot will be reused by future `add()` calls.
    ///
    /// This method also clears connection lists, unlike the generic `mark_removed()`.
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
        buffer_ids.extend(self.preallocated_priority_inputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_rr_inputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_priority_outputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_rr_outputs[idx].iter().copied());

        // Clear connection and pre-allocated lists
        self.priority_input_connections[idx].clear();
        self.rr_input_connections[idx].clear();
        self.priority_output_connections[idx].clear();
        self.rr_output_connections[idx].clear();
        self.preallocated_priority_inputs[idx].clear();
        self.preallocated_rr_inputs[idx].clear();
        self.preallocated_priority_outputs[idx].clear();
        self.preallocated_rr_outputs[idx].clear();

        self.is_alive.clear_bit(idx);
        self.wake_at_tick[idx] = TICK_NEVER;
        self.dead_count += 1;
        self.free_list.push(id.index);
        Some(buffer_ids)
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

    /// Returns connection topology info for a router.
    ///
    /// Returns `None` if the router ID is invalid or has been removed.
    pub fn router_info(&self, id: RouterId) -> Option<RouterInfo> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        Some(RouterInfo {
            num_priority_inputs: self
                .priority_input_connections
                .get(idx)
                .map(|v| v.len())
                .unwrap_or(0),
            num_rr_inputs: self
                .rr_input_connections
                .get(idx)
                .map(|v| v.len())
                .unwrap_or(0),
            num_priority_outputs: self
                .priority_output_connections
                .get(idx)
                .map(|v| v.len())
                .unwrap_or(0),
            num_rr_outputs: self
                .rr_output_connections
                .get(idx)
                .map(|v| v.len())
                .unwrap_or(0),
        })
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

    /// Returns a mutable reference to the connection list for a given port.
    fn port_connections_mut(
        &mut self,
        idx: usize,
        port: RouterPort,
    ) -> &mut Vec<ConnectionBufferId> {
        match (port.kind, port.direction) {
            (RouterPortKind::Priority, PortDirection::Input) => {
                &mut self.priority_input_connections[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Input) => {
                &mut self.rr_input_connections[idx]
            }
            (RouterPortKind::Priority, PortDirection::Output) => {
                &mut self.priority_output_connections[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Output) => {
                &mut self.rr_output_connections[idx]
            }
        }
    }

    // === Port Modification ===

    /// Appends a new port to a router. Returns the port index of the new slot.
    ///
    /// The caller is responsible for allocating the `ConnectionBufferId` from the
    /// connection buffer pool before calling this method.
    ///
    /// # Panics
    /// Panics if `id` is not a valid router.
    pub(crate) fn append_port(
        &mut self,
        id: RouterId,
        port: RouterPort,
        buffer_id: ConnectionBufferId,
    ) -> usize {
        assert!(self.is_valid(id), "append_port: invalid router ID {id:?}");
        let idx = id.idx();
        let connections = self.port_connections_mut(idx, port);
        let port_index = connections.len();
        connections.push(buffer_id);
        port_index
    }

    /// Stores a pre-allocated buffer for a router port that doesn't have a belt yet.
    ///
    /// The buffer is added to a queue for the given `(router_id, port)` combination.
    /// When a belt later connects to this port kind, `claim_preallocated_buffer`
    /// returns the buffer instead of requiring a fresh allocation.
    pub(crate) fn store_preallocated_buffer(
        &mut self,
        router_id: RouterId,
        port: RouterPort,
        buffer_id: ConnectionBufferId,
    ) {
        self.preallocated_buffers_mut(router_id.idx(), port)
            .push(buffer_id);
    }

    /// Claims a pre-allocated buffer for a router port, if one is available.
    ///
    /// Returns `Some(buffer_id)` and removes it from the queue, or `None` if
    /// no pre-allocated buffer exists for this `(router_id, port)`.
    pub(crate) fn claim_preallocated_buffer(
        &mut self,
        router_id: RouterId,
        port: RouterPort,
    ) -> Option<ConnectionBufferId> {
        self.preallocated_buffers_mut(router_id.idx(), port).pop()
    }

    fn preallocated_buffers_mut(
        &mut self,
        idx: usize,
        port: RouterPort,
    ) -> &mut Vec<ConnectionBufferId> {
        match (port.kind, port.direction) {
            (RouterPortKind::Priority, PortDirection::Input) => {
                &mut self.preallocated_priority_inputs[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Input) => {
                &mut self.preallocated_rr_inputs[idx]
            }
            (RouterPortKind::Priority, PortDirection::Output) => {
                &mut self.preallocated_priority_outputs[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Output) => {
                &mut self.preallocated_rr_outputs[idx]
            }
        }
    }

    /// Removes a port from a router by its connection buffer ID.
    ///
    /// Searches the port list for a matching buffer ID and removes it.
    /// Returns the `ConnectionBufferId` if found, or `None` if not found.
    pub(crate) fn remove_port_by_buffer(
        &mut self,
        id: RouterId,
        port: RouterPort,
        buffer_id: ConnectionBufferId,
    ) -> Option<ConnectionBufferId> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();
        let connections = self.port_connections_mut(idx, port);
        let pos = connections.iter().position(|&id| id == buffer_id)?;
        let removed = connections.remove(pos);
        if port.kind == RouterPortKind::RoundRobin {
            let rr_index = match port.direction {
                PortDirection::Input => &mut self.input_rr_indices[idx],
                PortDirection::Output => &mut self.output_rr_indices[idx],
            };
            *rr_index = 0;
        }
        Some(removed)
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
                let Some(stack) = input.peek_front_stack() else {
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
                        let Some(stack) = input.peek_front_stack() else {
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
                    let assigned = if let Some(stack) = rr_inputs[idx].peek_front_stack() {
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
            if output.add_item(*stack) {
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
            if rr_outputs[idx].add_item(*stack) {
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
    /// Unlike [`execute_routing`](Self::execute_routing) which loops until no
    /// progress (draining multiple items per call), this method processes at
    /// most one item per phase. This is correct because single-stack buffers
    /// have capacity 1 — each input buffer holds at most one item, so there
    /// is nothing to loop over.
    ///
    /// Returns `true` if any items were routed.
    pub fn execute_buffer_routing(
        &mut self,
        id: RouterId,
        pool: &mut ConnectionBufferArrays,
    ) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();

        let (mut input_rr_idx, mut output_rr_idx) = self.rr_indices(id);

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

        // Pass connection slices by reference — pool is a separate &mut parameter,
        // so borrowing self's connection Vecs immutably doesn't conflict.
        let routed = Self::route_buffers(
            pool,
            &self.priority_input_connections[idx],
            &self.rr_input_connections[idx],
            &self.priority_output_connections[idx],
            &self.rr_output_connections[idx],
            &mut input_rr_idx,
            &mut output_rr_idx,
        );

        self.set_rr_indices(id, input_rr_idx, output_rr_idx);
        routed
    }

    /// Core routing logic operating on connection slices by reference.
    ///
    /// Separated from `execute_buffer_routing` to avoid cloning 4 Vec<ConnectionBufferId>
    /// per router per tick. The caller passes immutable slices from `self` and a separate
    /// `&mut pool`, which the borrow checker accepts as disjoint.
    fn route_buffers(
        pool: &mut ConnectionBufferArrays,
        priority_inputs: &[ConnectionBufferId],
        rr_inputs: &[ConnectionBufferId],
        priority_outputs: &[ConnectionBufferId],
        rr_outputs: &[ConnectionBufferId],
        input_rr_idx: &mut usize,
        output_rr_idx: &mut usize,
    ) -> bool {
        let mut routed_any = false;

        // Phase 1: Priority inputs → Priority outputs → RR outputs
        for &input_conn in priority_inputs {
            if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                if Self::try_assign_buffer_to_outputs(
                    pool,
                    &stack,
                    priority_outputs,
                    rr_outputs,
                    output_rr_idx,
                ) {
                    routed_any = true;
                } else {
                    Self::put_to_input_buffer(pool, input_conn, stack);
                }
            }
        }

        // Phase 2: RR inputs → Priority outputs (fill remaining priority space)
        if !priority_outputs.is_empty() && !rr_inputs.is_empty() {
            for _ in 0..rr_inputs.len() {
                let input_conn = rr_inputs[*input_rr_idx];
                if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                    if Self::try_assign_buffer_to_priority(pool, &stack, priority_outputs) {
                        routed_any = true;
                        *input_rr_idx = (*input_rr_idx + 1) % rr_inputs.len();
                    } else {
                        Self::put_to_input_buffer(pool, input_conn, stack);
                        break; // all priority outputs full
                    }
                } else {
                    *input_rr_idx = (*input_rr_idx + 1) % rr_inputs.len();
                }
            }
        }

        // Phase 3: RR inputs → RR outputs (round-robin distribution)
        if !rr_inputs.is_empty() && !rr_outputs.is_empty() {
            for _ in 0..rr_inputs.len() {
                let input_conn = rr_inputs[*input_rr_idx];
                if let Some(stack) = Self::take_from_input_buffer(pool, input_conn) {
                    if Self::try_assign_buffer_rr(pool, &stack, rr_outputs, output_rr_idx) {
                        routed_any = true;
                        *input_rr_idx = (*input_rr_idx + 1) % rr_inputs.len();
                    } else {
                        Self::put_to_input_buffer(pool, input_conn, stack);
                        break; // all RR outputs full
                    }
                } else {
                    *input_rr_idx = (*input_rr_idx + 1) % rr_inputs.len();
                }
            }
        }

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

    /// Verifies the internal invariants of the router arrays, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self, connection_buffers: &ConnectionBufferArrays) {
        let len = self.wake_at_tick.len();

        // 1. Parallel array lengths
        debug_assert_eq!(self.input_rr_indices.len(), len);
        debug_assert_eq!(self.output_rr_indices.len(), len);
        debug_assert_eq!(self.priority_input_connections.len(), len);
        debug_assert_eq!(self.rr_input_connections.len(), len);
        debug_assert_eq!(self.priority_output_connections.len(), len);
        debug_assert_eq!(self.rr_output_connections.len(), len);
        debug_assert_eq!(self.preallocated_priority_inputs.len(), len);
        debug_assert_eq!(self.preallocated_rr_inputs.len(), len);
        debug_assert_eq!(self.preallocated_priority_outputs.len(), len);
        debug_assert_eq!(self.preallocated_rr_outputs.len(), len);
        debug_assert_eq!(self.generations.len(), len);

        // 2. is_alive bitmap capacity
        debug_assert!(
            self.is_alive.len() >= len,
            "is_alive bitmap too small: len()={}, arrays.len()={}",
            self.is_alive.len(),
            len
        );

        // 3. Free list validity
        for &idx in &self.free_list {
            let idx_usize = idx as usize;
            debug_assert!(
                idx_usize < len,
                "free_list contains out-of-bounds index {}",
                idx
            );
            debug_assert!(
                !self.is_alive.get(idx_usize),
                "free_list index {} is marked alive",
                idx
            );
        }

        // 4. Alive count consistency
        let actual_alive = self.is_alive.iter_set_bits().count();
        let expected_alive = len - self.dead_count;
        debug_assert_eq!(
            actual_alive, expected_alive,
            "alive bitmap count={} != len - dead_count={}",
            actual_alive, expected_alive
        );

        // 5. Per-alive-router invariants
        for idx in self.is_alive.iter_set_bits() {
            let rr_input_count = self.rr_input_connections[idx].len();
            let rr_output_count = self.rr_output_connections[idx].len();

            // 5a. RR index bounds (when ports are non-empty)
            if rr_input_count > 0 {
                debug_assert!(
                    self.input_rr_indices[idx] < rr_input_count,
                    "router[{}]: input_rr_index={} >= rr_input_count={}",
                    idx,
                    self.input_rr_indices[idx],
                    rr_input_count
                );
            }
            if rr_output_count > 0 {
                debug_assert!(
                    self.output_rr_indices[idx] < rr_output_count,
                    "router[{}]: output_rr_index={} >= rr_output_count={}",
                    idx,
                    self.output_rr_indices[idx],
                    rr_output_count
                );
            }

            // 5b. All buffer IDs in port lists are valid
            let port_lists: [&[ConnectionBufferId]; 4] = [
                &self.priority_input_connections[idx],
                &self.rr_input_connections[idx],
                &self.priority_output_connections[idx],
                &self.rr_output_connections[idx],
            ];
            for list in &port_lists {
                for &buf_id in *list {
                    debug_assert!(
                        connection_buffers.is_valid(buf_id),
                        "router[{}]: buffer ID {:?} is invalid in connection pool",
                        idx,
                        buf_id
                    );
                }
            }

            // 5c. No duplicate buffer IDs across port lists (O(n^2), no allocation)
            for (li, list_i) in port_lists.iter().enumerate() {
                for (ei, &buf_id) in list_i.iter().enumerate() {
                    // Check against earlier entries in same list
                    for &other in &list_i[..ei] {
                        debug_assert!(
                            buf_id != other,
                            "router[{}]: duplicate buffer ID {:?}",
                            idx,
                            buf_id
                        );
                    }
                    // Check against all entries in earlier lists
                    for earlier_list in &port_lists[..li] {
                        for &other in *earlier_list {
                            debug_assert!(
                                buf_id != other,
                                "router[{}]: duplicate buffer ID {:?}",
                                idx,
                                buf_id
                            );
                        }
                    }
                }
            }
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self, _connection_buffers: &ConnectionBufferArrays) {}
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

impl TombstonedArrays for RouterArrays {
    type Id = RouterId;

    #[inline]
    fn is_alive(&self) -> &PackedBitmap {
        &self.is_alive
    }

    #[inline]
    fn is_alive_mut(&mut self) -> &mut PackedBitmap {
        &mut self.is_alive
    }

    #[inline]
    fn generations(&self) -> &[u32] {
        &self.generations
    }

    #[inline]
    fn generations_mut(&mut self) -> &mut Vec<u32> {
        &mut self.generations
    }

    #[inline]
    fn dead_count(&self) -> usize {
        self.dead_count
    }

    #[inline]
    fn set_dead_count(&mut self, count: usize) {
        self.dead_count = count;
    }

    #[inline]
    fn free_list_mut(&mut self) -> &mut Vec<u32> {
        &mut self.free_list
    }
}

impl WakeableArrays for RouterArrays {
    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    fn drain_due_parts(&mut self) -> (&PackedBitmap, &[u32], &mut [Ticks]) {
        (&self.is_alive, &self.generations, &mut self.wake_at_tick)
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
                let Some(stack) = self.priority_inputs[input_idx].peek_front_stack() else {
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

        let input_len = self.rr_inputs.len();
        if input_len == 0 {
            return;
        }

        if self.input_rr_index >= input_len {
            self.input_rr_index %= input_len;
        }

        // Use round-robin input polling to ensure fair interleaving (A, B, C, A, B, C, ...)
        // Advances index after each successful route to maintain round-robin order.
        loop {
            let start_idx = self.input_rr_index;

            loop {
                let idx = self.input_rr_index;

                if let Some(stack) = self.rr_inputs[idx].peek_front_stack() {
                    if self.try_assign_priority(&stack) {
                        let removed = self.rr_inputs[idx].remove_item();
                        debug_assert!(removed.is_some());
                        self.input_rr_index = (self.input_rr_index + 1) % input_len;
                        break; // After success, restart scan from new index
                    } else {
                        return; // Output full, stop entirely
                    }
                }

                // Input empty, try next
                self.input_rr_index = (self.input_rr_index + 1) % input_len;
                if self.input_rr_index == start_idx {
                    // Checked all inputs, none had items
                    return;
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

        // Only advances index on successful routing to preserve round-robin order across calls.
        for _ in 0..input_len {
            let idx = self.input_rr_index;

            if let Some(stack) = self.rr_inputs[idx].peek_front_stack() {
                if self.try_assign_rr(&stack) {
                    let removed = self.rr_inputs[idx].remove_item();
                    debug_assert!(removed.is_some());
                    self.input_rr_index = (self.input_rr_index + 1) % input_len;
                    return; // Routed one item, try next input next call
                } else {
                    return; // Outputs full, stop trying
                }
            }
            // Input empty, try next input (don't advance persisted index)
            self.input_rr_index = (self.input_rr_index + 1) % input_len;
        }
    }

    fn try_assign_full(&mut self, stack: &Stack) -> bool {
        if self.try_assign_priority(stack) {
            return true;
        }

        self.try_assign_rr(stack)
    }

    fn try_assign_priority(&mut self, stack: &Stack) -> bool {
        for output in self.priority_outputs.iter_mut() {
            if output.add_item(*stack) {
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

        for offset in 0..len {
            let idx = (self.output_rr_index + offset) % len;
            if self.rr_outputs[idx].add_item(*stack) {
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
    use crate::logistics::buffer::ConnectionBufferId;

    fn buf(idx: u32) -> ConnectionBufferId {
        ConnectionBufferId::new(idx, 0)
    }

    // =========================================================================
    // RouterInfo Tests
    // =========================================================================

    #[test]
    fn router_info_returns_correct_counts() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(11));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(12));
        arrays.append_port(id, RouterPort::PRIORITY_OUTPUT, buf(20));
        arrays.append_port(id, RouterPort::PRIORITY_OUTPUT, buf(21));
        arrays.append_port(id, RouterPort::PRIORITY_OUTPUT, buf(22));

        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_priority_inputs, 2);
        assert_eq!(info.num_rr_inputs, 1);
        assert_eq!(info.num_priority_outputs, 3);
        assert_eq!(info.num_rr_outputs, 0);
        assert_eq!(info.num_inputs(), 3);
        assert_eq!(info.num_outputs(), 3);
    }

    #[test]
    fn router_info_returns_none_for_invalid_id() {
        let arrays = RouterArrays::new();
        let invalid = RouterId::new(99, 0);
        assert!(arrays.router_info(invalid).is_none());
    }

    #[test]
    fn router_info_returns_none_for_removed_router() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.remove(id);
        assert!(arrays.router_info(id).is_none());
    }

    // =========================================================================
    // append_port Tests
    // =========================================================================

    #[test]
    fn append_port_grows_port_list() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();

        let idx0 = arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));
        assert_eq!(idx0, 0);

        let idx1 = arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(11));
        assert_eq!(idx1, 1);

        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_priority_inputs, 2);
        assert_eq!(info.num_rr_inputs, 0);
    }

    #[test]
    fn append_port_handles_multiple_port_types() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();

        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(1));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(2));
        arrays.append_port(id, RouterPort::PRIORITY_OUTPUT, buf(3));
        arrays.append_port(id, RouterPort::RR_OUTPUT, buf(4));

        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_priority_inputs, 1);
        assert_eq!(info.num_rr_inputs, 1);
        assert_eq!(info.num_priority_outputs, 1);
        assert_eq!(info.num_rr_outputs, 1);
    }

    // =========================================================================
    // remove_port_by_buffer Tests
    // =========================================================================

    #[test]
    fn remove_port_by_buffer_finds_and_removes() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(20));
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(30));

        let removed = arrays.remove_port_by_buffer(id, RouterPort::PRIORITY_INPUT, buf(20));
        assert_eq!(removed, Some(buf(20)));
        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_priority_inputs, 2);
    }

    #[test]
    fn remove_port_by_buffer_returns_none_for_missing() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));

        let removed = arrays.remove_port_by_buffer(id, RouterPort::PRIORITY_INPUT, buf(99));
        assert_eq!(removed, None);
    }

    #[test]
    fn remove_port_by_buffer_returns_none_for_invalid_router() {
        let mut arrays = RouterArrays::new();
        let invalid = RouterId::new(99, 0);
        let removed = arrays.remove_port_by_buffer(invalid, RouterPort::PRIORITY_INPUT, buf(10));
        assert_eq!(removed, None);
    }

    #[test]
    fn remove_port_by_buffer_resets_rr_index() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::RR_INPUT, buf(10));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(20));
        arrays.set_rr_indices(id, 1, 0);

        arrays.remove_port_by_buffer(id, RouterPort::RR_INPUT, buf(10));
        let (input_rr, _) = arrays.rr_indices(id);
        assert_eq!(input_rr, 0);
    }

    // =========================================================================
    // RouterPort Tests
    // =========================================================================

    #[test]
    fn router_port_is_input_output() {
        assert!(RouterPort::PRIORITY_INPUT.is_input());
        assert!(RouterPort::RR_INPUT.is_input());
        assert!(!RouterPort::PRIORITY_OUTPUT.is_input());
        assert!(!RouterPort::RR_OUTPUT.is_input());

        assert!(!RouterPort::PRIORITY_INPUT.is_output());
        assert!(!RouterPort::RR_INPUT.is_output());
        assert!(RouterPort::PRIORITY_OUTPUT.is_output());
        assert!(RouterPort::RR_OUTPUT.is_output());
    }

    #[test]
    fn router_port_new_and_fields() {
        let port = RouterPort::new(RouterPortKind::Priority, PortDirection::Input);
        assert_eq!(port, RouterPort::PRIORITY_INPUT);
        assert_eq!(port.kind, RouterPortKind::Priority);
        assert_eq!(port.direction, PortDirection::Input);
    }
}
