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

use crate::logistics::MultiStack;
use crate::logistics::buffer::ConnectionBufferArrays;
use crate::utils::FlatVecMap;
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::ConnectionBufferId;
use factory_types::{RouterGeneration, RouterId, TICK_NEVER, Ticks};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::collections::BTreeSet;

// =============================================================================
// Router Port Types
// =============================================================================

/// Distinguishes priority from round-robin router ports.
///
/// Used at API boundaries where direction (input/output) is inferred from context,
/// such as `NodeRef::ExistingRouter` and `connect_belt_to_router`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub enum RouterPortKind {
    /// Priority port (processed/filled first, in order).
    Priority,
    /// Round-robin port (processed/filled after priority, round-robin).
    RoundRobin,
}

impl RouterPortKind {
    /// Returns the opposite kind: Priority ↔ RoundRobin.
    pub fn opposite(self) -> Self {
        match self {
            RouterPortKind::Priority => RouterPortKind::RoundRobin,
            RouterPortKind::RoundRobin => RouterPortKind::Priority,
        }
    }
}

/// Direction of a router port: whether items flow into or out of the router.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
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
// Router Port Slot (position-aware port reference)
// =============================================================================

/// A specific position in a router's port list.
///
/// Combines port kind (priority/round-robin) with an index into that kind's
/// port list. Used in APIs that need positional information, such as
/// reassignment results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct RouterPortSlot {
    /// Whether this is a priority or round-robin port.
    pub kind: RouterPortKind,
    /// Position within the port list for this kind.
    pub index: usize,
}

impl RouterPortSlot {
    /// Creates a new port slot reference at a specific index.
    pub fn new(kind: RouterPortKind, index: usize) -> Self {
        Self { kind, index }
    }

    /// Creates a port slot that appends to the end of the target list.
    ///
    /// Internally uses `usize::MAX` which is clamped to the list length.
    pub fn append(kind: RouterPortKind) -> Self {
        Self {
            kind,
            index: usize::MAX,
        }
    }
}

// =============================================================================
// Port Reassignment Result
// =============================================================================

/// Result of a port-kind reassignment attempt on a router.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReassignResult {
    /// Buffer was moved between port lists.
    Moved {
        /// The slot the buffer was removed from.
        from: RouterPortSlot,
        /// The slot the buffer was inserted into.
        to: RouterPortSlot,
    },
    /// Buffer was already in the target list (no change).
    AlreadyCorrect(RouterPortSlot),
    /// Buffer was not found in any port list, or the router is invalid.
    NotFound,
}

// =============================================================================
// Router Info (for queries)
// =============================================================================

/// Information about a router's connection topology.
///
/// Returned by query APIs at the `RouterArrays`, `Segment`, `Universe`, and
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
/// ## Slot lifecycle invariants
///
/// Bespoke tombstoned SoA: per-tick iteration over narrow `u16` `RouterId`
/// keys with a `PackedBitmap` liveness bitmap and parallel `Vec` columns.
///
/// `RouterId` is a narrow `u16` slot index; the per-slot
/// `generations: Vec<RouterGeneration>` sidecar lives inside this struct and is
/// consulted only at wire ingress via
/// `Universe::validate_router_ref`. Internal
/// `is_valid` checks are pure liveness.
///
/// The `remove`, `tombstone`, and `allocate` methods are the only
/// sanctioned slot-lifecycle mutators and must honor the atomicity
/// contract documented in
/// `crates/factory-core/src/utils/soa_lifecycle.rs`.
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
/// // Wake both routers for initial execution at tick 1.
/// // `None` for the dirty bitmap — server-only doc example.
/// router_arrays.wake(splitter, 1, None);
/// router_arrays.wake(merger, 1, None);
///
/// // Check round-robin state
/// let (input_idx, output_idx) = router_arrays.rr_indices(splitter);
/// assert_eq!(input_idx, 0);
/// assert_eq!(output_idx, 0);
/// ```
#[derive(Debug, Default, Clone, PartialEq, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct RouterArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<RouterGeneration>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Min-first set of reusable slot indices (from removed routers).
    free_list: BTreeSet<u16>,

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
    priority_input_connections: FlatVecMap<ConnectionBufferId>,
    /// Connection IDs for round-robin input buffers (stored in segment's ConnectionBufferArrays).
    rr_input_connections: FlatVecMap<ConnectionBufferId>,
    /// Connection IDs for priority output buffers (stored in segment's ConnectionBufferArrays).
    priority_output_connections: FlatVecMap<ConnectionBufferId>,
    /// Connection IDs for round-robin output buffers (stored in segment's ConnectionBufferArrays).
    rr_output_connections: FlatVecMap<ConnectionBufferId>,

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
        if let Some(reuse_idx) = self.free_list.pop_first() {
            // Reuse a tombstoned slot
            let idx = reuse_idx as usize;
            self.generations[idx] = self.generations[idx].bumped();
            self.is_alive.set(idx);
            self.wake_at_tick[idx] = 1; // Schedule for tick 1

            // Clear connection lists (already empty from remove(), but be explicit)
            self.priority_input_connections.clear_entity(idx);
            self.rr_input_connections.clear_entity(idx);
            self.priority_output_connections.clear_entity(idx);
            self.rr_output_connections.clear_entity(idx);

            // Clear pre-allocated buffer lists
            self.preallocated_priority_inputs[idx].clear();
            self.preallocated_rr_inputs[idx].clear();
            self.preallocated_priority_outputs[idx].clear();
            self.preallocated_rr_outputs[idx].clear();

            self.input_rr_indices[idx] = 0;
            self.output_rr_indices[idx] = 0;

            self.dead_count -= 1;
            RouterId::new(reuse_idx)
        } else {
            // Append new slot
            let idx = self.wake_at_tick.len();
            debug_assert!(
                idx < factory_types::SEGMENT_LOCAL_ID_CAP,
                "RouterId space exhausted: append would mint the NONE sentinel"
            );
            let id = RouterId::new(idx as u16);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(RouterGeneration::ZERO);
            self.wake_at_tick.push(1); // Schedule for tick 1

            // Empty connection lists — ports added via append_port when belts connect
            self.priority_input_connections.push_entity(&[]);
            self.rr_input_connections.push_entity(&[]);
            self.priority_output_connections.push_entity(&[]);
            self.rr_output_connections.push_entity(&[]);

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

    /// Returns `true` if another id can be minted without exceeding the
    /// segment-local id-space cap (`SEGMENT_LOCAL_ID_CAP`): either a tombstoned
    /// slot is free for reuse, or the high-water length is still below the cap.
    /// The free-list reuse branch is never gated — a container at the cap with
    /// freed slots still reports capacity.
    #[inline]
    pub fn has_capacity(&self) -> bool {
        !self.free_list.is_empty() || self.generations.len() < factory_types::SEGMENT_LOCAL_ID_CAP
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
    /// Clears connection lists + wake schedule, then delegates the
    /// `is_alive` / `dead_count` / `free_list` sequence to
    /// `TombstonedArrays::mark_removed`. `tracking` (if `Some`) gets the
    /// router's bit set in `router_removed` so client cache pruning can
    /// observe the tombstone — pass `None` for server-only builds that
    /// don't track cache state.
    pub fn remove(
        &mut self,
        id: RouterId,
        tracking: Option<&mut crate::utils::CacheTracking>,
    ) -> Option<Vec<ConnectionBufferId>> {
        if !self.is_valid(id) {
            return None;
        }
        let idx = id.idx();

        // Collect all connection buffer IDs for caller to remove from pool
        let mut buffer_ids = Vec::new();
        buffer_ids.extend_from_slice(self.priority_input_connections.get(idx));
        buffer_ids.extend_from_slice(self.rr_input_connections.get(idx));
        buffer_ids.extend_from_slice(self.priority_output_connections.get(idx));
        buffer_ids.extend_from_slice(self.rr_output_connections.get(idx));
        buffer_ids.extend(self.preallocated_priority_inputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_rr_inputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_priority_outputs[idx].iter().copied());
        buffer_ids.extend(self.preallocated_rr_outputs[idx].iter().copied());

        // Clear connection and pre-allocated lists
        self.priority_input_connections.clear_entity(idx);
        self.rr_input_connections.clear_entity(idx);
        self.priority_output_connections.clear_entity(idx);
        self.rr_output_connections.clear_entity(idx);
        self.preallocated_priority_inputs[idx].clear();
        self.preallocated_rr_inputs[idx].clear();
        self.preallocated_priority_outputs[idx].clear();
        self.preallocated_rr_outputs[idx].clear();

        self.wake_at_tick[idx] = TICK_NEVER;
        // After the early-return on `!is_valid`, `mark_removed` always
        // succeeds.
        self.mark_removed(id);
        if let Some(t) = tracking {
            t.mark_router_removed(self.wake_at_tick.len(), id);
        }
        Some(buffer_ids)
    }

    // === Connection Buffer Accessors ===

    /// Returns the priority input connection IDs for a router.
    pub fn priority_input_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.priority_input_connections.get(id.idx())
    }

    /// Returns the round-robin input connection IDs for a router.
    pub fn rr_input_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.rr_input_connections.get(id.idx())
    }

    /// Returns the priority output connection IDs for a router.
    pub fn priority_output_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.priority_output_connections.get(id.idx())
    }

    /// Returns the round-robin output connection IDs for a router.
    pub fn rr_output_connections(&self, id: RouterId) -> &[ConnectionBufferId] {
        self.rr_output_connections.get(id.idx())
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
            num_priority_inputs: self.priority_input_connections.entity_len(idx),
            num_rr_inputs: self.rr_input_connections.entity_len(idx),
            num_priority_outputs: self.priority_output_connections.entity_len(idx),
            num_rr_outputs: self.rr_output_connections.entity_len(idx),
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
    fn port_map_mut(&mut self, port: RouterPort) -> &mut FlatVecMap<ConnectionBufferId> {
        match (port.kind, port.direction) {
            (RouterPortKind::Priority, PortDirection::Input) => {
                &mut self.priority_input_connections
            }
            (RouterPortKind::RoundRobin, PortDirection::Input) => &mut self.rr_input_connections,
            (RouterPortKind::Priority, PortDirection::Output) => {
                &mut self.priority_output_connections
            }
            (RouterPortKind::RoundRobin, PortDirection::Output) => &mut self.rr_output_connections,
        }
    }

    // === Port Modification ===

    /// Appends a new port to a router. Returns the port index of the new slot.
    ///
    /// The caller is responsible for allocating the `ConnectionBufferId` from the
    /// connection buffer pool before calling this method.
    ///
    /// O(N_total) due to flat storage compaction. Intended for infrequent topology changes.
    /// Prefer configuring port counts upfront via `RouterSpec`.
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
        let map = self.port_map_mut(port);
        let port_index = map.entity_len(idx);
        map.push_to_entity(idx, buffer_id);
        port_index
    }

    /// Inserts a connection buffer at a specific position in a router's port list.
    ///
    /// `index` is clamped to the current list length (so `usize::MAX` effectively
    /// appends). If the port is round-robin and the list is non-empty, the RR
    /// cursor is shifted up when inserting at or before it.
    ///
    /// Returns the actual insert position after clamping.
    ///
    /// # Panics
    /// Panics if `id` is not a valid router.
    pub(crate) fn insert_port_at(
        &mut self,
        id: RouterId,
        port: RouterPort,
        buffer_id: ConnectionBufferId,
        index: usize,
    ) -> usize {
        assert!(
            self.is_valid(id),
            "insert_port_at: invalid router ID {id:?}"
        );
        let idx = id.idx();
        let map = self.port_map_mut(port);
        let entity_len = map.entity_len(idx);
        let clamped = index.min(entity_len);

        if clamped == entity_len {
            map.push_to_entity(idx, buffer_id);
        } else {
            map.insert_in_entity(idx, clamped, buffer_id);
        }

        // Adjust RR cursor if inserting into RR list.
        // Only adjust when the list had elements before this insert —
        // inserting into an empty list leaves rr_index at 0 (the only valid position).
        if port.kind == RouterPortKind::RoundRobin && entity_len > 0 {
            let rr_index = match port.direction {
                PortDirection::Input => &mut self.input_rr_indices[idx],
                PortDirection::Output => &mut self.output_rr_indices[idx],
            };
            if clamped <= *rr_index {
                *rr_index += 1;
            }
        }

        clamped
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

    /// Read-only peek: whether a pre-allocated buffer is available for a router
    /// port (i.e. the next `claim_preallocated_buffer` would return `Some`
    /// without minting). The entity-cap gate (#211) uses this to count, without
    /// side effects, whether a belt connecting to this port will mint a fresh
    /// stack connection buffer.
    pub(crate) fn has_preallocated_buffer(&self, router_id: RouterId, port: RouterPort) -> bool {
        let idx = router_id.idx();
        !match (port.kind, port.direction) {
            (RouterPortKind::Priority, PortDirection::Input) => {
                &self.preallocated_priority_inputs[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Input) => &self.preallocated_rr_inputs[idx],
            (RouterPortKind::Priority, PortDirection::Output) => {
                &self.preallocated_priority_outputs[idx]
            }
            (RouterPortKind::RoundRobin, PortDirection::Output) => {
                &self.preallocated_rr_outputs[idx]
            }
        }
        .is_empty()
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
    ///
    /// O(N_total) due to flat storage compaction. Intended for infrequent topology changes.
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
        let pos = self
            .port_map_mut(port)
            .get(idx)
            .iter()
            .position(|&v| v == buffer_id)?;
        let removed = self
            .port_map_mut(port)
            .remove_from_entity(idx, buffer_id)
            .expect("position found but remove failed");
        if port.kind == RouterPortKind::RoundRobin {
            let new_len = self.port_map_mut(port).entity_len(idx);
            let rr_index = match port.direction {
                PortDirection::Input => &mut self.input_rr_indices[idx],
                PortDirection::Output => &mut self.output_rr_indices[idx],
            };
            if new_len == 0 {
                *rr_index = 0;
            } else if pos < *rr_index {
                *rr_index -= 1;
            } else if *rr_index >= new_len {
                *rr_index = new_len - 1;
            }
        }
        Some(removed)
    }

    /// Moves a connection buffer between priority/RR lists for the given direction.
    ///
    /// `target` specifies the destination kind and insert position. Use
    /// [`RouterPortSlot::append`] to append to the end of the target list;
    /// out-of-bounds indices are clamped to the list length.
    ///
    /// Returns [`ReassignResult::Moved`] on success with the old and new slot positions.
    /// Returns [`ReassignResult::AlreadyCorrect`] if the buffer is already in the target list.
    /// Returns [`ReassignResult::NotFound`] for invalid router or buffer not found in either list.
    ///
    /// Preserves buffer contents — only the port list membership changes.
    pub(crate) fn reassign_port_kind(
        &mut self,
        id: RouterId,
        buffer_id: ConnectionBufferId,
        direction: PortDirection,
        target: RouterPortSlot,
    ) -> ReassignResult {
        if !self.is_valid(id) {
            return ReassignResult::NotFound;
        }
        let idx = id.idx();
        let new_kind = target.kind;
        let old_kind = new_kind.opposite();
        let old_port = RouterPort::new(old_kind, direction);
        let new_port = RouterPort::new(new_kind, direction);

        // Try to find and remove from the old (opposite kind) list.
        let old_index = self
            .port_map_mut(old_port)
            .get(idx)
            .iter()
            .position(|&v| v == buffer_id);

        if let Some(old_index) = old_index {
            self.port_map_mut(old_port)
                .remove_from_entity(idx, buffer_id)
                .expect("position found but remove failed");

            // Insert into the new list, clamping index to bounds.
            let target_len = self.port_map_mut(new_port).entity_len(idx);
            let new_index = target.index.min(target_len);
            if new_index == target_len {
                self.port_map_mut(new_port).push_to_entity(idx, buffer_id);
            } else {
                self.port_map_mut(new_port)
                    .insert_in_entity(idx, new_index, buffer_id);
            }

            // Adjust RR index for removal from old list.
            if old_kind == RouterPortKind::RoundRobin {
                let old_len = self.port_map_mut(old_port).entity_len(idx);
                let rr_index = match direction {
                    PortDirection::Input => &mut self.input_rr_indices[idx],
                    PortDirection::Output => &mut self.output_rr_indices[idx],
                };
                if old_len == 0 {
                    *rr_index = 0;
                } else if old_index < *rr_index {
                    *rr_index -= 1;
                } else if *rr_index >= old_len {
                    *rr_index = old_len - 1;
                }
            }

            // Adjust RR index for insertion into new list.
            // Only adjust when the list had elements before this insert —
            // inserting into an empty list leaves rr_index at 0 (the only valid position).
            if new_kind == RouterPortKind::RoundRobin && target_len > 0 {
                let rr_index = match direction {
                    PortDirection::Input => &mut self.input_rr_indices[idx],
                    PortDirection::Output => &mut self.output_rr_indices[idx],
                };
                if new_index <= *rr_index {
                    *rr_index += 1;
                }
            }

            ReassignResult::Moved {
                from: RouterPortSlot::new(old_kind, old_index),
                to: RouterPortSlot::new(new_kind, new_index),
            }
        } else {
            // Check if already in the target list (no-op).
            let current_index = self
                .port_map_mut(new_port)
                .get(idx)
                .iter()
                .position(|&v| v == buffer_id);
            match current_index {
                Some(i) => ReassignResult::AlreadyCorrect(RouterPortSlot::new(new_kind, i)),
                None => ReassignResult::NotFound,
            }
        }
    }

    // === Buffer-based Execution Helpers ===

    /// Returns true if any input buffer has an item.
    ///
    /// Uses fast-path buffer access (skips generation check).
    pub fn any_input_buffer_has_item(&self, id: RouterId, pool: &ConnectionBufferArrays) -> bool {
        self.priority_input_connections(id)
            .iter()
            .any(|c| pool.input_stack_has_item(*c))
            || self
                .rr_input_connections(id)
                .iter()
                .any(|c| pool.input_stack_has_item(*c))
    }

    /// Returns true if any output buffer has space (is empty).
    ///
    /// Uses fast-path buffer access (skips generation check).
    pub fn any_output_buffer_has_space(&self, id: RouterId, pool: &ConnectionBufferArrays) -> bool {
        self.priority_output_connections(id)
            .iter()
            .any(|c| pool.output_stack_is_empty(*c))
            || self
                .rr_output_connections(id)
                .iter()
                .any(|c| pool.output_stack_is_empty(*c))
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

    /// Executes buffer-based routing for a router.
    ///
    /// This is the graph-unified routing algorithm that operates directly on
    /// connection buffers instead of borrowing belts. Items are moved from
    /// input buffers to output buffers following the same priority/RR logic.
    ///
    /// Processes at most one item per phase. This is correct because
    /// single-stack buffers have capacity 1 — each input buffer holds at most
    /// one item, so there is nothing to loop over.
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
        let rr_input_count = self.rr_input_connections.entity_len(idx);
        let rr_output_count = self.rr_output_connections.entity_len(idx);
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
        // so borrowing self's FlatVecMap fields immutably doesn't conflict.
        let routed = Self::route_buffers(
            pool,
            self.priority_input_connections.get(idx),
            self.rr_input_connections.get(idx),
            self.priority_output_connections.get(idx),
            self.rr_output_connections.get(idx),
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
    ///
    /// Uses fast-path buffer access (skips generation check).
    fn take_from_input_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
    ) -> Option<MultiStack> {
        pool.take_input_stack(conn_id).map(|s| s.into())
    }

    /// Puts a stack into an input stack buffer in the pool (for putting back on routing failure).
    ///
    /// Uses fast-path buffer access (skips generation check).
    fn put_to_input_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
        stack: MultiStack,
    ) -> bool {
        pool.put_input_stack(conn_id, stack.to_stack())
    }

    /// Puts a stack into an output stack buffer in the pool.
    ///
    /// Uses fast-path buffer access (skips generation check).
    fn put_to_output_buffer(
        pool: &mut ConnectionBufferArrays,
        conn_id: ConnectionBufferId,
        stack: MultiStack,
    ) -> bool {
        pool.put_output_stack(conn_id, stack.to_stack())
    }

    /// Checks if an output stack buffer in the pool is empty.
    ///
    /// Uses fast-path buffer access (skips generation check).
    fn is_output_buffer_empty(pool: &ConnectionBufferArrays, conn_id: ConnectionBufferId) -> bool {
        pool.output_stack_is_empty(conn_id)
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
        debug_assert_eq!(self.priority_input_connections.entity_count(), len);
        debug_assert_eq!(self.rr_input_connections.entity_count(), len);
        debug_assert_eq!(self.priority_output_connections.entity_count(), len);
        debug_assert_eq!(self.rr_output_connections.entity_count(), len);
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
            let rr_input_count = self.rr_input_connections.entity_len(idx);
            let rr_output_count = self.rr_output_connections.entity_len(idx);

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
                self.priority_input_connections.get(idx),
                self.rr_input_connections.get(idx),
                self.priority_output_connections.get(idx),
                self.rr_output_connections.get(idx),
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

crate::utils::soa_macros::impl_tombstoned_arrays!(
    RouterArrays,
    RouterId,
    narrow,
    u16,
    generation = RouterGeneration,
    columns = [
        wake_at_tick,
        input_rr_indices,
        output_rr_indices,
        flat(priority_input_connections),
        flat(rr_input_connections),
        flat(priority_output_connections),
        flat(rr_output_connections),
        preallocated_priority_inputs,
        preallocated_rr_inputs,
        preallocated_priority_outputs,
        preallocated_rr_outputs,
    ]
);

impl WakeableArrays for RouterArrays {
    const WAKE_TRACE_KIND: crate::utils::wake_trace::WakeKind =
        crate::utils::wake_trace::WakeKind::Router;

    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    fn drain_due_parts(&mut self) -> (&PackedBitmap, &mut [Ticks]) {
        (&self.is_alive, &mut self.wake_at_tick)
    }

    #[inline]
    fn mark_dirty_in_tracking(
        tracking: &mut crate::utils::CacheTracking,
        arena_len: usize,
        id: RouterId,
    ) {
        tracking.mark_router_dirty(arena_len, id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_types::ConnectionBufferId;

    fn buf(idx: u16) -> ConnectionBufferId {
        ConnectionBufferId::new(idx)
    }

    // =========================================================================
    // RouterInfo Tests
    // =========================================================================

    #[test]
    fn router_compact_tail_drops_trailing_dead_slots() {
        let mut arr = RouterArrays::new();
        let ids: Vec<_> = (0..10).map(|_| arr.add_buffer_only()).collect();
        for id in ids.iter().skip(5) {
            arr.remove(*id, None);
        }
        arr.compact_tail();
        assert_eq!(arr.len(), 5);
        assert_eq!(arr.dead_count(), 0);
        let new_id = arr.add_buffer_only();
        assert_eq!(new_id.idx(), 5);
    }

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
        let invalid = RouterId::new(99);
        assert!(arrays.router_info(invalid).is_none());
    }

    #[test]
    fn router_info_returns_none_for_removed_router() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.remove(id, None);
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
        let invalid = RouterId::new(99);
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

    #[test]
    fn remove_port_by_buffer_preserves_rr_index_when_after_cursor() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::RR_INPUT, buf(10));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(20));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(30));
        arrays.set_rr_indices(id, 1, 0);

        // Remove buf(30) at index 2, cursor at 1 — cursor stays at 1
        arrays.remove_port_by_buffer(id, RouterPort::RR_INPUT, buf(30));
        let (input_rr, _) = arrays.rr_indices(id);
        assert_eq!(input_rr, 1);
    }

    // =========================================================================
    // reassign_port_kind Tests
    // =========================================================================

    #[test]
    fn reassign_port_kind_moves_between_lists() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::RR_INPUT, buf(10));

        let result = arrays.reassign_port_kind(
            id,
            buf(10),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        assert_eq!(
            result,
            ReassignResult::Moved {
                from: RouterPortSlot::new(RouterPortKind::RoundRobin, 0),
                to: RouterPortSlot::new(RouterPortKind::Priority, 0),
            }
        );

        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_rr_inputs, 0);
        assert_eq!(info.num_priority_inputs, 1);
    }

    #[test]
    fn reassign_port_kind_noop_when_already_correct() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));

        let result = arrays.reassign_port_kind(
            id,
            buf(10),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        assert_eq!(
            result,
            ReassignResult::AlreadyCorrect(RouterPortSlot::new(RouterPortKind::Priority, 0))
        );

        let info = arrays.router_info(id).unwrap();
        assert_eq!(info.num_priority_inputs, 1);
    }

    #[test]
    fn reassign_port_kind_preserves_rr_index_when_after_cursor() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::RR_INPUT, buf(10));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(20));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(30));
        arrays.set_rr_indices(id, 1, 0);

        // Remove buf(30) at index 2, cursor at 1 — cursor stays at 1
        arrays.reassign_port_kind(
            id,
            buf(30),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        let (input_rr, _) = arrays.rr_indices(id);
        assert_eq!(input_rr, 1);
    }

    #[test]
    fn reassign_port_kind_shifts_rr_index_when_before_cursor() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::RR_INPUT, buf(10));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(20));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(30));
        arrays.set_rr_indices(id, 2, 0);

        // Remove buf(10) at index 0, cursor at 2 — cursor becomes 1
        arrays.reassign_port_kind(
            id,
            buf(10),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        let (input_rr, _) = arrays.rr_indices(id);
        assert_eq!(input_rr, 1);
    }

    #[test]
    fn reassign_port_kind_insert_at_index() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(20));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(30));

        let result = arrays.reassign_port_kind(
            id,
            buf(30),
            PortDirection::Input,
            RouterPortSlot::new(RouterPortKind::Priority, 1),
        );
        assert_eq!(
            result,
            ReassignResult::Moved {
                from: RouterPortSlot::new(RouterPortKind::RoundRobin, 0),
                to: RouterPortSlot::new(RouterPortKind::Priority, 1),
            }
        );

        // Verify ordering: [buf(10), buf(30), buf(20)]
        let priority_inputs = arrays.priority_input_connections(id);
        assert_eq!(priority_inputs, &[buf(10), buf(30), buf(20)]);
    }

    #[test]
    fn reassign_port_kind_insert_index_clamped() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));
        arrays.append_port(id, RouterPort::RR_INPUT, buf(20));

        // index 100 is clamped to end of list (len=1)
        let result = arrays.reassign_port_kind(
            id,
            buf(20),
            PortDirection::Input,
            RouterPortSlot::new(RouterPortKind::Priority, 100),
        );
        assert_eq!(
            result,
            ReassignResult::Moved {
                from: RouterPortSlot::new(RouterPortKind::RoundRobin, 0),
                to: RouterPortSlot::new(RouterPortKind::Priority, 1),
            }
        );

        let priority_inputs = arrays.priority_input_connections(id);
        assert_eq!(priority_inputs, &[buf(10), buf(20)]);
    }

    #[test]
    fn reassign_port_kind_returns_not_found_for_invalid_router() {
        let mut arrays = RouterArrays::new();
        let invalid = RouterId::new(99);
        let result = arrays.reassign_port_kind(
            invalid,
            buf(10),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::Priority),
        );
        assert_eq!(result, ReassignResult::NotFound);
    }

    #[test]
    fn reassign_port_kind_returns_not_found_for_missing_buffer() {
        let mut arrays = RouterArrays::new();
        let id = arrays.add_buffer_only();
        arrays.append_port(id, RouterPort::PRIORITY_INPUT, buf(10));

        // buf(99) not in either list
        let result = arrays.reassign_port_kind(
            id,
            buf(99),
            PortDirection::Input,
            RouterPortSlot::append(RouterPortKind::RoundRobin),
        );
        assert_eq!(result, ReassignResult::NotFound);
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
