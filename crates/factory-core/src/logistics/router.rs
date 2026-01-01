//! Router system for merging and splitting item flows between belts.
//!
//! Routers operate on belts directly by borrowing mutable references during execution,
//! enabling efficient item distribution without requiring routers to be nodes in the
//! edge graph. This design allows routers to sit "between" belts, routing items based
//! on configurable priority and round-robin rules.
//!
//! # Architecture
//!
//! - **RouterArrays**: SoA storage for router configuration and state (segment-local)
//! - **Router**: Temporary execution type that borrows belts during routing
//! - Routers are event-driven (no timed wakes) and sleep when inputs are empty or outputs are full
//!
//! # Priority System
//!
//! Routers process items in three phases per tick:
//!
//! 1. **Priority inputs → Priority outputs (then RR outputs)**: Process priority input belts
//!    in order, routing items to priority outputs first, then round-robin outputs
//! 2. **RR inputs → Priority outputs**: Fill any remaining space in priority outputs using
//!    round-robin inputs
//! 3. **RR inputs → RR outputs**: Distribute remaining items from RR inputs to RR outputs
//!    using round-robin for both
//!
//! Round-robin indices persist between ticks to ensure fairness.
//!
//! # Common Patterns
//!
//! ## 1:N Splitter
//! ```
//! use factory_core::logistics::{RouterArrays, BeltId};
//!
//! let mut router_arrays = RouterArrays::new();
//!
//! // Split input Belt 0 to outputs Belt 1 and Belt 2 (round-robin)
//! let router_id = router_arrays.add(
//!     vec![BeltId::new(0, 0)],           // priority_inputs
//!     vec![],                    // rr_inputs (empty)
//!     vec![],                    // priority_outputs (empty)
//!     vec![BeltId::new(1, 0), BeltId::new(2, 0)] // rr_outputs (round-robin split)
//! );
//! router_arrays.wake(router_id);
//! ```
//!
//! ## N:1 Merger
//! ```
//! use factory_core::logistics::{RouterArrays, BeltId};
//!
//! let mut router_arrays = RouterArrays::new();
//!
//! // Merge Belt 0, 1, 2 into Belt 3 (round-robin inputs)
//! let router_id = router_arrays.add(
//!     vec![],                             // priority_inputs (empty)
//!     vec![BeltId::new(0, 0), BeltId::new(1, 0), BeltId::new(2, 0)], // rr_inputs (round-robin)
//!     vec![BeltId::new(3, 0)],                    // priority_outputs
//!     vec![]                              // rr_outputs (empty)
//! );
//! router_arrays.wake(router_id);
//! ```
//!
//! ## M:N Balancer
//! ```
//! use factory_core::logistics::{RouterArrays, BeltId};
//!
//! let mut router_arrays = RouterArrays::new();
//!
//! // Balance 2 inputs to 3 outputs (all round-robin)
//! let router_id = router_arrays.add(
//!     vec![],                             // priority_inputs (empty)
//!     vec![BeltId::new(0, 0), BeltId::new(1, 0)],         // rr_inputs
//!     vec![],                             // priority_outputs (empty)
//!     vec![BeltId::new(2, 0), BeltId::new(3, 0), BeltId::new(4, 0)] // rr_outputs
//! );
//! router_arrays.wake(router_id);
//! ```
//!
//! ## Priority Merger (Main + Overflow)
//! ```
//! use factory_core::logistics::{RouterArrays, BeltId};
//!
//! let mut router_arrays = RouterArrays::new();
//!
//! // Main input Belt 0 gets priority, Belt 1 is overflow, output to Belt 2
//! let router_id = router_arrays.add(
//!     vec![BeltId::new(0, 0)],  // priority_inputs (processed first)
//!     vec![BeltId::new(1, 0)],  // rr_inputs (processed after priority)
//!     vec![BeltId::new(2, 0)],  // priority_outputs
//!     vec![]            // rr_outputs (empty)
//! );
//! router_arrays.wake(router_id);
//! ```
//!
//! # Sleep/Wake Behavior
//!
//! Routers sleep when:
//! - All input belts are empty (no items to route)
//! - All output belts are full (nowhere to route items)
//!
//! Routers wake on:
//! - `WakeEvent::ItemAtFront` - An input belt received items at its front
//! - `WakeEvent::SpaceAtBack` - An output belt has space at its back
//!
//! # Round-Robin Fairness
//!
//! Round-robin indices are stored in `RouterArrays` and persist between ticks, ensuring
//! fair distribution even when routers process items across multiple ticks. This prevents
//! starvation of later belts in the round-robin order.
//!
//! # Integration with Segment Execution
//!
//! Routers are executed during the segment's execution phase:
//! - `Segment::run()` calls router execution for awake routers
//! - Routers borrow belts temporarily (safe via split_at_mut)
//! - After execution, RR indices are updated in RouterArrays
//! - Wake events are dispatched to downstream components
//!
//! See `factory-core/tests/router_tests.rs` for integration test examples.

use crate::logistics::{Belt, BeltId, Stack};
use crate::utils::PackedBitmap;
use factory_types::{ITEM_SIZE, RouterId};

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
/// - **Configuration**: Belt IDs for priority/RR inputs and outputs (immutable)
/// - **State**: Wake flags and round-robin indices (mutable per tick)
///
/// During execution, the segment temporarily borrows belts and creates `Router` instances
/// to perform the actual routing. After execution, updated RR indices are stored back
/// in RouterArrays for persistence between ticks.
///
/// # Example
///
/// ```
/// use factory_core::logistics::{RouterArrays, BeltId};
///
/// let mut router_arrays = RouterArrays::new();
///
/// // Create a splitter: Belt 0 → Belt 1, Belt 2 (round-robin)
/// let splitter = router_arrays.add(
///     vec![BeltId::new(0, 0)], vec![], vec![], vec![BeltId::new(1, 0), BeltId::new(2, 0)]
/// );
///
/// // Create a merger: Belt 3, Belt 4 → Belt 5 (round-robin inputs)
/// let merger = router_arrays.add(
///     vec![], vec![BeltId::new(3, 0), BeltId::new(4, 0)], vec![BeltId::new(5, 0)], vec![]
/// );
///
/// // Wake both routers for initial execution
/// router_arrays.wake(splitter);
/// router_arrays.wake(merger);
///
/// // Check round-robin state
/// let (input_idx, output_idx) = router_arrays.rr_indices(splitter);
/// assert_eq!(input_idx, 0);
/// assert_eq!(output_idx, 0);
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
    priority_input_belts: Vec<Vec<BeltId>>,
    /// Belt indices for round-robin inputs.
    rr_input_belts: Vec<Vec<BeltId>>,
    /// Belt indices for priority outputs (filled first, in order).
    priority_output_belts: Vec<Vec<BeltId>>,
    /// Belt indices for round-robin outputs.
    rr_output_belts: Vec<Vec<BeltId>>,
    /// Current round-robin index for inputs (persistent across ticks).
    input_rr_indices: Vec<usize>,
    /// Current round-robin index for outputs (persistent across ticks).
    output_rr_indices: Vec<usize>,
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
            self.priority_input_belts[idx] = priority_input_belts;
            self.rr_input_belts[idx] = rr_input_belts;
            self.priority_output_belts[idx] = priority_output_belts;
            self.rr_output_belts[idx] = rr_output_belts;
            self.input_rr_indices[idx] = 0;
            self.output_rr_indices[idx] = 0;
            self.dead_count -= 1;
            RouterId::new(reuse_idx, generation)
        } else {
            // Append new slot
            let idx = self.is_awake.len();
            let id = RouterId::new(idx as u32, 0);
            self.is_alive.resize(idx + 1);
            self.is_alive.set(idx);
            self.generations.push(0);
            self.is_awake.push(true); // Start awake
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
        self.priority_input_belts.push(priority_input_belts);
        self.rr_input_belts.push(rr_input_belts);
        self.priority_output_belts.push(priority_output_belts);
        self.rr_output_belts.push(rr_output_belts);
        self.input_rr_indices.push(input_rr_index);
        self.output_rr_indices.push(output_rr_index);
        id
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
    pub fn remove(&mut self, id: RouterId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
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

    // === Batch Classification Methods ===

    /// Classify a single router for batch execution.
    pub fn classify_single(
        &self,
        id: RouterId,
        belts: &[Belt],
        is_batchable: bool,
    ) -> RouterBatchClassification {
        if !is_batchable {
            return RouterBatchClassification::NeedsScalar;
        }

        let has_input = self.any_input_has_front_item(id, belts);
        let has_output_space = self.any_output_has_back_space(id, belts);

        if has_input && has_output_space {
            RouterBatchClassification::HasWork
        } else {
            RouterBatchClassification::NoWork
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
