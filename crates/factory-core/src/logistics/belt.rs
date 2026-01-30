//! Conveyor belt system for transporting items in FIFO order.
//!
//! Belts are the fundamental transport mechanism in the factory simulation, inspired by
//! Satisfactory's conveyor belt mechanics. They move items at a constant speed, maintaining
//! gaps between items, and automatically merge adjacent identical stacks.
//!
//! # Core Concepts
//!
//! ## Belt Structure
//!
//! - **Length**: The physical length of the belt in distance units
//! - **Speed**: How many distance units items move per tick (typically `ITEM_SIZE` for 1 item/tick)
//! - **FIFO Queue**: Items always move from back to front
//! - **Gap Tracking**: Belts track distance between items for efficient movement
//! - **Stack Merging**: Adjacent identical stacks automatically merge when they collide
//!
//! ## Item Movement
//!
//! Each belt maintains:
//! - `empty_space_front`: Distance from front of belt to first item (0 = item at front)
//! - `empty_space_back`: Distance from last item to back of belt
//! - `items`: Queue of items with distances between them
//!
//! Items move forward each tick based on belt speed. When `empty_space_front` reaches 0,
//! an item is at the front and ready to be removed by downstream components.
//!
//! ## Stack Representation
//!
//! Items on belts are represented as `Stack` objects:
//! - `item_type`: The type of item (e.g., iron ore, copper plate)
//! - `item_count`: Number of items in this stack (typically 1 for belts)
//! - `multiplicity`: How many identical stacks (for efficient batch representation)
//!
//! Internally, belts use `BeltItem` which adds:
//! - `next_item_dist`: Distance to the next item on the belt
//! - `group_size`: Size of contiguous group (for batch operations)
//!
//! ## Belt Endpoints
//!
//! Belts don't store references to inputs/outputs. Instead, they use the `BeltSource` and
//! `BeltSink` traits, and endpoints are borrowed during execution via `BeltEndpoints`:
//!
//! - **BeltSource**: Provides items to the belt's back (e.g., Storage, OutputStackBuffer, Factory output)
//! - **BeltSink**: Receives items from the belt's front (e.g., Storage, InputStackBuffer, Factory input)
//!
//! This design allows belts to connect to any component implementing these traits.
//!
//! # Common Usage Patterns
//!
//! ## Basic Belt Creation
//!
//! ```
//! use factory_core::logistics::Belt;
//! use factory_types::ITEM_SIZE;
//!
//! // Create a belt that fits 10 items, moving 1 item per tick
//! let belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
//! ```
//!
//! ## Adding Items
//!
//! ```
//! use factory_core::logistics::{Belt, Stack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 5, ITEM_SIZE);
//!
//! // Add items to the back of the belt
//! let success = belt.add_item(Stack::new(1, 1)); // item_type=1, count=1
//! assert!(success);
//! ```
//!
//! ## Removing Items
//!
//! ```ignore
//! use factory_core::logistics::{Belt, Stack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 5, ITEM_SIZE);
//! belt.add_item(Stack::new(1, 1));
//!
//! // Run the belt until item reaches front
//! for _ in 0..5 {
//!     belt.run();
//! }
//!
//! // Check if item is at front
//! if let Some(stack) = belt.peek_front_stack() {
//!     assert_eq!(stack.item_type, 1);
//! }
//!
//! // Remove the item from front
//! let removed = belt.remove_item();
//! assert!(removed.is_some());
//! ```
//!
//! ## Stack Merging
//!
//! ```ignore
//! use factory_core::logistics::{Belt, Stack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
//!
//! // Add two items of the same type
//! belt.add_item(Stack::new(1, 5));
//! belt.add_item(Stack::new(1, 3));
//!
//! // Run until they collide
//! for _ in 0..10 {
//!     belt.run();
//! }
//!
//! // Stacks merge automatically
//! assert_eq!(belt.item_count(), 1); // Only 1 stack now
//! let stack = belt.peek_front_stack().unwrap();
//! assert_eq!(stack.item_count, 8); // 5 + 3 = 8
//! ```
//!
//! # Sleep/Wake Behavior
//!
//! Belts participate in the segment's lazy evaluation system to skip execution when idle:
//!
//! **Sleep Conditions:**
//! - Empty belt with no input endpoint → Sleep indefinitely
//! - Items blocked at front with no output endpoint → Sleep indefinitely
//!
//! **Wake Events:**
//! - `WakeEvent::ItemsArrived` - Input endpoint has new items available
//! - `WakeEvent::SpaceAvailable` - Output endpoint has space for more items
//! - Timed wake when items are mid-belt (wake when next item reaches front)
//!
//! Sleep state is managed externally in `BeltSleepArrays` (SoA layout) for cache efficiency.
//!
//! # Integration with Segment Execution
//!
//! Belts are executed during the segment's execution phase:
//! 1. **Classification**: Belts are classified by state (empty, has items, item at front, etc.)
//! 2. **Batch Execution**: Similar belts are executed in batches for cache efficiency
//! 3. **Endpoint I/O**: Belts with endpoints borrow input/output references via `BeltEndpoints`
//! 4. **Wake Events**: After execution, belts dispatch wake events to connected components
//!
//! The segment owns all belts in a `Vec<Belt>` and manages their sleep state separately
//! in `BeltSleepArrays` for optimal memory layout.
//!
//! # Performance Considerations
//!
//! - **Gap Tracking**: Efficiently handles long empty stretches without per-unit iteration
//! - **Stack Merging**: Reduces memory by combining identical adjacent stacks
//! - **Batch Operations**: `BeltItem.group_size` enables processing contiguous items together
//! - **SoA Sleep State**: Hot execution data (wake_at_tick) stored separately for cache efficiency
//!
//! # See Also
//!
//! - `Stack`: The item representation used by belts
//! - `BeltSource` / `BeltSink`: Traits for belt endpoints
//! - `BeltEndpoints`: Borrowed endpoint references for execution
//! - `BeltSleepArrays`: SoA storage for belt sleep/wake state
//! - Integration tests in `factory-core/tests/logistics_tests.rs`

use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::logistics::{MultiStack, Stack};
use crate::utils::PackedBitmap;
use crate::utils::soa_lifecycle::{TombstonedArrays, WakeableArrays};
use factory_types::{BeltId, ITEM_SIZE, ItemType, TICK_NEVER, Ticks};
use std::collections::VecDeque;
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
}

/// Pre-execution state snapshot for detecting state transitions.
///
/// Used by belt advancement methods to track whether items reach the front
/// or space opens at the back during execution, which triggers wake events.
struct BeltStateSnapshot {
    had_front_item: bool,
    had_back_space: bool,
}

impl BeltStateSnapshot {
    /// Capture current belt state for later transition detection.
    #[inline]
    fn capture(belt: &Belt) -> Self {
        Self {
            had_front_item: belt.empty_space_front == 0 && !belt.items.is_empty(),
            had_back_space: belt.empty_space_back >= ITEM_SIZE,
        }
    }

    /// Detect transitions and build advance result.
    #[inline]
    fn into_advance_result(self, belt: &Belt, current_tick: Ticks) -> BeltAdvanceResult {
        let has_front_item = belt.empty_space_front == 0 && !belt.items.is_empty();
        let has_back_space = belt.empty_space_back >= ITEM_SIZE;
        BeltAdvanceResult {
            wake_at_tick: belt.compute_next_wake(current_tick),
            item_newly_at_front: !self.had_front_item && has_front_item,
            space_newly_at_back: !self.had_back_space && has_back_space,
        }
    }

    /// Detect transitions and build run result (includes transferred flag).
    #[inline]
    fn into_run_result(self, belt: &Belt, current_tick: Ticks, transferred: bool) -> BeltRunResult {
        let has_front_item = belt.empty_space_front == 0 && !belt.items.is_empty();
        let has_back_space = belt.empty_space_back >= ITEM_SIZE;
        BeltRunResult {
            transferred,
            wake_at_tick: belt.compute_next_wake(current_tick),
            item_newly_at_front: !self.had_front_item && has_front_item,
            space_newly_at_back: !self.had_back_space && has_back_space,
        }
    }
}

/**
 * Represents an item on a conveyor belt. Each item keeps track of what it is carrying, the
 * distance to the next item (if any), and the size of the contiguous group it belongs to. This
 * allows for efficient tracking and management of items on the belt in the typical cases where
 * items will be processed in groups, and most accesses are at the ends of the belt.
 */
#[derive(Debug, Clone)]
struct BeltItem {
    stack: MultiStack,
    // distance to the next item on the belt
    next_item_dist: Option<u32>,
    // Track the group size
    group_size: u32,
}

impl PartialEq for BeltItem {
    fn eq(&self, other: &Self) -> bool {
        // For BeltItem equality, we need to compare ALL fields including stack.multiplicity.
        // We can't use MultiStack's PartialEq because it intentionally skips multiplicity
        // for semantic "same kind" comparisons used in belt merging.
        self.stack.item_type == other.stack.item_type
            && self.stack.item_count == other.stack.item_count
            && self.stack.multiplicity == other.stack.multiplicity
            && self.next_item_dist == other.next_item_dist
            && self.group_size == other.group_size
    }
}

// ============================================================================
// Belt Item Position (for rendering)
// ============================================================================

/// Position information for a belt item, suitable for rendering.
///
/// Contains the item type, count, and absolute distance from the belt front,
/// allowing game engines to interpolate world positions based on belt geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeltItemPosition {
    /// Item type identifier.
    pub item_type: ItemType,
    /// Number of items in this stack.
    pub item_count: u16,
    /// Distance from the front of the belt (0 = at front, ready for output).
    pub distance_from_front: u32,
    /// Number of identical stacks that follow contiguously (for batch rendering).
    pub multiplicity: u32,
}

/// Models a Satisfactory-style conveyor belt that primarily supports pushing items on the back
/// and popping them from the front in FIFO order. Random access is intentionally deprioritized
/// because the belt is expected to be consumed from its ends.
#[derive(Debug, PartialEq)]
pub struct Belt {
    length: u32,
    speed: u32,
    // Consider moving from VecDeque to YCQueue
    items: VecDeque<BeltItem>,
    // how many empty spaces in the queue until we hit a stack
    empty_space_front: u32,
    // how many trailing empty spaces in the belt
    empty_space_back: u32,
    // Wake scheduling for initialization. Execution uses BeltSleepArrays instead.
    // Uses TICK_NEVER to indicate no wake is scheduled.
    wake_at_tick: Ticks,
    last_computed_tick: Ticks,
}

/// Endpoints used when running a belt. Endpoints are borrowed from upstream/downstream
/// components rather than owned by the belt.
pub struct BeltEndpoints<'a> {
    /// Source of items for the belt (where items come from).
    pub input: Option<&'a mut dyn BeltSource>,
    /// Sink for items from the belt (where items go to).
    pub output: Option<&'a mut dyn BeltSink>,
}

impl<'a> BeltEndpoints<'a> {
    pub fn new(
        input: Option<&'a mut dyn BeltSource>,
        output: Option<&'a mut dyn BeltSink>,
    ) -> Self {
        Self { input, output }
    }

    pub fn disconnected() -> Self {
        Self {
            input: None,
            output: None,
        }
    }
}

impl Belt {
    /// Creates a belt with the provided physical `length` and movement `speed`.
    /// Initially the belt is empty, so the entire length is available as empty space.
    ///
    /// # Panics
    /// - If `speed` is 0 (would cause divide-by-zero in wake calculations)
    /// - If `speed` exceeds `ITEM_SIZE` (routers can only process one item per input belt per tick)
    pub fn new(length: u32, speed: u32) -> Self {
        assert!(speed > 0, "Belt speed must be greater than 0");
        assert!(
            speed <= ITEM_SIZE,
            "Belt speed ({speed}) cannot exceed ITEM_SIZE ({ITEM_SIZE}). \
             Routers can only process one item per input belt per tick."
        );
        Self {
            length,
            speed,
            items: VecDeque::new(),
            empty_space_front: length,
            empty_space_back: length,
            wake_at_tick: 1,
            last_computed_tick: 0,
        }
    }

    /// Returns the belt's length.
    pub fn length(&self) -> u32 {
        self.length
    }

    /// Returns the belt's speed.
    pub fn speed(&self) -> u32 {
        self.speed
    }

    /// Adds an item to the back of the belt without advancing the belt.
    /// Returns `false` if there is no trailing space left for another stack.
    pub fn add_item(&mut self, stack: Stack) -> bool {
        if self.empty_space_back < ITEM_SIZE {
            return false;
        }

        let mut group_size = 1;
        let mut extending_group = false;
        match self.items.back_mut() {
            Some(item) => {
                debug_assert_eq!(item.next_item_dist, None);
                let spacing = self.empty_space_back - ITEM_SIZE;
                if spacing == 0
                    && item.stack.item_type == stack.item_type
                    && item.stack.item_count == stack.item_count
                {
                    item.stack.multiplicity += 1;
                    self.empty_space_back = 0;
                    return true;
                }
                item.next_item_dist = Some(spacing);
                // check if we are extending a group
                if spacing == 0 {
                    group_size = item.group_size + 1;
                    extending_group = true;
                }
                self.empty_space_back = 0;
            }
            None => {
                debug_assert!(self.empty_space_front >= ITEM_SIZE);
                self.empty_space_front -= ITEM_SIZE;
                self.empty_space_back = 0;
            }
        }

        self.items.push_back(BeltItem {
            stack: stack.into(),
            next_item_dist: None,
            group_size,
        });

        // Update group_size values after releasing the borrow (O(1) - only head and tail)
        if extending_group {
            let len = self.items.len();
            let tail_index = len - 2; // Previous last item (now second-to-last)
            let group_head_index = len - group_size as usize;

            // Update head
            self.items[group_head_index].group_size = group_size;
            // Update previous tail (now second-to-last)
            self.items[tail_index].group_size = group_size;
        }

        true
    }

    /// Removes and returns the next item that reached the front without simulating belt movement.
    /// The call fails with `None` if the belt currently has leading empty space and no stack at the head.
    pub fn remove_item(&mut self) -> Option<Stack> {
        if self.empty_space_front > 0 {
            return None;
        }

        let front_item = self.items.front_mut()?;
        debug_assert!(front_item.stack.multiplicity > 0);
        let stack = Stack::new(front_item.stack.item_type, front_item.stack.item_count);
        front_item.stack.multiplicity -= 1;
        self.empty_space_front = ITEM_SIZE;
        if front_item.stack.multiplicity == 0 {
            self.pop_front_entry(true).expect(
                "pop_front_entry must succeed: multiplicity was >0 before decrement, \
                 so front entry exists",
            );
        }
        Some(stack)
    }

    /// Returns a snapshot of the stack currently accessible at the belt's front, if any.
    /// The returned stack represents a single stack that could be removed on the next tick.
    pub fn peek_front_stack(&self) -> Option<Stack> {
        if self.empty_space_front > 0 {
            return None;
        }

        let front_item = self.items.front()?;
        Some(Stack::new(
            front_item.stack.item_type,
            front_item.stack.item_count,
        ))
    }

    /// Pops the front BeltItem, maintaining group_size metadata.
    /// Does NOT update empty_space_front or empty_space_back.
    fn items_pop_front(&mut self) -> Option<BeltItem> {
        let item = self.items.pop_front()?;

        if item.group_size > 1 {
            let new_group_size = item.group_size - 1;

            // Update new head (now at index 0 after pop)
            if let Some(new_head) = self.items.front_mut() {
                new_head.group_size = new_group_size;
            }

            // Update tail (at index group_size - 2, since we popped one item)
            // This maintains O(1) by only updating head and tail, not the entire group.
            // Middle items may have stale values, but they get corrected when they
            // become head or tail.
            let tail_index = (item.group_size - 2) as usize;
            if tail_index > 0
                && let Some(tail) = self.items.get_mut(tail_index)
            {
                tail.group_size = new_group_size;
            }
        }

        Some(item)
    }

    /// Pops the back BeltItem, maintaining group_size metadata.
    /// Does NOT update empty_space_front or empty_space_back.
    fn items_pop_back(&mut self) -> Option<BeltItem> {
        let item = self.items.pop_back()?;

        if item.group_size > 1 {
            let new_group_size = item.group_size - 1;
            let len = self.items.len();

            // Update new tail (now the last item)
            if let Some(new_tail) = self.items.back_mut() {
                new_tail.group_size = new_group_size;
            }

            // Update head (at len - new_group_size)
            // Indices don't shift when popping from back.
            debug_assert!(
                (new_group_size as usize) <= len,
                "group_size {} on popped tail exceeds remaining items {}",
                item.group_size,
                len
            );
            let head_index = len - new_group_size as usize;
            // When new_group_size == 1, head == tail (already updated above)
            if head_index < len.saturating_sub(1) {
                self.items[head_index].group_size = new_group_size;
            }
        }

        Some(item)
    }

    fn pop_front_entry(&mut self, update_back_space: bool) -> Option<BeltItem> {
        let item = self.items_pop_front()?;

        // The new front gap is the old front gap + popped item's size + gap to next item.
        // This correctly positions the remaining items after the front item is removed.
        let item_size = item.stack.multiplicity * ITEM_SIZE;
        self.empty_space_front = match item.next_item_dist {
            Some(offset) => self.empty_space_front + item_size + offset,
            None => self.length,
        };

        if update_back_space && self.items.is_empty() {
            debug_assert!(self.empty_space_back <= self.length);
            self.empty_space_back = self.length;
        }

        Some(item)
    }

    /// Runs the belt forward for `ticks`, compacting item groups while coordinating with
    /// the provided endpoints.
    ///
    /// Returns true if items were transferred (output drained or input accepted).
    pub fn run_with_endpoints(&mut self, ticks: Ticks, endpoints: BeltEndpoints<'_>) -> bool {
        // The main belt update loop has three phases:
        //   1. Hand the front of the belt to the output connection while distance and output connection allows.
        //   2. Advance any remaining belt distance locally, merging adjacent groups.
        //   3. Feed new stacks from the input connection into the space that opened up.
        let total_distance = (ticks as u32) * self.speed;

        let mut distance_remaining = total_distance;
        let mut transferred = false;

        if let Some(connection) = endpoints.output {
            let (consumed, blocked) = self.drain_to_output(distance_remaining, connection);
            if consumed > 0 {
                transferred = true;
            }
            distance_remaining = distance_remaining.saturating_sub(consumed);

            if blocked && distance_remaining > 0 {
                self.advance_without_connections(distance_remaining);
                distance_remaining = 0;
            }
        }

        if distance_remaining > 0 {
            self.advance_without_connections(distance_remaining);
        }

        let total_back_space = self.empty_space_back;
        self.empty_space_back = 0;

        if self.apply_input_connection(total_back_space, endpoints.input) {
            transferred = true;
        }

        self.sanity_check();

        transferred
    }

    fn drain_to_output(
        &mut self,
        mut distance_to_move: u32,
        connection: &mut dyn BeltSink,
    ) -> (u32, bool) {
        // Early exit for empty belts - no items to drain, no space changes needed.
        if self.items.is_empty() {
            return (0, false);
        }

        let mut consumed = 0u32;
        let mut blocked = false;

        loop {
            // Phase 1: spend movement closing any leading gap before we can present a stack.
            // Note: Uses `<` (not `<=`) because when distance == gap, we want to continue
            // to allow "immediate" item presentation (allow_immediate = true when distance == 0).
            if self.empty_space_front > 0 && distance_to_move > 0 {
                if distance_to_move < self.empty_space_front {
                    self.empty_space_front -= distance_to_move;
                    self.empty_space_back += distance_to_move;
                    consumed += distance_to_move;
                    break;
                }

                distance_to_move -= self.empty_space_front;
                self.empty_space_back += self.empty_space_front;
                consumed += self.empty_space_front;
                self.empty_space_front = 0;
                continue;
            }

            let Some(front_snapshot) = self.items.front() else {
                break;
            };

            let multiplicity = front_snapshot.stack.multiplicity;
            let mut stack = MultiStack {
                item_type: front_snapshot.stack.item_type,
                item_count: front_snapshot.stack.item_count,
                multiplicity: 1,
            };

            let allow_immediate = distance_to_move == 0 && self.empty_space_front == 0;
            let max_by_distance = if allow_immediate {
                multiplicity
            } else {
                distance_to_move / ITEM_SIZE
            };

            if max_by_distance == 0 && !allow_immediate {
                // No items can be drained this tick because the remaining distance
                // is less than ITEM_SIZE. We do NOT modify the belt state here -
                // the remaining distance will be handled by advance_without_connections
                // which properly compresses gaps between items.
                //
                // Previously this code set empty_space_front = distance_to_move AND
                // added to empty_space_back, which was double-counting and broke the
                // belt invariant (total space exceeded belt length).
                break;
            }

            // Phase 2: ask the output connection how many stacks it can accept right now.
            let max_by_connection = connection.max_acceptable_stacks(&stack);
            if max_by_connection == 0 {
                blocked = true;
                break;
            }

            let removable = if allow_immediate {
                multiplicity.min(max_by_connection)
            } else {
                max_by_distance.min(multiplicity).min(max_by_connection)
            };

            if removable == 0 {
                blocked = true;
                break;
            }

            stack.multiplicity = removable;
            let accepted = connection.accept_stack(&stack);
            debug_assert!(
                accepted,
                "connection rejected stack batch after capacity check"
            );
            if !accepted {
                blocked = true;
                break;
            }

            let moved = removable * ITEM_SIZE;
            // Note: We do NOT add to empty_space_back here. Items drain from the
            // FRONT of the belt, and pop_front_entry will correctly update
            // empty_space_front to account for the removed item. Back space only
            // changes when items physically move forward (via consume_front_gap).
            consumed += moved;
            distance_to_move = distance_to_move.saturating_sub(moved);

            if removable < multiplicity {
                if let Some(front_item) = self.items.front_mut() {
                    front_item.stack.multiplicity -= removable;
                }

                // The removed items free up space at the back of the stack.
                // (Items in a multi-stack are contiguous; when we remove from the front,
                // the remaining items stay at the front and back space increases.)
                self.empty_space_back += removable * ITEM_SIZE;

                // Any remaining distance will be handled by advance_without_connections.
                // We do NOT create a front gap here - that would break the invariant
                // by adding space without a corresponding decrease elsewhere.
                break;
            }

            self.pop_front_entry(false);
            if self.items.is_empty() {
                self.empty_space_back = self.length;
            }
        }

        (consumed, blocked)
    }

    /// Consume front gap, transferring space to back.
    ///
    /// Returns `(remaining_distance, consumed_distance)`. If the gap fully absorbs the distance,
    /// remaining is 0. Otherwise, remaining is `distance - gap` and consumed equals the old gap.
    #[inline]
    fn consume_front_gap(&mut self, distance: u32) -> (u32, u32) {
        if distance <= self.empty_space_front {
            self.empty_space_front -= distance;
            self.empty_space_back += distance;
            (0, distance)
        } else {
            let consumed = self.empty_space_front;
            self.empty_space_back += consumed;
            self.empty_space_front = 0;
            (distance - consumed, consumed)
        }
    }

    /// Update group metadata for a contiguous range of items.
    ///
    /// Sets `group_size` for all items in the range. If `tail_next_dist` is `Some`, also
    /// updates `next_item_dist` to `Some(0)` for non-tail items and `tail_next_dist` for tail.
    #[inline]
    fn update_group_metadata(
        &mut self,
        start: usize,
        end: usize,
        group_size: u32,
        tail_next_dist: Option<Option<u32>>,
    ) {
        for idx in start..=end {
            let item = &mut self.items[idx];
            item.group_size = group_size;
            if let Some(tail_dist) = tail_next_dist {
                item.next_item_dist = if idx < end { Some(0) } else { tail_dist };
            }
        }
    }

    fn advance_without_connections(&mut self, mut distance_to_move: u32) {
        // This helper models belt motion when neither input nor output connections participate.
        // It consumes leading empty space first, then repeatedly merges the head group with the
        // next group when they become adjacent. This mirrors the physical behavior where stacks
        // of the same item type "stick" together while different types simply collapse spacing.
        if distance_to_move == 0 || self.is_empty() {
            return;
        }

        // First, burn any empty slots at the belt head. No stacks move until the gap is gone.
        let (remaining, _) = self.consume_front_gap(distance_to_move);
        if remaining == 0 {
            return;
        }
        distance_to_move = remaining;

        if self.items.is_empty() {
            return;
        }

        let group_start = 0usize;

        while distance_to_move > 0 && group_start < self.items.len() {
            let group_size = self.items[group_start].group_size;
            let group_tail_index = group_start + (group_size as usize - 1);

            // The tail tells us how far the next physical group sits from the head group.
            let distance_to_next = match self.items[group_tail_index].next_item_dist {
                Some(dist) => dist,
                None => break,
            };

            if distance_to_next > distance_to_move {
                if let Some(tail) = self.items.get_mut(group_tail_index) {
                    tail.next_item_dist = Some(distance_to_next - distance_to_move);
                }
                self.empty_space_back += distance_to_move;
                break;
            }

            distance_to_move -= distance_to_next;
            self.empty_space_back += distance_to_next;

            let next_group_start = group_tail_index + 1;
            if next_group_start >= self.items.len() {
                if let Some(tail) = self.items.get_mut(group_tail_index) {
                    tail.next_item_dist = None;
                }
                break;
            }

            let next_group_size = self.items[next_group_start].group_size;
            let next_group_tail = next_group_start + (next_group_size as usize - 1);
            let tail_next_dist = self.items[next_group_tail].next_item_dist;

            let should_merge =
                self.items[group_tail_index].stack == self.items[next_group_start].stack;

            if should_merge {
                // Same stack type: fold the next group into the existing multiplicity.
                let addition = self.items[next_group_start].stack.multiplicity;
                if let Some(tail) = self.items.get_mut(group_tail_index) {
                    tail.stack.multiplicity += addition;
                }

                let remaining = next_group_size - 1;
                self.items.remove(next_group_start);

                if remaining == 0 {
                    // Entire neighbor collapsed into the head stack; rewrite metadata to
                    // describe the new single group that now spans the gap we just closed.
                    self.update_group_metadata(
                        group_start,
                        group_tail_index,
                        group_size,
                        Some(tail_next_dist),
                    );
                } else {
                    // The first item grows to include the surviving trailing stacks.
                    let new_tail_index = next_group_start + remaining as usize - 1;
                    let new_group_size = group_size + remaining;
                    self.update_group_metadata(
                        group_start,
                        new_tail_index,
                        new_group_size,
                        Some(tail_next_dist),
                    );
                }
            } else {
                // Different stack types: we only shrink the distance between the two groups.
                // Every slot now belongs to one larger group so the head continues marching.
                let new_tail_index = next_group_tail;
                let new_group_size = group_size + next_group_size;
                self.update_group_metadata(
                    group_start,
                    new_tail_index,
                    new_group_size,
                    Some(tail_next_dist),
                );
            }
        }
    }

    /// Returns true if items were received from the input connection.
    fn apply_input_connection(
        &mut self,
        total_space: u32,
        input: Option<&mut dyn BeltSource>,
    ) -> bool {
        let Some(source) = input else {
            self.empty_space_back += total_space;
            return false;
        };

        // Calculate available slots from back space, but cap by remaining item capacity.
        // This prevents accepting items when gaps close and create back space but belt
        // is already at full item capacity.
        let current_items = self.item_count() as u32;
        let max_items = self.length / ITEM_SIZE;
        let remaining_capacity = max_items.saturating_sub(current_items);
        let available_slots = (total_space / ITEM_SIZE).min(remaining_capacity);
        if available_slots == 0 {
            self.empty_space_back += total_space;
            return false;
        }

        // Track if belt was empty - affects how we handle leftover space
        let was_empty = self.items.is_empty();

        let stacks = source.pull_for_belt(available_slots);
        let received = !stacks.is_empty();
        let used_slots: u32 = stacks.iter().map(|s| s.multiplicity).sum();

        // Track whether this is the first item being appended.
        // The first item gets the full gap from the existing tail to the back entrance.
        // Subsequent items are placed immediately adjacent (gap = 0).
        let mut is_first_append = true;
        for stack in stacks {
            if is_first_append && !self.items.is_empty() {
                // Set the gap for the first appended item: the distance from
                // the existing tail to the back entrance of the belt.
                let item_space = stack.multiplicity * ITEM_SIZE;
                self.empty_space_back = total_space.saturating_sub(item_space);
                is_first_append = false;
            }
            self.append_stack_from_connection(stack);
        }

        let consumed_space = used_slots * ITEM_SIZE;
        let leftover = total_space.saturating_sub(consumed_space);

        // Handle leftover space based on how items were placed:
        if !received {
            // No items received, restore all the space
            self.empty_space_back += leftover;
        } else if was_empty {
            // Items were placed at back of empty belt.
            // empty_space_back = 0 (new items are at the back entrance)
            // leftover represents unused FRONT space, not back space.
        } else {
            // Items were placed at back with a gap from existing tail.
            // The leftover was incorporated into next_item_dist (the gap),
            // so empty_space_back should remain 0.
        }

        received
    }

    fn append_stack_from_connection(&mut self, stack: MultiStack) {
        if self.items.is_empty() {
            // Empty belt: item enters at the back and must travel to reach the front.
            // This matches add_item behavior - items don't teleport to the front.
            let occupied_space = stack.multiplicity * ITEM_SIZE;
            self.empty_space_front = self.length - occupied_space;
            self.empty_space_back = 0; // Item is at the back entrance
            self.items.push_back(BeltItem {
                stack,
                next_item_dist: None,
                group_size: 1,
            });
            return;
        }

        // Check if items are adjacent (can merge into same group)
        let can_merge = self.empty_space_back == 0;
        let tail_group_size = self.items.back().map(|item| item.group_size).unwrap_or(1);

        if let Some(tail) = self.items.back_mut() {
            // New item enters at the physical back of the belt.
            // The gap between tail and new item is the empty space at the back.
            tail.next_item_dist = Some(self.empty_space_back);
        }
        // New item is now at the back entrance, so no empty space at back
        self.empty_space_back = 0;

        if can_merge {
            // Items are adjacent, merge into the same group
            let group_head_index = self.items.len() - tail_group_size as usize;
            let group_tail_index = self.items.len() - 1;
            let new_group_size = tail_group_size + 1;
            self.update_group_metadata(group_head_index, group_tail_index, new_group_size, None);

            self.items.push_back(BeltItem {
                stack,
                next_item_dist: None,
                group_size: new_group_size,
            });
        } else {
            // Items have a gap, new item starts its own group
            self.items.push_back(BeltItem {
                stack,
                next_item_dist: None,
                group_size: 1,
            });
        }
    }

    /// Returns `true` when the belt contains no stacks.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Returns the number of stack entries currently tracked on the belt.
    pub fn item_count(&self) -> usize {
        self.items
            .iter()
            .map(|item| item.stack.multiplicity as usize)
            .sum()
    }

    /// Returns the empty space at the front of the belt.
    pub fn empty_space_front(&self) -> u32 {
        self.empty_space_front
    }

    /// Returns the empty space at the back of the belt.
    pub fn empty_space_back(&self) -> u32 {
        self.empty_space_back
    }

    /// Returns true if the belt can advance without group collisions.
    ///
    /// A belt is "freely flowing" when `distance <= empty_space_front`,
    /// meaning items can move forward without colliding with each other.
    /// This is the fast path that only requires two integer updates.
    ///
    /// # Arguments
    /// * `ticks` - Number of ticks to advance (typically 1)
    #[inline]
    pub fn is_freely_flowing(&self, ticks: Ticks) -> bool {
        let distance = (ticks as u32) * self.speed;
        distance <= self.empty_space_front
    }

    /// Returns the distance items would move in the given number of ticks.
    #[inline]
    pub fn distance_per_ticks(&self, ticks: Ticks) -> u32 {
        (ticks as u32) * self.speed
    }

    /// Returns the wake_at_tick for initialization.
    /// Returns `TICK_NEVER` if no wake is scheduled.
    pub fn wake_at_tick(&self) -> Ticks {
        self.wake_at_tick
    }

    /// Returns the last_computed_tick for initialization.
    pub fn last_computed_tick(&self) -> Ticks {
        self.last_computed_tick
    }

    /// Calculates how many ticks until an item reaches the front of the belt.
    /// Returns None if the belt is empty (can't predict when items will arrive).
    pub fn ticks_until_front_accessible(&self) -> Option<Ticks> {
        if self.items.is_empty() {
            return None; // No items, can't predict
        }

        if self.empty_space_front == 0 {
            return Some(0); // Already accessible
        }

        // ticks = ceil(empty_space_front / speed)
        let ticks = self.empty_space_front.div_ceil(self.speed);
        Some(ticks as Ticks)
    }

    // ========================================================================
    // Batch Classification and Execution
    // ========================================================================

    /// Quick classification based only on belt state (no endpoint info).
    ///
    /// Used as the first step in batch classification to quickly bucket belts
    /// before considering endpoint configuration.
    pub fn basic_state(&self) -> BeltBasicState {
        if self.items.is_empty() {
            BeltBasicState::Empty
        } else if self.empty_space_front == 0 {
            BeltBasicState::ItemAtFront
        } else {
            BeltBasicState::HasItems
        }
    }

    /// Returns true if items have gaps that need compacting.
    ///
    /// A belt needs compaction when items are not fully packed at the front.
    /// This occurs when any item has a non-zero distance to the next item
    /// (`next_item_dist > 0`), meaning there's a gap between items.
    ///
    /// Used to determine if a belt with an item at front should continue
    /// running (to compact) or can sleep (already fully compacted).
    pub fn needs_compaction(&self) -> bool {
        self.items
            .iter()
            .any(|item| item.next_item_dist.is_some_and(|d| d > 0))
    }

    /// Classify belt for batch execution based on state and endpoint availability.
    ///
    /// This is the core classification logic shared by batch and single classification.
    pub fn classify(&self, has_input: bool, has_output: bool) -> BeltBatchClassification {
        match self.basic_state() {
            BeltBasicState::Empty => {
                if has_input {
                    BeltBatchClassification::EmptyWithInput
                } else {
                    BeltBatchClassification::EmptyNoInput
                }
            }
            BeltBasicState::HasItems => {
                if has_input || has_output {
                    BeltBatchClassification::NeedsEndpointRun
                } else {
                    BeltBatchClassification::CanAdvanceInternal
                }
            }
            BeltBasicState::ItemAtFront => {
                if has_output {
                    BeltBatchClassification::NeedsOutputDrain
                } else if self.needs_compaction() {
                    // Items have gaps - continue running to compact them
                    BeltBatchClassification::CanAdvanceInternal
                } else {
                    // Fully compacted with no output - stall
                    BeltBatchClassification::StalledNoOutput
                }
            }
        }
    }

    /// Advance belt without any endpoint interaction.
    /// Returns sleep state result for the caller to apply.
    ///
    /// This is used for batch execution of belts that have no endpoints
    /// (pure internal movement).
    ///
    /// Returns an absolute wake_at_tick (current_tick + relative ticks).
    pub fn advance_internal(&mut self, ticks: Ticks, current_tick: Ticks) -> BeltAdvanceResult {
        let snapshot = BeltStateSnapshot::capture(self);
        let distance = (ticks as u32) * self.speed;
        self.advance_without_connections(distance);
        snapshot.into_advance_result(self, current_tick)
    }

    /// Fast-path advance for freely-flowing belts.
    ///
    /// PRECONDITION: `self.is_freely_flowing(ticks)` must be true.
    /// This means `distance <= empty_space_front`, so no group collisions occur.
    ///
    /// This is an optimized version of `advance_internal` that skips the
    /// group-collision checks in `advance_without_connections`. It performs
    /// only two integer updates: decrement front, increment back.
    ///
    /// # Safety
    /// Caller must verify `is_freely_flowing(ticks)` before calling.
    /// Calling with `distance > empty_space_front` will produce incorrect results.
    #[inline]
    pub fn advance_freely_flowing(
        &mut self,
        ticks: Ticks,
        current_tick: Ticks,
    ) -> BeltAdvanceResult {
        let snapshot = BeltStateSnapshot::capture(self);
        let distance = (ticks as u32) * self.speed;

        // Fast-path: just update the two integers (no group collision possible)
        debug_assert!(
            distance <= self.empty_space_front,
            "advance_freely_flowing called with distance > empty_space_front"
        );
        self.empty_space_front -= distance;
        self.empty_space_back += distance;

        snapshot.into_advance_result(self, current_tick)
    }

    /// Compute next absolute wake tick based on current belt state.
    /// Returns `TICK_NEVER` if belt is empty (wait for upstream event to wake).
    fn compute_next_wake(&self, current_tick: Ticks) -> Ticks {
        if let Some(ticks_until_work) = self.ticks_until_front_accessible() {
            if ticks_until_work > 0 {
                current_tick + ticks_until_work
            } else {
                // Item at front now, wake next tick to attempt drain
                current_tick + 1
            }
        } else {
            TICK_NEVER // Empty, wait for upstream event
        }
    }

    /// Lazy execution with external sleep state (SoA pattern).
    ///
    /// Computes elapsed ticks since `last_computed_tick` and fast-forwards the belt
    /// state accordingly. Updates `last_computed_tick` to `current_tick` after execution.
    ///
    /// Returns updated state in BeltRunResult. Caller should use the event flags
    /// (item_newly_at_front, space_newly_at_back) to wake downstream/upstream components.
    pub fn run_lazy(&mut self, endpoints: BeltEndpoints<'_>, current_tick: Ticks) -> BeltRunResult {
        // Compute elapsed ticks for lazy fast-forward
        let elapsed_ticks = current_tick.saturating_sub(self.last_computed_tick).max(1);

        let snapshot = BeltStateSnapshot::capture(self);
        let transferred = self.run_with_endpoints(elapsed_ticks, endpoints);

        // Update last_computed_tick for next lazy evaluation
        self.last_computed_tick = current_tick;

        snapshot.into_run_result(self, current_tick, transferred)
    }

    /// Returns an iterator over the belt items as (stack, next_item_dist, group_size) tuples.
    /// Used for serialization.
    pub fn items_iter(&self) -> impl Iterator<Item = (&MultiStack, Option<u32>, u32)> {
        self.items
            .iter()
            .map(|item| (&item.stack, item.next_item_dist, item.group_size))
    }

    /// Returns an iterator over item positions (internal API).
    ///
    /// Each `BeltItemPosition` contains the absolute distance from the belt front.
    /// Items are yielded from front to back (in output order).
    ///
    /// Note: For rendering, use `LocalBeltState` from `factory-client` which
    /// provides SIMD-friendly caching and interpolation.
    #[doc(hidden)]
    pub fn item_positions(&self) -> impl Iterator<Item = BeltItemPosition> + '_ {
        let mut distance_from_front = self.empty_space_front;
        self.items.iter().map(move |item| {
            let pos = BeltItemPosition {
                item_type: item.stack.item_type,
                item_count: item.stack.item_count,
                distance_from_front,
                multiplicity: item.stack.multiplicity,
            };
            // Advance distance: item occupies (multiplicity * ITEM_SIZE), then gap to next
            distance_from_front += item.stack.multiplicity * ITEM_SIZE;
            if let Some(gap) = item.next_item_dist {
                distance_from_front += gap;
            }
            pos
        })
    }

    /// Creates a belt with pre-populated state. Used for deserialization.
    /// Each item is a tuple of (stack, next_item_dist, group_size).
    pub fn with_state(
        length: u32,
        speed: u32,
        empty_space_front: u32,
        empty_space_back: u32,
        items: Vec<(MultiStack, Option<u32>, u32)>,
    ) -> Self {
        let belt_items: VecDeque<BeltItem> = items
            .into_iter()
            .map(|(stack, next_item_dist, group_size)| BeltItem {
                stack,
                next_item_dist,
                group_size,
            })
            .collect();

        Self {
            length,
            speed,
            items: belt_items,
            empty_space_front,
            empty_space_back,
            wake_at_tick: 1,
            last_computed_tick: 0,
        }
    }

    // ========================================================================
    // Extend / Shrink
    // ========================================================================

    /// Extends the belt from the back (source end), adding empty space.
    pub fn extend_back(&mut self, amount: u32) {
        self.length += amount;
        if self.items.is_empty() {
            // Empty belt invariant: both equal length
            self.empty_space_front = self.length;
            self.empty_space_back = self.length;
        } else {
            self.empty_space_back += amount;
        }
    }

    /// Extends the belt from the front (sink end), adding empty space.
    pub fn extend_front(&mut self, amount: u32) {
        self.length += amount;
        if self.items.is_empty() {
            self.empty_space_front = self.length;
            self.empty_space_back = self.length;
        } else {
            self.empty_space_front += amount;
        }
    }

    /// Shrinks the belt from the back (source end), displacing items that no longer fit.
    ///
    /// Any partial cut into an item removes the whole item.
    /// Returns displaced items as `MultiStack`s.
    ///
    /// # Panics
    ///
    /// Panics if `amount >= self.length` (would produce a zero-length belt).
    pub fn shrink_from_back(&mut self, amount: u32) -> Vec<MultiStack> {
        assert!(
            amount < self.length,
            "Cannot shrink belt by {} when length is {}",
            amount,
            self.length
        );
        self.length -= amount;

        if amount <= self.empty_space_back {
            self.empty_space_back -= amount;
            return vec![];
        }

        let mut remaining = amount - self.empty_space_back;
        self.empty_space_back = 0;
        let mut displaced = Vec::new();

        // Remove items from the back until we've consumed enough space
        while remaining > 0 {
            let Some(item) = self.items_pop_back() else {
                // Belt is now empty
                self.empty_space_front = self.length;
                self.empty_space_back = self.length;
                break;
            };

            let item_total_space = item.stack.multiplicity * ITEM_SIZE;

            if remaining >= item_total_space {
                // Remove entire item with space to spare
                remaining -= item_total_space;
                displaced.push(item.stack);

                // Consume the gap from the predecessor
                if let Some(new_last) = self.items.back_mut() {
                    if let Some(gap) = new_last.next_item_dist {
                        if remaining >= gap {
                            remaining -= gap;
                            new_last.next_item_dist = None;
                        } else {
                            new_last.next_item_dist = Some(gap - remaining);
                            remaining = 0;
                        }
                    }
                } else {
                    // No more items
                    self.empty_space_front = self.length;
                    self.empty_space_back = self.length;
                    remaining = 0;
                }
            } else {
                // Partial cut into this item
                let stacks_to_remove = remaining.div_ceil(ITEM_SIZE);
                let space_removed = stacks_to_remove * ITEM_SIZE;
                let overhang = space_removed - remaining;

                displaced.push(MultiStack::with_multiplicity(
                    item.stack.item_type,
                    item.stack.item_count,
                    stacks_to_remove,
                ));

                let remaining_multiplicity = item.stack.multiplicity - stacks_to_remove;
                if remaining_multiplicity > 0 {
                    // Put back the surviving portion (it's now the last item)
                    self.items.push_back(BeltItem {
                        stack: MultiStack::with_multiplicity(
                            item.stack.item_type,
                            item.stack.item_count,
                            remaining_multiplicity,
                        ),
                        next_item_dist: None,
                        group_size: 1,
                    });
                    self.empty_space_back = overhang;
                } else {
                    // div_ceil consumed the entire item — handle predecessor gap
                    self.empty_space_back = overhang;
                    if let Some(new_last) = self.items.back_mut() {
                        self.empty_space_back +=
                            new_last.next_item_dist.take().unwrap_or(0);
                    } else {
                        self.empty_space_front = self.length;
                        self.empty_space_back = self.length;
                    }
                }
                remaining = 0;
            }
        }

        // If we consumed items but still have items left, the new last item
        // should have next_item_dist = None and we need to set empty_space_back
        if remaining == 0 && !self.items.is_empty() {
            // Ensure last item has no next_item_dist
            if let Some(last) = self.items.back_mut()
                && last.next_item_dist.is_some()
            {
                // The remaining gap after consuming becomes empty_space_back
                self.empty_space_back += last.next_item_dist.take().unwrap();
            }
        }

        displaced
    }

    /// Shrinks the belt from the front (sink end), displacing items that no longer fit.
    ///
    /// Any partial cut into an item removes the whole item.
    /// Returns displaced items as `MultiStack`s.
    ///
    /// # Panics
    ///
    /// Panics if `amount >= self.length` (would produce a zero-length belt).
    pub fn shrink_from_front(&mut self, amount: u32) -> Vec<MultiStack> {
        assert!(
            amount < self.length,
            "Cannot shrink belt by {} when length is {}",
            amount,
            self.length
        );
        self.length -= amount;

        if amount <= self.empty_space_front {
            self.empty_space_front -= amount;
            return vec![];
        }

        let mut remaining = amount - self.empty_space_front;
        self.empty_space_front = 0;
        let mut displaced = Vec::new();

        // Remove items from the front until we've consumed enough space
        while remaining > 0 {
            let Some(item) = self.items_pop_front() else {
                self.empty_space_front = self.length;
                self.empty_space_back = self.length;
                break;
            };

            let item_total_space = item.stack.multiplicity * ITEM_SIZE;

            if remaining >= item_total_space {
                // Remove entire item with space to spare
                remaining -= item_total_space;
                displaced.push(item.stack);

                // Consume the gap after this item
                if let Some(gap) = item.next_item_dist {
                    if remaining >= gap {
                        remaining -= gap;
                    } else {
                        self.empty_space_front = gap - remaining;
                        remaining = 0;
                    }
                } else {
                    // This was the last item
                    self.empty_space_front = self.length;
                    self.empty_space_back = self.length;
                    remaining = 0;
                }
            } else {
                // Partial cut into this item
                let stacks_to_remove = remaining.div_ceil(ITEM_SIZE);
                let space_removed = stacks_to_remove * ITEM_SIZE;
                let overhang = space_removed - remaining;

                displaced.push(MultiStack::with_multiplicity(
                    item.stack.item_type,
                    item.stack.item_count,
                    stacks_to_remove,
                ));

                let remaining_multiplicity = item.stack.multiplicity - stacks_to_remove;
                if remaining_multiplicity > 0 {
                    // Put back the surviving portion
                    self.items.push_front(BeltItem {
                        stack: MultiStack::with_multiplicity(
                            item.stack.item_type,
                            item.stack.item_count,
                            remaining_multiplicity,
                        ),
                        next_item_dist: item.next_item_dist,
                        group_size: 1,
                    });
                    self.empty_space_front = overhang;
                } else {
                    // div_ceil consumed the entire item — handle successor gap
                    self.empty_space_front = overhang;
                    if let Some(gap) = item.next_item_dist {
                        self.empty_space_front += gap;
                    } else if self.items.is_empty() {
                        self.empty_space_front = self.length;
                        self.empty_space_back = self.length;
                    }
                }
                remaining = 0;
            }
        }

        displaced
    }

    // ========================================================================
    // Display
    // ========================================================================

    /// Character set for displaying item types.
    /// Item types are mapped using `item_type % ITEM_CHARS.len()`.
    /// All characters are single-width for consistent terminal alignment.
    const ITEM_CHARS: &'static [char] = &[
        // ASCII
        '*', '+', '^', '#', '@', '&', '%', '=', '~', 'x', 'o', // fun symbols
        '●', '■', '◆', '▲', '▼', '♠', '♥', '★',
    ];

    /// Returns the character representation for an item type.
    ///
    /// Uses `item_type % ITEM_CHARS.len()` to select from the character set.
    #[inline]
    pub fn item_type_char(item_type: ItemType) -> char {
        Self::ITEM_CHARS[item_type as usize % Self::ITEM_CHARS.len()]
    }

    /// Verifies the internal invariants of the belt, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        debug_assert!(self.empty_space_front <= self.length);
        debug_assert!(self.empty_space_back <= self.length);
        let occupied_length = self
            .items
            .iter()
            .fold(0u32, |acc, item| acc + item.stack.multiplicity * ITEM_SIZE);
        debug_assert!(occupied_length <= self.length);

        if self.items.is_empty() {
            debug_assert_eq!(self.empty_space_front, self.length);
            debug_assert_eq!(self.empty_space_back, self.length);
            return;
        }

        debug_assert!(self.empty_space_front + self.empty_space_back <= self.length);

        let mut cur_pos = self.empty_space_front;
        for item in self.items.iter() {
            cur_pos += item.stack.multiplicity * ITEM_SIZE;
            if let Some(distance) = item.next_item_dist {
                cur_pos += distance;
            }
            // Check this BEFORE the subtraction below to avoid overflow
            debug_assert!(
                cur_pos <= self.length,
                "Belt item extends beyond belt length: cur_pos={}, length={}",
                cur_pos,
                self.length
            );
            if item.next_item_dist.is_none() {
                debug_assert_eq!(self.length - cur_pos, self.empty_space_back);
            }
        }

        debug_assert_eq!(cur_pos + self.empty_space_back, self.length);
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

/// Displays the belt's current state as ASCII art.
///
/// The format is: `F<[ _ _ _ _ _ _ _ _ ]` where:
/// - `F<` indicates the front (output) direction
/// - `_` represents an empty slot
/// - Item types are shown using characters from [`Belt::ITEM_CHARS`]
///
/// # Examples
///
/// ```
/// # use factory_core::logistics::Belt;
/// # use factory_types::ITEM_SIZE;
/// // Empty 8-slot belt
/// let belt = Belt::new(ITEM_SIZE * 8, ITEM_SIZE);
/// assert_eq!(format!("{}", belt), "F<[ _ _ _ _ _ _ _ _ ]");
/// ```
impl fmt::Display for Belt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let num_slots = (self.length / ITEM_SIZE) as usize;
        let mut slots: Vec<char> = vec!['_'; num_slots];

        // Fill in items from positions
        for pos in self.item_positions() {
            let slot_idx = (pos.distance_from_front / ITEM_SIZE) as usize;
            let char_for_item = Self::item_type_char(pos.item_type);

            // Fill slots for each item in the multiplicity
            for m in 0..pos.multiplicity {
                let idx = slot_idx + m as usize;
                if idx < num_slots {
                    slots[idx] = char_for_item;
                }
            }
        }

        // Build the ASCII art string
        write!(f, "F<[")?;
        for c in &slots {
            write!(f, " {}", c)?;
        }
        write!(f, " ]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::buffer::BeltSink;
    use crate::logistics::{InputItemBuffer, OutputItemBuffer};

    fn sample_stack(id: u16) -> Stack {
        Stack::new(id, 1)
    }

    fn belt_with_slots(slots: u32, speed: u32) -> Belt {
        Belt::new(slots * ITEM_SIZE, speed)
    }

    fn slot_distance(slots: u32) -> u32 {
        slots * ITEM_SIZE
    }

    fn ticks_for_distance(belt: &Belt, distance: u32) -> Ticks {
        if distance == 0 {
            0
        } else {
            Ticks::from(distance.div_ceil(belt.speed))
        }
    }

    fn run_distance(belt: &mut Belt, distance: u32) {
        let ticks = ticks_for_distance(belt, distance);
        if ticks > 0 {
            belt.run_with_endpoints(ticks, BeltEndpoints::disconnected());
        }
    }

    // =========================================================================
    // Panic/Validation Tests
    // =========================================================================

    #[test]
    #[should_panic(expected = "Belt speed must be greater than 0")]
    fn belt_speed_zero_panics() {
        Belt::new(256, 0);
    }

    #[test]
    #[should_panic(expected = "cannot exceed ITEM_SIZE")]
    fn belt_speed_over_item_size_panics() {
        Belt::new(256, ITEM_SIZE + 1);
    }

    // =========================================================================
    // Single Item Movement Tests
    // =========================================================================

    #[test]
    fn add_run_remove_single_item() {
        let mut belt = belt_with_slots(5, 1);
        // Start: empty length-5 belt (speed 1) awaiting a single stack insertion.

        assert!(belt.add_item(sample_stack(42)));
        belt.sanity_check();

        assert_eq!(belt.item_count(), 1);
        assert_eq!(belt.empty_space_front, belt.length - ITEM_SIZE);
        assert_eq!(belt.empty_space_back, 0);

        let head = belt.items.front().expect("item present");
        assert_eq!(head.stack.item_type, 42);
        assert_eq!(head.stack.item_count, 1);
        assert_eq!(head.group_size, 1);
        assert_eq!(head.next_item_dist, None);

        let steps_to_front = belt.length - ITEM_SIZE;
        run_distance(&mut belt, steps_to_front);
        belt.sanity_check();
        assert_eq!(belt.empty_space_front, 0);

        let removed = belt.remove_item().expect("item was at front");
        assert_eq!(removed.item_type, 42);
        assert_eq!(removed.item_count, 1);
        assert!(belt.is_empty());
        assert_eq!(belt.item_count(), 0);
        assert_eq!(belt.empty_space_front, belt.length);
        assert_eq!(belt.empty_space_back, belt.length);
    }

    // =========================================================================
    // Connection Tests (Belt + Buffer)
    //
    // Tests that interact with InputItemBuffer/OutputItemBuffer via BeltEndpoints.
    // =========================================================================

    #[test]
    fn input_connection_feeds_belt() {
        let mut belt = belt_with_slots(5, ITEM_SIZE);
        let mut connection = OutputItemBuffer::new(10, 3, None);

        assert!(connection.accept_multistack(&MultiStack::new(42, 6)));

        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
        );

        assert_eq!(belt.item_count(), 2);
        let head = belt.items.front().expect("expected head stack");
        assert_eq!(head.stack.item_type, 42);
        assert_eq!(head.stack.item_count, 3);
        assert_eq!(head.stack.multiplicity, 2);
        assert!(connection.is_empty());
    }

    #[test]
    fn output_connection_respects_item_limit() {
        let mut belt = belt_with_slots(5, ITEM_SIZE);
        let stack = Stack::new(7, 2);

        assert!(belt.add_item(stack.clone()));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(stack.clone()));

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);

        let mut connection = InputItemBuffer::new(3, None);

        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(None, Some(&mut connection as &mut dyn BeltSink)),
        );
        assert_eq!(connection.buffered_item_count(), 2);
        assert_eq!(belt.item_count(), 1);

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(connection.buffered_item_count(), 2);
        assert_eq!(belt.item_count(), 1);
    }

    // =========================================================================
    // Multi-Item Movement Tests
    // =========================================================================

    #[test]
    fn multiple_items_progress_individually() {
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) before adding staggered unique stacks.
        // Belt: 768 units, items are 128 units each.

        assert!(belt.add_item(sample_stack(1)));
        belt.sanity_check();
        // After adding to empty belt: front = 768 - 128 = 640, back = 0
        assert_eq!(belt.empty_space_front, slot_distance(5));
        assert_eq!(belt.empty_space_back, 0);

        // Move 2 slots to create space for non-grouped second item
        run_distance(&mut belt, slot_distance(2));
        belt.sanity_check();
        // After moving: front = 640 - 256 = 384, back = 256
        assert_eq!(
            belt.empty_space_front,
            slot_distance(3),
            "front space should decrease as item moves forward"
        );
        assert_eq!(
            belt.empty_space_back,
            slot_distance(2),
            "back space should be 2 slots after moving"
        );

        assert!(belt.add_item(sample_stack(2)));
        belt.sanity_check();
        // Second item at back: back = 0, gap between items = 256 - 128 = 128 (1 slot)
        assert_eq!(belt.empty_space_back, 0);
        assert_eq!(
            belt.items[0].next_item_dist,
            Some(slot_distance(1)),
            "items should have 1 slot gap between them"
        );

        // Front space unchanged by adding at back
        let to_front = belt.empty_space_front;
        assert_eq!(to_front, slot_distance(3), "front space should be 3 slots");
        run_distance(&mut belt, to_front);
        belt.sanity_check();

        let first = belt.remove_item().expect("first item available");
        assert_eq!(first.item_type, 1);
        assert_eq!(first.item_count, 1);

        assert_eq!(belt.item_count(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack.item_type, 2);
        assert_eq!(head.stack.item_count, 1);
        assert_eq!(head.group_size, 1);

        // After removing first item: front space = removed item + gap to next
        // = 1 slot + 1 slot gap = 2 slots
        let to_front = belt.empty_space_front;
        assert_eq!(
            to_front,
            slot_distance(2),
            "after removing first item, front space should be 2 slots (item + gap)"
        );
        run_distance(&mut belt, to_front);
        let second = belt.remove_item().expect("second item available");
        assert_eq!(second.item_type, 2);
        assert_eq!(second.item_count, 1);
        assert!(belt.is_empty());
    }

    #[test]
    fn multiple_items_progress_grouped_creation() {
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) then add stacks close enough to form a group.

        assert!(belt.add_item(sample_stack(1)));
        belt.sanity_check();

        // move one stack width - this should group them together (spacing = 0)
        run_distance(&mut belt, slot_distance(1));
        belt.sanity_check();
        assert_eq!(
            belt.empty_space_back,
            slot_distance(1),
            "after moving 1 slot, back space should be exactly 1 slot"
        );

        assert!(belt.add_item(sample_stack(2)));
        belt.sanity_check();
        // Second item added at back with 0 spacing, so back space is now 0
        assert_eq!(belt.empty_space_back, 0);

        let to_front = belt.empty_space_front;
        assert_eq!(
            to_front,
            slot_distance(4),
            "front space should be 4 slots (6 - 2 items with 0 gap)"
        );
        run_distance(&mut belt, to_front);
        belt.sanity_check();

        assert_eq!(belt.items[0].group_size, 2);
        assert_eq!(belt.items[1].group_size, 2);
        assert_eq!(
            belt.items[0].next_item_dist,
            Some(0),
            "grouped items have 0 spacing"
        );
        assert_eq!(belt.items[1].next_item_dist, None);

        let first = belt.remove_item().expect("first item available");
        assert_eq!(first.item_type, 1);
        assert_eq!(first.item_count, 1);

        assert_eq!(belt.item_count(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack.item_type, 2);
        assert_eq!(head.stack.item_count, 1);
        assert_eq!(head.group_size, 1);

        // Since items were grouped (0 spacing), removing first item leaves exactly 1 slot
        // of front space (just the removed item's space, no gap)
        assert_eq!(
            belt.empty_space_front,
            slot_distance(1),
            "grouped items: removing one leaves exactly 1 slot of front space"
        );

        // no item to remove yet (need to advance 1 slot)
        assert_eq!(belt.remove_item(), None);

        let to_front = belt.empty_space_front;
        assert_eq!(
            to_front,
            slot_distance(1),
            "only 1 slot to advance since items were grouped"
        );
        run_distance(&mut belt, to_front);
        let second = belt.remove_item().expect("second item available");
        assert_eq!(second.item_type, 2);
        assert_eq!(second.item_count, 1);
        assert!(belt.is_empty());
    }

    #[test]
    fn fast_belt_moves_in_chunks() {
        let mut belt = belt_with_slots(20, 7);
        // Start: empty length-20 belt (speed 7) to observe large movement quanta.
        // Note: With speed 7, run_distance uses integer division so exact distances vary.

        assert!(belt.add_item(sample_stack(11)));
        assert_eq!(belt.empty_space_back, 0, "item at back initially");

        run_distance(&mut belt, slot_distance(1));
        belt.sanity_check();
        // After moving, back space increases (item moved toward front)
        let back_space_after_move = belt.empty_space_back;
        assert!(
            back_space_after_move > 0 && back_space_after_move <= slot_distance(2),
            "back space should increase after movement (actual: {back_space_after_move})"
        );

        assert!(belt.add_item(sample_stack(13)));
        belt.sanity_check();
        assert_eq!(belt.empty_space_back, 0, "second item at back");
        // With speed 7 rounding, spacing depends on exact movement
        // spacing = back_space_after_move - ITEM_SIZE (saturating)
        let initial_spacing = back_space_after_move.saturating_sub(ITEM_SIZE);
        assert_eq!(
            belt.items[0].next_item_dist,
            Some(initial_spacing),
            "spacing between items should match movement math"
        );

        assert_eq!(belt.item_count(), 2);

        let gap_to_front = belt.empty_space_front;
        run_distance(&mut belt, gap_to_front);
        belt.sanity_check();

        // After running to front, items may have compacted - capture actual spacing
        let spacing_after_compact = belt.items[0].next_item_dist.unwrap_or(0);

        let first = belt.remove_item().expect("first item available");
        assert_eq!(first.item_type, 11);
        assert_eq!(first.item_count, 1);

        // After removing: front space = 1 slot (item) + spacing to next item
        let gap_to_front = belt.empty_space_front;
        assert_eq!(
            gap_to_front,
            slot_distance(1) + spacing_after_compact,
            "front space after removal = item size + gap to next"
        );
        run_distance(&mut belt, gap_to_front);
        belt.sanity_check();

        let second = belt.remove_item().expect("second item available");
        assert_eq!(second.item_type, 13);
        assert_eq!(second.item_count, 1);
        assert!(belt.is_empty());
    }

    #[test]
    fn near_full_belt_capacity_behavior() {
        let mut belt = belt_with_slots(5, 1);
        // Start: empty length-5 belt (speed 1) that we quickly pack to the brim.

        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(4)));

        assert_eq!(belt.item_count(), 4);
        assert_eq!(belt.empty_space_front, slot_distance(1));
        assert_eq!(belt.empty_space_back, 0);
        assert!(
            !belt.add_item(sample_stack(99)),
            "belt with no trailing space should refuse new items"
        );

        run_distance(&mut belt, slot_distance(1));
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.empty_space_back, slot_distance(1));

        let removed = belt.remove_item().expect("front item to remove");
        assert_eq!(removed.item_type, 1);
        assert_eq!(removed.item_count, 1);
        assert_eq!(belt.item_count(), 3);

        // Create additional trailing space so the next insertion does not extend the existing group.
        run_distance(&mut belt, slot_distance(1));
        assert_eq!(belt.empty_space_front, 0);
        assert!(belt.empty_space_back > slot_distance(1));

        assert!(
            belt.add_item(sample_stack(42)),
            "removing from near-full belt should make room for a new item"
        );
        assert_eq!(belt.item_count(), 4);
    }

    #[test]
    fn half_full_belt_gap_propagation_and_compaction() {
        let mut belt = belt_with_slots(12, 1);
        // Start: empty length-12 belt (speed 1); build interleaved groups and gaps to compact later.

        // add a group of two
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));

        // add individual item two spaces away
        run_distance(&mut belt, slot_distance(3));
        assert!(belt.add_item(sample_stack(3)));

        // add a group of two, separated from the previous item by 1 space
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(sample_stack(4)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(5)));
        run_distance(&mut belt, slot_distance(4));
        assert_eq!(belt.empty_space_front, 0);
        assert!(
            belt.empty_space_back >= slot_distance(4),
            "expect trailing space before adding the final item"
        );
        // final individual item, three spaces away
        assert!(belt.add_item(sample_stack(6)));

        assert_eq!(belt.item_count(), 6);
        assert_eq!(belt.empty_space_back, 0);

        // Validate the initial pattern has mixed groups and gaps.
        // as before, group of two
        assert_eq!(belt.items[0].stack.item_type, 1);
        assert_eq!(belt.items[0].group_size, 2);
        assert_eq!(belt.items[0].next_item_dist, Some(slot_distance(0)));
        assert_eq!(belt.items[1].stack.item_type, 2);
        assert_eq!(belt.items[1].next_item_dist, Some(slot_distance(2)));

        // then a lone item, two spaces away
        assert_eq!(belt.items[2].stack.item_type, 3);
        assert_eq!(belt.items[2].group_size, 1);
        assert_eq!(belt.items[2].next_item_dist, Some(slot_distance(1)));

        // then a group of two, one space away
        assert_eq!(belt.items[3].stack.item_type, 4);
        assert_eq!(belt.items[3].group_size, 2);
        assert_eq!(belt.items[3].next_item_dist, Some(slot_distance(0)));
        assert_eq!(belt.items[4].stack.item_type, 5);
        assert_eq!(belt.items[4].next_item_dist, Some(slot_distance(3)));

        // final item, three spaces away
        assert_eq!(belt.items[5].stack.item_type, 6);
        assert_eq!(belt.items[5].group_size, 1);

        // drain the first two items by running to front and removing
        // Running 2 slots compresses the 2-slot gap between item 2 and item 3
        run_distance(&mut belt, slot_distance(2));
        assert_eq!(belt.empty_space_front, 0);
        // After compression, items 1,2,3 form a group of 3
        assert_eq!(
            belt.items[0].group_size, 3,
            "items 1,2,3 should form group after compression"
        );
        let drained1 = belt.remove_item().expect("expected first item");
        assert_eq!(drained1.item_type, 1);
        // After removing item 1 (grouped, spacing=0), front space = 1 slot
        assert_eq!(
            belt.empty_space_front,
            slot_distance(1),
            "after removing grouped item, front space should be 1 slot"
        );
        run_distance(&mut belt, slot_distance(1));
        let drained2 = belt.remove_item().expect("expected second item");
        assert_eq!(drained2.item_type, 2);
        // After removing item 2 (also grouped with item 3), front space = 1 slot
        assert_eq!(
            belt.empty_space_front,
            slot_distance(1),
            "after removing grouped item 2, front space should be 1 slot"
        );
        assert_eq!(belt.items[0].stack.item_type, 3);
        assert_eq!(belt.item_count(), 4);

        // now squeeze the residual 4 items into one group
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        assert_eq!(belt.item_count(), 4);
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.items[0].group_size, 4);
        assert_eq!(belt.items[3].next_item_dist, None);
        assert_eq!(belt.empty_space_back, slot_distance(8));
    }

    #[test]
    fn identical_items_merge_into_multiplicity() {
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) with two identical stacks that drift together.
        let stack = sample_stack(99);

        assert!(belt.add_item(stack.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack.clone()));

        // Compact the belt so the two stacks meet and merge.
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        belt.sanity_check();

        assert_eq!(belt.items.len(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack.multiplicity, 2);
        assert_eq!(belt.item_count(), 2);

        // Removing the first stack should leave a gap at the front and reduce multiplicity.
        let removed_first = belt.remove_item().expect("expected first identical stack");
        assert_eq!(removed_first.item_type, stack.item_type);
        assert_eq!(removed_first.item_count, stack.item_count);
        assert_eq!(belt.items.front().unwrap().stack.multiplicity, 1);
        assert_eq!(belt.empty_space_front, slot_distance(1));

        // Advance the belt to close the front gap, then remove the remaining stack.
        let gap_to_front = belt.empty_space_front;
        run_distance(&mut belt, gap_to_front);
        belt.sanity_check();
        let removed_second = belt.remove_item().expect("expected second identical stack");
        assert_eq!(removed_second.item_type, stack.item_type);
        assert_eq!(removed_second.item_count, stack.item_count);
        assert!(belt.is_empty());
        assert_eq!(belt.item_count(), 0);
    }

    #[test]
    fn separated_identical_items_merge_into_single_entry() {
        let mut belt = belt_with_slots(12, 1);
        // Start: empty length-12 belt (speed 1); insert identical stacks with gaps to confirm full merge.
        let stack = sample_stack(88);

        assert!(belt.add_item(stack.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack.clone()));
        run_distance(&mut belt, slot_distance(3));
        assert!(belt.add_item(stack.clone()));

        // The identical stacks start life as independent entries with gaps between them.
        assert_eq!(belt.items.len(), 3);
        assert!(belt.items.iter().all(|item| item.stack.multiplicity == 1));
        assert!(belt.items.iter().any(|item| item.next_item_dist.is_some()));

        // Compact the belt so that the three stacks meet and merge into one multiplicity group.
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        let to_front = belt.empty_space_front;
        if to_front > 0 {
            run_distance(&mut belt, to_front);
        }

        belt.sanity_check();

        assert_eq!(belt.items.len(), 1);
        let head = belt.items.front().expect("expected merged stack");
        assert_eq!(head.stack.multiplicity, 3);
        assert_eq!(head.group_size, 1);
        assert_eq!(belt.item_count(), 3);
    }

    #[test]
    fn separated_identical_group_merges_with_trailing_items() {
        let mut belt = belt_with_slots(14, 1);
        // Start: empty length-14 belt (speed 1) with spaced identical stacks and a distinct trailer.
        let stack_identical = sample_stack(91);
        let stack_other = sample_stack(92);

        assert!(belt.add_item(stack_identical.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack_identical.clone()));
        run_distance(&mut belt, slot_distance(3));
        assert!(belt.add_item(stack_identical.clone()));
        run_distance(&mut belt, slot_distance(4));
        assert!(belt.add_item(stack_other.clone()));

        // Ensure the identical stacks were inserted as distinct entries and the trailing stack remains separate.
        assert_eq!(belt.items.len(), 4);
        assert_eq!(
            belt.items.front().unwrap().stack.item_type,
            stack_identical.item_type
        );
        assert_eq!(
            belt.items.front().unwrap().stack.item_count,
            stack_identical.item_count
        );
        assert_eq!(belt.items.front().unwrap().stack.multiplicity, 1);
        assert_eq!(belt.items[1].stack.item_type, stack_identical.item_type);
        assert_eq!(belt.items[1].stack.multiplicity, 1);
        assert_eq!(belt.items[2].stack.item_type, stack_identical.item_type);
        assert_eq!(belt.items[3].stack.item_type, stack_other.item_type);

        // Compact and merge the separated identical stacks at the front while keeping the trailing stack intact.
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        let to_front = belt.empty_space_front;
        if to_front > 0 {
            run_distance(&mut belt, to_front);
        }

        belt.sanity_check();

        assert_eq!(belt.items.len(), 2);
        let head = belt.items.front().expect("expected merged head");
        assert_eq!(head.stack.item_type, stack_identical.item_type);
        assert_eq!(head.stack.item_count, stack_identical.item_count);
        assert_eq!(head.stack.multiplicity, 3);
        assert_eq!(belt.items[1].stack.item_type, stack_other.item_type);
        assert_eq!(belt.items[1].stack.multiplicity, 1);
        assert_eq!(belt.item_count(), 4);
    }

    #[test]
    fn gapped_identical_groups_merge_into_three_entries() {
        let mut belt = belt_with_slots(24, 1);
        // Start: empty length-24 belt (speed 1); stage six separated stacks that should collapse into three entries.
        let large_stack = Stack::new(123, 4);
        let small_stack = Stack::new(123, 1);
        // All stacks share item type 123; only their item_count differs.

        // Front block: three size-4 stacks, each separated by one empty slot.
        assert!(belt.add_item(large_stack.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack.clone()));

        // Middle block: single size-1 stack with a gap ahead and behind, so it cannot merge by multiplicity.
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(small_stack.clone()));

        // Tail block: two more size-4 stacks, again buffered by single-slot gaps.
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack.clone()));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack.clone()));

        assert_eq!(belt.items.len(), 6);
        assert!(belt.items.iter().all(|item| item.stack.multiplicity == 1));
        for idx in 0..belt.items.len() - 1 {
            let distance = belt.items[idx]
                .next_item_dist
                .expect("expected gaps between initial items");
            assert!(
                distance >= slot_distance(1),
                "expected at least one empty slot between items"
            );
        }

        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        let to_front = belt.empty_space_front;
        if to_front > 0 {
            run_distance(&mut belt, to_front);
        }

        belt.sanity_check();

        assert_eq!(belt.items.len(), 3);

        // The first three stacks collapse into a single entry with multiplicity three.
        let front = &belt.items[0];
        assert_eq!(front.stack.item_type, large_stack.item_type);
        assert_eq!(front.stack.item_count, large_stack.item_count);
        assert_eq!(front.stack.multiplicity, 3);
        assert_eq!(front.next_item_dist, Some(0));

        // The middle singleton remains its own entry but becomes part of the contiguous group.
        let middle = &belt.items[1];
        assert_eq!(middle.stack.item_type, small_stack.item_type);
        assert_eq!(middle.stack.item_count, small_stack.item_count);
        assert_eq!(middle.stack.multiplicity, 1);
        assert_eq!(middle.next_item_dist, Some(0));

        // The final two stacks merge into a multiplicity-two tail that shares the same group.
        let tail = &belt.items[2];
        assert_eq!(tail.stack.item_type, large_stack.item_type);
        assert_eq!(tail.stack.item_count, large_stack.item_count);
        assert_eq!(tail.stack.multiplicity, 2);
        assert_eq!(tail.next_item_dist, None);

        // Every entry now shares a single group of length three despite their different multiplicities.
        for item in belt.items.iter() {
            assert_eq!(item.group_size, 3);
        }
        assert_eq!(belt.item_count(), 6);
    }

    // =========================================================================
    // Backpressure and Stall Tests
    // =========================================================================

    #[test]
    fn belt_with_no_output_stalls_items_at_front() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);

        // Add item at back
        assert!(belt.add_item(sample_stack(42)));
        assert_eq!(belt.empty_space_front, slot_distance(3));
        assert_eq!(belt.empty_space_back, 0);

        // Run with disconnected endpoints to let item reach front
        for _ in 0..4 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Item should be at front (empty_space_front == 0)
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 1);

        // Run many more ticks - item should stay at front, not "run off"
        for _ in 0..20 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Item should still be there
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 1);
        let front_stack = belt.peek_front_stack().expect("expected item at front");
        assert_eq!(front_stack.item_type, 42);
        assert_eq!(front_stack.item_count, 1);

        belt.sanity_check();
    }

    #[test]
    fn multiple_items_stall_and_compress_at_front() {
        let mut belt = belt_with_slots(6, ITEM_SIZE);

        // Add two items with a gap
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(sample_stack(2)));

        // Verify initial gap: items have 1 slot spacing (2 slots moved - 1 item = 1 slot gap)
        assert_eq!(
            belt.items[0].next_item_dist,
            Some(slot_distance(1)),
            "initial gap between items should be 1 slot"
        );
        assert_eq!(belt.empty_space_back, 0, "second item should be at back");

        // Run with no output - items should reach front and stall
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());

        // Both items should be at front, compressed together
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 2);
        // After compression, items should be grouped (spacing=0)
        assert_eq!(
            belt.items[0].next_item_dist,
            Some(0),
            "after compression, items should be grouped with 0 spacing"
        );
        assert_eq!(
            belt.items[0].group_size, 2,
            "compressed items should form a group of 2"
        );
        assert_eq!(
            belt.empty_space_back,
            slot_distance(4),
            "back space should be 4 slots (6 slot belt - 2 items)"
        );

        // Run many more ticks - items should stay
        for _ in 0..20 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Items should still be there
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 2);

        belt.sanity_check();
    }

    // =========================================================================
    // Group Size Consistency Tests
    // =========================================================================

    /// Regression test: pop_front_entry only updates the new head's group_size,
    /// leaving the tail's group_size stale. When append_stack_from_connection
    /// reads tail.group_size, it can be larger than items.len(), causing underflow.
    ///
    /// Scenario:
    /// 1. Create group of 3: [A(g=3), B(g=3), C(g=3)]
    /// 2. Pop A via output → [B(g=2), C(g=3)] ← C has stale group_size!
    /// 3. append_stack_from_connection reads tail_group_size=3, but len=2
    /// 4. group_head_index = 2 - 3 → UNDERFLOW!
    #[test]
    fn group_size_consistency_after_partial_drain() {
        let mut belt = belt_with_slots(6, ITEM_SIZE);

        // Build a group of 3 items at the front
        // Add items back-to-back so they form a contiguous group
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1)); // Create space for next item
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));

        // Run to compact them at the front
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.items.len(), 3);

        // Verify they're in a group
        assert_eq!(belt.items[0].group_size, 3);
        assert_eq!(belt.items[1].group_size, 3);
        assert_eq!(belt.items[2].group_size, 3);

        // Drain one item via output connection
        let mut output = InputItemBuffer::new(10, None);
        belt.run_with_endpoints(
            0, // zero ticks, just transfer
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
        assert_eq!(output.buffered_item_count(), 1);
        assert_eq!(belt.items.len(), 2);

        // BUG: After pop_front_entry, head has group_size=2, but tail still has group_size=3!
        // This is the inconsistency that causes the underflow.
        // Verify the expected (buggy) state:
        assert_eq!(
            belt.items[0].group_size, 2,
            "head should have updated group_size"
        );
        // NOTE: The following assertion documents the BUG - tail has stale group_size
        // Once the bug is fixed, this should also be 2
        let _tail_group_size = belt.items[1].group_size;

        // Now feed items from an input connection - this triggers the bug!
        // append_stack_from_connection will read tail_group_size and compute:
        // group_head_index = items.len() - tail_group_size = 2 - 3 = UNDERFLOW!
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));

        // This should not panic (but it does with the bug)
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );

        belt.sanity_check();
    }

    /// Test group_size consistency through multiple drain/fill cycles.
    /// This catches issues where group_size divergence accumulates.
    #[test]
    fn group_size_consistency_multiple_cycles() {
        use crate::logistics::buffer::Buffer;

        let mut belt = belt_with_slots(8, ITEM_SIZE);
        let mut output = InputItemBuffer::new(100, None);
        let mut input = OutputItemBuffer::new(100, 1, None);

        // Fill input with items to feed (use buffer_push for OutputItemBuffer)
        for i in 0..20u16 {
            input.buffer_push(i, 1);
        }

        // Repeatedly:
        // 1. Feed items from input
        // 2. Let them compact at front
        // 3. Drain some from output
        // 4. Feed more items
        for cycle in 0..10 {
            // Feed items
            belt.run_with_endpoints(
                1,
                BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
            );

            // Compact at front
            belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());

            // Drain some items
            if belt.peek_front_stack().is_some() {
                belt.run_with_endpoints(
                    0,
                    BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
                );
            }

            // Verify group_size consistency
            if !belt.items.is_empty() {
                let len = belt.items.len();
                for (idx, item) in belt.items.iter().enumerate() {
                    assert!(
                        item.group_size as usize <= len,
                        "cycle {}: item[{}].group_size={} > len={}",
                        cycle,
                        idx,
                        item.group_size,
                        len
                    );
                }
            }
        }

        belt.sanity_check();
    }

    /// Test that verifies the invariant: for all items, group_size <= items.len().
    /// This test verifies the invariant holds across various operations.
    #[test]
    fn group_size_invariant_check() {
        let mut belt = belt_with_slots(8, ITEM_SIZE);

        // Helper to check invariant
        let check_invariant = |belt: &Belt, context: &str| {
            let len = belt.items.len();
            for (idx, item) in belt.items.iter().enumerate() {
                assert!(
                    item.group_size as usize <= len,
                    "{}: item[{}].group_size={} > len={}",
                    context,
                    idx,
                    item.group_size,
                    len
                );
            }
        };

        // Add items back-to-back to form a group
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));

        check_invariant(&belt, "after adding 3 items");

        // Compact at front
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        check_invariant(&belt, "after compaction");

        // Drain one item
        let mut output = InputItemBuffer::new(10, None);
        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
        check_invariant(&belt, "after draining 1 item");

        // Drain another
        belt.run_with_endpoints(slot_distance(1).into(), BeltEndpoints::disconnected());
        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );
        // This is where the invariant may be violated!
        check_invariant(&belt, "after draining 2 items");

        // Add item from connection (this would trigger the underflow if invariant broken)
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        check_invariant(&belt, "after adding from connection");
    }

    /// Regression test: drain_to_output on an empty belt should not corrupt space invariants.
    ///
    /// Previously, drain_to_output would modify empty_space_front and empty_space_back even
    /// when the belt was empty, causing front + back to exceed belt length.
    #[test]
    fn empty_belt_drain_preserves_invariants() {
        let mut belt = belt_with_slots(30, ITEM_SIZE); // 30 slots at speed=ITEM_SIZE

        // Verify initial state: empty belt has front = back = length
        assert!(belt.is_empty());
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());

        // Run the belt with an output connection (simulating drain_to_output path)
        let mut output = InputItemBuffer::new(10, None);
        belt.run_with_endpoints(
            1, // 1 tick of movement
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );

        // After running, empty belt should still have valid invariants
        assert!(belt.is_empty(), "belt should still be empty");
        assert_eq!(
            belt.empty_space_front(),
            belt.length(),
            "empty_space_front should equal length for empty belt"
        );
        assert_eq!(
            belt.empty_space_back(),
            belt.length(),
            "empty_space_back should equal length for empty belt"
        );

        // Also verify no items were transferred
        assert_eq!(output.buffered_item_count(), 0);
    }

    // =========================================================================
    // item_positions() tests
    // =========================================================================

    #[test]
    fn item_positions_empty_belt() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        let positions: Vec<_> = belt.item_positions().collect();
        assert!(positions.is_empty());
    }

    #[test]
    fn item_positions_single_item_at_front() {
        let mut belt = belt_with_slots(5, ITEM_SIZE);
        belt.add_item(sample_stack(1));
        // Run until item reaches front
        for _ in 0..5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].item_type, 1);
        assert_eq!(positions[0].distance_from_front, 0); // At front
        assert_eq!(positions[0].multiplicity, 1);
    }

    #[test]
    fn item_positions_single_item_mid_belt() {
        let mut belt = belt_with_slots(5, ITEM_SIZE);
        belt.add_item(sample_stack(42));
        // Run for 2 ticks - item moves 2 slots from back
        belt.run_with_endpoints(2, BeltEndpoints::disconnected());

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].item_type, 42);
        // After 2 ticks, item should be 2 slots from front (3 slots from back)
        assert_eq!(positions[0].distance_from_front, slot_distance(2));
    }

    #[test]
    fn item_positions_multiple_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        belt.add_item(sample_stack(1));
        belt.run_with_endpoints(2, BeltEndpoints::disconnected()); // Gap of 2 slots
        belt.add_item(sample_stack(2));

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 2);

        // First item (closer to front)
        assert_eq!(positions[0].item_type, 1);

        // Second item (closer to back)
        assert_eq!(positions[1].item_type, 2);

        // Second item should be further from front than first
        assert!(positions[1].distance_from_front > positions[0].distance_from_front);
    }

    #[test]
    fn item_positions_with_multiplicity() {
        // Create a belt with a pre-existing item that has multiplicity > 1
        let belt = Belt::with_state(
            slot_distance(5), // 5 slots
            ITEM_SIZE,
            0,                // empty_space_front = 0 (item at front)
            slot_distance(3), // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 2), None, 1)], // multiplicity = 2
        );

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].item_type, 1);
        assert_eq!(positions[0].multiplicity, 2);
        assert_eq!(positions[0].distance_from_front, 0);
    }

    // =========================================================================
    // display() tests
    // =========================================================================

    #[test]
    fn display_empty_belt() {
        let belt = belt_with_slots(8, ITEM_SIZE);
        assert_eq!(belt.to_string(), "F<[ _ _ _ _ _ _ _ _ ]");
    }

    #[test]
    fn display_single_item_at_front() {
        let mut belt = belt_with_slots(8, ITEM_SIZE);
        belt.add_item(sample_stack(0)); // item_type 0 -> '*'
        // Run until item reaches front
        for _ in 0..8 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].distance_from_front, 0);
        assert_eq!(belt.to_string(), "F<[ * _ _ _ _ _ _ _ ]");
    }

    #[test]
    fn display_single_item_at_back() {
        let mut belt = belt_with_slots(8, ITEM_SIZE);
        belt.add_item(sample_stack(0)); // item_type 0 -> '*'

        // Item just added, should be at slot 7 (back)
        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].distance_from_front, slot_distance(7));
        assert_eq!(belt.to_string(), "F<[ _ _ _ _ _ _ _ * ]");
    }

    #[test]
    fn display_two_items_with_gap() {
        let mut belt = belt_with_slots(8, ITEM_SIZE);

        // Add '*' (type 0) at back (slot 7)
        belt.add_item(sample_stack(0));
        // Run 2 ticks: '*' moves from slot 7 to slot 5
        belt.run_with_endpoints(2, BeltEndpoints::disconnected());
        // Add '+' (type 1) at back (slot 7)
        belt.add_item(sample_stack(1));
        // Run 5 ticks: '*' moves to slot 0 (front), '+' moves to slot 2
        belt.run_with_endpoints(5, BeltEndpoints::disconnected());

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].item_type, 0);
        assert_eq!(positions[0].distance_from_front, 0);
        assert_eq!(positions[1].item_type, 1);
        assert_eq!(positions[1].distance_from_front, slot_distance(2));

        assert_eq!(belt.to_string(), "F<[ * _ + _ _ _ _ _ ]");
    }

    #[test]
    fn display_backed_up_items() {
        let mut belt = belt_with_slots(5, ITEM_SIZE);

        // Add items with different types, run to front and back up
        for i in 0..5 {
            belt.add_item(sample_stack(i));
            // Run one tick to make room at back
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 5);
        assert_eq!(positions[0].distance_from_front, 0);

        // All 5 slots should be filled, with items type 0-4 -> * + ^ # @
        assert_eq!(belt.to_string(), "F<[ * + ^ # @ ]");
    }

    #[test]
    fn display_item_type_hashing() {
        // Test that item types are correctly hashed to characters (19 chars total)
        // ASCII
        assert_eq!(Belt::item_type_char(0), '*');
        assert_eq!(Belt::item_type_char(1), '+');
        assert_eq!(Belt::item_type_char(2), '^');
        assert_eq!(Belt::item_type_char(3), '#');
        assert_eq!(Belt::item_type_char(4), '@');
        assert_eq!(Belt::item_type_char(5), '&');
        assert_eq!(Belt::item_type_char(6), '%');
        assert_eq!(Belt::item_type_char(7), '=');
        assert_eq!(Belt::item_type_char(8), '~');
        assert_eq!(Belt::item_type_char(9), 'x');
        assert_eq!(Belt::item_type_char(10), 'o');
        // Fun symbols
        assert_eq!(Belt::item_type_char(11), '●');
        assert_eq!(Belt::item_type_char(12), '■');
        assert_eq!(Belt::item_type_char(13), '◆');
        assert_eq!(Belt::item_type_char(14), '▲');
        assert_eq!(Belt::item_type_char(15), '▼');
        assert_eq!(Belt::item_type_char(16), '♠');
        assert_eq!(Belt::item_type_char(17), '♥');
        assert_eq!(Belt::item_type_char(18), '★');
        // Wrap around (19 chars)
        assert_eq!(Belt::item_type_char(19), '*');
        assert_eq!(Belt::item_type_char(20), '+');
        assert_eq!(Belt::item_type_char(100), Belt::item_type_char(100 % 19));
    }

    #[test]
    fn display_with_multiplicity() {
        // Create a belt with a multiplicity=3 item at front
        let belt = Belt::with_state(
            slot_distance(5), // 5 slots
            ITEM_SIZE,
            0,                // empty_space_front = 0 (item at front)
            slot_distance(2), // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(0, 1, 3), None, 1)], // type 0, multiplicity = 3
        );

        // First 3 slots should show '*', last 2 empty
        assert_eq!(belt.to_string(), "F<[ * * * _ _ ]");
    }

    #[test]
    fn display_matches_positions() {
        // Create a more complex belt state and verify display matches positions
        let mut belt = belt_with_slots(10, ITEM_SIZE);

        // Add '^' (type 2) at back (slot 9)
        belt.add_item(sample_stack(2));
        // Run 3 ticks: '^' moves to slot 6
        belt.run_with_endpoints(3, BeltEndpoints::disconnected());
        // Add '&' (type 5) at back (slot 9)
        belt.add_item(sample_stack(5));
        // Run 2 ticks: '^' moves to slot 4, '&' moves to slot 7
        belt.run_with_endpoints(2, BeltEndpoints::disconnected());
        // Add '~' (type 8) at back (slot 9)
        belt.add_item(sample_stack(8));

        // Expected positions: '^' at slot 4, '&' at slot 7, '~' at slot 9
        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 3);
        assert_eq!(positions[0].item_type, 2); // '^'
        assert_eq!(positions[0].distance_from_front, slot_distance(4));
        assert_eq!(positions[1].item_type, 5); // '&'
        assert_eq!(positions[1].distance_from_front, slot_distance(7));
        assert_eq!(positions[2].item_type, 8); // '~'
        assert_eq!(positions[2].distance_from_front, slot_distance(9));

        assert_eq!(belt.to_string(), "F<[ _ _ _ _ ^ _ _ & _ ~ ]");
    }

    // =========================================================================
    // Connection Placement Tests
    //
    // Regression tests ensuring items enter at correct positions.
    // =========================================================================

    /// Regression test: items from input connections must enter at the back of the belt,
    /// not teleport to the front. This ensures proper belt travel time.
    ///
    /// Previously, `append_stack_from_connection` on an empty belt would set
    /// `empty_space_front = 0`, causing items to appear instantly at the front.
    /// The fix places items at the back (`empty_space_front = length - occupied_space`),
    /// matching the behavior of `add_item`.
    #[test]
    fn input_connection_places_items_at_back_not_front() {
        // Create a 10-slot belt with speed = ITEM_SIZE (1 slot per tick)
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        let mut connection = OutputItemBuffer::new(10, 1, None);

        // Add items to the output buffer (simulating upstream factory output)
        assert!(connection.accept_multistack(&MultiStack::new(42, 1)));

        // Run one tick to pull items from connection onto belt
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
        );

        // Item should be on the belt
        assert_eq!(belt.item_count(), 1);

        // CRITICAL: Item should be at the BACK of the belt, not the front.
        // For a 10-slot belt with 1 item, empty_space_front should be 9 slots.
        // If the bug regresses (item at front), empty_space_front would be 0.
        assert_eq!(
            belt.empty_space_front,
            slot_distance(9),
            "Item from connection should enter at back of belt (9 slots from front), \
             not teleport to front. If this fails, check append_stack_from_connection."
        );
        assert_eq!(belt.empty_space_back, 0);

        // Verify item must travel the full distance to reach front
        // Run 8 more ticks - item should still not be at front
        for _ in 0..8 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }
        assert_eq!(belt.empty_space_front, slot_distance(1));
        assert!(belt.peek_front_stack().is_none() || belt.empty_space_front > 0);

        // Run 1 more tick - NOW item should be at front
        belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.peek_front_stack(), Some(Stack::new(42, 1)));

        belt.sanity_check();
    }

    /// Verify that `add_item` and input connection produce the same item placement.
    #[test]
    fn input_connection_matches_add_item_placement() {
        // Belt 1: add item via add_item
        let mut belt_add = belt_with_slots(10, ITEM_SIZE);
        assert!(belt_add.add_item(sample_stack(42)));

        // Belt 2: add item via input connection
        let mut belt_conn = belt_with_slots(10, ITEM_SIZE);
        let mut connection = OutputItemBuffer::new(10, 1, None);
        assert!(connection.accept_multistack(&MultiStack::new(42, 1)));
        belt_conn.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
        );

        // Both belts should have identical empty_space_front
        assert_eq!(
            belt_add.empty_space_front, belt_conn.empty_space_front,
            "add_item and input connection should place items at the same position"
        );
        assert_eq!(belt_add.empty_space_back, belt_conn.empty_space_back);
        assert_eq!(belt_add.item_count(), belt_conn.item_count());
    }

    /// Tests that `append_stack_from_connection` correctly sets `empty_space_back = 0`
    /// when adding an item to an empty belt.
    ///
    /// Regression test: Previously, adding to an empty belt would leave `empty_space_back`
    /// at its initial value (equal to belt length), violating the belt invariant.
    #[test]
    fn append_to_empty_belt_sets_back_space_to_zero() {
        // Create an empty belt
        let mut belt = belt_with_slots(5, ITEM_SIZE);

        // Initial state: empty belt has front = back = length
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());

        // Add item via input connection (uses append_stack_from_connection internally)
        let mut connection = OutputItemBuffer::new(10, 1, None);
        assert!(connection.accept_multistack(&MultiStack::new(1, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut connection as &mut dyn BeltSource), None),
        );

        // After adding one item at the back:
        // - front space = length - ITEM_SIZE (item must travel to front)
        // - back space = 0 (item is at the back entrance)
        assert_eq!(belt.item_count(), 1, "should have 1 item");
        assert_eq!(
            belt.empty_space_front(),
            belt.length() - ITEM_SIZE,
            "front space should be length - item_size"
        );
        assert_eq!(
            belt.empty_space_back(),
            0,
            "back space should be 0 after adding item to empty belt"
        );

        // Verify invariant: front + items + back = length
        let total = belt.empty_space_front() + ITEM_SIZE + belt.empty_space_back();
        assert_eq!(total, belt.length(), "belt invariant violated");

        #[cfg(feature = "sanity-check")]
        belt.sanity_check();
    }

    /// Tests that partial drain of a multi-item stack correctly updates `empty_space_back`.
    ///
    /// Regression test: Previously, when draining part of a stack with multiplicity > 1,
    /// the freed space wasn't being added to `empty_space_back`, causing invariant violations.
    #[test]
    fn partial_drain_updates_back_space() {
        // Create a belt with a multiplicity=2 stack at the front using with_state
        // Belt: 3 slots (384 length), item with mult=2 at front, 1 slot of back space
        let mut belt = Belt::with_state(
            slot_distance(3),                                        // length = 3 slots
            ITEM_SIZE,                                               // speed = 1 slot/tick
            0,         // empty_space_front = 0 (item at front)
            ITEM_SIZE, // empty_space_back = 1 slot
            vec![(MultiStack::with_multiplicity(1, 1, 2), None, 1)], // mult=2 item at front
        );

        // Verify initial state
        let back_before = belt.empty_space_back();
        let item_count_before = belt.item_count();
        assert_eq!(item_count_before, 2, "should have 2 items at front");
        assert_eq!(back_before, ITEM_SIZE, "should have 1 slot of back space");

        // Create an output that accepts only 1 item
        let mut output = InputItemBuffer::new(1, None);

        // Drain with allow_immediate (item at front, 0 ticks of movement)
        belt.run_with_endpoints(
            0, // No movement, just immediate drain
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );

        // Output should have received 1 item
        assert_eq!(output.buffered_item_count(), 1, "output should have 1 item");

        // Item count should have decreased
        let item_count_after = belt.item_count();
        assert_eq!(item_count_after, 1, "item count should decrease to 1");

        // Back space should have increased by ITEM_SIZE (the freed space)
        let back_after = belt.empty_space_back();
        assert_eq!(
            back_after,
            back_before + ITEM_SIZE,
            "back space should increase when partial drain frees space"
        );

        // Verify invariant holds: front + items + back = length
        let items_space = item_count_after as u32 * ITEM_SIZE;
        let total = belt.empty_space_front() + items_space + back_after;
        assert_eq!(
            total,
            belt.length(),
            "belt invariant violated after partial drain"
        );

        #[cfg(feature = "sanity-check")]
        belt.sanity_check();
    }

    // =========================================================================
    // Belt backup/stall tests
    // =========================================================================

    /// Test that a belt with no output connection accumulates items correctly.
    /// Items should back up and fill the belt from front to back.
    #[test]
    fn belt_backs_up_with_no_output() {
        // Create a 5-slot belt with speed = ITEM_SIZE (1 slot per tick)
        let mut belt = belt_with_slots(5, ITEM_SIZE);

        // Add first item
        assert!(belt.add_item(sample_stack(1)));

        // Run until item reaches front
        for _ in 0..5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Item should be at front (stalled, no output to drain to)
        assert_eq!(belt.empty_space_front, 0, "item should be at front");
        assert!(
            belt.peek_front_stack().is_some(),
            "should have item at front"
        );

        // Add more items - they should accumulate behind the first
        for i in 2..=4 {
            assert!(belt.add_item(sample_stack(i as u16)));
            // Run to advance the new item and compress gaps
            for _ in 0..5 {
                belt.run_with_endpoints(1, BeltEndpoints::disconnected());
            }
        }

        // Belt should have items backed up
        let positions: Vec<_> = belt.item_positions().collect();
        assert!(
            positions.len() >= 3,
            "belt should have multiple items backed up"
        );

        // Front item should remain at distance 0 (stalled)
        assert_eq!(
            positions[0].distance_from_front, 0,
            "front item should be at front"
        );

        belt.sanity_check();
    }

    /// Test that adding an item fails when the belt is completely full.
    #[test]
    fn belt_rejects_items_when_full() {
        // Create a 3-slot belt
        let mut belt = belt_with_slots(3, ITEM_SIZE);

        // Fill the belt
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));

        // Belt should now be full (empty_space_back < ITEM_SIZE)
        assert!(
            belt.empty_space_back < ITEM_SIZE,
            "belt should have no space at back"
        );

        // Try to add another item - should fail
        assert!(
            !belt.add_item(sample_stack(4)),
            "adding to full belt should fail"
        );

        // Item count should remain at 3
        assert_eq!(belt.item_count(), 3);

        belt.sanity_check();
    }

    /// Test that belt positions correctly reflect backed up items.
    /// When a belt has no output and items accumulate, positions should show:
    /// - Front item at distance 0
    /// - Subsequent items at increasing distances
    #[test]
    fn backed_up_belt_item_positions_are_correct() {
        // Create a belt that can hold 10 items
        let mut belt = belt_with_slots(10, ITEM_SIZE);

        // Add multiple items with spaces between them (different types so they don't merge)
        // Each add_item needs space at back, so we run to create space between items
        for i in 1..=5 {
            assert!(
                belt.add_item(sample_stack(i as u16)),
                "failed to add item {}",
                i
            );
            // Run one tick to create space at back for next item
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Run the belt until items reach the front (but can't exit)
        for _ in 0..15 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        let positions: Vec<_> = belt.item_positions().collect();

        // Should have multiple items (different types don't merge)
        assert_eq!(positions.len(), 5, "should have 5 distinct items");

        // First item should be at front
        assert_eq!(positions[0].distance_from_front, 0);
        assert_eq!(positions[0].item_type, 1);

        // Items should be in order by distance from front
        for window in positions.windows(2) {
            assert!(
                window[0].distance_from_front <= window[1].distance_from_front,
                "items should be ordered by distance from front"
            );
        }

        // Items should be adjacent (distance = 0 because they've backed up against each other)
        for (i, pos) in positions.iter().enumerate().skip(1) {
            // Distance between items should be exactly ITEM_SIZE (adjacent, no gaps)
            let prev_end =
                positions[i - 1].distance_from_front + positions[i - 1].multiplicity * ITEM_SIZE;
            assert_eq!(
                pos.distance_from_front, prev_end,
                "backed up items should be adjacent"
            );
        }
    }

    /// Test that a belt with an output connection that rejects items stalls correctly.
    #[test]
    fn belt_stalls_when_output_full() {
        // Create a belt with 5 slots
        let mut belt = belt_with_slots(5, ITEM_SIZE);

        // Add an item and run it to the front
        assert!(belt.add_item(sample_stack(1)));
        for _ in 0..5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }
        assert_eq!(belt.empty_space_front, 0, "item should be at front");

        // Create a full output buffer (capacity 0 remaining)
        let mut output = InputItemBuffer::new(1, None);
        // Fill the buffer by accepting a stack directly
        assert!(BeltSink::accept_stack(&mut output, &MultiStack::new(99, 1)));
        assert_eq!(output.buffered_item_count(), 1);

        // Run belt with full output - item should not transfer
        let transferred = belt.run_with_endpoints(
            1,
            BeltEndpoints::new(None, Some(&mut output as &mut dyn BeltSink)),
        );

        // Belt should be stalled (item still at front)
        assert_eq!(belt.empty_space_front, 0, "item should still be at front");
        assert_eq!(belt.item_count(), 1, "item should still be on belt");
        assert!(!transferred, "no items should have been transferred");

        // Output buffer should not have received the belt's item
        assert_eq!(output.buffered_item_count(), 1);

        belt.sanity_check();
    }

    /// Test that multiple items back up correctly when output is blocked.
    #[test]
    fn multiple_items_back_up_behind_stalled_front() {
        // Create a 10-slot belt
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        // OutputItemBuffer can only hold one item type, so use same type for all items
        // Pre-fill with 10 items of type 42
        let mut input = OutputItemBuffer::new(100, 1, None);
        assert!(input.accept_multistack(&MultiStack::with_multiplicity(42, 1, 10)));

        // Run belt with input but NO output - items will back up at front
        for _ in 0..50 {
            belt.run_with_endpoints(
                1,
                BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
            );
        }

        // Should have items backed up on the belt
        let item_count = belt.item_count();
        assert!(
            item_count >= 1,
            "should have items backed up, got {}",
            item_count
        );

        // Front should have an item at distance 0
        assert_eq!(belt.empty_space_front, 0, "should have item at front");

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(
            positions[0].distance_from_front, 0,
            "front item should be at distance 0"
        );
        assert_eq!(positions[0].item_type, 42, "should be item type 42");

        // The items will have merged into one entry with high multiplicity
        // Check that the total item count reflects backup
        let total_items: u32 = positions.iter().map(|p| p.multiplicity).sum();
        assert!(
            total_items >= 5,
            "should have at least 5 items backed up, got {}",
            total_items
        );

        // Since identical items merge, should have single entry with high multiplicity
        assert_eq!(
            belt.items.len(),
            1,
            "identical items should merge into single entry"
        );
        let front = belt.items.front().unwrap();
        assert_eq!(
            front.stack.multiplicity, item_count as u32,
            "multiplicity should equal total item count"
        );
        // Back space should be belt length minus occupied slots
        assert_eq!(
            belt.empty_space_back,
            belt.length - (item_count as u32 * ITEM_SIZE),
            "back space should be remaining unoccupied space"
        );

        belt.sanity_check();
    }

    /// Verify that sanity_check catches when multiplicity extends beyond belt length.
    ///
    /// This tests that the `cur_pos <= self.length` invariant is enforced.
    #[test]
    #[cfg(feature = "sanity-check")]
    #[should_panic(expected = "Belt item extends beyond belt length")]
    fn sanity_check_catches_multiplicity_overflow() {
        // Create an INVALID belt state where multiplicity extends beyond belt length.
        // Belt: 5 slots (640 length), empty_space_front=256 (2 slots)
        // Item at distance 256 with multiplicity 4 would span [256, 768) - exceeds belt!
        let belt = Belt::with_state(
            slot_distance(5), // 5 slots = 640
            ITEM_SIZE,
            slot_distance(2), // empty_space_front = 256
            0,                // empty_space_back = 0 (invalid!)
            vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)],
        );

        // This should panic because:
        // cur_pos = 256 + 4*128 = 768 > 640 = belt.length
        belt.sanity_check();
    }
}

// =============================================================================
// Belt Sleep Arrays (SoA storage for belt sleep/wake state)
// =============================================================================

/// SoA storage for belt sleep/wake state.
/// Indexed by BeltId.0 (dense indices within segment).
#[derive(Debug, Default, PartialEq)]
pub struct BeltSleepArrays {
    // === TOMBSTONE TRACKING ===
    /// Whether each slot is alive (not removed). Used for validity checks.
    is_alive: PackedBitmap,
    /// Generation counter per slot. Incremented on removal for ABA protection.
    generations: Vec<u32>,
    /// Number of dead (tombstoned) slots. Used to trigger compaction.
    dead_count: usize,
    /// Free list of reusable slot indices (from removed belts).
    free_list: Vec<u32>,

    // === HOT PATH ===
    /// Scheduled wake tick - checked during drain_due_belts.
    /// Uses `TICK_NEVER` to indicate no wake is scheduled.
    wake_at_tick: Vec<Ticks>,

    // === WARM PATH ===
    /// Last computed tick - for lazy observation
    last_computed_tick: Vec<Ticks>,
}

impl BeltSleepArrays {
    /// Creates a new empty belt sleep arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of belts tracked.
    pub fn len(&self) -> usize {
        self.wake_at_tick.len()
    }

    /// Returns true if there are no belts.
    pub fn is_empty(&self) -> bool {
        self.wake_at_tick.is_empty()
    }

    /// Adds a belt's sleep state (scheduled for tick 1).
    ///
    /// Note: Unlike FactoryArrays/RouterArrays, this doesn't do slot reuse
    /// because Belt storage is managed separately in Segment::belts.
    pub fn add(&mut self) {
        let idx = self.wake_at_tick.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(1); // Schedule for tick 1
        self.last_computed_tick.push(0);
    }

    /// Adds a belt with initial state (for deserialization).
    pub fn add_with_state(&mut self, wake_at_tick: Ticks, last_computed_tick: Ticks) {
        let idx = self.wake_at_tick.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.wake_at_tick.push(wake_at_tick);
        self.last_computed_tick.push(last_computed_tick);
    }

    // === Tombstone Methods ===
    // Note: is_valid(), dead_count(), alive_count() provided by TombstonedArrays trait
    // Note: wake(), clear_scheduled_wake(), get_wake_at_tick(), drain_due() provided by WakeableArrays trait

    /// Removes a belt, marking it as a tombstone.
    ///
    /// Returns `true` if the belt was removed, `false` if the ID was invalid.
    /// Note: The actual Belt in Segment::belts must also be handled separately.
    ///
    /// This method also clears the wake schedule, unlike the generic `mark_removed()`.
    pub fn remove(&mut self, id: BeltId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.wake_at_tick[idx] = TICK_NEVER;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns the generation for a belt slot by index.
    ///
    /// Used for constructing valid BeltIds when iterating.
    #[inline]
    pub fn generation(&self, idx: usize) -> u32 {
        self.generations.get(idx).copied().unwrap_or(0)
    }

    /// Returns the last computed tick for a belt.
    #[inline]
    pub fn last_computed_tick(&self, id: BeltId) -> Ticks {
        self.last_computed_tick.get(id.idx()).copied().unwrap_or(0)
    }

    /// Marks a belt as computed at the given tick.
    #[inline]
    pub fn mark_computed(&mut self, id: BeltId, tick: Ticks) {
        if let Some(slot) = self.last_computed_tick.get_mut(id.idx()) {
            *slot = tick;
        }
    }

    // ========================================================================
    // Batch Classification and Execution
    // ========================================================================

    /// Classify a set of belts for batch execution.
    ///
    /// Returns grouped belt IDs by their execution state. Classifies belts that
    /// have a timed wake due (wake_at_tick <= current_tick).
    ///
    /// # Arguments
    /// * `belt_ids` - Belt IDs to classify
    /// * `belts` - Belt data for state inspection
    /// * `current_tick` - Current simulation tick (for timed wake check)
    /// * `has_input_fn` - Returns true if belt has an input source (edge or router)
    /// * `has_output_fn` - Returns true if belt has an output sink (edge or router)
    /// * `is_batchable_fn` - Returns true if belt can be batched (not in SCC, no conflicts)
    pub fn classify_batch(
        &self,
        belt_ids: &[BeltId],
        belts: &[Belt],
        _current_tick: Ticks,
        has_input_fn: impl Fn(BeltId) -> bool,
        has_output_fn: impl Fn(BeltId) -> bool,
        is_batchable_fn: impl Fn(BeltId) -> bool,
    ) -> BeltClassificationResult {
        let mut result = BeltClassificationResult::default();

        for &bid in belt_ids {
            // Note: Caller is responsible for pre-filtering to due belts.
            // drain_due_belts already cleared wake_at_tick for due belts (one-shot semantics).

            let belt = match belts.get(bid.idx()) {
                Some(b) => b,
                None => continue,
            };

            // Batch-level policy gate (router contention, SCC, conflicts)
            if !is_batchable_fn(bid) {
                result.scalar.push(bid);
                continue;
            }

            let has_input = has_input_fn(bid);
            let has_output = has_output_fn(bid);

            match belt.classify(has_input, has_output) {
                BeltBatchClassification::EmptyNoInput => result.empty_no_input.push(bid),
                BeltBatchClassification::EmptyWithInput => result.empty_with_input.push(bid),
                BeltBatchClassification::CanAdvanceInternal => result.can_advance.push(bid),
                BeltBatchClassification::NeedsEndpointRun => result.needs_endpoint_run.push(bid),
                BeltBatchClassification::NeedsOutputDrain => result.needs_output.push(bid),
                BeltBatchClassification::StalledNoOutput => result.stalled.push(bid),
                BeltBatchClassification::NeedsScalar => result.scalar.push(bid),
            }
        }

        result
    }

    /// Classify a single belt for batch execution.
    ///
    /// # Arguments
    /// * `belt` - Belt data for state inspection
    /// * `has_input` - Whether belt has an input source
    /// * `has_output` - Whether belt has an output sink
    /// * `is_batchable` - Whether belt can be batched
    pub fn classify_single(
        &self,
        belt: &Belt,
        has_input: bool,
        has_output: bool,
        is_batchable: bool,
    ) -> BeltBatchClassification {
        if !is_batchable {
            return BeltBatchClassification::NeedsScalar;
        }
        belt.classify(has_input, has_output)
    }

    /// Apply batch results from belt advancement.
    ///
    /// Updates sleep state for all belts based on their advance results.
    /// Note: wake_at_tick in BeltAdvanceResult is now an absolute tick, not relative.
    pub fn apply_advance_results(
        &mut self,
        results: &[(BeltId, BeltAdvanceResult)],
        current_tick: Ticks,
    ) {
        for &(bid, ref result) in results {
            // Clear the one-shot wake that was just processed
            self.clear_scheduled_wake(bid);

            // Schedule the next wake if provided
            if result.wake_at_tick != TICK_NEVER {
                self.wake(bid, result.wake_at_tick);
            }

            self.mark_computed(bid, current_tick);
        }
    }

    /// Batch set multiple belts to sleeping state.
    ///
    /// Used for empty belts with no input or stalled belts.
    pub fn set_sleeping_batch(&mut self, belt_ids: &[BeltId], current_tick: Ticks) {
        for &bid in belt_ids {
            self.clear_scheduled_wake(bid);
            self.mark_computed(bid, current_tick);
        }
    }

    /// Clear scheduled wake for a batch of belts.
    ///
    /// Used for belts that should skip execution entirely.
    pub fn clear_wake_batch(&mut self, belt_ids: &[BeltId]) {
        for &bid in belt_ids {
            self.clear_scheduled_wake(bid);
        }
    }

    // ========================================================================
    // Slice Accessors for SIMD
    // ========================================================================

    /// Returns slice of wake_at_tick values for potential SIMD operations.
    pub fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    /// Returns mutable slice of wake_at_tick values for potential SIMD operations.
    pub fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }

    /// Returns slice of last_computed_tick values for potential SIMD operations.
    pub fn last_computed_tick_slice(&self) -> &[Ticks] {
        &self.last_computed_tick
    }

    /// Returns mutable slice of last_computed_tick values for potential SIMD operations.
    pub fn last_computed_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.last_computed_tick
    }
}

// =============================================================================
// TombstonedArrays + WakeableArrays Trait Implementations
// =============================================================================

impl TombstonedArrays for BeltSleepArrays {
    type Id = BeltId;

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

impl WakeableArrays for BeltSleepArrays {
    #[inline]
    fn wake_at_tick_slice(&self) -> &[Ticks] {
        &self.wake_at_tick
    }

    #[inline]
    fn wake_at_tick_slice_mut(&mut self) -> &mut [Ticks] {
        &mut self.wake_at_tick
    }
}

// =============================================================================
// Belt Classification Tests
// =============================================================================

#[cfg(test)]
mod classification_tests {
    use super::*;
    use crate::utils::WakeableArrays;

    /// Helper to create a belt with a certain number of slots.
    fn belt_with_slots(slots: u32, speed: u32) -> Belt {
        Belt::new(slots * ITEM_SIZE, speed)
    }

    #[test]
    fn basic_state_empty() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        assert_eq!(belt.basic_state(), BeltBasicState::Empty);
    }

    #[test]
    fn basic_state_has_items_not_at_front() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Item is at back, not at front yet
        assert_eq!(belt.basic_state(), BeltBasicState::HasItems);
    }

    #[test]
    fn basic_state_item_at_front() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance until item reaches front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }
        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
    }

    #[test]
    fn advance_internal_moves_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        let initial_front = belt.empty_space_front();
        let current_tick = 100;

        let result = belt.advance_internal(1, current_tick);

        // Item should have moved forward
        assert!(belt.empty_space_front() < initial_front);
        // Result should have a scheduled wake (item not at front yet)
        assert!(result.wake_at_tick != TICK_NEVER);
    }

    #[test]
    fn advance_internal_item_reaches_front() {
        let mut belt = belt_with_slots(3, ITEM_SIZE); // Short belt
        assert!(belt.add_item(Stack::new(1, 1)));
        let current_tick = 100;

        // Advance enough ticks for item to reach front
        let ticks_needed = (belt.empty_space_front() / ITEM_SIZE) as u64 + 1;
        let result = belt.advance_internal(ticks_needed, current_tick);

        // Item should be at front
        assert_eq!(belt.empty_space_front(), 0);
        assert!(result.item_newly_at_front);
    }

    #[test]
    fn classify_single_all_variants() {
        // Test all classification variants with parameterized test cases.
        // Each case specifies: belt state, inputs, outputs, batchable, expected result.

        #[derive(Debug, Clone, Copy)]
        enum BeltState {
            Empty,
            ItemNotAtFront,
            ItemAtFront,
        }

        struct TestCase {
            state: BeltState,
            has_input: bool,
            has_output: bool,
            batchable: bool,
            expected: BeltBatchClassification,
        }

        let test_cases = [
            TestCase {
                state: BeltState::Empty,
                has_input: false,
                has_output: false,
                batchable: true,
                expected: BeltBatchClassification::EmptyNoInput,
            },
            TestCase {
                state: BeltState::Empty,
                has_input: true,
                has_output: false,
                batchable: true,
                expected: BeltBatchClassification::EmptyWithInput,
            },
            TestCase {
                state: BeltState::ItemNotAtFront,
                has_input: false,
                has_output: false,
                batchable: true,
                expected: BeltBatchClassification::CanAdvanceInternal,
            },
            TestCase {
                state: BeltState::ItemNotAtFront,
                has_input: false,
                has_output: true,
                batchable: true,
                expected: BeltBatchClassification::NeedsEndpointRun,
            },
            TestCase {
                state: BeltState::ItemAtFront,
                has_input: false,
                has_output: true,
                batchable: true,
                expected: BeltBatchClassification::NeedsOutputDrain,
            },
            TestCase {
                state: BeltState::ItemAtFront,
                has_input: false,
                has_output: false,
                batchable: true,
                expected: BeltBatchClassification::StalledNoOutput,
            },
            TestCase {
                state: BeltState::Empty,
                has_input: false,
                has_output: false,
                batchable: false,
                expected: BeltBatchClassification::NeedsScalar,
            },
        ];

        let arrays = BeltSleepArrays::new();

        for (idx, case) in test_cases.iter().enumerate() {
            let belt = match case.state {
                BeltState::Empty => belt_with_slots(10, ITEM_SIZE),
                BeltState::ItemNotAtFront => {
                    let mut b = belt_with_slots(10, ITEM_SIZE);
                    assert!(b.add_item(Stack::new(1, 1)));
                    b
                }
                BeltState::ItemAtFront => {
                    let mut b = belt_with_slots(3, ITEM_SIZE);
                    assert!(b.add_item(Stack::new(1, 1)));
                    while b.empty_space_front() > 0 {
                        b.advance_without_connections(ITEM_SIZE);
                    }
                    b
                }
            };

            let class =
                arrays.classify_single(&belt, case.has_input, case.has_output, case.batchable);
            assert_eq!(
                class,
                case.expected,
                "Case {}: state={:?}, has_input={}, has_output={}, batchable={} -> expected {:?}, got {:?}",
                idx,
                case.state,
                case.has_input,
                case.has_output,
                case.batchable,
                case.expected,
                class
            );
        }
    }

    #[test]
    fn classify_batch_groups_by_state() {
        let mut belts = vec![
            belt_with_slots(10, ITEM_SIZE), // Empty, no input -> empty_no_input
            belt_with_slots(10, ITEM_SIZE), // Empty, has input -> empty_with_input
            belt_with_slots(10, ITEM_SIZE), // Has items, no endpoints -> can_advance
        ];
        assert!(belts[2].add_item(Stack::new(1, 1)));

        let mut arrays = BeltSleepArrays::new();
        arrays.add(); // Belt 0 - wake_at_tick = 1
        arrays.add(); // Belt 1 - wake_at_tick = 1
        arrays.add(); // Belt 2 - wake_at_tick = 1

        let belt_ids = vec![BeltId::new(0, 0), BeltId::new(1, 0), BeltId::new(2, 0)];
        // Use current_tick = 1 so belts are due (wake_at_tick <= current_tick)
        let result = arrays.classify_batch(
            &belt_ids,
            &belts,
            1,                    // current_tick = 1, belts scheduled at tick 1 are due
            |bid| bid.idx() == 1, // Belt 1 has input
            |_| false,            // No outputs
            |_| true,             // All batchable
        );

        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0, 0));
        assert_eq!(result.empty_with_input.len(), 1);
        assert_eq!(result.empty_with_input[0], BeltId::new(1, 0));
        assert_eq!(result.can_advance.len(), 1);
        assert_eq!(result.can_advance[0], BeltId::new(2, 0));
    }

    #[test]
    fn classify_batch_classifies_all_provided_belts() {
        // classify_batch now assumes the caller has pre-filtered to due belts.
        // It classifies ALL provided belts regardless of wake status.
        let belts = vec![belt_with_slots(10, ITEM_SIZE)];
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.clear_scheduled_wake(BeltId::new(0, 0)); // Belt is sleeping

        let belt_ids = vec![BeltId::new(0, 0)];
        // Even though belt has no wake scheduled, it will be classified
        // (caller is responsible for pre-filtering via drain_due_belts)
        let result = arrays.classify_batch(&belt_ids, &belts, 0, |_| false, |_| false, |_| true);

        // Belt is empty with no input, so classified as empty_no_input
        assert_eq!(result.empty_no_input.len(), 1);
        assert_eq!(result.empty_no_input[0], BeltId::new(0, 0));
        assert!(result.sleeping.is_empty());
    }

    #[test]
    fn drain_due_belts_returns_only_due_belts() {
        // The wake filtering now happens in drain_due_belts, not classify_batch.
        // This test verifies drain_due_belts correctly filters by wake_at_tick.
        let mut arrays = BeltSleepArrays::new();
        arrays.add(); // Belt 0: wake_at_tick = 1
        arrays.add(); // Belt 1: wake_at_tick = 1
        arrays.clear_scheduled_wake(BeltId::new(0, 0)); // Clear belt 0's wake
        arrays.wake(BeltId::new(0, 0), 10); // Schedule belt 0 for tick 10

        // At tick 5, only belt 1 is due (belt 0 is at tick 10)
        let due = arrays.drain_due(5);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1, 0));

        // Belt 1's wake is now cleared (one-shot), reschedule it for tick 15
        arrays.wake(BeltId::new(1, 0), 15);

        // At tick 10, belt 0 is due
        let due = arrays.drain_due(10);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(0, 0));

        // At tick 15, belt 1 is due
        let due = arrays.drain_due(15);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0], BeltId::new(1, 0));
    }

    #[test]
    fn apply_advance_results_updates_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.add();

        let results = vec![
            (
                BeltId::new(0, 0),
                BeltAdvanceResult {
                    wake_at_tick: 15, // Now absolute tick
                    item_newly_at_front: false,
                    space_newly_at_back: false,
                },
            ),
            (
                BeltId::new(1, 0),
                BeltAdvanceResult {
                    wake_at_tick: TICK_NEVER,
                    item_newly_at_front: true,
                    space_newly_at_back: false,
                },
            ),
        ];

        arrays.apply_advance_results(&results, 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0, 0)), 15);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 10);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1, 0)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 10);
    }

    #[test]
    fn set_sleeping_batch_clears_wake_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.add();
        arrays.wake(BeltId::new(0, 0), 100);
        arrays.wake(BeltId::new(1, 0), 200);

        arrays.set_sleeping_batch(&[BeltId::new(0, 0), BeltId::new(1, 0)], 50);

        assert_eq!(arrays.get_wake_at_tick(BeltId::new(0, 0)), TICK_NEVER);
        assert_eq!(arrays.get_wake_at_tick(BeltId::new(1, 0)), TICK_NEVER);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 50);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 50);
    }

    // =========================================================================
    // Compaction Tests
    // =========================================================================

    #[test]
    fn needs_compaction_empty_belt() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_single_item() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Single item has no next_item_dist (None), so no compaction needed
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_items_with_gaps() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance to create gap
        belt.advance_without_connections(ITEM_SIZE * 2);
        // Add second item at back (now there's a gap between them)
        assert!(belt.add_item(Stack::new(1, 1)));

        // There's a gap between items, so compaction is needed
        assert!(belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_adjacent_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance by one item slot to make room for another
        belt.advance_without_connections(ITEM_SIZE);
        // Add second item immediately behind (adjacent, no gap)
        assert!(belt.add_item(Stack::new(2, 1))); // Different type so they don't merge

        // Adjacent items have next_item_dist = 0, so no compaction needed
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn classify_item_at_front_with_gaps_continues_running() {
        // Belt with gaps should classify as CanAdvanceInternal, not StalledNoOutput
        let mut belt = belt_with_slots(5, ITEM_SIZE);

        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance so it reaches front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }
        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);

        // Add second item with a gap behind the first
        assert!(belt.add_item(Stack::new(1, 1)));

        // Now we have gaps that need compacting
        assert!(belt.needs_compaction());

        // With no output but gaps exist, should classify as CanAdvanceInternal
        let classification = belt.classify(false, false);
        assert_eq!(classification, BeltBatchClassification::CanAdvanceInternal);
    }

    #[test]
    fn classify_item_at_front_fully_compacted_stalls() {
        // Belt that's fully compacted should stall when no output
        let mut belt = belt_with_slots(3, ITEM_SIZE);

        // Add single item and advance to front
        assert!(belt.add_item(Stack::new(1, 1)));
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }

        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
        assert!(!belt.needs_compaction()); // Single item, no gaps

        // With no output and no gaps, should stall
        let classification = belt.classify(false, false);
        assert_eq!(classification, BeltBatchClassification::StalledNoOutput);
    }

    #[test]
    fn belt_compacts_items_before_stalling() {
        // Simulate a belt with gaps that should run until compacted, then stall
        let mut belt = belt_with_slots(6, ITEM_SIZE);

        // Create a belt like: x _ x _ x _ (items with gaps)
        // Add first item, advance, add second, advance, add third
        assert!(belt.add_item(Stack::new(1, 1)));
        belt.advance_without_connections(ITEM_SIZE * 2); // gap of ITEM_SIZE
        assert!(belt.add_item(Stack::new(1, 1)));
        belt.advance_without_connections(ITEM_SIZE * 2); // gap of ITEM_SIZE
        assert!(belt.add_item(Stack::new(1, 1)));

        // Advance until first item at front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }

        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
        assert!(belt.needs_compaction()); // Gaps exist

        // Keep running until fully compacted
        let mut ticks = 0;
        while belt.needs_compaction() && ticks < 100 {
            belt.advance_without_connections(ITEM_SIZE);
            ticks += 1;
        }

        // Should be fully compacted now (no gaps between items)
        assert!(!belt.needs_compaction());
        // Now should classify as stalled (no output, fully compacted)
        assert_eq!(
            belt.classify(false, false),
            BeltBatchClassification::StalledNoOutput
        );
    }

}

#[cfg(test)]
mod extend_shrink_tests {
    use super::*;
    use crate::logistics::OutputItemBuffer;

    fn belt_with_slots(slots: u32, speed: u32) -> Belt {
        Belt::new(slots * ITEM_SIZE, speed)
    }

    fn run_distance(belt: &mut Belt, distance: u32) {
        let ticks = if distance == 0 {
            0
        } else {
            Ticks::from(distance.div_ceil(belt.speed()))
        };
        if ticks > 0 {
            belt.run_with_endpoints(ticks, BeltEndpoints::disconnected());
        }
    }

    // =========================================================================
    // Extend / Shrink Tests
    // =========================================================================

    #[test]
    fn extend_back_increases_length_and_empty_space() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        assert_eq!(belt.length(), ITEM_SIZE * 4);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE * 4);

        belt.extend_back(ITEM_SIZE * 2);
        assert_eq!(belt.length(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 6); // empty belt: both equal length
    }

    #[test]
    fn extend_front_increases_length_and_empty_space() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        belt.extend_front(ITEM_SIZE * 2);
        assert_eq!(belt.length(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE * 6);
    }

    #[test]
    fn extend_back_with_items() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Item at back: empty_space_front=3*ITEM_SIZE, empty_space_back=0
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 3);
        assert_eq!(belt.empty_space_back(), 0);

        belt.extend_back(ITEM_SIZE * 2);
        assert_eq!(belt.length(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE * 2);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 3); // unchanged
    }

    #[test]
    fn extend_front_with_items() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Move item to front
        run_distance(&mut belt, ITEM_SIZE * 3);
        assert_eq!(belt.empty_space_front(), 0);

        belt.extend_front(ITEM_SIZE * 2);
        assert_eq!(belt.length(), ITEM_SIZE * 6);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 2);
    }

    #[test]
    fn shrink_back_only_empty_space() {
        let mut belt = belt_with_slots(6, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        // empty_space_back = 0 initially after add, but belt is 6 slots with 1 item at back
        // Actually: add_item puts item at back, so empty_space_front=5*ITEM_SIZE, empty_space_back=0

        // Let's use a belt with items at front and space at back
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            0,              // empty_space_front
            ITEM_SIZE * 3,  // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 3), None, 1)],
        );

        let displaced = belt.shrink_from_back(ITEM_SIZE * 2);
        assert!(displaced.is_empty());
        assert_eq!(belt.length(), ITEM_SIZE * 4);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE);
    }

    #[test]
    fn shrink_front_only_empty_space() {
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            ITEM_SIZE * 3,  // empty_space_front
            0,              // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 3), None, 1)],
        );

        let displaced = belt.shrink_from_front(ITEM_SIZE * 2);
        assert!(displaced.is_empty());
        assert_eq!(belt.length(), ITEM_SIZE * 4);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE);
    }

    #[test]
    fn shrink_back_displaces_single_item() {
        // Belt: [_ _ _ x] (1 item at back, 3 slots empty in front)
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));

        let displaced = belt.shrink_from_back(ITEM_SIZE);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), ITEM_SIZE * 3);
        assert!(belt.is_empty());
    }

    #[test]
    fn shrink_front_displaces_single_item() {
        // Belt: [x _ _ _] (1 item at front)
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        assert!(belt.add_item(Stack::new(1, 1)));
        run_distance(&mut belt, ITEM_SIZE * 3);
        assert_eq!(belt.empty_space_front(), 0);

        let displaced = belt.shrink_from_front(ITEM_SIZE);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), ITEM_SIZE * 3);
        assert!(belt.is_empty());
    }

    #[test]
    fn shrink_back_fractional_into_multistack() {
        // Belt: [_ _ x x x x] (4-multiplicity item, 2 slots empty at front)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            ITEM_SIZE * 2,  // empty_space_front
            0,              // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 4), None, 1)],
        );

        // Shrink by 64 (half an item slot) - should displace 1 item
        let displaced = belt.shrink_from_back(ITEM_SIZE / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), ITEM_SIZE * 6 - ITEM_SIZE / 2);
        assert_eq!(belt.item_count(), 3); // 3 stacks remain (was 4, removed 1)
        // 3 items remain, overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        assert_eq!(belt.empty_space_back(), ITEM_SIZE / 2);
    }

    #[test]
    fn shrink_back_exactly_one_item_size() {
        // Belt: [_ _ x x] (2-multiplicity item)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 4,
            ITEM_SIZE,
            ITEM_SIZE * 2,
            0,
            vec![(MultiStack::with_multiplicity(1, 1, 2), None, 1)],
        );

        let displaced = belt.shrink_from_back(ITEM_SIZE);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), ITEM_SIZE * 3);
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_back_through_multiple_items() {
        // Belt: [_ x _ x] (2 items with gap between them)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 4,
            ITEM_SIZE,
            ITEM_SIZE,     // 1 slot front
            0,             // 0 back
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE), 1), // first item, gap of ITEM_SIZE
                (MultiStack::new(2, 1), None, 1),            // second item at back
            ],
        );

        // Shrink by 2*ITEM_SIZE: removes back item + gap
        let displaced = belt.shrink_from_back(ITEM_SIZE * 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 2);
        assert_eq!(belt.length(), ITEM_SIZE * 2);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE);
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_front_through_gap() {
        // Belt: [x _ x] (2 items with gap)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 3,
            ITEM_SIZE,
            0,             // 0 front
            0,             // 0 back
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE), 1), // front item, gap
                (MultiStack::new(2, 1), None, 1),            // back item
            ],
        );

        // Shrink by 2*ITEM_SIZE from front: removes front item + gap
        let displaced = belt.shrink_from_front(ITEM_SIZE * 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(belt.length(), ITEM_SIZE);
        assert_eq!(belt.empty_space_front(), 0);
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_front_partial_gap_becomes_empty_space() {
        // Belt: [x _ _ x] (2 items with 2-slot gap)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 4,
            ITEM_SIZE,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE * 2), 1),
                (MultiStack::new(2, 1), None, 1),
            ],
        );

        // Shrink by ITEM_SIZE + ITEM_SIZE/2: removes front item + half the gap
        let displaced = belt.shrink_from_front(ITEM_SIZE + ITEM_SIZE / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(belt.length(), ITEM_SIZE * 4 - ITEM_SIZE - ITEM_SIZE / 2);
        // Consumed: item(128) + 64 of gap. Remaining gap = 256 - 64 = 192
        assert_eq!(belt.empty_space_front(), ITEM_SIZE * 2 - ITEM_SIZE / 2);
    }

    #[test]
    fn shrink_back_empties_belt() {
        // Belt: [_ x] (1 item at back, 1 slot empty at front)
        let mut belt = Belt::with_state(
            ITEM_SIZE * 2,
            ITEM_SIZE,
            ITEM_SIZE, // 1 slot front
            0,         // 0 back
            vec![(MultiStack::new(1, 1), None, 1)],
        );

        // Shrink by ITEM_SIZE: removes the item entirely
        let displaced = belt.shrink_from_back(ITEM_SIZE);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), ITEM_SIZE);
        assert_eq!(belt.empty_space_front(), ITEM_SIZE);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE);
    }

    #[test]
    #[should_panic(expected = "Cannot shrink belt")]
    fn shrink_back_panics_on_full_length() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        belt.shrink_from_back(ITEM_SIZE * 4);
    }

    #[test]
    #[should_panic(expected = "Cannot shrink belt")]
    fn shrink_front_panics_on_full_length() {
        let mut belt = belt_with_slots(4, ITEM_SIZE);
        belt.shrink_from_front(ITEM_SIZE * 4);
    }

    // =========================================================================
    // group_size consistency after shrink
    // =========================================================================

    /// Shrinking from the back should leave group_size valid so that
    /// subsequent append_stack_from_connection doesn't underflow.
    #[test]
    fn shrink_back_preserves_group_size_for_append() {
        // Build a group of 3 contiguous BeltItems at the front: [A B C _ _ _]
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 3,
            vec![
                (MultiStack::new(1, 1), Some(0), 3), // A, gap=0 to B
                (MultiStack::new(1, 1), Some(0), 3), // B, gap=0 to C
                (MultiStack::new(1, 1), None, 3),    // C, last in group
            ],
        );

        // Shrink from back removes only empty space
        belt.shrink_from_back(ITEM_SIZE * 2);
        assert_eq!(belt.length(), ITEM_SIZE * 4);
        assert_eq!(belt.empty_space_back(), ITEM_SIZE);
        belt.sanity_check();

        // Now add an item via the connection path — this reads tail group_size
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    /// Shrink from back that pops items from a group should update group_size
    /// so subsequent appends don't underflow.
    #[test]
    fn shrink_back_through_group_preserves_group_size() {
        // Group of 4 BeltItems: [A B C D _ _]
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 2,
            vec![
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), None, 4),
            ],
        );

        // Shrink removes 2 empty + 1 item from back
        let displaced = belt.shrink_from_back(ITEM_SIZE * 3);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.item_count(), 3);
        belt.sanity_check();

        // Append should not panic — reads tail group_size
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    /// Shrink from front that pops items should update group_size correctly.
    #[test]
    fn shrink_front_through_group_preserves_group_size() {
        // Group of 4 BeltItems at front: [A B C D _ _]
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 2,
            vec![
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), Some(0), 4),
                (MultiStack::new(1, 1), None, 4),
            ],
        );

        // Shrink removes 1 item from front
        let displaced = belt.shrink_from_front(ITEM_SIZE);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.item_count(), 3);
        belt.sanity_check();

        // Append via connection should work
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    // =========================================================================
    // div_ceil full-removal edge cases
    // =========================================================================

    /// When remaining < ITEM_SIZE but the item has multiplicity 1, div_ceil
    /// removes the entire item. The predecessor's gap must be consumed.
    #[test]
    fn shrink_back_div_ceil_removes_entire_single_item() {
        // Belt: [A gap=ITEM_SIZE B] with no empty space
        let mut belt = Belt::with_state(
            ITEM_SIZE * 3,
            ITEM_SIZE,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE), 1),
                (MultiStack::new(2, 1), None, 1),
            ],
        );

        // Shrink by half an item from back: remaining = ITEM_SIZE/2,
        // div_ceil(ITEM_SIZE/2, ITEM_SIZE) = 1 = multiplicity → full removal
        let displaced = belt.shrink_from_back(ITEM_SIZE / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 2);

        // Overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        // Plus predecessor's gap (ITEM_SIZE) should also become empty_space_back
        assert_eq!(
            belt.empty_space_back(),
            ITEM_SIZE / 2 + ITEM_SIZE,
            "overhang + predecessor gap should be empty_space_back"
        );
        assert_eq!(belt.length(), ITEM_SIZE * 3 - ITEM_SIZE / 2);
        assert_eq!(belt.item_count(), 1); // Only A remains
        belt.sanity_check();
    }

    /// Front-side mirror: div_ceil removes entire single item, successor gap consumed.
    #[test]
    fn shrink_front_div_ceil_removes_entire_single_item() {
        // Belt: [A gap=ITEM_SIZE B] with no empty space
        let mut belt = Belt::with_state(
            ITEM_SIZE * 3,
            ITEM_SIZE,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE), 1),
                (MultiStack::new(2, 1), None, 1),
            ],
        );

        // Shrink by half an item from front
        let displaced = belt.shrink_from_front(ITEM_SIZE / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);

        // Overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        // Plus successor's gap (ITEM_SIZE) should also become empty_space_front
        assert_eq!(
            belt.empty_space_front(),
            ITEM_SIZE / 2 + ITEM_SIZE,
            "overhang + successor gap should be empty_space_front"
        );
        assert_eq!(belt.length(), ITEM_SIZE * 3 - ITEM_SIZE / 2);
        assert_eq!(belt.item_count(), 1); // Only B remains
        belt.sanity_check();
    }

    /// div_ceil removes entire item and belt becomes empty.
    #[test]
    fn shrink_back_div_ceil_empties_belt() {
        // Belt: [_ A] — one item at back, 1 slot front
        let mut belt = Belt::with_state(
            ITEM_SIZE * 2,
            ITEM_SIZE,
            ITEM_SIZE,
            0,
            vec![(MultiStack::new(1, 1), None, 1)],
        );

        // Shrink by 1 unit: remaining=1, div_ceil(1,128)=1=multiplicity → full removal
        let displaced = belt.shrink_from_back(1);
        assert_eq!(displaced.len(), 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), ITEM_SIZE * 2 - 1);
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());
        belt.sanity_check();
    }

    /// Shrink from back through a group where BeltItems have multiplicity > 1.
    /// Verifies group_size is consistent for subsequent append.
    #[test]
    fn shrink_back_multistack_group_preserves_group_size() {
        // Group of 3 BeltItems, each with multiplicity 2: [AA BB CC]
        // Total occupied space: 3 * 2 * ITEM_SIZE = 6 * ITEM_SIZE
        let mut belt = Belt::with_state(
            ITEM_SIZE * 8,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 2,
            vec![
                (MultiStack::with_multiplicity(1, 1, 2), Some(0), 3),
                (MultiStack::with_multiplicity(1, 1, 2), Some(0), 3),
                (MultiStack::with_multiplicity(1, 1, 2), None, 3),
            ],
        );

        // Shrink removes 2 empty + 2 items (one full BeltItem with mult=2)
        let displaced = belt.shrink_from_back(ITEM_SIZE * 4);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 2);
        assert_eq!(belt.item_count(), 4); // 2 BeltItems * 2 multiplicity each
        belt.sanity_check();

        // Append via connection — reads tail group_size, must not underflow
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    /// Shrink from front through a group where BeltItems have multiplicity > 1.
    #[test]
    fn shrink_front_multistack_group_preserves_group_size() {
        // Group of 3 BeltItems, each with multiplicity 2: [AA BB CC _ _]
        let mut belt = Belt::with_state(
            ITEM_SIZE * 8,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 2,
            vec![
                (MultiStack::with_multiplicity(1, 1, 2), Some(0), 3),
                (MultiStack::with_multiplicity(1, 1, 2), Some(0), 3),
                (MultiStack::with_multiplicity(1, 1, 2), None, 3),
            ],
        );

        // Shrink removes front BeltItem (2 stacks)
        let displaced = belt.shrink_from_front(ITEM_SIZE * 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 2);
        assert_eq!(belt.item_count(), 4);
        belt.sanity_check();

        // Append via connection
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    /// Partial cut into a high-multiplicity BeltItem within a group, then append.
    /// The survivor gets group_size=1 (new group), must not corrupt subsequent ops.
    #[test]
    fn shrink_back_partial_multistack_in_group_then_append() {
        // Group of 2 BeltItems: [A(m=1) B(m=3)] — 4 total stacks
        let mut belt = Belt::with_state(
            ITEM_SIZE * 6,
            ITEM_SIZE,
            0,
            ITEM_SIZE * 2,
            vec![
                (MultiStack::new(1, 1), Some(0), 2),
                (MultiStack::with_multiplicity(2, 1, 3), None, 2),
            ],
        );

        // Shrink removes 2 empty + half an item: cuts into B, removes 1 stack
        let displaced = belt.shrink_from_back(ITEM_SIZE * 2 + ITEM_SIZE / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 2);
        assert_eq!(displaced[0].multiplicity, 1);
        // Surviving B has multiplicity 2, in its own group (group_size=1)
        assert_eq!(belt.item_count(), 3); // A(1) + B(2)
        belt.sanity_check();

        // Append should work — tail is the survivor with group_size=1
        let mut input = OutputItemBuffer::new(10, 1, None);
        assert!(input.accept_multistack(&MultiStack::new(99, 1)));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(Some(&mut input as &mut dyn BeltSource), None),
        );
        belt.sanity_check();
    }

    /// div_ceil removes entire item from front and belt becomes empty.
    #[test]
    fn shrink_front_div_ceil_empties_belt() {
        // Belt: [A _] — one item at front, 1 slot back
        let mut belt = Belt::with_state(
            ITEM_SIZE * 2,
            ITEM_SIZE,
            0,
            ITEM_SIZE,
            vec![(MultiStack::new(1, 1), None, 1)],
        );

        // Shrink by 1 unit from front
        let displaced = belt.shrink_from_front(1);
        assert_eq!(displaced.len(), 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), ITEM_SIZE * 2 - 1);
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());
        belt.sanity_check();
    }
}
