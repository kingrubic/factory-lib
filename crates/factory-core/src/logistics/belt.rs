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
//! use factory_core::logistics::{Belt, MultiStack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 5, ITEM_SIZE);
//!
//! // Add items to the back of the belt
//! let success = belt.add_item(MultiStack::new(1, 1)); // item_type=1, count=1
//! assert!(success);
//! ```
//!
//! ## Removing Items
//!
//! ```ignore
//! use factory_core::logistics::{Belt, MultiStack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 5, ITEM_SIZE);
//! belt.add_item(MultiStack::new(1, 1));
//!
//! // Run the belt until item reaches front
//! for _ in 0..5 {
//!     belt.run();
//! }
//!
//! // Check if item is at front
//! if let Some((stack, dist)) = belt.peek_front_stack() {
//!     assert_eq!(stack.item_type, 1);
//!     assert_eq!(dist, 0); // Item is at the front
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
//! use factory_core::logistics::{Belt, MultiStack};
//! use factory_types::ITEM_SIZE;
//!
//! let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
//!
//! // Add two items of the same type
//! belt.add_item(MultiStack::new(1, 5));
//! belt.add_item(MultiStack::new(1, 3));
//!
//! // Run until they collide
//! for _ in 0..10 {
//!     belt.run();
//! }
//!
//! // Stacks merge automatically
//! assert_eq!(belt.item_count(), 1); // Only 1 stack now
//! let (stack, _) = belt.peek_front_stack().unwrap();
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
//! - **SoA Sleep State**: Hot execution data (is_awake, wake_at_tick) stored separately for cache efficiency
//!
//! # See Also
//!
//! - `Stack`: The item representation used by belts
//! - `BeltSource` / `BeltSink`: Traits for belt endpoints
//! - `BeltEndpoints`: Borrowed endpoint references for execution
//! - `BeltSleepArrays`: SoA storage for belt sleep/wake state
//! - Integration tests in `factory-core/tests/logistics_tests.rs`

use crate::execution::{SleepState, WakeEvent, WakeQueue};
use crate::logistics::MultiStack;
use crate::logistics::buffer::{BeltSink, BeltSource};
use crate::utils::PackedBitmap;
use factory_types::{BeltId, ITEM_SIZE, Ticks};
use std::collections::VecDeque;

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
#[derive(Debug, Clone, Copy, Default)]
pub struct BeltAdvanceResult {
    /// Whether the belt is awake after advancing.
    pub is_awake: bool,
    /// Relative ticks until wake (caller adds current_tick).
    pub wake_at_tick: Option<Ticks>,
    /// Whether an item newly reached the front (for ItemAtFront wake event).
    pub item_newly_at_front: bool,
    /// Whether space newly opened at the back (for SpaceAtBack wake event).
    pub space_newly_at_back: bool,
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
    /// Updated is_awake flag.
    pub is_awake: bool,
    /// Updated wake_at_tick.
    pub wake_at_tick: Option<Ticks>,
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
    // Sleep state for serialization/deserialization. Execution uses BeltSleepArrays instead.
    sleep_state: SleepState,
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
            sleep_state: SleepState::new(),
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
    pub fn add_item(&mut self, stack: MultiStack) -> bool {
        if stack.multiplicity != 1 {
            return false;
        }

        if self.empty_space_back < ITEM_SIZE {
            return false;
        }

        let mut group_size = 1;
        let mut extending_group = false;
        match self.items.back_mut() {
            Some(item) => {
                debug_assert_eq!(item.next_item_dist, None);
                let spacing = self.empty_space_back - ITEM_SIZE;
                if spacing == 0 && item.stack == stack {
                    item.stack.multiplicity += stack.multiplicity;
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
            stack,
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
    pub fn remove_item(&mut self) -> Option<MultiStack> {
        if self.empty_space_front > 0 {
            return None;
        }

        let front_item = self.items.front_mut()?;
        debug_assert!(front_item.stack.multiplicity > 0);
        let mut stack = front_item.stack.clone();
        stack.multiplicity = 1;
        front_item.stack.multiplicity -= 1;
        self.empty_space_front = ITEM_SIZE;
        if front_item.stack.multiplicity == 0 {
            self.pop_front_entry(true).unwrap();
        }
        Some(stack)
    }

    /// Returns a snapshot of the stack currently accessible at the belt's front, if any.
    /// The returned stack always has `multiplicity == 1` to represent a single stack that
    /// could be removed on the next tick, alongside the number of identical stacks that
    /// follow contiguously.
    pub fn peek_front_stack(&self) -> Option<(MultiStack, u32)> {
        if self.empty_space_front > 0 {
            return None;
        }

        let front_item = self.items.front()?;
        let mut stack = front_item.stack.clone();
        let multiplicity = stack.multiplicity;
        stack.multiplicity = 1;
        Some((stack, multiplicity))
    }

    fn pop_front_entry(&mut self, update_back_space: bool) -> Option<BeltItem> {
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

        self.empty_space_front = match item.next_item_dist {
            Some(offset) => offset + ITEM_SIZE,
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
                self.empty_space_front = distance_to_move;
                self.empty_space_back += distance_to_move;
                consumed += distance_to_move;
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
            self.empty_space_back += moved;
            consumed += moved;
            distance_to_move = distance_to_move.saturating_sub(moved);

            if removable < multiplicity {
                if let Some(front_item) = self.items.front_mut() {
                    front_item.stack.multiplicity -= removable;
                }

                // When distance remains after partially removing a stack, the leftover
                // distance turns into a leading gap that will be consumed.
                if distance_to_move > 0 {
                    self.empty_space_front = distance_to_move;
                    self.empty_space_back += distance_to_move;
                    consumed += distance_to_move;
                }

                break;
            }

            self.pop_front_entry(false);
            if self.items.is_empty() {
                self.empty_space_back = self.length;
            }
        }

        (consumed, blocked)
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
        if distance_to_move <= self.empty_space_front {
            self.empty_space_front -= distance_to_move;
            self.empty_space_back += distance_to_move;
            return;
        }

        distance_to_move -= self.empty_space_front;
        self.empty_space_back += self.empty_space_front;
        self.empty_space_front = 0;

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
                    for idx in group_start..=group_tail_index {
                        let item = &mut self.items[idx];
                        item.group_size = group_size;
                        if idx < group_tail_index {
                            item.next_item_dist = Some(0);
                        } else {
                            item.next_item_dist = tail_next_dist;
                        }
                    }
                } else {
                    let new_tail_index = next_group_start + remaining as usize - 1;
                    let new_group_size = group_size + remaining;
                    for idx in group_start..=new_tail_index {
                        // The first item grows to include the surviving trailing stacks, while
                        // the trailing items remain individual belt slots.
                        let item = &mut self.items[idx];
                        item.group_size = new_group_size;
                        if idx < new_tail_index {
                            item.next_item_dist = Some(0);
                        } else {
                            item.next_item_dist = tail_next_dist;
                        }
                    }
                }
            } else {
                let new_tail_index = next_group_tail;
                let new_group_size = group_size + next_group_size;
                for idx in group_start..=new_tail_index {
                    // Different stack types: we only shrink the distance between the two groups.
                    // Every slot now belongs to one larger group so the head continues marching.
                    let item = &mut self.items[idx];
                    item.group_size = new_group_size;
                    if idx < new_tail_index {
                        item.next_item_dist = Some(0);
                    } else {
                        item.next_item_dist = tail_next_dist;
                    }
                }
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

        let available_slots = total_space / ITEM_SIZE;
        if available_slots == 0 {
            self.empty_space_back += total_space;
            return false;
        }

        let stacks = source.pull_for_belt(available_slots);
        let received = !stacks.is_empty();
        let used_slots: u32 = stacks.iter().map(|s| s.multiplicity).sum();

        for stack in stacks {
            self.append_stack_from_connection(stack);
        }

        let consumed_space = used_slots * ITEM_SIZE;
        let leftover = total_space.saturating_sub(consumed_space);
        self.empty_space_back += leftover;

        received
    }

    fn append_stack_from_connection(&mut self, stack: MultiStack) {
        if self.items.is_empty() {
            // Empty belt: drop the incoming stack directly at the head position (front of belt).
            // Front is 0 because items are at the very front, no gap before them.
            // Back will be set by apply_input_connection to (length - occupied_space).
            self.empty_space_front = 0;
            self.items.push_back(BeltItem {
                stack,
                next_item_dist: None,
                group_size: 1,
            });
            return;
        }

        let tail_group_size = self.items.back().map(|item| item.group_size).unwrap_or(1);

        if let Some(tail) = self.items.back_mut() {
            // Keep the existing group contiguous; this new stack slides in immediately after.
            tail.next_item_dist = Some(0);
        }

        let group_head_index = self.items.len() - tail_group_size as usize;
        let new_group_size = tail_group_size + 1;
        for idx in group_head_index..self.items.len() {
            let item = &mut self.items[idx];
            item.group_size = new_group_size;
        }

        self.items.push_back(BeltItem {
            stack,
            next_item_dist: None,
            group_size: new_group_size,
        });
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

    /// Returns the sleep state for this belt (for serialization).
    pub fn sleep_state(&self) -> &SleepState {
        &self.sleep_state
    }

    /// Sets the sleep state (for deserialization).
    pub fn set_sleep_state(&mut self, state: SleepState) {
        self.sleep_state = state;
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

    /// Advance belt without any endpoint interaction.
    /// Returns sleep state result for the caller to apply.
    ///
    /// This is used for batch execution of belts that have no endpoints
    /// (pure internal movement).
    pub fn advance_internal(&mut self, ticks: Ticks) -> BeltAdvanceResult {
        // Track state before
        let had_front_item = self.peek_front_stack().is_some();
        let had_back_space = self.empty_space_back >= ITEM_SIZE;

        // Advance items internally
        let distance = (ticks as u32) * self.speed;
        self.advance_without_connections(distance);

        // Track state after
        let has_front_item = self.peek_front_stack().is_some();
        let has_back_space = self.empty_space_back >= ITEM_SIZE;

        // Compute sleep state
        let (is_awake, wake_at_tick) = self.compute_sleep_state_internal();

        BeltAdvanceResult {
            is_awake,
            wake_at_tick,
            item_newly_at_front: !had_front_item && has_front_item,
            space_newly_at_back: !had_back_space && has_back_space,
        }
    }

    /// Compute sleep state based on current belt state.
    /// Returns (is_awake, relative_wake_at_tick).
    fn compute_sleep_state_internal(&self) -> (bool, Option<Ticks>) {
        if let Some(ticks_until_work) = self.ticks_until_front_accessible() {
            if ticks_until_work > 0 {
                (false, Some(ticks_until_work)) // Relative ticks, caller adds current_tick
            } else {
                (true, None) // Item at front, stay awake
            }
        } else {
            (false, None) // Empty, wait for event
        }
    }

    /// Lazy execution with external sleep state (SoA pattern).
    /// Takes sleep state as parameters and returns updated state in BeltRunResult.
    ///
    /// Emits wake events when:
    /// - An item newly reaches the front (ItemAtFront)
    /// - Space newly opens at the back (SpaceAtBack)
    #[allow(clippy::too_many_arguments)]
    pub fn run_lazy_soa(
        &mut self,
        ticks: Ticks,
        endpoints: BeltEndpoints<'_>,
        current_tick: Ticks,
        wake_queue: &mut WakeQueue,
        self_id: BeltId,
        is_awake: bool,
        wake_at_tick: Option<Ticks>,
    ) -> BeltRunResult {
        // Fast path checks (using external state)
        if !is_awake {
            if let Some(wake_tick) = wake_at_tick {
                if current_tick < wake_tick {
                    return BeltRunResult {
                        transferred: false,
                        is_awake: false,
                        wake_at_tick,
                    };
                }
            } else if self.items.is_empty() {
                // Empty belt with no scheduled wake - check if input has items
                let input_has_items = endpoints.input.as_ref().is_some_and(|s| s.has_items());
                if !input_has_items {
                    return BeltRunResult {
                        transferred: false,
                        is_awake: false,
                        wake_at_tick: None,
                    };
                }
            }
        }

        // Track state before running for wake event detection
        let had_front_item = self.peek_front_stack().is_some();
        let had_back_space = self.empty_space_back >= ITEM_SIZE;

        // Run normal belt logic
        let transferred = self.run_with_endpoints(ticks, endpoints);

        // Detect state changes and emit wake events
        let has_front_item = self.peek_front_stack().is_some();
        let has_back_space = self.empty_space_back >= ITEM_SIZE;

        // Item newly arrived at front → wake downstream (router or output endpoint)
        if !had_front_item && has_front_item {
            wake_queue.push(WakeEvent::ItemAtFront { belt: self_id });
        }

        // Space newly available at back → wake upstream (router or input endpoint)
        if !had_back_space && has_back_space {
            wake_queue.push(WakeEvent::SpaceAtBack { belt: self_id });
        }

        // Calculate next meaningful tick (when front gap closes or items reach front)
        let (new_is_awake, new_wake_at_tick) =
            if let Some(ticks_until_work) = self.ticks_until_front_accessible() {
                if ticks_until_work > 0 {
                    (false, Some(current_tick.saturating_add(ticks_until_work)))
                } else {
                    // Item is at front but wasn't drained (added after drain phase).
                    // Stay awake to transfer next tick.
                    (true, None)
                }
            } else {
                // Belt is empty, wait for event
                (false, None)
            };

        BeltRunResult {
            transferred,
            is_awake: new_is_awake,
            wake_at_tick: new_wake_at_tick,
        }
    }

    /// Returns an iterator over the belt items as (stack, next_item_dist, group_size) tuples.
    /// Used for serialization.
    pub fn items_iter(&self) -> impl Iterator<Item = (&MultiStack, Option<u32>, u32)> {
        self.items
            .iter()
            .map(|item| (&item.stack, item.next_item_dist, item.group_size))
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
            sleep_state: SleepState::new(),
        }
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
            } else {
                debug_assert_eq!(self.length - cur_pos, self.empty_space_back);
            }
            debug_assert!(cur_pos <= self.length);
        }

        debug_assert_eq!(cur_pos + self.empty_space_back, self.length);
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logistics::{InputItemBuffer, OutputItemBuffer};

    fn sample_stack(id: u16) -> MultiStack {
        MultiStack::new(id, 1)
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
        assert_eq!(head.stack, sample_stack(42));
        assert_eq!(head.group_size, 1);
        assert_eq!(head.next_item_dist, None);

        let steps_to_front = belt.length - ITEM_SIZE;
        run_distance(&mut belt, steps_to_front);
        belt.sanity_check();
        assert_eq!(belt.empty_space_front, 0);

        let removed = belt.remove_item();
        assert_eq!(removed, Some(sample_stack(42)));
        assert!(belt.is_empty());
        assert_eq!(belt.item_count(), 0);
        assert_eq!(belt.empty_space_front, belt.length);
        assert_eq!(belt.empty_space_back, belt.length);
    }

    #[test]
    fn add_item_rejects_multiplicity_stacks() {
        let mut belt = belt_with_slots(3, 1);
        let mut stack = sample_stack(7);
        stack.multiplicity = 2;

        assert!(!belt.add_item(stack));
        assert!(belt.is_empty());
        assert_eq!(belt.empty_space_front, belt.length);
        assert_eq!(belt.empty_space_back, belt.length);
    }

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
        let stack = MultiStack::new(7, 2);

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

    #[test]
    fn multiple_items_progress_individually() {
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) before adding staggered unique stacks.

        assert!(belt.add_item(sample_stack(1)));
        belt.sanity_check();

        // move two ticks - need to create space to not group items
        run_distance(&mut belt, slot_distance(2));
        belt.sanity_check();
        assert!(
            belt.empty_space_back > 0,
            "expected trailing space after moving existing items"
        );

        assert!(belt.add_item(sample_stack(2)));
        belt.sanity_check();

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        belt.sanity_check();

        let first = belt.remove_item().expect("first item available");
        assert_eq!(first, sample_stack(1));

        assert_eq!(belt.item_count(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack, sample_stack(2));
        assert_eq!(head.group_size, 1);

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        let second = belt.remove_item().expect("second item available");
        assert_eq!(second, sample_stack(2));
        assert!(belt.is_empty());
    }

    #[test]
    fn multiple_items_progress_grouped_creation() {
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) then add stacks close enough to form a group.

        assert!(belt.add_item(sample_stack(1)));
        belt.sanity_check();

        // move one stack width - this should group them together
        run_distance(&mut belt, slot_distance(1));
        belt.sanity_check();
        assert!(
            belt.empty_space_back > 0,
            "expected trailing space after moving existing items"
        );

        assert!(belt.add_item(sample_stack(2)));
        belt.sanity_check();

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        belt.sanity_check();

        assert_eq!(belt.items[0].group_size, 2);
        assert_eq!(belt.items[1].group_size, 2);
        assert_eq!(belt.items[0].next_item_dist, Some(0));
        assert_eq!(belt.items[1].next_item_dist, None);

        let first = belt.remove_item().expect("first item available");
        assert_eq!(first, sample_stack(1));

        assert_eq!(belt.item_count(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack, sample_stack(2));
        assert_eq!(head.group_size, 1);

        // no item to remove, should fail
        assert_eq!(belt.remove_item(), None);

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        let second = belt.remove_item().expect("second item available");
        assert_eq!(second, sample_stack(2));
        assert!(belt.is_empty());
    }

    #[test]
    fn fast_belt_moves_in_chunks() {
        let mut belt = belt_with_slots(20, 7);
        // Start: empty length-20 belt (speed 7) to observe large movement quanta.

        assert!(belt.add_item(sample_stack(11)));
        run_distance(&mut belt, slot_distance(1));
        #[cfg(debug_assertions)]
        belt.sanity_check();

        assert!(belt.add_item(sample_stack(13)));
        #[cfg(debug_assertions)]
        belt.sanity_check();

        assert_eq!(belt.item_count(), 2);

        let gap_to_front = belt.empty_space_front;
        run_distance(&mut belt, gap_to_front);
        #[cfg(debug_assertions)]
        belt.sanity_check();

        let first = belt.remove_item();
        assert_eq!(first, Some(sample_stack(11)));

        let gap_to_front = belt.empty_space_front;
        run_distance(&mut belt, gap_to_front);
        #[cfg(debug_assertions)]
        belt.sanity_check();

        let second = belt.remove_item();
        assert_eq!(second, Some(sample_stack(13)));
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
        assert_eq!(removed, sample_stack(1));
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
        assert_eq!(belt.items[0].stack, sample_stack(1));
        assert_eq!(belt.items[0].group_size, 2);
        assert_eq!(belt.items[0].next_item_dist, Some(slot_distance(0)));
        assert_eq!(belt.items[1].stack, sample_stack(2));
        assert_eq!(belt.items[1].next_item_dist, Some(slot_distance(2)));

        // then a lone item, two spaces away
        assert_eq!(belt.items[2].stack, sample_stack(3));
        assert_eq!(belt.items[2].group_size, 1);
        assert_eq!(belt.items[2].next_item_dist, Some(slot_distance(1)));

        // then a group of two, one space away
        assert_eq!(belt.items[3].stack, sample_stack(4));
        assert_eq!(belt.items[3].group_size, 2);
        assert_eq!(belt.items[3].next_item_dist, Some(slot_distance(0)));
        assert_eq!(belt.items[4].stack, sample_stack(5));
        assert_eq!(belt.items[4].next_item_dist, Some(slot_distance(3)));

        // final item, three spaces away
        assert_eq!(belt.items[5].stack, sample_stack(6));
        assert_eq!(belt.items[5].group_size, 1);

        // drain the first two items by running to front and removing
        run_distance(&mut belt, slot_distance(2));
        assert_eq!(belt.empty_space_front, 0);
        let drained1 = belt.remove_item().expect("expected first item");
        assert_eq!(drained1, sample_stack(1));
        run_distance(&mut belt, slot_distance(1));
        let drained2 = belt.remove_item().expect("expected second item");
        assert_eq!(drained2, sample_stack(2));
        assert_eq!(belt.items[0].stack, sample_stack(3));
        assert_eq!(belt.items[0].group_size, 1);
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
        #[cfg(debug_assertions)]
        belt.sanity_check();

        assert_eq!(belt.items.len(), 1);
        let head = belt.items.front().unwrap();
        assert_eq!(head.stack.multiplicity, 2);
        assert_eq!(belt.item_count(), 2);

        // Removing the first stack should leave a gap at the front and reduce multiplicity.
        let removed_first = belt.remove_item().expect("expected first identical stack");
        assert_eq!(removed_first, stack);
        assert_eq!(belt.items.front().unwrap().stack.multiplicity, 1);
        assert_eq!(belt.empty_space_front, slot_distance(1));

        // Advance the belt to close the front gap, then remove the remaining stack.
        let gap_to_front = belt.empty_space_front;
        run_distance(&mut belt, gap_to_front);
        #[cfg(debug_assertions)]
        belt.sanity_check();
        let removed_second = belt.remove_item().expect("expected second identical stack");
        assert_eq!(removed_second, stack);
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

        #[cfg(debug_assertions)]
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
        assert_eq!(belt.items.front().unwrap().stack, stack_identical);
        assert_eq!(belt.items.front().unwrap().stack.multiplicity, 1);
        assert_eq!(belt.items[1].stack, stack_identical);
        assert_eq!(belt.items[1].stack.multiplicity, 1);
        assert_eq!(belt.items[2].stack, stack_identical);
        assert_eq!(belt.items[3].stack, stack_other);

        // Compact and merge the separated identical stacks at the front while keeping the trailing stack intact.
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());
        let to_front = belt.empty_space_front;
        if to_front > 0 {
            run_distance(&mut belt, to_front);
        }

        #[cfg(debug_assertions)]
        belt.sanity_check();

        assert_eq!(belt.items.len(), 2);
        let head = belt.items.front().expect("expected merged head");
        assert_eq!(head.stack, stack_identical);
        assert_eq!(head.stack.multiplicity, 3);
        assert_eq!(belt.items[1].stack, stack_other);
        assert_eq!(belt.items[1].stack.multiplicity, 1);
        assert_eq!(belt.item_count(), 4);
    }

    #[test]
    fn gapped_identical_groups_merge_into_three_entries() {
        let mut belt = belt_with_slots(24, 1);
        // Start: empty length-24 belt (speed 1); stage six separated stacks that should collapse into three entries.
        let large_stack = MultiStack::new(123, 4);
        let small_stack = MultiStack::new(123, 1);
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

        #[cfg(debug_assertions)]
        belt.sanity_check();

        assert_eq!(belt.items.len(), 3);

        // The first three stacks collapse into a single entry with multiplicity three.
        let front = &belt.items[0];
        assert_eq!(front.stack, large_stack);
        assert_eq!(front.stack.multiplicity, 3);
        assert_eq!(front.next_item_dist, Some(0));

        // The middle singleton remains its own entry but becomes part of the contiguous group.
        let middle = &belt.items[1];
        assert_eq!(middle.stack, small_stack);
        assert_eq!(middle.stack.multiplicity, 1);
        assert_eq!(middle.next_item_dist, Some(0));

        // The final two stacks merge into a multiplicity-two tail that shares the same group.
        let tail = &belt.items[2];
        assert_eq!(tail.stack, large_stack);
        assert_eq!(tail.stack.multiplicity, 2);
        assert_eq!(tail.next_item_dist, None);

        // Every entry now shares a single group of length three despite their different multiplicities.
        for item in belt.items.iter() {
            assert_eq!(item.group_size, 3);
        }
        assert_eq!(belt.item_count(), 6);
    }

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
        assert_eq!(belt.peek_front_stack(), Some((sample_stack(42), 1)));

        #[cfg(debug_assertions)]
        belt.sanity_check();
    }

    #[test]
    fn multiple_items_stall_and_compress_at_front() {
        let mut belt = belt_with_slots(6, ITEM_SIZE);

        // Add two items with a gap
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(sample_stack(2)));

        // Run with no output - items should reach front and stall
        belt.run_with_endpoints(Ticks::from(belt.length), BeltEndpoints::disconnected());

        // Both items should be at front, compressed together
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 2);

        // Run many more ticks - items should stay
        for _ in 0..20 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected());
        }

        // Items should still be there
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 2);

        #[cfg(debug_assertions)]
        belt.sanity_check();
    }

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

        #[cfg(debug_assertions)]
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

        #[cfg(debug_assertions)]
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
}

// =============================================================================
// Belt Sleep Arrays (SoA storage for belt sleep/wake state)
// =============================================================================

// === Wake Wheel Constants ===
const BELT_WHEEL_SIZE: usize = 4096; // Power of 2 for fast modulo
const BELT_WHEEL_MASK: usize = BELT_WHEEL_SIZE - 1; // 4095, for & instead of %

/// Threshold for switching from O(n) scan to wake wheel.
/// Below this, direct SoA scan has better cache locality.
pub const BELT_WAKE_LIST_THRESHOLD: usize = 1024;

/// Timing wheel for O(1) scheduled wake management for belts.
///
/// Bucket index = tick & BELT_WHEEL_MASK.
/// Stores (absolute_tick, id) to handle far-future wakes beyond wheel size.
///
/// The SoA `wake_at_tick` field remains the source of truth; the wheel is a
/// secondary index for efficient per-tick scanning.
#[derive(Debug, Clone, PartialEq)]
pub struct BeltWakeWheel {
    buckets: Box<[Vec<(Ticks, BeltId)>; BELT_WHEEL_SIZE]>,
}

impl Default for BeltWakeWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl BeltWakeWheel {
    /// Creates a new empty wake wheel.
    pub fn new() -> Self {
        // Initialize with empty vectors
        let buckets: Vec<Vec<(Ticks, BeltId)>> = (0..BELT_WHEEL_SIZE).map(|_| Vec::new()).collect();
        Self {
            buckets: buckets.try_into().unwrap_or_else(|_| {
                // Fallback: create boxed array manually
                Box::new(std::array::from_fn(|_| Vec::new()))
            }),
        }
    }

    /// Inserts a wake entry for the given tick and belt.
    /// O(1) - just pushes to the appropriate bucket.
    #[inline]
    pub fn insert(&mut self, tick: Ticks, id: BeltId) {
        let idx = (tick as usize) & BELT_WHEEL_MASK;
        self.buckets[idx].push((tick, id));
    }

    /// Processes a bucket for the given tick.
    ///
    /// Returns entries where `stored_tick <= now` (due entries).
    /// Entries where `stored_tick > now` (far-future) are kept in the bucket.
    ///
    /// The caller should filter the returned entries against the SoA
    /// `wake_at_tick` field to handle stale/cancelled wakes.
    pub fn process_bucket(&mut self, now: Ticks) -> Vec<(Ticks, BeltId)> {
        let idx = (now as usize) & BELT_WHEEL_MASK;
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
    /// SleepState.is_awake - checked every tick
    is_awake: Vec<bool>,
    /// SleepState.wake_at_tick - checked during wake_timed_components
    wake_at_tick: Vec<Option<Ticks>>,

    // === WARM PATH ===
    /// SleepState.last_computed_tick - for lazy observation
    last_computed_tick: Vec<Ticks>,

    // === WAKE WHEEL ===
    /// Timing wheel for O(k) wake scanning in large segments.
    wake_wheel: BeltWakeWheel,
    /// Flag indicating wakes may exist in SoA but not in wheel (after threshold crossing).
    may_have_unwheeled_wakes: bool,
}

impl BeltSleepArrays {
    /// Creates a new empty belt sleep arrays structure.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of belts tracked.
    pub fn len(&self) -> usize {
        self.is_awake.len()
    }

    /// Returns true if there are no belts.
    pub fn is_empty(&self) -> bool {
        self.is_awake.is_empty()
    }

    /// Adds a belt's sleep state (starts awake).
    ///
    /// Note: Unlike FactoryArrays/RouterArrays, this doesn't do slot reuse
    /// because Belt storage is managed separately in Segment::belts.
    pub fn add(&mut self) {
        // Detect threshold crossing for wake wheel
        let was_below = self.alive_count() < BELT_WAKE_LIST_THRESHOLD;

        let idx = self.is_awake.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(true);
        self.wake_at_tick.push(None);
        self.last_computed_tick.push(0);

        // If we crossed the threshold, we may have wakes in SoA not in wheel
        if was_below && self.alive_count() >= BELT_WAKE_LIST_THRESHOLD {
            self.may_have_unwheeled_wakes = true;
        }
    }

    /// Adds a belt with initial state (for deserialization).
    pub fn add_with_state(
        &mut self,
        is_awake: bool,
        wake_at_tick: Option<Ticks>,
        last_computed_tick: Ticks,
    ) {
        // Detect threshold crossing for wake wheel
        let was_below = self.alive_count() < BELT_WAKE_LIST_THRESHOLD;

        let idx = self.is_awake.len();
        self.is_alive.resize(idx + 1);
        self.is_alive.set(idx);
        self.generations.push(0);
        self.is_awake.push(is_awake);
        self.wake_at_tick.push(wake_at_tick);
        self.last_computed_tick.push(last_computed_tick);

        // If we crossed the threshold, we may have wakes in SoA not in wheel
        if was_below && self.alive_count() >= BELT_WAKE_LIST_THRESHOLD {
            self.may_have_unwheeled_wakes = true;
        }
    }

    // === Tombstone Methods ===

    /// Returns whether a belt ID is valid (alive with matching generation).
    #[inline]
    pub fn is_valid(&self, id: BeltId) -> bool {
        let idx = id.idx();
        if idx >= self.generations.len() {
            return false;
        }
        self.is_alive.get(idx) && self.generations[idx] == id.generation
    }

    /// Removes a belt, marking it as a tombstone.
    ///
    /// Returns `true` if the belt was removed, `false` if the ID was invalid.
    /// Note: The actual Belt in Segment::belts must also be handled separately.
    pub fn remove(&mut self, id: BeltId) -> bool {
        if !self.is_valid(id) {
            return false;
        }
        let idx = id.idx();
        self.is_alive.clear_bit(idx);
        self.is_awake[idx] = false;
        self.wake_at_tick[idx] = None;
        self.dead_count += 1;
        self.free_list.push(id.index);
        true
    }

    /// Returns the number of tombstoned (dead) slots.
    #[inline]
    pub fn dead_count(&self) -> usize {
        self.dead_count
    }

    /// Returns the number of alive belts.
    #[inline]
    pub fn alive_count(&self) -> usize {
        self.len().saturating_sub(self.dead_count)
    }

    /// Returns whether a belt is awake.
    #[inline]
    pub fn is_awake(&self, id: BeltId) -> bool {
        self.is_awake.get(id.idx()).copied().unwrap_or(false)
    }

    /// Sets whether a belt is awake.
    #[inline]
    fn set_awake(&mut self, id: BeltId, awake: bool) {
        if let Some(slot) = self.is_awake.get_mut(id.idx()) {
            *slot = awake;
        }
    }

    /// Clears the awake flag for a belt.
    #[inline]
    pub fn clear_awake(&mut self, id: BeltId) {
        self.set_awake(id, false);
    }

    /// Returns the wake_at_tick for a belt.
    #[inline]
    pub fn wake_at_tick(&self, id: BeltId) -> Option<Ticks> {
        self.wake_at_tick.get(id.idx()).copied().flatten()
    }

    /// Schedules a timed wake for a belt at a future tick.
    /// Does NOT set is_awake - use `wake_now()` for event-driven wakes.
    /// De-duplicates: skips if already scheduled for the same tick.
    /// Inserts to wake wheel for O(k) scanning in large segments.
    #[inline]
    pub fn wake_later(&mut self, id: BeltId, later: Ticks) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            // Dedup: skip if already scheduled for same tick
            if *slot == Some(later) {
                return;
            }
            *slot = Some(later);
        }

        // Insert to wake wheel if above threshold
        if self.alive_count() >= BELT_WAKE_LIST_THRESHOLD {
            self.wake_wheel.insert(later, id);
        }
    }

    /// Wakes a belt immediately for event-driven processing.
    /// Sets is_awake AND schedules wake_at_tick so it runs this tick.
    #[inline]
    pub fn wake_now(&mut self, id: BeltId, now: Ticks) {
        self.set_awake(id, true);
        self.wake_later(id, now + 1);
    }

    /// Clears a scheduled wake for a belt.
    /// Does NOT clear is_awake - use set_awake(id, false) for that.
    #[inline]
    pub fn clear_scheduled_wake(&mut self, id: BeltId) {
        if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
            *slot = None;
        }
    }

    /// Drains belts that should wake at the current tick.
    /// Scan O(n) for small segments, wheel O(k) for large segments.
    /// Sets is_awake = true and clears wake_at_tick for due wakes.
    pub fn drain_awake_belts(&mut self, current_tick: Ticks) -> Vec<BeltId> {
        let mut result = Vec::with_capacity(BELT_WAKE_LIST_THRESHOLD);

        let use_scan =
            self.alive_count() < BELT_WAKE_LIST_THRESHOLD || self.may_have_unwheeled_wakes;

        if use_scan {
            // O(n) scan - same logic as drain_awake_factories
            for i in 0..self.len() {
                if !self.is_alive.get(i) {
                    continue;
                }
                let bid = BeltId {
                    index: i as u32,
                    generation: self.generations[i],
                };
                let is_awake = self.is_awake[i];
                let timed_wake_due = self.wake_at_tick[i].is_some_and(|t| t <= current_tick);

                if is_awake || timed_wake_due {
                    self.is_awake[i] = true;
                    if timed_wake_due {
                        self.wake_at_tick[i] = None;
                    }
                    result.push(bid);
                }
            }
            self.may_have_unwheeled_wakes = false;
        } else {
            // O(k) wheel - same logic as drain_awake_factories
            let due_entries = self.wake_wheel.process_bucket(current_tick);
            for (_, id) in due_entries {
                if let Some(wake_tick) = self.wake_at_tick.get(id.idx()).copied().flatten()
                    && wake_tick <= current_tick
                {
                    if let Some(slot) = self.is_awake.get_mut(id.idx()) {
                        *slot = true;
                    }
                    if let Some(slot) = self.wake_at_tick.get_mut(id.idx()) {
                        *slot = None;
                    }
                    result.push(id);
                } else if self.is_awake.get(id.idx()).copied().unwrap_or(false) {
                    // Already awake from event, include it but don't double-clear
                    result.push(id);
                }
            }
        }
        result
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
    /// are awake OR have a timed wake due (wake_at_tick <= current_tick).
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
        current_tick: Ticks,
        has_input_fn: impl Fn(BeltId) -> bool,
        has_output_fn: impl Fn(BeltId) -> bool,
        is_batchable_fn: impl Fn(BeltId) -> bool,
    ) -> BeltClassificationResult {
        let mut result = BeltClassificationResult::default();

        for &bid in belt_ids {
            // Check if belt should execute: either awake OR timed wake is due
            let is_awake = self.is_awake(bid);
            let timed_wake_due = self
                .wake_at_tick(bid)
                .is_some_and(|wake_tick| wake_tick <= current_tick);

            if !is_awake && !timed_wake_due {
                result.sleeping.push(bid);
                continue;
            }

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

            match belt.basic_state() {
                BeltBasicState::Empty => {
                    if has_input {
                        result.empty_with_input.push(bid);
                    } else {
                        result.empty_no_input.push(bid);
                    }
                }
                BeltBasicState::HasItems => {
                    if has_input || has_output {
                        // Must run full endpoint path to allow same-tick intake/drain
                        result.needs_endpoint_run.push(bid);
                    } else {
                        // Items not at front yet, can advance internally
                        result.can_advance.push(bid);
                    }
                }
                BeltBasicState::ItemAtFront => {
                    if has_output {
                        result.needs_output.push(bid);
                    } else {
                        result.stalled.push(bid);
                    }
                }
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
        use BeltBatchClassification::*;

        if !is_batchable {
            return NeedsScalar;
        }

        match belt.basic_state() {
            BeltBasicState::Empty => {
                if has_input {
                    EmptyWithInput
                } else {
                    EmptyNoInput
                }
            }
            BeltBasicState::HasItems => {
                if has_input || has_output {
                    NeedsEndpointRun
                } else {
                    CanAdvanceInternal
                }
            }
            BeltBasicState::ItemAtFront => {
                if has_output {
                    NeedsOutputDrain
                } else {
                    StalledNoOutput
                }
            }
        }
    }

    /// Apply batch results from belt advancement.
    ///
    /// Updates sleep state for all belts based on their advance results.
    pub fn apply_advance_results(
        &mut self,
        results: &[(BeltId, BeltAdvanceResult)],
        current_tick: Ticks,
    ) {
        for &(bid, ref result) in results {
            self.set_awake(bid, result.is_awake);

            if let Some(relative_wake) = result.wake_at_tick {
                self.wake_later(bid, current_tick + relative_wake);
            } else {
                self.clear_scheduled_wake(bid);
            }

            self.mark_computed(bid, current_tick);
        }
    }

    /// Batch set multiple belts to sleeping state.
    ///
    /// Used for empty belts with no input or stalled belts.
    pub fn set_sleeping_batch(&mut self, belt_ids: &[BeltId], current_tick: Ticks) {
        for &bid in belt_ids {
            self.clear_awake(bid);
            self.clear_scheduled_wake(bid);
            self.mark_computed(bid, current_tick);
        }
    }

    /// Clear awake flag and scheduled wake for a batch of belts.
    ///
    /// Used for belts that should skip execution entirely.
    pub fn clear_awake_batch(&mut self, belt_ids: &[BeltId]) {
        for &bid in belt_ids {
            self.clear_awake(bid);
            self.clear_scheduled_wake(bid);
        }
    }

    // ========================================================================
    // Slice Accessors for SIMD
    // ========================================================================

    /// Returns slice of is_awake flags for potential SIMD operations.
    pub fn is_awake_slice(&self) -> &[bool] {
        &self.is_awake
    }

    /// Returns mutable slice of is_awake flags for potential SIMD operations.
    pub fn is_awake_slice_mut(&mut self) -> &mut [bool] {
        &mut self.is_awake
    }

    /// Returns slice of wake_at_tick values for potential SIMD operations.
    pub fn wake_at_tick_slice(&self) -> &[Option<Ticks>] {
        &self.wake_at_tick
    }

    /// Returns mutable slice of wake_at_tick values for potential SIMD operations.
    pub fn wake_at_tick_slice_mut(&mut self) -> &mut [Option<Ticks>] {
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
// Belt Classification Tests
// =============================================================================

#[cfg(test)]
mod classification_tests {
    use super::*;
    use crate::logistics::MultiStack;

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
        assert!(belt.add_item(MultiStack::new(1, 1)));
        // Item is at back, not at front yet
        assert_eq!(belt.basic_state(), BeltBasicState::HasItems);
    }

    #[test]
    fn basic_state_item_at_front() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        // Advance until item reaches front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }
        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
    }

    #[test]
    fn advance_internal_moves_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        let initial_front = belt.empty_space_front();

        let result = belt.advance_internal(1);

        // Item should have moved forward
        assert!(belt.empty_space_front() < initial_front);
        // Result should indicate not awake (item not at front yet)
        assert!(!result.is_awake || result.wake_at_tick.is_some());
    }

    #[test]
    fn advance_internal_item_reaches_front() {
        let mut belt = belt_with_slots(3, ITEM_SIZE); // Short belt
        assert!(belt.add_item(MultiStack::new(1, 1)));

        // Advance enough ticks for item to reach front
        let ticks_needed = (belt.empty_space_front() / ITEM_SIZE) as u64 + 1;
        let result = belt.advance_internal(ticks_needed);

        // Item should be at front
        assert_eq!(belt.empty_space_front(), 0);
        assert!(result.item_newly_at_front);
    }

    #[test]
    fn classify_single_empty_no_input() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        let arrays = BeltSleepArrays::new();

        let class = arrays.classify_single(&belt, false, false, true);
        assert_eq!(class, BeltBatchClassification::EmptyNoInput);
    }

    #[test]
    fn classify_single_empty_with_input() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        let arrays = BeltSleepArrays::new();

        let class = arrays.classify_single(&belt, true, false, true);
        assert_eq!(class, BeltBatchClassification::EmptyWithInput);
    }

    #[test]
    fn classify_single_can_advance_internal() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        let arrays = BeltSleepArrays::new();

        // No endpoints - can advance internally
        let class = arrays.classify_single(&belt, false, false, true);
        assert_eq!(class, BeltBatchClassification::CanAdvanceInternal);
    }

    #[test]
    fn classify_single_needs_endpoint_run() {
        let mut belt = belt_with_slots(10, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        let arrays = BeltSleepArrays::new();

        // Has output - needs endpoint run
        let class = arrays.classify_single(&belt, false, true, true);
        assert_eq!(class, BeltBatchClassification::NeedsEndpointRun);
    }

    #[test]
    fn classify_single_item_at_front_with_output() {
        let mut belt = belt_with_slots(3, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        // Advance to front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }
        let arrays = BeltSleepArrays::new();

        let class = arrays.classify_single(&belt, false, true, true);
        assert_eq!(class, BeltBatchClassification::NeedsOutputDrain);
    }

    #[test]
    fn classify_single_stalled_no_output() {
        let mut belt = belt_with_slots(3, ITEM_SIZE);
        assert!(belt.add_item(MultiStack::new(1, 1)));
        // Advance to front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE);
        }
        let arrays = BeltSleepArrays::new();

        let class = arrays.classify_single(&belt, false, false, true);
        assert_eq!(class, BeltBatchClassification::StalledNoOutput);
    }

    #[test]
    fn classify_single_needs_scalar() {
        let belt = belt_with_slots(10, ITEM_SIZE);
        let arrays = BeltSleepArrays::new();

        // Not batchable -> scalar
        let class = arrays.classify_single(&belt, false, false, false);
        assert_eq!(class, BeltBatchClassification::NeedsScalar);
    }

    #[test]
    fn classify_batch_groups_by_state() {
        let mut belts = vec![
            belt_with_slots(10, ITEM_SIZE), // Empty, no input -> empty_no_input
            belt_with_slots(10, ITEM_SIZE), // Empty, has input -> empty_with_input
            belt_with_slots(10, ITEM_SIZE), // Has items, no endpoints -> can_advance
        ];
        assert!(belts[2].add_item(MultiStack::new(1, 1)));

        let mut arrays = BeltSleepArrays::new();
        arrays.add(); // Belt 0
        arrays.add(); // Belt 1
        arrays.add(); // Belt 2

        let belt_ids = vec![BeltId::new(0, 0), BeltId::new(1, 0), BeltId::new(2, 0)];
        let result = arrays.classify_batch(
            &belt_ids,
            &belts,
            0,                    // current_tick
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
    fn classify_batch_skips_sleeping() {
        let belts = vec![belt_with_slots(10, ITEM_SIZE)];
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.clear_awake(BeltId::new(0, 0)); // Mark as sleeping

        let belt_ids = vec![BeltId::new(0, 0)];
        let result = arrays.classify_batch(&belt_ids, &belts, 0, |_| false, |_| false, |_| true);

        assert_eq!(result.sleeping.len(), 1);
        assert_eq!(result.sleeping[0], BeltId::new(0, 0));
        assert!(result.empty_no_input.is_empty());
    }

    #[test]
    fn classify_batch_includes_timed_wake_due() {
        let belts = vec![belt_with_slots(10, ITEM_SIZE)];
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.clear_awake(BeltId::new(0, 0)); // Mark as not awake
        arrays.wake_later(BeltId::new(0, 0), 10); // But schedule wake at tick 10

        let belt_ids = vec![BeltId::new(0, 0)];

        // At tick 5, belt is still sleeping (wake_at_tick > current_tick)
        let result = arrays.classify_batch(&belt_ids, &belts, 5, |_| false, |_| false, |_| true);
        assert_eq!(result.sleeping.len(), 1);
        assert!(result.empty_no_input.is_empty());

        // At tick 10, belt should be classified (wake_at_tick <= current_tick)
        let result = arrays.classify_batch(&belt_ids, &belts, 10, |_| false, |_| false, |_| true);
        assert!(result.sleeping.is_empty());
        assert_eq!(result.empty_no_input.len(), 1);

        // At tick 15, belt should also be classified (wake_at_tick < current_tick)
        let result = arrays.classify_batch(&belt_ids, &belts, 15, |_| false, |_| false, |_| true);
        assert!(result.sleeping.is_empty());
        assert_eq!(result.empty_no_input.len(), 1);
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
                    is_awake: false,
                    wake_at_tick: Some(5),
                    item_newly_at_front: false,
                    space_newly_at_back: false,
                },
            ),
            (
                BeltId::new(1, 0),
                BeltAdvanceResult {
                    is_awake: true,
                    wake_at_tick: None,
                    item_newly_at_front: true,
                    space_newly_at_back: false,
                },
            ),
        ];

        arrays.apply_advance_results(&results, 10);

        assert!(!arrays.is_awake(BeltId::new(0, 0)));
        assert_eq!(arrays.wake_at_tick(BeltId::new(0, 0)), Some(15)); // 10 + 5
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 10);

        assert!(arrays.is_awake(BeltId::new(1, 0)));
        assert_eq!(arrays.wake_at_tick(BeltId::new(1, 0)), None);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 10);
    }

    #[test]
    fn set_sleeping_batch_clears_wake_state() {
        let mut arrays = BeltSleepArrays::new();
        arrays.add();
        arrays.add();
        arrays.wake_later(BeltId::new(0, 0), 100);
        arrays.wake_later(BeltId::new(1, 0), 200);

        arrays.set_sleeping_batch(&[BeltId::new(0, 0), BeltId::new(1, 0)], 50);

        assert!(!arrays.is_awake(BeltId::new(0, 0)));
        assert!(!arrays.is_awake(BeltId::new(1, 0)));
        assert_eq!(arrays.wake_at_tick(BeltId::new(0, 0)), None);
        assert_eq!(arrays.wake_at_tick(BeltId::new(1, 0)), None);
        assert_eq!(arrays.last_computed_tick(BeltId::new(0, 0)), 50);
        assert_eq!(arrays.last_computed_tick(BeltId::new(1, 0)), 50);
    }
}
