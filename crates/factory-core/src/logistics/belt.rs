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
//! use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE};
//!
//! // Create a belt that fits 10 items, moving 1 item per tick
//! let belt = Belt::new((ITEM_SIZE * 10) as BeltDistance, ITEM_SIZE as BeltSpeed);
//! ```
//!
//! ## Adding Items
//!
//! ```
//! use factory_core::logistics::{Belt, Stack};
//! use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE};
//!
//! let mut belt = Belt::new((ITEM_SIZE * 5) as BeltDistance, ITEM_SIZE as BeltSpeed);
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
//! use factory_types::{BeltSpeed, ITEM_SIZE};
//!
//! let mut belt = Belt::new((ITEM_SIZE * 5) as BeltDistance, ITEM_SIZE as BeltSpeed);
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
//! use factory_types::{BeltSpeed, ITEM_SIZE};
//!
//! let mut belt = Belt::new((ITEM_SIZE * 10) as BeltDistance, ITEM_SIZE as BeltSpeed);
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
//! # Speed and Item Placement
//!
//! Belt speed controls how many distance units items move per tick. Since one item
//! occupies `ITEM_SIZE` (128) distance units, a belt with `speed = ITEM_SIZE` can
//! move 1 item per tick end-to-end, while `speed = 1` takes 128 ticks per item slot.
//!
//! ## Output (front of belt)
//!
//! Items fall off the front of the belt when they reach position 0 and a suitable
//! sink is attached. When an item is removed from a multi-stack, the freed space
//! becomes `empty_space_front` — a physical gap that the next item must traverse at
//! belt speed before it too can fall off. An item already at position 0 always exits
//! immediately (`.max(1)` in `drain_to_output`).
//!
//! ## Input (back of belt — the "hopper" model)
//!
//! Imagine a hopper sitting on top of the belt at its back end. An item falls from
//! the hopper onto the belt whenever there is at least `ITEM_SIZE` of empty space at
//! the back — the item simply drops into the available room. This placement is "free"
//! (it costs no movement). However, the next item cannot fall until the belt creates
//! another `ITEM_SIZE` of space by advancing items forward. If the hopper runs out of
//! items, the space remains empty instead.
//!
//! For **non-empty belts**, `empty_space_back` grows naturally through advancement
//! (items moving forward opens space at the back). Sub-`ITEM_SIZE` remainders persist
//! across ticks, so space accumulates correctly even at slow speeds.
//!
//! For **empty belts**, `empty_space_back` equals the full belt length, but that space
//! hasn't been created by movement. The belt allows one immediate placement (the back
//! of the belt physically has room) plus `total_distance / ITEM_SIZE` additional slots
//! earned by this run. After the first item is placed, the belt is non-empty and
//! subsequent placements follow the normal back-space rules. If no items are placed
//! (hopper empty), the empty belt invariant (`empty_space_back = length`) is restored.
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

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::logistics::belt_endpoints::{
    BeltAdvanceResult, BeltBasicState, BeltBatchClassification, BeltEndpoints, BeltRunResult,
    SinkEndpoint,
};
use crate::logistics::buffer::BeltSource;
use crate::logistics::config::StackSizeConfig;
use crate::logistics::{MultiStack, Stack};
use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE, ItemType, TICK_NEVER, Ticks};
use std::collections::VecDeque;
use std::fmt;

// Classification enums, result types, and BeltEndpoints are in belt_endpoints.rs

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

        // Sleep with TICK_NEVER (event-wake only) when the belt is fully
        // idle: front is blocked AND no internal motion is still pending.
        // `!needs_compaction()` directly expresses this — when there are
        // no internal gaps, items are packed at the front and can't advance
        // further, back space won't grow on its own, and the only meaningful
        // next wake is event-driven (upstream emit, sink unblock).
        //
        // While the belt is still compacting, trailing groups are advancing
        // forward to close gaps; the timed wake from `compute_next_wake` is
        // required so back-pulls keep firing as space opens. Without it,
        // the chain deadlocks against an upstream that is itself
        // output-blocked: that upstream's only wake is its threshold-on-drain,
        // which fires only when WE drain. `BeltSleepArrays::wake()` resets
        // `last_computed_tick` on wake-from-TICK_NEVER so fast-forward does
        // not accumulate sleep ticks.
        //
        // See review-checklists.md (Belt System → "Front blocked ≠ belt
        // idle") for why "back room" and "pulled this tick" are misleading
        // proxies for compaction.
        let wake_at_tick = if belt.output_blocked && has_front_item && !belt.needs_compaction() {
            TICK_NEVER
        } else {
            belt.compute_next_wake(current_tick)
        };

        BeltRunResult {
            transferred,
            wake_at_tick,
            item_newly_at_front: !self.had_front_item && has_front_item,
            space_newly_at_back: !self.had_back_space && has_back_space,
            output_blocked: belt.output_blocked,
            back_consumed: belt.last_run_back_added > 0,
            back_threshold_crossed: false, // Set externally after buffer check
            front_has_threshold: false,    // Set externally after buffer check
            front_threshold_crossed: false, // Set externally after buffer check
        }
    }
}

/**
 * Represents an item on a conveyor belt. Each item keeps track of what it is carrying, the
 * distance to the next item (if any), and the size of the contiguous group it belongs to. This
 * allows for efficient tracking and management of items on the belt in the typical cases where
 * items will be processed in groups, and most accesses are at the ends of the belt.
 */
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
struct BeltItem {
    stack: MultiStack,
    /// Distance to the next item/group on the belt.
    ///
    /// - Within a group (non-tail position): always `Some(0)` (contiguous).
    /// - At group tail (non-last group): `Some(d)` where `d > 0` (gap to next group).
    /// - At group tail (last item on belt): `None`.
    next_item_dist: Option<BeltDistance>,
    /// Number of contiguous BeltItem entries in this group (same value on head and tail;
    /// intermediate items may be stale as an intentional O(1) optimization).
    group_size: u16,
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
/// allowing game engines to interpolate universe positions based on belt geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BeltItemPosition {
    /// Item type identifier.
    pub item_type: ItemType,
    /// Number of items in this stack.
    pub item_count: u16,
    /// Distance from the front of the belt (0 = at front, ready for output).
    pub distance_from_front: BeltDistance,
    /// Number of identical stacks that follow contiguously (for batch rendering).
    pub multiplicity: u32,
}

/// Models a Satisfactory-style conveyor belt that primarily supports pushing items on the back
/// and popping them from the front in FIFO order. Random access is intentionally deprioritized
/// because the belt is expected to be consumed from its ends.
///
/// ## Invariants
///
/// - **Non-empty belt**: `empty_space_front + items_space + empty_space_back = length`
/// - **Empty belt**: `empty_space_front = empty_space_back = length`
///
/// ## Item placement (see module-level docs)
///
/// - **Output**: items at position 0 fall off the front into the sink. Freed space
///   becomes `empty_space_front`, a gap the next item must traverse at belt speed.
/// - **Input**: items drop onto the back of the belt whenever `empty_space_back >=
///   ITEM_SIZE`. New space is created by items advancing forward. For empty belts,
///   one immediate placement is allowed, then earned distance governs the rest.
#[derive(Debug, Clone, Archive, RkyvDeserialize, RkyvSerialize)]
pub struct Belt {
    length: BeltDistance,
    speed: BeltSpeed,
    items: VecDeque<BeltItem>,
    /// Distance from belt front to first item. 0 means an item is at the front,
    /// ready to be drained by the output endpoint.
    empty_space_front: BeltDistance,
    /// Distance from last item to belt back. Items drop onto the belt when this
    /// reaches `ITEM_SIZE`. For non-empty belts, grows as items advance forward;
    /// sub-`ITEM_SIZE` remainders accumulate across ticks. For empty belts, equals
    /// `length` (restored after each run to maintain the invariant).
    empty_space_back: BeltDistance,
    /// Transient flag set during `drain_to_output()` when the output endpoint
    /// rejected items (buffer full, filter mismatch, etc.). Read by
    /// `into_run_result()` to override wake to `TICK_NEVER` so the belt sleeps
    /// until event-woken rather than busy-waiting every tick.
    output_blocked: bool,
    /// Cached sum of all `stack.multiplicity` values across items. Maintained
    /// incrementally to make `item_count()` and `is_full()` O(1).
    total_items: u16,

    // === Sync tracking for incremental cache updates ===
    /// Incremented on successful direct access (`add_item`, `remove_item`,
    /// `place_item_at_position`, resize methods). Cache uses this to detect when
    /// a full rescan is necessary vs. incremental update.
    #[rkyv(with = rkyv::with::Skip)]
    direct_access_gen: u64,
    /// Incremented at the start of each execution method. Cache uses this for
    /// idempotent sync — if `run_gen` matches, deltas were already applied.
    #[rkyv(with = rkyv::with::Skip)]
    run_gen: u64,
    /// Expanded items removed from front during last `run_with_endpoints`.
    /// Reset at start of each execution method.
    #[rkyv(with = rkyv::with::Skip)]
    last_run_front_consumed: u16,
    /// Stacks added to back during last `run_with_endpoints`.
    /// Each entry: `(item_type, item_count, multiplicity)`.
    /// Reset at start of each execution method.
    #[rkyv(with = rkyv::with::Skip)]
    last_run_back_added: u16,
}

impl PartialEq for Belt {
    /// Compares logical belt state only. Per-run scratch counters
    /// (`direct_access_gen`, `run_gen`, `last_run_front_consumed`,
    /// `last_run_back_added`) are excluded because they are incremental-sync
    /// bookkeeping for the compiled-state cache — they carry no simulation
    /// meaning and are rkyv-skipped, so including them here would make
    /// rkyv-round-tripped belts compare unequal to the originals they came
    /// from even though they are semantically identical.
    fn eq(&self, other: &Self) -> bool {
        self.length == other.length
            && self.speed == other.speed
            && self.items == other.items
            && self.empty_space_front == other.empty_space_front
            && self.empty_space_back == other.empty_space_back
            && self.output_blocked == other.output_blocked
            && self.total_items == other.total_items
    }
}

impl Belt {
    /// Creates a belt with the provided physical `length` and movement `speed`.
    /// Initially the belt is empty, so the entire length is available as empty space.
    ///
    /// # Panics
    /// - If `speed` is 0 (would cause divide-by-zero in wake calculations)
    /// - If `speed` exceeds `ITEM_SIZE` (routers can only process one item per input belt per tick)
    pub fn new(length: BeltDistance, speed: BeltSpeed) -> Self {
        assert!(speed > 0, "Belt speed must be greater than 0");
        assert!(
            (speed as u16) <= ITEM_SIZE,
            "Belt speed ({speed}) cannot exceed ITEM_SIZE ({ITEM_SIZE}). \
             Routers can only process one item per input belt per tick."
        );
        Self {
            length,
            speed,
            items: VecDeque::new(),
            empty_space_front: length,
            empty_space_back: length,
            output_blocked: false,
            total_items: 0,
            direct_access_gen: 0,
            run_gen: 0,
            last_run_front_consumed: 0,
            last_run_back_added: 0,
        }
    }

    /// Returns the belt's length.
    pub fn length(&self) -> BeltDistance {
        self.length
    }

    /// Returns the belt's speed.
    pub fn speed(&self) -> BeltSpeed {
        self.speed
    }

    /// Returns the direct access generation counter.
    ///
    /// Incremented on successful direct mutations (`add_item`, `remove_item`,
    /// `place_item_at_position`, resize methods). Used by caches to detect when
    /// a full rescan is needed vs. incremental update.
    pub fn direct_access_gen(&self) -> u64 {
        self.direct_access_gen
    }

    /// Returns the execution generation counter.
    ///
    /// Incremented at the start of each execution method. Used by caches for
    /// idempotent sync — if `run_gen` matches, deltas were already applied.
    pub fn run_gen(&self) -> u64 {
        self.run_gen
    }

    /// Returns the number of expanded items removed from the front during
    /// the last execution.
    pub fn last_run_front_consumed(&self) -> u16 {
        self.last_run_front_consumed
    }

    /// Returns the stacks added to the back during the last execution.
    /// Number of expanded items added to the back during the last execution.
    pub fn last_run_back_added(&self) -> u16 {
        self.last_run_back_added
    }

    /// Visits the last `count` expanded items at the back of the belt in
    /// back-to-front order (closest to back first). Zero-allocation.
    ///
    /// Used by cache sync to read item data for recently-added back items
    /// without the belt having to store it during execution.
    pub fn visit_back_expanded_items_rev(
        &self,
        count: u32,
        mut visitor: impl FnMut(ItemType, u16),
    ) {
        let mut remaining = count;
        for belt_item in self.items.iter().rev() {
            if remaining == 0 {
                break;
            }
            let take = remaining.min(belt_item.stack.multiplicity as u32);
            for _ in 0..take {
                visitor(belt_item.stack.item_type, belt_item.stack.item_count);
            }
            remaining -= take;
        }
    }

    /// Adds an item to the back of the belt without advancing the belt.
    /// Returns `false` if there is no trailing space left for another stack.
    pub fn add_item(&mut self, stack: Stack) -> bool {
        if self.empty_space_back < ITEM_SIZE {
            return false;
        }

        let mut group_size: u16 = 1;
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
                    self.total_items += 1;
                    self.direct_access_gen += 1;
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
        self.total_items += 1;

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

        self.direct_access_gen += 1;
        true
    }

    /// Places an item at a specific distance from the belt front.
    ///
    /// Unlike `add_item` which always appends to the back, this places an item at
    /// an arbitrary position along the belt. If the new item is adjacent to an
    /// existing item of the same type, they merge (matching `add_item` behavior).
    ///
    /// Returns `false` if the position would overlap with existing items or
    /// exceed belt bounds. The item occupies `ITEM_SIZE` distance units starting
    /// at `distance_from_front`.
    ///
    /// # Arguments
    /// * `stack` - The item stack to place
    /// * `distance_from_front` - Distance from the belt's front end (0 = at front)
    pub fn place_item_at_position(
        &mut self,
        stack: Stack,
        distance_from_front: BeltDistance,
    ) -> bool {
        // Validate bounds: item must fit within belt
        if distance_from_front + ITEM_SIZE > self.length {
            return false;
        }

        let new_item_start = distance_from_front as u32;
        let new_item_end = distance_from_front as u32 + ITEM_SIZE as u32;
        let ms: MultiStack = stack.into();

        // Empty belt: simple placement
        if self.items.is_empty() {
            self.empty_space_front = distance_from_front;
            self.empty_space_back = self.length - distance_from_front - ITEM_SIZE;
            self.items.push_back(BeltItem {
                stack: ms,
                next_item_dist: None,
                group_size: 1,
            });
            self.total_items += 1;
            self.direct_access_gen += 1;
            self.sanity_check();
            return true;
        }

        // Walk items front-to-back to find insertion point.
        // Track the cumulative position of each item (in u32 for arithmetic).
        let mut cursor: u32 = self.empty_space_front as u32;
        let item_count = self.items.len();

        // Case 1: Insert before all existing items (in the front gap)
        if new_item_end <= cursor {
            // New item fits entirely in the front empty space
            let gap_after = (cursor - new_item_end) as BeltDistance;

            // Check for merge with front item
            let front = &self.items[0];
            let can_merge = gap_after == 0
                && front.stack.item_type == ms.item_type
                && front.stack.item_count == ms.item_count;

            if can_merge {
                self.items[0].stack.multiplicity += 1;
            } else {
                self.items.push_front(BeltItem {
                    stack: ms,
                    next_item_dist: Some(gap_after),
                    group_size: 1,
                });
                // If adjacent (gap_after == 0), merge groups
                if gap_after == 0 {
                    let old_front_group_size = self.items[1].group_size;
                    let new_group_size = old_front_group_size + 1;
                    self.items[0].group_size = new_group_size;
                    self.items[1].group_size = new_group_size;
                    // Update the old group tail
                    let old_tail_idx = old_front_group_size as usize; // 0-indexed: new[0] + old[0..old_gs-1], tail at old_gs
                    if old_tail_idx < self.items.len() {
                        self.items[old_tail_idx].group_size = new_group_size;
                    }
                }
            }
            self.empty_space_front = distance_from_front;
            self.total_items += 1;
            self.direct_access_gen += 1;
            self.sanity_check();
            return true;
        }

        // Case 2: Walk through items to find a gap
        for i in 0..item_count {
            let item_size = self.items[i].stack.multiplicity as u32 * ITEM_SIZE as u32;
            let item_end = cursor + item_size;

            // Check overlap with this item
            if new_item_start < item_end && new_item_end > cursor {
                return false; // Overlaps with existing item
            }

            if let Some(gap) = self.items[i].next_item_dist {
                let gap_start = item_end;
                let gap_end = gap_start + gap as u32;

                // Check if new item fits in this gap
                if new_item_start >= gap_start && new_item_end <= gap_end {
                    let gap_before = (new_item_start - gap_start) as BeltDistance;
                    let gap_after = (gap_end - new_item_end) as BeltDistance;

                    // Check merge with predecessor (item i)
                    let can_merge_prev = gap_before == 0
                        && self.items[i].stack.item_type == ms.item_type
                        && self.items[i].stack.item_count == ms.item_count;

                    // Check merge with successor (item i+1)
                    let can_merge_next = gap_after == 0
                        && i + 1 < self.items.len()
                        && self.items[i + 1].stack.item_type == ms.item_type
                        && self.items[i + 1].stack.item_count == ms.item_count;

                    if can_merge_prev && can_merge_next {
                        // Merge with both: increase predecessor multiplicity, absorb successor
                        self.items[i].stack.multiplicity +=
                            1 + self.items[i + 1].stack.multiplicity;
                        let succ_next_dist = self.items[i + 1].next_item_dist;
                        self.items.remove(i + 1);
                        self.items[i].next_item_dist = succ_next_dist;
                        // group_size: both are now part of predecessor's group
                        // Since we merged stacks (same type), multiplicity handles it
                    } else if can_merge_prev {
                        // Merge with predecessor
                        self.items[i].stack.multiplicity += 1;
                        self.items[i].next_item_dist = Some(gap_after);
                    } else if can_merge_next {
                        // Merge with successor
                        self.items[i + 1].stack.multiplicity += 1;
                        self.items[i].next_item_dist = Some(gap_before);
                    } else {
                        // Insert as new item between i and i+1
                        self.items[i].next_item_dist = Some(gap_before);
                        let new_belt_item = BeltItem {
                            stack: ms,
                            next_item_dist: Some(gap_after),
                            group_size: 1,
                        };
                        self.items.insert(i + 1, new_belt_item);

                        // Update group metadata for adjacency
                        if gap_before == 0 {
                            // New item is adjacent to predecessor - join its group
                            let pred_group_size = self.items[i].group_size;
                            let new_group_size = pred_group_size + 1;
                            // Update head and new tail of the group
                            let group_head = i + 1 - pred_group_size as usize;
                            self.items[group_head].group_size = new_group_size;
                            self.items[i + 1].group_size = new_group_size;
                            self.items[i].group_size = new_group_size;
                        }
                        if gap_after == 0 && i + 2 < self.items.len() {
                            // New item is adjacent to successor - join groups
                            let new_idx = i + 1;
                            let succ_group_size = self.items[i + 2].group_size;
                            let my_group_size = self.items[new_idx].group_size;
                            let merged_size = my_group_size + succ_group_size;
                            // Update the merged group head and tail
                            let group_head = new_idx + 1 - my_group_size as usize;
                            let group_tail = new_idx + succ_group_size as usize;
                            self.items[group_head].group_size = merged_size;
                            if group_tail < self.items.len() {
                                self.items[group_tail].group_size = merged_size;
                            }
                            self.items[new_idx].group_size = merged_size;
                        }
                    }

                    self.total_items += 1;
                    self.direct_access_gen += 1;
                    self.sanity_check();
                    return true;
                }

                cursor = gap_end;
            } else {
                // No gap after this item (it's the last item)
                cursor = item_end;
            }
        }

        // Case 3: Insert after all items (in the back space)
        if new_item_start >= cursor && new_item_end <= self.length as u32 {
            let gap_before = (new_item_start - cursor) as BeltDistance;

            // Check merge with last item
            let last_idx = self.items.len() - 1;
            let can_merge = gap_before == 0
                && self.items[last_idx].stack.item_type == ms.item_type
                && self.items[last_idx].stack.item_count == ms.item_count;

            if can_merge {
                self.items[last_idx].stack.multiplicity += 1;
            } else {
                self.items[last_idx].next_item_dist = Some(gap_before);
                self.items.push_back(BeltItem {
                    stack: ms,
                    next_item_dist: None,
                    group_size: 1,
                });
                // Update group if adjacent
                if gap_before == 0 {
                    let old_last_group_size = self.items[last_idx].group_size;
                    let new_group_size = old_last_group_size + 1;
                    let new_last_idx = self.items.len() - 1;
                    let group_head = last_idx + 1 - old_last_group_size as usize;
                    self.items[group_head].group_size = new_group_size;
                    self.items[last_idx].group_size = new_group_size;
                    self.items[new_last_idx].group_size = new_group_size;
                }
            }
            self.empty_space_back = (self.length as u32 - new_item_end) as BeltDistance;
            self.total_items += 1;
            self.direct_access_gen += 1;
            self.sanity_check();
            return true;
        }

        false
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
        self.total_items -= 1;
        self.empty_space_front = ITEM_SIZE as BeltDistance;
        if front_item.stack.multiplicity == 0 {
            self.pop_front_entry(true).expect(
                "pop_front_entry must succeed: multiplicity was >0 before decrement, \
                 so front entry exists",
            );
        }
        self.direct_access_gen += 1;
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
        let item_size = item.stack.multiplicity as u32 * ITEM_SIZE as u32;
        self.empty_space_front = match item.next_item_dist {
            Some(offset) => {
                (self.empty_space_front as u32 + item_size + offset as u32) as BeltDistance
            }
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
    ///
    /// ## Three-phase execution
    ///
    /// 1. **Output**: items at the front fall off the belt into the sink. Freed space
    ///    becomes a front gap the next item must traverse.
    /// 2. **Advance**: remaining distance moves items forward, closing gaps and
    ///    transferring front space to back space.
    /// 3. **Input**: items from the source drop onto the back of the belt wherever
    ///    there is `ITEM_SIZE` of room. For non-empty belts, that room was earned by
    ///    phases 1–2. For empty belts, one immediate placement is allowed plus
    ///    `total_distance / ITEM_SIZE` earned slots (see module docs).
    pub fn run_with_endpoints(&mut self, ticks: Ticks, mut endpoints: BeltEndpoints<'_>) -> bool {
        self.run_gen += 1;
        self.last_run_front_consumed = 0;
        self.last_run_back_added = 0;

        let total_distance = ticks * self.speed as u32;

        let mut distance_remaining = total_distance;
        let mut transferred = false;
        self.output_blocked = false;

        if !endpoints.output.is_disconnected() {
            let (consumed, blocked) =
                self.drain_to_output(distance_remaining, &mut endpoints.output);
            self.output_blocked = blocked;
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

        // Phase 3: Input — items drop from the source onto the belt's back.
        //
        // Non-empty belts: back space was earned by phases 1-2 (items advancing
        // forward opens room at the back). Offer it all. Sub-ITEM_SIZE remainders
        // persist across ticks, so space accumulates correctly at any speed.
        //
        // Empty belts: back space = length (not earned by movement). Allow:
        //   1 immediate placement  (back of belt has room for an item)
        //   + total_distance / ITEM_SIZE  (room earned by this run)
        // After the first item drops in the belt is non-empty, and subsequent
        // placements are governed by the normal back-space rules above.
        let input_space: BeltDistance = if self.items.is_empty() {
            let immediate: u32 = if total_back_space >= ITEM_SIZE { 1 } else { 0 };
            let from_distance = total_distance / ITEM_SIZE as u32;
            let max_slots = immediate + from_distance;
            (max_slots * ITEM_SIZE as u32).min(total_back_space as u32) as BeltDistance
        } else {
            total_back_space
        };

        if self.apply_input_connection(input_space, endpoints.input, endpoints.stack_size_config) {
            transferred = true;
        }

        // Restore empty belt invariant (front = back = length) if the belt is
        // still empty after the input phase — the hopper had nothing to give,
        // or no source is attached.
        if self.items.is_empty() {
            self.empty_space_front = self.length;
            self.empty_space_back = self.length;
        }

        self.sanity_check();

        transferred
    }

    fn drain_to_output(
        &mut self,
        mut distance_to_move: u32,
        output: &mut SinkEndpoint<'_>,
    ) -> (u32, bool) {
        // Early exit for empty belts - no items to drain, no space changes needed.
        if self.items.is_empty() {
            return (0, false);
        }

        let mut consumed = 0u32;
        let mut blocked = false;

        loop {
            // Phase 1: spend movement closing any leading gap before we can present a stack.
            // Note: Uses `<` (not `<=`) so that when distance == gap, the gap is fully
            // consumed and the item lands exactly at the front (empty_space_front = 0).
            if self.empty_space_front > 0 && distance_to_move > 0 {
                if distance_to_move < self.empty_space_front as u32 {
                    self.empty_space_front =
                        (self.empty_space_front as u32 - distance_to_move) as BeltDistance;
                    self.empty_space_back =
                        (self.empty_space_back as u32 + distance_to_move) as BeltDistance;
                    consumed += distance_to_move;
                    break;
                }

                distance_to_move -= self.empty_space_front as u32;
                self.empty_space_back =
                    (self.empty_space_back as u32 + self.empty_space_front as u32) as BeltDistance;
                consumed += self.empty_space_front as u32;
                self.empty_space_front = 0;
                continue;
            }

            let Some(front_snapshot) = self.items.front() else {
                break;
            };

            let multiplicity = front_snapshot.stack.multiplicity;
            let stack = Stack {
                item_type: front_snapshot.stack.item_type,
                item_count: front_snapshot.stack.item_count,
            };

            let at_front = self.empty_space_front == 0;
            let max_by_distance = if at_front {
                // Head item is at position 0 and can always exit regardless of
                // belt speed. Additional items behind it still need distance to
                // reach position 0.
                (distance_to_move / ITEM_SIZE as u32).max(1)
            } else {
                distance_to_move / ITEM_SIZE as u32
            };

            if max_by_distance == 0 {
                // No items can be drained this tick because the remaining distance
                // is less than ITEM_SIZE and no item is at the front yet. We do NOT
                // modify the belt state here - the remaining distance will be handled
                // by advance_without_connections which properly compresses gaps.
                break;
            }

            // Phase 2: try to deliver stacks to the output connection one at a time.
            let limit = max_by_distance.min(multiplicity as u32);
            let mut accepted_count = 0u32;
            let mut partial_leftover = 0u16;
            for _ in 0..limit {
                let leftover = output.try_accept_stack(&stack).unwrap();
                if leftover == 0 {
                    accepted_count += 1;
                } else {
                    if leftover < stack.item_count {
                        // Partial acceptance: storage merged some items but couldn't
                        // place the remainder. The consumed portion is already in the
                        // sink; the leftover stays on the belt.
                        partial_leftover = leftover;
                    }
                    blocked = true;
                    break;
                }
            }

            if accepted_count == 0 && partial_leftover == 0 {
                break;
            }

            self.total_items -= accepted_count as u16;
            self.last_run_front_consumed += accepted_count as u16;

            let moved = accepted_count * ITEM_SIZE as u32;
            consumed += moved;
            distance_to_move = distance_to_move.saturating_sub(moved);

            if partial_leftover > 0 {
                // One stack was partially consumed. The front entry still has
                // (multiplicity - accepted_count) stacks at the original item_count,
                // but one of them now only has `partial_leftover` items.
                let remaining = multiplicity as u32 - accepted_count;
                if remaining == 1 {
                    // Simple case: just shrink the single remaining stack.
                    if let Some(front_item) = self.items.front_mut() {
                        front_item.stack.multiplicity = 1;
                        front_item.stack.item_count = partial_leftover;
                    }
                } else {
                    // Split: the back (remaining - 1) stacks keep original item_count,
                    // and one partial stack goes in front of them.
                    if let Some(front_item) = self.items.front_mut() {
                        front_item.stack.multiplicity = (remaining - 1) as u16;
                    }
                    self.items.push_front(BeltItem {
                        stack: MultiStack::with_multiplicity(stack.item_type, partial_leftover, 1),
                        next_item_dist: Some(0),
                        group_size: 1,
                    });
                }
                self.empty_space_front = (self.empty_space_front as u32
                    + accepted_count * ITEM_SIZE as u32)
                    as BeltDistance;
                break;
            }

            if accepted_count < multiplicity as u32 {
                if let Some(front_item) = self.items.front_mut() {
                    front_item.stack.multiplicity -= accepted_count as u16;
                }

                // The removed items free up space at the front of the belt.
                // Items in a multi-stack are contiguous; when we remove from the front,
                // the next item must travel ITEM_SIZE distance to reach position 0.
                self.empty_space_front = (self.empty_space_front as u32
                    + accepted_count * ITEM_SIZE as u32)
                    as BeltDistance;

                break;
            }

            self.pop_front_entry(false);
            if self.items.is_empty() {
                self.empty_space_back = self.length;
                break;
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
        if distance <= self.empty_space_front as u32 {
            self.empty_space_front = (self.empty_space_front as u32 - distance) as BeltDistance;
            self.empty_space_back = (self.empty_space_back as u32 + distance) as BeltDistance;
            (0, distance)
        } else {
            let consumed = self.empty_space_front as u32;
            self.empty_space_back = (self.empty_space_back as u32 + consumed) as BeltDistance;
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
        group_size: u16,
        tail_next_dist: Option<Option<BeltDistance>>,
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

        // Always operate on the front group (index 0). Merges and removes shift
        // subsequent items forward, so the next group to process is always at 0.
        while distance_to_move > 0 && !self.items.is_empty() {
            let group_size = self.items[0].group_size;
            let group_tail_index = (group_size as usize) - 1;

            // The tail tells us how far the next physical group sits from the head group.
            let distance_to_next = match self.items[group_tail_index].next_item_dist {
                Some(dist) => dist as u32,
                None => break,
            };

            if distance_to_next > distance_to_move {
                if let Some(tail) = self.items.get_mut(group_tail_index) {
                    tail.next_item_dist =
                        Some((distance_to_next - distance_to_move) as BeltDistance);
                }
                self.empty_space_back =
                    (self.empty_space_back as u32 + distance_to_move) as BeltDistance;
                break;
            }

            distance_to_move -= distance_to_next;
            self.empty_space_back =
                (self.empty_space_back as u32 + distance_to_next) as BeltDistance;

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
                        0,
                        group_tail_index,
                        group_size,
                        Some(tail_next_dist),
                    );
                } else {
                    // The first item grows to include the surviving trailing stacks.
                    let new_tail_index = next_group_start + remaining as usize - 1;
                    let new_group_size = group_size + remaining;
                    self.update_group_metadata(
                        0,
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
                self.update_group_metadata(0, new_tail_index, new_group_size, Some(tail_next_dist));
            }
        }
    }

    fn apply_input_connection(
        &mut self,
        total_space: BeltDistance,
        input: Option<&mut dyn BeltSource>,
        config: &StackSizeConfig,
    ) -> bool {
        let Some(source) = input else {
            self.empty_space_back += total_space;
            return false;
        };

        // Calculate available slots from back space, capped by remaining item capacity.
        let max_items = self.length / ITEM_SIZE;
        let remaining_capacity = max_items.saturating_sub(self.total_items);
        let available_slots = (total_space / ITEM_SIZE).min(remaining_capacity);
        if available_slots == 0 {
            self.empty_space_back += total_space;
            return false;
        }

        // Track if belt was empty - affects how we handle leftover space
        let was_empty = self.items.is_empty();

        let stacks = source.pull_for_belt(available_slots as u32, config);
        let received = !stacks.is_empty();
        let used_slots: u16 = stacks.iter().map(|s| s.multiplicity).sum();

        // Track whether this is the first item being appended.
        // The first item gets the full gap from the existing tail to the back entrance.
        // Subsequent items are placed immediately adjacent (gap = 0).
        //
        // The gap must account for ALL items being placed in this batch, not just the
        // first stack — otherwise the gap is too large and items extend past belt length.
        let consumed_space = used_slots * ITEM_SIZE;
        let mut is_first_append = true;
        for stack in stacks {
            if is_first_append && !self.items.is_empty() {
                // Set the gap for the first appended item: the distance from
                // the existing tail to the back entrance of the belt.
                self.empty_space_back = total_space.saturating_sub(consumed_space);
            }
            is_first_append = false;
            self.append_stack_from_connection(stack);
        }

        let leftover = total_space.saturating_sub(consumed_space);

        // Handle leftover space based on how items were placed:
        if !received {
            // No items received, restore all the space
            self.empty_space_back += leftover;
        } else if was_empty {
            // Empty-belt fast path may append multiple stacks in one run.
            // Keep front space consistent with the full occupied block, not just
            // the first appended stack (which append_stack_from_connection sets).
            self.empty_space_front = self.length.saturating_sub(consumed_space);
            // empty_space_back remains 0 (newest item is at the back entrance).
            // Any unconsumed `total_space` still corresponds to front travel room.
        } else {
            // Items were placed at back with a gap from existing tail.
            // The leftover was incorporated into next_item_dist (the gap),
            // so empty_space_back should remain 0.
        }

        received
    }

    fn append_stack_from_connection(&mut self, stack: MultiStack) {
        self.last_run_back_added += stack.multiplicity;
        self.total_items += stack.multiplicity;

        if self.items.is_empty() {
            // Empty belt: item enters at the back and must travel to reach the front.
            // This matches add_item behavior - items don't teleport to the front.
            let occupied_space = stack.multiplicity as u32 * ITEM_SIZE as u32;
            self.empty_space_front = (self.length as u32 - occupied_space) as BeltDistance;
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

    /// Returns the total number of individual items on the belt (sum of multiplicities).
    pub fn item_count(&self) -> usize {
        self.total_items as usize
    }

    /// Returns the empty space at the front of the belt.
    pub fn empty_space_front(&self) -> BeltDistance {
        self.empty_space_front
    }

    /// Returns the empty space at the back of the belt.
    pub fn empty_space_back(&self) -> BeltDistance {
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
    pub(crate) fn is_freely_flowing(&self, ticks: Ticks) -> bool {
        let distance = ticks * self.speed as u32;
        distance <= self.empty_space_front as u32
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
        let ticks = (self.empty_space_front as u32).div_ceil(self.speed as u32);
        Some(ticks as Ticks)
    }

    /// Calculates how many ticks until empty_space_back reaches at least ITEM_SIZE.
    ///
    /// This is used for wake scheduling when the belt needs to pull items from
    /// an input source (storage, factory, etc.). The belt can only pull items when
    /// it has at least ITEM_SIZE of back space.
    ///
    /// Returns None if the belt is full (no room for more items).
    fn ticks_until_back_space_available(&self) -> Option<Ticks> {
        let max_items = self.length / ITEM_SIZE;
        if self.total_items >= max_items {
            return None; // Belt full, can't accept more items
        }

        if self.empty_space_back >= ITEM_SIZE {
            return Some(1); // Already have space, wake next tick
        }

        // Back space grows as items move forward at belt speed.
        // Calculate ticks needed to accumulate ITEM_SIZE of back space.
        let deficit = ITEM_SIZE - self.empty_space_back;
        let ticks = (deficit as u32).div_ceil(self.speed as u32) as Ticks;
        Some(ticks.max(1))
    }

    // ========================================================================
    // Batch Classification and Execution
    // ========================================================================

    /// Quick classification based only on belt state (no endpoint info).
    ///
    /// Used as the first step in batch classification to quickly bucket belts
    /// before considering endpoint configuration.
    pub(crate) fn basic_state(&self) -> BeltBasicState {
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
    /// Belts compact front-to-back: the head group is guaranteed contiguous,
    /// so the first gap (if any) is at the head group's tail boundary. This
    /// makes the check O(1) — just inspect the head group tail's `next_item_dist`.
    pub(crate) fn needs_compaction(&self) -> bool {
        let Some(head) = self.items.front() else {
            return false;
        };
        let tail_idx = head.group_size as usize - 1;
        self.items[tail_idx].next_item_dist.is_some()
    }

    /// Returns true if the belt cannot accept any more items.
    ///
    /// A belt is full when `item_count >= max_items` where `max_items = length / ITEM_SIZE`.
    pub(crate) fn is_full(&self) -> bool {
        let max_items = self.length / ITEM_SIZE;
        self.total_items >= max_items
    }

    /// Classify belt for batch execution based on state and endpoint availability.
    ///
    /// This is the core classification logic shared by batch and single classification.
    pub(crate) fn classify(&self, has_input: bool, has_output: bool) -> BeltBatchClassification {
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
                } else if has_input && !self.is_full() {
                    // Items at front with no output, but has an input source
                    // and room for more items. Route through endpoint run so
                    // the belt continues pulling from its source until full.
                    BeltBatchClassification::NeedsEndpointRun
                } else if self.needs_compaction() {
                    // Items have gaps - continue running to compact them
                    BeltBatchClassification::CanAdvanceInternal
                } else {
                    // Fully compacted and either:
                    // - No output and no input, or
                    // - No output and full (nothing to pull even with input)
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
        self.run_gen += 1;
        self.last_run_front_consumed = 0;
        self.last_run_back_added = 0;

        let snapshot = BeltStateSnapshot::capture(self);
        let distance = ticks * self.speed as u32;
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
    pub(crate) fn advance_freely_flowing(
        &mut self,
        ticks: Ticks,
        current_tick: Ticks,
    ) -> BeltAdvanceResult {
        self.run_gen += 1;
        self.last_run_front_consumed = 0;
        self.last_run_back_added = 0;

        let snapshot = BeltStateSnapshot::capture(self);
        let distance = ticks * self.speed as u32;

        // Fast-path: just update the two integers (no group collision possible)
        debug_assert!(
            distance <= self.empty_space_front as u32,
            "advance_freely_flowing called with distance > empty_space_front"
        );
        self.empty_space_front = (self.empty_space_front as u32 - distance) as BeltDistance;
        self.empty_space_back = (self.empty_space_back as u32 + distance) as BeltDistance;

        snapshot.into_advance_result(self, current_tick)
    }

    /// Compute next absolute wake tick based on current belt state.
    ///
    /// The wake tick considers both:
    /// - When items reach the front (for output/drain)
    /// - When back space becomes available (for input/pull)
    ///
    /// Returns `TICK_NEVER` if belt is empty (wait for upstream event).
    fn compute_next_wake(&self, current_tick: Ticks) -> Ticks {
        let Some(ticks_until_front) = self.ticks_until_front_accessible() else {
            return TICK_NEVER; // Empty belt, wait for upstream event
        };

        let ticks_until_back = self.ticks_until_back_space_available();

        match (ticks_until_front, ticks_until_back) {
            // Items at front, belt full - wake next tick to attempt drain.
            // If no output, the caller (batch execution) will classify as stalled.
            (0, None) => current_tick + 1,
            // Items at front, wait for back space to pull more items
            (0, Some(t)) => current_tick + t,
            // Belt full (no input room), wake when items reach front for output
            (t, None) => current_tick + t,
            // Both input and output possible - wake on whichever is sooner
            (front_t, Some(back_t)) => current_tick + front_t.min(back_t),
        }
    }

    /// Lazy execution with external sleep state (SoA pattern).
    ///
    /// Computes elapsed ticks since `last_computed_tick` and fast-forwards the belt
    /// state accordingly.
    ///
    /// The caller is responsible for updating `last_computed_tick` in `BeltSleepArrays`
    /// after calling this method.
    ///
    /// Returns updated state in BeltRunResult. Caller should use the event flags
    /// (item_newly_at_front, space_newly_at_back) to wake downstream/upstream components.
    pub(crate) fn run_lazy(
        &mut self,
        endpoints: BeltEndpoints<'_>,
        current_tick: Ticks,
        last_computed_tick: Ticks,
    ) -> BeltRunResult {
        // Compute elapsed ticks for lazy fast-forward
        let elapsed_ticks = current_tick.saturating_sub(last_computed_tick).max(1);

        let snapshot = BeltStateSnapshot::capture(self);
        let transferred = self.run_with_endpoints(elapsed_ticks, endpoints);

        snapshot.into_run_result(self, current_tick, transferred)
    }

    /// Returns an iterator over the belt items as (stack, next_item_dist, group_size) tuples.
    /// Used for serialization.
    pub fn items_iter(&self) -> impl Iterator<Item = (&MultiStack, Option<BeltDistance>, u16)> {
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
        let mut distance_from_front: u32 = self.empty_space_front as u32;
        self.items.iter().map(move |item| {
            let pos = BeltItemPosition {
                item_type: item.stack.item_type,
                item_count: item.stack.item_count,
                distance_from_front: distance_from_front as BeltDistance,
                multiplicity: item.stack.multiplicity as u32,
            };
            // Advance distance: item occupies (multiplicity * ITEM_SIZE), then gap to next
            distance_from_front += item.stack.multiplicity as u32 * ITEM_SIZE as u32;
            if let Some(gap) = item.next_item_dist {
                distance_from_front += gap as u32;
            }
            pos
        })
    }

    /// Creates a belt with pre-populated state. Used for deserialization.
    /// Each item is a tuple of (stack, next_item_dist). Group sizes are
    /// auto-computed from the `next_item_dist` adjacency pattern.
    pub fn with_state(
        length: BeltDistance,
        speed: BeltSpeed,
        empty_space_front: BeltDistance,
        empty_space_back: BeltDistance,
        items: Vec<(MultiStack, Option<BeltDistance>)>,
    ) -> Self {
        let mut belt_items: VecDeque<BeltItem> = items
            .into_iter()
            .map(|(stack, next_item_dist)| BeltItem {
                stack,
                next_item_dist,
                group_size: 1,
            })
            .collect();

        // Auto-compute group_size from next_item_dist adjacency.
        let len = belt_items.len();
        let mut idx = 0;
        while idx < len {
            let mut tail = idx;
            while tail + 1 < len && belt_items[tail].next_item_dist == Some(0) {
                tail += 1;
            }
            let group_size = (tail - idx + 1) as u16;
            for item in &mut belt_items.make_contiguous()[idx..=tail] {
                item.group_size = group_size;
            }
            idx = tail + 1;
        }

        let total_items: u16 = belt_items.iter().map(|i| i.stack.multiplicity).sum();

        let belt = Self {
            length,
            speed,
            items: belt_items,
            empty_space_front,
            empty_space_back,
            output_blocked: false,
            total_items,
            direct_access_gen: 0,
            run_gen: 0,
            last_run_front_consumed: 0,
            last_run_back_added: 0,
        };
        belt.sanity_check();
        belt
    }

    // ========================================================================
    // Extend / Shrink
    // ========================================================================

    /// Extends the belt from the back (source end), adding empty space.
    pub fn extend_back(&mut self, amount: u32) {
        let amt = amount as BeltDistance;
        self.length += amt;
        if self.items.is_empty() {
            // Empty belt invariant: both equal length
            self.empty_space_front = self.length;
            self.empty_space_back = self.length;
        } else {
            self.empty_space_back += amt;
        }
        self.direct_access_gen += 1;
    }

    /// Extends the belt from the front (sink end), adding empty space.
    pub fn extend_front(&mut self, amount: u32) {
        let amt = amount as BeltDistance;
        self.length += amt;
        if self.items.is_empty() {
            self.empty_space_front = self.length;
            self.empty_space_back = self.length;
        } else {
            self.empty_space_front += amt;
        }
        self.direct_access_gen += 1;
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
        let amt = amount as BeltDistance;
        assert!(
            amt < self.length,
            "Cannot shrink belt by {} when length is {}",
            amount,
            self.length
        );
        self.length -= amt;

        if amt <= self.empty_space_back {
            self.empty_space_back -= amt;
            self.direct_access_gen += 1;
            return vec![];
        }

        let mut remaining: u32 = amount - self.empty_space_back as u32;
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

            let item_total_space = item.stack.multiplicity as u32 * ITEM_SIZE as u32;

            if remaining >= item_total_space {
                // Remove entire item with space to spare
                remaining -= item_total_space;
                displaced.push(item.stack);

                // Consume the gap from the predecessor
                if let Some(new_last) = self.items.back_mut() {
                    if let Some(gap) = new_last.next_item_dist {
                        let gap32 = gap as u32;
                        if remaining >= gap32 {
                            remaining -= gap32;
                            new_last.next_item_dist = None;
                        } else {
                            new_last.next_item_dist = Some((gap32 - remaining) as BeltDistance);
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
                let stacks_to_remove = remaining.div_ceil(ITEM_SIZE as u32);
                let space_removed = stacks_to_remove * ITEM_SIZE as u32;
                let overhang = (space_removed - remaining) as BeltDistance;

                displaced.push(MultiStack::with_multiplicity(
                    item.stack.item_type,
                    item.stack.item_count,
                    stacks_to_remove as u16,
                ));

                let remaining_multiplicity = item.stack.multiplicity as u32 - stacks_to_remove;
                if remaining_multiplicity > 0 {
                    // Check if predecessor is contiguous (was in same group before pop)
                    let new_gs = if self
                        .items
                        .back()
                        .is_some_and(|pred| pred.next_item_dist == Some(0))
                    {
                        let pred_gs = self.items.back().unwrap().group_size;
                        pred_gs + 1
                    } else {
                        1
                    };

                    // Put back the surviving portion
                    self.items.push_back(BeltItem {
                        stack: MultiStack::with_multiplicity(
                            item.stack.item_type,
                            item.stack.item_count,
                            remaining_multiplicity as u16,
                        ),
                        next_item_dist: None,
                        group_size: new_gs,
                    });

                    // Update group head and predecessor if re-merging
                    if new_gs > 1 {
                        let len = self.items.len();
                        let head_idx = len - new_gs as usize;
                        self.items[head_idx].group_size = new_gs;
                        // Predecessor (len-2) also needs the new group_size
                        self.items[len - 2].group_size = new_gs;
                    }

                    self.empty_space_back = overhang;
                } else {
                    // div_ceil consumed the entire item — handle predecessor gap
                    self.empty_space_back = overhang;
                    if let Some(new_last) = self.items.back_mut() {
                        self.empty_space_back += new_last.next_item_dist.take().unwrap_or(0);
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

        let lost: u16 = displaced.iter().map(|d| d.multiplicity).sum();
        self.total_items -= lost;

        self.direct_access_gen += 1;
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
        let amt = amount as BeltDistance;
        assert!(
            amt < self.length,
            "Cannot shrink belt by {} when length is {}",
            amt,
            self.length
        );
        self.length -= amt;

        if amount <= self.empty_space_front as u32 {
            self.empty_space_front -= amt;
            self.direct_access_gen += 1;
            return vec![];
        }

        let mut remaining: u32 = amount - self.empty_space_front as u32;
        self.empty_space_front = 0;
        let mut displaced = Vec::new();

        // Remove items from the front until we've consumed enough space
        while remaining > 0 {
            let Some(item) = self.items_pop_front() else {
                self.empty_space_front = self.length;
                self.empty_space_back = self.length;
                break;
            };

            let item_total_space = item.stack.multiplicity as u32 * ITEM_SIZE as u32;

            if remaining >= item_total_space {
                // Remove entire item with space to spare
                remaining -= item_total_space;
                displaced.push(item.stack);

                // Consume the gap after this item
                if let Some(gap) = item.next_item_dist {
                    let gap32 = gap as u32;
                    if remaining >= gap32 {
                        remaining -= gap32;
                    } else {
                        self.empty_space_front = (gap32 - remaining) as BeltDistance;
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
                let stacks_to_remove = remaining.div_ceil(ITEM_SIZE as u32);
                let space_removed = stacks_to_remove * ITEM_SIZE as u32;
                let overhang = (space_removed - remaining) as BeltDistance;

                displaced.push(MultiStack::with_multiplicity(
                    item.stack.item_type,
                    item.stack.item_count,
                    stacks_to_remove as u16,
                ));

                let remaining_multiplicity = item.stack.multiplicity as u32 - stacks_to_remove;
                if remaining_multiplicity > 0 {
                    // Check if successor is contiguous (was in same group before pop)
                    let new_gs = if item.next_item_dist == Some(0) {
                        if let Some(succ) = self.items.front() {
                            succ.group_size + 1
                        } else {
                            1
                        }
                    } else {
                        1
                    };

                    // Put back the surviving portion
                    self.items.push_front(BeltItem {
                        stack: MultiStack::with_multiplicity(
                            item.stack.item_type,
                            item.stack.item_count,
                            remaining_multiplicity as u16,
                        ),
                        next_item_dist: item.next_item_dist,
                        group_size: new_gs,
                    });

                    // Update group tail and successor if re-merging
                    if new_gs > 1 {
                        let tail_idx = new_gs as usize - 1;
                        self.items[tail_idx].group_size = new_gs;
                        // Successor (index 1) also needs the new group_size
                        self.items[1].group_size = new_gs;
                    }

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

        let lost: u16 = displaced.iter().map(|d| d.multiplicity).sum();
        self.total_items -= lost;

        self.direct_access_gen += 1;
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
        let computed_total_items: u16 = self.items.iter().map(|i| i.stack.multiplicity).sum();
        debug_assert_eq!(
            self.total_items, computed_total_items,
            "total_items cache out of sync: cached={}, actual={}",
            self.total_items, computed_total_items
        );

        let occupied_length = computed_total_items as u32 * ITEM_SIZE as u32;
        debug_assert!(occupied_length <= self.length as u32);

        if self.items.is_empty() {
            debug_assert_eq!(self.empty_space_front, self.length);
            debug_assert_eq!(self.empty_space_back, self.length);
            return;
        }

        debug_assert!(
            self.empty_space_front as u32 + self.empty_space_back as u32 <= self.length as u32
        );

        let mut cur_pos: u32 = self.empty_space_front as u32;
        for item in self.items.iter() {
            cur_pos += item.stack.multiplicity as u32 * ITEM_SIZE as u32;
            if let Some(distance) = item.next_item_dist {
                cur_pos += distance as u32;
            }
            // Check this BEFORE the subtraction below to avoid overflow
            debug_assert!(
                cur_pos <= self.length as u32,
                "Belt item extends beyond belt length: cur_pos={}, length={}",
                cur_pos,
                self.length
            );
            if item.next_item_dist.is_none() {
                debug_assert_eq!(self.length as u32 - cur_pos, self.empty_space_back as u32);
            }
        }

        debug_assert_eq!(cur_pos + self.empty_space_back as u32, self.length as u32);

        // === Group structure invariants ===
        // Walk items by group, validating group_size and next_item_dist semantics.
        // Note: intermediate group_size values may be stale (intentional O(1)
        // optimization — only head and tail are maintained). We assert head and tail only.
        let len = self.items.len();
        let mut idx = 0;
        while idx < len {
            let group_size = self.items[idx].group_size as usize;
            debug_assert!(group_size > 0, "group_size must be positive at index {idx}");
            debug_assert!(
                idx + group_size <= len,
                "group at index {idx} with group_size={group_size} extends beyond items (len={len})"
            );

            let tail_idx = idx + group_size - 1;

            // Tail group_size must match head
            debug_assert_eq!(
                self.items[tail_idx].group_size as usize, group_size,
                "group tail at {tail_idx} has group_size={}, expected {group_size} (head at {idx})",
                self.items[tail_idx].group_size
            );

            // Internal items (non-tail) must have next_item_dist == Some(0)
            for inner in idx..tail_idx {
                debug_assert_eq!(
                    self.items[inner].next_item_dist,
                    Some(0),
                    "internal item at index {inner} (group head={idx}, group_size={group_size}) \
                     has next_item_dist={:?}, expected Some(0)",
                    self.items[inner].next_item_dist
                );
            }

            // Tail next_item_dist: Some(d > 0) for non-last groups, None for last item
            if tail_idx == len - 1 {
                debug_assert_eq!(
                    self.items[tail_idx].next_item_dist, None,
                    "last item at index {tail_idx} must have next_item_dist=None, \
                     got {:?}",
                    self.items[tail_idx].next_item_dist
                );
            } else {
                debug_assert!(
                    self.items[tail_idx].next_item_dist.is_some_and(|d| d > 0),
                    "group tail at index {tail_idx} (non-last) must have next_item_dist=Some(d > 0), \
                     got {:?}",
                    self.items[tail_idx].next_item_dist
                );
            }

            idx += group_size;
        }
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
/// - Item types are shown using characters from a fixed character pool
///   (item type 0 → 'a', item type 1 → 'b', etc.)
///
/// # Examples
///
/// ```
/// # use factory_core::logistics::Belt;
/// # use factory_types::{BeltDistance, BeltSpeed, ITEM_SIZE};
/// // Empty 8-slot belt
/// let belt = Belt::new((ITEM_SIZE * 8) as BeltDistance, ITEM_SIZE as BeltSpeed);
/// assert_eq!(format!("{}", belt), "F<[ _ _ _ _ _ _ _ _ ]");
/// ```
impl fmt::Display for Belt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let num_slots = (self.length / ITEM_SIZE) as usize;
        let mut slots: Vec<char> = vec!['_'; num_slots];

        // Fill in items from positions
        for pos in self.item_positions() {
            let slot_idx = (pos.distance_from_front as u32 / ITEM_SIZE as u32) as usize;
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
    use crate::logistics::belt_endpoints::SinkEndpoint;

    use crate::logistics::buffer::{BufferFilter, InputItemBuffer, OutputItemBuffer};
    use crate::logistics::config::{SlotLimitConfig, StackSizeConfig};
    use factory_types::SlotLimitConfigId;

    fn sample_stack(id: u16) -> Stack {
        Stack::new(id, 1)
    }

    fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
        Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
    }

    fn slot_distance(slots: u32) -> BeltDistance {
        (slots * ITEM_SIZE as u32) as BeltDistance
    }

    fn ticks_for_distance(belt: &Belt, distance: impl Into<u32>) -> Ticks {
        let d = distance.into();
        if d == 0 {
            0
        } else {
            Ticks::from(d.div_ceil(belt.speed() as u32))
        }
    }

    fn run_distance(belt: &mut Belt, distance: impl Into<u32>) {
        let config = StackSizeConfig::default();
        let ticks = ticks_for_distance(belt, distance.into());
        if ticks > 0 {
            belt.run_with_endpoints(ticks, BeltEndpoints::disconnected(&config));
        }
    }

    // =========================================================================
    // Panic/Validation Tests
    // =========================================================================

    #[test]
    #[should_panic(expected = "Belt speed must be greater than 0")]
    fn belt_speed_zero_panics() {
        Belt::new(256 as BeltDistance, 0);
    }

    #[test]
    #[should_panic(expected = "cannot exceed ITEM_SIZE")]
    fn belt_speed_over_item_size_panics() {
        Belt::new(256 as BeltDistance, (ITEM_SIZE + 1) as BeltSpeed);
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
        assert_eq!(
            belt.empty_space_front,
            belt.length - ITEM_SIZE as BeltDistance
        );
        assert_eq!(belt.empty_space_back, 0);

        let head = belt.items.front().expect("item present");
        assert_eq!(head.stack.item_type, 42);
        assert_eq!(head.stack.item_count, 1);
        assert_eq!(head.group_size, 1);
        assert_eq!(head.next_item_dist, None);

        let steps_to_front = belt.length as u32 - ITEM_SIZE as u32;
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
        let config = StackSizeConfig::default();
        let slot_limit = SlotLimitConfig::new(10);
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        let mut connection =
            OutputItemBuffer::new(SlotLimitConfigId(0), 3, BufferFilter::Typed(42));

        assert!(connection.accept_multistack(&MultiStack::new(42, 6), &slot_limit));

        // At speed=ITEM_SIZE on an empty belt: 1 immediate + 1 from distance = 2 slots.
        // Both output batches (2 stacks of item_count=3) are pulled in 1 tick.
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut connection as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        let stack = Stack::new(7, 2);

        assert!(belt.add_item(stack));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(stack));

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);

        let slot_limit = SlotLimitConfig::new(3);
        let mut connection = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(7));

        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut connection,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(connection.buffered_item_count(), 2);
        assert_eq!(belt.item_count(), 1);

        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(connection.buffered_item_count(), 2);
        assert_eq!(belt.item_count(), 1);
    }

    #[test]
    fn slow_belt_drains_item_at_front() {
        let config = StackSizeConfig::default();
        // Belt speed < ITEM_SIZE: item at front should drain on the very next tick.
        let speed: BeltSpeed = 10;
        let mut belt = Belt::new((5 * ITEM_SIZE) as BeltDistance, speed);

        assert!(belt.add_item(sample_stack(1)));
        // Move item to the front
        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);

        // Now run 1 tick with an output connection — item should drain.
        let slot_limit = SlotLimitConfig::new(10);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(
            output.buffered_item_count(),
            1,
            "slow belt should drain head item in 1 tick"
        );
        assert_eq!(belt.item_count(), 0);
    }

    #[test]
    fn slow_belt_drains_multistack_one_per_item_size() {
        let config = StackSizeConfig::default();
        // With speed < ITEM_SIZE and a multistack, only as many items should drain
        // as the distance budget allows (at least 1 for the head).
        let speed: BeltSpeed = 10;
        let mut belt = Belt::new((10 * ITEM_SIZE) as BeltDistance, speed);

        // Add items with spacing so they merge into a multistack
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(1)));

        // Move everything to the front
        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);

        // Run 1 tick (distance = 10, ITEM_SIZE = 128). Should drain exactly 1 item.
        let slot_limit = SlotLimitConfig::new(10);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(
            output.buffered_item_count(),
            1,
            "should drain exactly 1 item per tick on slow belt"
        );
        assert!(
            belt.item_count() > 0,
            "remaining items should still be on belt"
        );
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
        let initial_spacing = back_space_after_move.saturating_sub(ITEM_SIZE as BeltDistance);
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
        let config = StackSizeConfig::default();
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
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
        assert_eq!(belt.item_count(), 4);
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.items[0].group_size, 4);
        assert_eq!(belt.items[3].next_item_dist, None);
        assert_eq!(belt.empty_space_back, slot_distance(8));
    }

    #[test]
    fn identical_items_merge_into_multiplicity() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(6, 1);
        // Start: empty length-6 belt (speed 1) with two identical stacks that drift together.
        let stack = sample_stack(99);

        assert!(belt.add_item(stack));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack));

        // Compact the belt so the two stacks meet and merge.
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(12, 1);
        // Start: empty length-12 belt (speed 1); insert identical stacks with gaps to confirm full merge.
        let stack = sample_stack(88);

        assert!(belt.add_item(stack));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack));
        run_distance(&mut belt, slot_distance(3));
        assert!(belt.add_item(stack));

        // The identical stacks start life as independent entries with gaps between them.
        assert_eq!(belt.items.len(), 3);
        assert!(belt.items.iter().all(|item| item.stack.multiplicity == 1));
        assert!(belt.items.iter().any(|item| item.next_item_dist.is_some()));

        // Compact the belt so that the three stacks meet and merge into one multiplicity group.
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(14, 1);
        // Start: empty length-14 belt (speed 1) with spaced identical stacks and a distinct trailer.
        let stack_identical = sample_stack(91);
        let stack_other = sample_stack(92);

        assert!(belt.add_item(stack_identical));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(stack_identical));
        run_distance(&mut belt, slot_distance(3));
        assert!(belt.add_item(stack_identical));
        run_distance(&mut belt, slot_distance(4));
        assert!(belt.add_item(stack_other));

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
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(24, 1);
        // Start: empty length-24 belt (speed 1); stage six separated stacks that should collapse into three entries.
        let large_stack = Stack::new(123, 4);
        let small_stack = Stack::new(123, 1);
        // All stacks share item type 123; only their item_count differs.

        // Front block: three size-4 stacks, each separated by one empty slot.
        assert!(belt.add_item(large_stack));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack));

        // Middle block: single size-1 stack with a gap ahead and behind, so it cannot merge by multiplicity.
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(small_stack));

        // Tail block: two more size-4 stacks, again buffered by single-slot gaps.
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack));
        run_distance(&mut belt, slot_distance(2));
        assert!(belt.add_item(large_stack));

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

        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);

        // Add item at back
        assert!(belt.add_item(sample_stack(42)));
        assert_eq!(belt.empty_space_front, slot_distance(3));
        assert_eq!(belt.empty_space_back, 0);

        // Run with disconnected endpoints to let item reach front
        for _ in 0..4 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }

        // Item should be at front (empty_space_front == 0)
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 1);

        // Run many more ticks - item should stay at front, not "run off"
        for _ in 0..20 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(6, ITEM_SIZE as BeltSpeed);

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
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );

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
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }

        // Items should still be there
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.item_count(), 2);

        belt.sanity_check();
    }

    // =========================================================================
    // Group Size Consistency Tests
    // =========================================================================

    /// Regression test: after popping the front item from a group, both head and
    /// tail group_size metadata must be updated so that append_stack_from_connection
    /// can correctly compute the group head index.
    #[test]
    fn group_size_consistency_after_partial_drain() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(6, ITEM_SIZE as BeltSpeed);

        // Build a group of 3 items at the front
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));

        // Compact them at the front
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(belt.items.len(), 3);

        // Verify they're in a group
        assert_eq!(belt.items[0].group_size, 3);
        assert_eq!(belt.items[1].group_size, 3);
        assert_eq!(belt.items[2].group_size, 3);

        // Drain one item via output connection
        let slot_limit = SlotLimitConfig::new(10);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        assert_eq!(output.buffered_item_count(), 1);
        assert_eq!(belt.items.len(), 2);

        // Both head and tail should have updated group_size
        assert_eq!(
            belt.items[0].group_size, 2,
            "head should have updated group_size"
        );
        assert_eq!(
            belt.items[1].group_size, 2,
            "tail should have updated group_size"
        );

        // Feed items from an input connection — must not panic
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(99));
        assert!(input.accept_multistack(&MultiStack::new(99, 1), &slot_limit));

        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );

        belt.sanity_check();
    }

    /// Test group_size consistency through multiple drain/fill cycles.
    /// This catches issues where group_size divergence accumulates.
    #[test]
    fn group_size_consistency_multiple_cycles() {
        let config = StackSizeConfig::default();

        let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);
        let slot_limit = SlotLimitConfig::new(100);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(0));
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(0));

        // Fill input with items to feed (use inc_item_count for OutputItemBuffer)
        for i in 0..20u16 {
            input.inc_item_count(i, 1, &slot_limit);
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
                BeltEndpoints::new(
                    Some(&mut input as &mut dyn BeltSource),
                    SinkEndpoint::Disconnected,
                    &config,
                ),
            );

            // Compact at front
            belt.run_with_endpoints(
                Ticks::from(belt.length),
                BeltEndpoints::disconnected(&config),
            );

            // Drain some items
            if belt.peek_front_stack().is_some() {
                belt.run_with_endpoints(
                    0,
                    BeltEndpoints::new(
                        None,
                        SinkEndpoint::ItemBuffer {
                            buffer: &mut output,
                            config: &slot_limit,
                        },
                        &config,
                    ),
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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);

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
        belt.run_with_endpoints(
            Ticks::from(belt.length),
            BeltEndpoints::disconnected(&config),
        );
        check_invariant(&belt, "after compaction");

        // Drain one item
        let slot_limit = SlotLimitConfig::new(10);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        check_invariant(&belt, "after draining 1 item");

        // Drain another
        belt.run_with_endpoints(
            slot_distance(1) as Ticks,
            BeltEndpoints::disconnected(&config),
        );
        belt.run_with_endpoints(
            0,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );
        // This is where the invariant may be violated!
        check_invariant(&belt, "after draining 2 items");

        // Add item from connection (this would trigger the underflow if invariant broken)
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(99));
        assert!(input.accept_multistack(&MultiStack::new(99, 1), &slot_limit));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );
        check_invariant(&belt, "after adding from connection");
    }

    // =========================================================================
    // item_positions() tests
    // =========================================================================

    #[test]
    fn item_positions_empty_belt() {
        let belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        let positions: Vec<_> = belt.item_positions().collect();
        assert!(positions.is_empty());
    }

    #[test]
    fn item_positions_single_item_at_front() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        belt.add_item(sample_stack(1));
        // Run until item reaches front
        for _ in 0..5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].item_type, 1);
        assert_eq!(positions[0].distance_from_front, 0); // At front
        assert_eq!(positions[0].multiplicity, 1);
    }

    #[test]
    fn item_positions_single_item_mid_belt() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        belt.add_item(sample_stack(42));
        // Run for 2 ticks - item moves 2 slots from back
        belt.run_with_endpoints(2, BeltEndpoints::disconnected(&config));

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].item_type, 42);
        // After 2 ticks, item should be 2 slots from front (3 slots from back)
        assert_eq!(positions[0].distance_from_front, slot_distance(2));
    }

    #[test]
    fn item_positions_multiple_items() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        belt.add_item(sample_stack(1));
        belt.run_with_endpoints(2, BeltEndpoints::disconnected(&config)); // Gap of 2 slots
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
            ITEM_SIZE as BeltSpeed,
            0,                // empty_space_front = 0 (item at front)
            slot_distance(3), // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 2), None)], // multiplicity = 2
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
        let belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);
        assert_eq!(belt.to_string(), "F<[ _ _ _ _ _ _ _ _ ]");
    }

    #[test]
    fn display_single_item_at_front() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);
        belt.add_item(sample_stack(0)); // item_type 0 -> '*'
        // Run until item reaches front
        for _ in 0..8 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }

        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].distance_from_front, 0);
        assert_eq!(belt.to_string(), "F<[ * _ _ _ _ _ _ _ ]");
    }

    #[test]
    fn display_single_item_at_back() {
        let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);
        belt.add_item(sample_stack(0)); // item_type 0 -> '*'

        // Item just added, should be at slot 7 (back)
        let positions: Vec<_> = belt.item_positions().collect();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].distance_from_front, slot_distance(7));
        assert_eq!(belt.to_string(), "F<[ _ _ _ _ _ _ _ * ]");
    }

    #[test]
    fn display_two_items_with_gap() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(8, ITEM_SIZE as BeltSpeed);

        // Add '*' (type 0) at back (slot 7)
        belt.add_item(sample_stack(0));
        // Run 2 ticks: '*' moves from slot 7 to slot 5
        belt.run_with_endpoints(2, BeltEndpoints::disconnected(&config));
        // Add '+' (type 1) at back (slot 7)
        belt.add_item(sample_stack(1));
        // Run 5 ticks: '*' moves to slot 0 (front), '+' moves to slot 2
        belt.run_with_endpoints(5, BeltEndpoints::disconnected(&config));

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
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);

        // Add items with different types, run to front and back up
        for i in 0..5 {
            belt.add_item(sample_stack(i));
            // Run one tick to make room at back
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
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
            ITEM_SIZE as BeltSpeed,
            0,                // empty_space_front = 0 (item at front)
            slot_distance(2), // empty_space_back = 2 slots
            vec![(MultiStack::with_multiplicity(0, 1, 3), None)], // type 0, multiplicity = 3
        );

        // First 3 slots should show '*', last 2 empty
        assert_eq!(belt.to_string(), "F<[ * * * _ _ ]");
    }

    #[test]
    fn display_matches_positions() {
        let config = StackSizeConfig::default();
        // Create a more complex belt state and verify display matches positions
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);

        // Add '^' (type 2) at back (slot 9)
        belt.add_item(sample_stack(2));
        // Run 3 ticks: '^' moves to slot 6
        belt.run_with_endpoints(3, BeltEndpoints::disconnected(&config));
        // Add '&' (type 5) at back (slot 9)
        belt.add_item(sample_stack(5));
        // Run 2 ticks: '^' moves to slot 4, '&' moves to slot 7
        belt.run_with_endpoints(2, BeltEndpoints::disconnected(&config));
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
    // Belt backup/stall tests
    // =========================================================================

    /// Test that a belt with no output connection accumulates items correctly.
    /// Items should back up and fill the belt from front to back.
    #[test]
    fn belt_backs_up_with_no_output() {
        let config = StackSizeConfig::default();
        // Create a 5-slot belt with speed = ITEM_SIZE (1 slot per tick)
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);

        // Add first item
        assert!(belt.add_item(sample_stack(1)));

        // Run until item reaches front
        for _ in 0..5 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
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
                belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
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
        let mut belt = belt_with_slots(3, ITEM_SIZE as BeltSpeed);

        // Fill the belt
        assert!(belt.add_item(sample_stack(1)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(2)));
        run_distance(&mut belt, slot_distance(1));
        assert!(belt.add_item(sample_stack(3)));

        // Belt should now be full (empty_space_back < ITEM_SIZE)
        assert!(
            (belt.empty_space_back as u32) < ITEM_SIZE as u32,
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
        let config = StackSizeConfig::default();
        // Create a belt that can hold 10 items
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);

        // Add multiple items with spaces between them (different types so they don't merge)
        // Each add_item needs space at back, so we run to create space between items
        for i in 1..=5 {
            assert!(
                belt.add_item(sample_stack(i as u16)),
                "failed to add item {}",
                i
            );
            // Run one tick to create space at back for next item
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }

        // Run the belt until items reach the front (but can't exit)
        for _ in 0..15 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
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
            let prev_end = (positions[i - 1].distance_from_front as u32
                + positions[i - 1].multiplicity * ITEM_SIZE as u32)
                as BeltDistance;
            assert_eq!(
                pos.distance_from_front, prev_end,
                "backed up items should be adjacent"
            );
        }
    }

    /// Verify that with_state catches when multiplicity extends beyond belt length.
    ///
    /// This tests that the `cur_pos <= self.length` invariant is enforced at construction.
    #[test]
    #[cfg(feature = "sanity-check")]
    #[should_panic(expected = "Belt item extends beyond belt length")]
    fn sanity_check_catches_multiplicity_overflow() {
        // Create an INVALID belt state where multiplicity extends beyond belt length.
        // Belt: 5 slots (640 length), empty_space_front=256 (2 slots)
        // Item at distance 256 with multiplicity 4 would span [256, 768) - exceeds belt!
        // Panics inside with_state's sanity_check().
        let _belt = Belt::with_state(
            slot_distance(5), // 5 slots = 640
            ITEM_SIZE as BeltSpeed,
            slot_distance(2), // empty_space_front = 256
            0,                // empty_space_back = 0 (invalid!)
            vec![(MultiStack::with_multiplicity(1, 1, 4), None)],
        );
    }

    // =========================================================================
    // place_item_at_position Tests
    // =========================================================================

    #[test]
    fn place_item_empty_belt_at_front() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        assert!(belt.place_item_at_position(sample_stack(1), 0));
        assert_eq!(belt.empty_space_front, 0);
        assert_eq!(
            belt.empty_space_back,
            belt.length - ITEM_SIZE as BeltDistance
        );
        assert_eq!(belt.item_count(), 1);
        belt.sanity_check();
    }

    #[test]
    fn place_item_empty_belt_at_middle() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        let mid = slot_distance(2);
        assert!(belt.place_item_at_position(sample_stack(1), mid));
        assert_eq!(belt.empty_space_front, mid);
        assert_eq!(
            belt.empty_space_back as u32,
            belt.length as u32 - mid as u32 - ITEM_SIZE as u32
        );
        assert_eq!(belt.item_count(), 1);
        belt.sanity_check();
    }

    #[test]
    fn place_item_empty_belt_at_back() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        let back = belt.length - ITEM_SIZE;
        assert!(belt.place_item_at_position(sample_stack(1), back));
        assert_eq!(belt.empty_space_front, back);
        assert_eq!(belt.empty_space_back, 0);
        assert_eq!(belt.item_count(), 1);
        belt.sanity_check();
    }

    #[test]
    fn place_item_rejects_out_of_bounds() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        // Past the end
        assert!(!belt.place_item_at_position(sample_stack(1), belt.length));
        // Partially past the end
        assert!(!belt.place_item_at_position(sample_stack(1), belt.length - ITEM_SIZE + 1));
        assert!(belt.is_empty());
    }

    #[test]
    fn place_item_rejects_overlap() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        // Place first item at slot 2
        assert!(belt.place_item_at_position(sample_stack(1), slot_distance(2)));
        // Try to place at overlapping position
        assert!(!belt.place_item_at_position(sample_stack(2), slot_distance(2)));
        assert_eq!(belt.item_count(), 1);
        belt.sanity_check();
    }

    #[test]
    fn place_item_between_two_existing() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0, // item at front
            0, // item at back
            vec![
                (MultiStack::new(1, 1), Some(slot_distance(3))), // at pos 0, gap of 3 slots
                (MultiStack::new(2, 1), None),                   // at pos 4*ITEM_SIZE
            ],
        );

        // Place item in the gap at slot 2
        assert!(belt.place_item_at_position(sample_stack(3), slot_distance(2)));
        assert_eq!(belt.item_count(), 3);
        belt.sanity_check();
    }

    #[test]
    fn place_item_merges_with_adjacent_same_type() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            slot_distance(4),
            vec![
                (MultiStack::new(1, 1), None), // at pos 0
            ],
        );

        // Place same type adjacent to existing item
        assert!(belt.place_item_at_position(sample_stack(1), ITEM_SIZE));
        // Should merge: multiplicity becomes 2 instead of 2 separate items
        assert_eq!(belt.items.len(), 1);
        assert_eq!(belt.items[0].stack.multiplicity, 2);
        belt.sanity_check();
    }

    #[test]
    fn place_item_before_first_item() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            slot_distance(3), // 3 empty slots at front
            0,
            vec![
                (MultiStack::new(1, 1), Some(0)),
                (MultiStack::new(1, 1), None),
            ],
        );

        // Place at front (slot 0)
        assert!(belt.place_item_at_position(sample_stack(2), 0));
        assert_eq!(belt.empty_space_front, 0);
        belt.sanity_check();
    }

    #[test]
    fn place_item_after_last_item() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 5) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            slot_distance(4), // 4 empty slots at back
            vec![(MultiStack::new(1, 1), None)],
        );

        // Place at last slot
        let last_slot = belt.length - ITEM_SIZE;
        assert!(belt.place_item_at_position(sample_stack(2), last_slot));
        assert_eq!(belt.empty_space_back, 0);
        assert_eq!(belt.item_count(), 2);
        belt.sanity_check();
    }

    #[test]
    fn place_item_merge_with_both_neighbors() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 3) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // at pos 0, gap of 1 slot
                (MultiStack::new(1, 1), None),                            // at pos 2*ITEM_SIZE
            ],
        );

        // Place same type in the gap - should merge with both neighbors
        assert!(belt.place_item_at_position(sample_stack(1), ITEM_SIZE));
        // After merge: single entry with multiplicity 3
        assert_eq!(belt.items.len(), 1);
        assert_eq!(belt.items[0].stack.multiplicity, 3);
        belt.sanity_check();
    }

    // =========================================================================
    // Wake state from `BeltStateSnapshot::into_run_result`
    //
    // The override `output_blocked && has_front_item -> TICK_NEVER` must
    // additionally check that we did NOT just pull (`last_run_back_added > 0`).
    // When we have just pulled, the upstream's buffer had items and likely
    // still has more; we need a self-scheduled wake to keep draining it,
    // because the upstream — if itself output-blocked — only re-engages via
    // its threshold-on-drain, which only fires when WE drain. Without that
    // self-scheduled wake the belt+upstream chain deadlocks.
    //
    // When we did NOT pull, sleeping with TICK_NEVER is correct: the belt is
    // "compressed and idle from its own perspective" (front blocked, nothing
    // came in), so a timed wake from `compute_next_wake` would just busy-wait.
    // The next meaningful wake is event-driven (upstream emit or sink filter
    // change).
    // =========================================================================

    /// We just pulled an item from upstream while front-stalled. The belt
    /// must NOT sleep with TICK_NEVER — the upstream may have more in its
    /// buffer and we need to keep draining it. (Original regression: the
    /// override forced TICK_NEVER unconditionally on `output_blocked &&
    /// has_front_item`, deadlocking the chain when the upstream was also
    /// output-blocked.)
    #[test]
    fn wake_does_not_strand_back_adds_after_pulling_while_output_blocked() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);

        // Place an item at the very front (it will be presented to the sink).
        assert!(belt.add_item(sample_stack(1)));
        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);

        // Sink rejects everything → drain_to_output reports `output_blocked = true`.
        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);

        // Source has items ready to feed in.
        let mut source = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        assert!(source.accept_multistack(&MultiStack::new(1, 1), &slot_limit));

        // run_lazy threads through BeltStateSnapshot::into_run_result.
        let result = belt.run_lazy(
            BeltEndpoints::new(
                Some(&mut source as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            /* current_tick */ 100,
            /* last_computed_tick */ 99,
        );

        assert!(
            result.output_blocked,
            "sink should have rejected everything"
        );
        assert!(
            belt.last_run_back_added() > 0,
            "we should have actually pulled from the source this tick \
             (precondition for the regression)"
        );
        assert_ne!(
            result.wake_at_tick, TICK_NEVER,
            "Belt that just pulled while output-blocked must schedule a timed \
             wake — the upstream may still have items in its buffer, and if it \
             is itself output-blocked, our timed wake is the only thing that \
             keeps the chain alive. See `BeltStateSnapshot::into_run_result`."
        );
    }

    /// When the belt is output-blocked AND didn't pull anything this tick,
    /// `TICK_NEVER` is correct: the belt is idle from its own perspective
    /// (compressed, nothing to push, nothing came in from the back). The
    /// next meaningful wake is event-driven.
    ///
    /// Sub-case 1: belt full at the back — nowhere to put incoming items.
    #[test]
    fn wake_is_tick_never_when_output_blocked_and_full() {
        let config = StackSizeConfig::default();
        // Construct a 2-slot belt fully packed (front=0, back=0, two adjacent stacks).
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 2) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0, // empty_space_front: head item at front
            0, // empty_space_back: full
            vec![
                (MultiStack::new(1, 1), Some(0)), // contiguous with next
                (MultiStack::new(1, 1), None),
            ],
        );
        assert!(belt.is_full());

        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);

        let result = belt.run_lazy(
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            /* current_tick */ 50,
            /* last_computed_tick */ 49,
        );

        assert!(result.output_blocked);
        assert!(belt.is_full());
        assert_eq!(belt.last_run_back_added(), 0, "no pull from a full belt");
        assert_eq!(result.wake_at_tick, TICK_NEVER);
    }

    /// Sub-case 2: belt has back room but the source was empty (or absent).
    /// Nothing came in this tick, so a timed wake would busy-wait — we'd
    /// just check an empty source repeatedly. TICK_NEVER is correct; the
    /// belt re-engages on upstream emit.
    #[test]
    fn wake_is_tick_never_when_output_blocked_and_no_pull_this_tick() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);

        // Item at the very front, plenty of back room.
        assert!(belt.add_item(sample_stack(1)));
        let to_front = belt.empty_space_front;
        run_distance(&mut belt, to_front);
        assert_eq!(belt.empty_space_front, 0);
        assert!(!belt.is_full(), "belt should have back room");

        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);

        // No source — nothing to pull this tick.
        let result = belt.run_lazy(
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            /* current_tick */ 100,
            /* last_computed_tick */ 99,
        );

        assert!(result.output_blocked);
        assert!(!belt.is_full());
        assert_eq!(
            belt.last_run_back_added(),
            0,
            "no source → no back additions this tick"
        );
        assert_eq!(
            result.wake_at_tick, TICK_NEVER,
            "Belt output-blocked at the front with no pull this tick has no \
             productive timed wake — should sleep until event-woken (upstream \
             emit, sink filter change)."
        );
    }

    /// Belt is front-stalled but still has an internal gap. After a
    /// successful pull that creates a gap with the existing items, the
    /// next tick should close the gap (advance), free back room, and
    /// allow another pull. The override must NOT fire because
    /// `needs_compaction()` is true.
    #[test]
    fn wake_keeps_compacting_after_pull_with_gap() {
        let config = StackSizeConfig::default();
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 4) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            (ITEM_SIZE * 2) as BeltDistance,
            vec![
                (MultiStack::new(1, 1), Some(0)),
                (MultiStack::new(1, 1), None),
            ],
        );

        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);
        let mut source = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        assert!(source.accept_multistack(&MultiStack::new(1, 1), &slot_limit));

        let first = belt.run_lazy(
            BeltEndpoints::new(
                Some(&mut source as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            10,
            9,
        );
        assert!(first.output_blocked);
        assert_eq!(belt.last_run_back_added(), 1);
        assert_eq!(belt.item_count(), 3);
        assert_eq!(
            first.wake_at_tick, 11,
            "after pulling into a one-slot gap, compute_next_wake should schedule \
             the compaction/pull retry for the next tick"
        );

        assert!(source.accept_multistack(&MultiStack::new(1, 1), &slot_limit));
        let second = belt.run_lazy(
            BeltEndpoints::new(
                Some(&mut source as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            11,
            10,
        );
        assert!(second.output_blocked);
        assert_eq!(
            belt.last_run_back_added(),
            1,
            "the tick-11 wake should close the gap, create back room, and pull again"
        );
        assert_eq!(belt.item_count(), 4);
        assert_eq!(belt.empty_space_back, 0);
    }

    /// Pull-to-fill: when the belt pulls and the pull EXACTLY fills the
    /// remaining back slot (`empty_space_back` goes from `ITEM_SIZE` → 0 and
    /// the new item merges adjacent into the head group), the belt is
    /// stable and full. `compute_next_wake` would busy-wait at
    /// `current_tick + 1` (the `(0, None)` branch), so the override should
    /// fire — `!needs_compaction()` correctly detects this even though
    /// `last_run_back_added > 0`.
    #[test]
    fn wake_is_tick_never_when_output_blocked_after_pull_to_fill() {
        let config = StackSizeConfig::default();
        // 2-slot belt at speed=ITEM_SIZE. Belt has 1 item at the front (the
        // head item, blocked by a reject-all sink). empty_space_back =
        // ITEM_SIZE — exactly enough for one more pull.
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 2) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,                         // empty_space_front: head at 0
            ITEM_SIZE as BeltDistance, // empty_space_back: room for 1 more
            vec![(MultiStack::new(1, 1), None)],
        );
        assert!(!belt.needs_compaction());
        assert!(!belt.is_full());

        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);
        let mut source = OutputItemBuffer::new(
            SlotLimitConfigId(0),
            1,
            BufferFilter::Typed(1), // same type → will merge
        );
        assert!(source.accept_multistack(&MultiStack::new(1, 1), &slot_limit));

        let result = belt.run_lazy(
            BeltEndpoints::new(
                Some(&mut source as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            10,
            9,
        );

        assert!(result.output_blocked);
        assert!(belt.is_full(), "pull should have filled the back");
        assert!(belt.last_run_back_added() > 0, "we did pull this tick");
        assert!(
            !belt.needs_compaction(),
            "the new item merged adjacent with the head group — no gaps remain"
        );
        // Show what `compute_next_wake` would return absent any override:
        let raw_wake = belt.compute_next_wake(10);
        assert_eq!(
            raw_wake, 11,
            "compute_next_wake busy-waits at current_tick+1 because items at \
             front and belt full ((0, None) branch). This is the over-eager \
             timed wake that the override is supposed to suppress."
        );
        // The override (`!needs_compaction()`) correctly fires here:
        assert_eq!(
            result.wake_at_tick, TICK_NEVER,
            "Belt that pull-filled to a compressed state must sleep TICK_NEVER \
             — there is no productive timed wake."
        );
    }

    /// Sub-ITEM_SIZE back room with internal gap: a front-stalled belt
    /// where `empty_space_back < ITEM_SIZE` (so we can't pull this tick)
    /// but the head group still has a trailing gap. Items will close the
    /// gap on subsequent ticks, eventually freeing enough back room for a
    /// pull. The override MUST NOT fire here — `needs_compaction()` is
    /// true, so the timed wake from `compute_next_wake` keeps the
    /// compaction chain alive. Originally surfaced by the codex audit pass.
    #[test]
    fn wake_keeps_compacting_when_back_room_sub_item_size_with_gap() {
        let config = StackSizeConfig::default();
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 4) as BeltDistance,
            64 as BeltSpeed,
            0,
            1,
            vec![
                (
                    MultiStack::new(1, 1),
                    Some((ITEM_SIZE * 2 - 1) as BeltDistance),
                ),
                (MultiStack::new(1, 1), None),
            ],
        );

        let slot_limit = SlotLimitConfig::new(10);
        let mut sink = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::RejectAll);
        let mut source = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        assert!(source.accept_multistack(&MultiStack::new(1, 1), &slot_limit));

        let result = belt.run_lazy(
            BeltEndpoints::new(
                Some(&mut source as &mut dyn BeltSource),
                SinkEndpoint::ItemBuffer {
                    buffer: &mut sink,
                    config: &slot_limit,
                },
                &config,
            ),
            20,
            19,
        );

        assert!(result.output_blocked);
        assert_eq!(
            belt.last_run_back_added(),
            0,
            "64 distance only grows back room from 1 to 65, still below ITEM_SIZE"
        );
        assert_eq!(belt.empty_space_back, 65);
        assert!(belt.needs_compaction());
        assert_ne!(
            result.wake_at_tick, TICK_NEVER,
            "the belt still has an internal gap that will create enough back room \
             on the next tick; sleeping forever strands the ready source item"
        );
    }
}

// BeltSleepArrays has been moved to belt_sleep.rs

// =============================================================================
// Belt Classification Tests
// =============================================================================

#[cfg(test)]
mod classification_tests {
    use super::*;

    /// Helper to create a belt with a certain number of slots.
    fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
        Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
    }

    #[test]
    fn basic_state_empty() {
        let belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert_eq!(belt.basic_state(), BeltBasicState::Empty);
    }

    #[test]
    fn basic_state_has_items_not_at_front() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Item is at back, not at front yet
        assert_eq!(belt.basic_state(), BeltBasicState::HasItems);
    }

    #[test]
    fn basic_state_item_at_front() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance until item reaches front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE as u32);
        }
        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
    }

    #[test]
    fn advance_internal_moves_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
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
        let mut belt = belt_with_slots(3, ITEM_SIZE as BeltSpeed); // Short belt
        assert!(belt.add_item(Stack::new(1, 1)));
        let current_tick = 100;

        // Advance enough ticks for item to reach front
        let ticks_needed = (belt.empty_space_front() as u32 / ITEM_SIZE as u32) as Ticks + 1;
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

        for (idx, case) in test_cases.iter().enumerate() {
            let belt = match case.state {
                BeltState::Empty => belt_with_slots(10, ITEM_SIZE as BeltSpeed),
                BeltState::ItemNotAtFront => {
                    let mut b = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
                    assert!(b.add_item(Stack::new(1, 1)));
                    b
                }
                BeltState::ItemAtFront => {
                    let mut b = belt_with_slots(3, ITEM_SIZE as BeltSpeed);
                    assert!(b.add_item(Stack::new(1, 1)));
                    while b.empty_space_front() > 0 {
                        b.advance_without_connections(ITEM_SIZE as u32);
                    }
                    b
                }
            };

            let class = if !case.batchable {
                BeltBatchClassification::NeedsScalar
            } else {
                belt.classify(case.has_input, case.has_output)
            };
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

    // =========================================================================
    // Compaction Tests
    // =========================================================================

    #[test]
    fn needs_compaction_empty_belt() {
        let belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_single_item() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Single item has no next_item_dist (None), so no compaction needed
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_items_with_gaps() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance to create gap
        belt.advance_without_connections(ITEM_SIZE as u32 * 2);
        // Add second item at back (now there's a gap between them)
        assert!(belt.add_item(Stack::new(1, 1)));

        // There's a gap between items, so compaction is needed
        assert!(belt.needs_compaction());
    }

    #[test]
    fn needs_compaction_adjacent_items() {
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance by one item slot to make room for another
        belt.advance_without_connections(ITEM_SIZE as u32);
        // Add second item immediately behind (adjacent, no gap)
        assert!(belt.add_item(Stack::new(2, 1))); // Different type so they don't merge

        // Adjacent items have next_item_dist = 0, so no compaction needed
        assert!(!belt.needs_compaction());
    }

    #[test]
    fn classify_item_at_front_with_gaps_continues_running() {
        // Belt with gaps should classify as CanAdvanceInternal, not StalledNoOutput
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);

        // Add first item
        assert!(belt.add_item(Stack::new(1, 1)));
        // Advance so it reaches front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE as u32);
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
        let mut belt = belt_with_slots(3, ITEM_SIZE as BeltSpeed);

        // Add single item and advance to front
        assert!(belt.add_item(Stack::new(1, 1)));
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE as u32);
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
        let mut belt = belt_with_slots(6, ITEM_SIZE as BeltSpeed);

        // Create a belt like: x _ x _ x _ (items with gaps)
        // Add first item, advance, add second, advance, add third
        assert!(belt.add_item(Stack::new(1, 1)));
        belt.advance_without_connections(ITEM_SIZE as u32 * 2); // gap of ITEM_SIZE
        assert!(belt.add_item(Stack::new(1, 1)));
        belt.advance_without_connections(ITEM_SIZE as u32 * 2); // gap of ITEM_SIZE
        assert!(belt.add_item(Stack::new(1, 1)));

        // Advance until first item at front
        while belt.empty_space_front() > 0 {
            belt.advance_without_connections(ITEM_SIZE as u32);
        }

        assert_eq!(belt.basic_state(), BeltBasicState::ItemAtFront);
        assert!(belt.needs_compaction()); // Gaps exist

        // Keep running until fully compacted
        let mut ticks = 0;
        while belt.needs_compaction() && ticks < 100 {
            belt.advance_without_connections(ITEM_SIZE as u32);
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

    fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
        Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
    }

    fn slot_distance(slots: u32) -> BeltDistance {
        (slots * ITEM_SIZE as u32) as BeltDistance
    }

    fn run_distance(belt: &mut Belt, distance: u32) {
        let config = StackSizeConfig::default();
        let ticks = if distance == 0 {
            0
        } else {
            Ticks::from(distance.div_ceil(belt.speed() as u32))
        };
        if ticks > 0 {
            belt.run_with_endpoints(ticks, BeltEndpoints::disconnected(&config));
        }
    }

    // =========================================================================
    // Extend / Shrink Tests
    // =========================================================================

    #[test]
    fn extend_back_increases_length_and_empty_space() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        assert_eq!(belt.length(), slot_distance(4));
        assert_eq!(belt.empty_space_back(), slot_distance(4));

        belt.extend_back(ITEM_SIZE as u32 * 2);
        assert_eq!(belt.length(), slot_distance(6));
        assert_eq!(belt.empty_space_back(), slot_distance(6));
        assert_eq!(belt.empty_space_front(), slot_distance(6)); // empty belt: both equal length
    }

    #[test]
    fn extend_front_increases_length_and_empty_space() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        belt.extend_front(ITEM_SIZE as u32 * 2);
        assert_eq!(belt.length(), slot_distance(6));
        assert_eq!(belt.empty_space_front(), slot_distance(6));
        assert_eq!(belt.empty_space_back(), slot_distance(6));
    }

    #[test]
    fn extend_back_with_items() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Item at back: empty_space_front=3*ITEM_SIZE, empty_space_back=0
        assert_eq!(belt.empty_space_front(), slot_distance(3));
        assert_eq!(belt.empty_space_back(), 0);

        belt.extend_back(ITEM_SIZE as u32 * 2);
        assert_eq!(belt.length(), slot_distance(6));
        assert_eq!(belt.empty_space_back(), slot_distance(2));
        assert_eq!(belt.empty_space_front(), slot_distance(3)); // unchanged
    }

    #[test]
    fn extend_front_with_items() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // Move item to front
        run_distance(&mut belt, ITEM_SIZE as u32 * 3);
        assert_eq!(belt.empty_space_front(), 0);

        belt.extend_front(ITEM_SIZE as u32 * 2);
        assert_eq!(belt.length(), slot_distance(6));
        assert_eq!(belt.empty_space_front(), slot_distance(2));
    }

    #[test]
    fn shrink_back_only_empty_space() {
        let mut belt = belt_with_slots(6, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        // empty_space_back = 0 initially after add, but belt is 6 slots with 1 item at back
        // Actually: add_item puts item at back, so empty_space_front=5*ITEM_SIZE, empty_space_back=0

        // Let's use a belt with items at front and space at back
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 6) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,                               // empty_space_front
            (ITEM_SIZE * 3) as BeltDistance, // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 3), None)],
        );

        let displaced = belt.shrink_from_back(ITEM_SIZE as u32 * 2);
        assert!(displaced.is_empty());
        assert_eq!(belt.length(), slot_distance(4));
        assert_eq!(belt.empty_space_back(), slot_distance(1));
    }

    #[test]
    fn shrink_front_only_empty_space() {
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 6) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            (ITEM_SIZE * 3) as BeltDistance, // empty_space_front
            0,                               // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 3), None)],
        );

        let displaced = belt.shrink_from_front(ITEM_SIZE as u32 * 2);
        assert!(displaced.is_empty());
        assert_eq!(belt.length(), slot_distance(4));
        assert_eq!(belt.empty_space_front(), slot_distance(1));
    }

    #[test]
    fn shrink_back_displaces_single_item() {
        // Belt: [_ _ _ x] (1 item at back, 3 slots empty in front)
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));

        let displaced = belt.shrink_from_back(ITEM_SIZE as u32);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), slot_distance(3));
        assert!(belt.is_empty());
    }

    #[test]
    fn shrink_front_displaces_single_item() {
        // Belt: [x _ _ _] (1 item at front)
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        assert!(belt.add_item(Stack::new(1, 1)));
        run_distance(&mut belt, ITEM_SIZE as u32 * 3);
        assert_eq!(belt.empty_space_front(), 0);

        let displaced = belt.shrink_from_front(ITEM_SIZE as u32);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), slot_distance(3));
        assert!(belt.is_empty());
    }

    #[test]
    fn shrink_back_fractional_into_multistack() {
        // Belt: [_ _ x x x x] (4-multiplicity item, 2 slots empty at front)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 6) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            (ITEM_SIZE * 2) as BeltDistance, // empty_space_front
            0,                               // empty_space_back
            vec![(MultiStack::with_multiplicity(1, 1, 4), None)],
        );

        // Shrink by 64 (half an item slot) - should displace 1 item
        let displaced = belt.shrink_from_back(ITEM_SIZE as u32 / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(
            belt.length(),
            (ITEM_SIZE * 6 - ITEM_SIZE / 2) as BeltDistance
        );
        assert_eq!(belt.item_count(), 3); // 3 stacks remain (was 4, removed 1)
        // 3 items remain, overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        assert_eq!(belt.empty_space_back(), (ITEM_SIZE / 2) as BeltDistance);
    }

    #[test]
    fn shrink_back_exactly_one_item_size() {
        // Belt: [_ _ x x] (2-multiplicity item)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 4) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            (ITEM_SIZE * 2) as BeltDistance,
            0,
            vec![(MultiStack::with_multiplicity(1, 1, 2), None)],
        );

        let displaced = belt.shrink_from_back(ITEM_SIZE as u32);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].multiplicity, 1);
        assert_eq!(belt.length(), slot_distance(3));
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_back_through_multiple_items() {
        // Belt: [_ x _ x] (2 items with gap between them)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 4) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            ITEM_SIZE as BeltDistance, // 1 slot front
            0,                         // 0 back
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // first item, gap of ITEM_SIZE
                (MultiStack::new(2, 1), None),                            // second item at back
            ],
        );

        // Shrink by 2*ITEM_SIZE: removes back item + gap
        let displaced = belt.shrink_from_back(ITEM_SIZE as u32 * 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 2);
        assert_eq!(belt.length(), slot_distance(2));
        assert_eq!(belt.empty_space_front(), slot_distance(1));
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_front_through_gap() {
        // Belt: [x _ x] (2 items with gap)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 3) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0, // 0 front
            0, // 0 back
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)), // front item, gap
                (MultiStack::new(2, 1), None),                            // back item
            ],
        );

        // Shrink by 2*ITEM_SIZE from front: removes front item + gap
        let displaced = belt.shrink_from_front(ITEM_SIZE as u32 * 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(belt.length(), slot_distance(1));
        assert_eq!(belt.empty_space_front(), 0);
        assert_eq!(belt.empty_space_back(), 0);
    }

    #[test]
    fn shrink_front_partial_gap_becomes_empty_space() {
        // Belt: [x _ _ x] (2 items with 2-slot gap)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 4) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some((ITEM_SIZE * 2) as BeltDistance)),
                (MultiStack::new(2, 1), None),
            ],
        );

        // Shrink by ITEM_SIZE + ITEM_SIZE/2: removes front item + half the gap
        let displaced = belt.shrink_from_front(ITEM_SIZE as u32 + ITEM_SIZE as u32 / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert_eq!(
            belt.length(),
            (ITEM_SIZE * 4 - ITEM_SIZE - ITEM_SIZE / 2) as BeltDistance
        );
        // Consumed: item(128) + 64 of gap. Remaining gap = 256 - 64 = 192
        assert_eq!(
            belt.empty_space_front(),
            (ITEM_SIZE * 2 - ITEM_SIZE / 2) as BeltDistance
        );
    }

    #[test]
    fn shrink_back_empties_belt() {
        // Belt: [_ x] (1 item at back, 1 slot empty at front)
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 2) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            ITEM_SIZE as BeltDistance, // 1 slot front
            0,                         // 0 back
            vec![(MultiStack::new(1, 1), None)],
        );

        // Shrink by ITEM_SIZE: removes the item entirely
        let displaced = belt.shrink_from_back(ITEM_SIZE as u32);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), slot_distance(1));
        assert_eq!(belt.empty_space_front(), slot_distance(1));
        assert_eq!(belt.empty_space_back(), slot_distance(1));
    }

    #[test]
    #[should_panic(expected = "Cannot shrink belt")]
    fn shrink_back_panics_on_full_length() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        belt.shrink_from_back(ITEM_SIZE as u32 * 4);
    }

    #[test]
    #[should_panic(expected = "Cannot shrink belt")]
    fn shrink_front_panics_on_full_length() {
        let mut belt = belt_with_slots(4, ITEM_SIZE as BeltSpeed);
        belt.shrink_from_front(ITEM_SIZE as u32 * 4);
    }

    // =========================================================================
    // group_size consistency after shrink
    // =========================================================================

    // =========================================================================
    // div_ceil full-removal edge cases
    // =========================================================================

    /// When remaining < ITEM_SIZE but the item has multiplicity 1, div_ceil
    /// removes the entire item. The predecessor's gap must be consumed.
    #[test]
    fn shrink_back_div_ceil_removes_entire_single_item() {
        // Belt: [A gap=ITEM_SIZE B] with no empty space
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 3) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)),
                (MultiStack::new(2, 1), None),
            ],
        );

        // Shrink by half an item from back: remaining = ITEM_SIZE/2,
        // div_ceil(ITEM_SIZE/2, ITEM_SIZE) = 1 = multiplicity → full removal
        let displaced = belt.shrink_from_back(ITEM_SIZE as u32 / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 2);

        // Overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        // Plus predecessor's gap (ITEM_SIZE) should also become empty_space_back
        assert_eq!(
            belt.empty_space_back(),
            (ITEM_SIZE / 2 + ITEM_SIZE) as BeltDistance,
            "overhang + predecessor gap should be empty_space_back"
        );
        assert_eq!(
            belt.length(),
            (ITEM_SIZE * 3 - ITEM_SIZE / 2) as BeltDistance
        );
        assert_eq!(belt.item_count(), 1); // Only A remains
        belt.sanity_check();
    }

    /// Front-side mirror: div_ceil removes entire single item, successor gap consumed.
    #[test]
    fn shrink_front_div_ceil_removes_entire_single_item() {
        // Belt: [A gap=ITEM_SIZE B] with no empty space
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 3) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            0,
            vec![
                (MultiStack::new(1, 1), Some(ITEM_SIZE as BeltDistance)),
                (MultiStack::new(2, 1), None),
            ],
        );

        // Shrink by half an item from front
        let displaced = belt.shrink_from_front(ITEM_SIZE as u32 / 2);
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced[0].item_type, 1);

        // Overhang = ITEM_SIZE - ITEM_SIZE/2 = ITEM_SIZE/2
        // Plus successor's gap (ITEM_SIZE) should also become empty_space_front
        assert_eq!(
            belt.empty_space_front(),
            (ITEM_SIZE / 2 + ITEM_SIZE) as BeltDistance,
            "overhang + successor gap should be empty_space_front"
        );
        assert_eq!(
            belt.length(),
            (ITEM_SIZE * 3 - ITEM_SIZE / 2) as BeltDistance
        );
        assert_eq!(belt.item_count(), 1); // Only B remains
        belt.sanity_check();
    }

    /// div_ceil removes entire item and belt becomes empty.
    #[test]
    fn shrink_back_div_ceil_empties_belt() {
        // Belt: [_ A] — one item at back, 1 slot front
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 2) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            ITEM_SIZE as BeltDistance,
            0,
            vec![(MultiStack::new(1, 1), None)],
        );

        // Shrink by 1 unit: remaining=1, div_ceil(1,128)=1=multiplicity → full removal
        let displaced = belt.shrink_from_back(1);
        assert_eq!(displaced.len(), 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), (ITEM_SIZE * 2 - 1) as BeltDistance);
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());
        belt.sanity_check();
    }

    /// div_ceil removes entire item from front and belt becomes empty.
    #[test]
    fn shrink_front_div_ceil_empties_belt() {
        // Belt: [A _] — one item at front, 1 slot back
        let mut belt = Belt::with_state(
            (ITEM_SIZE * 2) as BeltDistance,
            ITEM_SIZE as BeltSpeed,
            0,
            ITEM_SIZE as BeltDistance,
            vec![(MultiStack::new(1, 1), None)],
        );

        // Shrink by 1 unit from front
        let displaced = belt.shrink_from_front(1);
        assert_eq!(displaced.len(), 1);
        assert!(belt.is_empty());
        assert_eq!(belt.length(), (ITEM_SIZE * 2 - 1) as BeltDistance);
        assert_eq!(belt.empty_space_front(), belt.length());
        assert_eq!(belt.empty_space_back(), belt.length());
        belt.sanity_check();
    }
}

// =============================================================================
// Delta Tracking Tests
// =============================================================================

#[cfg(test)]
mod delta_tracking_tests {
    use super::*;
    use crate::logistics::belt_endpoints::SinkEndpoint;

    use crate::logistics::buffer::{BufferFilter, InputItemBuffer, OutputItemBuffer};
    use crate::logistics::config::SlotLimitConfig;
    use factory_types::SlotLimitConfigId;

    fn belt_with_slots(slots: u32, speed: BeltSpeed) -> Belt {
        Belt::new((slots * ITEM_SIZE as u32) as BeltDistance, speed)
    }

    // =========================================================================
    // direct_access_gen tests
    // =========================================================================

    #[test]
    fn direct_access_gen_increments_on_successful_mutation() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        assert_eq!(belt.direct_access_gen(), 0);

        // add_item success → bumps gen
        assert!(belt.add_item(Stack::new(1, 1)));
        assert_eq!(belt.direct_access_gen(), 1);

        // add_item failure (back occupied, no space) → no bump
        assert!(!belt.add_item(Stack::new(2, 1)));
        assert_eq!(belt.direct_access_gen(), 1);

        // Move item to front for remove_item
        for _ in 0..20 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }
        assert_eq!(belt.direct_access_gen(), 1); // execution doesn't bump

        // remove_item success → bumps gen
        let removed = belt.remove_item();
        assert!(removed.is_some());
        assert_eq!(belt.direct_access_gen(), 2);

        // remove_item failure (empty belt) → no bump
        let removed_empty = belt.remove_item();
        assert!(removed_empty.is_none());
        assert_eq!(belt.direct_access_gen(), 2); // unchanged on failure
    }

    #[test]
    fn direct_access_gen_stable_on_normal_execution() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        belt.add_item(Stack::new(1, 1)); // gen=1

        let gen_before = belt.direct_access_gen();

        // run_with_endpoints should NOT bump direct_access_gen
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        assert_eq!(belt.direct_access_gen(), gen_before);

        // advance_internal should NOT bump direct_access_gen
        belt.advance_internal(1, 10);
        assert_eq!(belt.direct_access_gen(), gen_before);

        // advance_freely_flowing should NOT bump direct_access_gen
        belt.advance_freely_flowing(1, 20);
        assert_eq!(belt.direct_access_gen(), gen_before);
    }

    #[test]
    fn place_item_at_position_bumps_gen_only_on_success() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        assert_eq!(belt.direct_access_gen(), 0);

        // Successful placement
        assert!(belt.place_item_at_position(Stack::new(1, 1), ITEM_SIZE * 2));
        assert_eq!(belt.direct_access_gen(), 1);

        // Failed placement (overlapping position)
        assert!(!belt.place_item_at_position(Stack::new(2, 1), ITEM_SIZE * 2));
        assert_eq!(belt.direct_access_gen(), 1); // unchanged
    }

    #[test]
    fn extend_shrink_bumps_gen() {
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        belt.add_item(Stack::new(1, 1)); // gen=1

        belt.extend_back(ITEM_SIZE as u32);
        assert_eq!(belt.direct_access_gen(), 2);

        belt.extend_front(ITEM_SIZE as u32);
        assert_eq!(belt.direct_access_gen(), 3);

        belt.shrink_from_back(ITEM_SIZE as u32);
        assert_eq!(belt.direct_access_gen(), 4);

        belt.shrink_from_front(ITEM_SIZE as u32);
        assert_eq!(belt.direct_access_gen(), 5);
    }

    // =========================================================================
    // run_gen tests
    // =========================================================================

    #[test]
    fn run_gen_increments_each_execution() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        belt.add_item(Stack::new(1, 1));
        assert_eq!(belt.run_gen(), 0);

        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        assert_eq!(belt.run_gen(), 1);

        belt.advance_internal(1, 10);
        assert_eq!(belt.run_gen(), 2);

        belt.advance_freely_flowing(1, 20);
        assert_eq!(belt.run_gen(), 3);

        // Multiple calls keep incrementing
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        assert_eq!(belt.run_gen(), 4);
    }

    // =========================================================================
    // front_consumed / back_stacks delta tests
    // =========================================================================

    #[test]
    fn front_consumed_tracks_drain() {
        let config = StackSizeConfig::default();
        let mut belt = belt_with_slots(5, ITEM_SIZE as BeltSpeed);
        // Add 3 items and advance them to the front
        belt.add_item(Stack::new(1, 1));
        belt.add_item(Stack::new(1, 1));
        belt.add_item(Stack::new(1, 1));

        // Run enough to move items to front
        for _ in 0..10 {
            belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        }
        assert_eq!(belt.empty_space_front(), 0);

        // Now connect an output and drain
        let slot_limit = SlotLimitConfig::new(10);
        let mut output = InputItemBuffer::new(SlotLimitConfigId(0), BufferFilter::Typed(1));
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                None,
                SinkEndpoint::ItemBuffer {
                    buffer: &mut output,
                    config: &slot_limit,
                },
                &config,
            ),
        );

        // Items should have been drained from the front
        assert!(
            belt.last_run_front_consumed() > 0,
            "should have consumed items from front"
        );
    }

    #[test]
    fn back_stacks_tracks_input() {
        let config = StackSizeConfig::default();
        let slot_limit = SlotLimitConfig::new(10);
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);

        // Set up an output buffer with items to feed into the belt
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(42));
        assert!(input.accept_multistack(&MultiStack::new(42, 3), &slot_limit));

        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );

        assert!(
            belt.last_run_back_added() > 0,
            "should have recorded back additions"
        );
    }

    #[test]
    fn deltas_reset_each_execution() {
        let config = StackSizeConfig::default();
        let slot_limit = SlotLimitConfig::new(10);
        let mut belt = belt_with_slots(10, ITEM_SIZE as BeltSpeed);
        let mut input = OutputItemBuffer::new(SlotLimitConfigId(0), 1, BufferFilter::Typed(1));
        assert!(input.accept_multistack(&MultiStack::new(1, 3), &slot_limit));

        // First run: items enter the belt
        belt.run_with_endpoints(
            1,
            BeltEndpoints::new(
                Some(&mut input as &mut dyn BeltSource),
                SinkEndpoint::Disconnected,
                &config,
            ),
        );
        assert!(belt.last_run_back_added() > 0);

        // Second run: no input, deltas should be fresh (reset)
        belt.run_with_endpoints(1, BeltEndpoints::disconnected(&config));
        assert_eq!(
            belt.last_run_back_added(),
            0,
            "back_added should be reset on each execution"
        );
        assert_eq!(
            belt.last_run_front_consumed(),
            0,
            "front_consumed should be reset on each execution"
        );

        // advance_internal also resets
        belt.advance_internal(1, 100);
        assert_eq!(belt.last_run_back_added(), 0);
        assert_eq!(belt.last_run_front_consumed(), 0);

        // advance_freely_flowing also resets
        belt.advance_freely_flowing(1, 200);
        assert_eq!(belt.last_run_back_added(), 0);
        assert_eq!(belt.last_run_front_consumed(), 0);
    }
}
