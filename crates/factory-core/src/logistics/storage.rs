//! Item storage containers with configurable capacity and stack limits.
//!
//! Storage provides flexible item containment with FIFO/LIFO extraction modes, per-item-type
//! stack limits, and configurable output batch sizes. Storage acts as both a `BeltSource`
//! and `BeltSink`, allowing it to integrate seamlessly with the belt and router systems.
//!
//! # Core Concepts
//!
//! ## Storage Structure
//!
//! Storage containers manage items in slots, where each slot contains a stack of a single item type:
//!
//! - **Capacity**: Maximum number of item slots (not individual items)
//! - **Stack Limits**: Maximum items per stack (configurable per item type)
//! - **Mode**: FIFO (first-in-first-out) or LIFO (last-in-first-out) extraction
//! - **Output Stack Size**: How many items to bundle per stack when extracting
//!
//! ## Slot-Based Storage
//!
//! Unlike belts which track items with gaps, storage uses a slot-based model:
//! - Each slot holds one `Stack` (item type + count + multiplicity)
//! - Slots are stored in a `VecDeque` for efficient front/back access
//! - Items of the same type can occupy multiple slots if they exceed stack limits
//! - Partial stacks at slot boundaries are emitted during extraction
//!
//! ## Storage Modes
//!
//! **FIFO Mode** (default):
//! - Push items to back
//! - Pull items from front
//! - Items are extracted in the order they were added
//! - Common for queue-like behavior
//!
//! **LIFO Mode**:
//! - Push items to back
//! - Pull items from back
//! - Most recently added items are extracted first
//! - Useful for stack-like behavior
//!
//! ## Stack Limits
//!
//! Storage enforces maximum stack sizes:
//! - **Default Limit**: Applied to all item types unless overridden
//! - **Per-Item Limits**: Custom limits for specific item types via `set_item_stack_limit()`
//! - When pushing items exceeding the limit, multiple slots are created
//! - Prevents overly large stacks that could cause throughput issues
//!
//! ## Output Stack Size
//!
//! The `output_stack_size` controls how items are batched during extraction:
//! - Default: 1 (compatible with router round-robin distribution)
//! - Configurable via `set_output_stack_size()`
//! - Affects `pull_for_belt()` but not direct `pull()` calls
//! - Smaller sizes enable finer-grained distribution across router outputs
//!
//! # Common Usage Patterns
//!
//! ## Basic Storage Creation
//!
//! ```
//! use factory_core::logistics::Storage;
//!
//! // Create storage with 100 slots, max 64 items per stack
//! let storage = Storage::new(100, 64);
//!
//! assert_eq!(storage.capacity(), 100);
//! assert_eq!(storage.free_slots(), 100);
//! assert_eq!(storage.default_stack_limit(), 64);
//! ```
//!
//! ## Adding Items
//!
//! ```
//! use factory_core::logistics::Storage;
//!
//! let mut storage = Storage::new(10, 64);
//!
//! // Add 100 items of type 1
//! let leftover = storage.push(1, 100);
//! assert_eq!(leftover, 0); // All items stored
//!
//! // Storage created 2 slots: [64 items] [36 items]
//! assert_eq!(storage.used_slots(), 2);
//! assert_eq!(storage.item_count(1), 100);
//! ```
//!
//! ## Removing Items (FIFO)
//!
//! ```
//! use factory_core::logistics::{Storage, StorageMode};
//!
//! let mut storage = Storage::new(10, 64);
//! storage.push(1, 50);
//! storage.push(2, 30);
//!
//! // Pull 2 stacks of size 10 (FIFO mode)
//! let stacks = storage.pull(2, 10);
//! assert_eq!(stacks.len(), 2);
//!
//! // First stack: 10 items of type 1
//! assert_eq!(stacks[0].item_type, 1);
//! assert_eq!(stacks[0].item_count, 10);
//!
//! // Second stack: 10 items of type 1
//! assert_eq!(stacks[1].item_type, 1);
//! assert_eq!(stacks[1].item_count, 10);
//!
//! // 30 items of type 1 remain, plus 30 items of type 2
//! assert_eq!(storage.item_count(1), 30);
//! assert_eq!(storage.item_count(2), 30);
//! ```
//!
//! ## LIFO Mode
//!
//! ```
//! use factory_core::logistics::{Storage, StorageMode};
//!
//! let mut storage = Storage::new(10, 64);
//! storage.set_mode(StorageMode::Lifo);
//!
//! storage.push(1, 20);
//! storage.push(2, 15);
//!
//! // Pull from back (most recently added)
//! let stacks = storage.pull(1, 10);
//! assert_eq!(stacks[0].item_type, 2); // Type 2 was added last
//! assert_eq!(stacks[0].item_count, 10);
//! ```
//!
//! ## Custom Stack Limits
//!
//! ```
//! use factory_core::logistics::Storage;
//!
//! let mut storage = Storage::new(10, 64);
//!
//! // Set custom limit for item type 1
//! storage.set_item_stack_limit(1, 10);
//!
//! // Pushing 25 items creates 3 slots: [10] [10] [5]
//! storage.push(1, 25);
//! assert_eq!(storage.used_slots(), 3);
//! ```
//!
//! ## Integration with Belts and Routers
//!
//! Storage implements `BeltSource` and `BeltSink`, so it can connect to belts:
//!
//! ```
//! use factory_core::logistics::{Storage, Belt, Stack};
//! use factory_core::logistics::buffer::{BeltSource, BeltSink};
//! use factory_types::ITEM_SIZE;
//!
//! let mut storage = Storage::new(100, 64);
//! storage.push(1, 50);
//!
//! let mut belt = Belt::new(ITEM_SIZE * 10, ITEM_SIZE);
//!
//! // Pull items from storage to belt
//! let stacks = storage.pull_for_belt(5);
//! for stack in stacks {
//!     // Convert MultiStack to Stack for add_item
//!     belt.add_item(Stack::new(stack.item_type, stack.item_count));
//! }
//! ```
//!
//! ## Output Stack Size for Routers
//!
//! When feeding routers, use `output_stack_size = 1` for even distribution:
//!
//! ```ignore
//! use factory_core::logistics::Storage;
//!
//! let mut storage = Storage::new(100, 64);
//! storage.set_output_stack_size(1); // Default, but shown for clarity
//!
//! storage.push(1, 100);
//!
//! // Each pull returns single-item stacks
//! let stacks = storage.pull_for_belt(10);
//! assert_eq!(stacks.len(), 10);
//! for stack in stacks {
//!     assert_eq!(stack.item_count, 1);
//! }
//! ```
//!
//! # Integration with Segment Execution
//!
//! Storage integrates with the segment's execution system:
//!
//! - **As BeltSink**: Belts and routers can push items into storage
//! - **As BeltSource**: Belts can pull items from storage
//! - **Wake Events**: Storage doesn't actively wake - connected belts/routers handle flow
//! - **Capacity Limits**: Storage reports available space via `max_acceptable_stacks()`
//!
//! Storage is used as endpoints in the segment graph, typically connected via edges.
//!
//! # Performance Considerations
//!
//! - **VecDeque**: Efficient front/back access for FIFO/LIFO operations
//! - **Stack Merging**: Pushes attempt to merge with the back slot when possible
//! - **Slot Cleanup**: Empty slots are removed automatically during pull operations
//! - **Partial Stacks**: Emitted at slot boundaries to maintain type homogeneity
//!
//! # Common Patterns
//!
//! **Buffer between production stages:**
//! ```text
//! Factory → Belt → Storage → Belt → Factory
//! ```
//!
//! **Multi-output distribution:**
//! ```text
//! Storage → Router → [Belt → Factory 1]
//!                   [Belt → Factory 2]
//!                   [Belt → Factory 3]
//! ```
//!
//! **Input aggregation:**
//! ```text
//! [Factory 1 → Belt] → Router → Storage → Belt → Factory
//! [Factory 2 → Belt] ↗
//! [Factory 3 → Belt] ↗
//! ```
//!
//! # See Also
//!
//! - `Stack`: The item representation used in storage slots
//! - `BeltSource` / `BeltSink`: Traits for belt integration
//! - `StorageMode`: FIFO vs LIFO extraction modes
//! - `Router`: For distributing storage outputs to multiple destinations
//! - Integration tests in `factory-core/tests/logistics_tests.rs`

use crate::logistics::buffer::{BeltSink, BeltSource, Buffer};
use crate::logistics::{MultiStack, Stack};
use factory_types::{ItemType, StorageId};
use std::collections::{HashMap, VecDeque};

/// Observed storage state at a specific tick, suitable for rendering.
///
/// Storage state is discrete (changes only on push/pull events), so there's no
/// time-dependent interpolation. This provides a snapshot for UI rendering.
///
/// Contains raw slot data — each slot is a [`Stack`] with item type and count.
/// Derived values like `used_slots`, `total_item_count`, and `fill_ratio` can be
/// computed from `slots.len()` and `capacity`.
#[derive(Debug, Clone, PartialEq)]
pub struct ObservedStorageState {
    /// Storage ID for correlation with rendering entities.
    pub storage_id: StorageId,
    /// Maximum slot capacity.
    pub capacity: u32,
    /// Raw slot contents, in storage order.
    pub slots: Vec<Stack>,
}

/// Controls whether items are pulled from the front (FIFO) or back (LIFO) of storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMode {
    #[default]
    Fifo,
    Lifo,
}

/// A storage container that holds item stacks with configurable stack limits.
/// Items can be pushed in and pulled out in configurable batch sizes.
/// Supports both FIFO and LIFO extraction modes.
#[derive(Debug, Clone, PartialEq)]
pub struct Storage {
    /// Maximum number of item slots in the storage.
    capacity: u32,
    /// Current item slots stored as a deque for efficient front/back access.
    slots: VecDeque<Stack>,
    /// Maximum stack size for each item type. Items not in this map use `default_stack_limit`.
    item_stack_limits: HashMap<ItemType, u16>,
    /// Default stack limit for item types not specified in `item_stack_limits`.
    default_stack_limit: u16,
    /// Whether to pull from front (FIFO) or back (LIFO).
    mode: StorageMode,
    /// Output stack size limit for extraction operations.
    output_stack_size: u16,
    /// Set when storage transitions from empty to non-empty (items arrived).
    /// Consumed by `execute_storage()` to wake downstream belts.
    became_non_empty: bool,
    /// Set when storage transitions from full to non-full (space opened).
    /// Consumed by `execute_storage()` to wake upstream belts.
    became_non_full: bool,
}

impl Storage {
    /// Creates a new empty storage with the given capacity and default stack limit.
    /// Output stack size defaults to 1 for compatibility with router round-robin distribution.
    pub fn new(capacity: u32, default_stack_limit: u16) -> Self {
        Self {
            capacity,
            slots: VecDeque::with_capacity(capacity as usize),
            item_stack_limits: HashMap::new(),
            default_stack_limit,
            mode: StorageMode::Fifo,
            output_stack_size: 1,
            // Initialize to true so newly-created storages with pre-loaded
            // items trigger downstream wake on first execution.
            became_non_empty: true,
            became_non_full: true,
        }
    }

    /// Creates a storage with pre-populated slots.
    pub fn with_contents(
        capacity: u32,
        default_stack_limit: u16,
        initial_contents: Vec<Stack>,
    ) -> Self {
        let mut storage = Self::new(capacity, default_stack_limit);
        for stack in initial_contents {
            if storage.slots.len() < capacity as usize {
                storage.slots.push_back(stack);
            }
        }
        storage
    }

    /// Sets the output stack size for extraction operations.
    /// This controls how many items are bundled into each stack when pulling from storage.
    pub fn set_output_stack_size(&mut self, size: u16) {
        self.output_stack_size = size;
    }

    /// Returns the output stack size.
    pub fn output_stack_size(&self) -> u16 {
        self.output_stack_size
    }

    /// Sets the storage mode (FIFO or LIFO).
    pub fn set_mode(&mut self, mode: StorageMode) {
        self.mode = mode;
    }

    /// Returns the current storage mode.
    pub fn mode(&self) -> StorageMode {
        self.mode
    }

    /// Returns the default stack limit.
    pub fn default_stack_limit(&self) -> u16 {
        self.default_stack_limit
    }

    /// Returns the custom item stack limits.
    pub fn item_stack_limits(&self) -> &HashMap<ItemType, u16> {
        &self.item_stack_limits
    }

    /// Sets a custom stack limit for a specific item type.
    pub fn set_item_stack_limit(&mut self, item_type: ItemType, limit: u16) {
        self.item_stack_limits.insert(item_type, limit);
    }

    /// Returns the stack limit for a given item type.
    pub fn stack_limit_for(&self, item_type: ItemType) -> u16 {
        self.item_stack_limits
            .get(&item_type)
            .copied()
            .unwrap_or(self.default_stack_limit)
    }

    /// Returns the number of slots currently occupied.
    pub fn used_slots(&self) -> u32 {
        self.slots.len() as u32
    }

    /// Returns the number of empty slots available.
    pub fn free_slots(&self) -> u32 {
        self.capacity - self.used_slots()
    }

    /// Returns the storage capacity.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Returns `true` if the storage has no items.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Returns `true` if the storage has no free slots.
    pub fn is_full(&self) -> bool {
        self.used_slots() >= self.capacity
    }

    /// Returns `true` if the storage has a pending state transition
    /// (empty→non-empty or full→non-full) that needs to wake neighbors.
    pub fn has_transition(&self) -> bool {
        self.became_non_empty || self.became_non_full
    }

    /// Returns whether the storage transitioned from empty to non-empty
    /// since the last clear.
    pub fn became_non_empty(&self) -> bool {
        self.became_non_empty
    }

    /// Returns whether the storage transitioned from full to non-full
    /// since the last clear.
    pub fn became_non_full(&self) -> bool {
        self.became_non_full
    }

    /// Clears transition flags after they have been consumed by execute_storage().
    pub fn clear_transition_flags(&mut self) {
        self.became_non_empty = false;
        self.became_non_full = false;
    }

    /// Sets the became_non_empty transition flag.
    ///
    /// Use this when externally pushing items into storage (outside the belt system)
    /// to ensure downstream belts wake on the next tick.
    pub fn set_became_non_empty(&mut self) {
        self.became_non_empty = true;
    }

    /// Sets the became_non_full transition flag.
    ///
    /// Use this when externally pulling items from storage (outside the belt system)
    /// to ensure upstream belts wake on the next tick.
    pub fn set_became_non_full(&mut self) {
        self.became_non_full = true;
    }

    /// Returns the total item count across all slots.
    pub fn total_item_count(&self) -> u32 {
        self.slots.iter().map(|stack| stack.item_count as u32).sum()
    }

    /// Returns the count of a specific item type across all slots.
    pub fn item_count(&self, item_type: ItemType) -> u32 {
        self.slots
            .iter()
            .filter(|stack| stack.item_type == item_type)
            .map(|stack| stack.item_count as u32)
            .sum()
    }

    /// Returns a reference to the slots.
    pub fn slots(&self) -> &VecDeque<Stack> {
        &self.slots
    }

    // === Observation API (for rendering) ===

    /// Observe storage state for rendering.
    ///
    /// Storage state is discrete (changes only on push/pull events), so there's
    /// no time interpolation. This returns a snapshot suitable for UI rendering.
    ///
    /// # Arguments
    /// * `storage_id` - ID for correlation with rendering entities
    ///
    /// # Use Case
    /// Call this for visible storage containers to render fill indicators.
    pub fn observe(&self, storage_id: StorageId) -> ObservedStorageState {
        ObservedStorageState {
            storage_id,
            capacity: self.capacity,
            slots: self.slots.iter().cloned().collect(),
        }
    }

    /// Places a stack at the given slot index.
    ///
    /// Behavior depends on the index and existing contents:
    /// - If `index < used_slots()` and **same item type**: merges up to stack limit,
    ///   returns overflow as `Some(Stack)` or `None` if fully merged.
    /// - If `index < used_slots()` and **different item type**: swaps, returns displaced stack.
    /// - If `index >= used_slots()` and not full: appends stack, returns `None`.
    /// - If full and `index >= used_slots()`: cannot place, returns `Some(stack)`.
    ///
    /// Does not set transition flags — callers that need wake propagation
    /// should use `Segment::storage_set_slot()` instead.
    pub fn set_slot(&mut self, index: usize, stack: Stack) -> Option<Stack> {
        let used = self.slots.len();

        if index < used {
            let existing_type = self.slots[index].item_type;
            if existing_type == stack.item_type {
                // Same type: merge up to stack limit
                let limit = self.stack_limit_for(stack.item_type);
                let existing = &mut self.slots[index];
                let space = limit.saturating_sub(existing.item_count);
                if space >= stack.item_count {
                    // Fully merged
                    existing.item_count += stack.item_count;
                    None
                } else {
                    // Partial merge: fill to limit, return overflow
                    existing.item_count = limit;
                    let overflow = stack.item_count - space;
                    Some(Stack::new(stack.item_type, overflow))
                }
            } else {
                // Different type: swap
                let displaced = self.slots[index].clone();
                self.slots[index] = stack;
                Some(displaced)
            }
        } else if (used as u32) < self.capacity {
            // Empty slot, storage has room: append
            self.slots.push_back(stack);
            None
        } else {
            // Storage full, can't place
            Some(stack)
        }
    }

    /// Removes and returns the stack at the given slot index.
    ///
    /// If `index < used_slots()`, removes the slot (subsequent slots shift down)
    /// and returns the stack. If `index >= used_slots()`, returns `None`.
    ///
    /// Does not set transition flags — callers that need wake propagation
    /// should use `Segment::storage_take_slot()` instead.
    pub fn take_slot(&mut self, index: usize) -> Option<Stack> {
        if index < self.slots.len() {
            self.slots.remove(index)
        } else {
            None
        }
    }

    /// Pushes multiple stacks into storage. Returns any stacks that could not fit.
    ///
    /// Each stack is pushed individually using the existing merge logic (merges with
    /// the back slot when possible, creates new slots respecting stack limits).
    ///
    /// Does not set transition flags — callers that need wake propagation
    /// should use `Segment::storage_push_stacks()` instead.
    pub fn push_stacks(&mut self, stacks: &[Stack]) -> Vec<Stack> {
        let mut overflow = Vec::new();
        for stack in stacks {
            let leftover = self.push(stack.item_type, stack.item_count);
            if leftover > 0 {
                overflow.push(Stack::new(stack.item_type, leftover));
            }
        }
        overflow
    }

    /// Pushes items into storage, merging with existing stacks when possible.
    ///
    /// Items are added to the back of the storage. If there's an existing stack
    /// of the same type at the back that isn't full, items are added there first.
    /// Otherwise, new slots are created as needed.
    ///
    /// Returns the number of items that could not be stored (due to capacity limits).
    pub fn push(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        if item_count == 0 {
            return 0;
        }

        let stack_limit = self.stack_limit_for(item_type);
        let mut remaining = item_count;

        // Try to add to the back slot if it's the same type and not full
        if let Some(back) = self.slots.back_mut()
            && back.item_type == item_type
        {
            let space = stack_limit.saturating_sub(back.item_count);
            if space > 0 {
                let to_add = remaining.min(space);
                back.item_count += to_add;
                remaining -= to_add;
            }
        }

        // Create new slots for remaining items
        while remaining > 0 && (self.slots.len() as u32) < self.capacity {
            let to_add = remaining.min(stack_limit);
            self.slots.push_back(Stack {
                item_type,
                item_count: to_add,
            });
            remaining -= to_add;
        }

        remaining
    }

    /// Pulls items from storage as stacks suitable for belt transport.
    ///
    /// Extracts up to `max_stacks` stacks, each with up to `stack_size` items.
    /// Each stack contains only one item type. If a slot's quantity doesn't
    /// fill a complete stack, a partial stack is emitted before moving to
    /// the next slot (which may contain a different item type).
    ///
    /// In FIFO mode, items are pulled from the front. In LIFO mode, from the back.
    ///
    /// Returns a vector of stacks ready for belt insertion.
    pub fn pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<MultiStack> {
        if max_stacks == 0 || stack_size == 0 || self.slots.is_empty() {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        while stacks_remaining > 0 && !self.slots.is_empty() {
            // Get the slot we're pulling from based on mode
            let slot = match self.mode {
                StorageMode::Fifo => self.slots.front_mut(),
                StorageMode::Lifo => self.slots.back_mut(),
            };

            let slot = match slot {
                Some(s) => s,
                None => break,
            };

            let item_type = slot.item_type;
            let available = slot.item_count;

            if available == 0 {
                // Remove empty slot
                match self.mode {
                    StorageMode::Fifo => self.slots.pop_front(),
                    StorageMode::Lifo => self.slots.pop_back(),
                };
                continue;
            }

            // Calculate how many items to take for this stack
            let to_take = available.min(stack_size);
            slot.item_count -= to_take;

            result.push(MultiStack {
                item_type,
                item_count: to_take,
                multiplicity: 1,
            });
            stacks_remaining -= 1;

            // Remove the slot if it's now empty
            if slot.item_count == 0 {
                match self.mode {
                    StorageMode::Fifo => self.slots.pop_front(),
                    StorageMode::Lifo => self.slots.pop_back(),
                };
            }
        }

        result
    }
}

impl Buffer for Storage {
    fn buffer_push(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        Storage::push(self, item_type, item_count)
    }

    fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<MultiStack> {
        Storage::pull(self, max_stacks, stack_size)
    }
}

impl BeltSink for Storage {
    fn max_acceptable_stacks(&self, stack: &MultiStack) -> u32 {
        if stack.item_count > self.stack_limit_for(stack.item_type) {
            return 0;
        }

        let mut capacity = self.free_slots();

        // If the tail slot matches the item type and has room, we can squeeze one extra stack in.
        if let Some(back) = self.slots.back()
            && back.item_type == stack.item_type
        {
            let limit = self.stack_limit_for(stack.item_type);
            if back.item_count < limit {
                capacity = capacity.saturating_add(1);
            }
        }

        capacity
    }

    fn accept_stack(&mut self, stack: &MultiStack) -> bool {
        if stack.item_count > self.stack_limit_for(stack.item_type) {
            return false;
        }

        let was_empty = self.is_empty();

        let mut remaining = stack.multiplicity;
        while remaining > 0 {
            let leftover = self.push(stack.item_type, stack.item_count);
            if leftover != 0 {
                return false;
            }
            remaining -= 1;
        }

        if was_empty && !self.is_empty() {
            self.became_non_empty = true;
        }

        true
    }
}

impl BeltSource for Storage {
    fn has_items(&self) -> bool {
        !self.is_empty()
    }

    fn pull_for_belt(&mut self, max_stacks: u32) -> Vec<MultiStack> {
        let was_full = self.is_full();

        // Use the configured output_stack_size to control how items are batched.
        // Default of 1 allows routers to distribute items evenly across outputs.
        let result = self.pull(max_stacks, self.output_stack_size);

        if was_full && !self.is_full() {
            self.became_non_full = true;
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_stack(item_type: u16, count: u16) -> Stack {
        Stack::new(item_type, count)
    }

    #[test]
    fn new_storage_is_empty() {
        let storage = Storage::new(10, 64);
        assert!(storage.is_empty());
        assert_eq!(storage.capacity(), 10);
        assert_eq!(storage.used_slots(), 0);
        assert_eq!(storage.free_slots(), 10);
        assert_eq!(storage.mode(), StorageMode::Fifo);
    }

    #[test]
    fn with_contents_initializes_slots() {
        let storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 10), sample_stack(2, 20)]);
        assert!(!storage.is_empty());
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 10);
        assert_eq!(storage.item_count(2), 20);
        assert_eq!(storage.total_item_count(), 30);
    }

    #[test]
    fn push_adds_items_to_storage() {
        let mut storage = Storage::new(5, 64);
        let leftover = storage.push(1, 32);
        assert_eq!(leftover, 0);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 32);
    }

    #[test]
    fn push_merges_with_existing_back_stack() {
        let mut storage = Storage::new(5, 64);
        storage.push(1, 32);
        storage.push(1, 16);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 48);
    }

    #[test]
    fn push_creates_new_slot_when_back_full() {
        let mut storage = Storage::new(5, 64);
        storage.push(1, 64);
        storage.push(1, 10);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 74);
    }

    #[test]
    fn push_creates_new_slot_for_different_type() {
        let mut storage = Storage::new(5, 64);
        storage.push(1, 32);
        storage.push(2, 20);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 32);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn push_respects_capacity() {
        let mut storage = Storage::new(2, 64);
        storage.push(1, 64);
        storage.push(2, 64);
        let leftover = storage.push(3, 10);
        assert_eq!(leftover, 10);
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_splits_across_multiple_slots() {
        let mut storage = Storage::new(5, 10);
        let leftover = storage.push(1, 25);
        assert_eq!(leftover, 0);
        // Should create 3 slots: 10 + 10 + 5
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    #[test]
    fn pull_fifo_extracts_from_front() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 20), sample_stack(2, 30)]);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 10);

        // Front slot should still have 10 items
        assert_eq!(storage.item_count(1), 10);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn pull_lifo_extracts_from_back() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 20), sample_stack(2, 30)]);
        storage.set_mode(StorageMode::Lifo);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, 2);
        assert_eq!(stacks[0].item_count, 10);

        // Back slot should still have 20 items
        assert_eq!(storage.item_count(1), 20);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn pull_emits_partial_stack_at_slot_boundary() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 15), sample_stack(2, 30)]);

        // Request 3 stacks of size 10:
        // - Stack 1: 10 items of type 1
        // - Stack 2: 5 items of type 1 (partial, depletes slot)
        // - Stack 3: 10 items of type 2 (continues to next slot)
        let stacks = storage.pull(3, 10);
        assert_eq!(stacks.len(), 3);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 10);
        assert_eq!(stacks[1].item_type, 1);
        assert_eq!(stacks[1].item_count, 5);
        assert_eq!(stacks[2].item_type, 2);
        assert_eq!(stacks[2].item_count, 10);

        assert_eq!(storage.item_count(1), 0);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn pull_respects_max_stacks() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 100)]);

        let stacks = storage.pull(2, 10);
        assert_eq!(stacks.len(), 2);
        assert_eq!(storage.item_count(1), 80);
    }

    #[test]
    fn pull_across_different_item_types() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 8), sample_stack(2, 20)]);

        // Pull 3 stacks of size 10
        let stacks = storage.pull(3, 10);
        assert_eq!(stacks.len(), 3);

        // First stack: 8 items of type 1 (partial, slot depleted)
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 8);

        // Second stack: 10 items of type 2
        assert_eq!(stacks[1].item_type, 2);
        assert_eq!(stacks[1].item_count, 10);

        // Third stack: 10 items of type 2
        assert_eq!(stacks[2].item_type, 2);
        assert_eq!(stacks[2].item_count, 10);

        assert!(storage.is_empty());
    }

    #[test]
    fn pull_from_empty_storage() {
        let mut storage = Storage::new(5, 64);
        let stacks = storage.pull(5, 10);
        assert!(stacks.is_empty());
    }

    #[test]
    fn pull_clears_empty_slots() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 10)]);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert!(storage.is_empty());
        assert_eq!(storage.used_slots(), 0);
    }

    #[test]
    fn custom_stack_limits_affect_push() {
        let mut storage = Storage::new(5, 64);
        storage.set_item_stack_limit(1, 10);

        storage.push(1, 25);
        // Should create 3 slots: 10 + 10 + 5
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    #[test]
    fn pull_with_small_stack_size() {
        // Simulates belt stack size smaller than storage stack size
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 50)]);

        // Pull stacks of size 5 (smaller than storage)
        let stacks = storage.pull(4, 5);
        assert_eq!(stacks.len(), 4);
        for stack in &stacks {
            assert_eq!(stack.item_type, 1);
            assert_eq!(stack.item_count, 5);
        }
        assert_eq!(storage.item_count(1), 30);
    }

    // =========================================================================
    // set_slot Tests
    // =========================================================================

    #[test]
    fn set_slot_swap_different_type() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 20), sample_stack(2, 30)]);

        // Swap slot 0 (type 1, count 20) with type 3
        let displaced = storage.set_slot(0, sample_stack(3, 10));
        assert_eq!(displaced, Some(sample_stack(1, 20)));
        assert_eq!(storage.slots()[0], sample_stack(3, 10));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn set_slot_merge_same_type_fully() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 20)]);

        // Merge 30 items of type 1 into slot with 20 (limit 64, so 50 total fits)
        let overflow = storage.set_slot(0, sample_stack(1, 30));
        assert_eq!(overflow, None);
        assert_eq!(storage.slots()[0], sample_stack(1, 50));
    }

    #[test]
    fn set_slot_merge_same_type_with_overflow() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 40)]);

        // Merge 30 items of type 1 into slot with 40 (limit 64, overflow 6)
        let overflow = storage.set_slot(0, sample_stack(1, 30));
        assert_eq!(overflow, Some(sample_stack(1, 6)));
        assert_eq!(storage.slots()[0], sample_stack(1, 64));
    }

    #[test]
    fn set_slot_merge_respects_custom_stack_limit() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 8)]);
        storage.set_item_stack_limit(1, 10);

        // Merge 5 items, limit is 10, so 8+5=13, overflow 3
        let overflow = storage.set_slot(0, sample_stack(1, 5));
        assert_eq!(overflow, Some(sample_stack(1, 3)));
        assert_eq!(storage.slots()[0], sample_stack(1, 10));
    }

    #[test]
    fn set_slot_append_to_empty_position() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 20)]);

        // Place at empty position (index >= used_slots)
        let result = storage.set_slot(5, sample_stack(2, 15));
        assert_eq!(result, None);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.slots()[1], sample_stack(2, 15)); // appended at end
    }

    #[test]
    fn set_slot_full_storage_rejects() {
        let mut storage =
            Storage::with_contents(2, 64, vec![sample_stack(1, 10), sample_stack(2, 20)]);

        // Storage is full, try to place at empty position
        let result = storage.set_slot(5, sample_stack(3, 5));
        assert_eq!(result, Some(sample_stack(3, 5)));
        assert_eq!(storage.used_slots(), 2);
    }

    // =========================================================================
    // take_slot Tests
    // =========================================================================

    #[test]
    fn take_slot_removes_and_returns() {
        let mut storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 20), sample_stack(2, 30)]);

        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(sample_stack(1, 20)));
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.slots()[0], sample_stack(2, 30)); // shifted down
    }

    #[test]
    fn take_slot_empty_index_returns_none() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 20)]);

        let taken = storage.take_slot(5);
        assert_eq!(taken, None);
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn take_slot_last_item_empties_storage() {
        let mut storage = Storage::with_contents(10, 64, vec![sample_stack(1, 20)]);

        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(sample_stack(1, 20)));
        assert!(storage.is_empty());
    }

    // =========================================================================
    // push_stacks Tests
    // =========================================================================

    #[test]
    fn push_stacks_all_fit() {
        let mut storage = Storage::new(10, 64);

        let overflow = storage.push_stacks(&[sample_stack(1, 20), sample_stack(2, 30)]);
        assert!(overflow.is_empty());
        assert_eq!(storage.item_count(1), 20);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn push_stacks_partial_overflow() {
        let mut storage = Storage::new(2, 64);

        let overflow = storage.push_stacks(&[
            sample_stack(1, 20),
            sample_stack(2, 30),
            sample_stack(3, 10),
        ]);
        assert_eq!(overflow.len(), 1);
        assert_eq!(overflow[0], sample_stack(3, 10));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_stacks_respects_stack_limits() {
        let mut storage = Storage::new(10, 10);

        // Push 25 items with stack limit 10 → creates 3 slots: 10+10+5
        let overflow = storage.push_stacks(&[sample_stack(1, 25)]);
        assert!(overflow.is_empty());
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    // =========================================================================
    // observe Tests
    // =========================================================================

    #[test]
    fn observe_returns_raw_slots() {
        let storage =
            Storage::with_contents(10, 64, vec![sample_stack(1, 20), sample_stack(2, 30)]);

        let state = storage.observe(StorageId::new(0, 0));
        assert_eq!(state.capacity, 10);
        assert_eq!(state.slots.len(), 2);
        assert_eq!(state.slots[0], sample_stack(1, 20));
        assert_eq!(state.slots[1], sample_stack(2, 30));
    }

    #[test]
    fn observe_empty_storage() {
        let storage = Storage::new(5, 64);

        let state = storage.observe(StorageId::new(0, 0));
        assert_eq!(state.capacity, 5);
        assert!(state.slots.is_empty());
    }
}
