use crate::logistics::Stack;
use crate::logistics::buffer::{BeltSink, BeltSource, Buffer};
use factory_types::ItemType;
use std::collections::{HashMap, VecDeque};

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
#[derive(Debug, Clone)]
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

    /// Returns the total item count across all slots.
    pub fn total_item_count(&self) -> u32 {
        self.slots
            .iter()
            .map(|stack| stack.item_count as u32 * stack.multiplicity)
            .sum()
    }

    /// Returns the count of a specific item type across all slots.
    pub fn item_count(&self, item_type: ItemType) -> u32 {
        self.slots
            .iter()
            .filter(|stack| stack.item_type == item_type)
            .map(|stack| stack.item_count as u32 * stack.multiplicity)
            .sum()
    }

    /// Returns a reference to the slots.
    pub fn slots(&self) -> &VecDeque<Stack> {
        &self.slots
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
            && back.multiplicity == 1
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
                multiplicity: 1,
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
    pub fn pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<Stack> {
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

            result.push(Stack {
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

    fn buffer_pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<Stack> {
        Storage::pull(self, max_stacks, stack_size)
    }
}

impl BeltSink for Storage {
    fn max_acceptable_stacks(&self, stack: &Stack) -> u32 {
        if stack.item_count > self.stack_limit_for(stack.item_type) {
            return 0;
        }

        let mut capacity = self.free_slots();

        // If the tail slot matches the item type and has room, we can squeeze one extra stack in.
        if let Some(back) = self.slots.back()
            && back.item_type == stack.item_type
            && back.multiplicity == 1
        {
            let limit = self.stack_limit_for(stack.item_type);
            if back.item_count < limit {
                capacity = capacity.saturating_add(1);
            }
        }

        capacity
    }

    fn accept_stack(&mut self, stack: &Stack) -> bool {
        if stack.item_count > self.stack_limit_for(stack.item_type) {
            return false;
        }

        let mut remaining = stack.multiplicity;
        while remaining > 0 {
            let leftover = self.push(stack.item_type, stack.item_count);
            if leftover != 0 {
                return false;
            }
            remaining -= 1;
        }
        true
    }
}

impl BeltSource for Storage {
    fn has_items(&self) -> bool {
        !self.is_empty()
    }

    fn pull_for_belt(&mut self, max_stacks: u32) -> Vec<Stack> {
        // Use the configured output_stack_size to control how items are batched.
        // Default of 1 allows routers to distribute items evenly across outputs.
        self.pull(max_stacks, self.output_stack_size)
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
}
