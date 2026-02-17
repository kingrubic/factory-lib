//! Item storage containers with configurable capacity and stack limits.
//!
//! Storage uses a fixed-size slot array where each slot can be empty or hold a `Stack`.
//! Supports FIFO/LIFO extraction modes, per-item-type stack limits, and player interaction
//! APIs (move, split) for inventory management.
//!
//! # Storage Modes
//!
//! **FIFO** (default): Uses circular fill/drain cursors. Items are pushed at the fill cursor
//! and pulled from the drain cursor. Cursors advance forward, wrapping at capacity.
//!
//! **LIFO**: Uses positional scanning. Items are pushed after the highest occupied slot and
//! pulled from the highest occupied slot.

use crate::logistics::buffer::{BeltSink, BeltSource, Buffer};
use crate::logistics::stack::StackSizeConfig;
use crate::logistics::{MultiStack, Stack};
use factory_types::{ItemType, StorageId};
use std::sync::{Arc, RwLock};

/// Configuration for storage slot item limits.
///
/// Controls the maximum number of items that can be stacked in a single
/// storage slot. Shared across storages of the same tier via `Arc`.
///
/// Per-item overrides are stored in a `Vec` for cache-efficient linear scan.
/// The override list is designed to stay small — ideally under ~64 bytes (~16 entries)
/// so the scan fits within a single cache line. At ~30 entries (120 bytes) it spans
/// 2 cache lines, which is still acceptable. Avoid growing significantly beyond that;
/// if you need hundreds of overrides, consider a different data structure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotLimitConfig {
    default: u16,
    per_item: Vec<(ItemType, u16)>,
}

impl SlotLimitConfig {
    /// Creates a new config with the given default slot limit and no per-item overrides.
    pub fn new(default: u16) -> Self {
        debug_assert!(default > 0, "default slot limit must be non-zero");
        Self {
            default,
            per_item: Vec::new(),
        }
    }

    /// Creates an unlimited config (`u16::MAX` default, no per-item overrides).
    pub fn unlimited() -> Self {
        Self::new(u16::MAX)
    }

    /// Returns the slot limit for the given item type.
    ///
    /// Returns the per-item override if one is set, otherwise the default.
    #[inline]
    pub fn get(&self, item_type: ItemType) -> u16 {
        for &(ty, limit) in &self.per_item {
            if ty == item_type {
                return limit;
            }
        }
        self.default
    }

    /// Returns the default slot limit.
    pub fn default_limit(&self) -> u16 {
        self.default
    }

    /// Sets the default slot limit used for items without a per-item override.
    pub fn set_default(&mut self, limit: u16) {
        debug_assert!(limit > 0, "default slot limit must be non-zero");
        self.default = limit;
    }

    /// Sets a per-item slot limit override. Upserts by linear scan.
    pub fn set_for_item(&mut self, item_type: ItemType, limit: u16) {
        debug_assert!(limit > 0, "per-item slot limit must be non-zero");
        for entry in &mut self.per_item {
            if entry.0 == item_type {
                entry.1 = limit;
                return;
            }
        }
        self.per_item.push((item_type, limit));
    }

    /// Removes a per-item slot limit override, reverting to the default for that item.
    pub fn remove_for_item(&mut self, item_type: ItemType) {
        if let Some(idx) = self.per_item.iter().position(|&(ty, _)| ty == item_type) {
            self.per_item.swap_remove(idx);
        }
    }
}

impl Default for SlotLimitConfig {
    fn default() -> Self {
        Self::unlimited()
    }
}

impl SlotLimitConfig {
    /// Returns a new shared unlimited config.
    pub fn default_shared() -> Arc<RwLock<SlotLimitConfig>> {
        Arc::new(RwLock::new(Self::default()))
    }
}

/// Observed storage state suitable for rendering.
///
/// Contains the full slot array (including empty slots) and computed
/// cursor positions for showing where items will enter and leave.
#[derive(Debug, Clone, PartialEq)]
pub struct ObservedStorageState {
    pub storage_id: StorageId,
    pub capacity: u32,
    pub mode: StorageMode,
    pub occupied_count: u32,
    /// Full slot array indexed by position. Length equals capacity.
    pub slots: Vec<Option<Stack>>,
    /// Index of the next slot that would be drained (`None` if empty).
    pub next_drain: Option<u32>,
    /// Index of the next slot that would be filled (`None` if full).
    pub next_fill: Option<u32>,
}

/// Controls whether items are pulled from the front (FIFO) or back (LIFO) of storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMode {
    #[default]
    Fifo,
    Lifo,
}

/// A storage container with fixed-size indexed slots.
///
/// Each slot can hold one `Stack` or be empty. Supports FIFO/LIFO extraction modes,
/// per-item-type stack limits, and player interaction APIs (move, split).
#[derive(Debug, Clone)]
pub struct Storage {
    capacity: u32,
    /// Fixed-size slot array. Length always equals capacity.
    slots: Vec<Option<Stack>>,
    /// Cached count of occupied (`Some`) slots for O(1) queries.
    occupied_count: u32,
    /// FIFO: scan-start for finding the next empty slot on push.
    fill_cursor: u32,
    /// FIFO: scan-start for finding the next occupied slot on pull.
    drain_cursor: u32,
    slot_limit_config: Arc<RwLock<SlotLimitConfig>>,
    mode: StorageMode,
    /// Local override for output stack size.
    /// `Some(n)` = use this fixed value; `None` = use global `StackSizeConfig`.
    output_stack_size_override: Option<u16>,
    became_non_empty: bool,
    became_non_full: bool,
}

impl PartialEq for Storage {
    fn eq(&self, other: &Self) -> bool {
        self.capacity == other.capacity
            && self.slots == other.slots
            && self.occupied_count == other.occupied_count
            && self.fill_cursor == other.fill_cursor
            && self.drain_cursor == other.drain_cursor
            && self.mode == other.mode
            && self.output_stack_size_override == other.output_stack_size_override
            && self.became_non_empty == other.became_non_empty
            && self.became_non_full == other.became_non_full
            && *self.slot_limit_config.read().unwrap() == *other.slot_limit_config.read().unwrap()
    }
}

impl Storage {
    /// Creates a new empty storage with the given capacity and slot limit config.
    pub fn new(capacity: u32, slot_limit_config: Arc<RwLock<SlotLimitConfig>>) -> Self {
        Self {
            capacity,
            slots: vec![None; capacity as usize],
            occupied_count: 0,
            fill_cursor: 0,
            drain_cursor: 0,
            slot_limit_config,
            mode: StorageMode::Fifo,
            output_stack_size_override: None,
            // Initialize to true so newly-created storages with pre-loaded
            // items trigger downstream wake on first execution.
            became_non_empty: true,
            became_non_full: true,
        }
    }

    /// Creates a storage with pre-populated slots placed at indices 0..n.
    pub fn with_contents(
        capacity: u32,
        slot_limit_config: Arc<RwLock<SlotLimitConfig>>,
        initial_contents: Vec<Stack>,
    ) -> Self {
        let mut storage = Self::new(capacity, slot_limit_config);
        for (i, stack) in initial_contents.into_iter().enumerate() {
            if (i as u32) < capacity {
                storage.slots[i] = Some(stack);
                storage.occupied_count += 1;
            }
        }
        if capacity > 0 {
            storage.fill_cursor = storage.occupied_count % capacity;
        }
        storage
    }

    // =========================================================================
    // Configuration
    // =========================================================================

    /// Sets the local output stack size override.
    /// `None` = use global config; `Some(n)` = use this fixed value.
    pub fn set_output_stack_size_override(&mut self, size: Option<u16>) {
        if let Some(s) = size {
            debug_assert!(s > 0, "output stack size must be non-zero");
        }
        self.output_stack_size_override = size;
    }

    /// Returns the local output stack size override, if any.
    pub fn output_stack_size_override(&self) -> Option<u16> {
        self.output_stack_size_override
    }

    pub fn set_mode(&mut self, mode: StorageMode) {
        self.mode = mode;
    }

    pub fn mode(&self) -> StorageMode {
        self.mode
    }

    /// Returns the slot limit configuration for this storage.
    pub fn slot_limit_config(&self) -> &Arc<RwLock<SlotLimitConfig>> {
        &self.slot_limit_config
    }

    /// Replaces the slot limit configuration (e.g., for tier upgrades).
    pub fn set_slot_limit_config(&mut self, config: Arc<RwLock<SlotLimitConfig>>) {
        self.slot_limit_config = config;
    }

    pub fn stack_limit_for(&self, item_type: ItemType) -> u16 {
        self.slot_limit_config.read().unwrap().get(item_type)
    }

    // =========================================================================
    // Capacity and State
    // =========================================================================

    pub fn used_slots(&self) -> u32 {
        self.occupied_count
    }

    pub fn free_slots(&self) -> u32 {
        self.capacity - self.occupied_count
    }

    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    pub fn is_empty(&self) -> bool {
        self.occupied_count == 0
    }

    pub fn is_full(&self) -> bool {
        self.occupied_count >= self.capacity
    }

    // =========================================================================
    // Transition Flags
    // =========================================================================

    pub fn has_transition(&self) -> bool {
        self.became_non_empty || self.became_non_full
    }

    pub fn became_non_empty(&self) -> bool {
        self.became_non_empty
    }

    pub fn became_non_full(&self) -> bool {
        self.became_non_full
    }

    pub fn clear_transition_flags(&mut self) {
        self.became_non_empty = false;
        self.became_non_full = false;
    }

    pub fn set_became_non_empty(&mut self) {
        self.became_non_empty = true;
    }

    pub fn set_became_non_full(&mut self) {
        self.became_non_full = true;
    }

    // =========================================================================
    // Item Counts
    // =========================================================================

    pub fn total_item_count(&self) -> u32 {
        self.slots
            .iter()
            .flatten()
            .map(|stack| stack.item_count as u32)
            .sum()
    }

    pub fn item_count(&self, item_type: ItemType) -> u32 {
        self.slots
            .iter()
            .flatten()
            .filter(|stack| stack.item_type == item_type)
            .map(|stack| stack.item_count as u32)
            .sum()
    }

    // =========================================================================
    // Slot and Cursor Access
    // =========================================================================

    /// Returns the full slot array including empty slots.
    pub fn slots(&self) -> &[Option<Stack>] {
        &self.slots
    }

    pub fn fill_cursor(&self) -> u32 {
        self.fill_cursor
    }

    pub fn drain_cursor(&self) -> u32 {
        self.drain_cursor
    }

    /// Returns the index where the next pull would drain from, or `None` if empty.
    pub fn next_drain_index(&self) -> Option<u32> {
        if self.occupied_count == 0 {
            return None;
        }
        match self.mode {
            StorageMode::Fifo => self.find_next_occupied_from(self.drain_cursor),
            StorageMode::Lifo => self.find_highest_occupied(),
        }
    }

    /// Returns the index where the next push would fill to, or `None` if full.
    pub fn next_fill_index(&self) -> Option<u32> {
        if self.occupied_count >= self.capacity {
            return None;
        }
        match self.mode {
            StorageMode::Fifo => self.find_next_empty_from(self.fill_cursor),
            StorageMode::Lifo => {
                if let Some(top) = self.find_highest_occupied() {
                    self.find_next_empty_after(top)
                } else {
                    Some(0)
                }
            }
        }
    }

    // =========================================================================
    // Observation (for rendering)
    // =========================================================================

    pub fn observe(&self, storage_id: StorageId) -> ObservedStorageState {
        ObservedStorageState {
            storage_id,
            capacity: self.capacity,
            mode: self.mode,
            occupied_count: self.occupied_count,
            slots: self.slots.clone(),
            next_drain: self.next_drain_index(),
            next_fill: self.next_fill_index(),
        }
    }

    // =========================================================================
    // Internal Helpers
    // =========================================================================

    /// Scan forward from `start` for the next empty slot, wrapping at capacity.
    fn find_next_empty_from(&self, start: u32) -> Option<u32> {
        for i in 0..self.capacity {
            let idx = (start + i) % self.capacity;
            if self.slots[idx as usize].is_none() {
                return Some(idx);
            }
        }
        None
    }

    /// Scan forward from `start` for the next occupied slot, wrapping at capacity.
    fn find_next_occupied_from(&self, start: u32) -> Option<u32> {
        for i in 0..self.capacity {
            let idx = (start + i) % self.capacity;
            if self.slots[idx as usize].is_some() {
                return Some(idx);
            }
        }
        None
    }

    /// Find the highest-index occupied slot (for LIFO).
    fn find_highest_occupied(&self) -> Option<u32> {
        (0..self.capacity)
            .rev()
            .find(|&idx| self.slots[idx as usize].is_some())
    }

    /// Find the first empty slot after `start` (not including `start`), wrapping.
    fn find_next_empty_after(&self, start: u32) -> Option<u32> {
        for i in 1..self.capacity {
            let idx = (start + i) % self.capacity;
            if self.slots[idx as usize].is_none() {
                return Some(idx);
            }
        }
        None
    }

    /// Reset cursors to 0 when storage becomes empty.
    fn maybe_reset_cursors(&mut self) {
        if self.occupied_count == 0 {
            self.fill_cursor = 0;
            self.drain_cursor = 0;
        }
    }

    /// Try to merge items into the most recently filled slot on push.
    fn try_merge_on_push(&mut self, item_type: ItemType, remaining: u16, stack_limit: u16) -> u16 {
        let merge_idx = match self.mode {
            StorageMode::Fifo => {
                if self.occupied_count == 0 {
                    return remaining;
                }
                if self.fill_cursor == 0 {
                    self.capacity - 1
                } else {
                    self.fill_cursor - 1
                }
            }
            StorageMode::Lifo => match self.find_highest_occupied() {
                Some(idx) => idx,
                None => return remaining,
            },
        };

        if let Some(ref mut slot) = self.slots[merge_idx as usize]
            && slot.item_type == item_type
        {
            let space = stack_limit.saturating_sub(slot.item_count);
            if space > 0 {
                let to_add = remaining.min(space);
                slot.item_count += to_add;
                return remaining - to_add;
            }
        }
        remaining
    }

    // =========================================================================
    // Push
    // =========================================================================

    /// Pushes items into storage, merging with existing stacks when possible.
    ///
    /// Returns the number of items that could not be stored (due to capacity limits).
    pub fn push(&mut self, item_type: ItemType, item_count: u16) -> u16 {
        let stack_limit = self.stack_limit_for(item_type);
        self.push_with_limit(item_type, item_count, stack_limit)
    }

    /// Inner push using a pre-resolved stack limit, avoiding redundant lock acquisitions.
    fn push_with_limit(&mut self, item_type: ItemType, item_count: u16, stack_limit: u16) -> u16 {
        if item_count == 0 || self.capacity == 0 {
            return item_count;
        }

        let mut remaining = item_count;

        // Try to merge with the most recent slot
        remaining = self.try_merge_on_push(item_type, remaining, stack_limit);

        // Place remaining in empty slots
        match self.mode {
            StorageMode::Fifo => {
                while remaining > 0 && self.occupied_count < self.capacity {
                    let Some(idx) = self.find_next_empty_from(self.fill_cursor) else {
                        break;
                    };
                    let to_add = remaining.min(stack_limit);
                    self.slots[idx as usize] = Some(Stack::new(item_type, to_add));
                    self.occupied_count += 1;
                    self.fill_cursor = (idx + 1) % self.capacity;
                    remaining -= to_add;
                }
            }
            StorageMode::Lifo => {
                let mut top = self.find_highest_occupied();
                while remaining > 0 && self.occupied_count < self.capacity {
                    let idx = if let Some(t) = top {
                        self.find_next_empty_after(t)
                    } else {
                        Some(0)
                    };
                    let Some(idx) = idx else { break };
                    let to_add = remaining.min(stack_limit);
                    self.slots[idx as usize] = Some(Stack::new(item_type, to_add));
                    self.occupied_count += 1;
                    top = Some(idx);
                    remaining -= to_add;
                }
            }
        }

        remaining
    }

    // =========================================================================
    // Pull
    // =========================================================================

    /// Pulls items from storage as stacks with a uniform stack size.
    ///
    /// In FIFO mode, items are pulled starting from the drain cursor.
    /// In LIFO mode, items are pulled from the highest occupied slot.
    pub fn pull(&mut self, max_stacks: u32, stack_size: u16) -> Vec<MultiStack> {
        self.pull_with_config(max_stacks, stack_size, None)
    }

    /// Pulls items from storage with optional per-item-type stack size config.
    ///
    /// When `config` is `Some`, each slot's stack size is resolved via
    /// `config.get(item_type)`. When `None`, uses `stack_size` uniformly.
    pub fn pull_with_config(
        &mut self,
        max_stacks: u32,
        stack_size: u16,
        config: Option<&StackSizeConfig>,
    ) -> Vec<MultiStack> {
        if max_stacks == 0 || self.occupied_count == 0 {
            return Vec::new();
        }

        let mut result = Vec::new();
        let mut stacks_remaining = max_stacks;

        match self.mode {
            StorageMode::Fifo => {
                while stacks_remaining > 0 && self.occupied_count > 0 {
                    let Some(idx) = self.find_next_occupied_from(self.drain_cursor) else {
                        break;
                    };
                    let slot = self.slots[idx as usize].as_mut().unwrap();
                    let effective_size = config.map_or(stack_size, |c| c.get(slot.item_type));
                    let to_take = slot.item_count.min(effective_size);
                    let item_type = slot.item_type;
                    slot.item_count -= to_take;

                    result.push(MultiStack {
                        item_type,
                        item_count: to_take,
                        multiplicity: 1,
                    });
                    stacks_remaining -= 1;

                    if slot.item_count == 0 {
                        self.slots[idx as usize] = None;
                        self.occupied_count -= 1;
                        self.drain_cursor = (idx + 1) % self.capacity;
                    } else {
                        self.drain_cursor = idx;
                    }
                }
            }
            StorageMode::Lifo => {
                while stacks_remaining > 0 && self.occupied_count > 0 {
                    let Some(idx) = self.find_highest_occupied() else {
                        break;
                    };
                    let slot = self.slots[idx as usize].as_mut().unwrap();
                    let effective_size = config.map_or(stack_size, |c| c.get(slot.item_type));
                    let to_take = slot.item_count.min(effective_size);
                    let item_type = slot.item_type;
                    slot.item_count -= to_take;

                    result.push(MultiStack {
                        item_type,
                        item_count: to_take,
                        multiplicity: 1,
                    });
                    stacks_remaining -= 1;

                    if slot.item_count == 0 {
                        self.slots[idx as usize] = None;
                        self.occupied_count -= 1;
                    }
                }
            }
        }

        self.maybe_reset_cursors();
        result
    }

    // =========================================================================
    // Slot Manipulation
    // =========================================================================

    /// Places a stack at the given slot index.
    ///
    /// - If the slot is occupied with the **same item type**: merges up to stack limit,
    ///   returns overflow as `Some(Stack)` or `None` if fully merged.
    /// - If the slot is occupied with a **different item type**: swaps, returns displaced stack.
    /// - If the slot is empty: places the stack, returns `None`.
    /// - If `index >= capacity`: cannot place, returns `Some(stack)`.
    pub fn set_slot(&mut self, index: usize, stack: Stack) -> Option<Stack> {
        if index >= self.capacity as usize {
            return Some(stack);
        }

        match &self.slots[index] {
            Some(existing) => {
                if existing.item_type == stack.item_type {
                    let limit = self.stack_limit_for(stack.item_type);
                    let existing = self.slots[index].as_mut().unwrap();
                    let space = limit.saturating_sub(existing.item_count);
                    if space >= stack.item_count {
                        existing.item_count += stack.item_count;
                        None
                    } else {
                        existing.item_count = limit;
                        Some(Stack::new(stack.item_type, stack.item_count - space))
                    }
                } else {
                    let displaced = self.slots[index].unwrap();
                    self.slots[index] = Some(stack);
                    Some(displaced)
                }
            }
            None => {
                self.slots[index] = Some(stack);
                self.occupied_count += 1;
                None
            }
        }
    }

    /// Removes and returns the stack at the given slot index.
    /// The slot becomes empty. No shifting of subsequent slots.
    pub fn take_slot(&mut self, index: usize) -> Option<Stack> {
        if index >= self.capacity as usize {
            return None;
        }
        let taken = self.slots[index].take();
        if taken.is_some() {
            self.occupied_count -= 1;
            self.maybe_reset_cursors();
        }
        taken
    }

    /// Pushes multiple stacks into storage. Returns any stacks that could not fit.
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

    // =========================================================================
    // Player Interaction APIs
    // =========================================================================

    /// Moves the stack at `from_index` to `to_index`.
    ///
    /// - Empty target: moves the stack, clears source
    /// - Same item type: merges up to stack limit, overflow stays at source
    /// - Different item type: swaps the two stacks
    ///
    /// Returns what remains at `from_index` after the operation:
    /// - `None` if source is now empty (moved or fully merged)
    /// - `Some(stack)` if source still has items (overflow or swapped stack)
    ///
    /// No-op (returns `None`) if source is empty or indices are equal/out of bounds.
    pub fn move_stack(&mut self, from_index: usize, to_index: usize) -> Option<Stack> {
        if from_index >= self.capacity as usize
            || to_index >= self.capacity as usize
            || from_index == to_index
        {
            return None;
        }

        let from_stack = self.slots[from_index].take()?;

        match &self.slots[to_index] {
            None => {
                // Move to empty slot (occupied_count unchanged)
                self.slots[to_index] = Some(from_stack);
                None
            }
            Some(existing) if existing.item_type == from_stack.item_type => {
                let limit = self.stack_limit_for(from_stack.item_type);
                let to_slot = self.slots[to_index].as_mut().unwrap();
                let space = limit.saturating_sub(to_slot.item_count);
                if space >= from_stack.item_count {
                    // Full merge: source cleared
                    to_slot.item_count += from_stack.item_count;
                    self.occupied_count -= 1;
                    self.maybe_reset_cursors();
                    None
                } else {
                    // Partial merge: overflow stays at source
                    to_slot.item_count = limit;
                    let overflow = Stack::new(from_stack.item_type, from_stack.item_count - space);
                    self.slots[from_index] = Some(overflow);
                    Some(overflow)
                }
            }
            _ => {
                // Swap different types (occupied_count unchanged)
                let displaced = self.slots[to_index].take().unwrap();
                self.slots[to_index] = Some(from_stack);
                self.slots[from_index] = Some(displaced);
                Some(displaced)
            }
        }
    }

    /// Splits `count` items from the stack at `from_index` into `to_index`.
    ///
    /// - Empty target: places the split items there
    /// - Same-type target: merges up to stack limit
    /// - Different-type target: rejects (no modification)
    ///
    /// Returns `None` on success (no overflow) or if the operation was rejected/invalid.
    /// Returns `Some(overflow)` if a same-type merge overflowed.
    ///
    /// No-op if: source empty, `count` is 0, `count >= source.item_count`,
    /// indices out of bounds/equal, or target has a different item type.
    pub fn split_stack(&mut self, from_index: usize, count: u16, to_index: usize) -> Option<Stack> {
        if from_index >= self.capacity as usize
            || to_index >= self.capacity as usize
            || from_index == to_index
            || count == 0
        {
            return None;
        }

        let from_stack = match &self.slots[from_index] {
            Some(s) => *s,
            None => return None,
        };

        if count >= from_stack.item_count {
            return None;
        }

        let item_type = from_stack.item_type;

        match &self.slots[to_index] {
            None => {
                self.slots[to_index] = Some(Stack::new(item_type, count));
                self.slots[from_index].as_mut().unwrap().item_count -= count;
                self.occupied_count += 1;
                None
            }
            Some(existing) if existing.item_type == item_type => {
                let limit = self.stack_limit_for(item_type);
                let to_slot = self.slots[to_index].as_mut().unwrap();
                let space = limit.saturating_sub(to_slot.item_count);
                let placed = count.min(space);
                to_slot.item_count += placed;
                self.slots[from_index].as_mut().unwrap().item_count -= placed;
                if placed < count {
                    Some(Stack::new(item_type, count - placed))
                } else {
                    None
                }
            }
            _ => None, // Different type: reject silently
        }
    }
}

// =========================================================================
// Sanity Checks
// =========================================================================

impl Storage {
    /// Verifies the internal invariants of this storage, panicking when something is inconsistent.
    ///
    /// This is only compiled when the `sanity-check` feature is enabled.
    #[cfg(feature = "sanity-check")]
    pub fn sanity_check(&self) {
        // 1. Slot count matches capacity
        debug_assert_eq!(
            self.slots.len(),
            self.capacity as usize,
            "slots.len()={} != capacity={}",
            self.slots.len(),
            self.capacity
        );

        // 2. Occupied count matches actual occupied slots
        let actual_occupied = self.slots.iter().filter(|s| s.is_some()).count() as u32;
        debug_assert_eq!(
            self.occupied_count, actual_occupied,
            "occupied_count={} != actual={}",
            self.occupied_count, actual_occupied
        );

        // 3. Per-slot invariants
        let limit_config = self.slot_limit_config.read().unwrap();
        for (i, slot) in self.slots.iter().enumerate() {
            if let Some(stack) = slot {
                // Non-zero item count
                debug_assert!(
                    stack.item_count > 0,
                    "slot[{}] has item_type={} but item_count=0",
                    i,
                    stack.item_type
                );
                // Stack limit respected
                let limit = limit_config.get(stack.item_type);
                debug_assert!(
                    stack.item_count <= limit,
                    "slot[{}] item_count={} exceeds stack_limit={} for item_type={}",
                    i,
                    stack.item_count,
                    limit,
                    stack.item_type
                );
            }
        }

        // 4. Cursor bounds (when capacity > 0)
        if self.capacity > 0 {
            debug_assert!(
                self.fill_cursor < self.capacity,
                "fill_cursor={} >= capacity={}",
                self.fill_cursor,
                self.capacity
            );
            debug_assert!(
                self.drain_cursor < self.capacity,
                "drain_cursor={} >= capacity={}",
                self.drain_cursor,
                self.capacity
            );
        }

        // 5. When empty, cursors should be 0
        if self.occupied_count == 0 {
            debug_assert_eq!(
                self.fill_cursor, 0,
                "empty storage should have fill_cursor=0, got {}",
                self.fill_cursor
            );
            debug_assert_eq!(
                self.drain_cursor, 0,
                "empty storage should have drain_cursor=0, got {}",
                self.drain_cursor
            );
        }
    }

    /// No-op when sanity-check feature is disabled.
    #[cfg(not(feature = "sanity-check"))]
    #[inline]
    pub fn sanity_check(&self) {}
}

// =========================================================================
// Belt Integration
// =========================================================================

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
        let stack_limit = self.stack_limit_for(stack.item_type);
        if stack.item_count > stack_limit {
            return 0;
        }

        let mut capacity = self.free_slots();

        // Check merge candidate (the slot we'd merge with on push)
        let merge_idx = match self.mode {
            StorageMode::Fifo => {
                if self.occupied_count == 0 || self.capacity == 0 {
                    None
                } else if self.fill_cursor == 0 {
                    Some((self.capacity - 1) as usize)
                } else {
                    Some((self.fill_cursor - 1) as usize)
                }
            }
            StorageMode::Lifo => self.find_highest_occupied().map(|i| i as usize),
        };

        if let Some(idx) = merge_idx
            && let Some(existing) = &self.slots[idx]
            && existing.item_type == stack.item_type
            && existing.item_count < stack_limit
        {
            capacity = capacity.saturating_add(1);
        }

        capacity
    }

    fn accept_stack(&mut self, stack: &MultiStack) -> bool {
        let stack_limit = self.stack_limit_for(stack.item_type);
        if stack.item_count > stack_limit {
            return false;
        }

        let was_empty = self.is_empty();

        let mut remaining = stack.multiplicity;
        while remaining > 0 {
            let leftover = self.push_with_limit(stack.item_type, stack.item_count, stack_limit);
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

    fn pull_for_belt(&mut self, max_stacks: u32, config: &StackSizeConfig) -> Vec<MultiStack> {
        let was_full = self.is_full();

        let override_size = self.output_stack_size_override.unwrap_or(1);
        let config = if self.output_stack_size_override.is_some() {
            None
        } else {
            Some(config)
        };
        let result = self.pull_with_config(max_stacks, override_size, config);

        if was_full && !self.is_full() {
            self.became_non_full = true;
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(item_type: u16, count: u16) -> Stack {
        Stack::new(item_type, count)
    }

    fn cfg(limit: u16) -> Arc<RwLock<SlotLimitConfig>> {
        Arc::new(RwLock::new(SlotLimitConfig::new(limit)))
    }

    // =========================================================================
    // SlotLimitConfig Tests
    // =========================================================================

    #[test]
    fn config_new_returns_default_limit() {
        let config = SlotLimitConfig::new(64);
        assert_eq!(config.default_limit(), 64);
        assert_eq!(config.get(1), 64);
        assert_eq!(config.get(999), 64);
    }

    #[test]
    fn config_unlimited_returns_max() {
        let config = SlotLimitConfig::unlimited();
        assert_eq!(config.default_limit(), u16::MAX);
        assert_eq!(config.get(1), u16::MAX);
    }

    #[test]
    fn config_set_for_item_overrides_default() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        assert_eq!(config.get(5), 10);
        assert_eq!(config.get(1), 64); // other items unchanged
    }

    #[test]
    fn config_set_for_item_upserts() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        config.set_for_item(5, 20);
        assert_eq!(config.get(5), 20);
    }

    #[test]
    fn config_remove_for_item_reverts_to_default() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(5, 10);
        config.remove_for_item(5);
        assert_eq!(config.get(5), 64);
    }

    #[test]
    fn config_remove_nonexistent_item_is_noop() {
        let mut config = SlotLimitConfig::new(64);
        config.remove_for_item(5); // no-op
        assert_eq!(config.get(5), 64);
    }

    #[test]
    fn config_multiple_overrides() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(10, 100);
        config.set_for_item(3, 30);
        config.set_for_item(7, 70);
        assert_eq!(config.get(3), 30);
        assert_eq!(config.get(7), 70);
        assert_eq!(config.get(10), 100);
        assert_eq!(config.get(5), 64); // no override
    }

    #[test]
    fn config_set_default_changes_fallback() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        config.set_default(128);
        assert_eq!(config.default_limit(), 128);
        assert_eq!(config.get(1), 10); // override unchanged
        assert_eq!(config.get(2), 128); // new default
    }

    #[test]
    fn shared_config_across_storages() {
        let config = Arc::new(RwLock::new(SlotLimitConfig::new(10)));
        let mut storage_a = Storage::new(5, config.clone());
        let mut storage_b = Storage::new(5, config.clone());

        // Both respect the shared limit
        storage_a.push(1, 25);
        storage_b.push(1, 25);
        assert_eq!(storage_a.used_slots(), 3); // 10 + 10 + 5
        assert_eq!(storage_b.used_slots(), 3);

        // Same Arc identity
        assert!(Arc::ptr_eq(
            storage_a.slot_limit_config(),
            storage_b.slot_limit_config()
        ));
    }

    // =========================================================================
    // Constructor Tests
    // =========================================================================

    #[test]
    fn new_storage_is_empty() {
        let storage = Storage::new(10, cfg(64));
        assert!(storage.is_empty());
        assert_eq!(storage.capacity(), 10);
        assert_eq!(storage.used_slots(), 0);
        assert_eq!(storage.free_slots(), 10);
        assert_eq!(storage.mode(), StorageMode::Fifo);
        assert_eq!(storage.slots().len(), 10);
        assert!(storage.slots().iter().all(|s| s.is_none()));
    }

    #[test]
    fn with_contents_initializes_slots() {
        let storage = Storage::with_contents(10, cfg(64), vec![s(1, 10), s(2, 20)]);
        assert!(!storage.is_empty());
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 10);
        assert_eq!(storage.item_count(2), 20);
        assert_eq!(storage.total_item_count(), 30);
        assert_eq!(storage.slots()[0], Some(s(1, 10)));
        assert_eq!(storage.slots()[1], Some(s(2, 20)));
        assert_eq!(storage.slots()[2], None);
        assert_eq!(storage.fill_cursor(), 2);
        assert_eq!(storage.drain_cursor(), 0);
    }

    // =========================================================================
    // Push Tests
    // =========================================================================

    #[test]
    fn push_adds_items_to_storage() {
        let mut storage = Storage::new(5, cfg(64));
        let leftover = storage.push(1, 32);
        assert_eq!(leftover, 0);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 32);
        assert_eq!(storage.slots()[0], Some(s(1, 32)));
    }

    #[test]
    fn push_merges_with_previous_slot() {
        let mut storage = Storage::new(5, cfg(64));
        storage.push(1, 32);
        storage.push(1, 16);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.item_count(1), 48);
        assert_eq!(storage.slots()[0], Some(s(1, 48)));
    }

    #[test]
    fn push_creates_new_slot_when_previous_full() {
        let mut storage = Storage::new(5, cfg(64));
        storage.push(1, 64);
        storage.push(1, 10);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 74);
    }

    #[test]
    fn push_creates_new_slot_for_different_type() {
        let mut storage = Storage::new(5, cfg(64));
        storage.push(1, 32);
        storage.push(2, 20);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.item_count(1), 32);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn push_respects_capacity() {
        let mut storage = Storage::new(2, cfg(64));
        storage.push(1, 64);
        storage.push(2, 64);
        let leftover = storage.push(3, 10);
        assert_eq!(leftover, 10);
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_splits_across_multiple_slots() {
        let mut storage = Storage::new(5, cfg(10));
        let leftover = storage.push(1, 25);
        assert_eq!(leftover, 0);
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    #[test]
    fn push_advances_fill_cursor() {
        let mut storage = Storage::new(5, cfg(64));
        assert_eq!(storage.fill_cursor(), 0);
        storage.push(1, 10);
        assert_eq!(storage.fill_cursor(), 1);
        storage.push(2, 20);
        assert_eq!(storage.fill_cursor(), 2);
    }

    #[test]
    fn custom_stack_limits_affect_push() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        let mut storage = Storage::new(5, Arc::new(RwLock::new(config)));
        storage.push(1, 25);
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    // =========================================================================
    // Pull Tests (FIFO)
    // =========================================================================

    #[test]
    fn pull_fifo_extracts_from_drain_cursor() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20), s(2, 30)]);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 10);
        assert_eq!(storage.item_count(1), 10);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn pull_fifo_advances_drain_cursor() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 10), s(2, 30)]);

        storage.pull(1, 10); // Takes all of slot 0
        assert_eq!(storage.drain_cursor(), 1);
        assert_eq!(storage.slots()[0], None);
    }

    #[test]
    fn pull_fifo_emits_partial_stack_at_slot_boundary() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 15), s(2, 30)]);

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
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 100)]);
        let stacks = storage.pull(2, 10);
        assert_eq!(stacks.len(), 2);
        assert_eq!(storage.item_count(1), 80);
    }

    #[test]
    fn pull_across_different_item_types() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 8), s(2, 20)]);
        let stacks = storage.pull(3, 10);
        assert_eq!(stacks.len(), 3);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[0].item_count, 8);
        assert_eq!(stacks[1].item_type, 2);
        assert_eq!(stacks[1].item_count, 10);
        assert_eq!(stacks[2].item_type, 2);
        assert_eq!(stacks[2].item_count, 10);
        assert!(storage.is_empty());
    }

    #[test]
    fn pull_from_empty_storage() {
        let mut storage = Storage::new(5, cfg(64));
        let stacks = storage.pull(5, 10);
        assert!(stacks.is_empty());
    }

    #[test]
    fn pull_clears_empty_slots() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 10)]);
        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert!(storage.is_empty());
        assert_eq!(storage.used_slots(), 0);
    }

    #[test]
    fn pull_with_small_stack_size() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 50)]);
        let stacks = storage.pull(4, 5);
        assert_eq!(stacks.len(), 4);
        for stack in &stacks {
            assert_eq!(stack.item_type, 1);
            assert_eq!(stack.item_count, 5);
        }
        assert_eq!(storage.item_count(1), 30);
    }

    #[test]
    fn pull_resets_cursors_when_empty() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10)]);
        storage.pull(1, 10);
        assert_eq!(storage.drain_cursor(), 0);
        assert_eq!(storage.fill_cursor(), 0);
    }

    // =========================================================================
    // Pull Tests (LIFO)
    // =========================================================================

    #[test]
    fn pull_lifo_extracts_from_highest() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20), s(2, 30)]);
        storage.set_mode(StorageMode::Lifo);

        let stacks = storage.pull(1, 10);
        assert_eq!(stacks.len(), 1);
        assert_eq!(stacks[0].item_type, 2);
        assert_eq!(stacks[0].item_count, 10);
        assert_eq!(storage.item_count(1), 20);
        assert_eq!(storage.item_count(2), 20);
    }

    #[test]
    fn pull_lifo_skips_gaps() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10), s(2, 20), s(3, 30)]);
        storage.set_mode(StorageMode::Lifo);
        // Create a gap by taking slot 1
        storage.take_slot(1);
        // Storage: [Some(1,10), None, Some(3,30), None, None]

        let stacks = storage.pull(1, 30);
        assert_eq!(stacks[0].item_type, 3); // Highest occupied is index 2
        assert_eq!(stacks[0].item_count, 30);
    }

    // =========================================================================
    // FIFO Cursor Wrap-Around Tests
    // =========================================================================

    #[test]
    fn fifo_cursors_wrap_around() {
        let mut storage = Storage::new(3, cfg(64));
        // Fill all slots
        storage.push(1, 10); // slot 0
        storage.push(2, 10); // slot 1
        storage.push(3, 10); // slot 2
        assert_eq!(storage.fill_cursor(), 0); // Wrapped

        // Drain slot 0
        storage.pull(1, 10);
        assert_eq!(storage.drain_cursor(), 1);

        // Push new item: should go to slot 0 (fill_cursor wraps)
        storage.push(4, 10);
        assert_eq!(storage.slots()[0], Some(s(4, 10)));
    }

    #[test]
    fn fifo_drain_wraps_and_finds_items() {
        let mut storage = Storage::new(4, cfg(64));
        // Place items at slots 2 and 3
        storage.slots[2] = Some(s(1, 10));
        storage.slots[3] = Some(s(2, 20));
        storage.occupied_count = 2;
        storage.drain_cursor = 2;

        let stacks = storage.pull(2, 64);
        assert_eq!(stacks.len(), 2);
        assert_eq!(stacks[0].item_type, 1);
        assert_eq!(stacks[1].item_type, 2);
    }

    #[test]
    fn fifo_reset_on_empty() {
        let mut storage = Storage::new(5, cfg(64));
        storage.push(1, 10);
        storage.push(2, 10);
        // fill_cursor is now 2, drain_cursor is 0
        storage.pull(2, 10); // Drain both
        assert_eq!(storage.fill_cursor(), 0);
        assert_eq!(storage.drain_cursor(), 0);
    }

    #[test]
    fn fifo_drain_skips_gaps() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10), s(2, 20), s(3, 30)]);
        // Create gap at slot 1
        storage.take_slot(1);
        // [Some(1,10), None, Some(3,30), None, None], drain_cursor=0

        let stacks = storage.pull(2, 64);
        assert_eq!(stacks.len(), 2);
        assert_eq!(stacks[0].item_type, 1); // slot 0
        assert_eq!(stacks[1].item_type, 3); // slot 2 (skipped gap at 1)
    }

    // =========================================================================
    // LIFO Push Tests
    // =========================================================================

    #[test]
    fn lifo_push_places_after_top() {
        let mut storage = Storage::new(5, cfg(64));
        storage.set_mode(StorageMode::Lifo);
        storage.push(1, 10); // Should go to slot 0
        assert_eq!(storage.slots()[0], Some(s(1, 10)));

        storage.push(2, 20); // Should go to slot 1
        assert_eq!(storage.slots()[1], Some(s(2, 20)));
    }

    #[test]
    fn lifo_push_merges_with_top() {
        let mut storage = Storage::new(5, cfg(64));
        storage.set_mode(StorageMode::Lifo);
        storage.push(1, 10);
        storage.push(1, 20);
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.slots()[0], Some(s(1, 30)));
    }

    // =========================================================================
    // set_slot Tests
    // =========================================================================

    #[test]
    fn set_slot_swap_different_type() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20), s(2, 30)]);
        let displaced = storage.set_slot(0, s(3, 10));
        assert_eq!(displaced, Some(s(1, 20)));
        assert_eq!(storage.slots()[0], Some(s(3, 10)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn set_slot_merge_same_type_fully() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20)]);
        let overflow = storage.set_slot(0, s(1, 30));
        assert_eq!(overflow, None);
        assert_eq!(storage.slots()[0], Some(s(1, 50)));
    }

    #[test]
    fn set_slot_merge_same_type_with_overflow() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 40)]);
        let overflow = storage.set_slot(0, s(1, 30));
        assert_eq!(overflow, Some(s(1, 6)));
        assert_eq!(storage.slots()[0], Some(s(1, 64)));
    }

    #[test]
    fn set_slot_merge_respects_custom_stack_limit() {
        let mut config = SlotLimitConfig::new(64);
        config.set_for_item(1, 10);
        let mut storage = Storage::with_contents(10, Arc::new(RwLock::new(config)), vec![s(1, 8)]);
        let overflow = storage.set_slot(0, s(1, 5));
        assert_eq!(overflow, Some(s(1, 3)));
        assert_eq!(storage.slots()[0], Some(s(1, 10)));
    }

    #[test]
    fn set_slot_places_at_exact_empty_index() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20)]);
        let result = storage.set_slot(5, s(2, 15));
        assert_eq!(result, None);
        assert_eq!(storage.used_slots(), 2);
        assert_eq!(storage.slots()[5], Some(s(2, 15))); // At exact index
        assert_eq!(storage.slots()[1], None); // Gaps preserved
    }

    #[test]
    fn set_slot_out_of_bounds_rejects() {
        let mut storage = Storage::new(2, cfg(64));
        let result = storage.set_slot(5, s(3, 5));
        assert_eq!(result, Some(s(3, 5)));
        assert_eq!(storage.used_slots(), 0);
    }

    // =========================================================================
    // take_slot Tests
    // =========================================================================

    #[test]
    fn take_slot_removes_without_shifting() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20), s(2, 30)]);
        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(s(1, 20)));
        assert_eq!(storage.used_slots(), 1);
        assert_eq!(storage.slots()[0], None); // Now empty (no shift)
        assert_eq!(storage.slots()[1], Some(s(2, 30))); // Stays at index 1
    }

    #[test]
    fn take_slot_empty_index_returns_none() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20)]);
        let taken = storage.take_slot(5);
        assert_eq!(taken, None);
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn take_slot_last_item_empties_storage() {
        let mut storage = Storage::with_contents(10, cfg(64), vec![s(1, 20)]);
        let taken = storage.take_slot(0);
        assert_eq!(taken, Some(s(1, 20)));
        assert!(storage.is_empty());
    }

    // =========================================================================
    // push_stacks Tests
    // =========================================================================

    #[test]
    fn push_stacks_all_fit() {
        let mut storage = Storage::new(10, cfg(64));
        let overflow = storage.push_stacks(&[s(1, 20), s(2, 30)]);
        assert!(overflow.is_empty());
        assert_eq!(storage.item_count(1), 20);
        assert_eq!(storage.item_count(2), 30);
    }

    #[test]
    fn push_stacks_partial_overflow() {
        let mut storage = Storage::new(2, cfg(64));
        let overflow = storage.push_stacks(&[s(1, 20), s(2, 30), s(3, 10)]);
        assert_eq!(overflow.len(), 1);
        assert_eq!(overflow[0], s(3, 10));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn push_stacks_respects_stack_limits() {
        let mut storage = Storage::new(10, cfg(10));
        let overflow = storage.push_stacks(&[s(1, 25)]);
        assert!(overflow.is_empty());
        assert_eq!(storage.used_slots(), 3);
        assert_eq!(storage.item_count(1), 25);
    }

    // =========================================================================
    // move_stack Tests
    // =========================================================================

    #[test]
    fn move_stack_to_empty_slot() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20)]);
        let result = storage.move_stack(0, 3);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], None);
        assert_eq!(storage.slots()[3], Some(s(1, 20)));
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn move_stack_merge_same_type() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(1, 30)]);
        let result = storage.move_stack(0, 1);
        assert_eq!(result, None); // Full merge
        assert_eq!(storage.slots()[0], None);
        assert_eq!(storage.slots()[1], Some(s(1, 50)));
        assert_eq!(storage.used_slots(), 1);
    }

    #[test]
    fn move_stack_merge_with_overflow() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 40), s(1, 40)]);
        let result = storage.move_stack(0, 1);
        assert_eq!(result, Some(s(1, 16))); // 40+40=80, limit 64, overflow 16
        assert_eq!(storage.slots()[0], Some(s(1, 16)));
        assert_eq!(storage.slots()[1], Some(s(1, 64)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn move_stack_swap_different_type() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(2, 30)]);
        let result = storage.move_stack(0, 1);
        assert_eq!(result, Some(s(2, 30)));
        assert_eq!(storage.slots()[0], Some(s(2, 30)));
        assert_eq!(storage.slots()[1], Some(s(1, 20)));
    }

    #[test]
    fn move_stack_from_empty_is_noop() {
        let mut storage = Storage::new(5, cfg(64));
        let result = storage.move_stack(0, 1);
        assert_eq!(result, None);
    }

    #[test]
    fn move_stack_same_index_is_noop() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20)]);
        let result = storage.move_stack(0, 0);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 20)));
    }

    // =========================================================================
    // split_stack Tests
    // =========================================================================

    #[test]
    fn split_stack_to_empty_slot() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20)]);
        let result = storage.split_stack(0, 8, 2);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 12)));
        assert_eq!(storage.slots()[2], Some(s(1, 8)));
        assert_eq!(storage.used_slots(), 2);
    }

    #[test]
    fn split_stack_merge_same_type() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(1, 10)]);
        let result = storage.split_stack(0, 5, 1);
        assert_eq!(result, None);
        assert_eq!(storage.slots()[0], Some(s(1, 15)));
        assert_eq!(storage.slots()[1], Some(s(1, 15)));
    }

    #[test]
    fn split_stack_merge_overflow() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(1, 60)]);
        let result = storage.split_stack(0, 10, 1);
        // Target has 60, limit 64, space=4. Can only place 4, overflow 6.
        assert_eq!(result, Some(s(1, 6)));
        assert_eq!(storage.slots()[0], Some(s(1, 16))); // 20 - 4 = 16
        assert_eq!(storage.slots()[1], Some(s(1, 64)));
    }

    #[test]
    fn split_stack_different_type_rejected() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(2, 30)]);
        let result = storage.split_stack(0, 5, 1);
        assert_eq!(result, None); // Rejected silently
        // Nothing changed
        assert_eq!(storage.slots()[0], Some(s(1, 20)));
        assert_eq!(storage.slots()[1], Some(s(2, 30)));
    }

    #[test]
    fn split_stack_invalid_count_rejected() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 20)]);
        // Can't split 0
        assert_eq!(storage.split_stack(0, 0, 2), None);
        // Can't split entire stack
        assert_eq!(storage.split_stack(0, 20, 2), None);
        // Can't split more than stack
        assert_eq!(storage.split_stack(0, 25, 2), None);
        assert_eq!(storage.slots()[0], Some(s(1, 20))); // Unchanged
    }

    #[test]
    fn split_stack_from_empty_is_noop() {
        let mut storage = Storage::new(5, cfg(64));
        let result = storage.split_stack(0, 5, 1);
        assert_eq!(result, None);
    }

    // =========================================================================
    // next_drain/next_fill Tests
    // =========================================================================

    #[test]
    fn next_drain_fifo_follows_cursor() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10), s(2, 20)]);
        assert_eq!(storage.next_drain_index(), Some(0));
        storage.pull(1, 10); // Drain slot 0
        assert_eq!(storage.next_drain_index(), Some(1));
    }

    #[test]
    fn next_drain_lifo_finds_highest() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10), s(2, 20)]);
        storage.set_mode(StorageMode::Lifo);
        assert_eq!(storage.next_drain_index(), Some(1));
    }

    #[test]
    fn next_fill_fifo_follows_cursor() {
        let mut storage = Storage::new(5, cfg(64));
        assert_eq!(storage.next_fill_index(), Some(0));
        storage.push(1, 10);
        assert_eq!(storage.next_fill_index(), Some(1));
    }

    #[test]
    fn next_fill_lifo_after_top() {
        let mut storage = Storage::with_contents(5, cfg(64), vec![s(1, 10), s(2, 20)]);
        storage.set_mode(StorageMode::Lifo);
        assert_eq!(storage.next_fill_index(), Some(2));
    }

    #[test]
    fn next_drain_empty_is_none() {
        let storage = Storage::new(5, cfg(64));
        assert_eq!(storage.next_drain_index(), None);
    }

    #[test]
    fn next_fill_full_is_none() {
        let storage = Storage::with_contents(2, cfg(64), vec![s(1, 10), s(2, 20)]);
        assert_eq!(storage.next_fill_index(), None);
    }

    // =========================================================================
    // observe Tests
    // =========================================================================

    #[test]
    fn observe_returns_full_slot_array() {
        let storage = Storage::with_contents(5, cfg(64), vec![s(1, 20), s(2, 30)]);
        let state = storage.observe(StorageId::new(0, 0));
        assert_eq!(state.capacity, 5);
        assert_eq!(state.slots.len(), 5);
        assert_eq!(state.slots[0], Some(s(1, 20)));
        assert_eq!(state.slots[1], Some(s(2, 30)));
        assert_eq!(state.slots[2], None);
        assert_eq!(state.occupied_count, 2);
        assert_eq!(state.mode, StorageMode::Fifo);
        assert_eq!(state.next_drain, Some(0));
        assert_eq!(state.next_fill, Some(2));
    }

    #[test]
    fn observe_empty_storage() {
        let storage = Storage::new(5, cfg(64));
        let state = storage.observe(StorageId::new(0, 0));
        assert_eq!(state.capacity, 5);
        assert_eq!(state.occupied_count, 0);
        assert!(state.slots.iter().all(|s| s.is_none()));
        assert_eq!(state.next_drain, None);
        assert_eq!(state.next_fill, Some(0));
    }
}
